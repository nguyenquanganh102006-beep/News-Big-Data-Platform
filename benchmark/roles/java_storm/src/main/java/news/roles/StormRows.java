package news.roles;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.io.*;
import java.nio.charset.StandardCharsets;
import java.nio.file.*;
import java.util.*;
import java.util.concurrent.TimeUnit;
import org.apache.storm.Config;
import org.apache.storm.LocalCluster;
import org.apache.storm.spout.SpoutOutputCollector;
import org.apache.storm.task.OutputCollector;
import org.apache.storm.task.TopologyContext;
import org.apache.storm.topology.OutputFieldsDeclarer;
import org.apache.storm.topology.TopologyBuilder;
import org.apache.storm.topology.base.BaseRichBolt;
import org.apache.storm.topology.base.BaseRichSpout;
import org.apache.storm.tuple.*;
import org.apache.storm.utils.Utils;

/** Prototype LocalCluster topology. Not a deployed Storm cluster/Kafka source. */
public final class StormRows {
    public static final class FileSpout extends BaseRichSpout {
        private final String input,directory;
        private transient List<String> rows;
        private transient SpoutOutputCollector collector;
        private transient Map<Integer,Integer> failures;
        private int next;
        public FileSpout(String input,String directory) { this.input=input;this.directory=directory; }
        @Override public void open(Map<String,Object> config,TopologyContext context,SpoutOutputCollector collector) {
            this.collector=collector;failures=new HashMap<>();next=0;
            try { rows=Files.readAllLines(Path.of(input),StandardCharsets.UTF_8); }
            catch(IOException error) { throw new RuntimeException(error); }
        }
        @Override public void nextTuple() {
            if(next<rows.size()) { int id=next++;collector.emit(new Values(rows.get(id)),id); }
            else Utils.sleep(10);
        }
        @Override public void ack(Object message) {
            try { Files.writeString(Path.of(directory,"acked-"+message),"acknowledged by Storm spout callback"); }
            catch(IOException error) { throw new RuntimeException(error); }
        }
        @Override public void fail(Object message) {
            int id=(Integer)message;
            int count=failures.merge(id,1,Integer::sum);
            if(count>3) {
                try { Files.writeString(Path.of(directory,"failed"),"Partition "+id+" failed repeatedly"); }
                catch(IOException error) { throw new RuntimeException(error); }
                return;
            }
            collector.emit(new Values(rows.get(id)),id);
        }
        @Override public void declareOutputFields(OutputFieldsDeclarer fields) { fields.declare(new Fields("request")); }
    }

    public static final class PythonBolt extends BaseRichBolt {
        private final String python,script,initialization,directory;
        private transient Process process;
        private transient BufferedWriter input;
        private transient BufferedReader output;
        private transient ObjectMapper json;
        private transient OutputCollector collector;
        public PythonBolt(String python,String script,String initialization,String directory) {
            this.python=python;this.script=script;this.initialization=initialization;this.directory=directory;
        }
        private JsonNode exchange(String request) throws IOException {
            input.write(request);input.newLine();input.flush();
            String reply=output.readLine();
            if(reply==null) throw new IOException("Python kernel ended before response");
            JsonNode result=json.readTree(reply);
            if(!result.path("ok").asBoolean(false)) throw new IOException("Python kernel failure: "+result);
            return result;
        }
        @Override public void prepare(Map<String,Object> config,TopologyContext context,OutputCollector collector) {
            this.collector=collector;json=new ObjectMapper();
            try {
                process=new ProcessBuilder(python,script).redirectError(ProcessBuilder.Redirect.INHERIT).start();
                input=new BufferedWriter(new OutputStreamWriter(process.getOutputStream(),StandardCharsets.UTF_8));
                output=new BufferedReader(new InputStreamReader(process.getInputStream(),StandardCharsets.UTF_8));
                exchange(initialization);
            } catch(IOException error) { throw new RuntimeException(error); }
        }
        @Override public void execute(Tuple tuple) {
            try {
                ObjectNode request=(ObjectNode)json.readTree(tuple.getStringByField("request"));
                request.put("kind","prepare");
                JsonNode response=exchange(request.toString());
                if(!Objects.equals(request.get("id"),response.get("id"))) throw new IOException("Response ID differs");
                String id=request.get("id").asText();
                Path temporary=Path.of(directory,"part-"+id+"-"+UUID.randomUUID()+".tmp");
                Files.writeString(temporary,response.toString(),StandardCharsets.UTF_8);
                Files.move(temporary,Path.of(directory,"part-"+id+".json"),StandardCopyOption.ATOMIC_MOVE,StandardCopyOption.REPLACE_EXISTING);
                collector.ack(tuple);
            } catch(Exception error) { collector.reportError(error);collector.fail(tuple); }
        }
        @Override public void cleanup() {
            if(process==null)return;
            try {
                if(process.isAlive())exchange("{\"id\":\"close\",\"kind\":\"close\"}");
                if(input!=null)input.close();if(output!=null)output.close();
                if(!process.waitFor(5,TimeUnit.SECONDS))process.destroyForcibly();
            } catch(Exception error) { process.destroyForcibly(); }
        }
        @Override public void declareOutputFields(OutputFieldsDeclarer fields) { }
    }

    public static void main(String[] args) throws Exception {
        // Dedicated CLI JVM. LocalCluster may leave a non-daemon executor
        // waiting after close(). Exit only after the topology and files close.
        try {
            runTopology(args);
        } catch (Throwable failure) {
            failure.printStackTrace(System.err);
            System.exit(1);
            return;
        }
        System.exit(0);
    }

    private static void runTopology(String[] args) throws Exception {
        if(args.length!=6)throw new IllegalArgumentException("input output init python script parallelism");
        int parallelism=Integer.parseInt(args[5]);
        int count=Files.readAllLines(Path.of(args[0]),StandardCharsets.UTF_8).size();
        Path directory=Path.of(args[1]).resolveSibling("storm-output");Files.createDirectory(directory);
        String initialization=Files.readString(Path.of(args[2]),StandardCharsets.UTF_8);
        TopologyBuilder topology=new TopologyBuilder();
        topology.setSpout("logical-partitions",new FileSpout(args[0],directory.toString()),1);
        topology.setBolt("production-python-row-kernel",new PythonBolt(args[3],args[4],initialization,directory.toString()),parallelism)
            .shuffleGrouping("logical-partitions");
        Config configuration=new Config();configuration.setDebug(false);configuration.setNumWorkers(1);
        configuration.setMaxTaskParallelism(parallelism);configuration.setMaxSpoutPending(parallelism);
        configuration.setMessageTimeoutSecs(1200);
        String name="role-"+UUID.randomUUID();
        try(LocalCluster cluster=new LocalCluster()) {
            cluster.submitTopology(name,configuration,topology.createTopology());
            long deadline=System.nanoTime()+TimeUnit.MINUTES.toNanos(25);
            while(true) {
                if(Files.exists(directory.resolve("failed")))throw new IOException(Files.readString(directory.resolve("failed")));
                boolean complete=true;
                for(int i=0;i<count;i++) complete &= Files.exists(directory.resolve("acked-"+i)) && Files.exists(directory.resolve("part-"+i+".json"));
                if(complete)break;
                if(System.nanoTime()>deadline)throw new IOException("Storm topology exceeded its deadline");
                Thread.sleep(100);
            }
            try(BufferedWriter writer=Files.newBufferedWriter(Path.of(args[1]),StandardCharsets.UTF_8)) {
                for(int i=0;i<count;i++) { writer.write(Files.readString(directory.resolve("part-"+i+".json")));writer.newLine(); }
            }
            new ObjectMapper().writeValue(directory.resolveSibling("storm_job.json").toFile(),
                Map.of("mode","LocalCluster","topology",name,"acknowledged_partitions",count,"parallelism",parallelism));
            cluster.killTopology(name);
        }
    }
}
