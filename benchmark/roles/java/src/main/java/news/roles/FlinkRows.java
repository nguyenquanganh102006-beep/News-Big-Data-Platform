package news.roles;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.io.*;
import java.nio.charset.StandardCharsets;
import java.nio.file.*;
import java.util.*;
import java.util.concurrent.TimeUnit;
import org.apache.flink.api.common.RuntimeExecutionMode;
import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.api.common.functions.RichMapFunction;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.util.CloseableIterator;

/** Bounded DataStream job per logical owner frame. Not a Kafka source replacement. */
public final class FlinkRows {
    public static final class PythonRows extends RichMapFunction<String,String> {
        private final String python, script, init, responseDirectory;
        private transient Process process;
        private transient BufferedWriter input;
        private transient BufferedReader output;
        private transient ObjectMapper json;
        public PythonRows(String python, String script, String init, String responseDirectory) {
            this.python=python; this.script=script; this.init=init;
            this.responseDirectory=responseDirectory;
        }
        private JsonNode exchange(String message) throws Exception {
            input.write(message); input.newLine(); input.flush();
            String response=output.readLine();
            if (response==null) throw new IOException("Python kernel ended before response");
            JsonNode result=json.readTree(response);
            if (!result.path("ok").asBoolean(false)) throw new IOException("Python kernel error: "+result);
            return result;
        }
        @Override public void open(OpenContext context) throws Exception {
            json=new ObjectMapper();
            process=new ProcessBuilder(python,script).redirectError(ProcessBuilder.Redirect.INHERIT).start();
            input=new BufferedWriter(new OutputStreamWriter(process.getOutputStream(),StandardCharsets.UTF_8));
            output=new BufferedReader(new InputStreamReader(process.getInputStream(),StandardCharsets.UTF_8));
            exchange(init);
        }
        @Override public String map(String value) throws Exception {
            ObjectNode request=(ObjectNode)json.readTree(value);
            request.put("kind","prepare_file");
            Path result=Path.of(responseDirectory).resolve(UUID.randomUUID()+".json");
            request.put("output_path",result.toString());
            JsonNode response=exchange(request.toString());
            if (!Objects.equals(request.get("id"),response.get("id"))) throw new IOException("Response ID differs");
            if (!result.toString().equals(response.path("output_path").asText()) || !Files.isRegularFile(result))
                throw new IOException("Missing or unexpected Python response file");
            return result.toString();
        }
        @Override public void close() throws Exception {
            if (process!=null) {
                try { if (process.isAlive()) exchange("{\"kind\":\"close\",\"id\":\"close\"}"); }
                finally {
                    if (input!=null) input.close();
                    if (output!=null) output.close();
                    if (!process.waitFor(5,TimeUnit.SECONDS)) process.destroyForcibly();
                }
            }
        }
    }

    private static List<String> stageRequests(Path input,Path root) throws Exception {
        List<String> descriptors=new ArrayList<>();ObjectMapper json=new ObjectMapper();
        try(BufferedReader reader=Files.newBufferedReader(input,StandardCharsets.UTF_8)) {
            String line;int id=0;
            while((line=reader.readLine())!=null) {
                Path file=root.resolve("flink-request-"+id+".json");
                Files.writeString(file,line,StandardCharsets.UTF_8,StandardOpenOption.CREATE_NEW);
                descriptors.add(json.createObjectNode().put("id",id).put("input_path",file.toString()).toString());
                id++;
            }
        }
        return descriptors;
    }

    public static void main(String[] args) throws Exception {
        if (args.length!=6) throw new IllegalArgumentException("input output init python script parallelism");
        Path root=Path.of(args[1]).toAbsolutePath().getParent();
        List<String> batches=stageRequests(Path.of(args[0]),root);
        ObjectNode initialization=(ObjectNode)new ObjectMapper().readTree(Files.readString(Path.of(args[2]),StandardCharsets.UTF_8));
        initialization.put("io_root",root.toString());
        String init=initialization.toString();
        String script=Path.of(args[4]).resolveSibling("row_file_server.py").toString();
        int parallelism=Integer.parseInt(args[5]);
        Path responses=Path.of(args[1]).toAbsolutePath().getParent().resolve("flink-responses");
        Files.createDirectory(responses);
        Configuration configuration=new Configuration();
        configuration.setString("restart-strategy.type","none");
        configuration.setString("taskmanager.numberOfTaskSlots",Integer.toString(parallelism));
        configuration.setString("taskmanager.memory.process.size","1024m");
        configuration.setString("jobmanager.memory.process.size","512m");
        try (StreamExecutionEnvironment environment=StreamExecutionEnvironment.getExecutionEnvironment(configuration)) {
            environment.setParallelism(parallelism);
            environment.setRuntimeMode(RuntimeExecutionMode.STREAMING);
            var prepared=environment.fromData(batches,Types.STRING).setParallelism(1).rebalance()
                .map(new PythonRows(args[3],script,init,responses.toString())).returns(Types.STRING)
                .name("production-python-row-kernel").setParallelism(parallelism);
            try (CloseableIterator<String> results=prepared.executeAndCollect();
                 BufferedWriter writer=Files.newBufferedWriter(Path.of(args[1]),StandardCharsets.UTF_8)) {
                while (results.hasNext()) {
                    Path result=Path.of(results.next()).toAbsolutePath().normalize();
                    if (!result.getParent().equals(responses)) throw new IOException("Unexpected response path");
                    try(Reader reader=Files.newBufferedReader(result,StandardCharsets.UTF_8)) { reader.transferTo(writer); }
                    writer.newLine();
                    Files.delete(result);
                }
            }
        }
    }
}
