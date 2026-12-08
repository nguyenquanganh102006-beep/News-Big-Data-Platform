package news.roles;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.io.*;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.util.*;
import java.util.concurrent.TimeUnit;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.io.*;
import org.apache.hadoop.mapreduce.*;
import org.apache.hadoop.mapreduce.lib.input.FileInputFormat;
import org.apache.hadoop.mapreduce.lib.input.TextInputFormat;
import org.apache.hadoop.mapreduce.lib.output.FileOutputFormat;
import org.apache.hadoop.mapreduce.lib.output.TextOutputFormat;

/** Local MapReduce framework, not YARN/HDFS or a distributed cluster claim. */
public final class HadoopRows {
    public static final class PythonMap extends Mapper<LongWritable,Text,NullWritable,Text> {
        private Process process;
        private BufferedWriter input;
        private BufferedReader output;
        private ObjectMapper json;
        private JsonNode exchange(String message) throws IOException {
            input.write(message); input.newLine(); input.flush();
            String response=output.readLine();
            if(response==null) throw new IOException("Python kernel ended before response");
            JsonNode result=json.readTree(response);
            if(!result.path("ok").asBoolean(false)) throw new IOException("Python kernel error: "+result);
            return result;
        }
        @Override protected void setup(Context context) throws IOException {
            Configuration conf=context.getConfiguration();
            json=new ObjectMapper();
            process=new ProcessBuilder(conf.get("role.python"),conf.get("role.script"))
                .redirectError(ProcessBuilder.Redirect.INHERIT).start();
            input=new BufferedWriter(new OutputStreamWriter(process.getOutputStream(),StandardCharsets.UTF_8));
            output=new BufferedReader(new InputStreamReader(process.getInputStream(),StandardCharsets.UTF_8));
            exchange(conf.get("role.init"));
        }
        @Override protected void map(LongWritable offset,Text value,Context context) throws IOException,InterruptedException {
            ObjectNode request=(ObjectNode)json.readTree(value.toString());
            request.put("kind","prepare");
            JsonNode response=exchange(request.toString());
            if(!Objects.equals(request.get("id"),response.get("id"))) throw new IOException("Response ID differs");
            context.write(NullWritable.get(),new Text(response.toString()));
        }
        @Override protected void cleanup(Context context) throws IOException,InterruptedException {
            if(process!=null) {
                try { if(process.isAlive()) exchange("{\"kind\":\"close\",\"id\":\"close\"}"); }
                finally {
                    if(input!=null) input.close();
                    if(output!=null) output.close();
                    if(!process.waitFor(5,TimeUnit.SECONDS)) process.destroyForcibly();
                }
            }
        }
    }

    public static void main(String[] args) throws Exception {
        if(args.length!=6) throw new IllegalArgumentException("input output-directory init python script parallelism");
        java.nio.file.Path output=java.nio.file.Path.of(args[1]);
        java.nio.file.Path input=output.resolveSibling("hadoop-input");
        Files.createDirectory(input);
        int index=0;
        // One logical partition per file; no splitting a JSON record across tasks.
        for(String line:Files.readAllLines(java.nio.file.Path.of(args[0]),StandardCharsets.UTF_8))
            Files.writeString(input.resolve(String.format("partition-%05d.jsonl",index++)),line+"\n",StandardCharsets.UTF_8);
        Configuration conf=new Configuration();
        conf.set("mapreduce.framework.name","local");
        conf.set("fs.defaultFS","file:///");
        conf.setInt("mapreduce.local.map.tasks.maximum",Integer.parseInt(args[5]));
        conf.setInt("mapreduce.input.linerecordreader.line.maxlength",Integer.MAX_VALUE);
        conf.set("role.python",args[3]); conf.set("role.script",args[4]);
        conf.set("role.init",Files.readString(java.nio.file.Path.of(args[2]),StandardCharsets.UTF_8));
        Job job=Job.getInstance(conf,"production-python-row-kernel");
        job.setJarByClass(HadoopRows.class);
        job.setMapperClass(PythonMap.class);
        job.setNumReduceTasks(0);
        job.setInputFormatClass(TextInputFormat.class);
        job.setOutputFormatClass(TextOutputFormat.class);
        job.setOutputKeyClass(NullWritable.class); job.setOutputValueClass(Text.class);
        FileInputFormat.addInputPath(job,new Path(input.toUri()));
        FileOutputFormat.setOutputPath(job,new Path(output.toUri()));
        if(!job.waitForCompletion(true)) throw new IOException("MapReduce job failed");
        Map<String,Object> proof=new LinkedHashMap<>();
        proof.put("job_id",job.getJobID().toString());
        proof.put("framework","local"); proof.put("filesystem","file:///");
        proof.put("map_input_records",job.getCounters().findCounter(TaskCounter.MAP_INPUT_RECORDS).getValue());
        proof.put("map_output_records",job.getCounters().findCounter(TaskCounter.MAP_OUTPUT_RECORDS).getValue());
        new ObjectMapper().writeValue(output.resolveSibling("hadoop_job.json").toFile(),proof);
    }
}
