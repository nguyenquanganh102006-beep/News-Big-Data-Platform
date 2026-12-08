package news.roles;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.io.*;
import java.nio.charset.StandardCharsets;
import java.nio.file.*;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import org.apache.kafka.clients.admin.*;
import org.apache.kafka.clients.consumer.*;
import org.apache.kafka.clients.producer.*;
import org.apache.kafka.common.serialization.*;
import org.apache.kafka.streams.*;
import org.apache.kafka.streams.errors.StreamsUncaughtExceptionHandler;
import org.apache.kafka.streams.kstream.*;
import org.apache.kafka.streams.processor.api.*;

/** Local bounded adapter: auxiliary Kafka topics carry private file descriptors.
 * Owner retains raw journal/global dedup/matching. Kafka transactions do not make
 * external Python/file side effects exactly-once. Not a native ingest replacement.
 */
public final class KafkaStreamsRows {
    public static final class PythonRows extends ContextualFixedKeyProcessor<String,String,String> {
        private final String python,script,initialization,directory;
        private Process process;
        private BufferedWriter input;
        private BufferedReader output;
        private final ObjectMapper json=new ObjectMapper();
        public PythonRows(String python,String script,String initialization,String directory) {
            this.python=python;this.script=script;this.initialization=initialization;this.directory=directory;
        }
        private JsonNode exchange(String request) throws IOException {
            input.write(request);input.newLine();input.flush();
            String reply=output.readLine();
            if(reply==null)throw new IOException("Python kernel ended before response");
            JsonNode response=json.readTree(reply);
            if(!response.path("ok").asBoolean(false))throw new IOException("Python kernel failure: "+response);
            return response;
        }
        @Override public void init(FixedKeyProcessorContext<String,String> context) {
            super.init(context);
            try {
                process=new ProcessBuilder(python,script).redirectError(ProcessBuilder.Redirect.INHERIT).start();
                input=new BufferedWriter(new OutputStreamWriter(process.getOutputStream(),StandardCharsets.UTF_8));
                output=new BufferedReader(new InputStreamReader(process.getInputStream(),StandardCharsets.UTF_8));
                exchange(initialization);
            }catch(IOException error){throw new RuntimeException(error);}
        }
        @Override public void process(FixedKeyRecord<String,String> record) {
            try {
                Path requestFile=Path.of(record.value()).toAbsolutePath().normalize();
                Path root=Path.of(directory).toAbsolutePath().normalize();
                if(!requestFile.getParent().equals(root))throw new IOException("Unexpected request path");
                ObjectNode request=(ObjectNode)json.readTree(Files.readString(requestFile));
                request.put("kind","prepare");
                JsonNode response=exchange(request.toString());
                if(!Objects.equals(request.get("id"),response.get("id")))throw new IOException("Response ID differs");
                Path result=root.resolve("response-"+UUID.randomUUID()+".json");
                Files.writeString(result,response.toString(),StandardCharsets.UTF_8,StandardOpenOption.CREATE_NEW);
                context().forward(record.withValue(result.toString()));
            }catch(IOException error){throw new RuntimeException(error);}
        }
        @Override public void close() {
            if(process==null)return;
            try {
                if(process.isAlive())exchange("{\"id\":\"close\",\"kind\":\"close\"}");
                if(input!=null)input.close();if(output!=null)output.close();
                if(!process.waitFor(5,TimeUnit.SECONDS))process.destroyForcibly();
            }catch(Exception error){process.destroyForcibly();}
        }
    }

    public static void main(String[] args) throws Exception {
        if(args.length!=6)throw new IllegalArgumentException("input output init python script parallelism");
        int parallelism=Integer.parseInt(args[5]);
        String broker=System.getenv().getOrDefault("ROLE_KAFKA_BOOTSTRAP","kafka:9092");
        String name="role-sdk-"+UUID.randomUUID();
        String inputTopic=name+"-in",outputTopic=name+"-out";
        Path root=Path.of(args[1]).toAbsolutePath().getParent().resolve("kafkastreams-handoff");
        Files.createDirectory(root);
        List<String> requests=Files.readAllLines(Path.of(args[0]),StandardCharsets.UTF_8);
        String initialization=Files.readString(Path.of(args[2]),StandardCharsets.UTF_8);
        Properties config=new Properties();
        config.put(StreamsConfig.APPLICATION_ID_CONFIG,name);
        config.put(StreamsConfig.BOOTSTRAP_SERVERS_CONFIG,broker);
        config.put(StreamsConfig.NUM_STREAM_THREADS_CONFIG,parallelism);
        config.put(StreamsConfig.PROCESSING_GUARANTEE_CONFIG,StreamsConfig.EXACTLY_ONCE_V2);
        config.put(StreamsConfig.COMMIT_INTERVAL_MS_CONFIG,100);
        config.put(StreamsConfig.STATE_DIR_CONFIG,root.resolve("state").toString());
        config.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG,"earliest");
        config.put(ConsumerConfig.MAX_POLL_INTERVAL_MS_CONFIG,1500000);
        config.put(ProducerConfig.TRANSACTION_TIMEOUT_CONFIG,600000);
        StreamsBuilder builder=new StreamsBuilder();
        builder.stream(inputTopic,Consumed.with(Serdes.String(),Serdes.String()))
            .processValues(()->new PythonRows(args[3],args[4],initialization,root.toString()))
            .to(outputTopic,Produced.with(Serdes.String(),Serdes.String()));
        AtomicReference<Throwable> failure=new AtomicReference<>();
        try(Admin admin=Admin.create(Map.of(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG,broker))) {
            admin.createTopics(List.of(new NewTopic(inputTopic,parallelism,(short)1),new NewTopic(outputTopic,parallelism,(short)1))).all().get(60,TimeUnit.SECONDS);
            try(KafkaStreams streams=new KafkaStreams(builder.build(),config)) {
                streams.setUncaughtExceptionHandler(error->{failure.compareAndSet(null,error);return StreamsUncaughtExceptionHandler.StreamThreadExceptionResponse.SHUTDOWN_APPLICATION;});
                Properties producerConfig=new Properties();
                producerConfig.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG,broker);
                producerConfig.put(ProducerConfig.ACKS_CONFIG,"all");
                producerConfig.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG,true);
                Properties consumerConfig=new Properties();
                consumerConfig.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG,broker);
                consumerConfig.put(ConsumerConfig.GROUP_ID_CONFIG,name+"-results");
                consumerConfig.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG,"earliest");
                consumerConfig.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG,false);
                consumerConfig.put(ConsumerConfig.ISOLATION_LEVEL_CONFIG,"read_committed");
                try(KafkaProducer<String,String> producer=new KafkaProducer<>(producerConfig,new StringSerializer(),new StringSerializer());
                    KafkaConsumer<String,String> consumer=new KafkaConsumer<>(consumerConfig,new StringDeserializer(),new StringDeserializer())) {
                    consumer.subscribe(List.of(outputTopic));
                    for(int i=0;i<requests.size();i++) {
                        Path file=root.resolve("request-"+i+".json");
                        Files.writeString(file,requests.get(i),StandardCharsets.UTF_8,StandardOpenOption.CREATE_NEW);
                        producer.send(new ProducerRecord<>(inputTopic,i%parallelism,Integer.toString(i),file.toString())).get(60,TimeUnit.SECONDS);
                    }
                    streams.start();
                    Map<Integer,String> replies=new TreeMap<>();
                    ObjectMapper json=new ObjectMapper();
                    long deadline=System.nanoTime()+TimeUnit.MINUTES.toNanos(25);
                    while(replies.size()<requests.size()) {
                        if(failure.get()!=null)throw new IOException("Kafka Streams worker failed",failure.get());
                        if(System.nanoTime()>deadline)throw new IOException("Kafka Streams exceeded deadline");
                        for(ConsumerRecord<String,String> record:consumer.poll(Duration.ofMillis(200))) {
                            Path file=Path.of(record.value()).toAbsolutePath().normalize();
                            if(!file.getParent().equals(root))throw new IOException("Unexpected result path");
                            String response=Files.readString(file,StandardCharsets.UTF_8);
                            int id=json.readTree(response).path("id").asInt(-1);
                            if(id<0||id>=requests.size()||!record.key().equals(Integer.toString(id)))throw new IOException("Unexpected result ID");
                            if(replies.putIfAbsent(id,response)!=null)throw new IOException("Repeated committed partition result");
                        }
                    }
                    try(BufferedWriter writer=Files.newBufferedWriter(Path.of(args[1]),StandardCharsets.UTF_8)) {
                        for(String response:replies.values()){writer.write(response);writer.newLine();}
                    }
                    json.writeValue(root.resolveSibling("kafkastreams_job.json").toFile(),Map.of(
                        "application_id",name,"input_topic",inputTopic,"output_topic",outputTopic,
                        "committed_partition_results",replies.size(),"parallelism",parallelism,
                        "mode","local bounded Kafka Streams with private file handoff",
                        "processing_guarantee","exactly_once_v2 for Kafka records; external files/Python not transactional"));
                }finally{streams.close(Duration.ofSeconds(30));}
            }finally{
                // Only auxiliary topics created by this invocation are owned here.
                admin.deleteTopics(List.of(inputTopic,outputTopic)).all().get(60,TimeUnit.SECONDS);
            }
        }
    }
}
