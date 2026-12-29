import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.restartstrategy.RestartStrategies;
import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.api.common.typeinfo.TypeHint;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.api.java.tuple.Tuple3;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer;
import org.apache.flink.connector.kafka.source.reader.deserializer.KafkaRecordDeserializationSchema;
import org.apache.flink.streaming.api.environment.CheckpointConfig;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.KeyedProcessFunction;
import org.apache.flink.util.Collector;
import org.apache.flink.kafka.shaded.org.apache.kafka.clients.consumer.ConsumerRecord;

/** Single-machine Flink mini-cluster. The Kafka partition is the ordering key.
 * The full event index lives in the common Python sink, never sharded by event.
 */
public class FlinkBridge {
    static class Records implements KafkaRecordDeserializationSchema<Tuple3<Integer, Long, byte[]>> {
        public void deserialize(ConsumerRecord<byte[], byte[]> r, Collector<Tuple3<Integer, Long, byte[]>> out) {
            if (r.partition() != 0) throw new IllegalStateException("expected one partition");
            out.collect(Tuple3.of(r.partition(), r.offset(), r.value()));
        }

        public TypeInformation<Tuple3<Integer, Long, byte[]>> getProducedType() {
            return TypeInformation.of(new TypeHint<Tuple3<Integer, Long, byte[]>>() {});
        }
    }

    static class Apply extends KeyedProcessFunction<Integer, Tuple3<Integer, Long, byte[]>, Long> {
        private final String url;
        private transient HttpClient client;
        private transient ValueState<Long> lastAck;

        Apply(String url) { this.url = url; }

        private void post(String path, byte[] bytes) throws Exception {
            HttpRequest req = HttpRequest.newBuilder(URI.create(url + path))
                .timeout(Duration.ofMinutes(5)).POST(HttpRequest.BodyPublishers.ofByteArray(bytes)).build();
            int status = client.send(req, HttpResponse.BodyHandlers.discarding()).statusCode();
            if (status != 204) throw new IllegalStateException("sink response " + status);
        }

        @Override
        public void open(Configuration ignored) throws Exception {
            client = HttpClient.newBuilder().version(HttpClient.Version.HTTP_1_1).build();
            lastAck = getRuntimeContext().getState(new ValueStateDescriptor<>("last-durable-offset", Long.class));
            if (getRuntimeContext().getIndexOfThisSubtask() == 0) post("/ready", new byte[0]);
        }

        @Override
        public void processElement(Tuple3<Integer, Long, byte[]> record, Context ctx, Collector<Long> out)
                throws Exception {
            Long previous = lastAck.value();
            long offset = record.f1;
            if (previous != null && offset <= previous) return;
            if (offset != (previous == null ? 0L : previous + 1))
                throw new IllegalStateException("gap in replay topic at " + offset);
            // Blocking ACK holds the checkpoint barrier until the writer is durable.
            // A crash after ACK but before checkpoint can replay into the same idempotent sink.
            post("/data/" + offset, record.f2);
            lastAck.update(offset);
            out.collect(offset);
        }
    }

    public static void main(String[] args) throws Exception {
        ProcessHandle.of(Long.parseLong(args[6])).orElseThrow().onExit()
            .thenRun(() -> Runtime.getRuntime().halt(1));
        Configuration conf = new Configuration();
        if (!args[5].isEmpty()) conf.setString("execution.savepoint.path", args[5]);
        int slots = Integer.parseInt(args[4]);
        StreamExecutionEnvironment env = StreamExecutionEnvironment.createLocalEnvironment(slots, conf);
        env.setParallelism(slots);
        env.setRestartStrategy(RestartStrategies.noRestart());
        env.enableCheckpointing(1000L);
        env.getCheckpointConfig().setCheckpointStorage(args[2]);
        env.getCheckpointConfig().setExternalizedCheckpointCleanup(
            CheckpointConfig.ExternalizedCheckpointCleanup.RETAIN_ON_CANCELLATION);
        env.getCheckpointConfig().setCheckpointTimeout(300_000L);
        KafkaSource<Tuple3<Integer, Long, byte[]>> kafka =
            KafkaSource.<Tuple3<Integer, Long, byte[]>>builder()
            .setBootstrapServers("kafka:9092").setTopics(args[0]).setGroupId(args[1])
            .setProperty("enable.auto.commit", "false")
            .setProperty("commit.offsets.on.checkpoint", "true")
            .setStartingOffsets(OffsetsInitializer.earliest())
            .setDeserializer(new Records()).build();
        env.fromSource(kafka, WatermarkStrategy.noWatermarks(), "Kafka replay")
            .uid("replay-source")
            .keyBy(row -> row.f0)
            .process(new Apply(args[3])).name("A2 durable writer").uid("durable-offset")
            .addSink(new org.apache.flink.streaming.api.functions.sink.DiscardingSink<>())
            .name("consume acknowledgments").uid("discard-ack");
        env.execute("Phase 3 Kafka to A2");
    }
}
