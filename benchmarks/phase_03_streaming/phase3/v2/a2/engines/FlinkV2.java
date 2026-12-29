import java.io.ByteArrayOutputStream;
import java.io.DataOutputStream;
import java.net.URI;
import java.nio.ByteBuffer;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;

import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.restartstrategy.RestartStrategies;
import org.apache.flink.api.common.state.ListState;
import org.apache.flink.api.common.state.ListStateDescriptor;
import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.api.common.typeinfo.TypeHint;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.api.java.tuple.Tuple3;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer;
import org.apache.flink.connector.kafka.source.reader.deserializer.KafkaRecordDeserializationSchema;
import org.apache.flink.kafka.shaded.org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.flink.runtime.state.KeyGroupRangeAssignment;
import org.apache.flink.streaming.api.environment.CheckpointConfig;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.KeyedProcessFunction;
import org.apache.flink.streaming.api.functions.sink.DiscardingSink;
import org.apache.flink.util.Collector;

/** Kafka ordering is per partition. No semantic candidate is discarded or routed here. */
public class FlinkV2 {
    private static final int MAX_PARALLELISM = 128;

    static class Records implements KafkaRecordDeserializationSchema<Tuple3<Integer, Long, byte[]>> {
        private final int[] keys;

        Records(int partitions, int slots) {
            // keyBy(Integer) hashes small adjacent numbers to potentially the
            // same task. Use a distinct key targeting p % slots for every p.
            keys = new int[partitions];
            int k = 0;
            for (int p = 0; p < partitions; p++) {
                while (KeyGroupRangeAssignment.assignKeyToParallelOperator(
                    k, MAX_PARALLELISM, slots) != p % slots) k++;
                keys[p] = k++;
            }
        }

        public void deserialize(ConsumerRecord<byte[], byte[]> r, Collector<Tuple3<Integer, Long, byte[]>> out) {
            // Keep the actual Kafka coordinates and untouched envelope together.
            // The routing key is deliberately *not* used as a partition id.
            byte[] framed = ByteBuffer.allocate(12 + r.value().length)
                .putInt(r.partition()).putLong(r.offset()).put(r.value()).array();
            out.collect(Tuple3.of(keys[r.partition()], r.offset(), framed));
        }

        public TypeInformation<Tuple3<Integer, Long, byte[]>> getProducedType() {
            return TypeInformation.of(new TypeHint<Tuple3<Integer, Long, byte[]>>() {});
        }
    }

    static class Batches extends KeyedProcessFunction<Integer, Tuple3<Integer, Long, byte[]>, Long> {
        private final String url;
        private final int limit;
        private final long delay;
        private transient HttpClient client;
        private transient ListState<byte[]> pending;
        private transient ValueState<Integer> count;
        private transient ValueState<Long> last;
        private transient ValueState<Long> deadline;

        Batches(String url, int limit, long delay) {
            this.url = url;
            this.limit = limit;
            this.delay = delay;
        }

        private void post(String path, byte[] bytes) throws Exception {
            HttpRequest req = HttpRequest.newBuilder(URI.create(url + path))
                .timeout(Duration.ofMinutes(5)).POST(HttpRequest.BodyPublishers.ofByteArray(bytes)).build();
            int status = client.send(req, HttpResponse.BodyHandlers.discarding()).statusCode();
            if (status != 204) throw new IllegalStateException("durable inbox response " + status);
        }

        @Override
        public void open(Configuration ignored) throws Exception {
            client = HttpClient.newBuilder().version(HttpClient.Version.HTTP_1_1).build();
            pending = getRuntimeContext().getListState(new ListStateDescriptor<>("pending", byte[].class));
            count = getRuntimeContext().getState(new ValueStateDescriptor<>("count", Integer.class));
            last = getRuntimeContext().getState(new ValueStateDescriptor<>("last", Long.class));
            deadline = getRuntimeContext().getState(new ValueStateDescriptor<>("deadline", Long.class));
            post("/ready/" + getRuntimeContext().getIndexOfThisSubtask(), new byte[0]);
        }

        private void flush(Collector<Long> out) throws Exception {
            ByteArrayOutputStream bytes = new ByteArrayOutputStream();
            try (DataOutputStream data = new DataOutputStream(bytes)) {
                for (byte[] item : pending.get()) {
                    data.writeInt(item.length);
                    data.write(item);
                }
            }
            // A pre-ACK crash restores the previous checkpoint (including
            // buffered records and timers). Replays are safe only because
            // the inbox is durable and idempotent across duplicate requests.
            post("/submit", bytes.toByteArray());
            pending.clear();
            count.clear();
            deadline.clear();
            out.collect(last.value());
        }

        @Override
        public void processElement(Tuple3<Integer, Long, byte[]> record, Context ctx, Collector<Long> out)
                throws Exception {
            Long previous = last.value();
            long offset = record.f1;
            // The source restores its own offsets. Any replay still has to
            // reach the journal so it can verify the message fingerprint.
            if (offset > (previous == null ? 0L : previous + 1))
                throw new IllegalStateException("gap in fresh replay topic at " + offset);
            int n = count.value() == null ? 0 : count.value();
            pending.add(record.f2);
            last.update(previous == null ? offset : Math.max(previous,offset));
            count.update(n + 1);
            if (n + 1 >= limit) {
                if (deadline.value() != null) ctx.timerService().deleteProcessingTimeTimer(deadline.value());
                flush(out);
            } else if (n == 0) {
                long due = ctx.timerService().currentProcessingTime() + delay;
                deadline.update(due);
                ctx.timerService().registerProcessingTimeTimer(due);
            }
        }

        @Override
        public void onTimer(long timestamp, OnTimerContext ctx, Collector<Long> out) throws Exception {
            if (deadline.value() != null && deadline.value() == timestamp) flush(out);
        }
    }

    public static void main(String[] args) throws Exception {
        ProcessHandle.of(Long.parseLong(args[6])).orElseThrow().onExit()
            .thenRun(() -> Runtime.getRuntime().halt(1));
        Configuration conf = new Configuration();
        if (!args[5].isEmpty()) conf.setString("execution.savepoint.path", args[5]);
        int slots = Integer.parseInt(args[4]);
        int partitions = Integer.parseInt(args[7]);
        int batch = Integer.parseInt(args[8]);
        long delay = Long.parseLong(args[9]);
        StreamExecutionEnvironment env = StreamExecutionEnvironment.createLocalEnvironment(slots, conf);
        env.setParallelism(slots);
        env.setRestartStrategy(RestartStrategies.noRestart());
        env.enableCheckpointing(Long.parseLong(args[10]));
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
            .setDeserializer(new Records(partitions, slots)).build();
        // Processing-time flush is independent of article publication time.
        // Never drop a late article by watermark or TTL.
        env.fromSource(kafka, WatermarkStrategy
            .<Tuple3<Integer, Long, byte[]>>forBoundedOutOfOrderness(Duration.ofHours(4))
            .withTimestampAssigner((record, kafkaTime) -> {
                String prefix = new String(record.f2, 12, Math.min(1024,record.f2.length-12),
                                           java.nio.charset.StandardCharsets.UTF_8);
                String marker = "\"original_event_time\": \"";
                int start = prefix.indexOf(marker);
                if (start < 0) throw new IllegalArgumentException("missing publication timestamp");
                start += marker.length();
                return java.time.OffsetDateTime.parse(prefix.substring(start, prefix.indexOf('"', start))
                        .replace(' ', 'T')).toInstant().toEpochMilli();
            }).withIdleness(Duration.ofSeconds(5)), "Kafka replay")
            .uid("a2live-source")
            .keyBy(row -> row.f0)
            .process(new Batches(args[3], batch, delay)).setMaxParallelism(MAX_PARALLELISM)
            .name("Keyed inbox batches").uid("a2live-batches")
            .addSink(new DiscardingSink<>()).name("consume acknowledgments").uid("a2live-ack");
        env.execute("Phase 3 A2 live Kafka to durable inbox");
    }
}
