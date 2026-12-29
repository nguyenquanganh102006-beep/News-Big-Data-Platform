package org.newsplatform;

import java.lang.management.ManagementFactory;
import java.lang.management.ThreadMXBean;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.OffsetDateTime;
import java.util.NavigableMap;
import java.util.List;
import java.util.TreeMap;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.rabbitmq.client.Channel;
import com.rabbitmq.client.Connection;
import com.rabbitmq.client.ConnectionFactory;
import com.rabbitmq.client.GetResponse;
import org.apache.flink.api.common.restartstrategy.RestartStrategies;
import org.apache.flink.api.common.state.CheckpointListener;
import org.apache.flink.api.common.state.ListState;
import org.apache.flink.api.common.state.ListStateDescriptor;
import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.api.common.state.StateTtlConfig;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.time.Time;
import org.apache.flink.api.java.tuple.Tuple3;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.runtime.state.FunctionInitializationContext;
import org.apache.flink.runtime.state.FunctionSnapshotContext;
import org.apache.flink.streaming.api.CheckpointingMode;
import org.apache.flink.streaming.api.TimerService;
import org.apache.flink.streaming.api.checkpoint.CheckpointedFunction;
import org.apache.flink.streaming.api.environment.CheckpointConfig;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.KeyedProcessFunction;
import org.apache.flink.streaming.api.functions.sink.DiscardingSink;
import org.apache.flink.streaming.api.functions.sink.RichSinkFunction;
import org.apache.flink.streaming.api.functions.source.RichSourceFunction;
import org.apache.flink.util.Collector;

public final class Phase7Stream {
    private static final String QUEUE = "a2.phase7.articles";
    private static final ObjectMapper JSON = new ObjectMapper();
    private static final boolean PROFILE = "1".equals(System.getenv("PHASE77_PROFILE"));
    private static final ThreadMXBean THREADS = PROFILE ? ManagementFactory.getThreadMXBean() : null;

    private static long cpu() {
        return PROFILE && THREADS.isCurrentThreadCpuTimeSupported() && THREADS.isThreadCpuTimeEnabled()
                ? THREADS.getCurrentThreadCpuTime() : -1;
    }

    private static void elapsed(String stage, long started, long cpuStarted) {
        long nanos = System.nanoTime() - started;
        long endCpu = cpu();
        String threadTime = cpuStarted < 0 || endCpu < 0 ? "" :
                ",\"cpu_ms\":" + ((endCpu - cpuStarted) / 1e6);
        System.err.println("P77 {\"stage\":\"" + stage + "\",\"wall_ms\":" + (nanos / 1e6) + threadTime
                + ",\"end_ms\":" + System.currentTimeMillis() + "}");
    }

    // Queue and checkpoint spans cross threads or hosts and have no local CPU time.
    private static void waitMetric(String stage, long millis, String fields) {
        System.err.println("P77 {\"stage\":\"" + stage + "\",\"wall_ms\":" + millis + fields
                + ",\"end_ms\":" + System.currentTimeMillis() + "}");
    }

    static final int MAX_BATCH_BYTES = 16 * 1024 * 1024;
    static final int MAX_ARTICLE_BYTES = 8 * 1024 * 1024;
    static final int MAX_RECORDS = 64;

    static long restoredNext(ListState<Long> state) throws Exception {
        long result = 1;
        for (long saved : state.get()) result = saved;
        return result;
    }

    static abstract class RabbitSource<T> extends RichSourceFunction<T>
            implements CheckpointedFunction, CheckpointListener {
        private final String broker;
        private final int backlog;
        private volatile boolean running = true;
        private transient Object checkpointLock;
        private transient Channel channel;
        private transient NavigableMap<Long, Long> pending;
        private transient NavigableMap<Long, Long> checkpointStarts;
        private transient long emitted;
        private transient long acknowledged;
        private transient ListState<Long> sourceState;
        private transient long next;
        private transient NavigableMap<Long, Integer> sizes;
        private transient int inFlightBytes;

        RabbitSource(String broker, int backlog) {
            this.broker = broker;
            this.backlog = backlog;
        }

        @Override
        public void initializeState(FunctionInitializationContext context) throws Exception {
            // Delivery tags are channel-local. Unacknowledged messages return
            // through RabbitMQ after any restore, using their stable message IDs.
            pending = new TreeMap<>();
            sizes = new TreeMap<>();
            if (this instanceof BatchSource) {
                sourceState = context.getOperatorStateStore().getListState(
                        new ListStateDescriptor<>("next-source-sequence", Long.class));
                next = restoredNext(sourceState);
            }
            if (PROFILE) checkpointStarts = new TreeMap<>();
        }

        abstract T record(long sequence, long received, byte[] payload);

        @Override
        public void run(SourceContext<T> context) throws Exception {
            checkpointLock = context.getCheckpointLock();
            ConnectionFactory factory = new ConnectionFactory();
            factory.setUri(broker);
            // Pika treats the Compose URI's trailing slash as the default
            // virtual host. The Java client interprets it as an empty name.
            if ("/".equals(URI.create(broker).getPath())) factory.setVirtualHost("/");
            factory.setAutomaticRecoveryEnabled(false);
            factory.setRequestedHeartbeat(20);
            factory.setConnectionTimeout(5000);
            try (Connection connection = factory.newConnection(); Channel opened = connection.createChannel()) {
                channel = opened;
                channel.queueDeclare(QUEUE, true, false, false, null);
                while (running) {
                    boolean fetched = false;
                    synchronized (checkpointLock) {
                        if (emitted - acknowledged < backlog && inFlightBytes < MAX_BATCH_BYTES) {
                            long started = PROFILE ? System.nanoTime() : 0;
                            long cpuStarted = cpu();
                            GetResponse item = channel.basicGet(QUEUE, false);
                            if (item != null) {
                                long received = System.currentTimeMillis();
                                if (PROFILE) {
                                    elapsed("rabbit_basic_get", started, cpuStarted);
                                    var headers = item.getProps().getHeaders();
                                    if (headers != null && headers.get("x-phase77-published-ms") instanceof Number sent) {
                                        waitMetric("rabbit_queue_wait", received - sent.longValue(),
                                                ",\"ready\":" + item.getMessageCount() + ",\"redelivered\":"
                                                        + (item.getEnvelope().isRedeliver() ? 1 : 0));
                                    }
                                }
                                context.collect(record(next, received, item.getBody()));
                                next++;
                                emitted = item.getEnvelope().getDeliveryTag();
                                if (sourceState != null) {
                                    sizes.put(emitted, item.getBody().length);
                                    inFlightBytes += item.getBody().length;
                                }
                                fetched = true;
                            }
                        }
                    }
                    if (!fetched) Thread.sleep(100);
                }
            }
        }

        @Override
        public void snapshotState(FunctionSnapshotContext context) throws Exception {
            if (sourceState != null) sourceState.update(List.of(next));
            pending.put(context.getCheckpointId(), emitted);
            if (PROFILE) checkpointStarts.put(context.getCheckpointId(), context.getCheckpointTimestamp());
        }

        @Override
        public void notifyCheckpointComplete(long checkpoint) throws Exception {
            synchronized (checkpointLock) {
                var completed = pending.floorEntry(checkpoint);
                long before = acknowledged;
                if (completed != null && completed.getValue() > acknowledged) {
                    channel.basicAck(completed.getValue(), true);
                    acknowledged = completed.getValue();
                    var confirmed = sizes.headMap(acknowledged, true);
                    for (int bytes : confirmed.values()) inFlightBytes -= bytes;
                    confirmed.clear();
                }
                pending.headMap(checkpoint, true).clear();
                if (PROFILE) {
                    Long started = checkpointStarts.get(checkpoint);
                    if (started != null) waitMetric("flink_checkpoint_ack", System.currentTimeMillis() - started,
                            ",\"checkpoint\":" + checkpoint + ",\"acked\":" + (acknowledged - before));
                    checkpointStarts.headMap(checkpoint, true).clear();
                }
            }
        }

        @Override
        public void notifyCheckpointAborted(long checkpoint) {
            synchronized (checkpointLock) {
                pending.remove(checkpoint);
                if (PROFILE) checkpointStarts.remove(checkpoint);
            }
        }

        @Override
        public void cancel() {
            running = false;
        }
    }

    static final class LegacySource extends RabbitSource<String> {
        LegacySource(String broker) { super(broker, MAX_RECORDS); }

        @Override
        String record(long sequence, long received, byte[] payload) {
            String body = new String(payload, StandardCharsets.UTF_8);
            return PROFILE ? received + ":" + body : body;
        }
    }

    static final class BatchSource extends RabbitSource<Tuple3<Long, Long, byte[]>> {
        BatchSource(String broker) { super(broker, MAX_RECORDS); }

        @Override
        Tuple3<Long, Long, byte[]> record(long sequence, long received, byte[] payload) {
            if (payload.length > MAX_ARTICLE_BYTES) throw new IllegalArgumentException("Oversize delivery");
            return Tuple3.of(sequence, received, payload);
        }
    }

    private static ValueStateDescriptor<Long> publicationState() {
        ValueStateDescriptor<Long> descriptor = new ValueStateDescriptor<>("latest-publication-ms", Long.class);
        descriptor.enableTimeToLive(StateTtlConfig.newBuilder(Duration.ofDays(4)).build());
        return descriptor;
    }

    static boolean isLate(Long published, long watermark, Long previous) {
        return published != null && published != Long.MIN_VALUE &&
                (published <= watermark || (previous != null && published < previous));
    }

    static final class MarkLate extends KeyedProcessFunction<String, Tuple3<Long, Long, byte[]>,
            Tuple3<Long, Boolean, byte[]>> {
        private transient ValueState<Long> lastPublished;

        @Override
        public void open(Configuration ignored) {
            lastPublished = getRuntimeContext().getState(publicationState());
        }

        @Override
        public void processElement(Tuple3<Long, Long, byte[]> input, Context ctx,
                                   Collector<Tuple3<Long, Boolean, byte[]>> out) throws Exception {
            if (PROFILE) waitMetric("flink_queue_wait", System.currentTimeMillis() - input.f1, "");
            Long previous = lastPublished.value();
            Long published = ctx.timestamp();
            boolean late = isLate(published, ctx.timerService().currentWatermark(), previous);
            out.collect(Tuple3.of(input.f0, late, input.f2));
            if (published != null && published != Long.MIN_VALUE && (previous == null || published > previous)) {
                lastPublished.update(published);
            }
        }
    }

    @FunctionalInterface
    interface Commit {
        void send(byte[] body) throws Exception;
    }

    // Only a contiguous prefix may be committed. Article keys alone cannot
    // establish order when two reports describe the same accident.
    static final class OrderedBuffer {
        final NavigableMap<Long, Tuple3<Long, Boolean, byte[]>> waiting = new TreeMap<>();
        final int limit;
        final Commit commit;
        long next;

        OrderedBuffer(long next, int limit, Commit commit) {
            if (limit < 1 || limit > MAX_RECORDS) throw new IllegalArgumentException("Invalid batch size");
            this.limit = limit;
            this.next = next;
            this.commit = commit;
        }

        void accept(Tuple3<Long, Boolean, byte[]> item) throws Exception {
            if (item.f2.length > MAX_ARTICLE_BYTES || item.f0 < next || waiting.size() >= MAX_RECORDS
                    || waiting.putIfAbsent(item.f0, item) != null) {
                throw new IllegalStateException("Invalid or duplicate delivery sequence");
            }
            drain(false);
        }

        void drain(boolean force) throws Exception {
            while (waiting.containsKey(next)) {
                int bytes = 0, count = 0;
                while (count < limit) {
                    var item = waiting.get(next + count);
                    if (item == null || bytes + 5 + item.f2.length > MAX_BATCH_BYTES) break;
                    bytes += 5 + item.f2.length;
                    count++;
                }
                if (!force && count < limit && bytes < MAX_BATCH_BYTES && !waiting.containsKey(next + count)) {
                    return;
                }
                ByteBuffer frames = ByteBuffer.allocate(bytes);
                for (int i = 0; i < count; i++) {
                    var item = waiting.get(next + i);
                    frames.putInt(item.f2.length).put((byte) (item.f1 ? 1 : 0)).put(item.f2);
                }
                commit.send(frames.array());
                // Any HTTP failure leaves the entire prefix eligible for replay.
                next += count;
                waiting.headMap(next, false).clear();
            }
        }

        long checkpoint() throws Exception {
            drain(true);
            if (!waiting.isEmpty()) throw new IllegalStateException("Missing delivery before aligned barrier");
            return next;
        }
    }

    static final class OrderedDispatch extends KeyedProcessFunction<Integer, Tuple3<Long, Boolean, byte[]>, Long>
            implements CheckpointedFunction {
        private final String target;
        private final int limit;
        private final long delay;
        private transient HttpClient client;
        private transient ListState<Long> committed;
        private transient OrderedBuffer buffer;
        private transient long deadline;

        OrderedDispatch(String target, int limit, long delay) {
            if (delay <= 0 || delay >= 180000) throw new IllegalArgumentException("Invalid flush delay");
            this.target = target;
            this.limit = limit;
            this.delay = delay;
        }

        @Override
        public void initializeState(FunctionInitializationContext context) throws Exception {
            committed = context.getOperatorStateStore().getListState(
                    new ListStateDescriptor<>("next-commit-sequence", Long.class));
            buffer = new OrderedBuffer(restoredNext(committed), limit, this::post);
        }

        @Override
        public void open(Configuration config) {
            client = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(5)).build();
        }

        private void post(byte[] body) throws Exception {
            long started = PROFILE ? System.nanoTime() : 0;
            long cpuStarted = cpu();
            HttpRequest request = HttpRequest.newBuilder(URI.create(target))
                    .timeout(Duration.ofMinutes(3))
                    .header("Content-Type", "application/octet-stream")
                    .POST(HttpRequest.BodyPublishers.ofByteArray(body)).build();
            int status = client.send(request, HttpResponse.BodyHandlers.discarding()).statusCode();
            if (PROFILE) elapsed("flink_http_roundtrip", started, cpuStarted);
            if (status != 204) throw new IllegalStateException("Batch commit failed: HTTP " + status);
        }

        @Override
        public void processElement(Tuple3<Long, Boolean, byte[]> record, Context ctx, Collector<Long> out)
                throws Exception {
            buffer.accept(record);
            TimerService timers = ctx.timerService();
            if (buffer.waiting.isEmpty() && deadline != 0) {
                timers.deleteProcessingTimeTimer(deadline);
                deadline = 0;
            } else if (!buffer.waiting.isEmpty() && deadline == 0) {
                deadline = timers.currentProcessingTime() + delay;
                timers.registerProcessingTimeTimer(deadline);
            }
        }

        @Override
        public void onTimer(long timestamp, OnTimerContext context, Collector<Long> out) throws Exception {
            if (timestamp == deadline) {
                deadline = 0;
                buffer.drain(true);
            }
        }

        @Override
        public void snapshotState(FunctionSnapshotContext context) throws Exception {
            // Aligned barriers ensure all pre-checkpoint records have arrived.
            // A timer or buffered state alone must never authorize a Rabbit ACK.
            committed.update(List.of(buffer.checkpoint()));
            deadline = 0; // Any remaining timer callback is stale.
        }
    }

    static final class GoldSink extends RichSinkFunction<String> {
        private final String target;
        private transient HttpClient client;
        private transient ValueState<Long> lastPublished;

        GoldSink(String target) {
            this.target = target;
        }

        @Override
        public void open(Configuration config) {
            client = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(5)).build();
            lastPublished = getRuntimeContext().getState(publicationState());
        }

        @Override
        public void invoke(String value, Context context) throws Exception {
            if (PROFILE) {
                long received = Long.parseLong(value.substring(0, value.indexOf(':')));
                waitMetric("flink_queue_wait", System.currentTimeMillis() - received, "");
                value = payload(value);
            }
            long started = PROFILE ? System.nanoTime() : 0;
            long cpuStarted = cpu();
            Long published = context.timestamp();
            Long previous = lastPublished.value();
            boolean late = isLate(published, context.currentWatermark(), previous);
            HttpRequest request = HttpRequest.newBuilder(URI.create(target))
                    .timeout(Duration.ofMinutes(3))
                    .header("Content-Type", "application/json")
                    .header("X-Phase7-Late", Boolean.toString(late))
                    .POST(HttpRequest.BodyPublishers.ofString(value, StandardCharsets.UTF_8))
                    .build();
            if (PROFILE) elapsed("flink_prepare", started, cpuStarted);
            started = PROFILE ? System.nanoTime() : 0;
            cpuStarted = cpu();
            int status = client.send(request, HttpResponse.BodyHandlers.discarding()).statusCode();
            if (PROFILE) elapsed("flink_http_roundtrip", started, cpuStarted);
            if (status != 204) throw new IllegalStateException("Gold commit did not succeed: HTTP " + status);
            if (published != null && published != Long.MIN_VALUE && (previous == null || published > previous)) {
                lastPublished.update(published);
            }
        }
    }

    private static String payload(String value) {
        return PROFILE ? value.substring(value.indexOf(':') + 1) : value;
    }

    private static String key(String value) {
        return articleKey(payload(value));
    }

    private static String articleKey(String payload) {
        try {
            return JSON.readTree(payload).path("article_key").asText("__quarantine__");
        } catch (Exception malformed) {
            return "__quarantine__";
        }
    }

    private static long publishedAt(String value) {
        return publication(payload(value));
    }

    private static long publication(String payload) {
        try {
            return OffsetDateTime.parse(JSON.readTree(payload).path("article").path("pub_date").asText())
                    .toInstant().toEpochMilli();
        } catch (Exception malformed) {
            // Validation and quarantine remain at the durable sink.
            return Long.MIN_VALUE;
        }
    }

    private static String required(String key) {
        String value = System.getenv(key);
        if (value == null || value.isBlank()) throw new IllegalArgumentException("Missing environment variable " + key);
        return value;
    }

    public static void main(String[] args) throws Exception {
        StreamExecutionEnvironment environment = StreamExecutionEnvironment.getExecutionEnvironment();
        environment.setParallelism(Integer.parseInt(System.getenv().getOrDefault("PHASE7_STREAM_PARALLELISM", "1")));
        environment.enableCheckpointing(3000, CheckpointingMode.EXACTLY_ONCE);
        environment.getCheckpointConfig().setCheckpointStorage(required("PHASE7_CHECKPOINT_URI"));
        environment.getCheckpointConfig().setCheckpointTimeout(180000);
        environment.getCheckpointConfig().setMaxConcurrentCheckpoints(1);
        environment.getCheckpointConfig().setExternalizedCheckpointCleanup(
                CheckpointConfig.ExternalizedCheckpointCleanup.RETAIN_ON_CANCELLATION);
        // Recoverable incidents separated by healthy operation must not use
        // up a lifetime retry budget. Still stop on a sustained outage.
        environment.setRestartStrategy(RestartStrategies.failureRateRestart(
                18, Time.minutes(3), Time.seconds(5)));
        String broker = required("PHASE7_RABBIT_URL");
        String target = required("PHASE7_STREAM_SINK_URL");
        int limit = Integer.parseInt(System.getenv().getOrDefault("PHASE77_BATCH_SIZE", "0"));
        if (limit < 0 || limit > MAX_RECORDS) throw new IllegalArgumentException("Invalid PHASE77_BATCH_SIZE");
        if (limit > 0) {
            long delay = Long.parseLong(System.getenv().getOrDefault("PHASE77_FLUSH_MS", "250"));
            addBatches(environment, broker, target, limit, delay);
        } else {
            addLegacy(environment, broker, target);
        }
        environment.execute("Phase 7 · RabbitMQ to A2 Silver and Gold");
    }

    static void addBatches(StreamExecutionEnvironment environment, String broker, String target, int limit, long delay) {
        environment.getCheckpointConfig().enableUnalignedCheckpoints(false);
        environment.addSource(new BatchSource(broker))
                .name("RabbitMQ articles").uid("phase7-rabbit-v1").setParallelism(1)
                .assignTimestampsAndWatermarks(WatermarkStrategy.<Tuple3<Long, Long, byte[]>>forBoundedOutOfOrderness(
                        Duration.ofMinutes(5)).withTimestampAssigner((value, ignored) ->
                                publication(new String(value.f2, StandardCharsets.UTF_8)))
                        .withIdleness(Duration.ofMinutes(1)))
                .uid("phase7-publication-watermark-v1").setParallelism(1)
                .keyBy(row -> articleKey(new String(row.f2, StandardCharsets.UTF_8)))
                .process(new MarkLate()).name("Article keyed state").uid("phase7-stream-commit-v1")
                .keyBy(row -> 0)
                .process(new OrderedDispatch(target + "-batch", limit, delay))
                .name("Ordered Silver and Gold commit").uid("phase77-ordered-commit").setParallelism(1)
                .addSink(new DiscardingSink<>()).uid("phase77-terminal").setParallelism(1);
    }

    static void addLegacy(StreamExecutionEnvironment environment, String broker, String target) {
        environment.addSource(new LegacySource(broker))
                .name("RabbitMQ articles").uid("phase7-rabbit-v1").setParallelism(1)
                .assignTimestampsAndWatermarks(WatermarkStrategy.<String>forBoundedOutOfOrderness(
                        Duration.ofMinutes(5)).withTimestampAssigner((value, ignored) -> publishedAt(value))
                        .withIdleness(Duration.ofMinutes(1)))
                .uid("phase7-publication-watermark-v1")
                .keyBy(Phase7Stream::key)
                .addSink(new GoldSink(target))
                .name("Silver and Gold commit").uid("phase7-stream-commit-v1");
    }
}
