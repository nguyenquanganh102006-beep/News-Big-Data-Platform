package org.newsplatform;

import java.lang.management.ManagementFactory;
import java.lang.management.ThreadMXBean;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.OffsetDateTime;
import java.util.NavigableMap;
import java.util.TreeMap;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.rabbitmq.client.Channel;
import com.rabbitmq.client.Connection;
import com.rabbitmq.client.ConnectionFactory;
import com.rabbitmq.client.GetResponse;
import org.apache.flink.api.common.restartstrategy.RestartStrategies;
import org.apache.flink.api.common.state.CheckpointListener;
import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.api.common.state.StateTtlConfig;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.time.Time;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.runtime.state.FunctionInitializationContext;
import org.apache.flink.runtime.state.FunctionSnapshotContext;
import org.apache.flink.streaming.api.CheckpointingMode;
import org.apache.flink.streaming.api.checkpoint.CheckpointedFunction;
import org.apache.flink.streaming.api.environment.CheckpointConfig;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.sink.RichSinkFunction;
import org.apache.flink.streaming.api.functions.source.RichSourceFunction;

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

    static final class RabbitSource extends RichSourceFunction<String>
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

        RabbitSource(String broker, int backlog) {
            this.broker = broker;
            this.backlog = backlog;
        }

        @Override
        public void initializeState(FunctionInitializationContext context) {
            // Delivery tags are channel-local. Unacknowledged messages return
            // through RabbitMQ after any restore, using their stable message IDs.
            pending = new TreeMap<>();
            if (PROFILE) checkpointStarts = new TreeMap<>();
        }

        @Override
        public void run(SourceContext<String> context) throws Exception {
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
                        if (emitted - acknowledged < backlog) {
                            long started = PROFILE ? System.nanoTime() : 0;
                            long cpuStarted = cpu();
                            GetResponse item = channel.basicGet(QUEUE, false);
                            if (item != null) {
                                String body = new String(item.getBody(), StandardCharsets.UTF_8);
                                if (PROFILE) {
                                    long received = System.currentTimeMillis();
                                    elapsed("rabbit_basic_get", started, cpuStarted);
                                    var headers = item.getProps().getHeaders();
                                    if (headers != null && headers.get("x-phase77-published-ms") instanceof Number sent) {
                                        waitMetric("rabbit_queue_wait", received - sent.longValue(),
                                                ",\"ready\":" + item.getMessageCount() + ",\"redelivered\":"
                                                        + (item.getEnvelope().isRedeliver() ? 1 : 0));
                                    }
                                    // Only the in-flight record carries this transport timestamp.
                                    // Preserve even malformed bodies byte-for-byte for quarantine.
                                    body = received + ":" + body;
                                }
                                context.collect(body);
                                emitted = item.getEnvelope().getDeliveryTag();
                                fetched = true;
                            }
                        }
                    }
                    if (!fetched) Thread.sleep(100);
                }
            }
        }

        @Override
        public void snapshotState(FunctionSnapshotContext context) {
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
            pending.remove(checkpoint);
            if (PROFILE) checkpointStarts.remove(checkpoint);
        }

        @Override
        public void cancel() {
            running = false;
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
            ValueStateDescriptor<Long> descriptor = new ValueStateDescriptor<>("latest-publication-ms", Long.class);
            descriptor.enableTimeToLive(StateTtlConfig.newBuilder(Duration.ofDays(4)).build());
            lastPublished = getRuntimeContext().getState(descriptor);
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
            boolean late = published != null && published != Long.MIN_VALUE &&
                    (published <= context.currentWatermark() || (previous != null && published < previous));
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
        try {
            return JSON.readTree(payload(value)).path("article_key").asText("__quarantine__");
        } catch (Exception malformed) {
            return "__quarantine__";
        }
    }

    private static long publishedAt(String value) {
        try {
            return OffsetDateTime.parse(JSON.readTree(payload(value)).path("article").path("pub_date").asText())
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
        environment.addSource(new RabbitSource(required("PHASE7_RABBIT_URL"), 64))
                .name("RabbitMQ articles").uid("phase7-rabbit-v1").setParallelism(1)
                .assignTimestampsAndWatermarks(WatermarkStrategy.<String>forBoundedOutOfOrderness(
                        Duration.ofMinutes(5)).withTimestampAssigner((value, ignored) -> publishedAt(value))
                        .withIdleness(Duration.ofMinutes(1)))
                .uid("phase7-publication-watermark-v1")
                .keyBy(Phase7Stream::key)
                .addSink(new GoldSink(required("PHASE7_STREAM_SINK_URL")))
                .name("Silver and Gold commit").uid("phase7-stream-commit-v1");
        environment.execute("Phase 7 · RabbitMQ to A2 Silver and Gold");
    }
}
