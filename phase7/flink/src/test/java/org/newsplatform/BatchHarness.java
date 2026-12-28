package org.newsplatform;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import org.apache.flink.api.java.tuple.Tuple3;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;

/** Standalone test harness. Compile with Maven test-compile and run with test classpath. */
public final class BatchHarness {
    static void check(boolean ok) {
        if (!ok) throw new AssertionError();
    }

    public static void main(String[] args) throws Exception {
        List<byte[]> sent = new ArrayList<>();
        Phase7Stream.OrderedBuffer buffer = new Phase7Stream.OrderedBuffer(1, 2, sent::add);
        byte[] malformed = {(byte) 0xff, (byte) 0xfe};
        buffer.accept(Tuple3.of(2L, true, malformed));
        buffer.drain(true);
        check(sent.isEmpty());
        try {
            buffer.checkpoint();
            throw new AssertionError("checkpoint skipped a missing record");
        } catch (IllegalStateException expected) {
            check(buffer.next == 1);
        }
        buffer.accept(Tuple3.of(1L, false, new byte[0]));
        check(Arrays.equals(sent.get(0), ByteBuffer.allocate(12)
                .putInt(0).put((byte) 0).putInt(2).put((byte) 1).put(malformed).array()));
        buffer.accept(Tuple3.of(3L, false, malformed));
        check(sent.size() == 1);
        check(buffer.checkpoint() == 4 && sent.size() == 2);
        check(buffer.checkpoint() == 4 && sent.size() == 2);

        boolean[] fail = {true};
        var recovered = new Phase7Stream.OrderedBuffer(4, 64, bytes -> {
            if (fail[0]) throw new IOException("unconfirmed HTTP");
            sent.add(bytes);
        });
        recovered.accept(Tuple3.of(4L, false, malformed));
        try {
            recovered.checkpoint();
            throw new AssertionError("failed HTTP permitted checkpoint");
        } catch (IOException expected) {
            check(recovered.next == 4 && recovered.waiting.size() == 1);
        }
        fail[0] = false;
        check(recovered.checkpoint() == 5 && sent.size() == 3);
        byte[] large = new byte[Phase7Stream.MAX_ARTICLE_BYTES];
        recovered.accept(Tuple3.of(5L, false, large));
        recovered.accept(Tuple3.of(6L, true, large));
        check(sent.size() == 4 && sent.get(3).length == large.length + 5);
        recovered.drain(true);
        check(sent.size() == 5 && recovered.next == 7);
        check(Phase7Stream.isLate(5L, 5L, null));
        check(Phase7Stream.isLate(6L, 5L, 7L));
        check(!Phase7Stream.isLate(6L, 5L, 6L));
        check(!Phase7Stream.isLate(Long.MIN_VALUE, 5L, 7L));

        for (int parallelism : List.of(1, 2, 4)) {
            try (var env = StreamExecutionEnvironment.getExecutionEnvironment()) {
                env.setParallelism(parallelism);
                env.enableCheckpointing(3000);
                Phase7Stream.addBatches(env, "amqp://localhost", "http://localhost/commit", 8, 100);
                check(!env.getCheckpointConfig().isUnalignedCheckpointsEnabled());
                check(env.getExecutionPlan().contains("Ordered Silver and Gold commit"));
            }
        }
        try (var env = StreamExecutionEnvironment.getExecutionEnvironment()) {
            Phase7Stream.addLegacy(env, "amqp://localhost", "http://localhost/commit");
            check(env.getExecutionPlan().contains("Silver and Gold commit"));
        }
        System.out.println("BatchHarness OK");
    }
}
