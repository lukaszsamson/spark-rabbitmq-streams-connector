package io.github.lukaszsamson.spark.rabbitmq;

import com.rabbitmq.stream.Environment;
import com.rabbitmq.stream.OffsetSpecification;
import com.rabbitmq.stream.StreamStats;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;

/**
 * Queries stream stats and corrects the one state the broker reports misleadingly.
 *
 * <p>RabbitMQ 4.4 can create a stream with a nonzero initial offset {@code N}
 * ({@code x-stream-initial-offset}). While such a stream is still empty the broker
 * reports {@code firstOffset = committedOffset = committedChunkId = N - 1}, which is
 * exactly what a stream holding a single record at {@code N - 1} reports. Taken at face
 * value the connector would plan a read of a record that does not exist.
 *
 * <p>The two cases cannot be told apart from the stats, so when all three values are
 * equal this class reads from that offset once. If the record is there the stats are
 * returned unchanged. If nothing is delivered, the stream is treated as empty with its
 * next offset at {@code N}: {@code firstOffset()} returns {@code N} and the committed
 * values stay at {@code N - 1}, so every {@code [first, tail)} range derived from them is
 * empty and a query that starts now begins at {@code N}, where the first record will
 * actually appear.
 */
final class StreamStatsResolver {

    private static final Logger LOG = LoggerFactory.getLogger(StreamStatsResolver.class);

    /** How long to wait for the single record of an ambiguous stream to be delivered. */
    static final long SINGLE_RECORD_PROBE_WAIT_MS = 1_000L;

    /** How long an "empty with initial offset" verdict is reused before probing again. */
    static final long EMPTY_VERDICT_TTL_NANOS = TimeUnit.SECONDS.toNanos(30);

    /**
     * JVM system property that turns the detection off ({@code false}). Set it on the
     * driver and executors if the probe read is unwanted and no stream uses an initial
     * offset.
     */
    static final String DETECTION_PROPERTY = "rabbitmq.streams.connector.initialOffsetDetection";

    private static volatile boolean detectionEnabled =
            !"false".equalsIgnoreCase(System.getProperty(DETECTION_PROPERTY, "true"));

    private static final int MAX_CACHED_VERDICTS = 4_096;

    private static final int PROBE_ATTEMPTS = 4;
    private static final long PROBE_INTERRUPTED = Long.MIN_VALUE;
    private static volatile long probeRetryDelayMs = 2_000L;

    /** Streams whose single record at the given offset was observed. */
    private static final ConcurrentHashMap<String, Long> CONFIRMED_RECORDS =
            new ConcurrentHashMap<>();

    /** Streams found empty at the given phantom offset, with the verdict's expiry. */
    private static final ConcurrentHashMap<String, long[]> EMPTY_VERDICTS =
            new ConcurrentHashMap<>();

    private StreamStatsResolver() {}

    static StreamStats query(Environment env, String stream) {
        return resolve(env, stream, env.queryStreamStats(stream));
    }

    static StreamStats resolve(Environment env, String stream, StreamStats stats) {
        if (stats == null || !detectionEnabled) {
            return stats;
        }
        long first;
        try {
            first = stats.firstOffset();
            if (first < 0 || stats.committedOffset() != first || stats.committedChunkId() != first) {
                return stats;
            }
        } catch (RuntimeException e) {
            // Empty stream (no offsets), or a broker without committedOffset(): such a
            // broker predates initial offsets, so there is nothing to correct.
            return stats;
        }

        String key = System.identityHashCode(env) + ":" + stream;
        Long confirmed = CONFIRMED_RECORDS.get(key);
        if (confirmed != null && confirmed == first) {
            return stats;
        }
        long[] empty = EMPTY_VERDICTS.get(key);
        if (empty != null && empty[0] == first && System.nanoTime() - empty[1] < 0) {
            return new EmptyWithInitialOffset(first + 1);
        }

        long observed = probe(env, stream, first);
        if (observed == PROBE_INTERRUPTED) {
            return stats;
        }

        if (observed == first) {
            remember(CONFIRMED_RECORDS, key, first);
            EMPTY_VERDICTS.remove(key);
            return stats;
        }
        if (observed > first) {
            // The first record was published while probing; the stats are now stale in
            // the same direction, so report the empty state they were taken in.
            return new EmptyWithInitialOffset(first + 1);
        }
        LOG.debug("Stream '{}' reports offset {} but delivers no record there; treating it as "
                + "empty with initial offset {}", stream, first, first + 1);
        if (EMPTY_VERDICTS.size() >= MAX_CACHED_VERDICTS) {
            EMPTY_VERDICTS.clear();
        }
        EMPTY_VERDICTS.put(key, new long[] {first, System.nanoTime() + EMPTY_VERDICT_TTL_NANOS});
        return new EmptyWithInitialOffset(first + 1);
    }

    /**
     * Reads from {@code first} once. A probe that cannot run (the environment is still
     * recovering, say) is retried and then fails the caller: guessing either way would
     * plan a read of a record that does not exist, or skip one that does.
     */
    private static long probe(Environment env, String stream, long first) {
        RuntimeException failure = null;
        for (int attempt = 1; attempt <= PROBE_ATTEMPTS; attempt++) {
            try {
                if (attempt > 1) {
                    Thread.sleep(probeRetryDelayMs);
                }
                return BaseRabbitMQMicroBatchStream.probeFirstMessageOffsetInclusive(
                        env, stream, OffsetSpecification.offset(first), SINGLE_RECORD_PROBE_WAIT_MS);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return PROBE_INTERRUPTED;
            } catch (RuntimeException e) {
                failure = e;
                LOG.debug("Probe of stream '{}' at offset {} failed (attempt {}/{}): {}",
                        stream, first, attempt, PROBE_ATTEMPTS, e.toString());
            }
        }
        throw new IllegalStateException("Unable to tell whether stream '" + stream
                + "' holds a record at offset " + first + " or is empty with initial offset "
                + (first + 1) + ": the probe read failed " + PROBE_ATTEMPTS + " times", failure);
    }

    private static void remember(ConcurrentHashMap<String, Long> cache, String key, long value) {
        if (cache.size() >= MAX_CACHED_VERDICTS) {
            cache.clear();
        }
        cache.put(key, value);
    }

    static boolean isDetectionEnabled() {
        return detectionEnabled;
    }

    /** Test hook. */
    static void setDetectionEnabled(boolean enabled) {
        detectionEnabled = enabled;
    }

    /** Test hook. */
    static void setProbeRetryDelayMs(long delayMs) {
        probeRetryDelayMs = delayMs;
    }

    /** Test hook. */
    static void clearCaches() {
        CONFIRMED_RECORDS.clear();
        EMPTY_VERDICTS.clear();
    }

    /** An empty stream whose first record will get {@code nextOffset}. */
    record EmptyWithInitialOffset(long nextOffset) implements StreamStats {
        @Override
        public long firstOffset() {
            return nextOffset;
        }

        @Override
        public long committedOffset() {
            return nextOffset - 1;
        }

        @Override
        public long committedChunkId() {
            return nextOffset - 1;
        }
    }
}
