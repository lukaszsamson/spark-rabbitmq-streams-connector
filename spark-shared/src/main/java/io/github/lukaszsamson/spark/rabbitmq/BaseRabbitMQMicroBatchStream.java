package io.github.lukaszsamson.spark.rabbitmq;

import com.rabbitmq.stream.ConsumerFlowStrategy;
import com.rabbitmq.stream.Environment;
import com.rabbitmq.stream.NoOffsetException;
import com.rabbitmq.stream.StreamDoesNotExistException;
import com.rabbitmq.stream.StreamNotAvailableException;
import com.rabbitmq.stream.StreamStats;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FSDataInputStream;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.LocatedFileStatus;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.fs.RemoteIterator;
import org.apache.spark.SparkContext;
import org.apache.spark.sql.connector.read.InputPartition;
import org.apache.spark.sql.connector.read.PartitionReaderFactory;
import org.apache.spark.sql.connector.read.streaming.*;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.types.StructType;
import org.apache.spark.util.LongAccumulator;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import scala.Option;

import java.net.URI;
import java.io.BufferedReader;
import java.io.InputStreamReader;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.ToLongFunction;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;

/**
 * Core micro-batch streaming source for RabbitMQ Streams.
 *
 * <p>Implements the full streaming source lifecycle including:
 * <ul>
 *   <li>{@link MicroBatchStream} – core offset-based micro-batch reads</li>
 *   <li>{@link SupportsAdmissionControl} – rate limiting via
 *       {@code maxRecordsPerTrigger} and {@code maxBytesPerTrigger}</li>
 *   <li>{@link SupportsTriggerAvailableNow} – snapshot-based bounded processing</li>
 *   <li>{@link ReportsSourceMetrics} – lag metrics for query progress</li>
 * </ul>
 *
 * <p>This is the base implementation shared across all Spark versions.
 * Spark-version-specific subclasses (e.g. for {@code SupportsRealTimeMode} in
 * Spark 4.1) extend this class and add only the version-specific methods.
 */
class BaseRabbitMQMicroBatchStream
        implements MicroBatchStream, SupportsAdmissionControl,
                   SupportsTriggerAvailableNow, ReportsSourceMetrics {

    static final Logger LOG = LoggerFactory.getLogger(BaseRabbitMQMicroBatchStream.class);

    /**
     * Maximum concurrency for broker-side helper executors (offset commits, tail
     * probes). Bounded to keep the broker-side helper load low.
     */
    static final int MAX_BROKER_HELPER_PARALLELISM = 20;

    /** Timeout for broker offset commit (best-effort, Spark checkpoint is source of truth). */
    static final int COMMIT_TIMEOUT_SECONDS = 30;
    /** Version marker of Spark's {@code sourceId:offset} offset log layout. */
    private static final String CHECKPOINT_OFFSET_LOG_V2 = "v2";
    static final long STOP_EXECUTOR_AWAIT_SECONDS = 3L;
    /** Reuse full latestOffset() results briefly to keep per-trigger planning stable. */
    static final long LATEST_OFFSET_RESULT_CACHE_WINDOW_MS = 250L;
    static final long TAIL_PROBE_WAIT_MS = 250L;
    static final long TAIL_PROBE_RETRY_WAIT_MS = 1_000L;
    static final long TAIL_PROBE_FINAL_WAIT_MS = 5_000L;
    static final long TAIL_PROBE_DRAIN_WAIT_MS = 40L;
    static final long TAIL_PROBE_IDLE_GRACE_MS = 200L;
    static final long TAIL_PROBE_MAX_EXTRA_WAIT_MS = 750L;
    static final long TAIL_PROBE_MAX_TOTAL_WAIT_MS = 600L;
    static final long MIN_TIMESTAMP_START_PROBE_TIMEOUT_MS = 250L;
    static final long MAX_TIMESTAMP_START_PROBE_TIMEOUT_MS = 2_000L;
    private static final String DERIVED_CONSUMER_NAME_PREFIX = "spark-rmq-";
    private static final int DERIVED_CONSUMER_NAME_HASH_HEX_LENGTH = 16;

    final ConnectorOptions options;
    final StructType schema;
    final String schemaJson;
    final String checkpointLocation;
    final String effectiveConsumerName;
    final String messageSizeTrackerScope;
    final ExecutorService brokerCommitExecutor;
    final ExecutorService tailQueryExecutor;
    final LongAccumulator messageSizeBytesAccumulator;
    final LongAccumulator messageSizeRecordsAccumulator;

    /** Discovered streams (lazily initialized). */
    volatile List<String> streams;

    /** Driver-side Environment for broker queries (lazily initialized). */
    volatile Environment environment;

    /** Cached latest offset for reportLatestOffset(). */
    volatile RabbitMQStreamOffset cachedLatestOffset;
    /** Cached true tail offset (before ReadLimit application). */
    volatile RabbitMQStreamOffset cachedTailOffset;
    /**
     * Cached merged consumed offsets reported by {@code mergeOffsets} in real-time mode.
     * Used as a stop-time fallback for broker offset persistence when commit() has not yet
     * run for the final batch. Kept distinct from {@link #cachedLatestOffset} so source-latest
     * reporting is not contaminated by per-task consumer progress.
     */
    volatile RabbitMQStreamOffset cachedConsumedOffset;
    /** Short-lived cache of latestOffset(start, limit) result for repeated trigger calls. */
    volatile LatestOffsetInvocationCache latestOffsetInvocationCache;

    /**
     * Snapshot of tail offsets captured by {@link #prepareForTriggerAvailableNow()}.
     * When non-null, {@link #latestOffset(Offset, ReadLimit)} will not exceed these.
     */
    volatile Map<String, Long> availableNowSnapshot;

    /** Running average message size in bytes, for byte-based admission control. */
    volatile int estimatedMessageSize;
    /** Initial offsets resolved for this stream instance (used for timestamp first batch seek). */
    volatile Map<String, Long> initialOffsets;
    /**
     * Per-stream timestamp-anchor offset (the offset the configured starting timestamp
     * resolved to). Kept separate from {@link #initialOffsets} so the reader-side
     * chunk-timestamp filter survives a query restart at batch N&gt;=1, where
     * {@code initialOffsets} is not repopulated. Must NOT be conflated with
     * {@code resolveMissingStartOffset} checkpoint/first-available fallbacks (those must
     * not enable the timestamp filter). A {@link #NO_TIMESTAMP_ANCHOR} sentinel caches a
     * failed lazy re-resolution so planning never re-probes and always fails open.
     */
    final ConcurrentHashMap<String, Long> timestampAnchors = new ConcurrentHashMap<>();
    /** Sentinel value cached when timestamp-anchor re-resolution fails (fail-open). */
    static final long NO_TIMESTAMP_ANCHOR = Long.MIN_VALUE;
    /** Last end offsets successfully persisted to broker (next offsets). */
    volatile Map<String, Long> lastStoredEndOffsets;
    /** Last end offsets committed by Spark (next offsets). */
    volatile Map<String, Long> lastCommittedEndOffsets;
    /**
     * Timestamp (epoch millis) of the last trigger decision for ReadMinRows.
     * Initialized lazily on first ReadMinRows evaluation to avoid counting query
     * planning time against maxTriggerDelay.
     */
    volatile long lastTriggerMillis = -1L;
    /** Last driver-side accumulator totals already applied to the running estimate. */
    volatile long lastAccumulatedMessageBytes;
    volatile long lastAccumulatedMessageRecords;
    /** Recent per-stream tail probe results used by latestOffset planning. */
    final ConcurrentHashMap<String, CachedTailProbe> latestTailProbeCache = new ConcurrentHashMap<>();
    /** Per-trigger {@code queryStreamStats} cache shared by latestOffset, validateStartOffset,
     *  and planInputPartitions. */
    final StreamStatsCache streamStatsCache;
    /** Streams whose initial latest offset was resolved while empty. */
    final Set<String> latestStartedOnEmptyStreams = ConcurrentHashMap.newKeySet();
    /** Gates {@link #getEnvironment()} during shutdown. Set after stop-time offset
     *  persistence completes, so the final commit can still resolve the active env. */
    final AtomicBoolean stopping = new AtomicBoolean(false);
    /** Idempotence guard for {@link #stop()}: the first call wins, re-entrant calls return. */
    final AtomicBoolean stopEntered = new AtomicBoolean(false);
    /** Guards compound read-modify-write updates on mutable admission-control state. */
    final Object mutableStateLock = new Object();
    /**
     * Monotonically increasing counter passed as the rotation seed to
     * {@link ReadLimitBudget#distributeRecordBudget(Map, Map, long, long)} so that
     * sub-eligible-size record budgets and remainder records are distributed
     * round-robin across streams instead of always favoring the first ones.
     */
    final AtomicLong readLimitTriggerCounter = new AtomicLong();

    record CachedTailProbe(long tailExclusive, long expiresAtNanos) {}
    record TailRefresh(long tailExclusive, boolean confirmed) {}
    record LatestOffsetInvocationCache(
            String startOffsetJson,
            String readLimitKey,
            RabbitMQStreamOffset latestOffset,
            RabbitMQStreamOffset tailOffset,
            long expiresAtNanos) {}

    BaseRabbitMQMicroBatchStream(ConnectorOptions options, StructType schema,
                              String checkpointLocation) {
        this.options = options;
        this.schema = schema;
        this.schemaJson = schema.json();
        this.checkpointLocation = checkpointLocation;
        this.effectiveConsumerName = deriveConsumerName(options, checkpointLocation);
        this.messageSizeTrackerScope = deriveMessageSizeTrackerScope(
                checkpointLocation, this.effectiveConsumerName);
        this.brokerCommitExecutor = Executors.newFixedThreadPool(
                resolveBrokerExecutorParallelism(options));
        this.tailQueryExecutor = Executors.newFixedThreadPool(
                resolveTailQueryExecutorParallelism(options));
        LongAccumulator[] accumulators = createMessageSizeAccumulators(this.messageSizeTrackerScope);
        this.messageSizeBytesAccumulator = accumulators[0];
        this.messageSizeRecordsAccumulator = accumulators[1];
        this.estimatedMessageSize = options.getEstimatedMessageSizeBytes();
        this.streamStatsCache = new StreamStatsCache(options.getTailProbeCacheMs());
        if (options.getConsumerName() == null && this.effectiveConsumerName != null) {
            LOG.info("consumerName not set; derived stable name '{}' from checkpoint location",
                    this.effectiveConsumerName);
        }
    }

    static int resolveBrokerExecutorParallelism(ConnectorOptions options) {
        if (options.isStreamMode()) {
            return 1;
        }
        return Math.max(1, Math.min(
                Runtime.getRuntime().availableProcessors(),
                MAX_BROKER_HELPER_PARALLELISM));
    }

    static int resolveTailQueryExecutorParallelism(ConnectorOptions options) {
        if (options.isStreamMode()) {
            return 1;
        }
        return Math.max(1, Math.min(
                Runtime.getRuntime().availableProcessors(),
                MAX_BROKER_HELPER_PARALLELISM));
    }

    // ---- SparkDataStream lifecycle ----

    @Override
    public Offset initialOffset() {
        synchronized (mutableStateLock) {
            if (initialOffsets != null) {
                return new RabbitMQStreamOffset(new LinkedHashMap<>(initialOffsets));
            }
            Map<String, Long> availableNowSnapshotView = availableNowSnapshot == null
                    ? null
                    : new LinkedHashMap<>(availableNowSnapshot);

            List<String> streams = discoverStreams();
            Map<String, Long> offsets = new LinkedHashMap<>();
            for (String stream : streams) {
                offsets.put(
                        stream,
                        resolveInitialOffsetForStream(stream, availableNowSnapshotView));
            }
            this.initialOffsets = new LinkedHashMap<>(offsets);
            LOG.info("Initial offsets from startingOffsets={}: {}",
                    options.getStartingOffsets(), offsets);
            return new RabbitMQStreamOffset(offsets);
        }
    }

    private long resolveInitialOffsetForStream(
            String stream,
            Map<String, Long> availableNowSnapshotView) {
        if (availableNowSnapshotView != null
                && options.getStartingOffsets() == StartingOffsetsMode.LATEST) {
            Long snapshottedTail = availableNowSnapshotView.get(stream);
            if (snapshottedTail != null) {
                return snapshottedTail;
            }
        }
        return clampInitialOffsetToAvailableNowSnapshot(
                stream,
                resolveStartingOffset(stream),
                availableNowSnapshotView);
    }

    private long clampInitialOffsetToAvailableNowSnapshot(
            String stream,
            long resolvedOffset,
            Map<String, Long> availableNowSnapshotView) {
        if (availableNowSnapshotView == null) {
            return resolvedOffset;
        }
        Long ceiling = availableNowSnapshotView.get(stream);
        if (ceiling == null || resolvedOffset <= ceiling) {
            return resolvedOffset;
        }
        LOG.info("Clamping initial offset for stream '{}' from {} to Trigger.AvailableNow snapshot {}",
                stream, resolvedOffset, ceiling);
        return ceiling;
    }

    @Override
    public Offset deserializeOffset(String json) {
        return RabbitMQStreamOffset.fromJson(json);
    }

    @Override
    public void commit(Offset end) {
        clearLatestOffsetInvocationCache();

        // Update running average message size from completed batch readers.
        // Prefer Spark accumulators so executor JVM metrics are visible to the driver.
        int previousEstimate = currentEstimatedMessageSize();
        int updatedSize = drainAverageFromAccumulators();
        if (updatedSize == previousEstimate) {
            updatedSize = MessageSizeTracker.drainAverage(
                    messageSizeTrackerScope, previousEstimate);
        }
        int effectivePreviousEstimate = setEstimatedMessageSizeAndGetPrevious(updatedSize);
        if (updatedSize != effectivePreviousEstimate) {
            LOG.debug("Updated estimated message size: {} -> {} bytes",
                    effectivePreviousEstimate, updatedSize);
        }

        RabbitMQStreamOffset endOffset = (RabbitMQStreamOffset) end;
        Map<String, Long> committed = new LinkedHashMap<>(endOffset.getStreamOffsets());
        synchronized (mutableStateLock) {
            lastCommittedEndOffsets = committed;
        }
        persistBrokerOffsets(committed);
    }

    @Override
    public void stop() {
        if (!stopEntered.compareAndSet(false, true)) {
            return;
        }

        clearLatestOffsetInvocationCache();

        // Persist best-effort broker offsets before shutdown.
        // Prefer explicit source commits, then checkpoint-committed offsets.
        // Done while stopping=false so getEnvironment() still serves the active
        // environment for the final commit.
        Map<String, Long> committed = resolveStopPersistenceOffsets();
        if (committed != null && !committed.isEmpty()) {
            try {
                persistBrokerOffsets(committed);
            } catch (Exception e) {
                LOG.warn("Failed to persist broker offsets during stop()", e);
            }
        }

        stopping.set(true);

        brokerCommitExecutor.shutdownNow();
        tailQueryExecutor.shutdownNow();
        awaitExecutorTermination("brokerCommitExecutor", brokerCommitExecutor);
        awaitExecutorTermination("tailQueryExecutor", tailQueryExecutor);
        latestTailProbeCache.clear();
        streamStatsCache.clear();
        MessageSizeTracker.clear(messageSizeTrackerScope);
        if (environment != null) {
            try {
                environment.close();
            } catch (Exception e) {
                LOG.warn("Error closing environment", e);
            }
            environment = null;
        }
    }

    private void awaitExecutorTermination(String name, ExecutorService executor) {
        try {
            if (!executor.awaitTermination(STOP_EXECUTOR_AWAIT_SECONDS, TimeUnit.SECONDS)) {
                LOG.debug("{} did not terminate within {} seconds", name, STOP_EXECUTOR_AWAIT_SECONDS);
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            LOG.debug("Interrupted while awaiting {} termination", name);
        }
    }

    // ---- MicroBatchStream ----

    @Override
    public Offset latestOffset() {
        return latestOffset(null, ReadLimit.allAvailable());
    }

    @Override
    public InputPartition[] planInputPartitions(Offset start, Offset end) {
        clearLatestOffsetInvocationCache();
        // Drop the stats snapshot collected by latestOffset before re-validating here.
        // Under live retention churn, firstOffset can advance between latestOffset and
        // planInputPartitions; a stale snapshot would let validateStartOffset return an
        // already-truncated start, producing partitions whose ranges no longer exist on
        // the broker and stalling readers. The dedupe within planInputPartitions itself
        // (one RPC per stream across the loop's revalidations) is preserved by the cache,
        // and the finally block also clears so a planning failure cannot leak a stale
        // snapshot into the next trigger or its retry.
        streamStatsCache.clear();

        RabbitMQStreamOffset startOffset = (RabbitMQStreamOffset) start;
        RabbitMQStreamOffset endOffset = (RabbitMQStreamOffset) end;
        boolean availableNowActive = availableNowSnapshot != null;
        try {
            return planInputPartitionsInternal(startOffset, endOffset, availableNowActive,
                    start, end);
        } finally {
            streamStatsCache.clear();
        }
    }

    private InputPartition[] planInputPartitionsInternal(
            RabbitMQStreamOffset startOffset,
            RabbitMQStreamOffset endOffset,
            boolean availableNowActive,
            Offset start,
            Offset end) {
        // Collect validated per-stream ranges
        Map<String, long[]> validRanges = new LinkedHashMap<>();
        Map<String, Long> startOffsets = startOffset.getStreamOffsets();
        Map<String, Long> checkpointFallbackOffsets = null;
        boolean checkpointFallbackLoaded = false;
        for (Map.Entry<String, Long> entry : endOffset.getStreamOffsets().entrySet()) {
            String stream = entry.getKey();
            long endOff = entry.getValue();
            Long knownStart = startOffsets.get(stream);
            if (knownStart == null && !options.isSuperStreamMode()) {
                LOG.warn("Start offset for stream '{}' is missing in start map; skipping split " +
                        "to avoid backfilling from configured startingOffsets", stream);
                continue;
            }
            if (knownStart == null && !checkpointFallbackLoaded) {
                checkpointFallbackOffsets = loadCommittedOffsetsFromCheckpoint();
                checkpointFallbackLoaded = true;
            }
            long startOff = knownStart != null
                    ? knownStart
                    : resolveMissingStartOffset(
                            stream,
                            "planInputPartitions",
                            checkpointFallbackOffsets,
                            true);

            if (endOff <= startOff) {
                continue;
            }

            // Check for retention truncation: if requested start is below first available
            startOff = validateStartOffset(stream, startOff, endOff);
            if (startOff < 0) {
                // Stream should be skipped (deleted or empty)
                continue;
            }
            if (endOff <= startOff) {
                continue;
            }

            validRanges.put(stream, new long[]{startOff, endOff});
        }

        // Apply maxRecordsPerPartition and/or minPartitions splitting if configured
        List<InputPartition> partitions = new ArrayList<>();
        Integer minPartitions = options.getMinPartitions();
        Long maxRecordsPerPartition = options.getMaxRecordsPerPartition();

        if (!validRanges.isEmpty() &&
                (minPartitions != null || maxRecordsPerPartition != null)) {
            // Compute split counts per stream from maxRecordsPerPartition
            Map<String, Integer> splitsPerStream = new LinkedHashMap<>();
            int totalPartitions = 0;
            for (Map.Entry<String, long[]> entry : validRanges.entrySet()) {
                long span = Math.max(0L, entry.getValue()[1] - entry.getValue()[0]);
                int parts = 1;
                if (maxRecordsPerPartition != null && span > maxRecordsPerPartition) {
                    parts = (int) Math.min(Integer.MAX_VALUE,
                            (span + maxRecordsPerPartition - 1) / maxRecordsPerPartition);
                }
                splitsPerStream.put(entry.getKey(), parts);
                totalPartitions += parts;
            }

            // If minPartitions requires more, use the existing even-distribution logic
            if (minPartitions != null && minPartitions > totalPartitions) {
                planWithSplitting(partitions, validRanges, splitsPerStream, minPartitions);
            } else if (totalPartitions > validRanges.size()) {
                // maxRecordsPerPartition caused splitting
                validateSingleActiveConsumerSplitCompatibility(validRanges, splitsPerStream);
                for (Map.Entry<String, long[]> entry : validRanges.entrySet()) {
                    String stream = entry.getKey();
                    long rangeStart = entry.getValue()[0];
                    long rangeEnd = entry.getValue()[1];
                    int numSplits = splitsPerStream.get(stream);
                    splitStreamForMaxRecords(partitions, stream, rangeStart, rangeEnd, numSplits);
                }
            } else {
                // Neither caused additional splitting
                addOnePartitionPerStream(partitions, validRanges);
            }
        } else {
            addOnePartitionPerStream(partitions, validRanges);
        }

        LOG.info("Planned {} input partitions for micro-batch [{} → {}]",
                partitions.size(), start, end);
        if (availableNowActive) {
            LOG.debug("availableNow planInputPartitions: start={}, end={}, partitions={}",
                    startOffset.getStreamOffsets(), endOffset.getStreamOffsets(), partitions.size());
        }
        return partitions.toArray(new InputPartition[0]);
    }

    /**
     * Split streams into more partitions when minPartitions > stream count.
     * Split counts are distributed deterministically while preserving any
     * existing per-stream minimum split counts (e.g. from maxRecordsPerPartition).
     */
    private void planWithSplitting(List<InputPartition> partitions,
                                    Map<String, long[]> ranges,
                                    Map<String, Integer> minimumSplitsPerStream,
                                    int minPartitions) {
        long totalOffsetSpan = 0;
        for (long[] range : ranges.values()) {
            totalOffsetSpan += Math.max(0L, range[1] - range[0]);
        }
        if (totalOffsetSpan == 0) {
            return;
        }

        // Allocate deterministic split counts per stream.
        Map<String, Integer> splitsPerStream = new LinkedHashMap<>();
        for (String stream : ranges.keySet()) {
            splitsPerStream.put(stream,
                    Math.max(1, minimumSplitsPerStream.getOrDefault(stream, 1)));
        }

        int allocatedPartitions = 0;
        for (int splitCount : splitsPerStream.values()) {
            allocatedPartitions += splitCount;
        }

        if (allocatedPartitions < minPartitions) {
            int extraPartitions = minPartitions - allocatedPartitions;
            int streamCount = ranges.size();
            int baseExtra = extraPartitions / streamCount;
            int remainder = extraPartitions % streamCount;
            int streamIndex = 0;
            for (String stream : ranges.keySet()) {
                int additional = baseExtra + (streamIndex < remainder ? 1 : 0);
                if (additional > 0) {
                    splitsPerStream.put(stream, splitsPerStream.get(stream) + additional);
                }
                streamIndex++;
            }
        }

        validateSingleActiveConsumerSplitCompatibility(ranges, splitsPerStream);

        // Create split partitions
        for (Map.Entry<String, long[]> entry : ranges.entrySet()) {
            String stream = entry.getKey();
            long start = entry.getValue()[0];
            long end = entry.getValue()[1];
            int numSplits = splitsPerStream.getOrDefault(stream, 1);
            long offsetSpan = end - start;
            String[] location = RabbitMQInputPartition.locationForStream(stream);
            // Anchor the timestamp-filter flag to the range start so every derived
            // split carries it; otherwise only the first split would trigger the
            // reader-side filter for chunks straddling the timestamp boundary.
            boolean useConfiguredStart = useConfiguredStartingOffset(stream, start);

            if (numSplits <= 1 || offsetSpan <= 1) {
                partitions.add(new RabbitMQInputPartition(
                        stream, start, end, options,
                        useConfiguredStart, location,
                        messageSizeTrackerScope,
                        messageSizeBytesAccumulator,
                        messageSizeRecordsAccumulator));
                continue;
            }

            long chunkSize = offsetSpan / numSplits;
            long rem = offsetSpan % numSplits;
            long currentStart = start;
            for (int i = 0; i < numSplits; i++) {
                long splitSize = chunkSize + (i < rem ? 1 : 0);
                if (splitSize == 0) break;
                long splitEnd = currentStart + splitSize;
                partitions.add(new RabbitMQInputPartition(
                        stream, currentStart, splitEnd, options,
                        useConfiguredStart, location,
                        messageSizeTrackerScope,
                        messageSizeBytesAccumulator,
                        messageSizeRecordsAccumulator));
                currentStart = splitEnd;
            }
        }

        LOG.info("Applied minPartitions={} splitting: {} partitions from {} streams",
                minPartitions, partitions.size(), ranges.size());
    }

    private void addOnePartitionPerStream(List<InputPartition> partitions,
                                           Map<String, long[]> ranges) {
        for (Map.Entry<String, long[]> entry : ranges.entrySet()) {
            String stream = entry.getKey();
            long rangeStart = entry.getValue()[0];
            partitions.add(new RabbitMQInputPartition(
                    stream, rangeStart, entry.getValue()[1], options,
                    useConfiguredStartingOffset(stream, rangeStart),
                    RabbitMQInputPartition.locationForStream(stream),
                    messageSizeTrackerScope,
                    messageSizeBytesAccumulator,
                    messageSizeRecordsAccumulator));
        }
    }

    private void splitStreamForMaxRecords(List<InputPartition> partitions, String stream,
                                           long start, long end, int numSplits) {
        long offsetSpan = end - start;
        String[] location = RabbitMQInputPartition.locationForStream(stream);
        // Compute once for the whole range so every split carries the timestamp-anchor
        // flag, not just the first.
        boolean useConfiguredStart = useConfiguredStartingOffset(stream, start);
        if (numSplits <= 1 || offsetSpan <= 1) {
            partitions.add(new RabbitMQInputPartition(
                    stream, start, end, options,
                    useConfiguredStart, location,
                    messageSizeTrackerScope,
                    messageSizeBytesAccumulator,
                    messageSizeRecordsAccumulator));
            return;
        }
        long chunkSize = offsetSpan / numSplits;
        long rem = offsetSpan % numSplits;
        long currentStart = start;
        for (int i = 0; i < numSplits; i++) {
            long splitSize = chunkSize + (i < rem ? 1 : 0);
            if (splitSize == 0) break;
            long splitEnd = currentStart + splitSize;
            partitions.add(new RabbitMQInputPartition(
                    stream, currentStart, splitEnd, options,
                    useConfiguredStart, location,
                    messageSizeTrackerScope,
                    messageSizeBytesAccumulator,
                    messageSizeRecordsAccumulator));
            currentStart = splitEnd;
        }
    }

    private void validateSingleActiveConsumerSplitCompatibility(
            Map<String, long[]> ranges,
            Map<String, Integer> splitsPerStream) {
        if (!options.isSingleActiveConsumer()) {
            return;
        }
        for (Map.Entry<String, long[]> entry : ranges.entrySet()) {
            String stream = entry.getKey();
            long offsetSpan = Math.max(0L, entry.getValue()[1] - entry.getValue()[0]);
            int requestedSplits = Math.max(1, splitsPerStream.getOrDefault(stream, 1));
            int effectiveSplits = (offsetSpan <= 1L) ? 1 : requestedSplits;
            if (effectiveSplits > 1) {
                throw new IllegalArgumentException(
                        "'" + ConnectorOptions.SINGLE_ACTIVE_CONSUMER + "=true' is incompatible "
                                + "with split planning for stream '" + stream + "' ("
                                + effectiveSplits + " planned partitions). Disable single "
                                + "active consumer or remove split settings ('"
                                + ConnectorOptions.MIN_PARTITIONS + "'/'"
                                + ConnectorOptions.MAX_RECORDS_PER_PARTITION + "').");
            }
        }
    }

    /**
     * After retention has removed every record, the offsets a stream still reports can
     * belong to entries that are not messages: each broker offset store
     * ({@code storeBrokerOffsets}) appends one. A reader planned over such a range would
     * wait for a message that cannot arrive. Reads from {@code first} to find out; when in
     * doubt (probe failure, slow delivery with messages known to exist) answers false.
     */
    private boolean holdsNoMessageInRange(Environment env, String stream, long first, long endOff) {
        if (!StreamStatsResolver.isDetectionEnabled()) {
            return false;
        }
        try {
            long firstMessage = probeFirstMessageOffsetInclusive(
                    env, stream, com.rabbitmq.stream.OffsetSpecification.offset(first),
                    StreamStatsResolver.SINGLE_RECORD_PROBE_WAIT_MS);
            if (firstMessage >= 0) {
                return firstMessage >= endOff;
            }
            long lastMessage = probeLastMessageOffsetInclusive(env, stream, TAIL_PROBE_WAIT_MS);
            return lastMessage < first;
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return false;
        } catch (RuntimeException e) {
            LOG.debug("Unable to check stream '{}' for messages from offset {}: {}",
                    stream, first, e.toString());
            return false;
        }
    }

    /**
     * Validate a partition's start offset against the broker's first available offset.
     * Handles retention truncation and stream deletion per failOnDataLoss setting.
     *
     * @return the validated start offset, or -1 if the partition should be skipped
     */
    long validateStartOffset(String stream, long startOff, long endOff) {
        Environment env;
        try {
            env = getEnvironment();
        } catch (Exception e) {
            // Cannot connect to broker for validation — proceed without check
            LOG.debug("Cannot validate offsets for stream '{}': {}", stream, e.getMessage());
            return startOff;
        }

        try {
            StreamStats stats = streamStatsCache.getOrLoad(env, stream);
            long firstAvailable = stats.firstOffset();
            if (startOff < firstAvailable) {
                if (options.isFailOnDataLoss()) {
                    throw new IllegalStateException(
                            "Requested start offset " + startOff +
                                    " is before the first available offset " + firstAvailable +
                                    " in stream '" + stream + "'. Data may have been lost due to " +
                                    "retention policy. Set failOnDataLoss=false to advance.");
                }
                LOG.warn("Start offset {} is before first available {} in stream '{}', " +
                                "advancing to first available (data loss detected)",
                        startOff, firstAvailable, stream);
                if (endOff != Long.MAX_VALUE && endOff > firstAvailable
                        && holdsNoMessageInRange(env, stream, firstAvailable, endOff)) {
                    LOG.warn("Stream '{}' holds no message in [{}, {}): retention removed the "
                                    + "records and only non-message entries (stored offsets) remain; "
                                    + "nothing to read for this range",
                            stream, firstAvailable, endOff);
                    return -1;
                }
                return firstAvailable;
            }
            return startOff;
        } catch (NoOffsetException e) {
            // Real-time mode uses an unbounded end offset and must keep empty streams active
            // so data published later on the same stream can still be consumed.
            if (endOff == Long.MAX_VALUE) {
                return startOff;
            }
            // Finite ranges can safely skip empty streams for the current trigger.
            return -1;
        } catch (com.rabbitmq.stream.StreamDoesNotExistException e) {
            if (options.isFailOnDataLoss()) {
                throw new IllegalStateException(
                        "Stream '" + stream + "' no longer exists. " +
                                "Set failOnDataLoss=false to skip.", e);
            }
            LOG.warn("Stream '{}' no longer exists, skipping partition (failOnDataLoss=false)",
                    stream);
            return -1;
        } catch (IllegalStateException e) {
            throw e;
        } catch (Exception e) {
            // Non-fatal: cannot validate, proceed without check
            LOG.warn("Failed to validate stream '{}' offsets: {}", stream, e.getMessage());
            return startOff;
        }
    }

    @Override
    public PartitionReaderFactory createReaderFactory() {
        return new RabbitMQPartitionReaderFactory(options, schema);
    }

    // ---- SupportsAdmissionControl ----

    @Override
    public ReadLimit getDefaultReadLimit() {
        Long maxRows = options.getMaxRecordsPerTrigger();
        Long maxBytes = options.getMaxBytesPerTrigger();
        Long minRows = options.getMinOffsetsPerTrigger();

        ReadLimit upperLimit = buildUpperLimit(maxRows, maxBytes);

        if (minRows != null) {
            ReadLimit minLimit = ReadLimit.minRows(minRows, options.getMaxTriggerDelayMs());
            if (upperLimit != null) {
                return ReadLimit.compositeLimit(new ReadLimit[]{minLimit, upperLimit});
            }
            return minLimit;
        }
        return upperLimit != null ? upperLimit : ReadLimit.allAvailable();
    }

    // Spark 3.5 compat: uses reflection for ReadMaxBytes (not available in 3.5).
    // Overridden in spark40/spark41 subclasses to use ReadLimit.maxBytes() directly.
    ReadLimit buildUpperLimit(Long maxRows, Long maxBytes) {
        int estimatedSize = currentEstimatedMessageSize();
        if (maxRows != null && maxBytes != null) {
            ReadLimit maxBytesLimit = createReadMaxBytesLimit(maxBytes);
            if (maxBytesLimit != null) {
                return ReadLimit.compositeLimit(new ReadLimit[]{
                        ReadLimit.maxRows(maxRows),
                        maxBytesLimit
                });
            }
            long bytesAsRows = Math.max(1, maxBytes / estimatedSize);
            return ReadLimit.compositeLimit(new ReadLimit[]{
                    ReadLimit.maxRows(maxRows),
                    ReadLimit.maxRows(bytesAsRows)
            });
        }
        if (maxRows != null) {
            return ReadLimit.maxRows(maxRows);
        }
        if (maxBytes != null) {
            ReadLimit maxBytesLimit = createReadMaxBytesLimit(maxBytes);
            if (maxBytesLimit != null) {
                return maxBytesLimit;
            }
            long bytesAsRows = Math.max(1, maxBytes / estimatedSize);
            return ReadLimit.maxRows(bytesAsRows);
        }
        return null;
    }

    @Override
    public Offset latestOffset(Offset startOffset, ReadLimit limit) {
        if (stopping.get()) {
            return latestOffsetDuringStop(startOffset);
        }
        // ReadMinRows decisions are time-dependent (handleReadMinRowsCore checks
        // maxTriggerDelay against wall-clock). Caching a "skip" result for the
        // 250 ms invocation cache window can mask a delay-expiry deadline that
        // arrives inside the same window — see BUGS-4.md BUG-4-2 (and the unit
        // reproduction in Bugs4ReproTest). Bypass the cache when the limit
        // contains a ReadMinRows component; the broker-tail probe cache
        // (latestTailProbeCache) still avoids per-trigger consumer churn.
        boolean cacheable = !readLimitDependsOnWallClock(limit);
        if (cacheable) {
            RabbitMQStreamOffset invocationCached = getCachedLatestOffsetInvocation(startOffset, limit);
            if (invocationCached != null) {
                return invocationCached;
            }
        }

        Map<String, Long> tailOffsets;
        try {
            tailOffsets = availableNowSnapshot != null
                    ? new LinkedHashMap<>(availableNowSnapshot)
                    : queryTailOffsets();
        } catch (RuntimeException e) {
            // MicroBatchExecution.stop() marks the query terminated and interrupts its
            // execution thread before Spark calls source.stop(). If that interrupt lands
            // while the RabbitMQ client is waiting for a stats response, it is wrapped in
            // StreamException even though this is normal query cancellation. Do not turn
            // that shutdown race into a terminal StreamingQueryException or advance an
            // offset: return the last safe planning position and preserve the interrupt.
            if (Thread.currentThread().isInterrupted()
                    && hasCause(e, InterruptedException.class)) {
                LOG.debug("Tail offset query interrupted during query cancellation");
                return latestOffsetDuringStop(startOffset);
            }
            throw e;
        }

        // Guard: if tailOffsets is empty, no streams could be queried
        if (tailOffsets.isEmpty()) {
            LOG.debug("Tail offsets query returned empty map");
            return startOffset != null ? startOffset : new RabbitMQStreamOffset(Map.of());
        }

        RabbitMQStreamOffset start = startOffset == null
                ? null
                : (RabbitMQStreamOffset) startOffset;
        boolean availableNowActive = availableNowSnapshot != null;
        Map<String, Long> startMap = start == null
                ? Map.of()
                : start.getStreamOffsets();
        Map<String, Long> effectiveStartMap = new LinkedHashMap<>(startMap);
        Set<String> skippedStreams = new LinkedHashSet<>();
        Map<String, Long> checkpointFallbackOffsets = null;
        boolean checkpointFallbackLoaded = false;
        for (String stream : tailOffsets.keySet()) {
            if (!effectiveStartMap.containsKey(stream)) {
                if (!options.isSuperStreamMode()) {
                    long stableStart = resolveMissingStartOffset(
                            stream, "latestOffset", null, false);
                    long tailOff = tailOffsets.getOrDefault(stream, 0L);
                    if (tailOff <= stableStart) {
                        LOG.warn("Start offset for stream '{}' is missing in start map at latestOffset; "
                                        + "using stable offset {} because tail {} does not exceed it",
                                stream, stableStart, tailOff);
                        effectiveStartMap.put(stream, stableStart);
                    } else {
                        LOG.warn("Start offset for stream '{}' is missing in start map at latestOffset; "
                                        + "skipping to avoid backfilling from configured startingOffsets",
                                stream);
                        skippedStreams.add(stream);
                    }
                    continue;
                }
                if (!checkpointFallbackLoaded) {
                    checkpointFallbackOffsets = loadCommittedOffsetsFromCheckpoint();
                    checkpointFallbackLoaded = true;
                }
                effectiveStartMap.put(
                        stream,
                        resolveMissingStartOffset(
                                stream,
                                "latestOffset",
                                checkpointFallbackOffsets,
                                start != null));
            }
        }

        if (!skippedStreams.isEmpty()) {
            Map<String, Long> filteredTailOffsets = new LinkedHashMap<>(tailOffsets);
            skippedStreams.forEach(filteredTailOffsets::remove);
            tailOffsets = filteredTailOffsets;
            if (tailOffsets.isEmpty()) {
                LOG.debug("No readable streams remain after filtering missing start offsets");
                RabbitMQStreamOffset stable = start != null
                        ? start
                        : new RabbitMQStreamOffset(Map.of());
                cachedLatestOffset = stable;
                cachedTailOffset = stable;
                cacheLatestOffsetInvocation(startOffset, limit, stable, stable);
                return stable;
            }
        }

        if (options.isFailOnDataLoss()) {
            Map<String, Long> confirmedTailOffsets = new LinkedHashMap<>(tailOffsets);
            for (Map.Entry<String, Long> entry : tailOffsets.entrySet()) {
                String stream = entry.getKey();
                long startOff = effectiveStartMap.getOrDefault(stream, 0L);
                long endOff = entry.getValue();
                if (endOff < startOff) {
                    TailRefresh refreshed = refreshTailOffsetForDataLossCheck(stream, endOff);
                    if (refreshed.tailExclusive() >= startOff) {
                        confirmedTailOffsets.put(
                                stream,
                                availableNowActive ? startOff : refreshed.tailExclusive());
                        continue;
                    }
                    // Reuse validation for its retention/data-loss throw before reporting
                    // an indeterminate tail that still sits behind the requested start.
                    long validatedStart = validateStartOffset(stream, startOff, refreshed.tailExclusive());
                    if (validatedStart < 0L || validatedStart > startOff || refreshed.confirmed()) {
                        throw new IllegalStateException(
                                "Tail offset " + refreshed.tailExclusive()
                                        + " is before requested start offset "
                                        + startOff + " in stream '" + stream + "'. "
                                        + "Data may have been lost due to stream truncation or recreation. "
                                        + "Set failOnDataLoss=false to advance.");
                    }
                    LOG.warn("Tail offset estimate {} is before requested start offset {} "
                                    + "in stream '{}', but the requested start is still readable. "
                                    + "Treating the tail as stale for this batch.",
                            refreshed.tailExclusive(), startOff, stream);
                    confirmedTailOffsets.put(stream, startOff);
                }
            }
            tailOffsets = confirmedTailOffsets;
        } else {
            // Ensure tail offsets never go backwards due to stale snapshots or retention.
            // With failOnDataLoss=false, clamp and let validation normalize stale starts.
            Map<String, Long> safeTail = new LinkedHashMap<>(tailOffsets);
            for (Map.Entry<String, Long> entry : safeTail.entrySet()) {
                long startOff = effectiveStartMap.getOrDefault(entry.getKey(), 0L);
                if (entry.getValue() < startOff) {
                    entry.setValue(startOff);
                }
            }
            tailOffsets = safeTail;

            // Normalize stale starts before applying read limits. Without this, rate-limited
            // planning can advance from a stale retained offset in tiny steps (e.g. +100/trigger),
            // producing repeated empty batches when failOnDataLoss=false.
            //
            // In AvailableNow mode, retention may advance firstAvailable beyond the snapshotted
            // upper bound while the query is stopped. In that case, clamp tail to the validated
            // start so the stream finishes cleanly instead of spinning through empty micro-batches.
            Map<String, Long> normalizedStart = new LinkedHashMap<>();
            Map<String, Long> normalizedTail = new LinkedHashMap<>();
            for (Map.Entry<String, Long> entry : tailOffsets.entrySet()) {
                String stream = entry.getKey();
                long startOff = effectiveStartMap.getOrDefault(stream, 0L);
                long endOff = entry.getValue();
                long validatedStart = validateStartOffset(stream, startOff, endOff);
                if (validatedStart < 0L) {
                    // Preserve the stream key at the current start offset when a stream is
                    // temporarily unreadable (deleted/empty with failOnDataLoss=false). This path
                    // is taken for any validation skip, in stream or superstream mode. Dropping the
                    // key from the latest offset regresses Spark's next start map; if the stream is
                    // recreated with offsets starting at 0, a later trigger can re-read the new
                    // generation from the stale initial offset and duplicate offset values.
                    normalizedStart.put(stream, startOff);
                    normalizedTail.put(stream, startOff);
                    continue;
                }
                normalizedStart.put(stream, validatedStart);
                long normalizedEnd = Math.max(endOff, validatedStart);
                normalizedTail.put(stream, normalizedEnd);
            }
            if (normalizedTail.isEmpty()) {
                LOG.debug("No readable streams after start-offset normalization");
                return startOffset != null ? startOffset : new RabbitMQStreamOffset(Map.of());
            }
            effectiveStartMap = normalizedStart;
            tailOffsets = normalizedTail;
        }
        cachedTailOffset = new RabbitMQStreamOffset(tailOffsets);

        // Check if any stream has new data
        boolean hasNewData = false;
        for (Map.Entry<String, Long> entry : tailOffsets.entrySet()) {
            long startOff = effectiveStartMap.getOrDefault(entry.getKey(), 0L);
            if (entry.getValue() > startOff) {
                hasNewData = true;
                break;
            }
        }
        if (!hasNewData) {
            LOG.debug("No new data available, returning stable start offsets");
            if (start != null && effectiveStartMap.equals(startMap)) {
                cachedLatestOffset = start;
                cacheLatestOffsetInvocation(startOffset, limit, start, cachedTailOffset);
                return start;
            }
            RabbitMQStreamOffset expanded = new RabbitMQStreamOffset(effectiveStartMap);
            cachedLatestOffset = expanded;
            cacheLatestOffsetInvocation(startOffset, limit, expanded, cachedTailOffset);
            return expanded;
        }

        // Apply read limit budget
        Map<String, Long> endOffsets = applyReadLimit(effectiveStartMap, tailOffsets, limit);

        RabbitMQStreamOffset latest = new RabbitMQStreamOffset(endOffsets);
        cachedLatestOffset = latest;
        cacheLatestOffsetInvocation(startOffset, limit, latest, cachedTailOffset);
        if (availableNowActive) {
            LOG.debug("availableNow latestOffset: start={}, tail={}, end={}, limit={}",
                    startMap, tailOffsets, endOffsets, readLimitCacheKey(limit));
        }
        return latest;
    }

    @Override
    public Offset reportLatestOffset() {
        return cachedTailOffset != null ? cachedTailOffset : cachedLatestOffset;
    }

    private Offset latestOffsetDuringStop(Offset startOffset) {
        Offset cached = cachedTailOffset != null ? cachedTailOffset : cachedLatestOffset;
        if (cached != null) {
            return cached;
        }
        if (startOffset != null) {
            return startOffset;
        }
        return new RabbitMQStreamOffset(Map.of());
    }

    private static boolean hasCause(Throwable throwable, Class<? extends Throwable> causeType) {
        Throwable current = throwable;
        while (current != null) {
            if (causeType.isInstance(current)) {
                return true;
            }
            current = current.getCause();
        }
        return false;
    }

    // ---- SupportsTriggerAvailableNow ----

    @Override
    public void prepareForTriggerAvailableNow() {
        clearLatestOffsetInvocationCache();
        // Drop any stats cached for an earlier query so the snapshot reflects the broker
        // at this exact moment, not whatever a transient earlier trigger observed.
        streamStatsCache.clear();
        Map<String, Long> snapshot = queryTailOffsetsForAvailableNow();
        this.availableNowSnapshot = snapshot;
        LOG.info("Trigger.AvailableNow: snapshot tail offsets = {}", snapshot);
    }

    private RabbitMQStreamOffset getCachedLatestOffsetInvocation(Offset startOffset, ReadLimit limit) {
        LatestOffsetInvocationCache cached = latestOffsetInvocationCache;
        if (cached == null) {
            return null;
        }
        long nowNanos = System.nanoTime();
        if (nowNanos >= cached.expiresAtNanos()) {
            latestOffsetInvocationCache = null;
            return null;
        }
        if (!Objects.equals(cached.startOffsetJson(), latestOffsetStartCacheKey(startOffset))
                || !Objects.equals(cached.readLimitKey(), readLimitCacheKey(limit))) {
            return null;
        }
        cachedTailOffset = cached.tailOffset();
        cachedLatestOffset = cached.latestOffset();
        return cached.latestOffset();
    }

    private void cacheLatestOffsetInvocation(
            Offset startOffset,
            ReadLimit limit,
            RabbitMQStreamOffset latestOffset,
            RabbitMQStreamOffset tailOffset) {
        // See latestOffset(): time-dependent limits (ReadMinRows / composite-with-ReadMinRows)
        // must not have their result memoized, otherwise a cached "skip" decision can outlive
        // the maxTriggerDelay deadline.
        if (readLimitDependsOnWallClock(limit)) {
            return;
        }
        latestOffsetInvocationCache = new LatestOffsetInvocationCache(
                latestOffsetStartCacheKey(startOffset),
                readLimitCacheKey(limit),
                latestOffset,
                tailOffset,
                System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(LATEST_OFFSET_RESULT_CACHE_WINDOW_MS));
    }

    private static boolean readLimitDependsOnWallClock(ReadLimit limit) {
        if (limit instanceof ReadMinRows) {
            return true;
        }
        if (limit instanceof CompositeReadLimit composite) {
            for (ReadLimit component : composite.getReadLimits()) {
                if (readLimitDependsOnWallClock(component)) {
                    return true;
                }
            }
        }
        return false;
    }

    private void clearLatestOffsetInvocationCache() {
        latestOffsetInvocationCache = null;
    }

    private String latestOffsetStartCacheKey(Offset startOffset) {
        return startOffset == null ? null : startOffset.json();
    }

    private String readLimitCacheKey(ReadLimit limit) {
        if (limit == null) {
            return "null";
        }
        if (limit instanceof ReadAllAvailable) {
            return "allAvailable";
        }
        if (limit instanceof ReadMaxRows maxRows) {
            return "maxRows:" + maxRows.maxRows();
        }
        if (limit instanceof ReadMinRows minRows) {
            return "minRows:" + minRows.minRows() + ":" + minRows.maxTriggerDelayMs();
        }
        Long maxBytes = extractReadMaxBytes(limit);
        if (maxBytes != null) {
            return "maxBytes:" + maxBytes;
        }
        if (limit instanceof CompositeReadLimit composite) {
            StringBuilder signature = new StringBuilder("composite[");
            ReadLimit[] components = composite.getReadLimits();
            for (int i = 0; i < components.length; i++) {
                if (i > 0) {
                    signature.append(',');
                }
                signature.append(readLimitCacheKey(components[i]));
            }
            return signature.append(']').toString();
        }
        return "unknown:" + limit.getClass().getName();
    }

    // ---- ReportsSourceMetrics ----

    @Override
    public Map<String, String> metrics(Optional<Offset> latestConsumedOffset) {
        Map<String, String> metrics = new LinkedHashMap<>();
        RabbitMQStreamOffset tail = cachedTailOffset != null ? cachedTailOffset : cachedLatestOffset;

        if (tail == null || latestConsumedOffset.isEmpty()) {
            metrics.put("minOffsetsBehindLatest", "0");
            metrics.put("maxOffsetsBehindLatest", "0");
            metrics.put("avgOffsetsBehindLatest", "0.0");
            return metrics;
        }

        RabbitMQStreamOffset consumed = (RabbitMQStreamOffset) latestConsumedOffset.get();
        Map<String, Long> tailMap = tail.getStreamOffsets();
        Map<String, Long> consumedMap = consumed.getStreamOffsets();

        long minLag = Long.MAX_VALUE;
        long maxLag = 0;
        long totalLag = 0;
        int count = 0;

        for (Map.Entry<String, Long> entry : tailMap.entrySet()) {
            String stream = entry.getKey();
            long tailOff = entry.getValue();
            long consumedOff = consumedMap.getOrDefault(stream, 0L);
            long lag = Math.max(0, tailOff - consumedOff);
            minLag = Math.min(minLag, lag);
            maxLag = Math.max(maxLag, lag);
            totalLag += lag;
            count++;
        }

        if (count == 0) {
            minLag = 0;
        }

        double avgLag = count > 0 ? (double) totalLag / count : 0.0;

        metrics.put("minOffsetsBehindLatest", String.valueOf(minLag));
        metrics.put("maxOffsetsBehindLatest", String.valueOf(maxLag));
        metrics.put("avgOffsetsBehindLatest", String.format(java.util.Locale.ROOT, "%.1f", avgLag));
        return metrics;
    }

    @Override
    public boolean equals(Object other) {
        if (this == other) {
            return true;
        }
        if (other == null || getClass() != other.getClass()) {
            return false;
        }
        BaseRabbitMQMicroBatchStream that = (BaseRabbitMQMicroBatchStream) other;
        return Objects.equals(checkpointLocation, that.checkpointLocation)
                && Objects.equals(schemaJson, that.schemaJson)
                && Objects.equals(options.getNormalizedOptions(), that.options.getNormalizedOptions());
    }

    @Override
    public int hashCode() {
        return Objects.hash(getClass(), checkpointLocation, schemaJson, options.getNormalizedOptions());
    }

    @Override
    public String toString() {
        String description = options.progressDescription();
        if (description.isBlank()) {
            return "rabbitmq_streams[" + checkpointLocation + "]";
        }
        return "rabbitmq_streams[" + description + ", checkpointLocation=" + checkpointLocation + "]";
    }

    // ---- Read limit dispatch ----

    /**
     * Top-level read-limit dispatch entrypoint: allocates the per-trigger
     * rotation seed exactly once and delegates to the overridable
     * {@link #applyReadLimit(Map, Map, ReadLimit, long)} so that
     * {@link CompositeReadLimit} components share a single rotation value
     * within one trigger.
     */
    final Map<String, Long> applyReadLimit(
            Map<String, Long> startOffsets,
            Map<String, Long> tailOffsets,
            ReadLimit limit) {
        return applyReadLimit(
                startOffsets, tailOffsets, limit,
                readLimitTriggerCounter.getAndIncrement());
    }

    // Spark 3.5 compat: uses reflection for ReadMaxBytes (not available in 3.5).
    // Overridden in spark40/spark41 subclasses to use instanceof ReadMaxBytes directly.
    Map<String, Long> applyReadLimit(
            Map<String, Long> startOffsets,
            Map<String, Long> tailOffsets,
            ReadLimit limit,
            long rotation) {

        if (limit instanceof ReadAllAvailable) {
            return tailOffsets;
        }

        if (limit instanceof ReadMaxRows maxRows) {
            return ReadLimitBudget.distributeRecordBudget(
                    startOffsets, tailOffsets, maxRows.maxRows(), rotation);
        }

        if (limit instanceof ReadMinRows minRows) {
            return handleReadMinRowsCore(
                    minRows.minRows(), minRows.maxTriggerDelayMs(),
                    startOffsets, tailOffsets);
        }

        Long maxBytes = extractReadMaxBytes(limit);
        if (maxBytes != null) {
            return ReadLimitBudget.distributeByteBudget(
                    startOffsets, tailOffsets, maxBytes,
                    currentEstimatedMessageSize(), rotation);
        }

        if (limit instanceof CompositeReadLimit composite) {
            Map<String, Long> result = tailOffsets;
            for (ReadLimit component : composite.getReadLimits()) {
                Map<String, Long> componentEnd = applyReadLimit(
                        startOffsets, tailOffsets, component, rotation);
                result = ReadLimitBudget.mostRestrictive(result, componentEnd);
            }
            return result;
        }

        // Unknown limit type: treat as ReadAllAvailable
        LOG.debug("Unknown ReadLimit type {}, treating as ReadAllAvailable",
                limit.getClass().getName());
        return tailOffsets;
    }

    /**
     * Check whether enough new data is available or the max trigger delay has expired.
     * If neither, return startOffsets (skip this trigger). Otherwise return tail.
     */
    final Map<String, Long> handleReadMinRowsCore(long minRows, long maxDelayMs,
                                                    Map<String, Long> startOffsets,
                                                    Map<String, Long> tailOffsets) {
        // Calculate total available data
        long totalAvailable = 0;
        for (Map.Entry<String, Long> entry : tailOffsets.entrySet()) {
            long startOff = startOffsets.getOrDefault(entry.getKey(), 0L);
            totalAvailable += Math.max(0, entry.getValue() - startOff);
        }

        long nowMillis = System.currentTimeMillis();
        boolean processBatch;
        boolean dueToDelayExpiry;
        synchronized (mutableStateLock) {
            if (lastTriggerMillis < 0L) {
                // First ReadMinRows evaluation starts the delay window.
                lastTriggerMillis = nowMillis;
            }
            if (totalAvailable >= minRows) {
                lastTriggerMillis = nowMillis;
                processBatch = true;
                dueToDelayExpiry = false;
            } else if ((nowMillis - lastTriggerMillis) >= maxDelayMs) {
                lastTriggerMillis = nowMillis;
                processBatch = true;
                dueToDelayExpiry = true;
            } else {
                processBatch = false;
                dueToDelayExpiry = false;
            }
        }

        // Enough data available — proceed with the batch.
        if (processBatch && !dueToDelayExpiry) {
            return tailOffsets;
        }

        // Max delay expired — proceed even with insufficient data.
        if (processBatch) {
            LOG.debug("Max trigger delay of {}ms expired, processing batch with {} records",
                    maxDelayMs, totalAvailable);
            return tailOffsets;
        }

        // Not enough data and delay not expired — skip this trigger
        LOG.debug("Delaying batch: {} records available < minOffsetsPerTrigger={}, " +
                "delay not expired", totalAvailable, minRows);
        return startOffsets;
    }

    /**
     * Query tail offsets for reporting/metrics paths.
     * Subclasses can use this to refresh lag metrics when Spark does not call latestOffset().
     */
    final Map<String, Long> queryTailOffsetsForReporting() {
        return queryTailOffsets();
    }

    /**
     * Stats-only tail-offset query for periodic real-time metrics refresh.
     *
     * <p>Unlike {@link #queryTailOffsetsForReporting()} this path never spins up a
     * tail-probe consumer; it only reads {@code committedOffset()} /
     * {@code committedChunkId()} from a (possibly cached) {@link StreamStats}
     * snapshot. Real-time mergeOffsets() may invoke this on every micro-batch
     * boundary, and creating a probe consumer per boundary would be a serious
     * resource regression for a metric that tolerates broker-side lag.
     */
    final Map<String, Long> queryTailOffsetsForMetrics() {
        List<String> streams = discoverStreams();
        Environment env = getEnvironment();
        return queryTailOffsetsInParallel(
                streams,
                stream -> queryStreamTailOffsetForMetrics(env, stream));
    }

    private long queryStreamTailOffsetForMetrics(Environment env, String stream) {
        StreamStats stats;
        try {
            stats = streamStatsCache.getOrLoad(env, stream);
        } catch (com.rabbitmq.stream.StreamDoesNotExistException e) {
            if (options.isFailOnDataLoss()) {
                throw new IllegalStateException(
                        "Stream '" + stream + "' does not exist. " +
                                "It may have been deleted. Set failOnDataLoss=false to skip.", e);
            }
            LOG.debug("Stream '{}' does not exist, skipping metrics tail refresh", stream);
            return 0L;
        } catch (Exception e) {
            throw new IllegalStateException(
                    "Failed to query stream stats for '" + stream + "'", e);
        }
        return resolveTailOffset(stats);
    }

    // Spark 3.5 compat: ReadLimit.maxBytes() does not exist in 3.5. Not called on 4.x paths.
    ReadLimit createReadMaxBytesLimit(long maxBytes) {
        try {
            Method maxBytesFactory = ReadLimit.class.getMethod("maxBytes", long.class);
            Object value = maxBytesFactory.invoke(null, maxBytes);
            if (value instanceof ReadLimit readLimit) {
                return readLimit;
            }
        } catch (NoSuchMethodException e) {
            // Spark 3.5 API does not expose ReadLimit.maxBytes(...): callers fall back to maxRows.
        } catch (IllegalAccessException | InvocationTargetException e) {
            LOG.debug("Unable to invoke ReadLimit.maxBytes({}): {}", maxBytes, e.getMessage());
        }
        return null;
    }

    // Spark 3.5 compat: ReadMaxBytes class does not exist in 3.5. Not called on 4.x paths.
    Long extractReadMaxBytes(ReadLimit limit) {
        if (!"org.apache.spark.sql.connector.read.streaming.ReadMaxBytes"
                .equals(limit.getClass().getName())) {
            return null;
        }
        try {
            Method maxBytes = limit.getClass().getMethod("maxBytes");
            Object value = maxBytes.invoke(limit);
            if (value instanceof Number number) {
                return number.longValue();
            }
        } catch (NoSuchMethodException | IllegalAccessException | InvocationTargetException e) {
            LOG.debug("Unable to read ReadMaxBytes value from {}: {}",
                    limit.getClass().getName(), e.getMessage());
        }
        return null;
    }

    // ---- Internal helpers ----

    List<String> discoverSuperStreamPartitions() {
        return SuperStreamPartitionDiscovery.discoverPartitions(
                options, options.getSuperStream());
    }

    synchronized List<String> discoverStreams() {
        if (options.isStreamMode()) {
            if (streams == null) {
                String configuredStream = options.getStream();
                validateConfiguredStreamExists(configuredStream);
                streams = List.of(configuredStream);
            }
            return streams;
        }

        // Superstream topology is cached after the first successful non-empty discovery and
        // then fixed for the query run's lifetime. Empty results and discovery failures with
        // failOnDataLoss=false are NOT cached (we return List.of() and leave `streams` null),
        // so discovery is retried on later calls until it succeeds. Per spec, once established
        // the topology is refreshed only on restart — a restart creates a new stream instance,
        // so this cache starts empty again. Consequences:
        //   - Partitions that go missing mid-query stay in the topology and are skipped or
        //     failed at read time via failOnDataLoss; they are not silently dropped here.
        //   - Partitions added to the superstream mid-query are NOT picked up until the next
        //     restart. Adopting them live would initialize them from first-available (skipping
        //     retained history) and make planning non-deterministic within a run. On restart,
        //     resolveMissingStartOffset() initializes such partitions deterministically.
        if (streams != null) {
            if (streams.isEmpty() && options.isFailOnDataLoss()) {
                throw new IllegalStateException(
                        "Superstream '" + options.getSuperStream() +
                                "' has no partition streams");
            }
            return streams;
        }

        List<String> discovered;
        try {
            discovered = discoverSuperStreamPartitions();
        } catch (Exception e) {
            if (options.isFailOnDataLoss()) {
                throw e;
            }
            // Do not cache the failure: a later call (or restart) may succeed.
            LOG.warn("Failed to discover topology for superstream '{}'; returning empty topology "
                            + "because failOnDataLoss=false: {}",
                    options.getSuperStream(), e.getMessage());
            return List.of();
        }

        if (discovered.isEmpty()) {
            if (options.isFailOnDataLoss()) {
                throw new IllegalStateException(
                        "Superstream '" + options.getSuperStream() +
                                "' has no partition streams");
            }
            // Do not cache an empty topology: partitions may appear on a later call.
            LOG.warn("Superstream '{}' currently has no partition streams; returning empty topology "
                            + "because failOnDataLoss=false",
                    options.getSuperStream());
            return List.of();
        }

        LOG.info("Discovered {} partition streams for superstream '{}' (cached for the query lifetime)",
                discovered.size(), options.getSuperStream());
        streams = discovered;
        return streams;
    }

    private void validateConfiguredStreamExists(String stream) {
        try {
            getEnvironment().queryStreamStats(stream);
        } catch (NoOffsetException ignored) {
            // Stream exists but is currently empty.
        } catch (StreamDoesNotExistException e) {
            throw new IllegalStateException(
                    "Configured stream '" + stream + "' does not exist. Verify the stream name is correct.", e);
        } catch (Exception e) {
            throw new IllegalStateException(
                    "Failed to validate configured stream '" + stream + "'", e);
        }
    }

    Environment getEnvironment() {
        if (stopping.get()) {
            throw new IllegalStateException("Stream is stopping/stopped");
        }
        Environment env = environment;
        if (env != null) {
            return env;
        }
        synchronized (this) {
            if (stopping.get()) {
                throw new IllegalStateException("Stream is stopping/stopped");
            }
            env = environment;
            if (env == null) {
                env = EnvironmentBuilderHelper.buildEnvironment(options);
                environment = env;
            }
        }
        return env;
    }

    /**
     * Query tail offsets for all streams from the broker.
     *
     * <p>Per stream the result is {@code max(statsTail, probedTail)}, where
     * {@code statsTail} comes from the cached {@link StreamStats} (committedOffset()+1
     * when available, committedChunkId() as a conservative fallback) and
     * {@code probedTail} comes from a brief consumer probe of the last chunk —
     * deduplicated across triggers via {@link #latestTailProbeCache}. The probe
     * compensates for the lag between published messages and committedOffset().
     *
     * @return map of stream → end offset (exclusive)
     */
    private Map<String, Long> queryTailOffsets() {
        List<String> streams = discoverStreams();
        Environment env = getEnvironment();
        if (!latestTailProbeCache.isEmpty()) {
            Set<String> activeStreams = new HashSet<>(streams);
            latestTailProbeCache.keySet().removeIf(stream -> !activeStreams.contains(stream));
            streamStatsCache.retainOnly(activeStreams);
        }
        return queryTailOffsetsInParallel(
                streams,
                stream -> queryStreamTailOffsetForLatest(env, stream));
    }

    private Map<String, Long> queryTailOffsetsForAvailableNow() {
        List<String> streams = discoverStreams();
        Environment env = getEnvironment();
        return queryTailOffsetsInParallel(
                streams,
                stream -> queryStreamTailOffsetForAvailableNow(env, stream));
    }

    private Map<String, Long> queryTailOffsetsInParallel(
            List<String> streams, ToLongFunction<String> tailResolver) {
        Map<String, Long> tailOffsets = new LinkedHashMap<>();
        if (streams.isEmpty()) {
            return tailOffsets;
        }
        if (streams.size() == 1) {
            String stream = streams.get(0);
            tailOffsets.put(stream, tailResolver.applyAsLong(stream));
            return tailOffsets;
        }

        Map<String, CompletableFuture<Long>> futures = new LinkedHashMap<>();
        for (String stream : streams) {
            futures.put(stream, CompletableFuture.supplyAsync(
                    () -> tailResolver.applyAsLong(stream), tailQueryExecutor));
        }

        try {
            for (String stream : streams) {
                tailOffsets.put(stream, futures.get(stream).join());
            }
            return tailOffsets;
        } catch (CompletionException e) {
            futures.values().forEach(future -> future.cancel(true));
            throw unwrapCompletionException(e);
        } catch (CancellationException e) {
            throw new IllegalStateException("Tail offset query was cancelled", e);
        }
    }

    private RuntimeException unwrapCompletionException(Throwable throwable) {
        Throwable cause = throwable;
        while ((cause instanceof CompletionException || cause instanceof ExecutionException)
                && cause.getCause() != null) {
            cause = cause.getCause();
        }
        if (cause instanceof RuntimeException runtimeException) {
            return runtimeException;
        }
        if (cause instanceof Error error) {
            throw error;
        }
        return new IllegalStateException("Tail offset query failed", cause);
    }

    /**
     * Query the tail offset for a single stream from the cached {@link StreamStats}.
     *
     * @return end offset (exclusive). Returns {@code committedOffset() + 1} when
     *         committedOffset() is available, falling back to {@code committedChunkId()}
     *         (without +1; storeOffset()-induced tracking chunks can push committedChunkId
     *         past the last user message, so adding 1 would overshoot).
     */
    private long queryStreamTailOffset(Environment env, String stream) {
        StreamStats stats;
        try {
            stats = streamStatsCache.getOrLoad(env, stream);
        } catch (com.rabbitmq.stream.StreamDoesNotExistException e) {
            // Stream deleted (topology change or manual deletion)
            if (options.isFailOnDataLoss()) {
                throw new IllegalStateException(
                        "Stream '" + stream + "' does not exist. " +
                                "It may have been deleted. Set failOnDataLoss=false to skip.", e);
            }
            LOG.warn("Stream '{}' does not exist, skipping (failOnDataLoss=false)", stream);
            return 0;
        } catch (Exception e) {
            // failOnDataLoss controls retention/topology data loss handling.
            // Operational failures (auth/TLS/connectivity/protocol) must fail fast.
            throw new IllegalStateException(
                    "Failed to query stream stats for '" + stream + "'", e);
        }

        return resolveTailOffset(stats);
    }

    long probeTailOffsetFromLastMessage(Environment env, String stream) {
        try {
            long maxSeen = probeLastMessageOffsetInclusive(env, stream, TAIL_PROBE_WAIT_MS);
            if (maxSeen < 0) {
                return 0;
            }
            return maxSeen + 1;
        } catch (NoOffsetException e) {
            return 0;
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return 0;
        } catch (Exception e) {
            LOG.debug("Unable to probe last message tail offset for stream '{}': {}",
                    stream, e.getMessage());
            return 0;
        }
    }

    long probeTailOffsetFromLastMessageWithRetry(Environment env, String stream) {
        return probeTailOffsetWithRetry(env, stream,
                com.rabbitmq.stream.OffsetSpecification.last());
    }

    long probeTailOffsetFromOffsetWithRetry(Environment env, String stream, long offset) {
        return probeTailOffsetWithRetry(env, stream,
                com.rabbitmq.stream.OffsetSpecification.offset(offset));
    }

    long probeTailOffsetPastTrackingEntries(Environment env, String stream, long lowerBound) {
        // Offset tracking entries are normally sparse. Bound the scan so an
        // operationally unhealthy broker cannot turn tail discovery into an
        // unbounded sequence of consumer attaches.
        final int maxOffsetsToProbe = 64;
        for (int i = 0; i < maxOffsetsToProbe; i++) {
            long candidate;
            try {
                candidate = Math.addExact(lowerBound, i);
            } catch (ArithmeticException e) {
                return 0L;
            }
            try {
                long maxSeen = probeMessageOffsetInclusive(
                        env,
                        stream,
                        com.rabbitmq.stream.OffsetSpecification.offset(candidate),
                        TAIL_PROBE_WAIT_MS);
                if (maxSeen >= candidate) {
                    return maxSeen + 1L;
                }
            } catch (NoOffsetException e) {
                return 0L;
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return 0L;
            } catch (Exception e) {
                LOG.debug("Tracking-gap probe failed for stream '{}' at offset {}: {}",
                        stream, candidate, e.toString());
            }
        }
        return 0L;
    }

    static long probeFirstMessageOffsetInclusive(
            Environment env,
            String stream,
            com.rabbitmq.stream.OffsetSpecification offsetSpecification,
            long firstMessageWaitMs)
            throws InterruptedException {
        ArrayBlockingQueue<Long> observedOffsets = new ArrayBlockingQueue<>(1);
        com.rabbitmq.stream.Consumer probe = null;
        try {
            probe = env.consumerBuilder()
                    .stream(stream)
                    .offset(offsetSpecification)
                    .noTrackingStrategy()
                    .messageHandler((context, message) -> observedOffsets.offer(context.offset()))
                    .flow()
                    .initialCredits(1)
                    .strategy(ConsumerFlowStrategy.creditOnChunkArrival(1))
                    .builder()
                    .build();
            Long first = observedOffsets.poll(
                    Math.max(1L, firstMessageWaitMs), TimeUnit.MILLISECONDS);
            return first == null ? -1L : first;
        } finally {
            if (probe != null) {
                try {
                    probe.close();
                } catch (Exception e) {
                    LOG.debug("Error closing deliverable-offset probe for stream '{}': {}",
                            stream, e.toString());
                }
            }
        }
    }

    private long probeTailOffsetWithRetry(
            Environment env,
            String stream,
            com.rabbitmq.stream.OffsetSpecification offsetSpecification) {
        long[] retryWaitsMs = {TAIL_PROBE_WAIT_MS, TAIL_PROBE_RETRY_WAIT_MS, TAIL_PROBE_FINAL_WAIT_MS};
        for (long waitMs : retryWaitsMs) {
            try {
                long maxSeen = probeMessageOffsetInclusive(
                        env, stream, offsetSpecification, waitMs);
                if (maxSeen >= 0) {
                    return maxSeen + 1;
                }
            } catch (NoOffsetException e) {
                return 0;
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return 0;
            } catch (Exception e) {
                LOG.debug("Unable to probe last message tail offset for stream '{}' with wait {} ms: {}",
                        stream, waitMs, e.getMessage());
            }
        }
        return 0;
    }

    static long probeLastMessageOffsetInclusive(
            Environment env, String stream, long firstMessageWaitMs)
            throws InterruptedException {
        return probeMessageOffsetInclusive(
                env,
                stream,
                com.rabbitmq.stream.OffsetSpecification.last(),
                firstMessageWaitMs);
    }

    static long probeMessageOffsetInclusive(
            Environment env,
            String stream,
            com.rabbitmq.stream.OffsetSpecification offsetSpecification,
            long firstMessageWaitMs)
            throws InterruptedException {
        ArrayBlockingQueue<Long> observedOffsets = new ArrayBlockingQueue<>(1);
        AtomicLong maxObservedOffset = new AtomicLong(-1L);
        com.rabbitmq.stream.Consumer probe = null;
        try {
            probe = env.consumerBuilder()
                    .stream(stream)
                    .offset(offsetSpecification)
                    .noTrackingStrategy()
                    .messageHandler((context, message) -> {
                        long offset = context.offset();
                        maxObservedOffset.accumulateAndGet(offset, Math::max);
                        observedOffsets.offer(offset);
                    })
                    .flow()
                    .initialCredits(1)
                    // Probe callback never calls context.processed(), so use a strategy that
                    // does not depend on processed() to keep chunk delivery moving.
                    .strategy(ConsumerFlowStrategy.creditOnChunkArrival(1))
                    .builder()
                    .build();

            long firstWaitMs = Math.max(1L, firstMessageWaitMs);
            Long first = observedOffsets.poll(firstWaitMs, TimeUnit.MILLISECONDS);
            if (first == null) {
                return -1L;
            }

            long maxSeen = Math.max(first, maxObservedOffset.get());
            long requestedExtraWaitMs = Math.min(
                    TAIL_PROBE_MAX_EXTRA_WAIT_MS,
                    Math.max(TAIL_PROBE_DRAIN_WAIT_MS, firstWaitMs * 3));
            long maxAllowedExtraWaitMs = Math.max(0L, TAIL_PROBE_MAX_TOTAL_WAIT_MS - firstWaitMs);
            long extraWaitMs = Math.min(requestedExtraWaitMs, maxAllowedExtraWaitMs);
            if (extraWaitMs <= 0L) {
                return maxSeen;
            }
            long idleGraceMs = Math.min(
                    extraWaitMs,
                    Math.max(TAIL_PROBE_DRAIN_WAIT_MS, TAIL_PROBE_IDLE_GRACE_MS));
            long deadlineNanos = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(extraWaitMs);
            long lastAdvanceNanos = System.nanoTime();
            while (true) {
                long remainingNanos = deadlineNanos - System.nanoTime();
                if (remainingNanos <= 0) {
                    break;
                }
                long remainingMs = Math.max(1L, TimeUnit.NANOSECONDS.toMillis(remainingNanos));
                long pollMs = Math.max(1L, Math.min(TAIL_PROBE_DRAIN_WAIT_MS, remainingMs));
                Long next = observedOffsets.poll(pollMs, TimeUnit.MILLISECONDS);
                long observed = maxObservedOffset.get();
                boolean advanced = false;
                if (next != null && next > maxSeen) {
                    maxSeen = next;
                    advanced = true;
                }
                if (observed > maxSeen) {
                    maxSeen = observed;
                    advanced = true;
                }
                if (advanced) {
                    lastAdvanceNanos = System.nanoTime();
                    continue;
                }
                long idleMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - lastAdvanceNanos);
                if (idleMs >= idleGraceMs) {
                    break;
                }
            }
            return maxSeen;
        } finally {
            if (probe != null) {
                try {
                    probe.close();
                } catch (Exception e) {
                    LOG.debug("Error closing tail probe consumer for stream '{}'", stream, e);
                }
            }
        }
    }

    /**
     * Resolve the starting offset for a single stream based on the configured
     * {@code startingOffsets} mode.
     */
    long resolveStartingOffset(String stream) {
        // Check for per-stream timestamp override
        if (options.getStartingOffsets() == StartingOffsetsMode.TIMESTAMP) {
            Map<String, Long> perStreamTs = options.getStartingOffsetsByTimestamp();
            if (perStreamTs != null && perStreamTs.containsKey(stream)) {
                long anchor = resolveTimestampStartingOffset(getEnvironment(), stream, perStreamTs.get(stream));
                // putIfAbsent: the no-match tail fallback stores NO_TIMESTAMP_ANCHOR for
                // the stream during resolution (the fallback start is an offset decision,
                // not a timestamp match) and that sentinel must not be overwritten.
                timestampAnchors.putIfAbsent(stream, anchor);
                return anchor;
            }
        }
        return switch (options.getStartingOffsets()) {
            case EARLIEST -> resolveFirstAvailable(stream);
            case LATEST -> resolveLatestStartingOffset(stream);
            case OFFSET -> options.getStartingOffset();
            case TIMESTAMP -> {
                long anchor = resolveTimestampStartingOffset(
                        getEnvironment(), stream, options.getStartingTimestamp());
                // putIfAbsent: see the per-stream branch above.
                timestampAnchors.putIfAbsent(stream, anchor);
                yield anchor;
            }
        };
    }

    private long resolveLatestStartingOffset(String stream) {
        Environment env = getEnvironment();
        try {
            StreamStats stats = StreamStatsResolver.query(env, stream);
            stats.firstOffset();
            latestStartedOnEmptyStreams.remove(stream);
            // Prefer the exact last-message probe when it succeeds. Stats can lag fresh
            // publishes or overshoot after a stream is deleted and recreated, so use them
            // only as a fallback when the probe observes no message (probe-wins, matching
            // queryStreamTailOffsetForLatest).
            long statsTail = resolveTailOffset(stats);
            long probedTail = probeTailOffsetForLatestWithCache(env, stream);
            return probedTail > 0L ? probedTail : statsTail;
        } catch (NoOffsetException e) {
            latestStartedOnEmptyStreams.add(stream);
            return 0L;
        } catch (com.rabbitmq.stream.StreamDoesNotExistException e) {
            if (options.isFailOnDataLoss()) {
                throw new IllegalStateException(
                        "Stream '" + stream + "' does not exist. Set failOnDataLoss=false to skip.", e);
            }
            LOG.warn("Stream '{}' does not exist, using offset 0 (failOnDataLoss=false)", stream);
            return 0L;
        } catch (Exception e) {
            throw new IllegalStateException(
                    "Failed to resolve latest starting offset for stream '" + stream + "'", e);
        }
    }

    /**
     * Resolve a stable planning start offset for timestamp mode by probing the broker with
     * {@link com.rabbitmq.stream.OffsetSpecification#timestamp(long)}.
     *
     * <p>Using firstAvailable as a planning lower bound causes empty early split ranges
     * when the timestamp maps much later in the stream. This method aligns planning with
     * broker timestamp seek behavior.
     */
    private long resolveTimestampStartingOffset(Environment env, String stream, long timestamp) {
        long firstAvailable;
        try {
            firstAvailable = resolveFirstAvailable(stream);
        } catch (Exception e) {
            throw new IllegalStateException(
                    "Failed to resolve first available offset for timestamp start in stream '"
                            + stream + "'", e);
        }
        // Prove-absence pre-check (FABLE-EXPLORE-1), mirroring the batch planner in
        // RabbitMQScan: when every timestamp observed in the last available chunk is
        // strictly before the requested timestamp, the broker attaches the timestamp
        // probe at the tail and no message can ever satisfy it — a broker-provable
        // no-match. Without this, startingOffsetsByTimestampStrategy=latest was only
        // reachable via NoOffsetException (empty stream) and a streaming query with a
        // timestamp beyond all data burned the full probe budget before failing with
        // TimestampResolutionTimeoutException. The (inconclusive) pre-check elapsed
        // time is charged against the probe budget so planning stays bounded.
        long totalProbeBudgetMs = timestampStartProbeTimeoutMs();
        long preCheckStartNanos = System.nanoTime();
        if (RabbitMQScan.proveAllBeforeCutoff(env, stream, timestamp,
                RabbitMQScan.proveAbsenceBudgetMs(totalProbeBudgetMs)) >= 0L) {
            return handleTimestampStartNoMatch(env, stream, firstAvailable, timestamp);
        }
        long preCheckElapsedMs = (System.nanoTime() - preCheckStartNanos) / 1_000_000L;
        long remainingProbeBudgetMs = Math.max(1L, totalProbeBudgetMs - preCheckElapsedMs);

        final int maxAttempts = 3;
        for (int attempt = 1; attempt <= maxAttempts; attempt++) {
            BlockingQueue<Long> observedOffsets = new LinkedBlockingQueue<>();
            com.rabbitmq.stream.Consumer probe = null;
            try {
                probe = env.consumerBuilder()
                        .stream(stream)
                        .offset(com.rabbitmq.stream.OffsetSpecification.timestamp(timestamp))
                        .noTrackingStrategy()
                        .messageHandler((context, message) -> observedOffsets.offer(context.offset()))
                        .flow()
                        .initialCredits(1)
                        .strategy(ConsumerFlowStrategy.creditOnChunkArrival(1))
                        .builder()
                        .build();

                Long observed = observedOffsets.poll(remainingProbeBudgetMs,
                        TimeUnit.MILLISECONDS);
                if (observed != null) {
                    return Math.max(firstAvailable, observed);
                }

                // Probe budget exhausted without a result. We cannot prove a no-match;
                // falling back to tail/earliest could silently skip or over-include
                // records. Fail planning so the operator can extend the budget.
                throw new TimestampResolutionTimeoutException(
                        "Timed out resolving starting timestamp " + timestamp
                                + " for stream '" + stream + "' after "
                                + timestampStartProbeTimeoutMs() + " ms. "
                                + "The streaming start-offset probe budget is capped at "
                                + MAX_TIMESTAMP_START_PROBE_TIMEOUT_MS + " ms.");
            } catch (NoOffsetException e) {
                return handleTimestampStartNoMatch(env, stream, firstAvailable, timestamp);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new IllegalStateException(
                        "Interrupted resolving timestamp start offset for stream '" + stream + "'",
                        e);
            } catch (TimestampResolutionTimeoutException e) {
                // Probe-budget exhaustion is operational, not transient broker state;
                // do not retry, surface to the caller so the operator can extend the
                // budget.
                throw e;
            } catch (Exception e) {
                if (attempt < maxAttempts) {
                    LOG.warn("Failed to resolve timestamp start offset for stream '{}' (attempt {}/{}): {}",
                            stream, attempt, maxAttempts, e.getMessage());
                    continue;
                }
                throw new IllegalStateException(
                        "Failed to resolve timestamp start offset for stream '" + stream + "'", e);
            } finally {
                if (probe != null) {
                    try {
                        probe.close();
                    } catch (Exception e) {
                        LOG.debug("Error closing timestamp-start probe consumer for stream '{}'",
                                stream, e);
                    }
                }
            }
        }
        throw new IllegalStateException(
                "Failed to resolve timestamp start offset for stream '" + stream + "'");
    }

    private long handleTimestampStartNoMatch(
            Environment env, String stream, long firstAvailable, long timestamp) {
        if (options.getStartingOffsetsByTimestampStrategy()
                == StartingOffsetsByTimestampStrategy.LATEST) {
            // The fallback start is an offset decision (tail at planning time), not a
            // timestamp match. Disable the per-stream timestamp anchor so first-batch
            // readers attach by offset: a timestamp(ts) attach with a beyond-all-data
            // timestamp never delivers, and the first non-empty range would commit
            // empty — silently skipping records. Kafka parity: after the fallback,
            // records published later are delivered regardless of their timestamps.
            timestampAnchors.put(stream, NO_TIMESTAMP_ANCHOR);
            long tailExclusive = queryStreamTailOffsetForLatest(env, stream);
            return Math.max(firstAvailable, tailExclusive);
        }
        throw new IllegalStateException(
                "No offset matched the requested starting timestamp " + timestamp
                        + " for stream '" + stream + "'. "
                        + "Set '" + ConnectorOptions.STARTING_OFFSETS_BY_TIMESTAMP_STRATEGY
                        + "=latest' to fall back to tail.");
    }

    private long timestampStartProbeTimeoutMs() {
        return Math.max(
                MIN_TIMESTAMP_START_PROBE_TIMEOUT_MS,
                Math.min(options.getPollTimeoutMs(), MAX_TIMESTAMP_START_PROBE_TIMEOUT_MS));
    }

    private long queryStreamTailOffsetForLatest(Environment env, String stream) {
        StreamStats stats;
        try {
            stats = streamStatsCache.getOrLoad(env, stream);
        } catch (StreamDoesNotExistException | StreamNotAvailableException e) {
            if (options.isFailOnDataLoss()) {
                throw new IllegalStateException(
                        "Stream '" + stream + "' does not exist or is unavailable. " +
                                "It may have been deleted. Set failOnDataLoss=false to skip.", e);
            }
            LOG.warn("Stream '{}' does not exist or is unavailable, " +
                    "skipping (failOnDataLoss=false)", stream);
            latestStartedOnEmptyStreams.remove(stream);
            return 0L;
        } catch (Exception e) {
            throw new IllegalStateException(
                    "Failed to query stream stats for '" + stream + "'", e);
        }

        // Prefer the exact last-message probe when it succeeds. Stats can lag fresh
        // publishes or overshoot after recreation, so use them only as fallback.
        long statsTail = resolveTailOffset(stats);
        long probedTail = probeTailOffsetForLatestWithCache(env, stream);
        if (probedTail == 0L && statsTail > 0L) {
            probedTail = probeTailOffsetPastTrackingEntries(env, stream, statsTail);
        }
        long resolved = probedTail > 0L ? probedTail : statsTail;

        if (probedTail == 0L && latestStartedOnEmptyStreams.contains(stream)) {
            try {
                long firstAvailable = stats.firstOffset();
                resolved = Math.max(
                        resolved,
                        Math.max(statsTail, firstAvailable + 1L));
            } catch (NoOffsetException e) {
                return 0L;
            } catch (RuntimeException e) {
                LOG.debug("Unable to refine latest tail offset for stream '{}': {}",
                        stream, e.toString());
            }
        }

        if (resolved > 0L) {
            latestStartedOnEmptyStreams.remove(stream);
        }
        return resolved;
    }

    private TailRefresh refreshTailOffsetForDataLossCheck(String stream, long currentTail) {
        latestTailProbeCache.remove(stream);
        Environment env = getEnvironment();
        StreamStats stats;
        try {
            stats = StreamStatsResolver.query(env, stream);
        } catch (com.rabbitmq.stream.StreamDoesNotExistException e) {
            throw new IllegalStateException(
                    "Stream '" + stream + "' does not exist. "
                            + "It may have been deleted. Set failOnDataLoss=false to skip.", e);
        } catch (Exception e) {
            throw new IllegalStateException(
                    "Failed to query stream stats for '" + stream + "'", e);
        }

        long refreshedTail = 0L;
        boolean confirmed = false;
        try {
            refreshedTail = stats.committedOffset() + 1L;
            confirmed = true;
        } catch (NoOffsetException e) {
            // Broker does not expose a precise tail for this stream yet.
        } catch (RuntimeException e) {
            LOG.debug("committedOffset() not available while refreshing tail for '{}': {}",
                    stream, e.toString());
        }
        try {
            refreshedTail = Math.max(refreshedTail, stats.committedChunkId());
        } catch (NoOffsetException e) {
            // Empty streams have a confirmed tail of 0.
            confirmed = true;
        }

        long probedTail = probeTailOffsetFromLastMessageWithRetry(env, stream);
        if (probedTail == 0L && refreshedTail > 0L) {
            probedTail = probeTailOffsetFromOffsetWithRetry(env, stream, refreshedTail);
        }
        if (probedTail > 0L) {
            refreshedTail = Math.max(refreshedTail, probedTail);
            confirmed = true;
            latestTailProbeCache.put(
                    stream,
                    new CachedTailProbe(
                            probedTail,
                            System.nanoTime()
                                    + TimeUnit.MILLISECONDS.toNanos(options.getTailProbeCacheMs())));
        } else {
            latestTailProbeCache.remove(stream);
        }

        if (probedTail == 0L && latestStartedOnEmptyStreams.contains(stream)) {
            try {
                refreshedTail = Math.max(refreshedTail, stats.firstOffset() + 1L);
            } catch (NoOffsetException e) {
                confirmed = true;
            }
        }
        return new TailRefresh(Math.max(currentTail, refreshedTail), confirmed);
    }

    private long probeTailOffsetForLatestWithCache(Environment env, String stream) {
        long nowNanos = System.nanoTime();
        CachedTailProbe cached = latestTailProbeCache.get(stream);
        if (cached != null && nowNanos < cached.expiresAtNanos()) {
            return cached.tailExclusive();
        }
        long probedTail = probeTailOffsetFromLastMessageWithRetry(env, stream);
        if (probedTail > 0L) {
            latestTailProbeCache.put(
                    stream,
                    new CachedTailProbe(
                            probedTail,
                            nowNanos + TimeUnit.MILLISECONDS.toNanos(options.getTailProbeCacheMs())));
        } else {
            latestTailProbeCache.remove(stream);
        }
        return probedTail;
    }

    private long queryStreamTailOffsetForAvailableNow(Environment env, String stream) {
        // Match queryStreamTailOffsetForLatest's stats+probe semantics: committedOffset()
        // can lag freshly-published messages, so we take max(statsTail, probedTail) to
        // capture the true tail at snapshot time. Seed the per-trigger probe cache so
        // subsequent latestOffset() calls reuse the fresh probe value.
        long statsTail = queryStreamTailOffset(env, stream);
        long probedTail = probeTailOffsetFromLastMessageWithRetry(env, stream);
        if (probedTail == 0L && statsTail > 0L) {
            // OffsetSpecification.last() can resolve to a tracking-only chunk.
            // Resume from the stats lower bound to discover user messages that
            // precede a later tracking entry in the physical stream.
            probedTail = probeTailOffsetPastTrackingEntries(env, stream, statsTail);
        }
        long nowNanos = System.nanoTime();
        if (probedTail > 0L) {
            latestTailProbeCache.put(stream, new CachedTailProbe(
                    probedTail,
                    nowNanos + TimeUnit.MILLISECONDS.toNanos(options.getTailProbeCacheMs())));
        } else {
            latestTailProbeCache.remove(stream);
        }
        return probedTail > 0L ? probedTail : statsTail;
    }

    /**
     * Resolve the first available offset for a stream.
     *
     * @return first offset, or 0 if the stream is empty
     */
    private long resolveFirstAvailable(String stream) {
        try {
            StreamStats stats = StreamStatsResolver.query(getEnvironment(), stream);
            return stats.firstOffset();
        } catch (NoOffsetException e) {
            return 0;
        } catch (com.rabbitmq.stream.StreamDoesNotExistException e) {
            if (options.isFailOnDataLoss()) {
                throw new IllegalStateException(
                        "Stream '" + stream + "' does not exist. Set failOnDataLoss=false to skip.", e);
            }
            LOG.warn("Stream '{}' does not exist, using offset 0 (failOnDataLoss=false)", stream);
            return 0;
        } catch (IllegalStateException e) {
            throw e;
        } catch (Exception e) {
            throw new IllegalStateException(
                    "Failed to query first offset for stream '" + stream + "'", e);
        }
    }

    boolean useConfiguredStartingOffset(String stream, long startOffset) {
        if (options.getStartingOffsets() != StartingOffsetsMode.TIMESTAMP) {
            return false;
        }
        long anchor = resolveTimestampAnchor(stream);
        return anchor != NO_TIMESTAMP_ANCHOR && anchor == startOffset;
    }

    /**
     * Return the per-stream timestamp-anchor offset, lazily re-resolving it once per
     * stream per driver lifetime when it is not already cached (the query-restart case,
     * where {@link #initialOffsets} is not repopulated). On probe failure the
     * {@link #NO_TIMESTAMP_ANCHOR} sentinel is cached and returned so planning fails open
     * (no reader-side timestamp filter) and never re-probes.
     */
    private long resolveTimestampAnchor(String stream) {
        Long cached = timestampAnchors.get(stream);
        if (cached != null) {
            return cached;
        }
        // Resolve the broker probe OUTSIDE the map so no bin lock is held during blocking
        // I/O. putIfAbsent makes the first writer win; a rare concurrent re-probe is
        // harmless (resolution is idempotent), and the result is cached at most once.
        long anchor;
        Long timestamp;
        Map<String, Long> perStreamTs = options.getStartingOffsetsByTimestamp();
        if (perStreamTs != null && perStreamTs.containsKey(stream)) {
            timestamp = perStreamTs.get(stream);
        } else {
            // May be null when only a per-stream map is configured and this stream is
            // not covered (e.g. a superstream partition discovered after restart) —
            // there is no anchor to compare against, so fail open below.
            timestamp = options.getStartingTimestamp();
        }
        if (timestamp == null) {
            anchor = NO_TIMESTAMP_ANCHOR;
        } else {
            try {
                anchor = resolveTimestampStartingOffset(getEnvironment(), stream, timestamp);
            } catch (Exception e) {
                LOG.warn("Failed to re-resolve timestamp anchor for stream '{}' after restart; "
                        + "reader-side timestamp filter disabled for this stream", stream, e);
                anchor = NO_TIMESTAMP_ANCHOR;
            }
        }
        Long existing = timestampAnchors.putIfAbsent(stream, anchor);
        return existing != null ? existing : anchor;
    }

    long resolveMissingStartOffset(
            String stream,
            String location,
            Map<String, Long> fromCheckpoint,
            boolean discoveredAfterStart) {
        synchronized (mutableStateLock) {
            Map<String, Long> initial = this.initialOffsets;
            if (initial != null) {
                Long initialOffset = initial.get(stream);
                if (initialOffset != null) {
                    LOG.warn("Missing start offset for stream '{}' at {}; using initialOffset={}",
                            stream, location, initialOffset);
                    return initialOffset;
                }
            }
        }

        if (fromCheckpoint != null) {
            Long committedOffset = fromCheckpoint.get(stream);
            if (committedOffset != null) {
                LOG.warn("Missing start offset for stream '{}' at {}; using checkpoint offset={}",
                        stream, location, committedOffset);
                return committedOffset;
            }
        }

        long resolved;
        if (options.isSuperStreamMode() && discoveredAfterStart) {
            resolved = resolveFirstAvailable(stream);
            LOG.warn("Missing start offset for stream '{}' at {}; initializing newly discovered "
                            + "superstream partition from first available offset {}",
                    stream, location, resolved);
        } else {
            resolved = resolveStartingOffset(stream);
            LOG.warn("Missing start offset for stream '{}' at {}; resolved from startingOffsets={} => {}",
                    stream, location, options.getStartingOffsets(), resolved);
        }
        synchronized (mutableStateLock) {
            Map<String, Long> newInitial = this.initialOffsets == null 
                    ? new LinkedHashMap<>() 
                    : new LinkedHashMap<>(this.initialOffsets);
            newInitial.putIfAbsent(stream, resolved);
            this.initialOffsets = newInitial;
        }
        return resolved;
    }

    static String deriveConsumerName(ConnectorOptions options, String checkpointLocation) {
        String configured = options.getConsumerName();
        if (configured != null && !configured.isBlank()) {
            return configured;
        }
        if (checkpointLocation == null || checkpointLocation.isBlank()) {
            return null;
        }
        String legacyHash = Integer.toUnsignedString(checkpointLocation.hashCode(), 16);
        String strongHash = sha256Hex(checkpointLocation);
        return DERIVED_CONSUMER_NAME_PREFIX
                + legacyHash
                + "-"
                + strongHash.substring(0, DERIVED_CONSUMER_NAME_HASH_HEX_LENGTH);
    }

    static String deriveLegacyConsumerName(String checkpointLocation) {
        if (checkpointLocation == null || checkpointLocation.isBlank()) {
            return null;
        }
        return DERIVED_CONSUMER_NAME_PREFIX
                + Integer.toUnsignedString(checkpointLocation.hashCode(), 16);
    }

    private static String sha256Hex(String value) {
        try {
            byte[] digest = MessageDigest.getInstance("SHA-256")
                    .digest(value.getBytes(StandardCharsets.UTF_8));
            return HexFormat.of().formatHex(digest);
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException("SHA-256 is unavailable", e);
        }
    }

    private static LongAccumulator[] createMessageSizeAccumulators(String scope) {
        try {
            Option<SparkSession> activeSession = SparkSession.getActiveSession();
            if (activeSession == null || activeSession.isEmpty()) {
                return new LongAccumulator[]{null, null};
            }
            SparkContext sparkContext = activeSession.get().sparkContext();
            if (sparkContext == null) {
                return new LongAccumulator[]{null, null};
            }
            String suffix = (scope == null || scope.isBlank())
                    ? "default"
                    : Integer.toUnsignedString(scope.hashCode(), 16);
            LongAccumulator bytes = sparkContext.longAccumulator(
                    "sparkling-rabbit-message-bytes-" + suffix);
            LongAccumulator records = sparkContext.longAccumulator(
                    "sparkling-rabbit-message-records-" + suffix);
            return new LongAccumulator[]{bytes, records};
        } catch (RuntimeException e) {
            LOG.debug("Unable to initialize Spark accumulators for message-size tracking: {}",
                    e.toString());
            return new LongAccumulator[]{null, null};
        }
    }

    private int drainAverageFromAccumulators() {
        if (messageSizeBytesAccumulator == null || messageSizeRecordsAccumulator == null) {
            return currentEstimatedMessageSize();
        }
        long totalBytes = messageSizeBytesAccumulator.value();
        long totalRecords = messageSizeRecordsAccumulator.value();
        synchronized (mutableStateLock) {
            int currentEstimate = estimatedMessageSize;
            long deltaBytes = totalBytes - lastAccumulatedMessageBytes;
            long deltaRecords = totalRecords - lastAccumulatedMessageRecords;
            if (deltaBytes < 0 || deltaRecords <= 0) {
                return currentEstimate;
            }
            lastAccumulatedMessageBytes = totalBytes;
            lastAccumulatedMessageRecords = totalRecords;
            return Math.max(1, (int) (deltaBytes / deltaRecords));
        }
    }

    final int currentEstimatedMessageSize() {
        synchronized (mutableStateLock) {
            return estimatedMessageSize;
        }
    }

    private int setEstimatedMessageSizeAndGetPrevious(int newEstimate) {
        synchronized (mutableStateLock) {
            int previous = estimatedMessageSize;
            estimatedMessageSize = newEstimate;
            return previous;
        }
    }

    private static String deriveMessageSizeTrackerScope(
            String checkpointLocation, String effectiveConsumerName) {
        if (checkpointLocation != null && !checkpointLocation.isBlank()) {
            return "cp-" + Integer.toUnsignedString(checkpointLocation.hashCode(), 16);
        }
        if (effectiveConsumerName != null && !effectiveConsumerName.isBlank()) {
            return "consumer-" + effectiveConsumerName;
        }
        return null;
    }

    static long resolveTailOffset(StreamStats stats) {
        // committedOffset() is exact (available on RabbitMQ 4.3+).
        try {
            return stats.committedOffset() + 1;
        } catch (NoOffsetException e) {
            // Broker does not have a committed offset yet.
        } catch (RuntimeException e) {
            LOG.debug("committedOffset() not available, falling back to committedChunkId(): {}",
                    e.toString());
        }

        // committedChunkId() returns the first offset of the last committed chunk.
        // Do NOT add 1: tracking chunks created by storeOffset() can push
        // committedChunkId past the last user message, and +1 would overshoot.
        // Returning the raw value is a safe lower bound — callers combine it
        // with a probe for the actual tail.
        try {
            return stats.committedChunkId();
        } catch (NoOffsetException e) {
            return 0;
        }
    }

    private void persistBrokerOffsets(Map<String, Long> endOffsets) {
        if (endOffsets == null || endOffsets.isEmpty()) {
            return;
        }
        if (!options.isStoreBrokerOffsets(true)) {
            return;
        }
        String consumerName = effectiveConsumerName;
        if (consumerName == null || consumerName.isEmpty()) {
            return;
        }
        if (lastStoredEndOffsets != null && lastStoredEndOffsets.equals(endOffsets)) {
            return;
        }

        List<Map.Entry<String, Long>> toStore = new ArrayList<>();
        for (Map.Entry<String, Long> entry : endOffsets.entrySet()) {
            String stream = entry.getKey();
            long offset = entry.getValue();
            if (offset > 0) {
                if (lastStoredEndOffsets == null || !Objects.equals(lastStoredEndOffsets.get(stream), offset)) {
                    toStore.add(entry);
                }
            }
        }
        if (toStore.isEmpty()) {
            return;
        }

        Environment env = getEnvironment();
        List<Future<?>> futures = new ArrayList<>();
        AtomicBoolean storeFailureObserved = new AtomicBoolean(false);
        for (Map.Entry<String, Long> entry : toStore) {
            String stream = entry.getKey();
            long lastProcessed = entry.getValue() - 1;
            futures.add(brokerCommitExecutor.submit(() -> {
                try {
                    env.storeOffset(consumerName, stream, lastProcessed);
                    LOG.debug("Stored offset {} for consumer '{}' on stream '{}'",
                            lastProcessed, consumerName, stream);
                    streamStatsCache.invalidate(stream);
                } catch (Exception e) {
                    if (!options.isFailOnDataLoss() && isMissingStreamException(e)) {
                        LOG.debug("Skipping broker offset store for deleted stream '{}' " +
                                        "(failOnDataLoss=false)",
                                stream);
                        return;
                    }
                    storeFailureObserved.set(true);
                    LOG.warn("Failed to store offset {} for consumer '{}' on stream '{}': {}",
                            lastProcessed, consumerName, stream, e.getMessage());
                }
            }));
        }

        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(COMMIT_TIMEOUT_SECONDS);
        boolean cancelOutstanding = false;
        boolean commitObservationComplete = true;
        for (Future<?> f : futures) {
            long remaining = deadline - System.nanoTime();
            if (remaining <= 0) {
                LOG.warn("Broker offset commit timed out after {}s " +
                                "(best-effort, Spark checkpoint is source of truth)",
                        COMMIT_TIMEOUT_SECONDS);
                cancelOutstanding = true;
                commitObservationComplete = false;
                break;
            }
            try {
                f.get(remaining, TimeUnit.NANOSECONDS);
            } catch (TimeoutException e) {
                LOG.warn("Broker offset commit timed out after {}s " +
                                "(best-effort, Spark checkpoint is source of truth)",
                        COMMIT_TIMEOUT_SECONDS);
                cancelOutstanding = true;
                commitObservationComplete = false;
                break;
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                cancelOutstanding = true;
                commitObservationComplete = false;
                break;
            } catch (ExecutionException e) {
                // Already logged in task
                commitObservationComplete = false;
            }
        }
        if (cancelOutstanding) {
            for (Future<?> f : futures) {
                if (!f.isDone()) {
                    f.cancel(true);
                }
            }
        }
        if (storeFailureObserved.get()) {
            commitObservationComplete = false;
        }

        if (commitObservationComplete) {
            synchronized (mutableStateLock) {
                lastStoredEndOffsets = new LinkedHashMap<>(endOffsets);
            }
        }
    }

    private Map<String, Long> resolveStopPersistenceOffsets() {
        // Spark calls commit() for batch N only while constructing batch N+1, so the
        // last completed batch of a query is never passed to commit(). Its offsets
        // are only in the checkpoint's commit log, which therefore has to be
        // consulted even when commit() was called; take the furthest of the two.
        Map<String, Long> committed = lastCommittedEndOffsets;
        Map<String, Long> fromCheckpoint = loadCommittedOffsetsFromCheckpoint();
        boolean hasCommitted = committed != null && !committed.isEmpty();
        boolean hasCheckpoint = fromCheckpoint != null && !fromCheckpoint.isEmpty();
        if (hasCommitted && hasCheckpoint) {
            Map<String, Long> merged = new LinkedHashMap<>(committed);
            fromCheckpoint.forEach((stream, offset) -> merged.merge(stream, offset, Math::max));
            return merged;
        }
        if (hasCommitted) {
            return committed;
        }
        if (hasCheckpoint) {
            return fromCheckpoint;
        }
        if (shouldPersistCachedConsumedOffsetsOnStop()) {
            RabbitMQStreamOffset consumed = cachedConsumedOffset;
            if (consumed != null && !consumed.getStreamOffsets().isEmpty()) {
                LOG.debug("Falling back to cached consumed offsets for stop-time broker persistence: {}",
                        consumed.getStreamOffsets());
                return new LinkedHashMap<>(consumed.getStreamOffsets());
            }
            // mergeOffsets() may not have fired before stop() in a single-batch real-time
            // query. Fall back to cachedLatestOffset so a stop right after the source's
            // first latestOffset() call still records broker-side progress instead of
            // throwing away the consumer name's only chance to advance.
            RabbitMQStreamOffset latest = cachedLatestOffset;
            if (latest != null && !latest.getStreamOffsets().isEmpty()) {
                LOG.debug("Falling back to cached latest offsets for stop-time broker persistence: {}",
                        latest.getStreamOffsets());
                return new LinkedHashMap<>(latest.getStreamOffsets());
            }
        }
        return null;
    }

    boolean shouldPersistCachedConsumedOffsetsOnStop() {
        return false;
    }

    Map<String, Long> loadCommittedOffsetsFromCheckpoint() {
        Path sourceCheckpointPath = toCheckpointPath();
        if (sourceCheckpointPath == null) {
            return null;
        }
        CheckpointOffsetContext context = resolveCheckpointOffsetContext(sourceCheckpointPath);
        if (context == null) {
            return null;
        }
        if (context.sourceId() == null) {
            LOG.debug("Skipping stop-time checkpoint offset fallback for '{}' because source id " +
                            "cannot be derived from checkpoint path",
                    checkpointLocation);
            return null;
        }

        try {
            FileSystem fs = context.queryCheckpointPath().getFileSystem(hadoopConfiguration());
            Path commitsDir = new Path(context.queryCheckpointPath(), "commits");
            Path offsetsDir = new Path(context.queryCheckpointPath(), "offsets");
            if (!isDirectory(fs, commitsDir) || !isDirectory(fs, offsetsDir)) {
                return null;
            }

            long latestCommittedBatch = latestBatchId(fs, commitsDir);
            if (latestCommittedBatch < 0) {
                return null;
            }
            Path offsetFile = new Path(offsetsDir, Long.toString(latestCommittedBatch));
            if (!isFile(fs, offsetFile)) {
                return null;
            }

            List<String> lines = readAllLines(fs, offsetFile);
            if (lines.size() < 3) {
                return null;
            }

            Set<String> knownStreams = new LinkedHashSet<>();
            List<String> discovered = discoverStreams();
            if (discovered != null) {
                knownStreams.addAll(discovered);
            }

            Map<String, Long> parsed = selectCheckpointOffsets(lines, context.sourceId(), knownStreams);
            if (parsed != null) {
                return parsed;
            }
        } catch (Exception e) {
            LOG.debug("Unable to load committed offsets from checkpoint '{}': {}",
                    checkpointLocation, e.toString());
        }
        return null;
    }

    /**
     * Pick this source's entry out of a Spark offset log file.
     *
     * <p>Spark writes two layouts. Version 1 (the default) lists one offset per
     * line in source order, so the source is found by its positional index, which
     * is also the last segment of its {@code sources/<index>} metadata path.
     * Version 2 (used by Spark 4.3+ for named sources, and whenever
     * {@code spark.sql.streaming.offsetLog.formatVersion=2}) writes
     * {@code <sourceId>:<offset json>} lines in no guaranteed order, where the
     * source id is the source name or the positional index, again matching the
     * last segment of the metadata path.
     *
     * <p>Spark 4.2 names the metadata path of a named source but still writes
     * version 1. That is resolved only for a single-source query; with several
     * sources the entry cannot be attributed and {@code null} is returned.
     */
    private Map<String, Long> selectCheckpointOffsets(
            List<String> lines,
            String sourceId,
            Set<String> knownStreams) {
        if (CHECKPOINT_OFFSET_LOG_V2.equals(lines.get(0).trim())) {
            String prefix = sourceId + ":";
            for (int i = 2; i < lines.size(); i++) {
                String line = lines.get(i);
                if (line.startsWith(prefix)) {
                    return parseCheckpointOffsetLine(line.substring(prefix.length()), knownStreams);
                }
            }
            return null;
        }

        // Positional (v1) log. A single entry is this source's whatever the directory
        // is called: Spark accepts all-digit source names, so "sources/7" need not
        // mean the eighth source.
        if (lines.size() == 3) {
            return parseCheckpointOffsetLine(lines.get(2), knownStreams);
        }

        // Several sources. Named sources (Spark 4.2 keeps the v1 layout for them) give
        // no proven mapping from name to position, and matching entries by stream name
        // can pick another source's offsets, e.g. after a superstream's partitions
        // change. Skip the fallback rather than risk resuming from the wrong offsets.
        // Naming is all-or-nothing and requires source evolution, so that setting also
        // identifies an all-digit name.
        Integer sourceIndex = parseNonNegativeInt(sourceId);
        if (sourceIndex == null || isSourceEvolutionEnabled()) {
            LOG.debug("Skipping checkpoint offset fallback for named source '{}': positional " +
                    "offset log with {} sources", sourceId, lines.size() - 2);
            return null;
        }
        int lineIndex = 2 + sourceIndex;
        if (lineIndex >= lines.size()) {
            return null;
        }
        return parseCheckpointOffsetLine(lines.get(lineIndex), knownStreams);
    }

    /**
     * Whether the query runs with {@code spark.sql.streaming.queryEvolution.enableSourceEvolution},
     * in which case Spark requires every source to be named.
     */
    boolean isSourceEvolutionEnabled() {
        try {
            Option<SparkSession> session = SparkSession.getActiveSession();
            if (session == null || session.isEmpty()) {
                session = SparkSession.getDefaultSession();
            }
            if (session == null || session.isEmpty()) {
                return false;
            }
            return Boolean.parseBoolean(session.get().conf()
                    .get("spark.sql.streaming.queryEvolution.enableSourceEvolution", "false"));
        } catch (RuntimeException e) {
            return false;
        }
    }

    private Map<String, Long> parseCheckpointOffsetLine(
            String line,
            Set<String> knownStreams) {
        String raw = line == null ? "" : line.trim();
        if (raw.isEmpty() || "-".equals(raw)) {
            return null;
        }
        try {
            Map<String, Long> parsed = RabbitMQStreamOffset.fromJson(raw).getStreamOffsets();
            if (parsed.isEmpty()) {
                return null;
            }
            if (!knownStreams.isEmpty() && Collections.disjoint(knownStreams, parsed.keySet())) {
                return null;
            }
            return new LinkedHashMap<>(parsed);
        } catch (RuntimeException ignored) {
            return null;
        }
    }

    private CheckpointOffsetContext resolveCheckpointOffsetContext(Path sourceCheckpointPath) {
        String fileName = sourceCheckpointPath.getName();
        Path parent = sourceCheckpointPath.getParent();
        if (fileName != null && !fileName.isEmpty() && parent != null) {
            String parentName = parent.getName();
            // sources/<index> for positional sources, sources/<name> for named ones.
            if ("sources".equals(parentName)) {
                Path queryCheckpointPath = parent.getParent();
                if (queryCheckpointPath == null) {
                    return null;
                }
                return new CheckpointOffsetContext(queryCheckpointPath, fileName);
            }
        }
        return new CheckpointOffsetContext(sourceCheckpointPath, null);
    }

    private Integer parseNonNegativeInt(String value) {
        if (value == null || value.isBlank()) {
            return null;
        }
        for (int i = 0; i < value.length(); i++) {
            if (!Character.isDigit(value.charAt(i))) {
                return null;
            }
        }
        try {
            return Integer.parseInt(value);
        } catch (NumberFormatException e) {
            return null;
        }
    }

    private record CheckpointOffsetContext(Path queryCheckpointPath, String sourceId) {
    }

    private Path toCheckpointPath() {
        if (checkpointLocation == null || checkpointLocation.isBlank()) {
            return null;
        }
        try {
            return new Path(checkpointLocation);
        } catch (IllegalArgumentException e) {
            return null;
        }
    }

    private Configuration hadoopConfiguration() {
        Option<SparkSession> activeSession = SparkSession.getActiveSession();
        if (activeSession != null && activeSession.isDefined()) {
            return activeSession.get().sparkContext().hadoopConfiguration();
        }
        return new Configuration();
    }

    private boolean isDirectory(FileSystem fs, Path path) throws java.io.IOException {
        return fs.exists(path) && fs.getFileStatus(path).isDirectory();
    }

    private boolean isFile(FileSystem fs, Path path) throws java.io.IOException {
        return fs.exists(path) && fs.getFileStatus(path).isFile();
    }

    private List<String> readAllLines(FileSystem fs, Path file) throws java.io.IOException {
        List<String> lines = new ArrayList<>();
        try (FSDataInputStream in = fs.open(file);
             BufferedReader reader =
                     new BufferedReader(new InputStreamReader(in, StandardCharsets.UTF_8))) {
            String line;
            while ((line = reader.readLine()) != null) {
                lines.add(line);
            }
        }
        return lines;
    }

    private long latestBatchId(FileSystem fs, Path logDir) throws java.io.IOException {
        long latest = -1L;
        RemoteIterator<LocatedFileStatus> files = fs.listFiles(logDir, false);
        while (files.hasNext()) {
            LocatedFileStatus file = files.next();
            long id = parseBatchId(file.getPath().getName());
            if (id > latest) {
                latest = id;
            }
        }
        return latest;
    }

    private long parseBatchId(String fileName) {
        if (fileName == null || fileName.isEmpty()) {
            return -1L;
        }
        int dotIdx = fileName.indexOf('.');
        String base = dotIdx >= 0 ? fileName.substring(0, dotIdx) : fileName;
        if (base.isEmpty()) {
            return -1L;
        }
        for (int i = 0; i < base.length(); i++) {
            if (!Character.isDigit(base.charAt(i))) {
                return -1L;
            }
        }
        try {
            return Long.parseLong(base);
        } catch (NumberFormatException e) {
            return -1L;
        }
    }

    private boolean isMissingStreamException(Throwable throwable) {
        Throwable current = throwable;
        while (current != null) {
            if (current instanceof StreamDoesNotExistException) {
                return true;
            }
            String message = current.getMessage();
            if (message != null && (message.contains("STREAM_DOES_NOT_EXIST")
                    || message.contains("has no partition streams"))) {
                return true;
            }
            current = current.getCause();
        }
        return false;
    }
}
