package io.github.lukaszsamson.spark.rabbitmq;

import com.rabbitmq.stream.*;
import com.rabbitmq.stream.codec.QpidProtonCodec;
import org.apache.spark.sql.catalyst.InternalRow;
import org.apache.spark.sql.connector.read.InputPartition;
import org.apache.spark.sql.connector.read.streaming.*;
import org.apache.spark.sql.types.StructType;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;

import java.io.*;
import java.lang.reflect.Field;
import java.nio.charset.StandardCharsets;
import java.util.*;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.LinkedBlockingQueue;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;

/**
 * Unit tests for the SupportsRealTimeMode and SupportsRealTimeRead
 * implementations in the Spark 4.1 module.
 */
class RealTimeModeTest {

    private static final QpidProtonCodec CODEC = new QpidProtonCodec();

    // ======================================================================
    // Interface conformance
    // ======================================================================

    @Nested
    class InterfaceConformance {

        @Test
        void microBatchStreamImplementsSupportsRealTimeMode() {
            RabbitMQMicroBatchStream stream = createStream(minimalOptions());
            assertThat(stream).isInstanceOf(SupportsRealTimeMode.class);
        }

        @Test
        void partitionReaderImplementsSupportsRealTimeRead() {
            RabbitMQInputPartition partition = new RabbitMQInputPartition(
                    "test-stream", 0, 100, minimalOptions());
            RabbitMQPartitionReader reader = new RabbitMQPartitionReader(
                    partition, partition.getOptions());
            assertThat(reader).isInstanceOf(SupportsRealTimeRead.class);
        }
    }

    // ======================================================================
    // prepareForRealTimeMode
    // ======================================================================

    @Nested
    class PrepareForRealTimeMode {

        @Test
        void prepareForRealTimeModeSetsFlag() throws Exception {
            RabbitMQMicroBatchStream stream = createStream(minimalOptions());
            assertThat(getPrivateField(stream, "realTimeMode")).isEqualTo(false);
            assertThat(stream.shouldPersistCachedConsumedOffsetsOnStop()).isFalse();

            stream.prepareForRealTimeMode();
            assertThat(getPrivateField(stream, "realTimeMode")).isEqualTo(true);
            assertThat(stream.shouldPersistCachedConsumedOffsetsOnStop()).isTrue();
        }

        @Test
        void prepareForRealTimeModeRejectsMinPartitions() {
            Map<String, String> opts = new LinkedHashMap<>();
            opts.put("endpoints", "localhost:5552");
            opts.put("stream", "test-stream");
            opts.put("minPartitions", "2");
            RabbitMQMicroBatchStream stream = createStream(new ConnectorOptions(opts));

            assertThatThrownBy(stream::prepareForRealTimeMode)
                    .isInstanceOf(IllegalArgumentException.class)
                    .hasMessageContaining("minPartitions");
        }

        @Test
        void prepareForRealTimeModeRejectsReadLimits() {
            Map<String, String> opts = new LinkedHashMap<>();
            opts.put("endpoints", "localhost:5552");
            opts.put("stream", "test-stream");
            opts.put("maxRecordsPerTrigger", "100");
            RabbitMQMicroBatchStream stream = createStream(new ConnectorOptions(opts));

            assertThatThrownBy(stream::prepareForRealTimeMode)
                    .isInstanceOf(IllegalArgumentException.class)
                    .hasMessageContaining("real-time mode");
        }

        @Test
        void prepareForRealTimeModeRejectsMaxRecordsPerPartition() {
            Map<String, String> opts = new LinkedHashMap<>();
            opts.put("endpoints", "localhost:5552");
            opts.put("stream", "test-stream");
            opts.put("maxRecordsPerPartition", "100");
            RabbitMQMicroBatchStream stream = createStream(new ConnectorOptions(opts));

            assertThatThrownBy(stream::prepareForRealTimeMode)
                    .isInstanceOf(IllegalArgumentException.class)
                    .hasMessageContaining("maxRecordsPerPartition");
        }

        @Test
        void prepareForRealTimeModeRejectsCustomMaxWaitMs() {
            Map<String, String> opts = new LinkedHashMap<>();
            opts.put("endpoints", "localhost:5552");
            opts.put("stream", "test-stream");
            opts.put("maxWaitMs", "1000");
            RabbitMQMicroBatchStream stream = createStream(new ConnectorOptions(opts));

            assertThatThrownBy(stream::prepareForRealTimeMode)
                    .isInstanceOf(IllegalArgumentException.class)
                    .hasMessageContaining("maxWaitMs");
        }
    }

    // ======================================================================
    // planInputPartitions(Offset start)
    // ======================================================================

    @Nested
    class PlanInputPartitions {

        @Test
        void planInputPartitionsCreatesUnboundedPartitions() throws Exception {
            RabbitMQMicroBatchStream stream = createStream(minimalOptions());
            setPrivateField(stream, "streams", List.of("test-stream"));
            setPrivateField(stream, "environment", new NoOpEnvironment());

            RabbitMQStreamOffset start = new RabbitMQStreamOffset(Map.of("test-stream", 42L));
            InputPartition[] partitions = stream.planInputPartitions(start);

            assertThat(partitions).hasSize(1);
            RabbitMQInputPartition p = (RabbitMQInputPartition) partitions[0];
            assertThat(p.getStream()).isEqualTo("test-stream");
            assertThat(p.getStartOffset()).isEqualTo(42L);
            assertThat(p.getEndOffset()).isEqualTo(Long.MAX_VALUE);
            assertThat(p.isLateBindEndOffset()).isFalse();
        }

        @Test
        void planInputPartitionsMultipleStreams() throws Exception {
            RabbitMQMicroBatchStream stream = createStream(minimalOptions());
            setPrivateField(stream, "streams", List.of("stream-0", "stream-1", "stream-2"));
            setPrivateField(stream, "environment", new NoOpEnvironment());

            RabbitMQStreamOffset start = new RabbitMQStreamOffset(Map.of(
                    "stream-0", 10L,
                    "stream-1", 20L,
                    "stream-2", 30L));
            InputPartition[] partitions = stream.planInputPartitions(start);

            assertThat(partitions).hasSize(3);
            for (InputPartition ip : partitions) {
                RabbitMQInputPartition p = (RabbitMQInputPartition) ip;
                assertThat(p.getEndOffset()).isEqualTo(Long.MAX_VALUE);
            }

            // Verify start offsets are correct
            Set<String> streams = new HashSet<>();
            for (InputPartition ip : partitions) {
                RabbitMQInputPartition p = (RabbitMQInputPartition) ip;
                streams.add(p.getStream());
            }
            assertThat(streams).containsExactlyInAnyOrder("stream-0", "stream-1", "stream-2");
        }

        @Test
        void planInputPartitionsIgnoresMinPartitions() throws Exception {
            Map<String, String> opts = new LinkedHashMap<>();
            opts.put("endpoints", "localhost:5552");
            opts.put("stream", "test-stream");
            opts.put("minPartitions", "4");
            ConnectorOptions options = new ConnectorOptions(opts);

            RabbitMQMicroBatchStream stream = createStream(options);
            setPrivateField(stream, "streams", List.of("test-stream"));
            setPrivateField(stream, "environment", new NoOpEnvironment());

            RabbitMQStreamOffset start = new RabbitMQStreamOffset(Map.of("test-stream", 0L));
            InputPartition[] partitions = stream.planInputPartitions(start);

            // Real-time mode does not split — always 1 partition per stream
            assertThat(partitions).hasSize(1);
            assertThat(((RabbitMQInputPartition) partitions[0]).getEndOffset())
                    .isEqualTo(Long.MAX_VALUE);
        }

        @Test
        void planInputPartitionsUsesZeroForMissingStreamInStart() throws Exception {
            RabbitMQMicroBatchStream stream = createStream(minimalOptions());
            setPrivateField(stream, "streams", List.of("test-stream"));
            setPrivateField(stream, "environment", new NoOpEnvironment());

            // Start offset doesn't have "test-stream" key
            RabbitMQStreamOffset start = new RabbitMQStreamOffset(Map.of());
            InputPartition[] partitions = stream.planInputPartitions(start);

            assertThat(partitions).hasSize(1);
            RabbitMQInputPartition p = (RabbitMQInputPartition) partitions[0];
            assertThat(p.getStartOffset()).isEqualTo(0L);
        }

        @Test
        void planInputPartitionsKeepsTemporarilyEmptyStream() throws Exception {
            RabbitMQMicroBatchStream stream = createStream(minimalOptions());
            setPrivateField(stream, "streams", List.of("test-stream"));
            setPrivateField(stream, "environment", new EmptyStreamEnvironment());

            RabbitMQStreamOffset start = new RabbitMQStreamOffset(Map.of("test-stream", 0L));
            InputPartition[] partitions = stream.planInputPartitions(start);

            assertThat(partitions).hasSize(1);
            RabbitMQInputPartition p = (RabbitMQInputPartition) partitions[0];
            assertThat(p.getStartOffset()).isEqualTo(0L);
            assertThat(p.getEndOffset()).isEqualTo(Long.MAX_VALUE);
        }

        @Test
        void planInputPartitionsTimestampMarksInitialPartitionForConfiguredSeek() throws Exception {
            Map<String, String> opts = new LinkedHashMap<>();
            opts.put("endpoints", "localhost:5552");
            opts.put("stream", "test-stream");
            opts.put("startingOffsets", "timestamp");
            opts.put("startingTimestamp", "1234");
            ConnectorOptions options = new ConnectorOptions(opts);

            RabbitMQMicroBatchStream stream = createStream(options);
            setPrivateField(stream, "streams", List.of("test-stream"));
            setPrivateField(stream, "environment", new NoOpEnvironment());
            // Anchor cached as if resolved during initialOffset() (timestamp resolved to 42).
            // useConfiguredStartingOffset now derives the flag from the timestamp anchor
            // rather than initialOffsets so it survives a query restart (FABLE-7).
            @SuppressWarnings("unchecked")
            Map<String, Long> anchors = (Map<String, Long>) getPrivateField(stream, "timestampAnchors");
            anchors.put("test-stream", 42L);

            RabbitMQStreamOffset start = new RabbitMQStreamOffset(Map.of("test-stream", 42L));
            InputPartition[] partitions = stream.planInputPartitions(start);

            assertThat(partitions).hasSize(1);
            RabbitMQInputPartition p = (RabbitMQInputPartition) partitions[0];
            assertThat(p.isUseConfiguredStartingOffset()).isTrue();
        }

        @Test
        void planInputPartitionsTimestampDoesNotMarkResumedPartitionForConfiguredSeek() throws Exception {
            Map<String, String> opts = new LinkedHashMap<>();
            opts.put("endpoints", "localhost:5552");
            opts.put("stream", "test-stream");
            opts.put("startingOffsets", "timestamp");
            opts.put("startingTimestamp", "1234");
            ConnectorOptions options = new ConnectorOptions(opts);

            RabbitMQMicroBatchStream stream = createStream(options);
            setPrivateField(stream, "streams", List.of("test-stream"));
            setPrivateField(stream, "environment", new NoOpEnvironment());
            // Anchor resolved to 42 during the initial micro-batch; subsequent micro-batches
            // start at 50 (past the anchor) and must NOT re-apply the timestamp filter.
            @SuppressWarnings("unchecked")
            Map<String, Long> anchors = (Map<String, Long>) getPrivateField(stream, "timestampAnchors");
            anchors.put("test-stream", 42L);

            RabbitMQStreamOffset start = new RabbitMQStreamOffset(Map.of("test-stream", 50L));
            InputPartition[] partitions = stream.planInputPartitions(start);

            assertThat(partitions).hasSize(1);
            RabbitMQInputPartition p = (RabbitMQInputPartition) partitions[0];
            assertThat(p.isUseConfiguredStartingOffset()).isFalse();
        }

        @Test
        void planInputPartitionsTimestampDoesNotMarkMissingStartFallbackForConfiguredSeek()
                throws Exception {
            // Timestamp-start mode: a stream missing from the start map (e.g. a newly
            // discovered superstream partition in real-time mode) goes through the
            // resolveMissingStartOffset fallback. Even when that fallback happens to return
            // the same offset as the timestamp anchor, the partition must NOT re-apply the
            // timestamp filter because the reader never did a timestamp-seek for it.
            Map<String, String> opts = new LinkedHashMap<>();
            opts.put("endpoints", "localhost:5552");
            opts.put("stream", "test-stream");
            opts.put("startingOffsets", "timestamp");
            opts.put("startingTimestamp", "1234");
            ConnectorOptions options = new ConnectorOptions(opts);

            RabbitMQMicroBatchStream stream = createStream(options);
            setPrivateField(stream, "streams", List.of("test-stream"));
            setPrivateField(stream, "environment", new NoOpEnvironment());
            // Pre-seed initialOffsets so resolveMissingStartOffset returns 42L.
            setPrivateField(stream, "initialOffsets", Map.of("test-stream", 42L));
            // Inject the timestamp anchor (42L) so useConfiguredStartingOffset would return
            // true if called with startOff=42 — but the fallback path must bypass that check.
            @SuppressWarnings("unchecked")
            Map<String, Long> anchors = (Map<String, Long>) getPrivateField(stream, "timestampAnchors");
            anchors.put("test-stream", 42L);

            // start map omits the stream — forces the fallback path.
            RabbitMQStreamOffset start = new RabbitMQStreamOffset(Map.of());
            InputPartition[] partitions = stream.planInputPartitions(start);

            assertThat(partitions).hasSize(1);
            RabbitMQInputPartition p = (RabbitMQInputPartition) partitions[0];
            assertThat(p.isUseConfiguredStartingOffset())
                    .as("fallback-resolved partitions must not re-apply the timestamp filter")
                    .isFalse();
        }
    }

    // ======================================================================
    // mergeOffsets
    // ======================================================================

    @Nested
    class MergeOffsets {

        @Test
        void mergeOffsetsProducesGlobalOffset() {
            RabbitMQMicroBatchStream stream = createStream(minimalOptions());
            PartitionOffset[] offsets = new PartitionOffset[]{
                    new RabbitMQPartitionOffset("stream-a", 100L),
                    new RabbitMQPartitionOffset("stream-b", 200L)
            };

            Offset merged = stream.mergeOffsets(offsets);
            assertThat(merged).isInstanceOf(RabbitMQStreamOffset.class);
            RabbitMQStreamOffset rmo = (RabbitMQStreamOffset) merged;
            assertThat(rmo.getStreamOffsets())
                    .containsEntry("stream-a", 100L)
                    .containsEntry("stream-b", 200L)
                    .hasSize(2);
        }

        @Test
        void mergeOffsetsTakesMaxForSameStream() {
            RabbitMQMicroBatchStream stream = createStream(minimalOptions());
            PartitionOffset[] offsets = new PartitionOffset[]{
                    new RabbitMQPartitionOffset("stream-a", 50L),
                    new RabbitMQPartitionOffset("stream-a", 100L),
                    new RabbitMQPartitionOffset("stream-a", 75L)
            };

            Offset merged = stream.mergeOffsets(offsets);
            RabbitMQStreamOffset rmo = (RabbitMQStreamOffset) merged;
            assertThat(rmo.getStreamOffsets())
                    .containsEntry("stream-a", 100L)
                    .hasSize(1);
        }

        @Test
        void mergeOffsetsUpdatesCachedConsumedOffset() throws Exception {
            RabbitMQMicroBatchStream stream = createStream(minimalOptions());
            assertThat(getPrivateField(stream, "cachedConsumedOffset")).isNull();
            assertThat(getPrivateField(stream, "cachedLatestOffset")).isNull();

            PartitionOffset[] offsets = new PartitionOffset[]{
                    new RabbitMQPartitionOffset("test-stream", 42L)
            };

            stream.mergeOffsets(offsets);

            Object cachedConsumed = getPrivateField(stream, "cachedConsumedOffset");
            assertThat(cachedConsumed).isNotNull();
            assertThat(cachedConsumed).isInstanceOf(RabbitMQStreamOffset.class);
            assertThat(((RabbitMQStreamOffset) cachedConsumed).getStreamOffsets())
                    .containsEntry("test-stream", 42L);
            // cachedLatestOffset is reserved for source-latest reporting and must not be
            // overwritten by per-task consumer progress.
            assertThat(getPrivateField(stream, "cachedLatestOffset")).isNull();
        }
    }

    // ======================================================================
    // RabbitMQPartitionOffset
    // ======================================================================

    @Nested
    class PartitionOffsetTests {

        @Test
        void partitionOffsetIsSerializable() throws Exception {
            RabbitMQPartitionOffset original = new RabbitMQPartitionOffset("my-stream", 12345L);

            ByteArrayOutputStream bos = new ByteArrayOutputStream();
            ObjectOutputStream oos = new ObjectOutputStream(bos);
            oos.writeObject(original);
            oos.close();

            ByteArrayInputStream bis = new ByteArrayInputStream(bos.toByteArray());
            ObjectInputStream ois = new ObjectInputStream(bis);
            RabbitMQPartitionOffset deserialized = (RabbitMQPartitionOffset) ois.readObject();

            assertThat(deserialized.getStream()).isEqualTo("my-stream");
            assertThat(deserialized.getNextOffset()).isEqualTo(12345L);
            assertThat(deserialized).isEqualTo(original);
        }

        @Test
        void partitionOffsetEquality() {
            RabbitMQPartitionOffset a = new RabbitMQPartitionOffset("s1", 10L);
            RabbitMQPartitionOffset b = new RabbitMQPartitionOffset("s1", 10L);
            RabbitMQPartitionOffset c = new RabbitMQPartitionOffset("s1", 20L);
            RabbitMQPartitionOffset d = new RabbitMQPartitionOffset("s2", 10L);

            assertThat(a).isEqualTo(b);
            assertThat(a).isNotEqualTo(c);
            assertThat(a).isNotEqualTo(d);
            assertThat(a.hashCode()).isEqualTo(b.hashCode());
        }
    }

    // ======================================================================
    // getOffset (SupportsRealTimeRead)
    // ======================================================================

    @Nested
    class GetOffset {

        @Test
        void getOffsetReturnsStartWhenNoMessagesEmitted() {
            RabbitMQInputPartition partition = new RabbitMQInputPartition(
                    "test-stream", 42, Long.MAX_VALUE, minimalOptions());
            RabbitMQPartitionReader reader = new RabbitMQPartitionReader(
                    partition, partition.getOptions());

            PartitionOffset offset = reader.getOffset();
            assertThat(offset).isInstanceOf(RabbitMQPartitionOffset.class);
            RabbitMQPartitionOffset rpo = (RabbitMQPartitionOffset) offset;
            assertThat(rpo.getStream()).isEqualTo("test-stream");
            assertThat(rpo.getNextOffset()).isEqualTo(42L);
        }

        @Test
        void getOffsetReturnsLastEmittedPlusOneAfterReading() throws Exception {
            RabbitMQInputPartition partition = new RabbitMQInputPartition(
                    "test-stream", 0, Long.MAX_VALUE, minimalOptions());
            RabbitMQPartitionReader reader = new RabbitMQPartitionReader(
                    partition, partition.getOptions());

            // Simulate having emitted offset 99
            setPrivateField(reader, "lastEmittedOffset", 99L);

            PartitionOffset offset = reader.getOffset();
            RabbitMQPartitionOffset rpo = (RabbitMQPartitionOffset) offset;
            assertThat(rpo.getNextOffset()).isEqualTo(100L);
        }
    }

    // ======================================================================
    // nextWithTimeout (SupportsRealTimeRead)
    // ======================================================================

    @Nested
    class NextWithTimeout {

        @Test
        void nextWithTimeoutReturnsNoRecordOnEmptyQueue() throws Exception {
            Map<String, String> opts = new LinkedHashMap<>();
            opts.put("endpoints", "localhost:5552");
            opts.put("stream", "test-stream");
            opts.put("pollTimeoutMs", "10");
            ConnectorOptions options = new ConnectorOptions(opts);

            RabbitMQInputPartition partition = new RabbitMQInputPartition(
                    "test-stream", 0, Long.MAX_VALUE, options);
            RabbitMQPartitionReader reader = new RabbitMQPartitionReader(
                    partition, partition.getOptions());

            // Set up empty queue and mock consumer
            setPrivateField(reader, "consumer", new NoopConsumer());
            setPrivateField(reader, "queue", new LinkedBlockingQueue<>());

            SupportsRealTimeRead.RecordStatus status = reader.nextWithTimeout(50L);
            assertThat(status.hasRecord()).isFalse();
        }

        @Test
        void readerDeclaresBothNextWithTimeoutOverloads() throws Exception {
            // Spark 4.1 calls the one-argument overload; Spark 4.2+ calls the
            // two-argument one, which is abstract in Spark 4.2.0. The reader must
            // declare both itself so one source works on every 4.x engine.
            assertThat(RabbitMQPartitionReader.class
                    .getDeclaredMethod("nextWithTimeout", Long.class)).isNotNull();
            assertThat(RabbitMQPartitionReader.class
                    .getDeclaredMethod("nextWithTimeout", Long.class, Long.class)).isNotNull();
        }

        @Test
        void twoArgumentNextWithTimeoutDelegatesToTimeoutOnly() throws Exception {
            Map<String, String> opts = new LinkedHashMap<>();
            opts.put("endpoints", "localhost:5552");
            opts.put("stream", "test-stream");
            opts.put("pollTimeoutMs", "10");
            ConnectorOptions options = new ConnectorOptions(opts);

            RabbitMQInputPartition partition = new RabbitMQInputPartition(
                    "test-stream", 0, Long.MAX_VALUE, options);
            RabbitMQPartitionReader reader = new RabbitMQPartitionReader(
                    partition, partition.getOptions());

            setPrivateField(reader, "consumer", new NoopConsumer());
            setPrivateField(reader, "queue", new LinkedBlockingQueue<>());

            // A start time far from the wall clock must not affect the wait.
            long startNanos = System.nanoTime();
            SupportsRealTimeRead.RecordStatus status = reader.nextWithTimeout(0L, 50L);
            long elapsedMs = (System.nanoTime() - startNanos) / 1_000_000L;
            assertThat(status.hasRecord()).isFalse();
            assertThat(elapsedMs).isLessThan(5_000L);
        }

        @Test
        void nextWithTimeoutCompletesGracefullyOnDataLossWhenFailOnDataLossFalse()
                throws Exception {
            Map<String, String> opts = new LinkedHashMap<>();
            opts.put("endpoints", "localhost:5552");
            opts.put("stream", "test-stream");
            opts.put("failOnDataLoss", "false");
            opts.put("pollTimeoutMs", "10");
            ConnectorOptions options = new ConnectorOptions(opts);

            RabbitMQInputPartition partition = new RabbitMQInputPartition(
                    "test-stream", 0, 100, options);
            RabbitMQPartitionReader reader = new RabbitMQPartitionReader(
                    partition, partition.getOptions());

            setPrivateField(reader, "consumer", new NoopConsumer());
            setPrivateField(reader, "queue", new LinkedBlockingQueue<>());
            setPrivateField(reader, "consumerClosed", new java.util.concurrent.atomic.AtomicBoolean(true));
            setPrivateField(reader, "environment", new MissingStreamEnvironment());

            SupportsRealTimeRead.RecordStatus status = reader.nextWithTimeout(50L);
            assertThat(status.hasRecord()).isFalse();
            assertThat((long) getPrivateField(reader, "dataLoss")).isEqualTo(1L);
        }

        @Test
        void nextWithTimeoutReturnsRecordWhenAvailable() throws Exception {
            RabbitMQInputPartition partition = new RabbitMQInputPartition(
                    "test-stream", 0, Long.MAX_VALUE, minimalOptions());
            RabbitMQPartitionReader reader = new RabbitMQPartitionReader(
                    partition, partition.getOptions());

            BlockingQueue<RabbitMQPartitionReader.QueuedMessage> queue = new LinkedBlockingQueue<>();
            long chunkTimestamp = 1700000000000L;
            queue.add(new RabbitMQPartitionReader.QueuedMessage(
                    CODEC.messageBuilder().addData("hello".getBytes()).build(),
                    0L, chunkTimestamp, new NoopContext()));

            setPrivateField(reader, "consumer", new NoopConsumer());
            setPrivateField(reader, "queue", queue);

            SupportsRealTimeRead.RecordStatus status = reader.nextWithTimeout(5000L);
            assertThat(status.hasRecord()).isTrue();
            assertThat(status.recArrivalTime()).isPresent();
            assertThat(status.recArrivalTime().get()).isEqualTo(chunkTimestamp);

            // Verify the row is available
            InternalRow row = reader.get();
            assertThat(row).isNotNull();
        }

        @Test
        void nextWithTimeoutStopsAtEndOffset() throws Exception {
            RabbitMQInputPartition partition = new RabbitMQInputPartition(
                    "test-stream", 0, 5, minimalOptions());
            RabbitMQPartitionReader reader = new RabbitMQPartitionReader(
                    partition, partition.getOptions());

            BlockingQueue<RabbitMQPartitionReader.QueuedMessage> queue = new LinkedBlockingQueue<>();
            MessageHandler.Context boundaryContext = mock(MessageHandler.Context.class);
            queue.add(new RabbitMQPartitionReader.QueuedMessage(
                    CODEC.messageBuilder().addData("boundary".getBytes()).build(),
                    5L, 0L, boundaryContext));

            setPrivateField(reader, "consumer", new NoopConsumer());
            setPrivateField(reader, "queue", queue);

            SupportsRealTimeRead.RecordStatus status = reader.nextWithTimeout(5000L);
            assertThat(status.hasRecord()).isFalse();
            verify(boundaryContext, times(0)).processed();
        }

        @Test
        void nextWithTimeoutFailsRetryablyWhenSingleActiveConsumerIsInactive() throws Exception {
            Map<String, String> opts = new LinkedHashMap<>();
            opts.put("endpoints", "localhost:5552");
            opts.put("stream", "test-stream");
            opts.put("singleActiveConsumer", "true");
            opts.put("consumerName", "consumer-a");
            opts.put("pollTimeoutMs", "5");
            ConnectorOptions options = new ConnectorOptions(opts);

            RabbitMQInputPartition partition = new RabbitMQInputPartition(
                    "test-stream", 0, 100, options);
            RabbitMQPartitionReader reader = new RabbitMQPartitionReader(
                    partition, partition.getOptions());

            setPrivateField(reader, "consumer", new NoopConsumer());
            setPrivateField(reader, "queue", new LinkedBlockingQueue<>());
            setPrivateField(reader, "singleActiveConsumerStateKnown",
                    new java.util.concurrent.atomic.AtomicBoolean(true));
            setPrivateField(reader, "singleActiveConsumerActive",
                    new java.util.concurrent.atomic.AtomicBoolean(false));

            assertThatThrownBy(() -> reader.nextWithTimeout(20L))
                    .isInstanceOf(IOException.class)
                    .hasMessageContaining("Single active consumer")
                    .hasMessageContaining("inactive");
        }

        @Test
        void nextWithTimeoutOnFilteredEmptyRangeTerminatesBeforeFullTimeout() throws Exception {
            Map<String, String> opts = new LinkedHashMap<>();
            opts.put("endpoints", "localhost:5552");
            opts.put("stream", "test-stream");
            opts.put("filterValues", "alpha");
            opts.put("filterValuePath", "application_properties.region");
            opts.put("pollTimeoutMs", "30000");
            ConnectorOptions options = new ConnectorOptions(opts);

            RabbitMQInputPartition partition = new RabbitMQInputPartition(
                    "test-stream", 0, 5, options);
            RabbitMQPartitionReader reader = new RabbitMQPartitionReader(
                    partition, partition.getOptions());

            setPrivateField(reader, "consumer", new NoopConsumer());
            setPrivateField(reader, "queue", new LinkedBlockingQueue<>());
            setPrivateField(reader, "environment", new NoConsumerEnvironment(5L));
            setPrivateField(reader, "lastTailProbeNanos", System.nanoTime());
            setPrivateField(reader, "lastTailProbeOffset", -1L);

            long startNanos = System.nanoTime();
            SupportsRealTimeRead.RecordStatus status = reader.nextWithTimeout(5_000L);
            long elapsedMs = java.util.concurrent.TimeUnit.NANOSECONDS.toMillis(
                    System.nanoTime() - startNanos);

            assertThat(status.hasRecord()).isFalse();
            assertThat(elapsedMs).isLessThan(1_000L);
            assertThat((boolean) getPrivateField(reader, "finished")).isTrue();
        }

        @Test
        void nextWithTimeoutOnTimestampEmptyRangeTerminatesBeforeFullTimeout() throws Exception {
            Map<String, String> opts = new LinkedHashMap<>();
            opts.put("endpoints", "localhost:5552");
            opts.put("stream", "test-stream");
            opts.put("startingOffsets", "timestamp");
            opts.put("startingTimestamp", "1700000000000");
            opts.put("pollTimeoutMs", "30000");
            ConnectorOptions options = new ConnectorOptions(opts);

            RabbitMQInputPartition partition = new RabbitMQInputPartition(
                    "test-stream", 0, 5, options, true);
            RabbitMQPartitionReader reader = new RabbitMQPartitionReader(
                    partition, partition.getOptions());

            setPrivateField(reader, "consumer", new NoopConsumer());
            setPrivateField(reader, "queue", new LinkedBlockingQueue<>());
            setPrivateField(reader, "environment", new NoConsumerEnvironment(5L));
            setPrivateField(reader, "lastTailProbeNanos", System.nanoTime());
            setPrivateField(reader, "lastTailProbeOffset", -1L);

            long startNanos = System.nanoTime();
            SupportsRealTimeRead.RecordStatus status = reader.nextWithTimeout(5_000L);
            long elapsedMs = java.util.concurrent.TimeUnit.NANOSECONDS.toMillis(
                    System.nanoTime() - startNanos);

            assertThat(status.hasRecord()).isFalse();
            assertThat(elapsedMs).isLessThan(1_000L);
            assertThat((boolean) getPrivateField(reader, "finished")).isTrue();
        }

        @Test
        void nextWithTimeoutSkipsDedup() throws Exception {
            RabbitMQInputPartition partition = new RabbitMQInputPartition(
                    "test-stream", 0, Long.MAX_VALUE, minimalOptions());
            RabbitMQPartitionReader reader = new RabbitMQPartitionReader(
                    partition, partition.getOptions());

            // Simulate that we already emitted offset 5
            setPrivateField(reader, "lastEmittedOffset", 5L);

            BlockingQueue<RabbitMQPartitionReader.QueuedMessage> queue = new LinkedBlockingQueue<>();
            // Add a message with offset <= lastEmitted (should be skipped)
            queue.add(new RabbitMQPartitionReader.QueuedMessage(
                    CODEC.messageBuilder().addData("old".getBytes()).build(),
                    3L, 0L, new NoopContext()));
            // Add a message with offset > lastEmitted (should be returned)
            queue.add(new RabbitMQPartitionReader.QueuedMessage(
                    CODEC.messageBuilder().addData("new".getBytes()).build(),
                    6L, 0L, new NoopContext()));

            setPrivateField(reader, "consumer", new NoopConsumer());
            setPrivateField(reader, "queue", queue);

            SupportsRealTimeRead.RecordStatus status = reader.nextWithTimeout(5000L);
            assertThat(status.hasRecord()).isTrue();

            // Verify the returned row has offset 6 (skipped offset 3)
            InternalRow row = reader.get();
            assertThat(row.getLong(2)).isEqualTo(6L); // offset column
        }

        @Test
        void nextWithTimeoutSkipsPreStartMessages() throws Exception {
            RabbitMQInputPartition partition = new RabbitMQInputPartition(
                    "test-stream", 10, Long.MAX_VALUE, minimalOptions());
            RabbitMQPartitionReader reader = new RabbitMQPartitionReader(
                    partition, partition.getOptions());

            BlockingQueue<RabbitMQPartitionReader.QueuedMessage> queue = new LinkedBlockingQueue<>();
            // Message before start offset (should be skipped)
            queue.add(new RabbitMQPartitionReader.QueuedMessage(
                    CODEC.messageBuilder().addData("pre".getBytes()).build(),
                    5L, 0L, new NoopContext()));
            // Message at start offset (should be returned)
            queue.add(new RabbitMQPartitionReader.QueuedMessage(
                    CODEC.messageBuilder().addData("at-start".getBytes()).build(),
                    10L, 0L, new NoopContext()));

            setPrivateField(reader, "consumer", new NoopConsumer());
            setPrivateField(reader, "queue", queue);

            SupportsRealTimeRead.RecordStatus status = reader.nextWithTimeout(5000L);
            assertThat(status.hasRecord()).isTrue();
            assertThat(reader.get().getLong(2)).isEqualTo(10L);
        }

        @Test
        void nextWithTimeoutDoesNotReapplyPostFilterInReaderLoop() throws Exception {
            Map<String, String> opts = new LinkedHashMap<>();
            opts.put("endpoints", "localhost:5552");
            opts.put("stream", "test-stream");
            opts.put("filterPostFilterClass", KeepPrefixPostFilter.class.getName());
            opts.put("filterWarningOnMismatch", "false");
            ConnectorOptions options = new ConnectorOptions(opts);

            RabbitMQInputPartition partition = new RabbitMQInputPartition(
                    "test-stream", 0, Long.MAX_VALUE, options);
            RabbitMQPartitionReader reader = new RabbitMQPartitionReader(
                    partition, partition.getOptions());

            BlockingQueue<RabbitMQPartitionReader.QueuedMessage> queue = new LinkedBlockingQueue<>();
            queue.add(new RabbitMQPartitionReader.QueuedMessage(
                    CODEC.messageBuilder().addData("drop-1".getBytes(StandardCharsets.UTF_8)).build(),
                    1L, 0L, new NoopContext()));
            queue.add(new RabbitMQPartitionReader.QueuedMessage(
                    CODEC.messageBuilder().addData("keep-1".getBytes(StandardCharsets.UTF_8)).build(),
                    2L, 0L, new NoopContext()));

            setPrivateField(reader, "consumer", new NoopConsumer());
            setPrivateField(reader, "queue", queue);

            SupportsRealTimeRead.RecordStatus status = reader.nextWithTimeout(5000L);
            assertThat(status.hasRecord()).isTrue();
            InternalRow row = reader.get();
            assertThat(new String(row.getBinary(0), StandardCharsets.UTF_8)).isEqualTo("drop-1");
            assertThat(row.getLong(2)).isEqualTo(1L);
        }

        @Test
        void nextWithTimeoutDoesNotReapplyDerivedPostFilterInReaderLoop() throws Exception {
            Map<String, String> opts = new LinkedHashMap<>();
            opts.put("endpoints", "localhost:5552");
            opts.put("stream", "test-stream");
            opts.put("filterValues", "alpha");
            opts.put("filterValuePath", "application_properties.filter");
            opts.put("filterWarningOnMismatch", "false");
            ConnectorOptions options = new ConnectorOptions(opts);

            RabbitMQInputPartition partition = new RabbitMQInputPartition(
                    "test-stream", 0, Long.MAX_VALUE, options);
            RabbitMQPartitionReader reader = new RabbitMQPartitionReader(
                    partition, partition.getOptions());

            Message gamma = CODEC.messageBuilder()
                    .addData("gamma".getBytes(StandardCharsets.UTF_8))
                    .applicationProperties()
                    .entry("filter", "gamma")
                    .messageBuilder()
                    .build();
            Message alpha = CODEC.messageBuilder()
                    .addData("alpha".getBytes(StandardCharsets.UTF_8))
                    .applicationProperties()
                    .entry("filter", "alpha")
                    .messageBuilder()
                    .build();

            BlockingQueue<RabbitMQPartitionReader.QueuedMessage> queue = new LinkedBlockingQueue<>();
            queue.add(new RabbitMQPartitionReader.QueuedMessage(gamma, 3L, 0L, new NoopContext()));
            queue.add(new RabbitMQPartitionReader.QueuedMessage(alpha, 4L, 0L, new NoopContext()));

            setPrivateField(reader, "consumer", new NoopConsumer());
            setPrivateField(reader, "queue", queue);

            SupportsRealTimeRead.RecordStatus status = reader.nextWithTimeout(5000L);
            assertThat(status.hasRecord()).isTrue();
            InternalRow row = reader.get();
            assertThat(new String(row.getBinary(0), StandardCharsets.UTF_8)).isEqualTo("gamma");
            assertThat(row.getLong(2)).isEqualTo(3L);
        }
    }

    // ======================================================================
    // Helpers
    // ======================================================================

    private static ConnectorOptions minimalOptions() {
        Map<String, String> opts = new LinkedHashMap<>();
        opts.put("endpoints", "localhost:5552");
        opts.put("stream", "test-stream");
        return new ConnectorOptions(opts);
    }

    private static RabbitMQMicroBatchStream createStream(ConnectorOptions opts) {
        StructType schema = RabbitMQStreamTable.buildSourceSchema(opts.getMetadataFields());
        return new RabbitMQMicroBatchStream(opts, schema, "/tmp/checkpoint");
    }

    private static void setPrivateField(Object target, String fieldName, Object value)
            throws Exception {
        Field field = findField(target.getClass(), fieldName);
        field.setAccessible(true);
        Object existing = field.get(target);
        if (existing instanceof java.util.concurrent.atomic.AtomicLong && value instanceof Number) {
            ((java.util.concurrent.atomic.AtomicLong) existing).set(((Number) value).longValue());
            return;
        }
        field.set(target, value);
    }

    private static Object getPrivateField(Object target, String fieldName)
            throws Exception {
        Field field = findField(target.getClass(), fieldName);
        field.setAccessible(true);
        Object value = field.get(target);
        if (value instanceof java.util.concurrent.atomic.AtomicLong) {
            return ((java.util.concurrent.atomic.AtomicLong) value).get();
        }
        return value;
    }

    private static Field findField(Class<?> clazz, String fieldName) throws NoSuchFieldException {
        Class<?> current = clazz;
        while (current != null) {
            try {
                return current.getDeclaredField(fieldName);
            } catch (NoSuchFieldException e) {
                current = current.getSuperclass();
            }
        }
        throw new NoSuchFieldException(fieldName);
    }

    /**
     * Minimal Environment that returns fixed stats for any stream query.
     * Used to satisfy validateStartOffset() calls during planInputPartitions.
     */
    private static class NoOpEnvironment implements Environment {
        @Override
        public StreamCreator streamCreator() {
            throw new UnsupportedOperationException();
        }

        @Override
        public void deleteStream(String stream) {
            throw new UnsupportedOperationException();
        }

        @Override
        public void deleteSuperStream(String superStream) {
            throw new UnsupportedOperationException();
        }

        @Override
        public StreamStats queryStreamStats(String stream) {
            return new FixedStreamStats(0);
        }

        @Override
        public void storeOffset(String reference, String stream, long offset) {
            throw new UnsupportedOperationException();
        }

        @Override
        public boolean streamExists(String stream) {
            return true;
        }

        @Override
        public ProducerBuilder producerBuilder() {
            throw new UnsupportedOperationException();
        }

        @Override
        public ConsumerBuilder consumerBuilder() {
            throw new UnsupportedOperationException();
        }

        @Override
        public void close() {
        }
    }

    private static final class EmptyStreamEnvironment extends NoOpEnvironment {
        @Override
        public StreamStats queryStreamStats(String stream) {
            throw new NoOffsetException("empty");
        }
    }

    private static final class NoConsumerEnvironment extends NoOpEnvironment {
        private final long tailOffset;

        private NoConsumerEnvironment(long tailOffset) {
            this.tailOffset = tailOffset;
        }

        @Override
        public StreamStats queryStreamStats(String stream) {
            return new FixedStreamStats(tailOffset);
        }

        @Override
        public ConsumerBuilder consumerBuilder() {
            throw new AssertionError("tail probe should use the cached empty result");
        }
    }

    private static final class MissingStreamEnvironment extends NoOpEnvironment {
        @Override
        public StreamStats queryStreamStats(String stream) {
            throw new IllegalStateException("STREAM_DOES_NOT_EXIST");
        }
    }

    private static final class FixedStreamStats implements StreamStats {
        private final long offset;

        private FixedStreamStats(long offset) {
            this.offset = offset;
        }

        @Override
        public long firstOffset() {
            // A stream that starts at 0 and ends at `offset`; equal first and committed
            // offsets would describe a single-record stream and trigger a probe read.
            return 0L;
        }

        @Override
        public long committedChunkId() {
            return offset;
        }

        @Override
        public long committedOffset() {
            return offset;
        }
    }

    private static final class NoopConsumer implements Consumer {
        @Override
        public void store(long offset) {
        }

        @Override
        public void close() {
        }

        @Override
        public long storedOffset() {
            return 0L;
        }
    }

    private static final class NoopContext implements MessageHandler.Context {
        @Override
        public long offset() {
            return 0;
        }

        @Override
        public long timestamp() {
            return 0;
        }

        @Override
        public void processed() {
        }

        @Override
        public void storeOffset() {
        }

        @Override
        public long committedChunkId() {
            return 0;
        }

        @Override
        public String stream() {
            return "test-stream";
        }

        @Override
        public Consumer consumer() {
            return null;
        }
    }

    public static class KeepPrefixPostFilter implements ConnectorPostFilter {
        @Override
        public boolean accept(ConnectorMessageView message) {
            byte[] messageBody = message.getBody();
            return new String(messageBody, StandardCharsets.UTF_8).startsWith("keep-");
        }
    }
}
