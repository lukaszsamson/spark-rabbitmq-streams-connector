package io.github.lukaszsamson.spark.rabbitmq;

import com.rabbitmq.stream.Message;
import org.apache.spark.SparkIllegalArgumentException;
import org.apache.spark.sql.ForeachWriter;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.streaming.StreamingQuery;
import org.apache.spark.sql.streaming.Trigger;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.lang.reflect.Method;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Integration tests for SupportsRealTimeMode (Spark 4.1+).
 *
 * <p>These tests use {@link Trigger#RealTime(String)} with a short batch duration
 * and a {@code foreach} sink that collects rows into a static list.
 * Tests are skipped on Spark versions that do not support real-time mode.
 */
class RealTimeModeIT extends AbstractRabbitMQIT {

    /** Static collector — safe in local mode where all threads share the same JVM. */
    static final CopyOnWriteArrayList<Row> COLLECTED_ROWS = new CopyOnWriteArrayList<>();

    private String sourceStream;
    private Path checkpointDir;

    private static final String MIN_BATCH_DURATION_KEY =
            "spark.sql.streaming.realTimeMode.minBatchDuration";

    @BeforeEach
    void setUp() throws Exception {
        Assumptions.assumeTrue(isRealTimeTriggerAvailable(),
                "Trigger.RealTime is not available in this Spark version");

        // Lower the minimum batch duration so we can use short triggers in tests
        spark.conf().set(MIN_BATCH_DURATION_KEY, "1s");

        sourceStream = uniqueStreamName();
        createStream(sourceStream);
        checkpointDir = Files.createTempDirectory("spark-rt-checkpoint-");
        COLLECTED_ROWS.clear();
    }

    @AfterEach
    void tearDown() {
        if (sourceStream != null) {
            deleteStream(sourceStream);
        }
        COLLECTED_ROWS.clear();

        // Restore default minBatchDuration
        spark.conf().unset(MIN_BATCH_DURATION_KEY);
    }

    @Test
    void realTimeModeReadsPrePublishedMessages() throws Exception {
        publishMessages(sourceStream, 50);
        Thread.sleep(2000);

        StreamingQuery query = spark.readStream()
                .format("rabbitmq_streams")
                .option("endpoints", streamEndpoint())
                .option("stream", sourceStream)
                .option("startingOffsets", "earliest")
                .option("metadataFields", "")
                .option("addressResolverClass",
                        "io.github.lukaszsamson.spark.rabbitmq.TestAddressResolver")
                .load()
                .writeStream()
                .outputMode("update")
                .foreach(new RowCollector())
                .option("checkpointLocation", checkpointDir.toString())
                .trigger(createRealTimeTrigger("2 seconds"))
                .start();

        try {
            awaitAtLeastPayloadsFromStreamWithPrefix(sourceStream, "msg-", 50, 30_000);
        } finally {
            if (query.isActive()) {
                query.stop();
            }
        }

        Set<String> payloads = payloadsFromStreamWithPrefix(sourceStream, "msg-");
        assertThat(payloads).hasSize(50);
    }

    @Test
    void realTimeModeReadsLiveMessages() throws Exception {
        StreamingQuery query = spark.readStream()
                .format("rabbitmq_streams")
                .option("endpoints", streamEndpoint())
                .option("stream", sourceStream)
                .option("startingOffsets", "earliest")
                .option("metadataFields", "")
                .option("addressResolverClass",
                        "io.github.lukaszsamson.spark.rabbitmq.TestAddressResolver")
                .load()
                .writeStream()
                .outputMode("update")
                .foreach(new RowCollector())
                .option("checkpointLocation", checkpointDir.toString())
                .trigger(createRealTimeTrigger("2 seconds"))
                .start();

        try {
            long startupDeadline = System.currentTimeMillis() + 30_000;
            while (query.lastProgress() == null && System.currentTimeMillis() < startupDeadline) {
                Thread.sleep(100);
            }
            assertThat(query.lastProgress()).isNotNull();
            publishMessages(sourceStream, 30);

            // Wait for messages to be processed
            awaitAtLeastPayloadsFromStreamWithPrefix(sourceStream, "msg-", 30, 30_000);
        } finally {
            query.stop();
        }

        Set<String> payloads = payloadsFromStreamWithPrefix(sourceStream, "msg-");
        assertThat(payloads).hasSize(30);
    }

    @Test
    void realTimeModeEmptyStream() throws Exception {
        // No messages published — query should start and stop cleanly
        StreamingQuery query = spark.readStream()
                .format("rabbitmq_streams")
                .option("endpoints", streamEndpoint())
                .option("stream", sourceStream)
                .option("startingOffsets", "earliest")
                .option("metadataFields", "")
                .option("addressResolverClass",
                        "io.github.lukaszsamson.spark.rabbitmq.TestAddressResolver")
                .load()
                .writeStream()
                .outputMode("update")
                .foreach(new RowCollector())
                .option("checkpointLocation", checkpointDir.toString())
                .trigger(createRealTimeTrigger("2 seconds"))
                .start();

        try {
            // Let the query run briefly with an empty stream
            Thread.sleep(5000);
        } finally {
            query.stop();
        }

        // No errors and no data
        assertThat(COLLECTED_ROWS).isEmpty();
    }

    @Test
    void realTimeModeRejectsMinPartitions() throws Exception {
        StreamingQuery query = spark.readStream()
                .format("rabbitmq_streams")
                .option("endpoints", streamEndpoint())
                .option("stream", sourceStream)
                .option("startingOffsets", "earliest")
                .option("minPartitions", "2")
                .option("metadataFields", "")
                .option("addressResolverClass",
                        "io.github.lukaszsamson.spark.rabbitmq.TestAddressResolver")
                .load()
                .writeStream()
                .outputMode("update")
                .foreach(new RowCollector())
                .option("checkpointLocation", checkpointDir.toString())
                .trigger(createRealTimeTrigger("2 seconds"))
                .start();
        try {
            awaitQueryFailure(query, 10_000);
            scala.Option<org.apache.spark.sql.streaming.StreamingQueryException> exception =
                    query.exception();
            assertThat(exception.isDefined()).isTrue();
            assertThat(exception.get().getMessage()).contains("minPartitions");
        } finally {
            if (query.isActive()) {
                query.stop();
            }
        }
    }

    @Test
    void realTimeModeRejectsReadLimitOptions() throws Exception {
        StreamingQuery query = spark.readStream()
                .format("rabbitmq_streams")
                .option("endpoints", streamEndpoint())
                .option("stream", sourceStream)
                .option("startingOffsets", "earliest")
                .option("maxRecordsPerTrigger", "100")
                .option("metadataFields", "")
                .option("addressResolverClass",
                        "io.github.lukaszsamson.spark.rabbitmq.TestAddressResolver")
                .load()
                .writeStream()
                .outputMode("update")
                .foreach(new RowCollector())
                .option("checkpointLocation", checkpointDir.toString())
                .trigger(createRealTimeTrigger("2 seconds"))
                .start();
        try {
            awaitQueryFailure(query, 10_000);
            scala.Option<org.apache.spark.sql.streaming.StreamingQueryException> exception =
                    query.exception();
            assertThat(exception.isDefined()).isTrue();
            assertThat(exception.get().getMessage()).contains("real-time mode");
        } finally {
            if (query.isActive()) {
                query.stop();
            }
        }
    }

    // ---- IT-RT-007: incompatible options validation ----

    @Test
    void realTimeModeRejectsIncompatibleOptions() throws Exception {
        String[] options = {"maxRecordsPerTrigger", "maxBytesPerTrigger", "minPartitions"};

        for (String opt : options) {
            StreamingQuery query = spark.readStream()
                    .format("rabbitmq_streams")
                    .option("endpoints", streamEndpoint())
                    .option("stream", sourceStream)
                    .option("startingOffsets", "earliest")
                    .option(opt, "5")
                    .option("metadataFields", "")
                    .option("addressResolverClass",
                            "io.github.lukaszsamson.spark.rabbitmq.TestAddressResolver")
                    .load()
                    .writeStream()
                    .outputMode("update")
                    .foreach(new RowCollector())
                    .option("checkpointLocation", checkpointDir.toString())
                    .trigger(createRealTimeTrigger("2 seconds"))
                    .start();

            try {
                awaitQueryFailure(query, 10_000);
                scala.Option<org.apache.spark.sql.streaming.StreamingQueryException> exception =
                        query.exception();
                assertThat(exception.isDefined()).isTrue();
                assertThat(exception.get().getMessage())
                        .containsIgnoringCase(opt);
            } finally {
                if (query.isActive()) {
                    query.stop();
                }
            }
        }
    }

    // ---- IT-RT-008: empty batches during running query ----

    @Test
    void realTimeModeHandlesEmptyBatchesWhileRunning() throws Exception {
        StreamingQuery query = spark.readStream()
                .format("rabbitmq_streams")
                .option("endpoints", streamEndpoint())
                .option("stream", sourceStream)
                .option("startingOffsets", "earliest")
                .option("metadataFields", "")
                .option("addressResolverClass",
                        "io.github.lukaszsamson.spark.rabbitmq.TestAddressResolver")
                .load()
                .writeStream()
                .outputMode("update")
                .foreach(new RowCollector())
                .option("checkpointLocation", checkpointDir.toString())
                .trigger(createRealTimeTrigger("2 seconds"))
                .start();

        try {
            Thread.sleep(6000);
            assertThat(query.isActive()).isTrue();
            assertThat(query.exception().isDefined()).isFalse();
        } finally {
            query.stop();
        }
    }

    // ---- IT-RT-009: union of multiple streams ----

    @Test
    void realTimeModeUnionMultipleStreams() throws Exception {
        String otherStream = uniqueStreamName();
        createStream(otherStream);
        try {
            publishMessages(sourceStream, 8, "rtm-a-");
            publishMessages(otherStream, 7, "rtm-b-");
            Thread.sleep(2000);

            StreamingQuery query = spark.readStream()
                    .format("rabbitmq_streams")
                    .option("endpoints", streamEndpoint())
                    .option("stream", sourceStream)
                    .option("startingOffsets", "earliest")
                    .option("metadataFields", "")
                    .option("addressResolverClass",
                            "io.github.lukaszsamson.spark.rabbitmq.TestAddressResolver")
                    .load()
                    .union(spark.readStream()
                            .format("rabbitmq_streams")
                            .option("endpoints", streamEndpoint())
                            .option("stream", otherStream)
                            .option("startingOffsets", "earliest")
                            .option("metadataFields", "")
                            .option("addressResolverClass",
                                    "io.github.lukaszsamson.spark.rabbitmq.TestAddressResolver")
                            .load())
                    .writeStream()
                    .outputMode("update")
                    .foreach(new RowCollector())
                    .option("checkpointLocation", checkpointDir.toString())
                    .trigger(createRealTimeTrigger("2 seconds"))
                    .start();

            try {
                awaitAtLeastPayloadsWithPrefix("rtm-a-", 8, 30_000);
                awaitAtLeastPayloadsWithPrefix("rtm-b-", 7, 30_000);
            } finally {
                query.stop();
            }

            assertThat(payloadsWithPrefix("rtm-a-")).hasSize(8);
            assertThat(payloadsWithPrefix("rtm-b-")).hasSize(7);
        } finally {
            deleteStream(otherStream);
        }
    }

    @Test
    void realTimeModeServerSideOffsetTracking() throws Exception {
        String consumerName = "rt-consumer-" + System.currentTimeMillis();
        publishMessages(sourceStream, 40);
        Thread.sleep(2000);

        StreamingQuery query = spark.readStream()
                .format("rabbitmq_streams")
                .option("endpoints", streamEndpoint())
                .option("stream", sourceStream)
                .option("startingOffsets", "earliest")
                .option("consumerName", consumerName)
                .option("storeBrokerOffsets", "true")
                .option("metadataFields", "")
                .option("addressResolverClass",
                        "io.github.lukaszsamson.spark.rabbitmq.TestAddressResolver")
                .load()
                .writeStream()
                .outputMode("update")
                .foreach(new RowCollector())
                .option("checkpointLocation", checkpointDir.toString())
                .trigger(createRealTimeTrigger("2 seconds"))
                .start();

        try {
            awaitAtLeastPayloadsFromStreamWithPrefix(sourceStream, "msg-", 40, 30_000);
        } finally {
            query.stop();
        }

        assertThat(payloadsFromStreamWithPrefix(sourceStream, "msg-")).hasSize(40);

        // Verify broker stored the offset
        long storedOffset = queryStoredOffset(consumerName, sourceStream);
        assertThat(storedOffset)
                .as("stored offset should equal last processed offset (39 for 40 messages starting at 0)")
                .isEqualTo(39L);
    }

    @Test
    void realTimeModeWithSingleActiveConsumer() throws Exception {
        String consumerName = "rt-sac-" + System.currentTimeMillis();
        publishMessages(sourceStream, 20, "rt-sac-");
        Thread.sleep(2000);

        StreamingQuery query = spark.readStream()
                .format("rabbitmq_streams")
                .option("endpoints", streamEndpoint())
                .option("stream", sourceStream)
                .option("startingOffsets", "earliest")
                .option("singleActiveConsumer", "true")
                .option("consumerName", consumerName)
                .option("metadataFields", "")
                .option("addressResolverClass",
                        "io.github.lukaszsamson.spark.rabbitmq.TestAddressResolver")
                .load()
                .writeStream()
                .outputMode("update")
                .foreach(new RowCollector())
                .option("checkpointLocation", checkpointDir.toString())
                .trigger(createRealTimeTrigger("2 seconds"))
                .start();

        try {
            awaitAtLeastPayloadsWithPrefix("rt-sac-", 20, 30_000);
        } finally {
            query.stop();
        }

        assertThat(payloadsWithPrefix("rt-sac-")).hasSize(20);
    }

    @Test
    void realTimeModeCheckpointResume() throws Exception {
        // Phase 1: Publish and consume initial messages
        publishMessages(sourceStream, 30, "phase1-");
        Thread.sleep(2000);

        StreamingQuery query1 = spark.readStream()
                .format("rabbitmq_streams")
                .option("endpoints", streamEndpoint())
                .option("stream", sourceStream)
                .option("startingOffsets", "earliest")
                .option("metadataFields", "")
                .option("addressResolverClass",
                        "io.github.lukaszsamson.spark.rabbitmq.TestAddressResolver")
                .load()
                .writeStream()
                .outputMode("update")
                .foreach(new RowCollector())
                .option("checkpointLocation", checkpointDir.toString())
                .trigger(createRealTimeTrigger("2 seconds"))
                .start();

        try {
            awaitAtLeastPayloadsWithPrefix("phase1-", 30, 30_000);
            waitForCommittedSourceOffset(checkpointDir, sourceStream, 30L, 30_000);
        } finally {
            query1.stop();
        }

        int phase1Count = COLLECTED_ROWS.size();
        assertThat(payloadsWithPrefix("phase1-")).hasSize(30);
        assertThat(phase1Count).isEqualTo(30);

        // Phase 2: Publish more, resume from checkpoint
        publishMessages(sourceStream, 20, "phase2-");
        Thread.sleep(2000);
        COLLECTED_ROWS.clear();

        StreamingQuery query2 = spark.readStream()
                .format("rabbitmq_streams")
                .option("endpoints", streamEndpoint())
                .option("stream", sourceStream)
                .option("startingOffsets", "earliest")
                .option("metadataFields", "")
                .option("addressResolverClass",
                        "io.github.lukaszsamson.spark.rabbitmq.TestAddressResolver")
                .load()
                .writeStream()
                .outputMode("update")
                .foreach(new RowCollector())
                .option("checkpointLocation", checkpointDir.toString())
                .trigger(createRealTimeTrigger("2 seconds"))
                .start();

        try {
            awaitAtLeastPayloadsWithPrefix("phase2-", 20, 30_000);
        } finally {
            query2.stop();
        }

        // Phase 2 should only have the new messages (no duplicates from phase 1)
        assertThat(payloadsWithPrefix("phase2-")).hasSize(20);
        assertThat(payloadsWithPrefix("phase1-")).isEmpty();
    }

    @Test
    void realTimeModeWithSuperstream() throws Exception {
        String superStream = "rt-super-" + System.currentTimeMillis();
        createSuperStream(superStream, 3);
        try {
            // Publish to each partition via the superstream routing
            try (var producer = testEnv.producerBuilder()
                    .superStream(superStream)
                    .routing(msg -> msg.getProperties().getMessageId().toString())
                    .producerBuilder()
                    .build()) {
                java.util.concurrent.CountDownLatch latch =
                        new java.util.concurrent.CountDownLatch(30);
                for (int i = 0; i < 30; i++) {
                    byte[] body = ("ss-msg-" + i).getBytes(java.nio.charset.StandardCharsets.UTF_8);
                    producer.send(
                            producer.messageBuilder()
                                    .properties().messageId("key-" + i).messageBuilder()
                                    .addData(body)
                                    .build(),
                            status -> latch.countDown());
                }
                assertThat(latch.await(30, TimeUnit.SECONDS)).isTrue();
            }
            Thread.sleep(2000);

            Path ssCheckpointDir = Files.createTempDirectory("spark-rt-ss-checkpoint-");

            StreamingQuery query = spark.readStream()
                    .format("rabbitmq_streams")
                    .option("endpoints", streamEndpoint())
                    .option("superstream", superStream)
                    .option("startingOffsets", "earliest")
                    .option("metadataFields", "")
                    .option("addressResolverClass",
                            "io.github.lukaszsamson.spark.rabbitmq.TestAddressResolver")
                    .load()
                    .writeStream()
                    .outputMode("update")
                    .foreach(new RowCollector())
                    .option("checkpointLocation", ssCheckpointDir.toString())
                    .trigger(createRealTimeTrigger("2 seconds"))
                    .start();

            try {
                awaitAtLeastPayloadsWithPrefix("ss-msg-", 30, 30_000);
            } finally {
                query.stop();
            }

            assertThat(payloadsWithPrefix("ss-msg-")).hasSize(30);
        } finally {
            deleteSuperStream(superStream);
        }
    }

    @Test
    void realTimeModeSuperstreamContinuesAfterPartitionDeletion() throws Exception {
        String superStream = "rt-super-refresh-" + System.currentTimeMillis();
        String partition0 = superStream + "-0";
        String partition1 = superStream + "-1";
        String partition2 = superStream + "-2";
        createSuperStream(superStream, 3);
        try {
            publishMessages(partition0, 10, "pre-p0-");
            publishMessages(partition1, 10, "pre-p1-");
            publishMessages(partition2, 10, "pre-p2-");
            Thread.sleep(2000);

            Path ssCheckpointDir = Files.createTempDirectory("spark-rt-ss-refresh-checkpoint-");

            StreamingQuery query = spark.readStream()
                    .format("rabbitmq_streams")
                    .option("endpoints", streamEndpoint())
                    .option("superstream", superStream)
                    .option("startingOffsets", "earliest")
                    .option("failOnDataLoss", "false")
                    .option("metadataFields", "")
                    .option("addressResolverClass",
                            "io.github.lukaszsamson.spark.rabbitmq.TestAddressResolver")
                    .load()
                    .writeStream()
                    .outputMode("update")
                    .foreach(new RowCollector())
                    .option("checkpointLocation", ssCheckpointDir.toString())
                    .trigger(createRealTimeTrigger("2 seconds"))
                    .start();

            try {
                awaitAtLeastPayloadsWithPrefix("pre-p0-", 10, 30_000);
                awaitAtLeastPayloadsWithPrefix("pre-p1-", 10, 30_000);
                awaitAtLeastPayloadsWithPrefix("pre-p2-", 10, 30_000);
                assertThat(payloadsWithPrefix("pre-p0-")).hasSize(10);
                assertThat(payloadsWithPrefix("pre-p1-")).hasSize(10);
                assertThat(payloadsWithPrefix("pre-p2-")).hasSize(10);

                COLLECTED_ROWS.clear();
                deleteStream(partition2);
                Thread.sleep(1500);

                publishMessages(partition0, 8, "post-p0-");
                publishMessages(partition1, 8, "post-p1-");

                awaitAtLeastPayloadsWithPrefix("post-p0-", 8, 30_000);
                awaitAtLeastPayloadsWithPrefix("post-p1-", 8, 30_000);
            } finally {
                if (query.isActive()) {
                    query.stop();
                }
            }

            assertThat(payloadsWithPrefix("post-p0-")).hasSize(8);
            assertThat(payloadsWithPrefix("post-p1-")).hasSize(8);
            assertThat(payloadsWithPrefix("post-p2-")).isEmpty();
        } finally {
            deleteSuperStream(superStream);
        }
    }

    @Test
    void realTimeModeStartingOffsetsLatestSkipsHistorical() throws Exception {
        publishMessages(sourceStream, 20, "old-");
        Thread.sleep(2000);

        StreamingQuery query = spark.readStream()
                .format("rabbitmq_streams")
                .option("endpoints", streamEndpoint())
                .option("stream", sourceStream)
                .option("startingOffsets", "latest")
                .option("metadataFields", "")
                .option("addressResolverClass",
                        "io.github.lukaszsamson.spark.rabbitmq.TestAddressResolver")
                .load()
                .writeStream()
                .outputMode("update")
                .foreach(new RowCollector())
                .option("checkpointLocation", checkpointDir.toString())
                .trigger(createRealTimeTrigger("2 seconds"))
                .start();

        try {
            Thread.sleep(3000);
            publishMessages(sourceStream, 15, "new-");
            awaitAtLeastPayloadsWithPrefix("new-", 15, 30_000);
        } finally {
            query.stop();
        }

        assertThat(payloadsWithPrefix("new-")).hasSize(15);
        assertThat(payloadsWithPrefix("old-")).isEmpty();
    }

    @Test
    void realTimeModeStartingOffsetsTimestampSkipsOlderMessages() throws Exception {
        publishMessages(sourceStream, 10, "before-");
        Thread.sleep(1200);
        long boundaryTimestampMs = System.currentTimeMillis();
        Thread.sleep(1200);
        publishMessages(sourceStream, 12, "after-");

        StreamingQuery query = spark.readStream()
                .format("rabbitmq_streams")
                .option("endpoints", streamEndpoint())
                .option("stream", sourceStream)
                .option("startingOffsets", "timestamp")
                .option("startingTimestamp", String.valueOf(boundaryTimestampMs))
                .option("metadataFields", "")
                .option("addressResolverClass",
                        "io.github.lukaszsamson.spark.rabbitmq.TestAddressResolver")
                .load()
                .writeStream()
                .outputMode("update")
                .foreach(new RowCollector())
                .option("checkpointLocation", checkpointDir.toString())
                .trigger(createRealTimeTrigger("2 seconds"))
                .start();

        try {
            awaitAtLeastPayloadsWithPrefix("after-", 12, 30_000);
        } finally {
            query.stop();
        }

        assertThat(payloadsWithPrefix("after-")).hasSize(12);
        assertThat(payloadsWithPrefix("before-")).isEmpty();
    }

    @Test
    void realTimeModeConnectorSinkRequiresAllowlistOverride() throws Exception {
        String sinkStream = uniqueStreamName();
        createStream(sinkStream);
        try {
            publishMessages(sourceStream, 1, "sink-src-");
            Thread.sleep(2000);
            assertThatThrownBy(() -> spark.readStream()
                    .format("rabbitmq_streams")
                    .option("endpoints", streamEndpoint())
                    .option("stream", sourceStream)
                    .option("startingOffsets", "earliest")
                    .option("metadataFields", "")
                    .option("addressResolverClass",
                            "io.github.lukaszsamson.spark.rabbitmq.TestAddressResolver")
                    .load()
                    .select("value")
                    .writeStream()
                    .format("rabbitmq_streams")
                    .outputMode("update")
                    .option("endpoints", streamEndpoint())
                    .option("stream", sinkStream)
                    .option("checkpointLocation",
                            Files.createTempDirectory("spark-rt-sink-checkpoint-").toString())
                    .option("addressResolverClass",
                            "io.github.lukaszsamson.spark.rabbitmq.TestAddressResolver")
                    .trigger(createRealTimeTrigger("2 seconds"))
                    .start())
                    .isInstanceOf(SparkIllegalArgumentException.class)
                    .hasMessageContaining("sink allowlist");
        } finally {
            deleteStream(sinkStream);
        }
    }

    @Test
    void realTimeModeConnectorSinkWithAllowlistOverrideWritesData() throws Exception {
        String sinkStream = uniqueStreamName();
        Path sinkCheckpointDir = Files.createTempDirectory("spark-rt-sink-checkpoint-");
        createStream(sinkStream);
        spark.conf().set("spark.sql.streaming.realTimeMode.allowlistCheck", "false");
        try {
            StreamingQuery query = spark.readStream()
                    .format("rabbitmq_streams")
                    .option("endpoints", streamEndpoint())
                    .option("stream", sourceStream)
                    // Use earliest to avoid a startup race where the first live message can
                    // be published before the real-time source consumer is fully attached.
                    .option("startingOffsets", "earliest")
                    .option("storeBrokerOffsets", "false")
                    .option("metadataFields", "")
                    .option("addressResolverClass",
                            "io.github.lukaszsamson.spark.rabbitmq.TestAddressResolver")
                    .load()
                    // Sink accepts a write schema, not the full source schema.
                    // Mirror Kafka sink tests: project only sink payload columns.
                    .select("value")
                    .writeStream()
                    .format("rabbitmq_streams")
                    .outputMode("update")
                    .option("endpoints", streamEndpoint())
                    .option("stream", sinkStream)
                    .option("addressResolverClass",
                            "io.github.lukaszsamson.spark.rabbitmq.TestAddressResolver")
                    .option("checkpointLocation", sinkCheckpointDir.toString())
                    // Spark 4.3 turns async progress tracking on by default for stateless
                    // real-time queries and only accepts its built-in sinks with it.
                    .option("asyncProgressTrackingEnabled", "false")
                    .trigger(createRealTimeTrigger("2 seconds"))
                    .start();

            try {
                Thread.sleep(3000);
                publishMessages(sourceStream, 10, "sink-live-");
                List<Message> sinkMessages = consumeMessages(sinkStream, 10);
                Set<String> payloads = sinkMessages.stream()
                        .map(msg -> new String(msg.getBodyAsBinary(), StandardCharsets.UTF_8))
                        .collect(Collectors.toSet());
                assertThat(payloads).hasSize(10);
                assertThat(payloads).allMatch(v -> v.startsWith("sink-live-"));
            } finally {
                query.stop();
            }
        } finally {
            spark.conf().unset("spark.sql.streaming.realTimeMode.allowlistCheck");
            deleteStream(sinkStream);
        }
    }

    @Test
    void realTimeModeConnectorSinkRejectsDefaultAsyncProgressTracking() throws Exception {
        Assumptions.assumeTrue(isSparkAtLeast(4, 3),
                "Async progress tracking is on by default for real-time mode since Spark 4.3");
        String sinkStream = uniqueStreamName();
        createStream(sinkStream);
        spark.conf().set("spark.sql.streaming.realTimeMode.allowlistCheck", "false");
        try {
            assertThatThrownBy(() -> spark.readStream()
                    .format("rabbitmq_streams")
                    .option("endpoints", streamEndpoint())
                    .option("stream", sourceStream)
                    .option("startingOffsets", "earliest")
                    .option("metadataFields", "")
                    .option("addressResolverClass",
                            "io.github.lukaszsamson.spark.rabbitmq.TestAddressResolver")
                    .load()
                    .select("value")
                    .writeStream()
                    .format("rabbitmq_streams")
                    .outputMode("update")
                    .option("endpoints", streamEndpoint())
                    .option("stream", sinkStream)
                    .option("addressResolverClass",
                            "io.github.lukaszsamson.spark.rabbitmq.TestAddressResolver")
                    .option("checkpointLocation",
                            Files.createTempDirectory("spark-rt-sink-checkpoint-").toString())
                    .trigger(createRealTimeTrigger("2 seconds"))
                    .start())
                    .hasMessageContaining("does not support async progress tracking");
        } finally {
            spark.conf().unset("spark.sql.streaming.realTimeMode.allowlistCheck");
            deleteStream(sinkStream);
        }
    }

    // ---- Stateful real-time mode (Spark 4.3+) ----

    @Test
    void realTimeModeStatefulDropDuplicates() throws Exception {
        Assumptions.assumeTrue(isSparkAtLeast(4, 3),
                "Stateful real-time mode requires Spark 4.3+");
        // Same 10 payloads published twice.
        publishMessages(sourceStream, 10, "dedup-");
        publishMessages(sourceStream, 10, "dedup-");
        Thread.sleep(2000);

        spark.conf().set("spark.sql.shuffle.partitions", "2");
        StreamingQuery query;
        try {
            query = spark.readStream()
                    .format("rabbitmq_streams")
                    .option("endpoints", streamEndpoint())
                    .option("stream", sourceStream)
                    .option("startingOffsets", "earliest")
                    .option("metadataFields", "")
                    .option("addressResolverClass",
                            "io.github.lukaszsamson.spark.rabbitmq.TestAddressResolver")
                    .load()
                    .select("value")
                    .dropDuplicates("value")
                    .writeStream()
                    .outputMode("update")
                    .foreach(new RowCollector())
                    .option("checkpointLocation", checkpointDir.toString())
                    .trigger(createRealTimeTrigger("2 seconds"))
                    .start();
        } finally {
            spark.conf().set("spark.sql.shuffle.partitions", "4");
        }

        try {
            awaitAtLeastPayloadsWithPrefix("dedup-", 10, 60_000);
            // Live duplicates arriving in a later batch must be dropped as well.
            publishMessages(sourceStream, 10, "dedup-");
            publishMessages(sourceStream, 5, "fresh-");
            awaitAtLeastPayloadsWithPrefix("fresh-", 5, 60_000);
            assertThat(query.exception().isDefined()).isFalse();
        } finally {
            query.stop();
        }

        assertThat(payloadsWithPrefix("dedup-")).hasSize(10);
        assertThat(payloadsWithPrefix("fresh-")).hasSize(5);
        assertThat(COLLECTED_ROWS).hasSize(15);
    }

    @Test
    void realTimeModeStatefulAggregation() throws Exception {
        Assumptions.assumeTrue(isSparkAtLeast(4, 3),
                "Stateful real-time mode requires Spark 4.3+");
        publishMessages(sourceStream, 25, "agg-");
        Thread.sleep(2000);

        spark.conf().set("spark.sql.shuffle.partitions", "2");
        StreamingQuery query;
        try {
            query = spark.readStream()
                    .format("rabbitmq_streams")
                    .option("endpoints", streamEndpoint())
                    .option("stream", sourceStream)
                    .option("startingOffsets", "earliest")
                    .option("addressResolverClass",
                            "io.github.lukaszsamson.spark.rabbitmq.TestAddressResolver")
                    .load()
                    .groupBy("stream")
                    .count()
                    .writeStream()
                    .outputMode("update")
                    .foreach(new RowCollector())
                    .option("checkpointLocation", checkpointDir.toString())
                    .trigger(createRealTimeTrigger("2 seconds"))
                    .start();
        } finally {
            spark.conf().set("spark.sql.shuffle.partitions", "4");
        }

        try {
            awaitMaxCount(25L, 60_000);
            publishMessages(sourceStream, 15, "agg-live-");
            awaitMaxCount(40L, 60_000);
            assertThat(query.exception().isDefined()).isFalse();
        } finally {
            query.stop();
        }

        assertThat(maxCollectedCount()).isEqualTo(40L);
        assertThat(COLLECTED_ROWS).allMatch(row -> sourceStream.equals(row.<String>getAs("stream")));
    }

    private static long maxCollectedCount() {
        long max = 0L;
        for (Row row : COLLECTED_ROWS) {
            max = Math.max(max, row.<Long>getAs("count"));
        }
        return max;
    }

    private static void awaitMaxCount(long expected, long timeoutMs) throws Exception {
        long deadline = System.currentTimeMillis() + timeoutMs;
        while (maxCollectedCount() < expected && System.currentTimeMillis() < deadline) {
            Thread.sleep(200);
        }
    }

    private static boolean isSparkAtLeast(int major, int minor) {
        String[] parts = spark.version().split("\\.");
        int actualMajor = Integer.parseInt(parts[0]);
        int actualMinor = Integer.parseInt(parts[1]);
        return actualMajor > major || (actualMajor == major && actualMinor >= minor);
    }

    // ---- Helpers ----

    /**
     * Check if Trigger.RealTime is available in the current Spark version.
     */
    private static boolean isRealTimeTriggerAvailable() {
        try {
            Trigger.class.getMethod("RealTime", String.class);
            return true;
        } catch (NoSuchMethodException e) {
            return false;
        }
    }

    /**
     * Create a Trigger.RealTime via reflection so the class compiles against
     * all Spark versions.
     */
    private static Trigger createRealTimeTrigger(String duration) {
        try {
            Method m = Trigger.class.getMethod("RealTime", String.class);
            return (Trigger) m.invoke(null, duration);
        } catch (Exception e) {
            throw new RuntimeException("Failed to create RealTime trigger", e);
        }
    }

    /**
     * ForeachWriter that collects rows into the static COLLECTED_ROWS list.
     * Must be serializable — uses static reference to the collector.
     */
    public static class RowCollector extends ForeachWriter<Row> {
        @Override
        public boolean open(long partitionId, long epochId) {
            return true;
        }

        @Override
        public void process(Row row) {
            COLLECTED_ROWS.add(row);
        }

        @Override
        public void close(Throwable errorOrNull) {
        }
    }

    private static void awaitAtLeastPayloadsWithPrefix(
            String prefix, int expectedMinRows, long timeoutMs) throws Exception {
        long deadline = System.currentTimeMillis() + timeoutMs;
        while (payloadsWithPrefix(prefix).size() < expectedMinRows
                && System.currentTimeMillis() < deadline) {
            Thread.sleep(200);
        }
    }

    private static void awaitAtLeastPayloadsFromStreamWithPrefix(
            String stream, String prefix, int expectedMinRows, long timeoutMs) throws Exception {
        long deadline = System.currentTimeMillis() + timeoutMs;
        while (payloadsFromStreamWithPrefix(stream, prefix).size() < expectedMinRows
                && System.currentTimeMillis() < deadline) {
            Thread.sleep(200);
        }
    }

    private static void waitForCommittedSourceOffset(
            Path checkpointDir, String stream, long expectedNextOffset, long timeoutMs) throws Exception {
        long deadline = System.currentTimeMillis() + timeoutMs;
        long committed = latestCommittedSourceOffset(checkpointDir, stream);
        while (committed < expectedNextOffset && System.currentTimeMillis() < deadline) {
            Thread.sleep(200);
            committed = latestCommittedSourceOffset(checkpointDir, stream);
        }
        assertThat(committed)
                .as("checkpoint should commit stream %s at or beyond offset %s before restarting",
                        stream, expectedNextOffset)
                .isGreaterThanOrEqualTo(expectedNextOffset);
    }

    private static long latestCommittedSourceOffset(Path checkpointDir, String stream) throws Exception {
        Path offsetsDir = checkpointDir.resolve("offsets");
        Path commitsDir = checkpointDir.resolve("commits");
        if (!Files.isDirectory(offsetsDir) || !Files.isDirectory(commitsDir)) {
            return -1L;
        }

        long maxCommitted = -1L;
        try (java.util.stream.Stream<Path> files = Files.list(offsetsDir)) {
            for (Path offsetFile : files.collect(Collectors.toList())) {
                String name = offsetFile.getFileName().toString();
                if (Files.isDirectory(offsetFile) || name.startsWith(".") || !name.chars().allMatch(Character::isDigit)) {
                    continue;
                }
                if (!Files.exists(commitsDir.resolve(name))) {
                    continue;
                }
                for (String line : Files.readAllLines(offsetFile)) {
                    if (!line.contains("\"" + stream + "\"")) {
                        continue;
                    }
                    Long committed = RabbitMQStreamOffset.fromJson(line).getStreamOffsets().get(stream);
                    if (committed != null) {
                        maxCommitted = Math.max(maxCommitted, committed);
                    }
                }
            }
        }
        return maxCommitted;
    }

    private static void awaitQueryFailure(StreamingQuery query, long timeoutMs) throws Exception {
        long deadline = System.currentTimeMillis() + timeoutMs;
        while (System.currentTimeMillis() < deadline) {
            if (query.exception().isDefined() || !query.isActive()) {
                return;
            }
            Thread.sleep(100);
        }
    }

    private static Set<String> payloadsWithPrefix(String prefix) {
        Set<String> payloads = new HashSet<>();
        for (Row row : COLLECTED_ROWS) {
            byte[] value = row.getAs("value");
            String payload = new String(value, StandardCharsets.UTF_8);
            if (payload.startsWith(prefix)) {
                payloads.add(payload);
            }
        }
        return payloads;
    }

    private static Set<String> payloadsFromStreamWithPrefix(String stream, String prefix) {
        Set<String> payloads = new HashSet<>();
        for (Row row : COLLECTED_ROWS) {
            String rowStream = row.getAs("stream");
            if (!stream.equals(rowStream)) {
                continue;
            }
            byte[] value = row.getAs("value");
            String payload = new String(value, StandardCharsets.UTF_8);
            if (payload.startsWith(prefix)) {
                payloads.add(payload);
            }
        }
        return payloads;
    }
}
