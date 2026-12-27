package io.github.lukaszsamson.spark.rabbitmq;

import com.rabbitmq.stream.NoOffsetException;
import org.apache.spark.sql.streaming.StreamingQuery;
import org.apache.spark.sql.streaming.Trigger;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Streams created with a nonzero initial offset (RabbitMQ 4.4+,
 * {@code StreamCreator.initialOffset}): the first message does not have offset 0.
 */
class InitialOffsetIT extends AbstractRabbitMQIT {

    private static final long INITIAL_OFFSET = 1_000_000L;

    private String stream;

    @BeforeEach
    void setUp() {
        stream = uniqueStreamName();
        try {
            testEnv.streamCreator().stream(stream).initialOffset(INITIAL_OFFSET).create();
        } catch (RuntimeException e) {
            Assumptions.abort("Broker does not support stream initial offsets: " + e.getMessage());
        }
        // Brokers before 4.4 accept the argument and ignore it.
        boolean honoured;
        try {
            honoured = testEnv.queryStreamStats(stream).firstOffset() == INITIAL_OFFSET - 1;
        } catch (NoOffsetException e) {
            honoured = false;
        }
        if (!honoured) {
            deleteStream(stream);
            Assumptions.abort("Broker ignores stream initial offsets (needs RabbitMQ 4.4+)");
        }
    }

    @AfterEach
    void tearDown() {
        // Harmless if setUp already removed it.
        deleteStream(stream);
    }

    @Test
    void batchReadStartsAtInitialOffset() {
        publishMessages(stream, 20, "init-");

        List<Long> offsets = spark.read()
                .format("rabbitmq_streams")
                .option("endpoints", streamEndpoint())
                .option("stream", stream)
                .option("startingOffsets", "earliest")
                .option("metadataFields", "")
                .option("addressResolverClass",
                        "io.github.lukaszsamson.spark.rabbitmq.TestAddressResolver")
                .load()
                .collectAsList().stream()
                .map(row -> row.<Long>getAs("offset"))
                .sorted()
                .toList();

        assertThat(offsets).hasSize(20);
        assertThat(offsets.get(0)).isEqualTo(INITIAL_OFFSET);
        assertThat(offsets.get(19)).isEqualTo(INITIAL_OFFSET + 19);
    }

    /** A single record reports the same stats as the empty state; it must still be read. */
    @Test
    void batchReadReturnsSingleRecord() {
        publishMessages(stream, 1, "only-");

        List<Long> offsets = spark.read()
                .format("rabbitmq_streams")
                .option("endpoints", streamEndpoint())
                .option("stream", stream)
                .option("startingOffsets", "earliest")
                .option("metadataFields", "")
                .option("addressResolverClass",
                        "io.github.lukaszsamson.spark.rabbitmq.TestAddressResolver")
                .load()
                .collectAsList().stream()
                .map(row -> row.<Long>getAs("offset"))
                .toList();

        assertThat(offsets).containsExactly(INITIAL_OFFSET);
    }

    @Test
    void batchReadOfEmptyStreamReturnsNothing() {
        long count = spark.read()
                .format("rabbitmq_streams")
                .option("endpoints", streamEndpoint())
                .option("stream", stream)
                .option("startingOffsets", "earliest")
                .option("metadataFields", "")
                .option("addressResolverClass",
                        "io.github.lukaszsamson.spark.rabbitmq.TestAddressResolver")
                .load()
                .count();

        assertThat(count).isZero();
    }

    /**
     * A query that starts while the stream is still empty checkpoints a start position
     * below the initial offset. The first records then appear far above it, which must
     * not be reported as data loss, and a restart must resume without loss or duplicates.
     */
    @Test
    void streamingStartsOnEmptyStreamAndResumesFromCheckpoint() throws Exception {
        Path outputDir = Files.createTempDirectory("spark-output-initial-offset-");
        Path checkpointDir = Files.createTempDirectory("spark-checkpoint-initial-offset-");

        StreamingQuery first = startQuery(outputDir, checkpointDir, Trigger.ProcessingTime(200));
        try {
            // Let at least one trigger run against the empty stream.
            Thread.sleep(2_000);
            assertThat(first.exception().isDefined()).isFalse();
            publishMessages(stream, 30, "phase1-");
            assertThat(waitForParquetCount(outputDir, 30L, 30_000)).isEqualTo(30L);
            assertThat(first.exception().isDefined())
                    .as("first records above the initial offset are not data loss")
                    .isFalse();
        } finally {
            first.stop();
        }

        publishMessages(stream, 20, "phase2-");
        StreamingQuery second = startQuery(outputDir, checkpointDir, Trigger.AvailableNow());
        second.awaitTermination(120_000);
        assertThat(second.exception().isDefined()).isFalse();

        List<Long> offsets = spark.read().schema(MINIMAL_OUTPUT_SCHEMA)
                .parquet(outputDir.toString())
                .collectAsList().stream()
                .map(row -> row.<Long>getAs("offset"))
                .sorted()
                .toList();
        assertThat(offsets).hasSize(50);
        assertThat(offsets).doesNotHaveDuplicates();
        assertThat(offsets.get(0)).isEqualTo(INITIAL_OFFSET);
    }

    private long waitForParquetCount(Path outputDir, long expected, long timeoutMs)
            throws InterruptedException {
        long deadline = System.currentTimeMillis() + timeoutMs;
        long count = 0;
        while (System.currentTimeMillis() < deadline) {
            try {
                count = spark.read().schema(MINIMAL_OUTPUT_SCHEMA)
                        .parquet(outputDir.toString()).count();
            } catch (RuntimeException e) {
                count = 0;
            }
            if (count >= expected) {
                return count;
            }
            Thread.sleep(250);
        }
        return count;
    }

    private StreamingQuery startQuery(Path outputDir, Path checkpointDir, Trigger trigger)
            throws Exception {
        return spark.readStream()
                .format("rabbitmq_streams")
                .option("endpoints", streamEndpoint())
                .option("stream", stream)
                .option("startingOffsets", "earliest")
                .option("failOnDataLoss", "true")
                .option("storeBrokerOffsets", "false")
                .option("metadataFields", "")
                .option("addressResolverClass",
                        "io.github.lukaszsamson.spark.rabbitmq.TestAddressResolver")
                .load()
                .writeStream()
                .format("parquet")
                .option("path", outputDir.toString())
                .option("checkpointLocation", checkpointDir.toString())
                .trigger(trigger)
                .start();
    }
}
