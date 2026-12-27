package io.github.lukaszsamson.spark.rabbitmq;

import com.rabbitmq.stream.Producer;
import org.apache.spark.sql.Row;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;
import java.sql.Timestamp;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Behaviour that depends on the client's AMQP 1.0 codec. Since stream-client 1.7 the
 * default is the client's internal codec rather than Qpid Proton; the converters must
 * keep reporting an absent timestamp as null.
 */
class CodecBehaviourIT extends AbstractRabbitMQIT {

    private String stream;

    @BeforeEach
    void setUp() {
        stream = uniqueStreamName();
        createStream(stream);
    }

    @AfterEach
    void tearDown() {
        deleteStream(stream);
    }

    @Test
    void absentCreationTimeIsNullAndPresentOneRoundTrips() throws Exception {
        long createdAt = 1_700_000_000_123L;
        CountDownLatch confirmed = new CountDownLatch(3);
        try (Producer producer = testEnv.producerBuilder().stream(stream).build()) {
            producer.send(producer.messageBuilder()
                            .addData("none".getBytes(StandardCharsets.UTF_8)).build(),
                    status -> confirmed.countDown());
            producer.send(producer.messageBuilder()
                            .properties().subject("only-subject").messageBuilder()
                            .addData("subject".getBytes(StandardCharsets.UTF_8)).build(),
                    status -> confirmed.countDown());
            producer.send(producer.messageBuilder()
                            .properties().creationTime(createdAt).messageBuilder()
                            .addData("time".getBytes(StandardCharsets.UTF_8)).build(),
                    status -> confirmed.countDown());
            assertThat(confirmed.await(10, TimeUnit.SECONDS)).isTrue();
        }

        List<Row> rows = spark.read()
                .format("rabbitmq_streams")
                .option("endpoints", streamEndpoint())
                .option("stream", stream)
                .option("startingOffsets", "earliest")
                .option("metadataFields", "creation_time,properties")
                .option("addressResolverClass",
                        "io.github.lukaszsamson.spark.rabbitmq.TestAddressResolver")
                .load()
                .collectAsList();

        Map<String, Row> byValue = new HashMap<>();
        for (Row row : rows) {
            byValue.put(new String((byte[]) row.getAs("value"), StandardCharsets.UTF_8), row);
        }
        assertThat(byValue).containsOnlyKeys("none", "subject", "time");
        assertThat((Object) byValue.get("none").getAs("creation_time")).isNull();
        assertThat((Object) byValue.get("subject").getAs("creation_time")).isNull();
        assertThat((Timestamp) byValue.get("time").getAs("creation_time"))
                .isEqualTo(new Timestamp(createdAt));
        Row subjectProperties = byValue.get("subject").getAs("properties");
        assertThat((String) subjectProperties.getAs("subject")).isEqualTo("only-subject");
        assertThat((Object) subjectProperties.getAs("creation_time")).isNull();
        assertThat((Object) subjectProperties.getAs("absolute_expiry_time")).isNull();
    }
}
