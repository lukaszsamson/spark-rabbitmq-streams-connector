package io.github.lukaszsamson.spark.rabbitmq;

import com.rabbitmq.stream.Consumer;
import com.rabbitmq.stream.ConsumerBuilder;
import com.rabbitmq.stream.Environment;
import com.rabbitmq.stream.MessageHandler;
import com.rabbitmq.stream.NoOffsetException;
import com.rabbitmq.stream.StreamStats;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;

import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class StreamStatsResolverTest {

    private final AtomicInteger probes = new AtomicInteger();

    @BeforeEach
    void setUp() {
        StreamStatsResolver.clearCaches();
        StreamStatsResolver.setDetectionEnabled(true);
        probes.set(0);
    }

    @AfterEach
    void tearDown() {
        StreamStatsResolver.setDetectionEnabled(false);
    }

    @Test
    void detectionCanBeTurnedOff() {
        StreamStatsResolver.setDetectionEnabled(false);
        Environment env = environment(null);
        StreamStats live = stats(5, 5, 5);

        assertThat(StreamStatsResolver.resolve(env, "s", live)).isSameAs(live);
        verify(env, never()).consumerBuilder();
    }

    private static StreamStats stats(long first, long committedOffset, long committedChunkId) {
        return new StreamStats() {
            @Override public long firstOffset() { return first; }
            @Override public long committedOffset() { return committedOffset; }
            @Override public long committedChunkId() { return committedChunkId; }
        };
    }

    /** An environment whose probe consumer delivers {@code deliveredOffset}, or nothing if null. */
    private Environment environment(Long deliveredOffset) {
        Environment env = mock(Environment.class);
        ConsumerBuilder builder = mock(ConsumerBuilder.class);
        ConsumerBuilder.FlowConfiguration flow = mock(ConsumerBuilder.FlowConfiguration.class);
        when(env.consumerBuilder()).thenReturn(builder);
        when(builder.stream(any())).thenReturn(builder);
        when(builder.offset(any())).thenReturn(builder);
        when(builder.noTrackingStrategy()).thenReturn(builder);
        ArgumentCaptor<MessageHandler> handler = ArgumentCaptor.forClass(MessageHandler.class);
        when(builder.messageHandler(handler.capture())).thenReturn(builder);
        when(builder.flow()).thenReturn(flow);
        when(flow.initialCredits(anyInt())).thenReturn(flow);
        when(flow.strategy(any())).thenReturn(flow);
        when(flow.builder()).thenReturn(builder);
        when(builder.build()).thenAnswer(invocation -> {
            probes.incrementAndGet();
            if (deliveredOffset != null) {
                MessageHandler.Context context = mock(MessageHandler.Context.class);
                when(context.offset()).thenReturn(deliveredOffset);
                handler.getValue().handle(context, null);
            }
            return mock(Consumer.class);
        });
        return env;
    }

    @Test
    void ordinaryStatsAreReturnedWithoutProbing() {
        Environment env = environment(null);
        StreamStats live = stats(10, 99, 90);

        assertThat(StreamStatsResolver.resolve(env, "s", live)).isSameAs(live);
        verify(env, never()).consumerBuilder();
    }

    @Test
    void emptyStreamStatsAreReturnedWithoutProbing() {
        Environment env = environment(null);
        StreamStats live = new StreamStats() {
            @Override public long firstOffset() { throw new NoOffsetException("empty"); }
            @Override public long committedOffset() { throw new NoOffsetException("empty"); }
            @Override public long committedChunkId() { throw new NoOffsetException("empty"); }
        };

        assertThat(StreamStatsResolver.resolve(env, "s", live)).isSameAs(live);
        verify(env, never()).consumerBuilder();
    }

    @Test
    void brokerWithoutCommittedOffsetIsNotProbed() {
        Environment env = environment(null);
        StreamStats live = new StreamStats() {
            @Override public long firstOffset() { return 7; }
            @Override public long committedOffset() { throw new UnsupportedOperationException(); }
            @Override public long committedChunkId() { return 7; }
        };

        assertThat(StreamStatsResolver.resolve(env, "s", live)).isSameAs(live);
        verify(env, never()).consumerBuilder();
    }

    @Test
    void singleRecordStreamKeepsItsStatsAndIsProbedOnce() {
        Environment env = environment(999_999L);
        StreamStats live = stats(999_999, 999_999, 999_999);

        assertThat(StreamStatsResolver.resolve(env, "s", live)).isSameAs(live);
        assertThat(StreamStatsResolver.resolve(env, "s", live)).isSameAs(live);
        assertThat(probes).hasValue(1);
    }

    @Test
    void streamDeliveringNothingIsEmptyAtTheNextOffset() {
        Environment env = environment(null);

        StreamStats resolved =
                StreamStatsResolver.resolve(env, "s", stats(999_999, 999_999, 999_999));

        assertThat(resolved.firstOffset()).isEqualTo(1_000_000L);
        // Every tail derived from the committed values equals firstOffset: an empty range.
        assertThat(resolved.committedOffset() + 1).isEqualTo(1_000_000L);
        assertThat(resolved.committedChunkId()).isEqualTo(999_999L);
    }

    @Test
    void emptyVerdictIsReusedForTheSameOffsetOnly() {
        Environment env = environment(null);

        StreamStatsResolver.resolve(env, "s", stats(5, 5, 5));
        StreamStatsResolver.resolve(env, "s", stats(5, 5, 5));
        assertThat(probes).hasValue(1);

        StreamStatsResolver.resolve(env, "s", stats(8, 8, 8));
        assertThat(probes).hasValue(2);
    }

    @Test
    void recordPublishedWhileProbingStillReportsTheEmptyState() {
        Environment env = environment(1_000_000L);

        StreamStats resolved =
                StreamStatsResolver.resolve(env, "s", stats(999_999, 999_999, 999_999));

        assertThat(resolved.firstOffset()).isEqualTo(1_000_000L);
        assertThat(resolved.committedOffset()).isEqualTo(999_999L);
    }

    @Test
    void probeFailureIsRetriedThenFailsInsteadOfGuessing() {
        StreamStatsResolver.setProbeRetryDelayMs(1L);
        try {
            Environment env = mock(Environment.class);
            when(env.consumerBuilder()).thenThrow(new IllegalStateException("closed"));

            assertThatThrownBy(() -> StreamStatsResolver.resolve(env, "s", stats(3, 3, 3)))
                    .isInstanceOf(IllegalStateException.class)
                    .hasMessageContaining("probe read failed")
                    .hasRootCauseMessage("closed");
            org.mockito.Mockito.verify(env, org.mockito.Mockito.times(4)).consumerBuilder();
        } finally {
            StreamStatsResolver.setProbeRetryDelayMs(2_000L);
        }
    }

    // ---- ranges left without messages after retention ----

    private static RabbitMQMicroBatchStream lossTolerantStream(Environment env) throws Exception {
        java.util.Map<String, String> map = new java.util.HashMap<>();
        map.put("endpoints", "localhost:5552");
        map.put("stream", "s");
        map.put("failOnDataLoss", "false");
        ConnectorOptions opts = new ConnectorOptions(map);
        RabbitMQMicroBatchStream stream = new RabbitMQMicroBatchStream(
                opts, RabbitMQStreamTable.buildSourceSchema(opts.getMetadataFields()), "/tmp/checkpoint");
        java.lang.reflect.Field field =
                BaseRabbitMQMicroBatchStream.class.getDeclaredField("environment");
        field.setAccessible(true);
        field.set(stream, env);
        return stream;
    }

    @Test
    void truncatedRangeWithOnlyStoredOffsetEntriesIsSkipped() throws Exception {
        // Retention removed every record; offsets 4300 and 4301 are stored-offset entries.
        Environment env = environment(null);
        when(env.queryStreamStats("s")).thenReturn(stats(4300, 4301, 4301));

        assertThat(lossTolerantStream(env).validateStartOffset("s", 4096, 4301)).isEqualTo(-1L);
    }

    @Test
    void truncatedRangeWithAMessageAdvancesToFirstAvailable() throws Exception {
        Environment env = environment(4300L);
        when(env.queryStreamStats("s")).thenReturn(stats(4300, 4400, 4390));

        assertThat(lossTolerantStream(env).validateStartOffset("s", 4096, 4350)).isEqualTo(4300L);
    }

    @Test
    void truncatedRangeWhoseFirstMessageLiesBeyondItIsSkipped() throws Exception {
        Environment env = environment(4350L);
        when(env.queryStreamStats("s")).thenReturn(stats(4300, 4400, 4390));

        assertThat(lossTolerantStream(env).validateStartOffset("s", 4096, 4302)).isEqualTo(-1L);
    }

    @Test
    void truncatedRangeIsKeptWhenTheCheckCannotRun() throws Exception {
        Environment env = mock(Environment.class);
        when(env.consumerBuilder()).thenThrow(new IllegalStateException("closed"));
        when(env.queryStreamStats("s")).thenReturn(stats(4300, 4400, 4390));

        assertThat(lossTolerantStream(env).validateStartOffset("s", 4096, 4350)).isEqualTo(4300L);
    }
}
