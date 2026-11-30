package io.github.lukaszsamson.spark.rabbitmq;

import org.apache.spark.sql.catalyst.InternalRow;
import org.apache.spark.sql.connector.read.streaming.PartitionOffset;
import org.apache.spark.sql.connector.read.streaming.SupportsRealTimeRead;

import java.io.IOException;
import java.util.concurrent.TimeUnit;

/**
 * Spark 4.1+ partition reader that extends the shared base with
 * {@link SupportsRealTimeRead} support for real-time streaming mode.
 *
 * <p>The same source is compiled for the Spark 4.1, 4.2 and 4.3 artifacts.
 *
 * <p>All core push-to-pull bridge logic, consumer lifecycle management,
 * filtering, and metrics are inherited from {@link BaseRabbitMQPartitionReader}.
 * This subclass only adds the real-time read contract methods.
 */
final class RabbitMQPartitionReader extends BaseRabbitMQPartitionReader
        implements SupportsRealTimeRead<InternalRow> {

    RabbitMQPartitionReader(RabbitMQInputPartition partition, ConnectorOptions options) {
        super(partition, options);
    }

    // ---- SupportsRealTimeRead ----

    @Override
    public PartitionOffset getOffset() {
        long emitted = lastEmittedOffset;
        long observed = lastObservedOffset.get();
        long nextFromEmitted = emitted >= 0 ? emitted + 1 : startOffset;
        long nextFromObserved = observed >= 0 ? observed + 1 : startOffset;
        long nextOffset = Math.max(nextFromEmitted, nextFromObserved);
        return new RabbitMQPartitionOffset(stream, nextOffset);
    }

    /**
     * Engine entry point on Spark 4.2+, where real-time scans call
     * {@code nextWithTimeout(startTimeMs, timeoutMs)}.
     *
     * <p>Spark 4.2.0 declares this overload abstract (and has no one-argument
     * overload), Spark 4.2.1+ and 4.3 make it a default method delegating to the
     * one-argument overload, and Spark 4.1 does not have it at all. Declaring it
     * here without {@code @Override} keeps one source working on all of them.
     *
     * <p>{@code startTimeMs} is a reading of Spark's internal low-latency clock.
     * This reader measures its wait against {@link System#nanoTime()}, so only the
     * timeout is used.
     */
    public RecordStatus nextWithTimeout(Long startTimeMs, Long timeoutMs) throws IOException {
        return nextWithTimeout(timeoutMs);
    }

    @Override
    public RecordStatus nextWithTimeout(Long timeout) throws IOException {
        if (finished || closeCalled.get()) {
            finished = true;
            return RecordStatus.newStatusWithoutArrivalTime(false);
        }

        // Lazy initialization: create consumer on first call
        if (consumer == null) {
            try {
                initConsumerWithRetry();
            } catch (Exception e) {
                if (!options.isFailOnDataLoss() && isMissingStreamException(e)) {
                    LOG.warn("Unable to initialize consumer for stream '{}' because stream/partition " +
                                    "is missing; completing split because failOnDataLoss=false",
                            stream);
                    finished = true;
                    return RecordStatus.newStatusWithoutArrivalTime(false);
                }
                throw new IOException("Failed to initialize consumer for stream '" + stream + "'", e);
            }
        }

        long deadlineNanos = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(timeout);
        long pollTimeoutMs = options.getPollTimeoutMs();

        while (true) {
            if (finished || closeCalled.get()) {
                finished = true;
                return RecordStatus.newStatusWithoutArrivalTime(false);
            }

            if (hasReachedPlannedEnd()) {
                finished = true;
                return RecordStatus.newStatusWithoutArrivalTime(false);
            }

            // Check for consumer errors
            Throwable error = consumerError.get();
            if (error != null) {
                throw new IOException("Consumer error on stream '" + stream + "'", error);
            }
            // Detect mid-range truncation hidden by silent consumer recovery.
            if (checkPendingResubscriptionForTruncation()) {
                finished = true;
                return RecordStatus.newStatusWithoutArrivalTime(false);
            }
            if (isSingleActiveConsumerKnownInactive() && queue.isEmpty()) {
                throw terminationFailure(false, false, true, 0L);
            }

            long remainingMs = TimeUnit.NANOSECONDS.toMillis(deadlineNanos - System.nanoTime());
            if (remainingMs <= 0) {
                boolean plannedEndReached = canCompleteEmptyPlannedRange()
                        && hasStreamTailReachedPlannedEnd();
                boolean dataLossProven = isPlannedRangeNoLongerReachableDueToDataLoss();
                boolean sacInactive = isSingleActiveConsumerKnownInactive();
                boolean rangeEndedBeforeTarget = !options.isFailOnDataLoss()
                        && plannedRangeEndedBeforeTarget();
                TerminationDecision decision = rangeEndedBeforeTarget
                        ? TerminationDecision.COMPLETE
                        : decideTermination(false, dataLossProven, plannedEndReached, sacInactive);
                switch (decision) {
                    case COMPLETE:
                        if (dataLossProven || rangeEndedBeforeTarget) {
                            dataLoss++;
                        }
                        finished = true;
                        return RecordStatus.newStatusWithoutArrivalTime(false);
                    case THROW:
                        throw terminationFailure(false, dataLossProven, sacInactive, 0L);
                    case CONTINUE:
                        break;
                }
                return RecordStatus.newStatusWithoutArrivalTime(false);
            }

            QueuedMessage qm;
            try {
                long pollMs = pollIntervalMs(remainingMs, pollTimeoutMs);
                long pollStart = System.nanoTime();
                qm = queue.poll(pollMs, TimeUnit.MILLISECONDS);
                pollWaitMs += TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - pollStart);
            } catch (InterruptedException e) {
                // Restore the interrupt flag and fail the task rather than reporting
                // a false (range-complete) status. On Spark's kill path TaskRunner
                // converts this into TaskKilled. Matches BaseRabbitMQPartitionReader.next()
                // and the Kafka connector (interrupt -> task failure).
                Thread.currentThread().interrupt();
                throw new IOException("Interrupted while reading from stream '" + stream + "'", e);
            }

            if (qm == null) {
                if (finished || closeCalled.get()) {
                    finished = true;
                    return RecordStatus.newStatusWithoutArrivalTime(false);
                }
                if (consumerClosed.get()) {
                    boolean dataLossProven = isPlannedRangeNoLongerReachableDueToDataLoss();
                    TerminationDecision decision = decideTermination(
                            false, dataLossProven, false, false);
                    switch (decision) {
                        case COMPLETE:
                            LOG.warn("Consumer for stream '{}' closed and planned range [{}, {}) is no longer " +
                                            "reachable; completing split because failOnDataLoss=false",
                                    stream, startOffset, endOffset);
                            dataLoss++;
                            finished = true;
                            return RecordStatus.newStatusWithoutArrivalTime(false);
                        case THROW:
                            throw terminationFailure(false, dataLossProven, false, 0L);
                        case CONTINUE:
                            break;
                    }
                    throw new IOException(
                            "Consumer for stream '" + stream + "' closed while waiting for data");
                }
                if (canCompleteEmptyPlannedRange() && hasStreamTailReachedPlannedEnd()) {
                    finished = true;
                    return RecordStatus.newStatusWithoutArrivalTime(false);
                }
                if (isSingleActiveConsumerKnownInactive()) {
                    throw terminationFailure(false, false, true, 0L);
                }
                continue;
            }

            // Stop at end offset (exclusive) without granting additional credit.
            if (isAtOrBeyondPlannedEnd(qm.offset())) {
                finished = true;
                return RecordStatus.newStatusWithoutArrivalTime(false);
            }

            if (qm.skipMarker()) {
                // Order-preserving post-filter drop: advance observed and continue.
                advanceObserved(qm.offset());
                continue;
            }

            // Credit flow: notify that this message has been consumed.
            qm.context().processed();

            advanceObserved(qm.offset());

            // Skip messages before start offset
            if (qm.offset() < startOffset) {
                continue;
            }

            // De-dup on reconnection: skip already-emitted offsets
            if (qm.offset() <= lastEmittedOffset) {
                continue;
            }

            if (shouldSkipByTimestamp(qm.chunkTimestampMillis())) {
                continue;
            }

            currentRow = converter.convert(
                    qm.message(), stream, qm.offset(), qm.chunkTimestampMillis());
            lastEmittedOffset = qm.offset();
            recordsRead++;
            payloadBytesRead += MessageSizeEstimator.payloadBytes(qm.message());
            estimatedWireBytesRead += MessageSizeEstimator.estimatedWireBytes(qm.message());
            return RecordStatus.newStatusWithArrivalTimeMs(qm.chunkTimestampMillis());
        }
    }
}
