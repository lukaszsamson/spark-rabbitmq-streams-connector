package io.github.lukaszsamson.spark.rabbitmq;

import com.rabbitmq.stream.*;
import com.rabbitmq.stream.compression.Compression;
import org.apache.spark.sql.catalyst.InternalRow;
import org.apache.spark.sql.connector.metric.CustomTaskMetric;
import org.apache.spark.sql.connector.write.DataWriter;
import org.apache.spark.sql.connector.write.WriterCommitMessage;
import org.apache.spark.sql.types.StructType;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.time.Duration;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;

/**
 * Writes Spark rows to a RabbitMQ stream using the native Streams producer.
 *
 * <p>Lifecycle: {@code write()} for each record → {@code commit()} or
 * {@code abort()} → {@code close()}.
 *
 * <p>The producer is lazily initialized on the first {@link #write(InternalRow)}
 * call. Publisher confirms are tracked; if any send fails, subsequent writes
 * will throw immediately. {@link #commit()} waits for all outstanding confirms
 * with a configurable timeout.
 */
final class RabbitMQDataWriter implements DataWriter<InternalRow> {

    private static final Logger LOG = LoggerFactory.getLogger(RabbitMQDataWriter.class);
    private static final long DEFAULT_PUBLISHER_CONFIRM_TIMEOUT_MS = 30_000L;
    private static final long CLIENT_MIN_CONFIRM_TIMEOUT_MS = 1_000L;
    private static final int MAX_BROKER_REFERENCE_LENGTH = 255;
    // Per-task LRU bound for KEY-route cache. metadata::route is cheap and the cache
    // mostly dedupes within a single task; keep memory hygiene without surprising the
    // routing strategy.
    private static final int KEY_ROUTE_CACHE_MAX_ENTRIES = 10_000;

    private final ConnectorOptions options;
    private final int partitionId;
    private final long taskId;
    private final long epochId;
    private final String queryId;

    private final RowToMessageConverter converter;

    /** How often a rejected send or a failed connection attempt is retried while waiting. */
    private static final long RECOVERY_POLL_INTERVAL_MS = 200L;
    private static final long INIT_RETRY_INTERVAL_MS = 1_000L;

    // Set only around producer.send() on the task thread; lets the confirmation handler
    // tell a rejection made inside send() from a confirmation delivered later.
    private volatile Thread sendingThread;
    private int syncRejections;

    private boolean pooledEnvironment = false;
    private Environment environment;
    private Producer producer;

    // Confirm tracking
    private final AtomicReference<Throwable> sendError = new AtomicReference<>();
    private final AtomicLong outstandingConfirms = new AtomicLong(0);
    private final AtomicLong confirmationFailureCount = new AtomicLong(0);
    private final AtomicLong lastConfirmationFailureCode = new AtomicLong(-1L);
    private final Object confirmMonitor = new Object();
    private final AtomicBoolean closeCalled = new AtomicBoolean(false);
    private final AtomicReference<SendConfirmTracker> activeSendConfirmTracker =
            new AtomicReference<>();
    // All trackers with non-zero pending confirms. Producer-state CLOSED and
    // requested close iterate this set to reconcile outstanding sends as
    // errors; once reconciled, late confirmation callbacks must NOT
    // double-count failures.
    private final java.util.Set<SendConfirmTracker> activeSendConfirmTrackers =
            java.util.concurrent.ConcurrentHashMap.newKeySet();

    // Unified high-water mark for all publishing IDs (explicit and auto).
    // Value -1 means "before first ID, next valid is 0".
    // For streaming (epochId >= 0): always reset to -1 on init (fresh epoch).
    // For batch with named producer: set to getLastPublishingId() after init.
    // When dedup is disabled (no producer name): stays at -1, only updated by
    // explicit IDs for monotonicity validation.
    private long lastPublishingId = -1L;

    // True once a named producer has been built and dedup auto-IDs are active.
    private boolean dedupEnabled = false;

    // Metrics
    private long recordsWritten = 0;
    private long payloadBytesWritten = 0;
    private long estimatedWireBytesWritten = 0;
    private final AtomicLong writeLatencyMs = new AtomicLong(0);
    private final AtomicLong publishConfirms = new AtomicLong(0);
    private final AtomicLong publishErrors = new AtomicLong(0);

    RabbitMQDataWriter(ConnectorOptions options, StructType inputSchema,
                       int partitionId, long taskId, long epochId) {
        this(options, inputSchema, partitionId, taskId, epochId, null);
    }

    RabbitMQDataWriter(ConnectorOptions options, StructType inputSchema,
                       int partitionId, long taskId, long epochId, String queryId) {
        this.options = options;
        this.partitionId = partitionId;
        this.taskId = taskId;
        this.epochId = epochId;
        this.queryId = queryId;
        this.converter = new RowToMessageConverter(inputSchema);
    }

    @Override
    public void write(InternalRow record) throws IOException {
        try {
            // Check for prior send errors
            Throwable error = sendError.get();
            if (error != null) {
                throw new IOException(
                        "Previous send failed on partition " + partitionId + confirmationFailureSummary(),
                        error);
            }

            // Lazy initialization
            if (producer == null) {
                initProducer();
            }

            // Validate stream column in single-stream mode
            if (options.isStreamMode()) {
                String rowStream = converter.getStream(record);
                if (rowStream != null && !rowStream.equals(options.getStream())) {
                    throw new IOException(
                            "Row targets stream '" + rowStream + "' but connector is configured for " +
                                    "stream '" + options.getStream() + "'. In stream mode, all rows " +
                                    "must target the configured stream.");
                }
            }

            // Build message, with explicit per-row publishing_id override when present.
            MessageBuilder builder = producer.messageBuilder();
            Long explicitPublishingId = converter.getPublishingId(record);
            if (explicitPublishingId != null) {
                if (explicitPublishingId < 0) {
                    throw new IOException(
                            "Column 'publishing_id' must be >= 0, got: " + explicitPublishingId);
                }
                if (explicitPublishingId <= lastPublishingId) {
                    throw new IOException(
                            "Column 'publishing_id' must be strictly monotonically increasing per " +
                                    "writer. Expected > " + lastPublishingId +
                                    ", got: " + explicitPublishingId);
                }
                builder.publishingId(explicitPublishingId);
                lastPublishingId = explicitPublishingId;
            } else if (dedupEnabled) {
                if (lastPublishingId == Long.MAX_VALUE) {
                    throw new IOException("Publishing ID space exhausted (reached Long.MAX_VALUE)");
                }
                lastPublishingId++;
                builder.publishingId(lastPublishingId);
            }
            Message message = converter.convert(record, builder);

            // Validate routing key for superstream hash/key strategies
            if (options.isSuperStreamMode()
                    && options.getRoutingStrategy() != RoutingStrategyType.CUSTOM) {
                String rk = extractRoutingKey(message);
                if (rk == null || rk.isEmpty()) {
                    throw new IOException(missingRoutingKeyErrorMessage());
                }
            }

            sendWithRecoveryWait(message);

            // Track metrics
            recordsWritten++;
            payloadBytesWritten += MessageSizeEstimator.payloadBytes(message);
            estimatedWireBytesWritten += MessageSizeEstimator.estimatedWireBytes(message);
        } catch (IOException e) {
            cleanupAfterWriteFailure(e);
            throw e;
        } catch (RuntimeException e) {
            cleanupAfterWriteFailure(e);
            throw e;
        }
    }

    /**
     * Sends one message. A producer whose connection is recovering rejects the send on the
     * calling thread ({@code CODE_PRODUCER_NOT_AVAILABLE}) instead of queueing it; the same
     * message is then re-sent, in order and with the same publishing ID, until the producer
     * accepts it or {@code recoveryWaitTimeoutMs} runs out.
     */
    private void sendWithRecoveryWait(Message message) throws IOException {
        long sendStartNanos = System.nanoTime();
        long recoveryWaitMs = options.getRecoveryWaitTimeoutMs();
        long deadlineNanos = 0L;
        boolean waiting = false;
        while (true) {
            // Track at least one outstanding confirm; superstream routing can fan a
            // logical row out to multiple partition streams.
            SendConfirmTracker sendConfirmTracker = new SendConfirmTracker();
            activeSendConfirmTrackers.add(sendConfirmTracker);
            outstandingConfirms.incrementAndGet();

            syncRejections = 0;
            try {
                activeSendConfirmTracker.set(sendConfirmTracker);
                sendingThread = recoveryWaitMs > 0 ? Thread.currentThread() : null;
                producer.send(message, confirmationStatus -> {
                    if (confirmationStatus.getCode() == Constants.CODE_PRODUCER_NOT_AVAILABLE
                            && Thread.currentThread() == sendingThread) {
                        // Rejected inside send(): nothing left the client. Decided below.
                        syncRejections++;
                        return;
                    }
                    onConfirmation(sendConfirmTracker, confirmationStatus.isConfirmed(),
                            confirmationStatus.getCode(), sendStartNanos);
                });
            } catch (Exception e) {
                sendConfirmTracker.reconcilePendingAsErrors();
                throw new IOException("Failed to send message on partition " + partitionId, e);
            } finally {
                sendingThread = null;
                activeSendConfirmTracker.compareAndSet(sendConfirmTracker, null);
            }

            int rejected = syncRejections;
            if (rejected == 0) {
                if (waiting) {
                    LOG.info("Producer for partition {} accepted sends again after {} ms",
                            partitionId,
                            TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - sendStartNanos));
                }
                return;
            }
            long nowNanos = System.nanoTime();
            if (!waiting) {
                waiting = true;
                deadlineNanos = nowNanos + TimeUnit.MILLISECONDS.toNanos(recoveryWaitMs);
                LOG.warn("Producer for partition {} is not available; waiting up to {} ms for it "
                        + "to recover before failing the task", partitionId, recoveryWaitMs);
            }
            // Re-send only when every route was rejected: with a superstream fan-out a
            // partial rejection means some copies are already on their way, and sending
            // the row again would duplicate them.
            boolean nothingSent = rejected == sendConfirmTracker.expectedConfirms();
            if (!nothingSent || nowNanos - deadlineNanos >= 0 || sendError.get() != null) {
                for (int i = 0; i < rejected; i++) {
                    onConfirmation(sendConfirmTracker, false,
                            Constants.CODE_PRODUCER_NOT_AVAILABLE, sendStartNanos);
                }
                if (!nothingSent) {
                    return; // surfaced by the next write() or by commit(), as before
                }
                throw new IOException("Producer for partition " + partitionId
                        + " did not recover within " + ConnectorOptions.RECOVERY_WAIT_TIMEOUT_MS
                        + "=" + recoveryWaitMs + " ms" + confirmationFailureSummary(),
                        sendError.get());
            }
            sendConfirmTracker.discardPending();
            try {
                Thread.sleep(Math.max(1L, Math.min(RECOVERY_POLL_INTERVAL_MS,
                        TimeUnit.NANOSECONDS.toMillis(deadlineNanos - nowNanos))));
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new IOException("Interrupted waiting for producer recovery on partition "
                        + partitionId, e);
            }
        }
    }

    private void onConfirmation(SendConfirmTracker sendConfirmTracker, boolean confirmed,
                                short code, long sendStartNanos) {
        long elapsedMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - sendStartNanos);
        writeLatencyMs.addAndGet(Math.max(0L, elapsedMs));
        if (sendConfirmTracker.reconcileConfirmation()) {
            if (!confirmed) {
                confirmationFailureCount.incrementAndGet();
                lastConfirmationFailureCode.set(code);
                publishErrors.incrementAndGet();
                sendError.compareAndSet(null,
                        new IOException("Message confirmation failed with code " + code +
                                " on partition " + partitionId));
            } else {
                publishConfirms.incrementAndGet();
            }
        } else if (!confirmed) {
            // Late negative confirmation arriving after the tracker was
            // already reconciled by close/CLOSED-state path. The
            // failure was already counted at reconciliation time;
            // log only to avoid double-counting metrics or sendError.
            LOG.debug("Late negative confirmation on partition {} after " +
                            "tracker reconciliation (code {}); not double-counting",
                    partitionId, code);
        }
        synchronized (confirmMonitor) {
            long remaining = outstandingConfirms.get();
            if (remaining == 0 || sendError.get() != null) {
                confirmMonitor.notifyAll();
            }
        }
    }

    @Override
    public WriterCommitMessage commit() throws IOException {
        // Wait for all outstanding confirms
        if (outstandingConfirms.get() > 0) {
            long timeoutMs = effectivePublisherConfirmTimeoutMs();
            synchronized (confirmMonitor) {
                if (timeoutMs == 0) {
                    while (outstandingConfirms.get() > 0) {
                        Throwable error = sendError.get();
                        if (error != null) {
                            throw new IOException(
                                    "One or more messages failed confirmation on partition "
                                            + partitionId + confirmationFailureSummary(), error);
                        }
                        try {
                            confirmMonitor.wait();
                        } catch (InterruptedException e) {
                            Thread.currentThread().interrupt();
                            throw new IOException("Interrupted waiting for publisher confirms", e);
                        }
                    }
                } else {
                    long deadlineNanos = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(timeoutMs);
                    while (outstandingConfirms.get() > 0) {
                        Throwable error = sendError.get();
                        if (error != null) {
                            throw new IOException(
                                    "One or more messages failed confirmation on partition "
                                            + partitionId + confirmationFailureSummary(), error);
                        }
                        long remainingNanos = deadlineNanos - System.nanoTime();
                        if (remainingNanos <= 0) {
                            throw new IOException(
                                    "Timed out waiting for publisher confirms on partition " +
                                            partitionId + ". Outstanding: " + outstandingConfirms.get() +
                                            ", timeout: " + timeoutMs + "ms");
                        }
                        try {
                            TimeUnit.NANOSECONDS.timedWait(confirmMonitor, remainingNanos);
                        } catch (InterruptedException e) {
                            Thread.currentThread().interrupt();
                            throw new IOException("Interrupted waiting for publisher confirms", e);
                        }
                    }
                }
            }
        }

        // Check for send errors
        Throwable error = sendError.get();
        if (error != null) {
            throw new IOException(
                    "One or more messages failed confirmation on partition " + partitionId +
                            confirmationFailureSummary(), error);
        }

        // Snapshot final metrics AFTER the confirm wait drains so the commit
        // message reflects the post-commit state. Spark task-level
        // currentMetricsValues() is sampled before commit() returns and is a
        // pre-commit best-effort view.
        long finalConfirms = publishConfirms.get();
        long finalErrors = publishErrors.get();
        long finalLatencyMs = writeLatencyMs.get();
        long finalFailureCount = confirmationFailureCount.get();
        long finalLastFailureCode = lastConfirmationFailureCode.get();

        LOG.info("Committed partition {} (task {}): {} records, {} bytes, " +
                        "{} confirms, {} errors, {} ms latency",
                partitionId, taskId, recordsWritten, payloadBytesWritten,
                finalConfirms, finalErrors, finalLatencyMs);

        return new RabbitMQWriterCommitMessage(
                partitionId, taskId, recordsWritten, payloadBytesWritten,
                estimatedWireBytesWritten, finalConfirms, finalErrors,
                finalLatencyMs, finalFailureCount, finalLastFailureCode);
    }

    @Override
    public void abort() throws IOException {
        LOG.warn("Aborting writer for partition {} (task {}): {} records written before abort",
                partitionId, taskId, recordsWritten);
        // Close resources; unconfirmed messages may be lost
        close();
    }

    @Override
    public void close() throws IOException {
        if (!closeCalled.compareAndSet(false, true)) {
            return;
        }
        try {
            if (producer != null) {
                producer.close();
                producer = null;
            }
        } catch (Exception e) {
            LOG.warn("Error closing producer for partition {}", partitionId, e);
        } finally {
            reconcileRequestedCloseOutstandingConfirms();
        }
        if (pooledEnvironment) {
            EnvironmentPool.getInstance().release(options);
            pooledEnvironment = false;
            environment = null;
        } else {
            try {
                if (environment != null) {
                    environment.close();
                    environment = null;
                }
            } catch (Exception e) {
                LOG.warn("Error closing environment for partition {}", partitionId, e);
            }
        }
    }

    @Override
    public CustomTaskMetric[] currentMetricsValues() {
        return new CustomTaskMetric[]{
                RabbitMQSinkMetrics.taskMetric(RabbitMQSinkMetrics.RECORDS_WRITTEN, recordsWritten),
                RabbitMQSinkMetrics.taskMetric(
                        RabbitMQSinkMetrics.PAYLOAD_BYTES_WRITTEN, payloadBytesWritten),
                RabbitMQSinkMetrics.taskMetric(
                        RabbitMQSinkMetrics.ESTIMATED_WIRE_BYTES_WRITTEN, estimatedWireBytesWritten),
                RabbitMQSinkMetrics.taskMetric(RabbitMQSinkMetrics.WRITE_LATENCY_MS,
                        writeLatencyMs.get()),
                RabbitMQSinkMetrics.taskMetric(RabbitMQSinkMetrics.PUBLISH_CONFIRMS,
                        publishConfirms.get()),
                RabbitMQSinkMetrics.taskMetric(RabbitMQSinkMetrics.PUBLISH_ERRORS,
                        publishErrors.get()),
        };
    }

    // ---- Producer initialization ----

    /**
     * Opens the producer. When the broker cannot be reached (a task that starts during an
     * outage) the attempt is repeated within the same {@code recoveryWaitTimeoutMs} budget
     * that a rejected send gets; any other failure is final.
     */
    private void initProducer() throws IOException {
        if (epochId >= 0) {
            try {
                RabbitMQWrite.validateStreamingDedupSpeculationCompatibility(options);
            } catch (IllegalStateException e) {
                throw new IOException(e.getMessage(), e);
            }
        }
        long recoveryWaitMs = options.getRecoveryWaitTimeoutMs();
        long startNanos = System.nanoTime();
        long deadlineNanos = startNanos + TimeUnit.MILLISECONDS.toNanos(recoveryWaitMs);
        boolean waiting = false;
        while (true) {
            try {
                initProducerOnce();
                if (waiting) {
                    LOG.info("Producer for partition {} connected after {} ms", partitionId,
                            TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startNanos));
                }
                return;
            } catch (IOException | RuntimeException e) {
                long remainingNanos = deadlineNanos - System.nanoTime();
                if (recoveryWaitMs <= 0 || remainingNanos <= 0 || !isBrokerUnreachable(e)) {
                    if (waiting) {
                        e.addSuppressed(new IOException("Broker still unreachable after "
                                + ConnectorOptions.RECOVERY_WAIT_TIMEOUT_MS + "=" + recoveryWaitMs
                                + " ms"));
                    }
                    throw e;
                }
                if (!waiting) {
                    waiting = true;
                    LOG.warn("Broker unreachable while opening the producer for partition {}; "
                                    + "retrying for up to {} ms: {}",
                            partitionId, recoveryWaitMs, e.toString());
                }
                try {
                    Thread.sleep(Math.max(1L, Math.min(INIT_RETRY_INTERVAL_MS,
                            TimeUnit.NANOSECONDS.toMillis(remainingNanos))));
                } catch (InterruptedException interrupted) {
                    Thread.currentThread().interrupt();
                    throw new IOException("Interrupted waiting for the broker on partition "
                            + partitionId, interrupted);
                }
            }
        }
    }

    /**
     * True when the failure says the broker could not be reached or is not ready yet, as
     * opposed to a rejection that waiting cannot fix (missing stream, bad credentials,
     * TLS or option errors).
     */
    static boolean isBrokerUnreachable(Throwable failure) {
        boolean unreachable = false;
        Throwable current = failure;
        for (int depth = 0; current != null && depth < 32; depth++, current = current.getCause()) {
            if (current instanceof com.rabbitmq.stream.StreamDoesNotExistException
                    || current instanceof com.rabbitmq.stream.AuthenticationFailureException
                    || current instanceof javax.net.ssl.SSLException
                    || current instanceof java.security.GeneralSecurityException
                    || current instanceof IllegalArgumentException) {
                return false;
            }
            if (current instanceof com.rabbitmq.stream.StreamException streamException) {
                short code = streamException.getCode();
                if (code == Constants.RESPONSE_CODE_STREAM_NOT_AVAILABLE) {
                    unreachable = true;
                } else if (code > 0 && code != Constants.RESPONSE_CODE_OK) {
                    return false; // the broker answered, and said no
                }
            }
            if (current instanceof com.rabbitmq.stream.StreamNotAvailableException
                    || current instanceof java.net.ConnectException
                    || current instanceof java.net.SocketException
                    || current instanceof java.net.UnknownHostException
                    || current instanceof java.nio.channels.ClosedChannelException
                    || current instanceof java.util.concurrent.TimeoutException
                    || current.getClass().getSimpleName().equals("LocatorNotAvailableException")
                    || current.getClass().getSimpleName().equals("TimeoutStreamException")
                    || current.getClass().getSimpleName().equals("ConnectionStreamException")) {
                unreachable = true;
            }
        }
        return unreachable;
    }

    private void initProducerOnce() throws IOException {
        String derivedName = null;
        try {
            environment = EnvironmentPool.getInstance().acquire(options);
            pooledEnvironment = true;
            ProducerBuilder builder;
            if (options.isSuperStreamMode()) {
                builder = buildSuperStreamProducer();
            } else {
                builder = environment.producerBuilder().stream(options.getStream());
            }

            // Producer name for deduplication
            derivedName = deriveProducerName();
            if (derivedName != null) {
                builder.name(derivedName);
            }

            // Sub-entry batching and compression
            if (options.getSubEntrySize() != null && options.getSubEntrySize() > 1) {
                builder.subEntrySize(options.getSubEntrySize());
                builder.compression(toStreamCompression(options.getCompression()));
            }

            // Batch settings
            if (options.getBatchPublishingDelayMs() != null) {
                builder.batchPublishingDelay(
                        Duration.ofMillis(options.getBatchPublishingDelayMs()));
            }

            // Flow control
            if (options.getMaxInFlight() != null) {
                builder.maxUnconfirmedMessages(options.getMaxInFlight());
            }
            if (options.getPublisherConfirmTimeoutMs() != null) {
                long configuredMs = options.getPublisherConfirmTimeoutMs();
                long effectiveMs = effectivePublisherConfirmTimeoutMs();
                if (configuredMs > 0 && configuredMs < CLIENT_MIN_CONFIRM_TIMEOUT_MS) {
                    LOG.warn("publisherConfirmTimeoutMs={}ms is below client minimum; using {}ms for producer confirm timeout",
                            configuredMs, effectiveMs);
                }
                builder.confirmTimeout(Duration.ofMillis(effectiveMs));
            }
            builder.enqueueTimeout(Duration.ofMillis(options.getEnqueueTimeoutMs()));
            if (options.getRetryOnRecovery() != null) {
                builder.retryOnRecovery(options.getRetryOnRecovery());
            }
            if (options.getDynamicBatch() != null) {
                builder.dynamicBatch(options.getDynamicBatch());
            }

            // State listener for RECOVERING/CLOSED transitions
            builder.listeners(context -> {
                Resource.State from = context.previousState();
                Resource.State to = context.currentState();
                if (to == Resource.State.RECOVERING) {
                    LOG.warn("Producer for partition {} is recovering ({}->{})",
                            partitionId, from, to);
                } else if (to == Resource.State.CLOSED) {
                    long unreconciled = reconcileAllTrackersPendingAsErrors();
                    if (closeCalled.get()) {
                        if (unreconciled > 0) {
                            LOG.debug("Producer for partition {} closed after requested close " +
                                            "with {} unreconciled confirms ({}->{})",
                                    partitionId, unreconciled, from, to);
                            sendError.compareAndSet(null,
                                    new IOException("Producer closed with " + unreconciled +
                                            " unconfirmed messages on partition " + partitionId));
                            synchronized (confirmMonitor) {
                                confirmMonitor.notifyAll();
                            }
                        } else {
                            LOG.debug("Producer for partition {} closed after requested close ({}->{})",
                                    partitionId, from, to);
                        }
                    } else {
                        LOG.warn("Producer for partition {} has closed ({}->{})",
                                partitionId, from, to);
                        if (unreconciled > 0) {
                            LOG.warn("Producer for partition {} closed with {} unreconciled confirms",
                                    partitionId, unreconciled);
                        }
                        sendError.compareAndSet(null,
                                new IOException("Producer closed unexpectedly on partition " + partitionId));
                        synchronized (confirmMonitor) {
                            confirmMonitor.notifyAll();
                        }
                    }
                } else {
                    LOG.debug("Producer for partition {} state change: {}->{}",
                            partitionId, from, to);
                }
            });

            // Filter value extraction
            ConnectorFilterValueExtractor filterValueExtractor = createFilterValueExtractor(options);
            if (filterValueExtractor != null) {
                builder.filterValue(message -> filterValueExtractor.extract(toMessageView(message)));
            }

            producer = builder.build();

            // Initialize dedup publishing ID
            if (derivedName != null) {
                long lastId = producer.getLastPublishingId();
                if (epochId >= 0) {
                    // Streaming: always start fresh at the epoch boundary.
                    lastPublishingId = -1L;
                } else {
                    if (lastId == Long.MAX_VALUE) {
                        throw new IllegalStateException(
                                "Producer '" + derivedName + "' has exhausted publishing ID space");
                    }
                    // Stream protocol returns 0 for both "no prior publishes" and
                    // "last published id was 0" — indistinguishable. Treat 0 as "fresh"
                    // so an explicit publishing_id=0 is admitted on a new sequence.
                    // If the prior session actually had used id 0, broker-side
                    // deduplication will suppress the resend (likely silently — the
                    // producer may still observe a positive confirmation but the
                    // message will not be stored), preserving exactly-once intent.
                    lastPublishingId = (lastId == 0L) ? -1L : lastId;
                }
                dedupEnabled = true;
                LOG.info("Dedup enabled for partition {} with producer '{}', starting publishingId={}",
                        partitionId, derivedName, lastPublishingId + 1);
            }

            LOG.info("Initialized producer for partition {} (task {}, epoch {})",
                    partitionId, taskId, epochId);
        } catch (Exception e) {
            cleanupAfterInitFailure();
            throw new IOException("Failed to initialize producer for partition " + partitionId +
                    " (task " + taskId + ", epoch " + epochId + ")", e);
        }
    }

    private void cleanupAfterWriteFailure(Throwable originalFailure) {
        try {
            close();
        } catch (IOException closeError) {
            originalFailure.addSuppressed(closeError);
        }
    }

    private void cleanupAfterInitFailure() {
        try {
            if (producer != null) {
                producer.close();
            }
        } catch (Exception closeError) {
            LOG.warn("Error closing producer after init failure for partition {}", partitionId,
                    closeError);
        } finally {
            producer = null;
        }

        if (pooledEnvironment) {
            EnvironmentPool.getInstance().release(options);
            pooledEnvironment = false;
            environment = null;
        } else if (environment != null) {
            try {
                environment.close();
            } catch (Exception closeError) {
                LOG.warn("Error closing environment after init failure for partition {}",
                        partitionId, closeError);
            } finally {
                environment = null;
            }
        }
        dedupEnabled = false;
        lastPublishingId = -1L;
    }

    private long effectivePublisherConfirmTimeoutMs() {
        Long configuredMs = options.getPublisherConfirmTimeoutMs();
        if (configuredMs == null) {
            return DEFAULT_PUBLISHER_CONFIRM_TIMEOUT_MS;
        }
        if (configuredMs == 0) {
            return 0;
        }
        return Math.max(configuredMs, CLIENT_MIN_CONFIRM_TIMEOUT_MS);
    }

    private ProducerBuilder buildSuperStreamProducer() {
        ProducerBuilder builder = environment.producerBuilder()
                .superStream(options.getSuperStream());

        // Set up routing
        ProducerBuilder.RoutingConfiguration routing = builder.routing(message -> {
            String routingKey = extractRoutingKey(message);
            if (routingKey != null && !routingKey.isEmpty()) {
                return routingKey;
            }
            if (options.getRoutingStrategy() == RoutingStrategyType.CUSTOM) {
                return "";
            }
            throw new IllegalStateException(missingRoutingKeyErrorMessage());
        });

        switch (options.getRoutingStrategy()) {
            case HASH -> {
                String hashFunctionClass = options.getHashFunctionClass();
                if (hashFunctionClass != null && !hashFunctionClass.isEmpty()) {
                    ConnectorHashFunction hashFunction = ExtensionLoader.load(
                            hashFunctionClass,
                            ConnectorHashFunction.class,
                            ConnectorOptions.HASH_FUNCTION_CLASS);
                    routing.hash(hashFunction::hash).producerBuilder();
                } else {
                    routing.hash().producerBuilder();
                }
            }
            case KEY -> {
                Map<String, java.util.List<String>> routesByKey =
                        java.util.Collections.synchronizedMap(
                                new java.util.LinkedHashMap<>(256, 0.75f, true) {
                                    @Override
                                    protected boolean removeEldestEntry(
                                            Map.Entry<String, java.util.List<String>> eldest) {
                                        return size() > KEY_ROUTE_CACHE_MAX_ENTRIES;
                                    }
                                });
                routing.strategy((message, metadata) -> {
                    String routingKey = extractRoutingKey(message);
                    if (routingKey == null || routingKey.isEmpty()) {
                        throw new IllegalStateException(missingRoutingKeyErrorMessage());
                    }
                    java.util.List<String> routes = routesByKey.computeIfAbsent(
                            routingKey, metadata::route);
                    addExpectedConfirms(routes.size());
                    return routes;
                }).producerBuilder();
            }
            case CUSTOM -> {
                ConnectorRoutingStrategy customStrategy = ExtensionLoader.load(
                        options.getPartitionerClass(),
                        ConnectorRoutingStrategy.class,
                        ConnectorOptions.PARTITIONER_CLASS);
                routing.strategy((message, metadata) -> {
                    ConnectorMessageView messageView = toMessageView(message);
                    java.util.List<String> routes = customStrategy.route(
                            messageView,
                            new ConnectorRoutingMetadataView(metadata));
                    addExpectedConfirms(routes.size());
                    return routes;
                }).producerBuilder();
            }
        }

        return builder;
    }

    private void addExpectedConfirms(int expectedConfirmCount) {
        SendConfirmTracker sendConfirmTracker = activeSendConfirmTracker.get();
        if (sendConfirmTracker != null && expectedConfirmCount > 1) {
            long additionalConfirms = expectedConfirmCount - 1L;
            if (sendConfirmTracker.tryAddExpectedConfirms(additionalConfirms)) {
                outstandingConfirms.addAndGet(additionalConfirms);
            }
        }
    }

    /**
     * Iterate every active SendConfirmTracker, draining each tracker's pending
     * confirms as errors and decrementing {@link #outstandingConfirms}.
     * Idempotent: trackers already reconciled report 0 pending.
     */
    private long reconcileAllTrackersPendingAsErrors() {
        long total = 0;
        for (SendConfirmTracker tracker : activeSendConfirmTrackers) {
            total += tracker.reconcilePendingAsErrors();
        }
        return total;
    }

    private void reconcileRequestedCloseOutstandingConfirms() {
        long unreconciled = reconcileAllTrackersPendingAsErrors();
        if (unreconciled > 0) {
            LOG.debug("Producer for partition {} requested close reconciled {} outstanding confirms as errors",
                    partitionId, unreconciled);
            sendError.compareAndSet(null,
                    new IOException("Producer closed with " + unreconciled +
                            " unconfirmed messages on partition " + partitionId));
            synchronized (confirmMonitor) {
                confirmMonitor.notifyAll();
            }
        }
    }

    private boolean reconcileOutstandingConfirm() {
        while (true) {
            long current = outstandingConfirms.get();
            if (current <= 0) {
                return false;
            }
            if (outstandingConfirms.compareAndSet(current, current - 1)) {
                return true;
            }
        }
    }

    private long reconcileOutstandingConfirmsAsErrors() {
        return reconcileOutstandingConfirmsAsErrors(Long.MAX_VALUE);
    }

    private long reconcileOutstandingConfirmsAsErrors(long maxCount) {
        if (maxCount <= 0) {
            return 0;
        }
        while (true) {
            long current = outstandingConfirms.get();
            if (current <= 0) {
                return 0;
            }
            long unreconciled = Math.min(current, maxCount);
            if (outstandingConfirms.compareAndSet(current, current - unreconciled)) {
                publishErrors.addAndGet(unreconciled);
                return unreconciled;
            }
        }
    }

    private final class SendConfirmTracker {
        private final AtomicLong pendingConfirms = new AtomicLong(1);
        private final AtomicLong expectedConfirms = new AtomicLong(1);

        long expectedConfirms() {
            return expectedConfirms.get();
        }

        /** Forget a send that never left the client: no confirm will come, no error either. */
        void discardPending() {
            long pending = pendingConfirms.getAndSet(0);
            activeSendConfirmTrackers.remove(this);
            if (pending > 0) {
                outstandingConfirms.accumulateAndGet(pending, (cur, p) -> Math.max(0L, cur - p));
            }
        }

        boolean tryAddExpectedConfirms(long additionalConfirms) {
            while (true) {
                long current = pendingConfirms.get();
                if (current <= 0) {
                    // Already reconciled by close/CLOSED path; do not resurrect.
                    return false;
                }
                if (pendingConfirms.compareAndSet(current, current + additionalConfirms)) {
                    expectedConfirms.addAndGet(additionalConfirms);
                    return true;
                }
            }
        }

        boolean reconcileConfirmation() {
            if (!claimPendingConfirm()) {
                return false;
            }
            if (pendingConfirms.get() == 0) {
                activeSendConfirmTrackers.remove(this);
            }
            return reconcileOutstandingConfirm();
        }

        long reconcilePendingAsErrors() {
            long pending = pendingConfirms.getAndSet(0);
            activeSendConfirmTrackers.remove(this);
            return reconcileOutstandingConfirmsAsErrors(pending);
        }

        private boolean claimPendingConfirm() {
            while (true) {
                long current = pendingConfirms.get();
                if (current <= 0) {
                    return false;
                }
                if (pendingConfirms.compareAndSet(current, current - 1)) {
                    return true;
                }
            }
        }
    }

    /**
     * Derive the producer name for deduplication.
     *
     * <p>Uses a query- and epoch-scoped producer identity for streaming retries and a
     * task-scoped identity for batch writes.
     *
     * @return the derived name, or null if dedup is not enabled
     */
    private String deriveProducerName() {
        String baseName = options.getProducerName();
        if (baseName == null || baseName.isBlank()) {
            return null;
        }
        String derivedName;
        if (epochId >= 0) {
            String queryScope = sanitizeProducerToken(queryId);
            if (queryScope == null) {
                throw new IllegalStateException(
                        "Streaming deduplication with 'producerName' requires a non-blank Spark " +
                                "queryId. The derived producer name would otherwise collide " +
                                "across concurrent queries on the same partition.");
            }
            derivedName = baseName + "-q" + queryScope + "-p" + partitionId + "-e" + epochId;
        } else {
            // Batch writes may run concurrent task attempts for one partition; include taskId
            // to avoid producer-name collisions (RabbitMQ permits only one live producer/name).
            derivedName = baseName + "-p" + partitionId + "-t" + taskId;
        }
        if (derivedName.length() > MAX_BROKER_REFERENCE_LENGTH) {
            throw new IllegalArgumentException(
                    "Derived producer reference must be shorter than 256 characters, got: "
                            + derivedName.length());
        }
        return derivedName;
    }

    private static String sanitizeProducerToken(String token) {
        if (token == null || token.isBlank()) {
            return null;
        }
        StringBuilder sanitized = new StringBuilder(token.length());
        for (int i = 0; i < token.length(); i++) {
            char c = token.charAt(i);
            if (Character.isLetterOrDigit(c) || c == '-' || c == '_') {
                sanitized.append(c);
            } else {
                sanitized.append('_');
            }
        }
        return sanitized.toString();
    }

    /**
     * Extract routing key from a built message using the same lookup order
     * as the superstream routing function: application_properties["routing_key"],
     * then properties.subject.
     */
    private static String extractRoutingKey(Message message) {
        var appProps = message.getApplicationProperties();
        if (appProps != null) {
            Object rk = appProps.get("routing_key");
            if (rk != null) {
                return MessageViewCoercion.coerceValueToString(rk);
            }
        }
        if (message.getProperties() != null && message.getProperties().getSubject() != null) {
            return message.getProperties().getSubject();
        }
        return null;
    }

    private String confirmationFailureSummary() {
        long failureCount = confirmationFailureCount.get();
        if (failureCount <= 0) {
            return "";
        }
        long lastCode = lastConfirmationFailureCode.get();
        if (lastCode >= 0) {
            return " (confirmation failures=" + failureCount + ", lastCode=" + lastCode + ")";
        }
        return " (confirmation failures=" + failureCount + ")";
    }

    private String missingRoutingKeyErrorMessage() {
        return "Routing key is required for superstream with " +
                options.getRoutingStrategy() + " routing strategy. " +
                "Provide a 'routing_key' column, set 'routing_key' in " +
                "'application_properties', or set 'subject' in 'properties'.";
    }

    private record ConnectorRoutingMetadataView(
            com.rabbitmq.stream.RoutingStrategy.Metadata delegate)
            implements ConnectorRoutingStrategy.Metadata {
        @Override
        public java.util.List<String> partitions() {
            return delegate.partitions();
        }

        @Override
        public java.util.List<String> route(String routingKey) {
            return delegate.route(routingKey);
        }
    }

    private static ConnectorFilterValueExtractor createFilterValueExtractor(
            ConnectorOptions options) {
        String className = options.getFilterValueExtractorClass();
        if (className != null && !className.isEmpty()) {
            return ExtensionLoader.load(className, ConnectorFilterValueExtractor.class,
                    ConnectorOptions.FILTER_VALUE_EXTRACTOR_CLASS);
        }
        String path = options.getFilterValuePath();
        if (path != null && !path.isEmpty()) {
            return message -> message.valueAtPath(path);
        }
        return null;
    }

    private static ConnectorMessageView toMessageView(Message message) {
        return MessageViewCoercion.toMessageView(message);
    }

    private static Map<String, String> coerceMapToStrings(Map<String, Object> source) {
        return MessageViewCoercion.coerceMapToStrings(source);
    }

    private static Map<String, String> coercePropertiesToStrings(Properties properties) {
        return MessageViewCoercion.coercePropertiesToStrings(properties);
    }

    private static String coerceIdToString(Object id) {
        return MessageViewCoercion.coerceIdToString(id);
    }

    private static void putIfNotNull(Map<String, String> target, String key, String value) {
        MessageViewCoercion.putIfNotNull(target, key, value);
    }

    private static Compression toStreamCompression(CompressionType type) {
        return switch (type) {
            case NONE -> Compression.NONE;
            case GZIP -> Compression.GZIP;
            case SNAPPY -> Compression.SNAPPY;
            case LZ4 -> Compression.LZ4;
            case ZSTD -> Compression.ZSTD;
        };
    }
}
