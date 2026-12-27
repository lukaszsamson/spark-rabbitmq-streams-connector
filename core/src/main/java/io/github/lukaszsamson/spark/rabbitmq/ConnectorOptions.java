package io.github.lukaszsamson.spark.rabbitmq;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.Serializable;
import java.util.*;
import java.util.stream.Collectors;

/**
 * Parsed and validated configuration for the RabbitMQ Streams Spark connector.
 *
 * <p>Constructed from the raw option map provided by Spark. Call
 * {@link #validateCommon()} at {@code TableProvider.getTable()} time,
 * {@link #validateForSource()} at {@code ScanBuilder} construction, and
 * {@link #validateForSink()} at {@code WriteBuilder} construction.
 */
public final class ConnectorOptions implements Serializable {
    private static final long serialVersionUID = 1L;
    private static final Logger LOG = LoggerFactory.getLogger(ConnectorOptions.class);
    static final int MAX_BROKER_REFERENCE_LENGTH = 255;

    // ---- Option key constants ----

    // Common
    public static final String ENDPOINTS = "endpoints";
    public static final String URIS = "uris";
    public static final String USERNAME = "username";
    public static final String PASSWORD = "password";
    public static final String VHOST = "vhost";
    public static final String TLS = "tls";
    public static final String TLS_TRUSTSTORE = "tls.truststore";
    public static final String TLS_TRUSTSTORE_PASSWORD = "tls.truststorePassword";
    public static final String TLS_KEYSTORE = "tls.keystore";
    public static final String TLS_KEYSTORE_PASSWORD = "tls.keystorePassword";
    public static final String TLS_TRUST_ALL = "tls.trustAll";
    public static final String STREAM = "stream";
    public static final String SUPERSTREAM = "superstream";
    public static final String CONSUMER_NAME = "consumerName";
    public static final String METADATA_FIELDS = "metadataFields";
    public static final String FAIL_ON_DATA_LOSS = "failOnDataLoss";
    public static final String ADDRESS_RESOLVER_CLASS = "addressResolverClass";
    public static final String OBSERVATION_COLLECTOR_CLASS = "observationCollectorClass";
    public static final String OBSERVATION_REGISTRY_PROVIDER_CLASS =
            "observationRegistryProviderClass";
    public static final String LAZY_INITIALIZATION = "lazyInitialization";
    public static final String SCHEDULED_EXECUTOR_SERVICE = "scheduledExecutorService";
    public static final String NETTY_EVENT_LOOP_GROUP = "netty.eventLoopGroup";
    public static final String NETTY_BYTE_BUF_ALLOCATOR = "netty.byteBufAllocator";
    public static final String NETTY_CHANNEL_CUSTOMIZER = "netty.channelCustomizer";
    public static final String NETTY_BOOTSTRAP_CUSTOMIZER = "netty.bootstrapCustomizer";
    public static final String ENVIRONMENT_ID = "environmentId";
    public static final String RPC_TIMEOUT_MS = "rpcTimeoutMs";
    public static final String REQUESTED_HEARTBEAT_SECONDS = "requestedHeartbeatSeconds";
    public static final String FORCE_REPLICA_FOR_CONSUMERS = "forceReplicaForConsumers";
    public static final String FORCE_LEADER_FOR_PRODUCERS = "forceLeaderForProducers";
    public static final String LOCATOR_CONNECTION_COUNT = "locatorConnectionCount";
    public static final String RECOVERY_BACK_OFF_DELAY_POLICY = "recoveryBackOffDelayPolicy";
    public static final String TOPOLOGY_UPDATE_BACK_OFF_DELAY_POLICY =
            "topologyUpdateBackOffDelayPolicy";
    public static final String MAX_PRODUCERS_BY_CONNECTION = "maxProducersByConnection";
    public static final String MAX_CONSUMERS_BY_CONNECTION = "maxConsumersByConnection";
    public static final String MAX_TRACKING_CONSUMERS_BY_CONNECTION =
            "maxTrackingConsumersByConnection";

    // Source
    public static final String STARTING_OFFSETS = "startingOffsets";
    public static final String STARTING_OFFSET = "startingOffset";
    public static final String STARTING_TIMESTAMP = "startingTimestamp";
    public static final String STARTING_OFFSETS_BY_TIMESTAMP = "startingOffsetsByTimestamp";
    public static final String STARTING_OFFSETS_BY_TIMESTAMP_STRATEGY =
            "startingOffsetsByTimestampStrategy";
    public static final String ENDING_OFFSETS = "endingOffsets";
    public static final String ENDING_OFFSET = "endingOffset";
    public static final String ENDING_TIMESTAMP = "endingTimestamp";
    public static final String ENDING_OFFSETS_BY_TIMESTAMP = "endingOffsetsByTimestamp";
    public static final String MAX_RECORDS_PER_TRIGGER = "maxRecordsPerTrigger";
    public static final String MIN_OFFSETS_PER_TRIGGER = "minOffsetsPerTrigger";
    public static final String MAX_TRIGGER_DELAY = "maxTriggerDelay";
    public static final String MAX_BYTES_PER_TRIGGER = "maxBytesPerTrigger";
    public static final String MIN_PARTITIONS = "minPartitions";
    public static final String MAX_RECORDS_PER_PARTITION = "maxRecordsPerPartition";
    public static final String STORE_BROKER_OFFSETS = "storeBrokerOffsets";
    /**
     * Deprecated alias for {@link #STORE_BROKER_OFFSETS}. Retained for one
     * release so existing user configurations parse. Emits a warning at parse
     * time and is removed in a future major version.
     */
    @Deprecated
    public static final String SERVER_SIDE_OFFSET_TRACKING = "serverSideOffsetTracking";
    public static final String FILTER_VALUES = "filterValues";
    public static final String FILTER_MATCH_UNFILTERED = "filterMatchUnfiltered";
    public static final String FILTER_POST_FILTER_CLASS = "filterPostFilterClass";
    public static final String FILTER_WARNING_ON_MISMATCH = "filterWarningOnMismatch";
    public static final String POLL_TIMEOUT_MS = "pollTimeoutMs";
    public static final String MAX_WAIT_MS = "maxWaitMs";
    public static final String CALLBACK_ENQUEUE_TIMEOUT_MS = "callbackEnqueueTimeoutMs";
    public static final String INITIAL_CREDITS = "initialCredits";
    public static final String QUEUE_CAPACITY = "queueCapacity";
    public static final String ESTIMATED_MESSAGE_SIZE_BYTES = "estimatedMessageSizeBytes";
    public static final String TAIL_PROBE_CACHE_MS = "tailProbeCacheMs";
    public static final String SINGLE_ACTIVE_CONSUMER = "singleActiveConsumer";

    // Sink
    public static final String PRODUCER_NAME = "producerName";
    public static final String PUBLISHER_CONFIRM_TIMEOUT_MS = "publisherConfirmTimeoutMs";
    public static final String MAX_IN_FLIGHT = "maxInFlight";
    public static final String ENQUEUE_TIMEOUT_MS = "enqueueTimeoutMs";
    public static final String RECOVERY_WAIT_TIMEOUT_MS = "recoveryWaitTimeoutMs";
    public static final String BATCH_PUBLISHING_DELAY_MS = "batchPublishingDelayMs";
    public static final String COMPRESSION = "compression";
    public static final String SUB_ENTRY_SIZE = "subEntrySize";
    public static final String RETRY_ON_RECOVERY = "retryOnRecovery";
    public static final String DYNAMIC_BATCH = "dynamicBatch";
    public static final String COMPRESSION_CODEC_FACTORY_CLASS = "compressionCodecFactoryClass";
    public static final String ROUTING_STRATEGY = "routingStrategy";
    public static final String HASH_FUNCTION_CLASS = "hashFunctionClass";
    public static final String PARTITIONER_CLASS = "partitionerClass";
    public static final String FILTER_VALUE_PATH = "filterValuePath";
    public static final String FILTER_VALUE_EXTRACTOR_CLASS = "filterValueExtractorClass";
    public static final String IGNORE_UNKNOWN_COLUMNS = "ignoreUnknownColumns";
    public static final String REMOVED_BATCH_SIZE = "batchSize";
    public static final String REMOVED_FILTER_VALUE_COLUMN = "filterValueColumn";
    public static final String REMOVED_FILTER_POST_FILTER_CLASS_V2 = "filterPostFilterClassV2";

    // Resource management
    public static final String ENVIRONMENT_IDLE_TIMEOUT_MS = "environmentIdleTimeoutMs";

    // Frame and decompression limits
    public static final String REQUESTED_MAX_FRAME_SIZE = "requestedMaxFrameSize";
    public static final String MAX_FRAME_SIZE_BEFORE_AUTHENTICATION =
            "maxFrameSizeBeforeAuthentication";
    public static final String MAX_UNCOMPRESSED_SUB_ENTRY_BATCH_SIZE =
            "maxUncompressedSubEntryBatchSize";
    public static final String MAX_UNCOMPRESSED_SIZE_PER_CHUNK = "maxUncompressedSizePerChunk";

    // Authentication
    public static final String SASL_MECHANISM = "saslMechanism";
    public static final String OAUTH2_TOKEN_ENDPOINT_URI = "oauth2.tokenEndpointUri";
    public static final String OAUTH2_CLIENT_ID = "oauth2.clientId";
    public static final String OAUTH2_CLIENT_SECRET = "oauth2.clientSecret";
    public static final String OAUTH2_GRANT_TYPE = "oauth2.grantType";
    /** Prefix for extra token request parameters, e.g. {@code oauth2.parameter.scope}. */
    public static final String OAUTH2_PARAMETER_PREFIX = "oauth2.parameter.";
    public static final String OAUTH2_TLS_TRUSTSTORE = "oauth2.tls.truststore";
    public static final String OAUTH2_TLS_TRUSTSTORE_PASSWORD = "oauth2.tls.truststorePassword";
    public static final String OAUTH2_TLS_CIPHERS = "oauth2.tls.ciphers";
    public static final String OAUTH2_TLS_NAMED_GROUPS = "oauth2.tls.namedGroups";

    private static final Set<String> SENSITIVE_OPTION_KEYS = Set.of(
            OAUTH2_CLIENT_SECRET.toLowerCase(Locale.ROOT),
            OAUTH2_TLS_TRUSTSTORE_PASSWORD.toLowerCase(Locale.ROOT),
            PASSWORD.toLowerCase(Locale.ROOT),
            TLS_TRUSTSTORE_PASSWORD.toLowerCase(Locale.ROOT),
            TLS_KEYSTORE_PASSWORD.toLowerCase(Locale.ROOT));

    // ---- Default values ----

    public static final String DEFAULT_METADATA_FIELDS =
            "properties,application_properties,message_annotations,creation_time,routing_key";
    public static final boolean DEFAULT_FAIL_ON_DATA_LOSS = true;
    public static final boolean DEFAULT_TLS = false;
    public static final boolean DEFAULT_TLS_TRUST_ALL = false;
    public static final StartingOffsetsMode DEFAULT_STARTING_OFFSETS = StartingOffsetsMode.EARLIEST;
    public static final StartingOffsetsByTimestampStrategy
            DEFAULT_STARTING_OFFSETS_BY_TIMESTAMP_STRATEGY =
            StartingOffsetsByTimestampStrategy.ERROR;
    public static final EndingOffsetsMode DEFAULT_ENDING_OFFSETS = EndingOffsetsMode.LATEST;
    public static final boolean DEFAULT_FILTER_MATCH_UNFILTERED = false;
    public static final boolean DEFAULT_FILTER_WARNING_ON_MISMATCH = true;
    public static final long DEFAULT_POLL_TIMEOUT_MS = 30_000L;
    public static final long DEFAULT_MAX_WAIT_MS = 300_000L;
    public static final long DEFAULT_CALLBACK_ENQUEUE_TIMEOUT_MS = 5_000L;
    public static final int DEFAULT_INITIAL_CREDITS = 10;
    public static final int DEFAULT_QUEUE_CAPACITY = 10_000;
    public static final int DEFAULT_ESTIMATED_MESSAGE_SIZE_BYTES = 1024;
    public static final long DEFAULT_TAIL_PROBE_CACHE_MS = 1_000L;
    public static final long DEFAULT_ENQUEUE_TIMEOUT_MS = 10_000L;
    /** Matches the Kafka producer's default {@code delivery.timeout.ms}. */
    public static final long DEFAULT_RECOVERY_WAIT_TIMEOUT_MS = 120_000L;
    public static final CompressionType DEFAULT_COMPRESSION = CompressionType.NONE;
    public static final RoutingStrategyType DEFAULT_ROUTING_STRATEGY = RoutingStrategyType.HASH;
    public static final boolean DEFAULT_IGNORE_UNKNOWN_COLUMNS = false;
    public static final long DEFAULT_MAX_TRIGGER_DELAY_MS = 15 * 60 * 1000L; // 15 minutes
    public static final long DEFAULT_ENVIRONMENT_IDLE_TIMEOUT_MS = 60_000L;

    // ---- Parsed fields ----

    private final Map<String, String> normalizedOptions;

    // Common
    private final String endpoints;
    private final String uris;
    private final String username;
    private final String password;
    private final String vhost;
    private final boolean tls;
    private final String tlsTruststore;
    private final String tlsTruststorePassword;
    private final String tlsKeystore;
    private final String tlsKeystorePassword;
    private final boolean tlsTrustAll;
    private final String stream;
    private final String superstream;
    private final String consumerName;
    private final Set<MetadataField> metadataFields;
    private final boolean failOnDataLoss;
    private final String addressResolverClass;
    private final String observationCollectorClass;
    private final String observationRegistryProviderClass;
    private final boolean lazyInitialization;
    private final String scheduledExecutorService;
    private final String nettyEventLoopGroup;
    private final String nettyByteBufAllocator;
    private final String nettyChannelCustomizer;
    private final String nettyBootstrapCustomizer;
    private final String environmentId;
    private final Long rpcTimeoutMs;
    private final Long requestedHeartbeatSeconds;
    private final Boolean forceReplicaForConsumers;
    private final Boolean forceLeaderForProducers;
    private final Integer locatorConnectionCount;
    private final String recoveryBackOffDelayPolicy;
    private final String topologyUpdateBackOffDelayPolicy;
    private final Integer maxProducersByConnection;
    private final Integer maxConsumersByConnection;
    private final Integer maxTrackingConsumersByConnection;

    // Source
    private final StartingOffsetsMode startingOffsets;
    private final Long startingOffset;
    private final Long startingTimestamp;
    private final Map<String, Long> startingOffsetsByTimestamp;
    private final StartingOffsetsByTimestampStrategy startingOffsetsByTimestampStrategy;
    private final EndingOffsetsMode endingOffsets;
    private final Long endingOffset;
    private final Long endingTimestamp;
    private final Map<String, Long> endingOffsetsByTimestamp;
    private final Long maxRecordsPerTrigger;
    private final Long minOffsetsPerTrigger;
    private final long maxTriggerDelayMs;
    private final Long maxBytesPerTrigger;
    private final Integer minPartitions;
    private final Long maxRecordsPerPartition;
    private final Boolean storeBrokerOffsets;
    private final List<String> filterValues;
    private final boolean filterMatchUnfiltered;
    private final String filterPostFilterClass;
    private final boolean filterWarningOnMismatch;
    private final long pollTimeoutMs;
    private final long maxWaitMs;
    private final long callbackEnqueueTimeoutMs;
    private final int initialCredits;
    private final int queueCapacity;
    private final int estimatedMessageSizeBytes;
    private final long tailProbeCacheMs;
    private final boolean singleActiveConsumer;

    // Sink
    private final String producerName;
    private final Long publisherConfirmTimeoutMs;
    private final Integer maxInFlight;
    private final long enqueueTimeoutMs;
    private final long recoveryWaitTimeoutMs;
    private final Long batchPublishingDelayMs;
    private final CompressionType compression;
    private final Integer subEntrySize;
    private final Boolean retryOnRecovery;
    private final Boolean dynamicBatch;
    private final String compressionCodecFactoryClass;
    private final RoutingStrategyType routingStrategy;
    private final String hashFunctionClass;
    private final String partitionerClass;
    private final String filterValuePath;
    private final String filterValueExtractorClass;
    private final boolean ignoreUnknownColumns;

    // Removed options (kept only for fail-fast validation)
    private final String removedBatchSize;
    private final String removedFilterValueColumn;
    private final String removedFilterPostFilterClassV2;

    // Resource management
    private final long environmentIdleTimeoutMs;

    // Frame and decompression limits
    private final Integer requestedMaxFrameSize;
    private final Integer maxFrameSizeBeforeAuthentication;
    private final Integer maxUncompressedSubEntryBatchSize;
    private final Integer maxUncompressedSizePerChunk;

    // Authentication
    private final SaslMechanism saslMechanism;
    private final String oauth2TokenEndpointUri;
    private final String oauth2ClientId;
    private final String oauth2ClientSecret;
    private final String oauth2GrantType;
    private final Map<String, String> oauth2Parameters;
    private final String oauth2TlsTruststore;
    private final String oauth2TlsTruststorePassword;
    private final List<String> oauth2TlsCiphers;
    private final List<String> oauth2TlsNamedGroups;

    /** SASL mechanism used to authenticate with the broker. */
    public enum SaslMechanism { PLAIN, EXTERNAL, ANONYMOUS }

    /**
     * Parse connector options from the raw option map.
     *
     * @param options raw option map (typically from Spark's CaseInsensitiveStringMap)
     */
    public ConnectorOptions(Map<String, String> options) {
        this.normalizedOptions = normalizeOptions(options);
        // Common
        this.endpoints = getString(options, ENDPOINTS);
        this.uris = getString(options, URIS);
        this.username = getString(options, USERNAME);
        this.password = getString(options, PASSWORD);
        this.vhost = getString(options, VHOST);
        this.tls = getBoolean(options, TLS, DEFAULT_TLS);
        this.tlsTruststore = getString(options, TLS_TRUSTSTORE);
        this.tlsTruststorePassword = getString(options, TLS_TRUSTSTORE_PASSWORD);
        this.tlsKeystore = getString(options, TLS_KEYSTORE);
        this.tlsKeystorePassword = getString(options, TLS_KEYSTORE_PASSWORD);
        this.tlsTrustAll = getBoolean(options, TLS_TRUST_ALL, DEFAULT_TLS_TRUST_ALL);
        this.stream = getString(options, STREAM);
        this.superstream = getString(options, SUPERSTREAM);
        this.consumerName = getString(options, CONSUMER_NAME);
        this.metadataFields = Collections.unmodifiableSet(parseMetadataFields(
                getString(options, METADATA_FIELDS, DEFAULT_METADATA_FIELDS)));
        this.failOnDataLoss = getBoolean(options, FAIL_ON_DATA_LOSS, DEFAULT_FAIL_ON_DATA_LOSS);
        this.addressResolverClass = getString(options, ADDRESS_RESOLVER_CLASS);
        this.observationCollectorClass = getString(options, OBSERVATION_COLLECTOR_CLASS);
        this.observationRegistryProviderClass = getString(options, OBSERVATION_REGISTRY_PROVIDER_CLASS);
        this.lazyInitialization = getBoolean(options, LAZY_INITIALIZATION, false);
        this.scheduledExecutorService = getString(options, SCHEDULED_EXECUTOR_SERVICE);
        this.nettyEventLoopGroup = getString(options, NETTY_EVENT_LOOP_GROUP);
        this.nettyByteBufAllocator = getString(options, NETTY_BYTE_BUF_ALLOCATOR);
        this.nettyChannelCustomizer = getString(options, NETTY_CHANNEL_CUSTOMIZER);
        this.nettyBootstrapCustomizer = getString(options, NETTY_BOOTSTRAP_CUSTOMIZER);
        this.environmentId = getString(options, ENVIRONMENT_ID);
        this.rpcTimeoutMs = getLong(options, RPC_TIMEOUT_MS);
        this.requestedHeartbeatSeconds = getLong(options, REQUESTED_HEARTBEAT_SECONDS);
        this.forceReplicaForConsumers = getNullableBoolean(options, FORCE_REPLICA_FOR_CONSUMERS);
        this.forceLeaderForProducers = getNullableBoolean(options, FORCE_LEADER_FOR_PRODUCERS);
        this.locatorConnectionCount = getInteger(options, LOCATOR_CONNECTION_COUNT);
        this.recoveryBackOffDelayPolicy = getString(options, RECOVERY_BACK_OFF_DELAY_POLICY);
        this.topologyUpdateBackOffDelayPolicy = getString(
                options, TOPOLOGY_UPDATE_BACK_OFF_DELAY_POLICY);
        this.maxProducersByConnection = getInteger(options, MAX_PRODUCERS_BY_CONNECTION);
        this.maxConsumersByConnection = getInteger(options, MAX_CONSUMERS_BY_CONNECTION);
        this.maxTrackingConsumersByConnection = getInteger(
                options, MAX_TRACKING_CONSUMERS_BY_CONNECTION);

        // Source
        this.startingOffsets = parseEnum(options, STARTING_OFFSETS,
                StartingOffsetsMode::fromString, DEFAULT_STARTING_OFFSETS);
        this.startingOffset = getLong(options, STARTING_OFFSET);
        this.startingTimestamp = getLong(options, STARTING_TIMESTAMP);
        this.startingOffsetsByTimestamp = parseJsonLongMap(
                getString(options, STARTING_OFFSETS_BY_TIMESTAMP));
        this.startingOffsetsByTimestampStrategy = parseEnum(
                options, STARTING_OFFSETS_BY_TIMESTAMP_STRATEGY,
                StartingOffsetsByTimestampStrategy::fromString,
                DEFAULT_STARTING_OFFSETS_BY_TIMESTAMP_STRATEGY);
        this.endingOffsets = parseEnum(options, ENDING_OFFSETS,
                EndingOffsetsMode::fromString, DEFAULT_ENDING_OFFSETS);
        this.endingOffset = getLong(options, ENDING_OFFSET);
        this.endingTimestamp = getLong(options, ENDING_TIMESTAMP);
        this.endingOffsetsByTimestamp = parseJsonLongMap(
                getString(options, ENDING_OFFSETS_BY_TIMESTAMP));
        this.maxRecordsPerTrigger = getLong(options, MAX_RECORDS_PER_TRIGGER);
        this.minOffsetsPerTrigger = getLong(options, MIN_OFFSETS_PER_TRIGGER);
        this.maxTriggerDelayMs = parseDurationMs(options, MAX_TRIGGER_DELAY,
                DEFAULT_MAX_TRIGGER_DELAY_MS);
        this.maxBytesPerTrigger = getLong(options, MAX_BYTES_PER_TRIGGER);
        this.minPartitions = getInteger(options, MIN_PARTITIONS);
        this.maxRecordsPerPartition = getLong(options, MAX_RECORDS_PER_PARTITION);
        this.storeBrokerOffsets = parseStoreBrokerOffsetsWithDeprecationAlias(options);
        this.filterValues = parseCommaSeparated(getString(options, FILTER_VALUES));
        this.filterMatchUnfiltered = getBoolean(options, FILTER_MATCH_UNFILTERED,
                DEFAULT_FILTER_MATCH_UNFILTERED);
        this.filterPostFilterClass = getString(options, FILTER_POST_FILTER_CLASS);
        this.filterWarningOnMismatch = getBoolean(options, FILTER_WARNING_ON_MISMATCH,
                DEFAULT_FILTER_WARNING_ON_MISMATCH);
        long configuredPollTimeoutMs = getLongPrimitive(
                options, POLL_TIMEOUT_MS, DEFAULT_POLL_TIMEOUT_MS);
        this.maxWaitMs = getLongPrimitive(options, MAX_WAIT_MS, DEFAULT_MAX_WAIT_MS);
        boolean pollTimeoutExplicitlyConfigured = options.keySet().stream()
                .anyMatch(key -> key != null && key.equalsIgnoreCase(POLL_TIMEOUT_MS));
        if (!pollTimeoutExplicitlyConfigured && configuredPollTimeoutMs > this.maxWaitMs) {
            this.pollTimeoutMs = this.maxWaitMs;
        } else {
            this.pollTimeoutMs = configuredPollTimeoutMs;
        }
        this.callbackEnqueueTimeoutMs = getLongPrimitive(options, CALLBACK_ENQUEUE_TIMEOUT_MS,
                DEFAULT_CALLBACK_ENQUEUE_TIMEOUT_MS);
        this.initialCredits = getIntPrimitive(options, INITIAL_CREDITS, DEFAULT_INITIAL_CREDITS);
        this.queueCapacity = getIntPrimitive(options, QUEUE_CAPACITY, DEFAULT_QUEUE_CAPACITY);
        this.estimatedMessageSizeBytes = getIntPrimitive(options, ESTIMATED_MESSAGE_SIZE_BYTES,
                DEFAULT_ESTIMATED_MESSAGE_SIZE_BYTES);
        this.tailProbeCacheMs = getLongPrimitive(options, TAIL_PROBE_CACHE_MS,
                DEFAULT_TAIL_PROBE_CACHE_MS);
        this.singleActiveConsumer = getBoolean(options, SINGLE_ACTIVE_CONSUMER, false);

        // Sink
        this.producerName = getString(options, PRODUCER_NAME);
        this.publisherConfirmTimeoutMs = getLong(options, PUBLISHER_CONFIRM_TIMEOUT_MS);
        this.maxInFlight = getInteger(options, MAX_IN_FLIGHT);
        this.enqueueTimeoutMs = getLongPrimitive(options, ENQUEUE_TIMEOUT_MS,
                DEFAULT_ENQUEUE_TIMEOUT_MS);
        this.recoveryWaitTimeoutMs = getLongPrimitive(options, RECOVERY_WAIT_TIMEOUT_MS,
                DEFAULT_RECOVERY_WAIT_TIMEOUT_MS);
        this.batchPublishingDelayMs = getLong(options, BATCH_PUBLISHING_DELAY_MS);
        this.compression = parseEnum(options, COMPRESSION,
                CompressionType::fromString, DEFAULT_COMPRESSION);
        this.subEntrySize = getInteger(options, SUB_ENTRY_SIZE);
        this.retryOnRecovery = getNullableBoolean(options, RETRY_ON_RECOVERY);
        this.dynamicBatch = getNullableBoolean(options, DYNAMIC_BATCH);
        this.compressionCodecFactoryClass = getString(options, COMPRESSION_CODEC_FACTORY_CLASS);
        this.routingStrategy = parseEnum(options, ROUTING_STRATEGY,
                RoutingStrategyType::fromString, DEFAULT_ROUTING_STRATEGY);
        this.hashFunctionClass = getString(options, HASH_FUNCTION_CLASS);
        this.partitionerClass = getString(options, PARTITIONER_CLASS);
        this.filterValuePath = getString(options, FILTER_VALUE_PATH);
        this.filterValueExtractorClass = getString(options, FILTER_VALUE_EXTRACTOR_CLASS);
        this.ignoreUnknownColumns = getBoolean(options, IGNORE_UNKNOWN_COLUMNS,
                DEFAULT_IGNORE_UNKNOWN_COLUMNS);

        this.removedBatchSize = getString(options, REMOVED_BATCH_SIZE);
        this.removedFilterValueColumn = getString(options, REMOVED_FILTER_VALUE_COLUMN);
        this.removedFilterPostFilterClassV2 = getString(options, REMOVED_FILTER_POST_FILTER_CLASS_V2);

        // Resource management
        this.environmentIdleTimeoutMs = getLongPrimitive(options, ENVIRONMENT_IDLE_TIMEOUT_MS,
                DEFAULT_ENVIRONMENT_IDLE_TIMEOUT_MS);

        this.requestedMaxFrameSize = getInteger(options, REQUESTED_MAX_FRAME_SIZE);
        this.maxFrameSizeBeforeAuthentication =
                getInteger(options, MAX_FRAME_SIZE_BEFORE_AUTHENTICATION);
        this.maxUncompressedSubEntryBatchSize =
                getInteger(options, MAX_UNCOMPRESSED_SUB_ENTRY_BATCH_SIZE);
        this.maxUncompressedSizePerChunk = getInteger(options, MAX_UNCOMPRESSED_SIZE_PER_CHUNK);

        this.saslMechanism = parseSaslMechanism(getString(options, SASL_MECHANISM));
        this.oauth2TokenEndpointUri = getString(options, OAUTH2_TOKEN_ENDPOINT_URI);
        this.oauth2ClientId = getString(options, OAUTH2_CLIENT_ID);
        this.oauth2ClientSecret = getString(options, OAUTH2_CLIENT_SECRET);
        this.oauth2GrantType = getString(options, OAUTH2_GRANT_TYPE);
        this.oauth2Parameters = parseOAuth2Parameters(this.normalizedOptions);
        this.oauth2TlsTruststore = getString(options, OAUTH2_TLS_TRUSTSTORE);
        this.oauth2TlsTruststorePassword = getString(options, OAUTH2_TLS_TRUSTSTORE_PASSWORD);
        this.oauth2TlsCiphers = parseCommaSeparated(getString(options, OAUTH2_TLS_CIPHERS));
        this.oauth2TlsNamedGroups =
                parseCommaSeparated(getString(options, OAUTH2_TLS_NAMED_GROUPS));
    }

    /**
     * Returns a canonicalized, case-insensitive view of the original raw options.
     *
     * <p>Keys are lowercased using {@link Locale#ROOT} and sorted to provide a stable identity
     * surface for Spark progress bookkeeping across stream instance re-creation (for example when
     * using Spark Connect).
     */
    public Map<String, String> getNormalizedOptions() {
        return normalizedOptions;
    }

    /**
     * Stable, non-sensitive option summary suitable for logging and source descriptions.
     */
    public String progressDescription() {
        StringBuilder out = new StringBuilder();
        normalizedOptions.forEach((key, value) -> {
            // Token-request parameters are free-form and may carry credentials
            // (client assertions, resource-owner passwords): never describe them.
            if (SENSITIVE_OPTION_KEYS.contains(key)
                    || key.startsWith(OAUTH2_PARAMETER_PREFIX.toLowerCase(Locale.ROOT))) {
                return;
            }
            if (out.length() > 0) {
                out.append(", ");
            }
            String shown = key.equals(OAUTH2_TOKEN_ENDPOINT_URI.toLowerCase(Locale.ROOT))
                    ? withoutUserInfoAndQuery(value) : value;
            out.append(key).append('=').append(shown);
        });
        return out.toString();
    }

    /** Scheme, host, port and path of a URI; user-info, query and fragment are dropped. */
    private static String withoutUserInfoAndQuery(String uri) {
        try {
            java.net.URI parsed = new java.net.URI(uri);
            return new java.net.URI(parsed.getScheme(), null, parsed.getHost(), parsed.getPort(),
                    parsed.getPath(), null, null).toString();
        } catch (java.net.URISyntaxException | RuntimeException e) {
            return "<redacted>";
        }
    }

    // ---- Validation ----

    /**
     * Validate common options. Call at {@code TableProvider.getTable()} time.
     *
     * @throws IllegalArgumentException if any common option is invalid
     */
    public void validateCommon() {
        if (removedBatchSize != null) {
            throw new IllegalArgumentException(
                    "'" + REMOVED_BATCH_SIZE + "' has been removed for RabbitMQ stream client 1.5+. " +
                            "Use '" + BATCH_PUBLISHING_DELAY_MS + "' and '" + DYNAMIC_BATCH +
                            "' instead.");
        }
        if (removedFilterValueColumn != null) {
            throw new IllegalArgumentException(
                    "'" + REMOVED_FILTER_VALUE_COLUMN + "' has been removed. " +
                            "Use '" + FILTER_VALUE_PATH + "' or '" +
                            FILTER_VALUE_EXTRACTOR_CLASS + "' instead.");
        }
        if (removedFilterPostFilterClassV2 != null) {
            throw new IllegalArgumentException(
                    "'" + REMOVED_FILTER_POST_FILTER_CLASS_V2 + "' has been removed. " +
                            "Use '" + FILTER_POST_FILTER_CLASS + "' with ConnectorMessageView-based " +
                            "ConnectorPostFilter implementations.");
        }

        // Exactly one of stream or superstream
        boolean hasStream = stream != null && !stream.isEmpty();
        boolean hasSuperStream = superstream != null && !superstream.isEmpty();
        if (hasStream && hasSuperStream) {
            throw new IllegalArgumentException(
                    "Exactly one of '" + STREAM + "' or '" + SUPERSTREAM +
                            "' must be specified, but both were provided");
        }
        if (!hasStream && !hasSuperStream) {
            throw new IllegalArgumentException(
                    "Exactly one of '" + STREAM + "' or '" + SUPERSTREAM +
                            "' must be specified, but neither was provided");
        }

        // At least one of endpoints or uris
        boolean hasEndpoints = endpoints != null && !endpoints.isEmpty();
        boolean hasUris = uris != null && !uris.isEmpty();
        if (!hasEndpoints && !hasUris) {
            throw new IllegalArgumentException(
                    "At least one of '" + ENDPOINTS + "' or '" + URIS +
                            "' must be specified");
        }

        // TLS-related: trustAll requires tls=true
        if (tlsTrustAll && !tls) {
            throw new IllegalArgumentException(
                    "'" + TLS_TRUST_ALL + "' requires '" + TLS + "' to be true");
        }
        // trustAll skips certificate verification entirely; a configured keystore or
        // truststore would be silently ignored, which is almost certainly a misconfiguration.
        if (tlsTrustAll && (tlsTruststore != null && !tlsTruststore.isEmpty())) {
            throw new IllegalArgumentException(
                    "'" + TLS_TRUST_ALL + "' cannot be combined with '" + TLS_TRUSTSTORE +
                            "': the truststore would be ignored");
        }
        if (tlsTrustAll && (tlsKeystore != null && !tlsKeystore.isEmpty())) {
            throw new IllegalArgumentException(
                    "'" + TLS_TRUST_ALL + "' cannot be combined with '" + TLS_KEYSTORE +
                            "': the keystore (mTLS client certificate) would be ignored");
        }

        // Validate extension class: addressResolverClass
        if (addressResolverClass != null && !addressResolverClass.isEmpty()) {
            ExtensionLoader.load(addressResolverClass, ConnectorAddressResolver.class,
                    ADDRESS_RESOLVER_CLASS);
        }
        if (observationCollectorClass != null && !observationCollectorClass.isEmpty()) {
            ExtensionLoader.load(observationCollectorClass, ConnectorObservationCollectorFactory.class,
                    OBSERVATION_COLLECTOR_CLASS);
        }
        if (observationRegistryProviderClass != null && !observationRegistryProviderClass.isEmpty()) {
            ExtensionLoader.load(observationRegistryProviderClass,
                    ConnectorObservationRegistryProvider.class,
                    OBSERVATION_REGISTRY_PROVIDER_CLASS);
        }
        if (scheduledExecutorService != null && !scheduledExecutorService.isEmpty()) {
            ExtensionLoader.load(scheduledExecutorService,
                    ConnectorScheduledExecutorServiceFactory.class,
                    SCHEDULED_EXECUTOR_SERVICE);
        }
        if (nettyEventLoopGroup != null && !nettyEventLoopGroup.isEmpty()) {
            ExtensionLoader.load(nettyEventLoopGroup,
                    ConnectorNettyEventLoopGroupFactory.class,
                    NETTY_EVENT_LOOP_GROUP);
        }
        if (nettyByteBufAllocator != null && !nettyByteBufAllocator.isEmpty()) {
            ExtensionLoader.load(nettyByteBufAllocator,
                    ConnectorNettyByteBufAllocatorFactory.class,
                    NETTY_BYTE_BUF_ALLOCATOR);
        }
        if (nettyChannelCustomizer != null && !nettyChannelCustomizer.isEmpty()) {
            ExtensionLoader.load(nettyChannelCustomizer,
                    ConnectorNettyChannelCustomizer.class,
                    NETTY_CHANNEL_CUSTOMIZER);
        }
        if (nettyBootstrapCustomizer != null && !nettyBootstrapCustomizer.isEmpty()) {
            ExtensionLoader.load(nettyBootstrapCustomizer,
                    ConnectorNettyBootstrapCustomizer.class,
                    NETTY_BOOTSTRAP_CUSTOMIZER);
        }
        if (rpcTimeoutMs != null && rpcTimeoutMs <= 0) {
            throw new IllegalArgumentException(
                    "'" + RPC_TIMEOUT_MS + "' must be > 0, got: " + rpcTimeoutMs);
        }
        if (requestedHeartbeatSeconds != null && requestedHeartbeatSeconds <= 0) {
            throw new IllegalArgumentException(
                    "'" + REQUESTED_HEARTBEAT_SECONDS + "' must be > 0, got: " +
                            requestedHeartbeatSeconds);
        }
        validateLimitsAndAuthentication();
        if (locatorConnectionCount != null && locatorConnectionCount <= 0) {
            throw new IllegalArgumentException(
                    "'" + LOCATOR_CONNECTION_COUNT + "' must be > 0, got: " +
                            locatorConnectionCount);
        }
        if (maxProducersByConnection != null && maxProducersByConnection <= 0) {
            throw new IllegalArgumentException(
                    "'" + MAX_PRODUCERS_BY_CONNECTION + "' must be > 0, got: " +
                            maxProducersByConnection);
        }
        if (maxConsumersByConnection != null && maxConsumersByConnection <= 0) {
            throw new IllegalArgumentException(
                    "'" + MAX_CONSUMERS_BY_CONNECTION + "' must be > 0, got: " +
                            maxConsumersByConnection);
        }
        if (maxTrackingConsumersByConnection != null && maxTrackingConsumersByConnection <= 0) {
            throw new IllegalArgumentException(
                    "'" + MAX_TRACKING_CONSUMERS_BY_CONNECTION + "' must be > 0, got: " +
                            maxTrackingConsumersByConnection);
        }
        if (environmentIdleTimeoutMs <= 0) {
            throw new IllegalArgumentException(
                    "'" + ENVIRONMENT_IDLE_TIMEOUT_MS + "' must be > 0, got: " +
                            environmentIdleTimeoutMs);
        }
    }

    /**
     * Validate source-specific options. Call at {@code ScanBuilder} construction.
     * Also validates common options.
     *
     * @throws IllegalArgumentException if any source option is invalid
     */
    public void validateForSource() {
        validateCommon();

        if (filterValuePath != null && !filterValuePath.isEmpty()) {
            // Source reads use filterValuePath as the deterministic post-filter
            // predicate that suppresses Bloom-filter false positives from
            // 'filterValues'. Require 'filterValues' so the configuration is
            // meaningful.
            if (filterValues == null || filterValues.isEmpty()) {
                throw new IllegalArgumentException(
                        "'" + FILTER_VALUE_PATH + "' on source reads requires '" +
                                FILTER_VALUES + "' to be set");
            }
            ConnectorMessagePath.validate(filterValuePath, FILTER_VALUE_PATH);
        }
        if (filterValueExtractorClass != null && !filterValueExtractorClass.isEmpty()) {
            throw new IllegalArgumentException(
                    "'" + FILTER_VALUE_EXTRACTOR_CLASS + "' is not applicable to source reads");
        }
        if (compressionCodecFactoryClass != null && !compressionCodecFactoryClass.isEmpty()) {
            throw new IllegalArgumentException(
                    "'" + COMPRESSION_CODEC_FACTORY_CLASS + "' is not applicable to source reads");
        }

        // startingOffsets=offset requires startingOffset
        if (startingOffsets == StartingOffsetsMode.OFFSET && startingOffset == null) {
            throw new IllegalArgumentException(
                    "'" + STARTING_OFFSET + "' is required when '" + STARTING_OFFSETS +
                            "' is 'offset'");
        }
        // startingOffsets=timestamp requires startingTimestamp (unless per-stream timestamps given)
        if (startingOffsets == StartingOffsetsMode.TIMESTAMP
                && startingTimestamp == null
                && (startingOffsetsByTimestamp == null || startingOffsetsByTimestamp.isEmpty())) {
            throw new IllegalArgumentException(
                    "'" + STARTING_TIMESTAMP + "' or '" + STARTING_OFFSETS_BY_TIMESTAMP +
                            "' is required when '" + STARTING_OFFSETS + "' is 'timestamp'");
        }
        if (startingOffsets != StartingOffsetsMode.TIMESTAMP
                && startingOffsetsByTimestamp != null && !startingOffsetsByTimestamp.isEmpty()) {
            throw new IllegalArgumentException(
                    "'" + STARTING_OFFSETS_BY_TIMESTAMP + "' is only supported when '" +
                            STARTING_OFFSETS + "' is 'timestamp'");
        }
        // endingOffsets=offset requires endingOffset
        if (endingOffsets == EndingOffsetsMode.OFFSET && endingOffset == null) {
            throw new IllegalArgumentException(
                    "'" + ENDING_OFFSET + "' is required when '" + ENDING_OFFSETS +
                            "' is 'offset'");
        }
        // endingOffsets=timestamp requires endingTimestamp (unless per-stream timestamps given)
        if (endingOffsets == EndingOffsetsMode.TIMESTAMP
                && endingTimestamp == null
                && (endingOffsetsByTimestamp == null || endingOffsetsByTimestamp.isEmpty())) {
            throw new IllegalArgumentException(
                    "'" + ENDING_TIMESTAMP + "' or '" + ENDING_OFFSETS_BY_TIMESTAMP +
                            "' is required when '" + ENDING_OFFSETS + "' is 'timestamp'");
        }
        if (endingOffsets != EndingOffsetsMode.TIMESTAMP
                && endingOffsetsByTimestamp != null && !endingOffsetsByTimestamp.isEmpty()) {
            throw new IllegalArgumentException(
                    "'" + ENDING_OFFSETS_BY_TIMESTAMP + "' is only supported when '" +
                            ENDING_OFFSETS + "' is 'timestamp'");
        }
        // Numeric range checks
        if (startingOffset != null && startingOffset < 0) {
            throw new IllegalArgumentException(
                    "'" + STARTING_OFFSET + "' must be >= 0, got: " + startingOffset);
        }
        if (startingTimestamp != null && startingTimestamp < 0) {
            throw new IllegalArgumentException(
                    "'" + STARTING_TIMESTAMP + "' must be >= 0 (epoch millis), got: " +
                            startingTimestamp);
        }
        if (startingOffsetsByTimestamp != null) {
            for (Map.Entry<String, Long> entry : startingOffsetsByTimestamp.entrySet()) {
                if (entry.getValue() < 0) {
                    throw new IllegalArgumentException(
                            "'" + STARTING_OFFSETS_BY_TIMESTAMP + "[" + entry.getKey() +
                                    "]' must be >= 0 (epoch millis), got: " + entry.getValue());
                }
            }
        }
        if (endingOffset != null && endingOffset < 0) {
            throw new IllegalArgumentException(
                    "'" + ENDING_OFFSET + "' must be >= 0, got: " + endingOffset);
        }
        if (startingOffsets == StartingOffsetsMode.OFFSET
                && endingOffsets == EndingOffsetsMode.OFFSET
                && startingOffset != null
                && endingOffset != null
                && startingOffset > endingOffset) {
            throw new IllegalArgumentException(
                    "'" + STARTING_OFFSET + "' must be <= '" + ENDING_OFFSET + "', got: " +
                            startingOffset + " > " + endingOffset);
        }
        if (endingTimestamp != null && endingTimestamp < 0) {
            throw new IllegalArgumentException(
                    "'" + ENDING_TIMESTAMP + "' must be >= 0 (epoch millis), got: " +
                            endingTimestamp);
        }
        if (endingOffsetsByTimestamp != null) {
            for (Map.Entry<String, Long> entry : endingOffsetsByTimestamp.entrySet()) {
                if (entry.getValue() < 0) {
                    throw new IllegalArgumentException(
                            "'" + ENDING_OFFSETS_BY_TIMESTAMP + "[" + entry.getKey() +
                                    "]' must be >= 0 (epoch millis), got: " + entry.getValue());
                }
            }
        }
        if (maxRecordsPerTrigger != null && maxRecordsPerTrigger <= 0) {
            throw new IllegalArgumentException(
                    "'" + MAX_RECORDS_PER_TRIGGER + "' must be > 0, got: " + maxRecordsPerTrigger);
        }
        if (minOffsetsPerTrigger != null && minOffsetsPerTrigger <= 0) {
            throw new IllegalArgumentException(
                    "'" + MIN_OFFSETS_PER_TRIGGER + "' must be > 0, got: " + minOffsetsPerTrigger);
        }
        if (minOffsetsPerTrigger != null
                && maxRecordsPerTrigger != null
                && minOffsetsPerTrigger > maxRecordsPerTrigger) {
            throw new IllegalArgumentException(
                    "'" + MIN_OFFSETS_PER_TRIGGER + "' (" + minOffsetsPerTrigger
                            + ") is higher than '" + MAX_RECORDS_PER_TRIGGER + "' ("
                            + maxRecordsPerTrigger + ")");
        }
        if (maxBytesPerTrigger != null && maxBytesPerTrigger <= 0) {
            throw new IllegalArgumentException(
                    "'" + MAX_BYTES_PER_TRIGGER + "' must be > 0, got: " + maxBytesPerTrigger);
        }
        if (maxTriggerDelayMs <= 0) {
            throw new IllegalArgumentException(
                    "'" + MAX_TRIGGER_DELAY + "' must be > 0, got: " + maxTriggerDelayMs);
        }
        if (minPartitions != null && minPartitions <= 0) {
            throw new IllegalArgumentException(
                    "'" + MIN_PARTITIONS + "' must be > 0, got: " + minPartitions);
        }
        if (maxRecordsPerPartition != null && maxRecordsPerPartition <= 0) {
            throw new IllegalArgumentException(
                    "'" + MAX_RECORDS_PER_PARTITION + "' must be > 0, got: " + maxRecordsPerPartition);
        }
        if (maxWaitMs <= 0) {
            throw new IllegalArgumentException(
                    "'" + MAX_WAIT_MS + "' must be > 0, got: " + maxWaitMs);
        }
        if (pollTimeoutMs <= 0) {
            throw new IllegalArgumentException(
                    "'" + POLL_TIMEOUT_MS + "' must be > 0, got: " + pollTimeoutMs);
        }
        if (pollTimeoutMs > maxWaitMs) {
            throw new IllegalArgumentException(
                    "'" + POLL_TIMEOUT_MS + "' must be <= '" + MAX_WAIT_MS + "', got: " +
                            pollTimeoutMs + " > " + maxWaitMs);
        }
        if (callbackEnqueueTimeoutMs < 0) {
            throw new IllegalArgumentException(
                    "'" + CALLBACK_ENQUEUE_TIMEOUT_MS + "' must be >= 0, got: " +
                            callbackEnqueueTimeoutMs);
        }
        if (initialCredits <= 0) {
            throw new IllegalArgumentException(
                    "'" + INITIAL_CREDITS + "' must be > 0, got: " + initialCredits);
        }
        if (initialCredits == 1) {
            throw new IllegalArgumentException(
                    "'" + INITIAL_CREDITS + "' must be >= 2 when using the connector's "
                            + "creditWhenHalfMessagesProcessed flow strategy; got: "
                            + initialCredits);
        }
        if (queueCapacity <= 0) {
            throw new IllegalArgumentException(
                    "'" + QUEUE_CAPACITY + "' must be > 0, got: " + queueCapacity);
        }
        if (estimatedMessageSizeBytes <= 0) {
            throw new IllegalArgumentException(
                    "'" + ESTIMATED_MESSAGE_SIZE_BYTES + "' must be > 0, got: " +
                            estimatedMessageSizeBytes);
        }
        if (singleActiveConsumer && (consumerName == null || consumerName.isEmpty())) {
            throw new IllegalArgumentException(
                    "'" + CONSUMER_NAME + "' is required when '" + SINGLE_ACTIVE_CONSUMER +
                            "' is true");
        }
        if (consumerName != null && !consumerName.isEmpty()
                && consumerName.length() > MAX_BROKER_REFERENCE_LENGTH) {
            throw new IllegalArgumentException(
                    "'" + CONSUMER_NAME + "' must be shorter than 256 characters, got: "
                            + consumerName.length());
        }

        // Validate extension class: filterPostFilterClass
        if (filterPostFilterClass != null && !filterPostFilterClass.isEmpty()) {
            ExtensionLoader.load(filterPostFilterClass, ConnectorPostFilter.class,
                    FILTER_POST_FILTER_CLASS);
        }

    }

    /**
     * Validate sink-specific options. Call at {@code WriteBuilder} construction.
     * Also validates common options.
     *
     * @throws IllegalArgumentException if any sink option is invalid
     */
    public void validateForSink() {
        validateCommon();

        // compression requires subEntrySize > 1
        if (compression != CompressionType.NONE) {
            if (subEntrySize == null || subEntrySize <= 1) {
                throw new IllegalArgumentException(
                        "'" + COMPRESSION + "=" + compression.name().toLowerCase(Locale.ROOT) +
                                "' requires '" + SUB_ENTRY_SIZE + "' > 1");
            }
        }

        if (!isSuperStreamMode()) {
            if (routingStrategy != DEFAULT_ROUTING_STRATEGY) {
                throw new IllegalArgumentException(
                        "'" + ROUTING_STRATEGY + "' is only valid for superstream sink mode");
            }
            if (partitionerClass != null && !partitionerClass.isEmpty()) {
                throw new IllegalArgumentException(
                        "'" + PARTITIONER_CLASS + "' is only valid for superstream sink mode");
            }
        }

        // routingStrategy=custom requires partitionerClass
        if (isSuperStreamMode() && routingStrategy == RoutingStrategyType.CUSTOM) {
            if (partitionerClass == null || partitionerClass.isEmpty()) {
                throw new IllegalArgumentException(
                        "'" + PARTITIONER_CLASS + "' is required when '" + ROUTING_STRATEGY +
                                "' is 'custom'");
            }
        }
        if (hashFunctionClass != null && !hashFunctionClass.isEmpty()) {
            if (!isSuperStreamMode()) {
                throw new IllegalArgumentException(
                        "'" + HASH_FUNCTION_CLASS + "' is only valid for superstream sink mode");
            }
            if (routingStrategy != RoutingStrategyType.HASH) {
                throw new IllegalArgumentException(
                        "'" + HASH_FUNCTION_CLASS + "' requires '" + ROUTING_STRATEGY + "' to be 'hash'");
            }
            ExtensionLoader.load(hashFunctionClass, ConnectorHashFunction.class,
                    HASH_FUNCTION_CLASS);
        }

        // Numeric range checks
        if (maxInFlight != null && maxInFlight <= 0) {
            throw new IllegalArgumentException(
                    "'" + MAX_IN_FLIGHT + "' must be > 0, got: " + maxInFlight);
        }
        if (recoveryWaitTimeoutMs < 0) {
            throw new IllegalArgumentException(
                    "'" + RECOVERY_WAIT_TIMEOUT_MS + "' must be >= 0, got: " + recoveryWaitTimeoutMs);
        }
        if (enqueueTimeoutMs < 0) {
            throw new IllegalArgumentException(
                    "'" + ENQUEUE_TIMEOUT_MS + "' must be >= 0, got: " + enqueueTimeoutMs);
        }
        if (subEntrySize != null && subEntrySize <= 0) {
            throw new IllegalArgumentException(
                    "'" + SUB_ENTRY_SIZE + "' must be > 0, got: " + subEntrySize);
        }
        if (publisherConfirmTimeoutMs != null && publisherConfirmTimeoutMs < 0) {
            throw new IllegalArgumentException(
                    "'" + PUBLISHER_CONFIRM_TIMEOUT_MS + "' must be >= 0, got: " +
                            publisherConfirmTimeoutMs);
        }
        if (batchPublishingDelayMs != null && batchPublishingDelayMs < 0) {
            throw new IllegalArgumentException(
                    "'" + BATCH_PUBLISHING_DELAY_MS + "' must be >= 0, got: " +
                            batchPublishingDelayMs);
        }
        if (producerName != null && !producerName.isEmpty()
                && producerName.length() > MAX_BROKER_REFERENCE_LENGTH) {
            throw new IllegalArgumentException(
                    "'" + PRODUCER_NAME + "' must be shorter than 256 characters, got: "
                            + producerName.length());
        }

        // Validate extension class: partitionerClass
        if (partitionerClass != null && !partitionerClass.isEmpty()) {
            ExtensionLoader.load(partitionerClass, ConnectorRoutingStrategy.class,
                    PARTITIONER_CLASS);
        }
        if (compressionCodecFactoryClass != null && !compressionCodecFactoryClass.isEmpty()) {
            ExtensionLoader.load(compressionCodecFactoryClass,
                    ConnectorCompressionCodecFactory.class,
                    COMPRESSION_CODEC_FACTORY_CLASS);
        }

        if (filterValuePath != null && !filterValuePath.isEmpty()
                && filterValueExtractorClass != null && !filterValueExtractorClass.isEmpty()) {
            throw new IllegalArgumentException(
                    "Only one of '" + FILTER_VALUE_PATH + "' or '" +
                            FILTER_VALUE_EXTRACTOR_CLASS + "' can be set");
        }
        if (filterValuePath != null && !filterValuePath.isEmpty()) {
            ConnectorMessagePath.validate(filterValuePath, FILTER_VALUE_PATH);
        }
        if (filterValueExtractorClass != null && !filterValueExtractorClass.isEmpty()) {
            ExtensionLoader.load(filterValueExtractorClass, ConnectorFilterValueExtractor.class,
                    FILTER_VALUE_EXTRACTOR_CLASS);
        }

        // Producer-side stream filtering requires per-message filter-value extraction,
        // which is incompatible with sub-entry batching: the broker filters whole
        // sub-entries, so the per-message filter cannot be applied.
        boolean filterConfigured =
                (filterValuePath != null && !filterValuePath.isEmpty())
                        || (filterValueExtractorClass != null
                                && !filterValueExtractorClass.isEmpty());
        if (filterConfigured && subEntrySize != null && subEntrySize > 1) {
            throw new IllegalArgumentException(
                    "'" + SUB_ENTRY_SIZE + "' > 1 is incompatible with producer-side filtering ('"
                            + FILTER_VALUE_PATH + "' or '" + FILTER_VALUE_EXTRACTOR_CLASS
                            + "'). Sub-entry batching disables per-message filter extraction.");
        }
    }

    // ---- Stream mode helpers ----

    /** Returns {@code true} if configured in single-stream mode. */
    public boolean isStreamMode() {
        return stream != null && !stream.isEmpty();
    }

    /** Returns {@code true} if configured in superstream mode. */
    public boolean isSuperStreamMode() {
        return superstream != null && !superstream.isEmpty();
    }

    /**
     * Returns whether the connector should write last-processed offsets to the
     * RabbitMQ broker on each Spark commit as best-effort observability.
     *
     * <p>This setting is purely write-only telemetry: stored broker offsets are
     * <em>not</em> consulted to recover query progress. Spark checkpoints
     * remain the sole source of truth for resume semantics.
     *
     * @param isStreaming {@code true} for streaming queries, {@code false} for batch
     * @return whether to store offsets in RabbitMQ broker on commit
     */
    public boolean isStoreBrokerOffsets(boolean isStreaming) {
        if (storeBrokerOffsets != null) {
            return storeBrokerOffsets;
        }
        return isStreaming; // default: true for streaming, false for batch
    }

    /**
     * @deprecated Renamed to {@link #isStoreBrokerOffsets(boolean)} since the
     *     setting now controls only write-only telemetry, never recovery.
     */
    @Deprecated
    public boolean isServerSideOffsetTracking(boolean isStreaming) {
        return isStoreBrokerOffsets(isStreaming);
    }

    // ---- Getters: Common ----

    public String getEndpoints() { return endpoints; }
    public String getUris() { return uris; }
    public String getUsername() { return username; }
    public String getPassword() { return password; }
    public String getVhost() { return vhost; }
    public boolean isTls() { return tls; }
    public String getTlsTruststore() { return tlsTruststore; }
    public String getTlsTruststorePassword() { return tlsTruststorePassword; }
    public String getTlsKeystore() { return tlsKeystore; }
    public String getTlsKeystorePassword() { return tlsKeystorePassword; }
    public boolean isTlsTrustAll() { return tlsTrustAll; }
    public String getStream() { return stream; }
    public String getSuperStream() { return superstream; }
    public String getConsumerName() { return consumerName; }
    public Set<MetadataField> getMetadataFields() { return metadataFields; }
    public boolean isFailOnDataLoss() { return failOnDataLoss; }
    public String getAddressResolverClass() { return addressResolverClass; }
    public String getObservationCollectorClass() { return observationCollectorClass; }
    public String getObservationRegistryProviderClass() { return observationRegistryProviderClass; }
    public boolean isLazyInitialization() { return lazyInitialization; }
    public String getScheduledExecutorService() { return scheduledExecutorService; }
    public String getNettyEventLoopGroup() { return nettyEventLoopGroup; }
    public String getNettyByteBufAllocator() { return nettyByteBufAllocator; }
    public String getNettyChannelCustomizer() { return nettyChannelCustomizer; }
    public String getNettyBootstrapCustomizer() { return nettyBootstrapCustomizer; }
    public String getEnvironmentId() { return environmentId; }
    public Long getRpcTimeoutMs() { return rpcTimeoutMs; }
    public Long getRequestedHeartbeatSeconds() { return requestedHeartbeatSeconds; }
    public Integer getRequestedMaxFrameSize() { return requestedMaxFrameSize; }
    public Integer getMaxFrameSizeBeforeAuthentication() { return maxFrameSizeBeforeAuthentication; }
    public Integer getMaxUncompressedSubEntryBatchSize() { return maxUncompressedSubEntryBatchSize; }
    public Integer getMaxUncompressedSizePerChunk() { return maxUncompressedSizePerChunk; }
    /** Configured SASL mechanism, or {@code null} for the client default (PLAIN). */
    public SaslMechanism getSaslMechanism() { return saslMechanism; }
    public boolean isOAuth2Enabled() { return oauth2TokenEndpointUri != null; }
    public String getOAuth2TokenEndpointUri() { return oauth2TokenEndpointUri; }
    public String getOAuth2ClientId() { return oauth2ClientId; }
    public String getOAuth2ClientSecret() { return oauth2ClientSecret; }
    public String getOAuth2GrantType() { return oauth2GrantType; }
    /** Extra token request parameters, keyed by (lowercased) parameter name, sorted. */
    public Map<String, String> getOAuth2Parameters() { return oauth2Parameters; }
    public String getOAuth2TlsTruststore() { return oauth2TlsTruststore; }
    public String getOAuth2TlsTruststorePassword() { return oauth2TlsTruststorePassword; }
    public List<String> getOAuth2TlsCiphers() { return oauth2TlsCiphers; }
    public List<String> getOAuth2TlsNamedGroups() { return oauth2TlsNamedGroups; }
    public Boolean getForceReplicaForConsumers() { return forceReplicaForConsumers; }
    public Boolean getForceLeaderForProducers() { return forceLeaderForProducers; }
    public Integer getLocatorConnectionCount() { return locatorConnectionCount; }
    public String getRecoveryBackOffDelayPolicy() { return recoveryBackOffDelayPolicy; }
    public String getTopologyUpdateBackOffDelayPolicy() { return topologyUpdateBackOffDelayPolicy; }
    public Integer getMaxProducersByConnection() { return maxProducersByConnection; }
    public Integer getMaxConsumersByConnection() { return maxConsumersByConnection; }
    public Integer getMaxTrackingConsumersByConnection() {
        return maxTrackingConsumersByConnection;
    }

    // ---- Getters: Source ----

    public StartingOffsetsMode getStartingOffsets() { return startingOffsets; }
    public Long getStartingOffset() { return startingOffset; }
    public Long getStartingTimestamp() { return startingTimestamp; }
    public Map<String, Long> getStartingOffsetsByTimestamp() { return startingOffsetsByTimestamp; }
    public StartingOffsetsByTimestampStrategy getStartingOffsetsByTimestampStrategy() {
        return startingOffsetsByTimestampStrategy;
    }
    public EndingOffsetsMode getEndingOffsets() { return endingOffsets; }
    public Long getEndingOffset() { return endingOffset; }
    public Long getEndingTimestamp() { return endingTimestamp; }
    public Map<String, Long> getEndingOffsetsByTimestamp() { return endingOffsetsByTimestamp; }
    public Long getMaxRecordsPerTrigger() { return maxRecordsPerTrigger; }
    public Long getMinOffsetsPerTrigger() { return minOffsetsPerTrigger; }
    public long getMaxTriggerDelayMs() { return maxTriggerDelayMs; }
    public Long getMaxBytesPerTrigger() { return maxBytesPerTrigger; }
    public Integer getMinPartitions() { return minPartitions; }
    public Long getMaxRecordsPerPartition() { return maxRecordsPerPartition; }
    public Boolean getStoreBrokerOffsets() { return storeBrokerOffsets; }

    /** @deprecated Use {@link #getStoreBrokerOffsets()}. */
    @Deprecated
    public Boolean getServerSideOffsetTracking() { return storeBrokerOffsets; }
    public List<String> getFilterValues() { return filterValues; }
    public boolean isFilterMatchUnfiltered() { return filterMatchUnfiltered; }
    public String getFilterPostFilterClass() { return filterPostFilterClass; }
    public boolean isFilterWarningOnMismatch() { return filterWarningOnMismatch; }
    public long getPollTimeoutMs() { return pollTimeoutMs; }
    public long getTailProbeCacheMs() { return tailProbeCacheMs; }
    public long getMaxWaitMs() { return maxWaitMs; }
    public long getCallbackEnqueueTimeoutMs() { return callbackEnqueueTimeoutMs; }
    public int getInitialCredits() { return initialCredits; }
    public int getQueueCapacity() { return queueCapacity; }
    public int getEstimatedMessageSizeBytes() { return estimatedMessageSizeBytes; }
    public boolean isSingleActiveConsumer() { return singleActiveConsumer; }

    // ---- Getters: Sink ----

    public String getProducerName() { return producerName; }
    public Long getPublisherConfirmTimeoutMs() { return publisherConfirmTimeoutMs; }
    public Integer getMaxInFlight() { return maxInFlight; }
    public long getEnqueueTimeoutMs() { return enqueueTimeoutMs; }
    public long getRecoveryWaitTimeoutMs() { return recoveryWaitTimeoutMs; }
    public Long getBatchPublishingDelayMs() { return batchPublishingDelayMs; }
    public CompressionType getCompression() { return compression; }
    public Integer getSubEntrySize() { return subEntrySize; }
    public Boolean getRetryOnRecovery() { return retryOnRecovery; }
    public Boolean getDynamicBatch() { return dynamicBatch; }
    public String getCompressionCodecFactoryClass() { return compressionCodecFactoryClass; }
    public RoutingStrategyType getRoutingStrategy() { return routingStrategy; }
    public String getHashFunctionClass() { return hashFunctionClass; }
    public String getPartitionerClass() { return partitionerClass; }
    public String getFilterValuePath() { return filterValuePath; }
    public String getFilterValueExtractorClass() { return filterValueExtractorClass; }
    public boolean isIgnoreUnknownColumns() { return ignoreUnknownColumns; }

    // ---- Getters: Resource management ----

    public long getEnvironmentIdleTimeoutMs() { return environmentIdleTimeoutMs; }

    // ---- Parsing helpers ----

    private static String lookupOption(Map<String, String> options, String key) {
        String value = options.get(key);
        if (value != null || options.containsKey(key)) {
            return value;
        }
        String lowerKey = key.toLowerCase(Locale.ROOT);
        value = options.get(lowerKey);
        if (value != null || options.containsKey(lowerKey)) {
            return value;
        }
        for (Map.Entry<String, String> entry : options.entrySet()) {
            if (entry.getKey() != null && entry.getKey().equalsIgnoreCase(key)) {
                return entry.getValue();
            }
        }
        return null;
    }

    private static String getString(Map<String, String> options, String key) {
        return lookupOption(options, key);
    }

    private static String getString(Map<String, String> options, String key, String defaultValue) {
        String value = lookupOption(options, key);
        return (value != null) ? value : defaultValue;
    }

    private static boolean getBoolean(Map<String, String> options, String key,
                                      boolean defaultValue) {
        String value = lookupOption(options, key);
        if (value == null) {
            return defaultValue;
        }
        String lower = value.trim().toLowerCase(Locale.ROOT);
        if ("true".equals(lower)) return true;
        if ("false".equals(lower)) return false;
        throw new IllegalArgumentException(
                "'" + key + "' must be 'true' or 'false', got: '" + value + "'");
    }

    private static Boolean parseStoreBrokerOffsetsWithDeprecationAlias(
            Map<String, String> options) {
        Boolean primary = getNullableBoolean(options, STORE_BROKER_OFFSETS);
        Boolean legacy = getNullableBoolean(options, SERVER_SIDE_OFFSET_TRACKING);
        if (legacy != null) {
            LOG.warn("Option '{}' is deprecated and will be removed in a future "
                            + "release; use '{}' instead. Note: this setting now controls "
                            + "only best-effort write-only telemetry and never affects query "
                            + "recovery.",
                    SERVER_SIDE_OFFSET_TRACKING, STORE_BROKER_OFFSETS);
            if (primary != null && !primary.equals(legacy)) {
                throw new IllegalArgumentException(
                        "Conflicting values for '" + STORE_BROKER_OFFSETS + "' (" + primary
                                + ") and deprecated alias '" + SERVER_SIDE_OFFSET_TRACKING
                                + "' (" + legacy + "); set only '" + STORE_BROKER_OFFSETS + "'.");
            }
            return primary != null ? primary : legacy;
        }
        return primary;
    }

    private void validateLimitsAndAuthentication() {
        requirePositive(REQUESTED_MAX_FRAME_SIZE, requestedMaxFrameSize);
        requirePositive(MAX_FRAME_SIZE_BEFORE_AUTHENTICATION, maxFrameSizeBeforeAuthentication);
        requirePositive(MAX_UNCOMPRESSED_SUB_ENTRY_BATCH_SIZE, maxUncompressedSubEntryBatchSize);
        requirePositive(MAX_UNCOMPRESSED_SIZE_PER_CHUNK, maxUncompressedSizePerChunk);
        if (maxUncompressedSubEntryBatchSize != null && maxUncompressedSizePerChunk != null
                && maxUncompressedSubEntryBatchSize > maxUncompressedSizePerChunk) {
            throw new IllegalArgumentException(
                    "'" + MAX_UNCOMPRESSED_SUB_ENTRY_BATCH_SIZE + "' (" +
                            maxUncompressedSubEntryBatchSize + ") must not exceed '" +
                            MAX_UNCOMPRESSED_SIZE_PER_CHUNK + "' (" +
                            maxUncompressedSizePerChunk + ")");
        }

        boolean anyOAuth2Setting = oauth2ClientId != null || oauth2ClientSecret != null
                || oauth2GrantType != null || !oauth2Parameters.isEmpty()
                || oauth2TlsTruststore != null || oauth2TlsTruststorePassword != null
                || !oauth2TlsCiphers.isEmpty() || !oauth2TlsNamedGroups.isEmpty();
        if (!isOAuth2Enabled()) {
            if (anyOAuth2Setting) {
                throw new IllegalArgumentException(
                        "'oauth2.*' options require '" + OAUTH2_TOKEN_ENDPOINT_URI + "'");
            }
            return;
        }
        if (oauth2ClientId == null || oauth2ClientSecret == null) {
            throw new IllegalArgumentException(
                    "'" + OAUTH2_TOKEN_ENDPOINT_URI + "' requires '" + OAUTH2_CLIENT_ID +
                            "' and '" + OAUTH2_CLIENT_SECRET + "'");
        }
        if (username != null || password != null) {
            throw new IllegalArgumentException(
                    "'" + USERNAME + "'/'" + PASSWORD + "' cannot be combined with '" +
                            OAUTH2_TOKEN_ENDPOINT_URI + "': the token is the credential");
        }
        if (saslMechanism != null && saslMechanism != SaslMechanism.PLAIN) {
            throw new IllegalArgumentException(
                    "'" + SASL_MECHANISM + "' must be 'plain' when '" +
                            OAUTH2_TOKEN_ENDPOINT_URI + "' is set, got: '" +
                            saslMechanism.name().toLowerCase(Locale.ROOT) + "'");
        }
        java.net.URI tokenEndpoint;
        try {
            tokenEndpoint = new java.net.URI(oauth2TokenEndpointUri);
        } catch (java.net.URISyntaxException e) {
            throw new IllegalArgumentException(
                    "'" + OAUTH2_TOKEN_ENDPOINT_URI + "' is not a valid URI", e);
        }
        String scheme = tokenEndpoint.getScheme() == null
                ? "" : tokenEndpoint.getScheme().toLowerCase(Locale.ROOT);
        if (!"https".equals(scheme) && !"http".equals(scheme)) {
            throw new IllegalArgumentException(
                    "'" + OAUTH2_TOKEN_ENDPOINT_URI + "' must be an http or https URI");
        }
        boolean tokenTlsSettings = oauth2TlsTruststore != null
                || oauth2TlsTruststorePassword != null
                || !oauth2TlsCiphers.isEmpty() || !oauth2TlsNamedGroups.isEmpty();
        if (tokenTlsSettings && !"https".equals(scheme)) {
            throw new IllegalArgumentException(
                    "'oauth2.tls.*' options require an https '" + OAUTH2_TOKEN_ENDPOINT_URI + "'");
        }
        if (oauth2TlsTruststorePassword != null && oauth2TlsTruststore == null) {
            throw new IllegalArgumentException(
                    "'" + OAUTH2_TLS_TRUSTSTORE_PASSWORD + "' requires '" +
                            OAUTH2_TLS_TRUSTSTORE + "'");
        }
        if (!oauth2TlsNamedGroups.isEmpty() && Runtime.version().feature() < 20) {
            throw new IllegalArgumentException(
                    "'" + OAUTH2_TLS_NAMED_GROUPS + "' requires Java 20 or later, running on Java " +
                            Runtime.version().feature());
        }
    }

    private static void requirePositive(String key, Integer value) {
        if (value != null && value <= 0) {
            throw new IllegalArgumentException("'" + key + "' must be > 0, got: " + value);
        }
    }

    private static SaslMechanism parseSaslMechanism(String value) {
        if (value == null || value.isBlank()) {
            return null;
        }
        try {
            return SaslMechanism.valueOf(value.trim().toUpperCase(Locale.ROOT));
        } catch (IllegalArgumentException e) {
            throw new IllegalArgumentException(
                    "'" + SASL_MECHANISM + "' must be one of 'plain', 'external', 'anonymous', " +
                            "got: '" + value + "'");
        }
    }

    private static Map<String, String> parseOAuth2Parameters(Map<String, String> normalized) {
        String prefix = OAUTH2_PARAMETER_PREFIX.toLowerCase(Locale.ROOT);
        TreeMap<String, String> parameters = new TreeMap<>();
        normalized.forEach((key, value) -> {
            if (key.startsWith(prefix) && key.length() > prefix.length() && value != null) {
                parameters.put(key.substring(prefix.length()), value);
            }
        });
        return Collections.unmodifiableMap(parameters);
    }

    private static Boolean getNullableBoolean(Map<String, String> options, String key) {
        String value = lookupOption(options, key);
        if (value == null) {
            return null;
        }
        String lower = value.trim().toLowerCase(Locale.ROOT);
        if ("true".equals(lower)) return Boolean.TRUE;
        if ("false".equals(lower)) return Boolean.FALSE;
        throw new IllegalArgumentException(
                "'" + key + "' must be 'true' or 'false', got: '" + value + "'");
    }

    private static Long getLong(Map<String, String> options, String key) {
        String value = lookupOption(options, key);
        if (value == null) {
            return null;
        }
        try {
            return Long.parseLong(value.trim());
        } catch (NumberFormatException e) {
            throw new IllegalArgumentException(
                    "'" + key + "' must be a valid long, got: '" + value + "'");
        }
    }

    private static long getLongPrimitive(Map<String, String> options, String key,
                                         long defaultValue) {
        Long value = getLong(options, key);
        return (value != null) ? value : defaultValue;
    }

    private static Integer getInteger(Map<String, String> options, String key) {
        String value = lookupOption(options, key);
        if (value == null) {
            return null;
        }
        try {
            return Integer.parseInt(value.trim());
        } catch (NumberFormatException e) {
            throw new IllegalArgumentException(
                    "'" + key + "' must be a valid integer, got: '" + value + "'");
        }
    }

    private static int getIntPrimitive(Map<String, String> options, String key, int defaultValue) {
        Integer value = getInteger(options, key);
        return (value != null) ? value : defaultValue;
    }

    private static <T> T parseEnum(Map<String, String> options, String key,
                                   java.util.function.Function<String, T> parser, T defaultValue) {
        String value = lookupOption(options, key);
        if (value == null) {
            return defaultValue;
        }
        return parser.apply(value.trim());
    }

    private static Set<MetadataField> parseMetadataFields(String value) {
        if (value == null || value.trim().isEmpty()) {
            return Collections.emptySet();
        }
        return Arrays.stream(value.split(","))
                .map(String::trim)
                .filter(s -> !s.isEmpty())
                .map(MetadataField::fromString)
                .collect(Collectors.toCollection(() -> EnumSet.noneOf(MetadataField.class)));
    }

    /**
     * Parse a duration string (e.g. "15m", "5s", "1000") to milliseconds.
     * Supports suffixes: ms, s, m, h. Plain numbers are treated as milliseconds.
     */
    private static long parseDurationMs(Map<String, String> options, String key, long defaultValue) {
        String value = lookupOption(options, key);
        if (value == null) {
            return defaultValue;
        }
        value = value.trim().toLowerCase(Locale.ROOT);
        try {
            if (value.endsWith("ms")) {
                return Long.parseLong(value.substring(0, value.length() - 2).trim());
            } else if (value.endsWith("h")) {
                return Long.parseLong(value.substring(0, value.length() - 1).trim()) * 3600_000L;
            } else if (value.endsWith("m")) {
                return Long.parseLong(value.substring(0, value.length() - 1).trim()) * 60_000L;
            } else if (value.endsWith("s")) {
                return Long.parseLong(value.substring(0, value.length() - 1).trim()) * 1000L;
            } else {
                return Long.parseLong(value);
            }
        } catch (NumberFormatException e) {
            throw new IllegalArgumentException(
                    "'" + key + "' must be a valid duration (e.g. '5s', '15m', '1000'), got: '" +
                            lookupOption(options, key) + "'");
        }
    }

    /**
     * Parse a JSON map of string to long, e.g. {@code {"stream-0": 1000, "stream-1": 2000}}.
     * Returns null if value is null or empty.
     */
    private static Map<String, Long> parseJsonLongMap(String value) {
        if (value == null || value.trim().isEmpty()) {
            return null;
        }
        value = value.trim();
        if (!value.startsWith("{") || !value.endsWith("}")) {
            throw new IllegalArgumentException(
                    "Expected JSON object, got: '" + value + "'");
        }
        String inner = value.substring(1, value.length() - 1).trim();
        if (inner.isEmpty()) {
            return Collections.emptyMap();
        }
        Map<String, Long> result = new LinkedHashMap<>();
        // Simple JSON parser for {"key": value, ...} where values are longs
        for (String pair : splitJsonPairs(inner)) {
            pair = pair.trim();
            int colonIdx = pair.indexOf(':');
            if (colonIdx < 0) {
                throw new IllegalArgumentException(
                        "Invalid JSON entry (missing ':'): '" + pair + "'");
            }
            String key = pair.substring(0, colonIdx).trim();
            String val = pair.substring(colonIdx + 1).trim();
            // Remove quotes from key
            if (key.startsWith("\"") && key.endsWith("\"")) {
                key = unescapeJsonString(key.substring(1, key.length() - 1));
            }
            try {
                result.put(key, Long.parseLong(val));
            } catch (NumberFormatException e) {
                throw new IllegalArgumentException(
                        "Invalid numeric value for key '" + key + "': '" + val + "'");
            }
        }
        return Collections.unmodifiableMap(result);
    }

    private static List<String> splitJsonPairs(String inner) {
        List<String> pairs = new ArrayList<>();
        int depth = 0;
        boolean inQuote = false;
        int start = 0;
        for (int i = 0; i < inner.length(); i++) {
            char c = inner.charAt(i);
            if (c == '"' && !isEscapedByOddBackslashes(inner, i)) {
                inQuote = !inQuote;
            } else if (!inQuote) {
                if (c == '{') depth++;
                else if (c == '}') depth--;
                else if (c == ',' && depth == 0) {
                    pairs.add(inner.substring(start, i));
                    start = i + 1;
                }
            }
        }
        if (start < inner.length()) {
            pairs.add(inner.substring(start));
        }
        return pairs;
    }

    private static boolean isEscapedByOddBackslashes(String s, int index) {
        int backslashCount = 0;
        for (int i = index - 1; i >= 0 && s.charAt(i) == '\\'; i--) {
            backslashCount++;
        }
        return (backslashCount & 1) == 1;
    }

    private static String unescapeJsonString(String s) {
        StringBuilder out = new StringBuilder(s.length());
        for (int i = 0; i < s.length(); i++) {
            char c = s.charAt(i);
            if (c != '\\') {
                out.append(c);
                continue;
            }
            if (i + 1 >= s.length()) {
                throw new IllegalArgumentException("Malformed escaped JSON key");
            }
            char esc = s.charAt(++i);
            switch (esc) {
                case '"' -> out.append('"');
                case '\\' -> out.append('\\');
                case '/' -> out.append('/');
                case 'b' -> out.append('\b');
                case 'f' -> out.append('\f');
                case 'n' -> out.append('\n');
                case 'r' -> out.append('\r');
                case 't' -> out.append('\t');
                case 'u' -> {
                    if (i + 4 >= s.length()) {
                        throw new IllegalArgumentException("Malformed unicode escape in JSON key");
                    }
                    String hex = s.substring(i + 1, i + 5);
                    try {
                        out.append((char) Integer.parseInt(hex, 16));
                    } catch (NumberFormatException e) {
                        throw new IllegalArgumentException(
                                "Malformed unicode escape in JSON key", e);
                    }
                    i += 4;
                }
                default -> throw new IllegalArgumentException("Malformed escaped JSON key");
            }
        }
        return out.toString();
    }

    private static List<String> parseCommaSeparated(String value) {
        if (value == null || value.trim().isEmpty()) {
            return Collections.emptyList();
        }
        return Arrays.stream(value.split(","))
                .map(String::trim)
                .filter(s -> !s.isEmpty())
                .toList();
    }

    private static Map<String, String> normalizeOptions(Map<String, String> options) {
        TreeMap<String, String> normalized = new TreeMap<>();
        if (options == null) {
            return Collections.emptyMap();
        }
        for (Map.Entry<String, String> entry : options.entrySet()) {
            String key = entry.getKey();
            if (key == null || key.isBlank()) {
                continue;
            }
            normalized.put(key.toLowerCase(Locale.ROOT), entry.getValue());
        }
        return Collections.unmodifiableMap(normalized);
    }
}
