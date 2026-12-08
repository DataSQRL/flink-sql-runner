/*
 * Copyright © 2026 DataSQRL (contact@datasqrl.com)
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package org.apache.flink.streaming.connectors.kafka.table;

import org.apache.flink.annotation.Internal;
import org.apache.flink.annotation.VisibleForTesting;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.serialization.DeserializationSchema;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.api.connector.source.Boundedness;
import org.apache.flink.api.connector.source.Source;
import org.apache.flink.api.connector.source.util.ratelimit.RateLimiterStrategy;
import org.apache.flink.connector.kafka.source.KafkaPropertiesUtil;
import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.connector.kafka.source.KafkaSourceBuilder;
import org.apache.flink.connector.kafka.source.enumerator.KafkaSourceEnumState;
import org.apache.flink.connector.kafka.source.enumerator.initializer.NoStoppingOffsetsInitializer;
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer;
import org.apache.flink.connector.kafka.source.reader.deserializer.KafkaRecordDeserializationSchema;
import org.apache.flink.connector.kafka.source.split.KafkaPartitionSplit;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.datastream.DataStreamSource;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.connectors.kafka.config.BoundedMode;
import org.apache.flink.streaming.connectors.kafka.config.StartupMode;
import org.apache.flink.streaming.connectors.kafka.table.DynamicKafkaDeserializationSchema.MetadataConverter;
import org.apache.flink.table.api.DataTypes;
import org.apache.flink.table.connector.ChangelogMode;
import org.apache.flink.table.connector.Projection;
import org.apache.flink.table.connector.ProviderContext;
import org.apache.flink.table.connector.format.DecodingFormat;
import org.apache.flink.table.connector.source.DataStreamScanProvider;
import org.apache.flink.table.connector.source.DynamicTableSource;
import org.apache.flink.table.connector.source.ScanTableSource;
import org.apache.flink.table.connector.source.abilities.SupportsReadingMetadata;
import org.apache.flink.table.connector.source.abilities.SupportsSourceWatermark;
import org.apache.flink.table.connector.source.abilities.SupportsWatermarkPushDown;
import org.apache.flink.table.data.GenericArrayData;
import org.apache.flink.table.data.GenericMapData;
import org.apache.flink.table.data.GenericRowData;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.data.StringData;
import org.apache.flink.table.data.TimestampData;
import org.apache.flink.table.types.DataType;
import org.apache.flink.table.watermark.WatermarkParams;
import org.apache.flink.util.Preconditions;

import com.datasqrl.flinkrunner.connector.kafka.AssignmentRecordingSource;
import com.datasqrl.flinkrunner.connector.kafka.DeserFailureHandler;
import com.datasqrl.flinkrunner.connector.kafka.KafkaAdminIdleAdvanceReadinessChecker;
import com.datasqrl.flinkrunner.connector.kafka.KafkaFetchPositions;
import com.datasqrl.flinkrunner.connector.kafka.KafkaRecordTimestampWatermarkStrategy;
import com.datasqrl.flinkrunner.connector.kafka.RateLimitedSource;
import com.datasqrl.flinkrunner.connector.kafka.SourceWatermarkOptions.SourceWatermarkConfig;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.OffsetResetStrategy;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.header.Header;

import javax.annotation.Nullable;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Properties;
import java.util.UUID;
import java.util.regex.Pattern;
import java.util.stream.Collectors;
import java.util.stream.IntStream;
import java.util.stream.Stream;

/** A version-agnostic Kafka {@link ScanTableSource}. */
@Internal
public class SafeKafkaDynamicSource
        implements ScanTableSource,
                SupportsReadingMetadata,
                SupportsSourceWatermark,
                SupportsWatermarkPushDown {

    private static final String KAFKA_TRANSFORMATION = "kafka";

    // --------------------------------------------------------------------------------------------
    // Mutable attributes
    // --------------------------------------------------------------------------------------------

    /** Data type that describes the final output of the source. */
    protected DataType producedDataType;

    /** Metadata that is appended at the end of a physical source row. */
    protected List<String> metadataKeys;

    /** Watermark strategy that is used to generate per-partition watermark. */
    protected @Nullable WatermarkStrategy<RowData> watermarkStrategy;

    /** Whether to use Kafka record timestamps to generate source watermarks. */
    protected boolean sourceWatermarkEnabled;

    /**
     * Flink's watermark options for source watermarks: emit strategy, idle timeout and alignment.
     * The planner applies them to the watermarks it pushes down, but leaves a source watermark to
     * the source.
     */
    protected final WatermarkParams sourceWatermarkParams;

    /** Adaptive source watermark configuration. */
    protected final SourceWatermarkConfig sourceWatermarkConfig;

    // --------------------------------------------------------------------------------------------
    // Format attributes
    // --------------------------------------------------------------------------------------------

    private static final String VALUE_METADATA_PREFIX = "value.";

    /** Data type to configure the formats. */
    protected final DataType physicalDataType;

    /** Optional format for decoding keys from Kafka. */
    protected final @Nullable DecodingFormat<DeserializationSchema<RowData>> keyDecodingFormat;

    /** Format for decoding values from Kafka. */
    protected final DecodingFormat<DeserializationSchema<RowData>> valueDecodingFormat;

    /** Indices that determine the key fields and the target position in the produced row. */
    protected final int[] keyProjection;

    /** Indices that determine the value fields and the target position in the produced row. */
    protected final int[] valueProjection;

    /** Prefix that needs to be removed from fields when constructing the physical data type. */
    protected final @Nullable String keyPrefix;

    // --------------------------------------------------------------------------------------------
    // Kafka-specific attributes
    // --------------------------------------------------------------------------------------------

    /** The Kafka topics to consume. */
    protected final List<String> topics;

    /** The Kafka topic pattern to consume. */
    protected final Pattern topicPattern;

    /** Properties for the Kafka consumer. */
    protected final Properties properties;

    /**
     * The startup mode for the contained consumer (default is {@link StartupMode#GROUP_OFFSETS}).
     */
    protected final StartupMode startupMode;

    /**
     * Specific startup offsets; only relevant when startup mode is {@link
     * StartupMode#SPECIFIC_OFFSETS}.
     */
    protected final Map<TopicPartition, Long> specificStartupOffsets;

    /**
     * The start timestamp to locate partition offsets; only relevant when startup mode is {@link
     * StartupMode#TIMESTAMP}.
     */
    protected final long startupTimestampMillis;

    /** The bounded mode for the contained consumer (default is an unbounded data stream). */
    protected final BoundedMode boundedMode;

    /**
     * Specific end offsets; only relevant when bounded mode is {@link
     * BoundedMode#SPECIFIC_OFFSETS}.
     */
    protected final Map<TopicPartition, Long> specificBoundedOffsets;

    /**
     * The bounded timestamp to locate partition offsets; only relevant when bounded mode is {@link
     * BoundedMode#TIMESTAMP}.
     */
    protected final long boundedTimestampMillis;

    /** Flag to determine source mode. In upsert mode, it will keep the tombstone message. * */
    protected final boolean upsertMode;

    /**
     * Whether to read the key fields from the value instead of decoding the record key, when the
     * value contains every key field. Ignored in upsert mode, which always decodes the key.
     */
    protected final boolean keyFieldsFromValue;

    protected final String tableIdentifier;

    /** Parallelism of the physical Kafka consumer. * */
    protected final @Nullable Integer parallelism;

    protected final DeserFailureHandler deserFailureHandler;

    /** Maximum records per second emitted by this source. */
    protected final Optional<Integer> rateLimitRecordsPerSecond;

    public SafeKafkaDynamicSource(
            DataType physicalDataType,
            @Nullable DecodingFormat<DeserializationSchema<RowData>> keyDecodingFormat,
            DecodingFormat<DeserializationSchema<RowData>> valueDecodingFormat,
            int[] keyProjection,
            int[] valueProjection,
            @Nullable String keyPrefix,
            @Nullable List<String> topics,
            @Nullable Pattern topicPattern,
            Properties properties,
            StartupMode startupMode,
            Map<TopicPartition, Long> specificStartupOffsets,
            long startupTimestampMillis,
            BoundedMode boundedMode,
            Map<TopicPartition, Long> specificBoundedOffsets,
            long boundedTimestampMillis,
            boolean upsertMode,
            boolean keyFieldsFromValue,
            String tableIdentifier,
            @Nullable Integer parallelism,
            DeserFailureHandler deserFailureHandler,
            Optional<Integer> rateLimitRecordsPerSecond,
            WatermarkParams sourceWatermarkParams,
            SourceWatermarkConfig sourceWatermarkConfig) {
        // Format attributes
        this.physicalDataType =
                Preconditions.checkNotNull(
                        physicalDataType, "Physical data type must not be null.");
        this.keyDecodingFormat = keyDecodingFormat;
        this.valueDecodingFormat =
                Preconditions.checkNotNull(
                        valueDecodingFormat, "Value decoding format must not be null.");
        this.keyProjection =
                Preconditions.checkNotNull(keyProjection, "Key projection must not be null.");
        this.valueProjection =
                Preconditions.checkNotNull(valueProjection, "Value projection must not be null.");
        this.keyPrefix = keyPrefix;
        // Mutable attributes
        this.producedDataType = physicalDataType;
        this.metadataKeys = Collections.emptyList();
        this.watermarkStrategy = null;
        this.sourceWatermarkEnabled = false;
        // Kafka-specific attributes
        Preconditions.checkArgument(
                (topics != null && topicPattern == null)
                        || (topics == null && topicPattern != null),
                "Either Topic or Topic Pattern must be set for source.");
        this.topics = topics;
        this.topicPattern = topicPattern;
        this.properties = Preconditions.checkNotNull(properties, "Properties must not be null.");
        this.startupMode =
                Preconditions.checkNotNull(startupMode, "Startup mode must not be null.");
        this.specificStartupOffsets =
                Preconditions.checkNotNull(
                        specificStartupOffsets, "Specific offsets must not be null.");
        this.startupTimestampMillis = startupTimestampMillis;
        this.boundedMode =
                Preconditions.checkNotNull(boundedMode, "Bounded mode must not be null.");
        this.specificBoundedOffsets =
                Preconditions.checkNotNull(
                        specificBoundedOffsets, "Specific bounded offsets must not be null.");
        this.boundedTimestampMillis = boundedTimestampMillis;
        this.upsertMode = upsertMode;
        this.keyFieldsFromValue = keyFieldsFromValue;
        this.tableIdentifier = tableIdentifier;
        this.parallelism = parallelism;
        this.deserFailureHandler = deserFailureHandler;
        this.rateLimitRecordsPerSecond =
                Preconditions.checkNotNull(
                        rateLimitRecordsPerSecond, "Rate limit must not be null.");
        this.sourceWatermarkParams =
                Preconditions.checkNotNull(
                        sourceWatermarkParams, "Source watermark parameters must not be null.");
        this.sourceWatermarkConfig =
                Preconditions.checkNotNull(
                        sourceWatermarkConfig, "Source watermark configuration must not be null.");
    }

    @Override
    public ChangelogMode getChangelogMode() {
        return valueDecodingFormat.getChangelogMode();
    }

    @Override
    public ScanRuntimeProvider getScanRuntimeProvider(ScanContext context) {
        final DeserializationSchema<RowData> keyDeserialization =
                createDeserialization(context, keyDecodingFormat, keyProjection, keyPrefix);

        final DeserializationSchema<RowData> valueDeserialization =
                createDeserialization(context, valueDecodingFormat, valueProjection, null);

        final TypeInformation<RowData> producedTypeInfo =
                context.createTypeInformation(producedDataType);

        // Idle advancement asks the consumer how far it has fetched, under a name of this source's.
        final Properties consumerProperties =
                isIdleAdvanceEnabled()
                        ? KafkaFetchPositions.publishing(properties, UUID.randomUUID().toString())
                        : properties;

        final Source<RowData, ?, ?> kafkaSource =
                createKafkaSource(
                        keyDeserialization,
                        valueDeserialization,
                        producedTypeInfo,
                        consumerProperties);

        return new DataStreamScanProvider() {
            @Override
            public DataStream<RowData> produceDataStream(
                    ProviderContext providerContext, StreamExecutionEnvironment execEnv) {
                final WatermarkStrategy<RowData> watermarkStrategy =
                        getWatermarkStrategy(consumerProperties);
                DataStreamSource<RowData> sourceStream =
                        execEnv.fromSource(
                                kafkaSource,
                                watermarkStrategy,
                                "KafkaSource-" + tableIdentifier,
                                producedTypeInfo);
                providerContext.generateUid(KAFKA_TRANSFORMATION).ifPresent(sourceStream::uid);
                return sourceStream;
            }

            @Override
            public boolean isBounded() {
                return kafkaSource.getBoundedness() == Boundedness.BOUNDED;
            }

            @Override
            public Optional<Integer> getParallelism() {
                return Optional.ofNullable(parallelism);
            }
        };
    }

    @Override
    public Map<String, DataType> listReadableMetadata() {
        final Map<String, DataType> metadataMap = new LinkedHashMap<>();

        // according to convention, the order of the final row must be
        // PHYSICAL + FORMAT METADATA + CONNECTOR METADATA
        // where the format metadata has highest precedence

        // add value format metadata with prefix
        valueDecodingFormat
                .listReadableMetadata()
                .forEach((key, value) -> metadataMap.put(VALUE_METADATA_PREFIX + key, value));

        // add connector metadata
        Stream.of(ReadableMetadata.values())
                .forEachOrdered(m -> metadataMap.putIfAbsent(m.key, m.dataType));

        return metadataMap;
    }

    @Override
    public void applyReadableMetadata(List<String> metadataKeys, DataType producedDataType) {
        // separate connector and format metadata
        final List<String> formatMetadataKeys =
                metadataKeys.stream()
                        .filter(k -> k.startsWith(VALUE_METADATA_PREFIX))
                        .collect(Collectors.toList());
        final List<String> connectorMetadataKeys = new ArrayList<>(metadataKeys);
        connectorMetadataKeys.removeAll(formatMetadataKeys);

        // push down format metadata
        final Map<String, DataType> formatMetadata = valueDecodingFormat.listReadableMetadata();
        if (formatMetadata.size() > 0) {
            final List<String> requestedFormatMetadataKeys =
                    formatMetadataKeys.stream()
                            .map(k -> k.substring(VALUE_METADATA_PREFIX.length()))
                            .collect(Collectors.toList());
            valueDecodingFormat.applyReadableMetadata(requestedFormatMetadataKeys);
        }

        this.metadataKeys = connectorMetadataKeys;
        this.producedDataType = producedDataType;
    }

    @Override
    public boolean supportsMetadataProjection() {
        return false;
    }

    @Override
    public void applyWatermark(WatermarkStrategy<RowData> watermarkStrategy) {
        this.watermarkStrategy = watermarkStrategy;
    }

    @Override
    public void applySourceWatermark() {
        this.sourceWatermarkEnabled = true;
    }

    @Override
    public DynamicTableSource copy() {
        final SafeKafkaDynamicSource copy =
                new SafeKafkaDynamicSource(
                        physicalDataType,
                        keyDecodingFormat,
                        valueDecodingFormat,
                        keyProjection,
                        valueProjection,
                        keyPrefix,
                        topics,
                        topicPattern,
                        properties,
                        startupMode,
                        specificStartupOffsets,
                        startupTimestampMillis,
                        boundedMode,
                        specificBoundedOffsets,
                        boundedTimestampMillis,
                        upsertMode,
                        keyFieldsFromValue,
                        tableIdentifier,
                        parallelism,
                        deserFailureHandler,
                        rateLimitRecordsPerSecond,
                        sourceWatermarkParams,
                        sourceWatermarkConfig);
        copy.producedDataType = producedDataType;
        copy.metadataKeys = metadataKeys;
        copy.watermarkStrategy = watermarkStrategy;
        copy.sourceWatermarkEnabled = sourceWatermarkEnabled;
        return copy;
    }

    @Override
    public String asSummaryString() {
        return "Kafka table source";
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) {
            return true;
        }
        if (o == null || getClass() != o.getClass()) {
            return false;
        }
        final SafeKafkaDynamicSource that = (SafeKafkaDynamicSource) o;
        return Objects.equals(producedDataType, that.producedDataType)
                && Objects.equals(metadataKeys, that.metadataKeys)
                && Objects.equals(physicalDataType, that.physicalDataType)
                && Objects.equals(keyDecodingFormat, that.keyDecodingFormat)
                && Objects.equals(valueDecodingFormat, that.valueDecodingFormat)
                && Arrays.equals(keyProjection, that.keyProjection)
                && Arrays.equals(valueProjection, that.valueProjection)
                && Objects.equals(keyPrefix, that.keyPrefix)
                && Objects.equals(topics, that.topics)
                && Objects.equals(String.valueOf(topicPattern), String.valueOf(that.topicPattern))
                && Objects.equals(properties, that.properties)
                && startupMode == that.startupMode
                && Objects.equals(specificStartupOffsets, that.specificStartupOffsets)
                && startupTimestampMillis == that.startupTimestampMillis
                && boundedMode == that.boundedMode
                && Objects.equals(specificBoundedOffsets, that.specificBoundedOffsets)
                && boundedTimestampMillis == that.boundedTimestampMillis
                && Objects.equals(upsertMode, that.upsertMode)
                && keyFieldsFromValue == that.keyFieldsFromValue
                && Objects.equals(tableIdentifier, that.tableIdentifier)
                && Objects.equals(watermarkStrategy, that.watermarkStrategy)
                && sourceWatermarkEnabled == that.sourceWatermarkEnabled
                && Objects.equals(sourceWatermarkParams, that.sourceWatermarkParams)
                && Objects.equals(sourceWatermarkConfig, that.sourceWatermarkConfig)
                && Objects.equals(rateLimitRecordsPerSecond, that.rateLimitRecordsPerSecond)
                && Objects.equals(parallelism, that.parallelism);
    }

    @Override
    public int hashCode() {
        return Objects.hash(
                producedDataType,
                metadataKeys,
                physicalDataType,
                keyDecodingFormat,
                valueDecodingFormat,
                Arrays.hashCode(keyProjection),
                Arrays.hashCode(valueProjection),
                keyPrefix,
                topics,
                topicPattern,
                properties,
                startupMode,
                specificStartupOffsets,
                startupTimestampMillis,
                boundedMode,
                specificBoundedOffsets,
                boundedTimestampMillis,
                upsertMode,
                keyFieldsFromValue,
                tableIdentifier,
                watermarkStrategy,
                sourceWatermarkEnabled,
                sourceWatermarkParams,
                sourceWatermarkConfig,
                rateLimitRecordsPerSecond,
                parallelism);
    }

    // --------------------------------------------------------------------------------------------

    protected Source<RowData, KafkaPartitionSplit, KafkaSourceEnumState> createKafkaSource(
            DeserializationSchema<RowData> keyDeserialization,
            DeserializationSchema<RowData> valueDeserialization,
            TypeInformation<RowData> producedTypeInfo,
            Properties consumerProperties) {
        KafkaConnectorOptionsUtil.validateAndNormalizeAutoOffsetResetStrategy(consumerProperties);

        final KafkaRecordDeserializationSchema<RowData> kafkaDeserializer =
                createKafkaDeserializationSchema(
                        keyDeserialization, valueDeserialization, producedTypeInfo);

        final KafkaSourceBuilder<RowData> kafkaSourceBuilder = KafkaSource.builder();

        if (topics != null) {
            kafkaSourceBuilder.setTopics(topics);
        } else {
            kafkaSourceBuilder.setTopicPattern(topicPattern);
        }

        kafkaSourceBuilder.setStartingOffsets(getStartingOffsetsInitializer());

        switch (boundedMode) {
            case UNBOUNDED:
                kafkaSourceBuilder.setUnbounded(new NoStoppingOffsetsInitializer());
                break;
            case LATEST:
                kafkaSourceBuilder.setBounded(OffsetsInitializer.latest());
                break;
            case GROUP_OFFSETS:
                kafkaSourceBuilder.setBounded(OffsetsInitializer.committedOffsets());
                break;
            case SPECIFIC_OFFSETS:
                Map<TopicPartition, Long> offsets = new HashMap<>();
                specificBoundedOffsets.forEach(
                        (tp, offset) ->
                                offsets.put(
                                        new TopicPartition(tp.topic(), tp.partition()), offset));
                kafkaSourceBuilder.setBounded(OffsetsInitializer.offsets(offsets));
                break;
            case TIMESTAMP:
                kafkaSourceBuilder.setBounded(OffsetsInitializer.timestamp(boundedTimestampMillis));
                break;
        }

        kafkaSourceBuilder.setProperties(consumerProperties).setDeserializer(kafkaDeserializer);

        Source<RowData, KafkaPartitionSplit, KafkaSourceEnumState> kafkaSource =
                kafkaSourceBuilder.build();
        if (isIdleAdvanceEnabled()) {
            // Idle advancement needs the partitions of splits that have not produced a row.
            kafkaSource = new AssignmentRecordingSource<>(kafkaSource);
        }

        if (rateLimitRecordsPerSecond.isPresent()) {
            kafkaSource =
                    new RateLimitedSource<>(
                            kafkaSource,
                            recordsPerSecondRateLimiterStrategy(rateLimitRecordsPerSecond.get()));
        }

        return kafkaSource;
    }

    @SuppressWarnings("unchecked")
    private static RateLimiterStrategy<KafkaPartitionSplit> recordsPerSecondRateLimiterStrategy(
            int recordsPerSecond) {
        return RateLimiterStrategy.perSecond(recordsPerSecond);
    }

    @VisibleForTesting
    WatermarkStrategy<RowData> getWatermarkStrategy(Properties consumerProperties) {
        // The planner has already aligned a watermark it pushed down.
        if (watermarkStrategy != null) {
            return watermarkStrategy;
        }

        if (sourceWatermarkEnabled) {
            boolean idleAdvanceEnabled = isIdleAdvanceEnabled();
            WatermarkStrategy<RowData> sourceWatermarkStrategy =
                    new KafkaRecordTimestampWatermarkStrategy(
                            sourceWatermarkParams.getEmitStrategy(),
                            sourceWatermarkConfig,
                            idleAdvanceEnabled
                                    ? new KafkaAdminIdleAdvanceReadinessChecker(
                                            consumerProperties, topics, sourceWatermarkConfig)
                                    : null);

            // Only apply Flink idleness when idle advancement is disabled, otherwise the source
            // may be marked idle before this strategy can emit wall-clock-derived watermarks.
            if (sourceWatermarkParams.getSourceIdleTimeout() > 0 && !idleAdvanceEnabled) {
                sourceWatermarkStrategy =
                        sourceWatermarkStrategy.withIdleness(
                                Duration.ofMillis(sourceWatermarkParams.getSourceIdleTimeout()));
            }

            // Flink pauses the splits that are too far ahead of the group; the strategy stops
            // counting idle time while a split is paused.
            if (sourceWatermarkParams.alignWatermarkEnabled()) {
                sourceWatermarkStrategy =
                        sourceWatermarkStrategy.withWatermarkAlignment(
                                sourceWatermarkParams.getAlignGroupName(),
                                sourceWatermarkParams.getAlignMaxDrift(),
                                sourceWatermarkParams.getAlignUpdateInterval());
            }

            return sourceWatermarkStrategy;
        }

        return WatermarkStrategy.noWatermarks();
    }

    /** Whether {@link #getWatermarkStrategy} uses source watermarks with idle advancement. */
    private boolean isIdleAdvanceEnabled() {
        return watermarkStrategy == null
                && sourceWatermarkEnabled
                && sourceWatermarkConfig.idleAdvanceTimeoutMillis() > 0;
    }

    private OffsetsInitializer getStartingOffsetsInitializer() {
        final OffsetsInitializer startingOffsetsInitializer;
        switch (startupMode) {
            case EARLIEST:
                startingOffsetsInitializer = OffsetsInitializer.earliest();
                break;
            case LATEST:
                startingOffsetsInitializer = OffsetsInitializer.latest();
                break;
            case GROUP_OFFSETS:
                String offsetResetConfig =
                        properties.getProperty(
                                ConsumerConfig.AUTO_OFFSET_RESET_CONFIG,
                                OffsetResetStrategy.NONE.name());
                OffsetResetStrategy offsetResetStrategy =
                        KafkaPropertiesUtil.getResetStrategy(offsetResetConfig);
                startingOffsetsInitializer =
                        OffsetsInitializer.committedOffsets(offsetResetStrategy);
                break;
            case SPECIFIC_OFFSETS:
                Map<TopicPartition, Long> offsets = new HashMap<>();
                specificStartupOffsets.forEach(
                        (tp, offset) ->
                                offsets.put(
                                        new TopicPartition(tp.topic(), tp.partition()), offset));
                startingOffsetsInitializer = OffsetsInitializer.offsets(offsets);
                break;
            case TIMESTAMP:
                startingOffsetsInitializer = OffsetsInitializer.timestamp(startupTimestampMillis);
                break;
            default:
                throw new IllegalStateException("Unsupported startup mode: " + startupMode);
        }

        return startingOffsetsInitializer;
    }

    KafkaRecordDeserializationSchema<RowData> createKafkaDeserializationSchema(
            DeserializationSchema<RowData> keyDeserialization,
            DeserializationSchema<RowData> valueDeserialization,
            TypeInformation<RowData> producedTypeInfo) {
        final MetadataConverter[] metadataConverters =
                metadataKeys.stream()
                        .map(
                                k ->
                                        Stream.of(ReadableMetadata.values())
                                                .filter(rm -> rm.key.equals(k))
                                                .findFirst()
                                                .orElseThrow(IllegalStateException::new))
                        .map(m -> m.converter)
                        .toArray(MetadataConverter[]::new);

        // check if connector metadata is used at all
        final boolean hasMetadata = metadataKeys.size() > 0;

        // adjust physical arity with value format's metadata
        final int adjustedPhysicalArity =
                DataType.getFieldDataTypes(producedDataType).size() - metadataKeys.size();

        // adjust value format projection to include value format's metadata columns at the end.
        // Upstream starts the range at keyProjection.length + valueProjection.length, which counts
        // the key fields twice with 'value.fields-include' = 'ALL' and drops the metadata columns.
        // TODO: Once FLINK-41255 is released, align this with the upstream fix.
        final int[] adjustedValueProjection =
                IntStream.concat(
                                IntStream.of(valueProjection),
                                IntStream.range(
                                        DataType.getFieldDataTypes(physicalDataType).size(),
                                        adjustedPhysicalArity))
                        .toArray();

        // Outside upsert mode, the key fields can be read from the value instead of decoding the
        // key, when the value contains every key field. Decoding the key adds nothing then, and a
        // record without a key would produce no key row, so it would be dropped silently. Since
        // 'value.fields-include' is either ALL or EXCEPT_KEY, the value contains every key field
        // exactly when it contains every physical field.
        final boolean valueContainsAllKeyFields =
                valueProjection.length == DataType.getFieldDataTypes(physicalDataType).size();
        final boolean decodeKey = upsertMode || !keyFieldsFromValue || !valueContainsAllKeyFields;

        return new SafeDynamicKafkaDeserializationSchema(
                adjustedPhysicalArity,
                decodeKey ? keyDeserialization : null,
                decodeKey ? keyProjection : new int[0],
                valueDeserialization,
                adjustedValueProjection,
                hasMetadata,
                metadataConverters,
                producedTypeInfo,
                upsertMode,
                deserFailureHandler,
                isIdleAdvanceEnabled());
    }

    private @Nullable DeserializationSchema<RowData> createDeserialization(
            DynamicTableSource.Context context,
            @Nullable DecodingFormat<DeserializationSchema<RowData>> format,
            int[] projection,
            @Nullable String prefix) {
        if (format == null) {
            return null;
        }
        DataType physicalFormatDataType = Projection.of(projection).project(this.physicalDataType);
        if (prefix != null) {
            physicalFormatDataType =
                    TableDataTypeUtils.stripRowPrefix(physicalFormatDataType, prefix);
        }
        return format.createRuntimeDecoder(context, physicalFormatDataType);
    }

    // --------------------------------------------------------------------------------------------
    // Metadata handling
    // --------------------------------------------------------------------------------------------

    enum ReadableMetadata {
        TOPIC(
                "topic",
                DataTypes.STRING().notNull(),
                new MetadataConverter() {
                    private static final long serialVersionUID = 1L;

                    @Override
                    public Object read(ConsumerRecord<?, ?> record) {
                        return StringData.fromString(record.topic());
                    }
                }),

        PARTITION(
                "partition",
                DataTypes.INT().notNull(),
                new MetadataConverter() {
                    private static final long serialVersionUID = 1L;

                    @Override
                    public Object read(ConsumerRecord<?, ?> record) {
                        return record.partition();
                    }
                }),

        HEADERS(
                "headers",
                // key and value of the map are nullable to make handling easier in queries
                DataTypes.MAP(DataTypes.STRING().nullable(), DataTypes.BYTES().nullable())
                        .notNull(),
                new MetadataConverter() {
                    private static final long serialVersionUID = 1L;

                    @Override
                    public Object read(ConsumerRecord<?, ?> record) {
                        final Map<StringData, byte[]> map = new HashMap<>();
                        for (Header header : record.headers()) {
                            map.put(StringData.fromString(header.key()), header.value());
                        }
                        return new GenericMapData(map);
                    }
                }),

        /**
         * Wire-faithful alternative to {@code headers}: preserves duplicate keys and insertion
         * order. Key is NOT NULL; headers with a null key are silently omitted.
         */
        HEADER_LIST(
                "header-list",
                DataTypes.ARRAY(
                                DataTypes.ROW(
                                                DataTypes.FIELD(
                                                        "key", DataTypes.STRING().notNull()),
                                                DataTypes.FIELD(
                                                        "value", DataTypes.BYTES().nullable()))
                                        .notNull())
                        .notNull(),
                new MetadataConverter() {
                    private static final long serialVersionUID = 1L;

                    @Override
                    public Object read(ConsumerRecord<?, ?> record) {
                        final List<GenericRowData> rows = new ArrayList<>();
                        for (Header header : record.headers()) {
                            if (header.key() == null) {
                                continue;
                            }
                            final GenericRowData row = new GenericRowData(2);
                            row.setField(0, StringData.fromString(header.key()));
                            row.setField(1, header.value());
                            rows.add(row);
                        }
                        return new GenericArrayData(rows.toArray());
                    }
                }),

        LEADER_EPOCH(
                "leader-epoch",
                DataTypes.INT().nullable(),
                new MetadataConverter() {
                    private static final long serialVersionUID = 1L;

                    @Override
                    public Object read(ConsumerRecord<?, ?> record) {
                        return record.leaderEpoch().orElse(null);
                    }
                }),

        OFFSET(
                "offset",
                DataTypes.BIGINT().notNull(),
                new MetadataConverter() {
                    private static final long serialVersionUID = 1L;

                    @Override
                    public Object read(ConsumerRecord<?, ?> record) {
                        return record.offset();
                    }
                }),

        TIMESTAMP(
                "timestamp",
                DataTypes.TIMESTAMP_WITH_LOCAL_TIME_ZONE(3).notNull(),
                new MetadataConverter() {
                    private static final long serialVersionUID = 1L;

                    @Override
                    public Object read(ConsumerRecord<?, ?> record) {
                        return TimestampData.fromEpochMillis(record.timestamp());
                    }
                }),

        TIMESTAMP_TYPE(
                "timestamp-type",
                DataTypes.STRING().notNull(),
                new MetadataConverter() {
                    private static final long serialVersionUID = 1L;

                    @Override
                    public Object read(ConsumerRecord<?, ?> record) {
                        return StringData.fromString(record.timestampType().toString());
                    }
                });

        final String key;

        final DataType dataType;

        final MetadataConverter converter;

        ReadableMetadata(String key, DataType dataType, MetadataConverter converter) {
            this.key = key;
            this.dataType = dataType;
            this.converter = converter;
        }
    }
}
