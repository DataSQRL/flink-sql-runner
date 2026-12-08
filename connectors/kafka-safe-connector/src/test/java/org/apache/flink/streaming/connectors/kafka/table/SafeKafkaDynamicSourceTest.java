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

import org.apache.flink.api.common.eventtime.WatermarkAlignmentParams;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.functions.util.ListCollector;
import org.apache.flink.api.common.serialization.DeserializationSchema;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.api.connector.source.Source;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.connector.kafka.source.reader.deserializer.KafkaRecordDeserializationSchema;
import org.apache.flink.streaming.connectors.kafka.config.BoundedMode;
import org.apache.flink.streaming.connectors.kafka.config.StartupMode;
import org.apache.flink.table.api.DataTypes;
import org.apache.flink.table.connector.format.DecodingFormat;
import org.apache.flink.table.data.GenericRowData;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.data.StringData;
import org.apache.flink.table.types.DataType;
import org.apache.flink.table.watermark.WatermarkParams;

import com.datasqrl.flinkrunner.connector.kafka.AssignmentRecordingSource;
import com.datasqrl.flinkrunner.connector.kafka.DeserFailureHandler;
import com.datasqrl.flinkrunner.connector.kafka.SourceWatermarkOptions.SourceWatermarkConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.jupiter.api.Test;

import javax.annotation.Nullable;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Properties;
import java.util.function.Function;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;

/** Tests when {@link SafeKafkaDynamicSource} decodes the Kafka record key. */
class SafeKafkaDynamicSourceTest {

    private static final DataType PHYSICAL_TYPE =
            DataTypes.ROW(
                    DataTypes.FIELD("id", DataTypes.BIGINT()),
                    DataTypes.FIELD("name", DataTypes.STRING()));

    private static final int[] KEY_FIELDS = {0};
    private static final int[] ALL_FIELDS = {0, 1};
    private static final int[] NON_KEY_FIELDS = {1};

    private static final GenericRowData ROW = GenericRowData.of(42L, StringData.fromString("Ada"));

    private static final SourceWatermarkConfig IDLE_ADVANCE =
            new SourceWatermarkConfig(250, 50, 1000, 0.95D, 1000, 10_000, 1000, 1000);

    @Test
    void shouldReadRecordWithoutKeyWhenValueContainsKeyFields() throws Exception {
        var schema = createSchema(ALL_FIELDS, false);

        assertThat(deserialize(schema, null, "42,Ada")).containsExactly(ROW);
    }

    @Test
    void shouldReadRecordWithKeyWhenValueContainsKeyFields() throws Exception {
        var schema = createSchema(ALL_FIELDS, false);

        assertThat(deserialize(schema, "42", "42,Ada")).containsExactly(ROW);
    }

    @Test
    void shouldTakeKeyFieldsFromKeyWhenValueExcludesThem() throws Exception {
        var schema = createSchema(NON_KEY_FIELDS, false);

        assertThat(deserialize(schema, "42", "Ada")).containsExactly(ROW);
    }

    @Test
    void shouldStillDecodeKeyInUpsertMode() throws Exception {
        var schema = createSchema(ALL_FIELDS, true);

        assertThat(deserialize(schema, null, "42,Ada")).isEmpty();
        assertThat(deserialize(schema, "42", "42,Ada")).containsExactly(ROW);
    }

    @Test
    void shouldDropRecordWithoutKeyWhenReadingKeyFieldsFromValueIsDisabled() throws Exception {
        var schema = createSchema(ALL_FIELDS, false, false);

        assertThat(deserialize(schema, null, "42,Ada")).isEmpty();
        assertThat(deserialize(schema, "42", "42,Ada")).containsExactly(ROW);
    }

    @Test
    void shouldReadValueFormatMetadataWhenValueContainsKeyFields() throws Exception {
        var schema = createSchema(ALL_FIELDS, false, false, List.of("value.m"));

        assertThat(deserialize(schema, "42", "42,Ada,m"))
                .containsExactly(
                        GenericRowData.of(
                                42L, StringData.fromString("Ada"), StringData.fromString("m")));
    }

    @Test
    void shouldReadHeaderListMetadataWithDuplicateKeysInOrder() throws Exception {
        var schema = createSchema(ALL_FIELDS, false, true, List.of("header-list"));
        var record = new ConsumerRecord<>("topic", 0, 0L, bytes("42"), bytes("42,Ada"));
        record.headers().add("trace", bytes("a")).add("trace", bytes("b")).add("empty", null);

        var rows = new ArrayList<RowData>();
        schema.deserialize(record, new ListCollector<>(rows));

        assertThat(rows).hasSize(1);
        var headers = rows.get(0).getArray(2);
        var read = new ArrayList<String>();
        for (int i = 0; i < headers.size(); i++) {
            var header = headers.getRow(i, 2);
            var value =
                    header.isNullAt(1)
                            ? null
                            : new String(header.getBinary(1), StandardCharsets.UTF_8);
            read.add(header.getString(0) + "=" + value);
        }
        assertThat(read).containsExactly("trace=a", "trace=b", "empty=null");
    }

    private static KafkaRecordDeserializationSchema<RowData> createSchema(
            int[] valueProjection, boolean upsertMode) {
        return createSchema(valueProjection, upsertMode, true);
    }

    private static KafkaRecordDeserializationSchema<RowData> createSchema(
            int[] valueProjection, boolean upsertMode, boolean keyFieldsFromValue) {
        return createSchema(valueProjection, upsertMode, keyFieldsFromValue, List.of());
    }

    @Test
    void testRecordsSplitAssignmentsWhenIdleAdvancementIsOn() {
        // Without them, idle advancement would mark splits that have not produced a row idle
        // without checking their partitions.
        assertThat(createKafkaSource(IDLE_ADVANCE)).isInstanceOf(AssignmentRecordingSource.class);
        assertThat(createKafkaSource(new SourceWatermarkConfig())).isInstanceOf(KafkaSource.class);
    }

    @Test
    void testAlignsSourceWatermarkWithItsGroup() {
        assertAligned(sourceWatermarkStrategy(new SourceWatermarkConfig(), aligned().build()));
    }

    @Test
    void testAlignsSourceWatermarkWithIdleAdvancement() {
        assertAligned(sourceWatermarkStrategy(IDLE_ADVANCE, aligned().build()));
    }

    @Test
    void testAlignsSourceWatermarkWithFlinkIdleness() {
        assertAligned(
                sourceWatermarkStrategy(
                        new SourceWatermarkConfig(), aligned().sourceIdleTimeout(30_000L).build()));
    }

    @Test
    void testDoesNotAlignSourceWatermarkWithoutAlignment() {
        var strategy = sourceWatermarkStrategy(IDLE_ADVANCE, WatermarkParams.builder().build());

        assertThat(strategy.getAlignmentParameters().isEnabled()).isFalse();
    }

    @Test
    void testKeepsPushedDownWatermarkAsThePlannerBuiltIt() {
        // The planner aligns a watermark it pushes down itself, so the source must not align it
        // again.
        var source =
                newSource(
                        ALL_FIELDS,
                        false,
                        true,
                        new Properties(),
                        new SourceWatermarkConfig(),
                        aligned().build());
        WatermarkStrategy<RowData> pushedDown = WatermarkStrategy.noWatermarks();
        source.applyWatermark(pushedDown);

        assertThat(source.getWatermarkStrategy(new Properties())).isSameAs(pushedDown);
    }

    private static WatermarkParams.WatermarkParamsBuilder aligned() {
        return WatermarkParams.builder()
                .alignGroupName("group")
                .alignMaxDrift(Duration.ofMinutes(2))
                .alignUpdateInterval(Duration.ofMillis(200));
    }

    private static WatermarkStrategy<RowData> sourceWatermarkStrategy(
            SourceWatermarkConfig config, WatermarkParams params) {
        var source = newSource(ALL_FIELDS, false, true, new Properties(), config, params);
        source.applySourceWatermark();
        return source.getWatermarkStrategy(new Properties());
    }

    private static void assertAligned(WatermarkStrategy<RowData> strategy) {
        WatermarkAlignmentParams parameters = strategy.getAlignmentParameters();
        assertThat(parameters.isEnabled()).isTrue();
        assertThat(parameters.getWatermarkGroup()).isEqualTo("group");
        assertThat(parameters.getMaxAllowedWatermarkDrift()).isEqualTo(120_000L);
        assertThat(parameters.getUpdateInterval()).isEqualTo(200L);
    }

    @SuppressWarnings("unchecked")
    private static Source<RowData, ?, ?> createKafkaSource(SourceWatermarkConfig config) {
        var properties = new Properties();
        properties.setProperty("bootstrap.servers", "localhost:9092");
        var source = newSource(ALL_FIELDS, false, true, properties, config);
        source.applySourceWatermark();
        return source.createKafkaSource(
                mock(DeserializationSchema.class),
                mock(DeserializationSchema.class),
                mock(TypeInformation.class),
                properties);
    }

    private static SafeKafkaDynamicSource newSource(
            int[] valueProjection,
            boolean upsertMode,
            boolean keyFieldsFromValue,
            Properties properties,
            SourceWatermarkConfig sourceWatermarkConfig) {
        return newSource(
                valueProjection,
                upsertMode,
                keyFieldsFromValue,
                properties,
                sourceWatermarkConfig,
                WatermarkParams.builder().build());
    }

    @SuppressWarnings("unchecked")
    private static SafeKafkaDynamicSource newSource(
            int[] valueProjection,
            boolean upsertMode,
            boolean keyFieldsFromValue,
            Properties properties,
            SourceWatermarkConfig sourceWatermarkConfig,
            WatermarkParams sourceWatermarkParams) {
        return new SafeKafkaDynamicSource(
                PHYSICAL_TYPE,
                null,
                mock(DecodingFormat.class),
                KEY_FIELDS,
                valueProjection,
                null,
                List.of("topic"),
                null,
                properties,
                StartupMode.EARLIEST,
                Map.of(),
                0L,
                BoundedMode.UNBOUNDED,
                Map.of(),
                0L,
                upsertMode,
                keyFieldsFromValue,
                "test",
                null,
                DeserFailureHandler.of(new Configuration(), new Properties()),
                Optional.empty(),
                sourceWatermarkParams,
                sourceWatermarkConfig);
    }

    private static KafkaRecordDeserializationSchema<RowData> createSchema(
            int[] valueProjection,
            boolean upsertMode,
            boolean keyFieldsFromValue,
            List<String> metadataKeys) {
        var source =
                newSource(
                        valueProjection,
                        upsertMode,
                        keyFieldsFromValue,
                        new Properties(),
                        new SourceWatermarkConfig());

        // The mocked value format lists no metadata, so a format key gets a STRING column.
        var connectorMetadata = source.listReadableMetadata();
        var producedFields = new ArrayList<>(DataType.getFields(PHYSICAL_TYPE));
        metadataKeys.forEach(
                key ->
                        producedFields.add(
                                DataTypes.FIELD(
                                        key,
                                        connectorMetadata.getOrDefault(key, DataTypes.STRING()))));
        source.applyReadableMetadata(
                metadataKeys, DataTypes.ROW(producedFields.toArray(DataTypes.Field[]::new)));

        var keyDeserialization =
                new CsvDeserializationSchema(
                        fields -> GenericRowData.of(Long.parseLong(fields[0])));
        var valueDeserialization =
                new CsvDeserializationSchema(
                        fields ->
                                switch (fields.length) {
                                    case 1 -> GenericRowData.of(StringData.fromString(fields[0]));
                                    case 2 -> GenericRowData.of(
                                            Long.parseLong(fields[0]),
                                            StringData.fromString(fields[1]));
                                    default -> GenericRowData.of(
                                            Long.parseLong(fields[0]),
                                            StringData.fromString(fields[1]),
                                            StringData.fromString(fields[2]));
                                });

        return source.createKafkaDeserializationSchema(
                keyDeserialization, valueDeserialization, mock(TypeInformation.class));
    }

    private static List<RowData> deserialize(
            KafkaRecordDeserializationSchema<RowData> schema, @Nullable String key, String value)
            throws Exception {
        var record = new ConsumerRecord<>("topic", 0, 0L, bytes(key), bytes(value));
        var rows = new ArrayList<RowData>();
        schema.deserialize(record, new ListCollector<>(rows));
        return rows;
    }

    private static byte[] bytes(@Nullable String value) {
        return value == null ? null : value.getBytes(StandardCharsets.UTF_8);
    }

    /** Decodes comma-separated fields and, like the JSON formats, emits nothing for null. */
    private static class CsvDeserializationSchema implements DeserializationSchema<RowData> {

        private final Function<String[], RowData> converter;

        CsvDeserializationSchema(Function<String[], RowData> converter) {
            this.converter = converter;
        }

        @Override
        public RowData deserialize(byte[] message) {
            return message == null
                    ? null
                    : converter.apply(new String(message, StandardCharsets.UTF_8).split(","));
        }

        @Override
        public boolean isEndOfStream(RowData nextElement) {
            return false;
        }

        @Override
        public TypeInformation<RowData> getProducedType() {
            return mock(TypeInformation.class);
        }
    }
}
