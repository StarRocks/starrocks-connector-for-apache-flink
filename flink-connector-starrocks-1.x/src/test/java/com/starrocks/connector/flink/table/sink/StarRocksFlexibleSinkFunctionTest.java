/*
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

package com.starrocks.connector.flink.table.sink;

import org.apache.flink.api.common.state.ListState;
import org.apache.flink.api.common.state.ListStateDescriptor;
import org.apache.flink.api.common.typeinfo.TypeHint;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.runtime.checkpoint.OperatorSubtaskState;
import org.apache.flink.runtime.state.FunctionInitializationContext;
import org.apache.flink.runtime.state.FunctionSnapshotContext;
import org.apache.flink.streaming.api.checkpoint.CheckpointedFunction;
import org.apache.flink.streaming.api.functions.sink.SinkFunction;
import org.apache.flink.streaming.api.operators.StreamSink;
import org.apache.flink.streaming.util.OneInputStreamOperatorTestHarness;
import org.apache.flink.table.api.DataTypes;
import org.apache.flink.table.api.TableSchema;
import org.apache.flink.table.api.ValidationException;
import org.apache.flink.table.data.RowData;
import org.apache.flink.types.RowKind;
import org.apache.flink.util.ExceptionUtils;

import com.starrocks.connector.flink.manager.StarRocksSinkBufferEntity;
import com.starrocks.connector.flink.row.sink.StarRocksTableRowTransformer;
import com.starrocks.connector.flink.table.sink.v2.RowDataSerializationSchema;
import com.starrocks.connector.flink.table.sink.v2.StarRocksSink;
import com.starrocks.connector.flink.table.sink.v2.StringSerializationSchema;
import com.starrocks.data.load.stream.LabelGeneratorFactory;
import com.starrocks.data.load.stream.StreamLoadSnapshot;
import com.starrocks.data.load.stream.mergecommit.MetricListener;
import com.starrocks.data.load.stream.properties.StreamLoadProperties;
import com.starrocks.data.load.stream.v2.StreamLoadListener;
import com.starrocks.data.load.stream.v2.StreamLoadManagerV2;
import mockit.Mock;
import mockit.MockUp;
import org.junit.Test;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Map;

import static com.starrocks.connector.flink.table.sink.StarRocksSinkOptionsFlexibleRowTest.UNAVAILABLE;
import static com.starrocks.connector.flink.table.sink.StarRocksSinkOptionsFlexibleRowTest.UNAVAILABLE_OPTION;
import static com.starrocks.connector.flink.table.sink.StarRocksSinkOptionsFlexibleRowTest.assertCdcRows;
import static com.starrocks.connector.flink.table.sink.StarRocksSinkOptionsFlexibleRowTest.cdcRow;
import static com.starrocks.connector.flink.table.sink.StarRocksSinkOptionsFlexibleRowTest.column;
import static com.starrocks.connector.flink.table.sink.StarRocksSinkOptionsFlexibleRowTest.flexible;
import static com.starrocks.connector.flink.table.sink.StarRocksSinkOptionsFlexibleRowTest.mockColumns;
import static com.starrocks.connector.flink.table.sink.StarRocksSinkOptionsFlexibleRowTest.mockVersion;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

/** Flexible partial update through the Flink 1.x sink entry points. */
public class StarRocksFlexibleSinkFunctionTest {

    private static final TableSchema CDC_SCHEMA = TableSchema.builder()
            .field("id", DataTypes.BIGINT().notNull())
            .field("doc", DataTypes.STRING())
            .field("v", DataTypes.INT())
            .primaryKey("id")
            .build();

    @Test
    public void testSinkFunctionV2WritesFlexibleRows() throws Exception {
        mockVersion();
        mockColumns(Arrays.asList(column("id", "PRI", "bigint", 1), column("doc", "", "json", 2),
                column("v", "", "int", 3)));
        List<String> written = new ArrayList<>();
        List<StreamLoadProperties> loadProperties = new ArrayList<>();
        new MockUp<StreamLoadManagerV2>() {
            @Mock
            public void $init(StreamLoadProperties properties, boolean enableAutoCommit) {
                loadProperties.add(properties);
            }

            @Mock
            public void setStreamLoadListener(StreamLoadListener streamLoadListener) {
            }

            @Mock
            public void setMetricListener(MetricListener metricListener) {
            }

            @Mock
            public void setLabelGeneratorFactory(LabelGeneratorFactory labelGeneratorFactory) {
            }

            @Mock
            public void init() {
            }

            @Mock
            public void write(String uniqueKey, String database, String table, String... rows) {
                written.addAll(Arrays.asList(rows));
            }

            @Mock
            public void flush() {
            }

            @Mock
            public StreamLoadSnapshot snapshot() {
                return null;
            }

            @Mock
            public boolean abort(StreamLoadSnapshot snapshot) {
                return true;
            }

            @Mock
            public void close() {
            }
        };
        StarRocksSinkOptions options = flexible().withProperty(UNAVAILABLE_OPTION, UNAVAILABLE).build();
        options.setSupportTransactionStreamLoad(true);
        StarRocksDynamicSinkFunctionV2<RowData> sink = new StarRocksDynamicSinkFunctionV2<>(
                options, CDC_SCHEMA, new StarRocksTableRowTransformer(null));

        try (OneInputStreamOperatorTestHarness<RowData, Object> harness =
                     new OneInputStreamOperatorTestHarness<>(new StreamSink<>(sink))) {
            harness.open();
            // An UPDATE_BEFORE must not reach StarRocks as a delete.
            harness.processElement(cdcRow(RowKind.UPDATE_BEFORE, 1L, "{\"old\":1}", 1), 0);
            harness.processElement(cdcRow(RowKind.UPDATE_AFTER, 1L, UNAVAILABLE, 2), 0);
            harness.processElement(cdcRow(RowKind.UPDATE_AFTER, 1L, null, 3), 0);
            harness.processElement(cdcRow(RowKind.DELETE, 1L, UNAVAILABLE, 3), 0);
        }

        assertCdcRows(written);
        // The load is a transaction stream load, without a columns header.
        assertTrue(loadProperties.get(0).isEnableTransaction());
        assertNull(loadProperties.get(0).getTableProperties("db-t", "db", "t").getColumns());
    }

    @Test
    public void testSinksThatDoNotBuildTheRowsRefuseTheUnavailableValue() {
        StarRocksSinkOptions options = flexible().withProperty(UNAVAILABLE_OPTION, UNAVAILABLE).build();
        try {
            SinkFunctionFactory.createSinkFunction(options);
            fail("expected ValidationException");
        } catch (ValidationException expected) {
            assertTrue(expected.getMessage(), expected.getMessage().contains(UNAVAILABLE_OPTION));
        }
        try {
            SinkFunctionFactory.createSink(options, new StringSerializationSchema("db", "t"));
            fail("expected ValidationException");
        } catch (ValidationException expected) {
            assertTrue(expected.getMessage(), expected.getMessage().contains(UNAVAILABLE_OPTION));
        }
        // A sink function created directly writes the rows it is given as well.
        try {
            new StarRocksDynamicSinkFunctionV2<String>(options);
            fail("expected ValidationException");
        } catch (ValidationException expected) {
            assertTrue(expected.getMessage(), expected.getMessage().contains(UNAVAILABLE_OPTION));
        }
    }

    @Test
    public void testNewSinkApiNeedsTheFlexibleRowProjection() {
        mockVersion();
        mockColumns(Arrays.asList(column("id", "PRI", "bigint", 1), column("doc", "", "json", 2),
                column("v", "", "int", 3)));
        StarRocksSinkOptions options = flexible().withProperty(UNAVAILABLE_OPTION, UNAVAILABLE).build();
        // The factory installs the projection, so the sink accepts the option.
        assertNotNull(SinkFunctionFactory.createSink(options, CDC_SCHEMA, new StarRocksTableRowTransformer(null)));
        // A sink created directly refuses it unless its rows go through the projection.
        try {
            new StarRocksSink<>(options, new StringSerializationSchema("db", "t"), null);
            fail("expected ValidationException");
        } catch (ValidationException expected) {
            assertTrue(expected.getMessage(), expected.getMessage().contains(UNAVAILABLE_OPTION));
        }
        try {
            new StarRocksSink<>(options, new RowDataSerializationSchema<>("db", "t", true, true, null,
                    new StarRocksTableRowTransformer(null)), null);
            fail("expected ValidationException");
        } catch (ValidationException expected) {
            assertTrue(expected.getMessage(), expected.getMessage().contains(UNAVAILABLE_OPTION));
        }
    }

    @Test
    public void testRestoreRefusesRowsBufferedByTheV1Sink() throws Exception {
        OperatorSubtaskState v1State;
        try (OneInputStreamOperatorTestHarness<RowData, Object> harness =
                     new OneInputStreamOperatorTestHarness<>(new StreamSink<>(new V1StateSink()))) {
            harness.open();
            v1State = harness.snapshot(1L, 1L);
        }

        mockVersion();
        mockColumns(Arrays.asList(column("id", "PRI", "bigint", 1), column("doc", "", "json", 2),
                column("v", "", "int", 3)));
        new MockUp<StreamLoadManagerV2>() {
            @Mock
            public void $init(StreamLoadProperties properties, boolean enableAutoCommit) {
            }
        };
        StarRocksSinkOptions options = flexible().withProperty("sink.semantic", "exactly-once").build();
        options.setSupportTransactionStreamLoad(true);
        OneInputStreamOperatorTestHarness<RowData, Object> harness = new OneInputStreamOperatorTestHarness<>(
                new StreamSink<>(new StarRocksDynamicSinkFunctionV2<>(
                        options, CDC_SCHEMA, new StarRocksTableRowTransformer(null))));
        // The V1 serializer left out the null columns of these rows, which this mode would keep.
        try {
            harness.initializeState(v1State);
            fail("expected the restore to fail");
        } catch (Exception expected) {
            assertTrue(ExceptionUtils.findThrowableWithMessage(expected, "V1 sink").isPresent());
        }
    }

    /** Leaves the state that StarRocksDynamicSinkFunction (V1) takes, with one row it has not loaded. */
    private static class V1StateSink implements SinkFunction<RowData>, CheckpointedFunction {

        private transient ListState<Map<String, StarRocksSinkBufferEntity>> bufferedRows;

        @Override
        public void initializeState(FunctionInitializationContext context) throws Exception {
            bufferedRows = context.getOperatorStateStore().getListState(new ListStateDescriptor<>(
                    "buffered-rows", TypeInformation.of(new TypeHint<Map<String, StarRocksSinkBufferEntity>>() {})));
        }

        @Override
        public void snapshotState(FunctionSnapshotContext context) throws Exception {
            StarRocksSinkBufferEntity entity = new StarRocksSinkBufferEntity("db", "t", "label");
            entity.addToBuffer("{\"id\":1,\"v\":2,\"__op\":0}".getBytes(StandardCharsets.UTF_8));
            bufferedRows.update(Collections.singletonList(Collections.singletonMap("db-t", entity)));
        }
    }

    @Test
    public void testV1SinkRefusesFlexibleMode() {
        // The options refuse sink.version=V1, but a V1 sink created directly does not read that option. Its rows
        // carry every column, so a placeholder would be stored.
        try {
            new StarRocksDynamicSinkFunction<String>(flexible().withProperty(UNAVAILABLE_OPTION, UNAVAILABLE).build());
            fail("expected ValidationException");
        } catch (ValidationException expected) {
            assertTrue(expected.getMessage(), expected.getMessage().contains("V1 sink"));
        }
    }

    @Test
    public void testOptionsAreRegisteredWithTheTableFactory() {
        assertTrue(new StarRocksDynamicTableSinkFactory().optionalOptions()
                .contains(StarRocksSinkOptions.SINK_FLEXIBLE_PARTIAL_UPDATE_UNAVAILABLE_VALUE));
        assertTrue(new StarRocksDynamicTableSinkFactory().optionalOptions()
                .contains(StarRocksSinkOptions.SINK_FLEXIBLE_PARTIAL_UPDATE_UNAVAILABLE_VALUE_ON_INSERT));
    }
}
