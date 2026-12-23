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

import org.apache.flink.table.api.ValidationException;
import org.apache.flink.types.RowKind;

import com.starrocks.connector.flink.row.sink.FlexibleRowProjection;
import com.starrocks.connector.flink.row.sink.StarRocksTableRowTransformer;
import com.starrocks.connector.flink.table.sink.v2.RowDataSerializationSchema;
import com.starrocks.connector.flink.table.sink.v2.StarRocksSink;
import com.starrocks.connector.flink.table.sink.v2.StringSerializationSchema;
import com.starrocks.connector.flink.tools.JsonWrapper;
import org.junit.Test;

import java.util.Arrays;

import static com.starrocks.connector.flink.table.sink.StarRocksSinkOptionsFlexibleRowTest.CDC_SCHEMA;
import static com.starrocks.connector.flink.table.sink.StarRocksSinkOptionsFlexibleRowTest.UNAVAILABLE;
import static com.starrocks.connector.flink.table.sink.StarRocksSinkOptionsFlexibleRowTest.UNAVAILABLE_OPTION;
import static com.starrocks.connector.flink.table.sink.StarRocksSinkOptionsFlexibleRowTest.cdcRow;
import static com.starrocks.connector.flink.table.sink.StarRocksSinkOptionsFlexibleRowTest.column;
import static com.starrocks.connector.flink.table.sink.StarRocksSinkOptionsFlexibleRowTest.flexible;
import static com.starrocks.connector.flink.table.sink.StarRocksSinkOptionsFlexibleRowTest.mockColumns;
import static com.starrocks.connector.flink.table.sink.StarRocksSinkOptionsFlexibleRowTest.mockVersion;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertSame;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

/** Flexible partial update through the Flink 2.x sink entry points. */
public class StarRocksFlexibleSinkTest {

    @Test
    public void testSchemaAwareSinkBuildsFlexibleRows() {
        mockVersion();
        mockColumns(Arrays.asList(column("id", "PRI", "bigint", 1), column("doc", "", "json", 2),
                column("v", "", "int", 3)));
        FlexibleRowProjection[] installed = new FlexibleRowProjection[1];
        StarRocksTableRowTransformer transformer = new StarRocksTableRowTransformer(null) {
            @Override
            public void setFlexibleRowProjection(FlexibleRowProjection projection) {
                installed[0] = projection;
                super.setFlexibleRowProjection(projection);
            }
        };
        StarRocksSinkOptions options = flexible().withProperty(UNAVAILABLE_OPTION, UNAVAILABLE).build();

        assertNotNull(SinkFunctionFactory.createSink(options, CDC_SCHEMA, transformer));

        assertNotNull(installed[0]);
        transformer.setRuntimeContext(null);
        transformer.setFastJsonWrapper(new JsonWrapper());
        Object[] values = transformer.transform(cdcRow(RowKind.UPDATE_AFTER, 1L, UNAVAILABLE, 2), true);
        assertSame(FlexibleRowProjection.ABSENT, values[1]);
    }

    @Test
    public void testSinksThatDoNotBuildTheRowsRefuseTheUnavailableValue() {
        StarRocksSinkOptions options = flexible().withProperty(UNAVAILABLE_OPTION, UNAVAILABLE).build();
        try {
            SinkFunctionFactory.createSink(options);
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
        // So does a sink created directly, unless its rows go through the projection.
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
    public void testOptionsAreRegisteredWithTheTableFactory() {
        assertTrue(new StarRocksDynamicTableSinkFactory().optionalOptions()
                .contains(StarRocksSinkOptions.SINK_FLEXIBLE_PARTIAL_UPDATE_UNAVAILABLE_VALUE));
        assertTrue(new StarRocksDynamicTableSinkFactory().optionalOptions()
                .contains(StarRocksSinkOptions.SINK_FLEXIBLE_PARTIAL_UPDATE_UNAVAILABLE_VALUE_ON_INSERT));
    }
}
