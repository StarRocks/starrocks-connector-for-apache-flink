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

import org.apache.flink.api.common.serialization.SerializationSchema;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.metrics.MetricGroup;
import org.apache.flink.metrics.groups.UnregisteredMetricsGroup;
import org.apache.flink.table.api.DataTypes;
import org.apache.flink.table.api.ValidationException;
import org.apache.flink.table.api.config.ExecutionConfigOptions;
import org.apache.flink.table.catalog.Column;
import org.apache.flink.table.catalog.ResolvedSchema;
import org.apache.flink.table.catalog.UniqueConstraint;
import org.apache.flink.table.data.GenericRowData;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.data.StringData;
import org.apache.flink.types.RowKind;
import org.apache.flink.util.UserCodeClassLoader;

import com.alibaba.fastjson.JSON;
import com.alibaba.fastjson.JSONObject;
import com.starrocks.connector.flink.manager.StarRocksQueryVisitor;
import com.starrocks.connector.flink.manager.StarRocksSinkTable;
import com.starrocks.connector.flink.row.sink.FlexibleRowProjection;
import com.starrocks.connector.flink.row.sink.StarRocksISerializer;
import com.starrocks.connector.flink.row.sink.StarRocksSerializerFactory;
import com.starrocks.connector.flink.row.sink.StarRocksTableRowTransformer;
import com.starrocks.connector.flink.table.StarRocksDataType;
import com.starrocks.connector.flink.table.data.StarRocksRowData;
import com.starrocks.connector.flink.table.sink.v2.RowDataSerializationSchema;
import com.starrocks.data.load.stream.StreamLoadDataFormat;
import com.starrocks.data.load.stream.properties.StreamLoadProperties;
import com.starrocks.data.load.stream.properties.StreamLoadTableProperties;
import mockit.Mock;
import mockit.MockUp;
import org.junit.Test;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

public class StarRocksSinkOptionsFlexibleRowTest {

    static final String UNAVAILABLE = "__debezium_unavailable_value";
    static final String UNAVAILABLE_OPTION = "sink.flexible-partial-update.unavailable-value";
    private static final String ON_INSERT_OPTION = "sink.flexible-partial-update.unavailable-value-on-insert";

    private static StarRocksSinkOptions.Builder base() {
        return StarRocksSinkOptions.builder()
                .withProperty("jdbc-url", "jdbc:mysql://127.0.0.1:9030")
                .withProperty("load-url", "127.0.0.1:8030")
                .withProperty("username", "root")
                .withProperty("password", "")
                .withProperty("database-name", "db")
                .withProperty("table-name", "t");
    }

    static StarRocksSinkOptions.Builder flexible() {
        return base()
                .withProperty("sink.properties.format", "json")
                .withProperty("sink.properties.partial_update", "true")
                .withProperty("sink.properties.partial_update_mode", "flexible_row");
    }

    private static void assertRefused(StarRocksSinkOptions.Builder builder, String... fragments) {
        try {
            builder.build();
            fail("expected ValidationException");
        } catch (ValidationException expected) {
            for (String fragment : fragments) {
                assertTrue(expected.getMessage(), expected.getMessage().contains(fragment));
            }
        }
    }

    static void mockVersion() {
        new MockUp<StarRocksSinkTable>() {
            @Mock
            public String getVersion() {
                return "3.3.0";
            }
        };
    }

    private static StreamLoadProperties properties(StarRocksSinkOptions options) {
        return options.getProperties(StarRocksSinkTable.builder().sinkOptions(options).build());
    }

    @Test
    public void testValidConfiguration() {
        StarRocksSinkOptions options = flexible()
                .withProperty(UNAVAILABLE_OPTION, UNAVAILABLE)
                .withProperty("sink.ignore.update-before", "true")
                .withProperty("sink.version", "V2")
                .build();

        assertTrue(options.isFlexiblePartialUpdate());
        assertEquals(UNAVAILABLE, options.getFlexiblePartialUpdateUnavailableValue());
        assertEquals(StarRocksSinkOptions.UnavailableValueOnInsert.LOG,
                options.getFlexiblePartialUpdateUnavailableValueOnInsert());
        assertTrue(options.getSinkAtLeastOnceUseTransactionStreamLoad());
    }

    @Test
    public void testOtherModesAreNotFlexible() {
        assertFalse(base().build().isFlexiblePartialUpdate());
        StarRocksSinkOptions row = base()
                .withProperty("sink.properties.partial_update", "true")
                .withProperty("sink.properties.partial_update_mode", "row")
                .build();
        assertFalse(row.isFlexiblePartialUpdate());
        assertTrue(row.getSinkAtLeastOnceUseTransactionStreamLoad());
    }

    @Test
    public void testMisspelledModeIsRefused() {
        for (String mode : new String[] {"FLEXIBLE_ROW", "Flexible_Row", " flexible_row "}) {
            assertRefused(base().withProperty("sink.properties.partial_update_mode", mode),
                    "case sensitive", "flexible_row");
        }
    }

    @Test
    public void testFormatMustBeJson() {
        assertRefused(base().withProperty("sink.properties.partial_update", "true")
                .withProperty("sink.properties.partial_update_mode", "flexible_row"), "format=json");
        assertRefused(flexible().withProperty("sink.properties.format", "csv"), "format=json");
    }

    @Test
    public void testPartialUpdateMustBeTrue() {
        assertRefused(base().withProperty("sink.properties.format", "json")
                .withProperty("sink.properties.partial_update_mode", "flexible_row"), "partial_update=true");
        assertRefused(flexible().withProperty("sink.properties.partial_update", "false"), "partial_update=true");
    }

    @Test
    public void testTransactionStreamLoadIsUsed() {
        mockVersion();
        // at-least-once uses it by default, as for any other load.
        StarRocksSinkOptions atLeastOnce = flexible().build();
        atLeastOnce.setSupportTransactionStreamLoad(true);
        assertTrue(properties(atLeastOnce).isEnableTransaction());

        StarRocksSinkOptions exactlyOnce = flexible().withProperty("sink.semantic", "exactly-once").build();
        exactlyOnce.setSupportTransactionStreamLoad(true);
        assertTrue(properties(exactlyOnce).isEnableTransaction());

        StarRocksSinkOptions plain = flexible()
                .withProperty("sink.at-least-once.use-transaction-stream-load", "false").build();
        plain.setSupportTransactionStreamLoad(true);
        assertFalse(properties(plain).isEnableTransaction());
    }

    @Test
    public void testMultiTableTransactionIsRefused() {
        assertRefused(flexible().withProperty("sink.transaction.multi-table.enabled", "true"),
                "sink.transaction.multi-table.enabled");
    }

    @Test
    public void testMergeCommitIsRefused() {
        assertRefused(flexible().withProperty("sink.properties.enable_merge_commit", "true")
                .withProperty("sink.properties.merge_commit_interval_ms", "1000"), "merge commit");
    }

    @Test
    public void testSinkVersionV1IsRefused() {
        assertRefused(flexible().withProperty("sink.version", "V1"), "V1");
        assertRefused(flexible().withProperty("sink.version", "v1"), "V1");
    }

    @Test
    public void testHeadersTheServerRefusesAreRefused() {
        assertRefused(flexible().withProperty("sink.properties.jsonpaths", "[\"$.a\"]"),
                "sink.properties.jsonpaths", "jsonpath cannot tell");
        assertRefused(flexible().withProperty("sink.properties.where", "a > 1"),
                "sink.properties.where", "lose its update");
        assertRefused(flexible().withProperty("sink.properties.merge_condition", "a"),
                "sink.properties.merge_condition", "conditional update");
        // sink.properties keys are case insensitive.
        assertRefused(flexible().withProperty("sink.properties.WHERE", "a > 1"), "sink.properties.where");
    }

    @Test
    public void testColumnsHeaderIsPassedThrough() {
        mockVersion();
        String columns = "id,v,uv=hll_hash(user_id)";
        StarRocksSinkOptions options = flexible().withProperty("sink.properties.columns", columns).build();
        options.setTableSchemaFieldNames(new String[] {"id", "v", "user_id"});
        options.enableUpsertDelete();

        assertEquals(columns, properties(options).getTableProperties("db-t", "db", "t").getColumns());
    }

    @Test
    public void testColumnsFromFlinkSchemaIsRefused() {
        assertRefused(flexible().withProperty("sink.json.columns-from-flink-schema", "true"),
                "sink.json.columns-from-flink-schema");
    }

    @Test
    public void testKeepingUpdateBeforeIsRefused() {
        assertRefused(flexible().withProperty("sink.ignore.update-before", "false"), "sink.ignore.update-before");
    }

    @Test
    public void testUnavailableValueNeedsFlexibleMode() {
        assertRefused(base().withProperty("sink.properties.format", "json")
                .withProperty(UNAVAILABLE_OPTION, UNAVAILABLE), UNAVAILABLE_OPTION, "flexible_row");
    }

    @Test
    public void testEmptyUnavailableValueIsRefused() {
        assertRefused(flexible().withProperty(UNAVAILABLE_OPTION, ""), UNAVAILABLE_OPTION);
    }

    @Test
    public void testOnInsertNeedsAnUnavailableValue() {
        assertRefused(flexible().withProperty(ON_INSERT_OPTION, "fail"), ON_INSERT_OPTION, UNAVAILABLE_OPTION);
    }

    @Test
    public void testOnInsertValues() {
        assertEquals(StarRocksSinkOptions.UnavailableValueOnInsert.FAIL,
                flexible().withProperty(UNAVAILABLE_OPTION, UNAVAILABLE).withProperty(ON_INSERT_OPTION, "fail")
                        .build().getFlexiblePartialUpdateUnavailableValueOnInsert());
        assertEquals(StarRocksSinkOptions.UnavailableValueOnInsert.LOG,
                flexible().withProperty(UNAVAILABLE_OPTION, UNAVAILABLE).withProperty(ON_INSERT_OPTION, "LOG")
                        .build().getFlexiblePartialUpdateUnavailableValueOnInsert());
        try {
            flexible().withProperty(UNAVAILABLE_OPTION, UNAVAILABLE).withProperty(ON_INSERT_OPTION, "skip")
                    .build().getFlexiblePartialUpdateUnavailableValueOnInsert();
            fail("expected IllegalArgumentException");
        } catch (IllegalArgumentException expected) {
            // Flink's option parsing lists the valid values.
        }
    }

    @Test
    public void testNoColumnsHeaderIsDerived() {
        mockVersion();
        StarRocksSinkOptions options = flexible().build();
        options.setTableSchemaFieldNames(new String[] {"a", "b"});
        options.enableUpsertDelete();
        options.setSupportTransactionStreamLoad(true);

        StreamLoadProperties properties = properties(options);

        assertNull(properties.getTableProperties("db-t", "db", "t").getColumns());
        assertNull(properties.getHeaders().get("columns"));
        assertEquals("flexible_row", properties.getHeaders().get("partial_update_mode"));
        assertEquals("true", properties.getHeaders().get("partial_update"));
        assertEquals("true", properties.getHeaders().get("strip_outer_array"));
    }

    @Test
    public void testRawJsonSinkOnlyNeedsTheHeaders() {
        mockVersion();
        StarRocksSinkOptions options = flexible().build();
        options.setSupportTransactionStreamLoad(true);

        StreamLoadProperties properties = options.getProperties(null);

        assertTrue(properties.isEnableTransaction());
        assertNull(properties.getTableProperties("db-t", "db", "t").getColumns());
        assertEquals("flexible_row", properties.getHeaders().get("partial_update_mode"));
    }

    @Test
    public void testUnavailableValueNeedsASinkThatBuildsTheRows() {
        StarRocksSinkOptions options = flexible().withProperty(UNAVAILABLE_OPTION, UNAVAILABLE).build();
        try {
            options.checkUnavailableValueNeedsRowBuilder();
            fail("expected ValidationException");
        } catch (ValidationException expected) {
            assertTrue(expected.getMessage(), expected.getMessage().contains(UNAVAILABLE_OPTION));
            assertTrue(expected.getMessage(), expected.getMessage().contains("stored as the column value"));
        }
        // A sink created directly, not through SinkFunctionFactory, builds its load properties without a table.
        try {
            options.getProperties(null);
            fail("expected ValidationException");
        } catch (ValidationException expected) {
            assertTrue(expected.getMessage(), expected.getMessage().contains(UNAVAILABLE_OPTION));
        }
        // Without the placeholder a raw sink only needs the headers.
        flexible().build().checkUnavailableValueNeedsRowBuilder();
    }

    private static void assertOverrideRefused(StarRocksSinkOptions options,
                                              StreamLoadTableProperties.Builder override, String fragment) {
        options.addTableProperties(override.database("db").table("other").build());
        try {
            properties(options);
            fail("expected ValidationException");
        } catch (ValidationException expected) {
            assertTrue(expected.getMessage(), expected.getMessage().contains(fragment));
            assertTrue(expected.getMessage(), expected.getMessage().contains("db.other"));
        }
    }

    private static StreamLoadTableProperties.Builder jsonOverride() {
        return StreamLoadTableProperties.builder().streamLoadDataFormat(StreamLoadDataFormat.JSON);
    }

    @Test
    public void testTableOverridesAreChecked() {
        mockVersion();
        assertOverrideRefused(flexible().build(), jsonOverride().addProperty("where", "a > 1"), "where");
        assertOverrideRefused(flexible().build(), jsonOverride().addProperty("JSONPATHS", "[\"$.a\"]"), "jsonpaths");
        Map<String, String> common = new HashMap<>();
        common.put("merge_condition", "a");
        assertOverrideRefused(flexible().build(), jsonOverride().addCommonProperties(common), "merge_condition");
        assertOverrideRefused(flexible().build(), jsonOverride().addProperty("enable_merge_commit", "true"),
                "merge commit");
        assertOverrideRefused(flexible().build(), jsonOverride().addProperty("partial_update_mode", "row"), "turn it off");
        assertOverrideRefused(flexible().build(), jsonOverride().addProperty("partial_update", "false"), "turn it off");
        assertOverrideRefused(flexible().build(),
                StreamLoadTableProperties.builder().streamLoadDataFormat(new StreamLoadDataFormat.CSVFormat()), "json");
        assertOverrideRefused(flexible().build(), jsonOverride().addProperty("format", "csv"), "json");
    }

    @Test
    public void testOverrideCannotEnableFlexibleMode() {
        mockVersion();
        assertOverrideRefused(base().withProperty("sink.properties.format", "json").build(),
                jsonOverride().addProperty("partial_update_mode", "flexible_row"), "flexible_row");
    }

    @Test
    public void testHeaderSetTwiceInDifferentCasesIsRefused() {
        mockVersion();
        // A load sends only one of them, so the checks could judge the other.
        assertOverrideRefused(flexible().build(),
                jsonOverride().addProperty("columns", "id").addProperty("COLUMNS", "id,__op=1"), "more than once");
        // Nor can a second spelling turn the mode on behind the sink's checks.
        assertOverrideRefused(base().withProperty("sink.properties.format", "json").build(),
                jsonOverride().addProperty("partial_update_mode", "row")
                        .addProperty("PARTIAL_UPDATE_MODE", "flexible_row"), "flexible_row");
    }

    @Test
    public void testPlainOverrideIsAccepted() {
        mockVersion();
        StarRocksSinkOptions options = flexible().build();
        options.addTableProperties(jsonOverride().database("db").table("other")
                .addProperty("partial_update_mode", "flexible_row")
                .addProperty("timeout", "60")
                .columns("id,uv=hll_hash(user_id)")
                .build());

        assertNotNull(properties(options));
    }

    @Test
    public void testMiniBatchIsRefusedWithAnUnavailableValue() {
        Configuration session = new Configuration();
        session.set(ExecutionConfigOptions.TABLE_EXEC_MINIBATCH_ENABLED, true);
        StarRocksSinkOptions options = flexible().withProperty(UNAVAILABLE_OPTION, UNAVAILABLE).build();

        try {
            options.checkNoMiniBatchWithUnavailableValue(session);
            fail("expected ValidationException");
        } catch (ValidationException expected) {
            assertTrue(expected.getMessage(), expected.getMessage().contains("table.exec.mini-batch.enabled"));
        }

        // Without a placeholder every row carries its full value, so keeping the last one is correct.
        flexible().build().checkNoMiniBatchWithUnavailableValue(session);
        options.checkNoMiniBatchWithUnavailableValue(new Configuration());
    }

    @Test
    public void testColumnsMappingTargets() {
        assertTrue(StarRocksSinkOptions.columnsMappingTargets(null).isEmpty());
        assertTrue(StarRocksSinkOptions.columnsMappingTargets("a, b,`c`").isEmpty());
        assertEquals(new HashSet<>(Collections.singletonList("uv")),
                StarRocksSinkOptions.columnsMappingTargets("id, v, uv = hll_hash(user_id)"));

        // Commas and '=' inside parentheses and quotes belong to the expression.
        Set<String> targets = StarRocksSinkOptions.columnsMappingTargets(
                "id,`UV`=hll_hash(concat(a, ',', b)), x = if(a = b, 1, 0), y, c='k=v,w', d=to_bitmap(k)");
        assertEquals(4, targets.size());
        for (String name : new String[] {"uv", "UV", "x", "c", "d"}) {
            assertTrue(name, targets.contains(name));
        }
        assertFalse(targets.contains("y"));

        // The server drops every backtick of a quoted name, so `__o``p` is __op there.
        assertEquals(new HashSet<>(Arrays.asList("weird", "s", "__op")),
                StarRocksSinkOptions.columnsMappingTargets("`we``ird`=1, s='it\\'s', `__o``p`=0"));

        // The server skips a comment, which could hide a key mapping, here id = id + delta. Quoted text is not one.
        for (String header : new String[] {"id, delta -- note", "id /* x */ = id + delta"}) {
            try {
                StarRocksSinkOptions.columnsMappingTargets(header);
                fail("expected IllegalArgumentException for " + header);
            } catch (IllegalArgumentException expected) {
                assertTrue(expected.getMessage(), expected.getMessage().contains("SQL comment"));
            }
        }
        assertEquals(new HashSet<>(Arrays.asList("c", "a--b")),
                StarRocksSinkOptions.columnsMappingTargets("c='--', `a--b`=\"/*\""));
    }

    static Map<String, Object> column(String name, String keyType, String type, long position) {
        Map<String, Object> column = new HashMap<>();
        column.put("COLUMN_NAME", name);
        column.put("COLUMN_KEY", keyType);
        column.put("DATA_TYPE", type);
        column.put("ORDINAL_POSITION", position);
        return column;
    }

    static void mockColumns(List<Map<String, Object>> columns) {
        new MockUp<StarRocksQueryVisitor>() {
            @Mock
            public List<Map<String, Object>> getTableColumnsMetaData() {
                return columns;
            }

            @Mock
            public Map<String, StarRocksDataType> getFieldMapping() {
                Map<String, StarRocksDataType> mapping = new LinkedHashMap<>();
                for (Map<String, Object> column : columns) {
                    mapping.put(column.get("COLUMN_NAME").toString(),
                            StarRocksDataType.fromString(column.get("DATA_TYPE").toString()));
                }
                return mapping;
            }
        };
    }

    private static ResolvedSchema schema(List<String> primaryKey, Column... columns) {
        return new ResolvedSchema(Arrays.asList(columns), Collections.emptyList(),
                primaryKey.isEmpty() ? null : UniqueConstraint.primaryKey("pk", primaryKey));
    }

    private static void validate(StarRocksSinkOptions options, ResolvedSchema schema) {
        StarRocksSinkTable.builder().sinkOptions(options).build().validateTableStructure(options, schema);
    }

    @Test
    public void testOnlyPrimaryKeyTablesAreAccepted() {
        mockColumns(Arrays.asList(column("id", "DUP", "bigint", 1), column("v", "", "int", 2)));
        ResolvedSchema schema = schema(Collections.emptyList(),
                Column.physical("id", DataTypes.BIGINT()), Column.physical("v", DataTypes.INT()));

        try {
            validate(flexible().build(), schema);
            fail("expected IllegalArgumentException");
        } catch (IllegalArgumentException expected) {
            assertTrue(expected.getMessage(), expected.getMessage().contains("primary key"));
        }
    }

    @Test
    public void testColumnNamesMustMatchExactly() {
        mockColumns(Arrays.asList(column("id", "PRI", "bigint", 1), column("name", "", "varchar", 2)));
        ResolvedSchema schema = schema(Collections.singletonList("id"),
                Column.physical("id", DataTypes.BIGINT().notNull()), Column.physical("Name", DataTypes.STRING()));

        try {
            validate(flexible().build(), schema);
            fail("expected IllegalArgumentException");
        } catch (IllegalArgumentException expected) {
            assertTrue(expected.getMessage(), expected.getMessage().contains("'Name'"));
            assertTrue(expected.getMessage(), expected.getMessage().contains("'name'"));
        }

        // A non flexible load keeps matching names case insensitively.
        validate(base().withProperty("sink.properties.format", "json").build(), schema);
    }

    @Test
    public void testColumnsAJsonKeyCannotWriteAreRefused() {
        String[][] typesAndFunctions = {{"hll", "hll_hash"}, {"bitmap", "to_bitmap"},
            {"percentile", "percentile_hash"}, {"BITMAP", "to_bitmap"}};
        ResolvedSchema schema = schema(Collections.singletonList("id"),
                Column.physical("id", DataTypes.BIGINT().notNull()), Column.physical("uv", DataTypes.STRING()));
        for (String[] typeAndFunction : typesAndFunctions) {
            mockColumns(Arrays.asList(column("id", "PRI", "bigint", 1), column("uv", "", typeAndFunction[0], 2)));
            try {
                validate(flexible().build(), schema);
                fail("expected IllegalArgumentException for " + typeAndFunction[0]);
            } catch (IllegalArgumentException expected) {
                assertTrue(expected.getMessage(), expected.getMessage().contains("'uv'"));
                assertTrue(expected.getMessage(), expected.getMessage().contains("uv=" + typeAndFunction[1] + "("));
            }

            // A column the Flink table does not declare keeps its value, so the table is accepted.
            validate(flexible().build(), schema(Collections.singletonList("id"),
                    Column.physical("id", DataTypes.BIGINT().notNull())));
            // So is one that a mapping computes: the server reads the key only as the mapping's source.
            validate(flexible().withProperty("sink.properties.columns",
                    "`UV`=" + typeAndFunction[1] + "(uv)").build(), schema);
        }
    }

    @Test
    public void testMappingsCannotComputeAPrimaryKeyColumn() {
        mockColumns(Arrays.asList(column("id", "PRI", "bigint", 1), column("delta", "", "bigint", 2)));
        ResolvedSchema schema = schema(Collections.singletonList("id"),
                Column.physical("id", DataTypes.BIGINT().notNull()), Column.physical("delta", DataTypes.BIGINT()));

        // A delete row carries only id, so the server could not compute the key that the upsert wrote.
        try {
            validate(flexible().withProperty("sink.properties.columns", "id,delta,`ID`=id+delta").build(), schema);
            fail("expected IllegalArgumentException");
        } catch (IllegalArgumentException expected) {
            assertTrue(expected.getMessage(), expected.getMessage().contains("primary key column 'ID' of db.t"));
            assertTrue(expected.getMessage(), expected.getMessage().contains("'sink.properties.columns'"));
            assertTrue(expected.getMessage(), expected.getMessage().contains("Flink query"));
        }

        // A mapping of a non key column is accepted.
        validate(flexible().withProperty("sink.properties.columns", "id,delta,delta=delta*2").build(), schema);
    }

    @Test
    public void testMappingsCannotComputeTheOperation() {
        mockColumns(Arrays.asList(column("id", "PRI", "bigint", 1), column("deleted", "", "int", 2)));
        ResolvedSchema schema = schema(Collections.singletonList("id"),
                Column.physical("id", DataTypes.BIGINT().notNull()), Column.physical("deleted", DataTypes.INT()));

        // A delete row carries only id, so the mapping would read NULL and write the delete as an upsert. The
        // server reads `__o``p` as __op too.
        for (String header : new String[] {"id,deleted,`__OP`=if(deleted=1,1,0)", "id,deleted,`__o``p`=0"}) {
            try {
                validate(flexible().withProperty("sink.properties.columns", header).build(), schema);
                fail("expected IllegalArgumentException for " + header);
            } catch (IllegalArgumentException expected) {
                assertTrue(expected.getMessage(), expected.getMessage().contains("'__op'"));
                assertTrue(expected.getMessage(), expected.getMessage().contains("'sink.properties.columns'"));
            }
        }
    }

    @Test
    public void testChecksDoNotDependOnTheDefaultLocale() {
        Locale defaultLocale = Locale.getDefault();
        // A Turkish locale lower-cases I to a dotless i, so ID and TITLE would no longer match id and title.
        Locale.setDefault(new Locale("tr", "TR"));
        try {
            mockColumns(Arrays.asList(column("id", "PRI", "bigint", 1), column("TITLE", "", "varchar", 2)));
            try {
                validate(flexible().build(), schema(Collections.singletonList("id"),
                        Column.physical("id", DataTypes.BIGINT().notNull()),
                        Column.physical("title", DataTypes.STRING())));
                fail("expected IllegalArgumentException");
            } catch (IllegalArgumentException expected) {
                assertTrue(expected.getMessage(), expected.getMessage().contains("'title' is 'TITLE'"));
            }
            try {
                validate(flexible().withProperty("sink.properties.columns", "id,`ID`=id+1").build(),
                        schema(Collections.singletonList("id"), Column.physical("id", DataTypes.BIGINT().notNull())));
                fail("expected IllegalArgumentException");
            } catch (IllegalArgumentException expected) {
                assertTrue(expected.getMessage(), expected.getMessage().contains("primary key column 'ID'"));
            }
        } finally {
            Locale.setDefault(defaultLocale);
        }
    }

    @Test
    public void testPrimaryKeyMustNameEachKeyColumnOnceAsSpelled() {
        mockColumns(Arrays.asList(column("id", "PRI", "bigint", 1), column("k2", "PRI", "bigint", 2),
                column("v", "", "int", 3)));
        Column[] columns = {Column.physical("id", DataTypes.BIGINT().notNull()),
            Column.physical("k2", DataTypes.BIGINT().notNull()), Column.physical("v", DataTypes.INT())};

        // A schema built by hand is not checked by Flink, and both keys match the table's key names case
        // insensitively, but a delete row would leave k2, or id, out.
        for (List<String> primaryKey : Arrays.asList(Arrays.asList("ID", "k2"), Arrays.asList("id", "id"))) {
            try {
                validate(flexible().build(), schema(primaryKey, columns));
                fail("expected IllegalArgumentException for " + primaryKey);
            } catch (IllegalArgumentException expected) {
                assertTrue(expected.getMessage(), expected.getMessage().contains("primary key is " + primaryKey));
            }
        }
        validate(flexible().build(), schema(Arrays.asList("k2", "id"), columns));
    }

    @Test
    public void testMappingChecksReadTheColumnsRegisteredForTheTable() {
        mockColumns(Arrays.asList(column("id", "PRI", "bigint", 1), column("uv", "", "hll", 2)));
        ResolvedSchema schema = schema(Collections.singletonList("id"),
                Column.physical("id", DataTypes.BIGINT().notNull()), Column.physical("uv", DataTypes.STRING()));

        // The override's header replaces the sink's, so the load would send uv without its mapping.
        StarRocksSinkOptions dropsTheMapping = flexible()
                .withProperty("sink.properties.columns", "uv=hll_hash(uv)").build();
        dropsTheMapping.addTableProperties(jsonOverride().database("db").table("t").columns("id,uv").build());
        try {
            validate(dropsTheMapping, schema);
            fail("expected IllegalArgumentException");
        } catch (IllegalArgumentException expected) {
            assertTrue(expected.getMessage(), expected.getMessage().contains("'uv'"));
            assertTrue(expected.getMessage(), expected.getMessage().contains("registered for db.t"));
        }

        // A mapping that only the override carries is sent, so the table is accepted.
        StarRocksSinkOptions mapsInTheOverride = flexible().build();
        mapsInTheOverride.addTableProperties(jsonOverride().database("db").table("t")
                .addProperty("columns", "uv=hll_hash(uv)").build());
        validate(mapsInTheOverride, schema);

        // The last override of the table is the one the load uses.
        StarRocksSinkOptions replacedOverride = flexible().build();
        replacedOverride.addTableProperties(jsonOverride().database("db").table("t").columns("id,uv").build());
        replacedOverride.addTableProperties(jsonOverride().database("db").table("t")
                .columns("uv=hll_hash(uv)").build());
        validate(replacedOverride, schema);

        // These overrides leave this table's header to the sink: one of another table, one registered under
        // another unique key, which the sdk never looks up, one whose columns are only in its common map, which
        // the sdk does not send, and one of another table registered under this table's key, whose per table
        // headers the sdk drops when it rebinds the override to this table.
        Map<String, String> commonColumns = new HashMap<>();
        commonColumns.put("columns", "uv=hll_hash(uv)");
        StreamLoadTableProperties[] unusedOverrides = {
            jsonOverride().database("db").table("other").columns("uv=hll_hash(uv)").build(),
            jsonOverride().uniqueKey("custom").database("db").table("t").columns("uv=hll_hash(uv)").build(),
            jsonOverride().database("db").table("t").addCommonProperties(commonColumns).build(),
            jsonOverride().uniqueKey("db-t").database("db").table("other")
                    .addProperty("columns", "uv=hll_hash(uv)").build()
        };
        for (StreamLoadTableProperties override : unusedOverrides) {
            StarRocksSinkOptions options = flexible().build();
            options.addTableProperties(override);
            try {
                validate(options, schema);
                fail("expected IllegalArgumentException for " + override.getUniqueKey());
            } catch (IllegalArgumentException expected) {
                assertTrue(expected.getMessage(), expected.getMessage().contains("'sink.properties.columns'"));
            }
        }

        // A key mapping in the override is refused like one in the sink's header.
        StarRocksSinkOptions keyInTheOverride = flexible().build();
        keyInTheOverride.addTableProperties(jsonOverride().database("db").table("t")
                .columns("uv=hll_hash(uv),id=id+1").build());
        try {
            validate(keyInTheOverride, schema);
            fail("expected IllegalArgumentException");
        } catch (IllegalArgumentException expected) {
            assertTrue(expected.getMessage(), expected.getMessage().contains("primary key column 'id'"));
            assertTrue(expected.getMessage(), expected.getMessage().contains("registered for db.t"));
        }
    }

    @Test
    public void testColumnTypesThatCannotCarryThePlaceholderAreRefused() {
        mockColumns(Arrays.asList(column("id", "PRI", "bigint", 1), column("tags", "", "string", 2),
                column("m", "", "string", 3), column("r", "", "string", 4)));
        Column id = Column.physical("id", DataTypes.BIGINT().notNull());
        ResolvedSchema[] schemas = {
            schema(Collections.singletonList("id"), id, Column.physical("tags", DataTypes.ARRAY(DataTypes.STRING()))),
            schema(Collections.singletonList("id"), id,
                    Column.physical("m", DataTypes.MAP(DataTypes.STRING(), DataTypes.STRING()))),
            schema(Collections.singletonList("id"), id,
                    Column.physical("r", DataTypes.ROW(DataTypes.FIELD("a", DataTypes.INT()))))
        };
        for (ResolvedSchema schema : schemas) {
            try {
                validate(flexible().withProperty(UNAVAILABLE_OPTION, UNAVAILABLE).build(), schema);
                fail("expected IllegalArgumentException for " + schema);
            } catch (IllegalArgumentException expected) {
                assertTrue(expected.getMessage(), expected.getMessage().contains(schema.getColumnNames().get(1)));
                assertTrue(expected.getMessage(), expected.getMessage().contains("REPLICA IDENTITY FULL"));
            }
            // With no placeholder there is no unchanged TOAST value to protect.
            validate(flexible().build(), schema);
        }
    }

    @Test
    public void testStringAndScalarColumnsAreAcceptedWithThePlaceholder() {
        mockColumns(Arrays.asList(column("id", "PRI", "bigint", 1), column("created_at", "PRI", "datetime", 2),
                column("doc", "", "json", 3), column("v", "", "int", 4), column("d", "", "decimal", 5)));
        ResolvedSchema schema = schema(Arrays.asList("id", "created_at"),
                Column.physical("id", DataTypes.BIGINT().notNull()),
                Column.physical("created_at", DataTypes.TIMESTAMP(3).notNull()),
                Column.physical("doc", DataTypes.STRING()),
                Column.physical("v", DataTypes.INT()),
                Column.physical("d", DataTypes.DECIMAL(10, 2)));

        validate(flexible().withProperty(UNAVAILABLE_OPTION, UNAVAILABLE).build(), schema);
    }

    static final ResolvedSchema CDC_SCHEMA = schema(Collections.singletonList("id"),
            Column.physical("id", DataTypes.BIGINT().notNull()),
            Column.physical("doc", DataTypes.STRING()),
            Column.physical("v", DataTypes.INT()));

    static GenericRowData cdcRow(RowKind kind, long id, String doc, Integer v) {
        return GenericRowData.ofKind(kind, id, doc == null ? null : StringData.fromString(doc), v);
    }

    static void assertCdcRows(List<String> written) {
        assertEquals(written.toString(), 3, written.size());

        JSONObject unchangedToast = JSON.parseObject(written.get(0));
        assertEquals(new HashSet<>(Arrays.asList("id", "v", "__op")), unchangedToast.keySet());
        assertEquals(0, unchangedToast.getIntValue("__op"));

        JSONObject setToNull = JSON.parseObject(written.get(1));
        assertEquals(new HashSet<>(Arrays.asList("id", "doc", "v", "__op")), setToNull.keySet());
        assertNull(setToNull.get("doc"));

        JSONObject delete = JSON.parseObject(written.get(2));
        assertEquals(new HashSet<>(Arrays.asList("id", "__op")), delete.keySet());
        assertEquals(1, delete.getIntValue("__op"));
    }

    @Test
    public void testNewSinkApiWritesFlexibleRows() {
        mockColumns(Arrays.asList(column("id", "PRI", "bigint", 1), column("doc", "", "json", 2),
                column("v", "", "int", 3)));
        StarRocksSinkOptions options = flexible().withProperty(UNAVAILABLE_OPTION, UNAVAILABLE).build();
        validate(options, CDC_SCHEMA);
        StarRocksISerializer serializer = StarRocksSerializerFactory.createSerializer(
                options, CDC_SCHEMA.getColumnNames().toArray(new String[0]));
        StarRocksTableRowTransformer transformer = new StarRocksTableRowTransformer(null);
        transformer.setTableSchema(CDC_SCHEMA);
        transformer.setFlexibleRowProjection(FlexibleRowProjection.create(options, CDC_SCHEMA));
        RowDataSerializationSchema<RowData> schema = new RowDataSerializationSchema<>("db", "t",
                options.supportUpsertDelete(), options.getIgnoreUpdateBefore(), serializer, transformer);
        schema.open(new SerializationSchema.InitializationContext() {
            @Override
            public MetricGroup getMetricGroup() {
                return new UnregisteredMetricsGroup();
            }

            @Override
            public UserCodeClassLoader getUserCodeClassLoader() {
                return null;
            }
        }, null);

        assertNull(schema.serialize(cdcRow(RowKind.UPDATE_BEFORE, 1L, "{\"old\":1}", 1)));
        List<String> written = new ArrayList<>();
        for (RowData row : Arrays.<RowData>asList(
                cdcRow(RowKind.UPDATE_AFTER, 1L, UNAVAILABLE, 2),
                cdcRow(RowKind.UPDATE_AFTER, 1L, null, 3),
                cdcRow(RowKind.DELETE, 1L, UNAVAILABLE, 3))) {
            StarRocksRowData data = schema.serialize(row);
            written.add(data.getRow());
        }

        assertCdcRows(written);

        // A caller without an initialization context still gets flexible rows.
        schema.open(null, null);
        assertEquals(new HashSet<>(Arrays.asList("id", "v", "__op")),
                JSON.parseObject(schema.serialize(cdcRow(RowKind.UPDATE_AFTER, 1L, UNAVAILABLE, 2)).getRow()).keySet());
    }
}
