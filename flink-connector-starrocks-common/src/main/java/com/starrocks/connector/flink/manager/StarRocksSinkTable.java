/*
 * Copyright 2021-present StarRocks, Inc. All rights reserved.
 *
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package com.starrocks.connector.flink.manager;

import com.google.common.collect.Ordering;
import com.starrocks.connector.flink.connection.StarRocksJdbcConnectionOptions;
import com.starrocks.connector.flink.connection.StarRocksJdbcConnectionProvider;
import com.starrocks.connector.flink.row.sink.FlexibleRowProjection;
import com.starrocks.connector.flink.row.sink.StarRocksSinkOP;
import com.starrocks.connector.flink.table.StarRocksDataType;
import com.starrocks.connector.flink.table.sink.StarRocksSinkOptions;
import org.apache.flink.table.catalog.Column;
import org.apache.flink.table.catalog.ResolvedSchema;
import org.apache.flink.table.catalog.UniqueConstraint;
import org.apache.flink.table.types.logical.LogicalTypeRoot;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
public class StarRocksSinkTable {

    private final String database;
    private final String table;

    private volatile String version;

    private final StarRocksQueryVisitor starRocksQueryVisitor;

    // Whether the columns in the schema of flink and starrocks are aligned, that's, they
    // have the same number of columns, column names and positions are the same, and the
    // types are compatible. false indicates that they are not aligned or unknown. Note
    // that primary key table has an implicit __op column when loading, so flink and starrocks
    // schema always are unaligned for primary key table.
    private boolean flinkAndStarRocksSchemaAligned = false;

    private StarRocksSinkTable(Builder builder) {
        this.database = builder.database;
        this.table = builder.table;

        StarRocksJdbcConnectionOptions options =
                new StarRocksJdbcConnectionOptions(builder.jdbcUrl, builder.username, builder.password);
        StarRocksJdbcConnectionProvider jdbcConnectionProvider = new StarRocksJdbcConnectionProvider(options);
        this.starRocksQueryVisitor = new StarRocksQueryVisitor(jdbcConnectionProvider, builder.database, builder.table);
    }

    public static StarRocksSinkTable.Builder builder() {
        return new StarRocksSinkTable.Builder();
    }

    public boolean isFlinkAndStarRocksColumnsAligned() {
        return flinkAndStarRocksSchemaAligned;
    }

    public String getVersion() {
        if (version == null) {
            synchronized (this) {
                if (version == null) {
                    version = starRocksQueryVisitor.getStarRocksVersion();
                }
            }
        }
        return version;
    }

    public boolean isOpAutoProjectionInJson() {
        return version == null || version.length() > 0 && !version.trim().startsWith("1.");
    }

    public Map<String, StarRocksDataType> getFieldMapping() {
        return starRocksQueryVisitor.getFieldMapping();
    }

    public void validateTableStructure(StarRocksSinkOptions sinkOptions, ResolvedSchema flinkSchema) {
        if (flinkSchema == null) {
            return;
        }

        // 1. verify the pk constraint if it's a primary key table
        Optional<UniqueConstraint> constraint = flinkSchema.getPrimaryKey();
        List<Map<String, Object>> rows = starRocksQueryVisitor.getTableColumnsMetaData();
        if (rows == null || rows.isEmpty()) {
            throw new IllegalArgumentException("Couldn't get the sink table's column info.");
        }
        // validate primary keys
        List<String> primaryKeys = new ArrayList<>();
        for (Map<String, Object> row : rows) {
            String keysType = row.get("COLUMN_KEY").toString();
            if (!"PRI".equals(keysType)) {
                continue;
            }
            primaryKeys.add(row.get("COLUMN_NAME").toString().toLowerCase());
        }
        if (!primaryKeys.isEmpty()) {
            if (!constraint.isPresent()) {
                throw new IllegalArgumentException("Primary keys not defined in the sink `ResolvedSchema`.");
            }
            if (constraint.get().getColumns().size() != primaryKeys.size() ||
                    !constraint.get().getColumns().stream().allMatch(col -> primaryKeys.contains(col.toLowerCase()))) {
                throw new IllegalArgumentException("Primary keys of the flink `ResolvedSchema` do not match with the ones from starrocks table.");
            }
            sinkOptions.enableUpsertDelete();
        }

        if (sinkOptions.isFlexiblePartialUpdate()) {
            validateForFlexiblePartialUpdate(sinkOptions, flinkSchema, rows);
        }

        if (sinkOptions.hasColumnMappingProperty()) {
            return;
        }

        if (sinkOptions.isColumnsFromFlinkSchema()) {
            StarRocksSinkOptions.checkMergingKeysDeclared(rows, flinkSchema.getColumnNames().toArray(new String[0]), table);
        }

        // 2. verify the columns of flink are contained in the starrocks schema
        // and the type is compatible
        Map<String, Map<String, Object>> starrocksColumnMapping = new HashMap<>();
        for (Map<String, Object> row : rows) {
            String name = row.get("COLUMN_NAME").toString().toLowerCase();
            starrocksColumnMapping.put(name, row);
        }

        // the position where a flink column is in the schema of starrocks
        List<Long> columnPositionInStarRocksSchema = new ArrayList<>();
        for (Column column : flinkSchema.getColumns()) {
            Map<String, Object> srColumn = starrocksColumnMapping.get(column.getName().toLowerCase());
            if (srColumn == null) {
                throw new IllegalArgumentException("StarRocks does not have column " + column.getName());
            }

            String srType = srColumn.get("DATA_TYPE").toString().toLowerCase();
            // Some types of StarRocks, such as json, are not mapped to Flink natively,
            // and there will be no entry in typesMap, but they can be represented as
            // STRING in Flink generally, so we think the type is matched even if
            // typesMap does not contain the srType
            boolean typeMatched = !typesMap.containsKey(srType) || typesMap.get(srType).contains(column.getDataType().getLogicalType().getTypeRoot());
            if (!typeMatched) {
                throw new IllegalArgumentException(
                        String.format("Flink and StarRocks types are not matched for column %s, " +
                                "flink type is %s, starrocks type is %s", column.getName(), column.getDataType(), srType));
            }
            columnPositionInStarRocksSchema.add((long) srColumn.get("ORDINAL_POSITION"));
        }
        sinkOptions.setTableSchemaFieldNames(flinkSchema.getColumnNames().toArray(new String[0]));

        // 3. decide whether the schemas of flink and starrocks are aligned
        if (!primaryKeys.isEmpty()) {
            // always unaligned for primary key tale
            flinkAndStarRocksSchemaAligned = false;
        } else {
            // aligned if the number of columns is same, and the positions are ordered
            flinkAndStarRocksSchemaAligned = flinkSchema.getColumns().size() == starrocksColumnMapping.size() &&
                    Ordering.natural().isOrdered(columnPositionInStarRocksSchema);
        }
    }

    private void validateForFlexiblePartialUpdate(StarRocksSinkOptions sinkOptions, ResolvedSchema flinkSchema,
                                                  List<Map<String, Object>> columns) {
        // The server matches column names with this comparator. Lower-casing the names first would not match the
        // same ones: the result depends on the locale, and can be longer than the name.
        Set<String> primaryKeys = new TreeSet<>(String.CASE_INSENSITIVE_ORDER);
        Map<String, String> columnNames = new TreeMap<>(String.CASE_INSENSITIVE_ORDER);
        Map<String, String> columnTypes = new TreeMap<>(String.CASE_INSENSITIVE_ORDER);
        for (Map<String, Object> column : columns) {
            String name = column.get("COLUMN_NAME").toString();
            columnNames.put(name, name);
            columnTypes.put(name, column.get("DATA_TYPE").toString().toLowerCase(Locale.ROOT));
            if ("PRI".equals(column.get("COLUMN_KEY").toString())) {
                primaryKeys.add(name);
            }
        }
        if (primaryKeys.isEmpty()) {
            throw new IllegalArgumentException("Flexible partial update only supports primary key tables, but "
                    + database + "." + table + " is not one.");
        }
        // The connector finds the key columns of a row by the names in the Flink primary key, spelled as the
        // Flink columns are. Flink SQL checks that, but a schema built in a DataStream job may name a key column
        // twice or in another case, and the connector would then leave a key column out of a delete row.
        List<String> keys = flinkSchema.getPrimaryKey().map(UniqueConstraint::getColumns)
                .orElse(Collections.emptyList());
        if (new HashSet<>(keys).size() != keys.size() || !flinkSchema.getColumnNames().containsAll(keys)) {
            throw new IllegalArgumentException("Flexible partial update needs the Flink primary key to name each key "
                    + "column once, spelled as the Flink column is, but the primary key is " + keys
                    + " and the Flink columns are " + flinkSchema.getColumnNames() + ".");
        }
        // A mapping in the columns header can compute a column that a JSON key cannot write.
        Set<String> mappedColumns = StarRocksSinkOptions.columnsMappingTargets(
                sinkOptions.getSinkStreamLoadProperties().get(StarRocksSinkOptions.COLUMNS_KEY));
        String columnsOption =
                "'" + StarRocksSinkOptions.SINK_PROPERTIES_PREFIX + StarRocksSinkOptions.COLUMNS_KEY + "'";
        // A delete row carries only the primary key, so a mapping that computes a key column may lack the other
        // fields it reads. The server would then compute another key, and the delete would miss the row or fail.
        for (String mapped : mappedColumns) {
            if (primaryKeys.contains(mapped)) {
                throw new IllegalArgumentException("Flexible partial update cannot compute the primary key column '"
                        + mapped + "' of " + database + "." + table + " with a mapping in " + columnsOption
                        + ". The connector writes a delete as its primary key columns only, so the mapping would not "
                        + "get the other fields it may read, and the delete would miss the row or fail the load. "
                        + "Compute the key in the Flink query instead.");
            }
        }
        // The server computes a mapping of __op with NULL for the fields a row leaves out, so the operation of a
        // delete, which carries only the primary key, or of an update that leaves a TOAST column out could flip.
        if (mappedColumns.contains(StarRocksSinkOP.COLUMN_KEY)) {
            throw new IllegalArgumentException("Flexible partial update cannot compute '" + StarRocksSinkOP.COLUMN_KEY
                    + "' with a mapping in " + columnsOption + ". The server computes the mapping with NULL for every "
                    + "field a row leaves out, and a delete row carries only its primary key, so a delete could turn "
                    + "into an upsert. Remove the mapping.");
        }
        // The server matches the keys of a JSON row to column names case sensitively, and treats a key
        // it does not recognize as absent. A differently cased Flink column would silently not be updated.
        for (String field : flinkSchema.getColumnNames()) {
            String columnName = columnNames.get(field);
            if (columnName != null && !columnName.equals(field)) {
                throw new IllegalArgumentException("Flexible partial update matches column names case sensitively, "
                        + "but the Flink column '" + field + "' is '" + columnName + "' in " + database + "." + table
                        + ". Rename the Flink column to match.");
            }
            // The server skips a JSON key that is neither a column nor a source field of the columns header. A key
            // column cannot be such a source field, because no mapping may compute the key.
            if (columnName == null && (!sinkOptions.hasColumnMappingProperty() || keys.contains(field))) {
                throw new IllegalArgumentException("Flexible partial update cannot write the Flink column '" + field
                        + "', because " + database + "." + table + " has no column of exactly that name. Rename the "
                        + "Flink column to match the table.");
            }
            // These types only take a value through a function in a columns mapping. Unless a mapping computes
            // the column, the server rejects every row that carries its key.
            String columnType = columnTypes.get(field);
            if (TYPES_FLEXIBLE_ROW_CANNOT_WRITE.contains(columnType) && !mappedColumns.contains(field)) {
                throw new IllegalArgumentException("Flexible partial update cannot write the "
                        + columnType + " column '" + field + "' of " + database + "." + table
                        + " from a JSON key, and the server rejects every row that carries it. Remove it from the "
                        + "Flink table, and it keeps its current value, or compute it with a mapping in "
                        + columnsOption + ", such as " + field + "=" + MAPPING_FUNCTIONS.get(columnType)
                        + "(<source field>).");
            }
        }
        if (sinkOptions.getFlexiblePartialUpdateUnavailableValue() != null) {
            FlexibleRowProjection.checkColumnTypes(flinkSchema);
        }
    }

    public static class Builder {
        private String database;
        private String table;
        private String jdbcUrl;
        private String username;
        private String password;

        public Builder database(String database) {
            this.database = database;
            return this;
        }

        public Builder table(String table) {
            this.table = table;
            return this;
        }

        public Builder jdbcUrl(String jdbcUrl) {
            this.jdbcUrl = jdbcUrl;
            return this;
        }

        public Builder username(String username) {
            this.username = username;
            return this;
        }

        public Builder password(String password) {
            this.password = password;
            return this;
        }

        public Builder sinkOptions(StarRocksSinkOptions sinkOptions) {
            this.jdbcUrl = sinkOptions.getJdbcUrl();
            this.username = sinkOptions.getUsername();
            this.password = sinkOptions.getPassword();
            this.database = sinkOptions.getDatabaseName();
            this.table = sinkOptions.getTableName();
            return this;
        }

        public StarRocksSinkTable build() {
            return new StarRocksSinkTable(this);
        }
    }

    private static final Set<String> TYPES_FLEXIBLE_ROW_CANNOT_WRITE =
            new HashSet<>(Arrays.asList("hll", "bitmap", "percentile"));
    // The function that turns a source field into a value of each of those types.
    private static final Map<String, String> MAPPING_FUNCTIONS = new HashMap<>();

    static {
        MAPPING_FUNCTIONS.put("hll", "hll_hash");
        MAPPING_FUNCTIONS.put("bitmap", "to_bitmap");
        MAPPING_FUNCTIONS.put("percentile", "percentile_hash");
    }

    private static final Map<String, List<LogicalTypeRoot>> typesMap = new HashMap<>();

    static {
        typesMap.put("bigint", Arrays.asList(LogicalTypeRoot.BIGINT, LogicalTypeRoot.INTEGER, LogicalTypeRoot.BINARY));
        typesMap.put("largeint", Arrays.asList(LogicalTypeRoot.DECIMAL, LogicalTypeRoot.BIGINT, LogicalTypeRoot.INTEGER, LogicalTypeRoot.BINARY));
        typesMap.put("char", Arrays.asList(LogicalTypeRoot.CHAR, LogicalTypeRoot.VARCHAR));
        typesMap.put("date", Arrays.asList(LogicalTypeRoot.DATE, LogicalTypeRoot.VARCHAR));
        typesMap.put("datetime", Arrays.asList(LogicalTypeRoot.TIMESTAMP_WITHOUT_TIME_ZONE, LogicalTypeRoot.TIMESTAMP_WITH_LOCAL_TIME_ZONE, LogicalTypeRoot.VARCHAR));
        typesMap.put("decimal", Arrays.asList(LogicalTypeRoot.DECIMAL, LogicalTypeRoot.BIGINT, LogicalTypeRoot.INTEGER, LogicalTypeRoot.DOUBLE, LogicalTypeRoot.FLOAT));
        typesMap.put("double", Arrays.asList(LogicalTypeRoot.DOUBLE, LogicalTypeRoot.BIGINT, LogicalTypeRoot.INTEGER));
        typesMap.put("float", Arrays.asList(LogicalTypeRoot.FLOAT, LogicalTypeRoot.INTEGER));
        typesMap.put("int", Arrays.asList(LogicalTypeRoot.INTEGER, LogicalTypeRoot.BINARY));
        typesMap.put("tinyint", Arrays.asList(LogicalTypeRoot.TINYINT, LogicalTypeRoot.INTEGER, LogicalTypeRoot.BINARY, LogicalTypeRoot.BOOLEAN));
        typesMap.put("smallint", Arrays.asList(LogicalTypeRoot.SMALLINT, LogicalTypeRoot.INTEGER, LogicalTypeRoot.BINARY));
        typesMap.put("varchar", Arrays.asList(LogicalTypeRoot.VARCHAR, LogicalTypeRoot.ARRAY, LogicalTypeRoot.MAP, LogicalTypeRoot.ROW));
        typesMap.put("string", Arrays.asList(LogicalTypeRoot.CHAR, LogicalTypeRoot.VARCHAR, LogicalTypeRoot.ARRAY, LogicalTypeRoot.MAP, LogicalTypeRoot.ROW));
    }

}
