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

import org.apache.flink.api.java.tuple.Tuple2;
import org.apache.flink.configuration.ConfigOption;
import org.apache.flink.configuration.ConfigOptions;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.configuration.ReadableConfig;
import org.apache.flink.table.api.ValidationException;
import org.apache.flink.table.api.config.ExecutionConfigOptions;
import org.apache.flink.table.factories.FactoryUtil;
import org.apache.flink.util.Preconditions;

import com.starrocks.connector.flink.manager.StarRocksSinkTable;
import com.starrocks.connector.flink.row.sink.StarRocksDelimiterParser;
import com.starrocks.data.load.stream.StreamLoadDataFormat;
import com.starrocks.data.load.stream.StreamLoadUtils;
import com.starrocks.data.load.stream.mergecommit.LoadParameters;
import com.starrocks.data.load.stream.properties.StreamLoadProperties;
import com.starrocks.data.load.stream.properties.StreamLoadTableProperties;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.annotation.Nullable;

import java.io.Serializable;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;
import java.util.stream.Collectors;

import static org.apache.http.protocol.HttpRequestExecutor.DEFAULT_WAIT_FOR_CONTINUE;

public class StarRocksSinkOptions implements Serializable {

    private static final Logger log = LoggerFactory.getLogger(StarRocksSinkOptions.class);

    private static final long serialVersionUID = 1L;
    private static final long KILO_BYTES_SCALE = 1024L;
    public static final long MEGA_BYTES_SCALE = KILO_BYTES_SCALE * KILO_BYTES_SCALE;
    private static final long GIGA_BYTES_SCALE = MEGA_BYTES_SCALE * KILO_BYTES_SCALE;

    public enum StreamLoadFormat {
        CSV, JSON;
    }

    private static final String FORMAT_KEY = "format";

    // required sink configurations
    public static final ConfigOption<String> JDBC_URL = ConfigOptions.key("jdbc-url")
            .stringType().noDefaultValue().withDescription("Url of the jdbc like: `jdbc:mysql://fe_ip1:query_port,fe_ip2:query_port...`.");
    public static final ConfigOption<List<String>> LOAD_URL = ConfigOptions.key("load-url")
            .stringType().asList().noDefaultValue().withDescription("Url of the stream load, if you you don't specify the http/https prefix, the default http. like: `fe_ip1:http_port;http://fe_ip2:http_port;https://fe_nlb`.");
    public static final ConfigOption<String> DATABASE_NAME = ConfigOptions.key("database-name")
            .stringType().noDefaultValue().withDescription("Database name of the stream load.");
    public static final ConfigOption<String> TABLE_NAME = ConfigOptions.key("table-name")
            .stringType().noDefaultValue().withDescription("Table name of the stream load.");
    public static final ConfigOption<String> USERNAME = ConfigOptions.key("username")
            .stringType().noDefaultValue().withDescription("StarRocks user name.");
    public static final ConfigOption<String> PASSWORD = ConfigOptions.key("password")
            .stringType().noDefaultValue().withDescription("StarRocks user password.");

    // optional sink configurations
    public static final ConfigOption<String> SINK_VERSION = ConfigOptions.key("sink.version")
            .stringType()
            .defaultValue("AUTO")
            .withDescription("Version of the sink");

    public static final ConfigOption<String> SINK_LABEL_PREFIX = ConfigOptions.key("sink.label-prefix")
            .stringType().noDefaultValue().withDescription("The prefix of the stream load label. Available values are within [-_A-Za-z0-9]");
    public static final ConfigOption<Integer> SINK_CONNECT_TIMEOUT = ConfigOptions.key("sink.connect.timeout-ms")
            .intType().defaultValue(30000).withDescription("Timeout in millisecond for connecting to the `load-url`.");

    public static final ConfigOption<Integer> SINK_SOCKET_TIMEOUT = ConfigOptions.key("sink.socket.timeout-ms")
            .intType().defaultValue(-1).withDescription("Timeout in milliseconds that the http client waits for data or, put differently, " +
                    "a maximum period inactivity between two consecutive data packets. The default value -1 is same as that of apache http " +
                    "client which is interpreted as undefined (system default if applicable). A timeout value of zero is interpreted as " +
                    "an infinite timeout. You can use this option to fail the stream load from the connector side if the http client does not " +
                    "receive response from StarRocks before timeout. The other option 'sink.properties.timeout' take effects on the StarRocks " +
                    "side, but the response to the client may delay in some unexpected cases. If you want to have a strict timeout from the " +
                    "connector side, you can set this option to an acceptable value.");
    public static final ConfigOption<Integer> SINK_WAIT_FOR_CONTINUE_TIMEOUT = ConfigOptions.key("sink.wait-for-continue.timeout-ms")
            .intType().defaultValue(30000).withDescription("Timeout in millisecond to wait for 100-continue response for http client.");
    public static final ConfigOption<Integer> SINK_IO_THREAD_COUNT = ConfigOptions.key("sink.io.thread-count")
            .intType().defaultValue(2).withDescription("Stream load thread count");
    public static final ConfigOption<Boolean> SINK_HTTP_KEEP_ALIVE_ENABLED = ConfigOptions.key("sink.http.keep-alive.enabled")
            .booleanType().defaultValue(false).withDescription("Whether stream loads and transaction requests reuse HTTP " +
                    "connections (keep-alive) instead of opening a new connection for every request. Takes effect with " +
                    "sink.version V2. Off by default: every request opens a new connection unless this is set to true.");
    public static final ConfigOption<Integer> SINK_HTTP_KEEP_ALIVE_IDLE_TIMEOUT = ConfigOptions.key("sink.http.keep-alive.idle-timeout-ms")
            .intType().defaultValue(60000).withDescription("Timeout in milliseconds after which an idle kept-alive HTTP " +
                    "connection is no longer reused; it is closed within 10 seconds after the timeout. It must be " +
                    "shorter than the idle timeout of any proxy or load balancer between Flink and StarRocks. For " +
                    "example, an AWS Network Load Balancer drops connections idle for 350 seconds by default.");

    public static final ConfigOption<Long> SINK_CHUNK_LIMIT = ConfigOptions.key("sink.chunk-limit")
            .longType().defaultValue(3 * GIGA_BYTES_SCALE).withDescription("Data chunk size in a http request for stream load");

    public static final ConfigOption<Long> SINK_SCAN_FREQUENCY = ConfigOptions.key("sink.scan-frequency.ms")
            .longType().defaultValue(50L).withDescription("Scan frequency in milliseconds.");

    public static final ConfigOption<String> SINK_SEMANTIC = ConfigOptions.key("sink.semantic")
            .stringType().defaultValue(StarRocksSinkSemantic.AT_LEAST_ONCE.getName()).withDescription("Fault tolerance guarantee. `at-least-once` or `exactly-once`");
    public static final ConfigOption<Long> SINK_BATCH_MAX_SIZE = ConfigOptions.key("sink.buffer-flush.max-bytes")
            .longType().defaultValue(90L * MEGA_BYTES_SCALE).withDescription("Max data bytes of the flush.");
    public static final ConfigOption<Long> SINK_BATCH_MAX_ROWS = ConfigOptions.key("sink.buffer-flush.max-rows")
            .longType().defaultValue(500000L).withDescription("Max row count of the flush.");
    public static final ConfigOption<Long> SINK_BATCH_FLUSH_INTERVAL = ConfigOptions.key("sink.buffer-flush.interval-ms")
            .longType().defaultValue(300000L).withDescription("Flush interval of the row batch in millisecond.");

    public static final ConfigOption<Boolean> SINK_AT_LEAST_ONCE_USE_TRANSACTION_LOAD = ConfigOptions.key("sink.at-least-once.use-transaction-stream-load")
            .booleanType().defaultValue(true).withDescription("Whether to use transaction stream load for at-least-once when it's available.");

    public static final ConfigOption<Boolean> SINK_MULTI_TABLE_TXN_ENABLED = ConfigOptions.key("sink.transaction.multi-table.enabled")
            .booleanType().defaultValue(false).withDescription("Whether to enable multi-table atomic transaction. " +
                    "When enabled, all tables written within the same flush cycle share one StarRocks transaction label, " +
                    "and are atomically committed together. Requires StarRocks >= 4.0 and sink.version=V2. " +
                    "Only at-least-once semantics is supported; exactly-once is not compatible with multi-table transactions.");

    public static final ConfigOption<Long> SINK_MULTI_TABLE_TXN_BUFFER_SIZE =
            ConfigOptions.key("sink.transaction.multi-table.buffer-size")
                    .longType()
                    .defaultValue(128L * MEGA_BYTES_SCALE)
                    .withDescription("Global buffer size in bytes for multi-table transaction mode. " +
                            "When the total buffered data across all tables reaches this threshold, " +
                            "a flush is triggered. Default is 128MB.");

    public static final ConfigOption<Long> SINK_MULTI_TABLE_TXN_MAX_TXN_BYTES =
            ConfigOptions.key("sink.transaction.multi-table.max-txn-bytes")
                    .longType()
                    .defaultValue(0L)
                    .withDescription("Multi-table transaction mode: hard limit in bytes on the in-progress " +
                            "source-transaction data one sink subtask may buffer while waiting for txnEnd. " +
                            "The writer never blocks on data that cannot be flushed before txnEnd, so a single " +
                            "source transaction may grow past 2 x buffer-size; this option bounds that growth " +
                            "and fails the job with a clear error when exceeded. 0 (default) means no limit, " +
                            "i.e. the JVM heap is the only bound.");

    public static final ConfigOption<Long> SINK_MULTI_TABLE_TXN_MINI_SWITCH_INTERVAL_MS =
            ConfigOptions.key("sink.transaction.multi-table.mini-switch-interval-ms")
                    .longType()
                    .defaultValue(-1L)
                    .withDescription("Multi-table transaction mode: minimum interval (ms) between chunk " +
                            "switches per partition. Within the interval, source transactions are batched " +
                            "into a single stream-load, bounding the number of HTTP requests. " +
                            "-1 (default) auto-derives min(1000, max(500, sink.buffer-flush.interval-ms/4)).");

    public static final ConfigOption<Long> SINK_MULTI_TABLE_TXN_MIN_SWITCH_BYTES =
            ConfigOptions.key("sink.transaction.multi-table.min-switch-bytes")
                    .longType()
                    .defaultValue(MEGA_BYTES_SCALE)
                    .withDescription("Multi-table transaction mode: an interval-elapsed chunk switch only " +
                            "fires once a region's active chunk has accumulated at least this many bytes, " +
                            "so a low-volume partition batches more source transactions into one stream-load " +
                            "instead of emitting many tiny requests. Half-full headroom or buffer-size memory " +
                            "pressure still forces a switch regardless. Default 1MB; <=0 disables the size gate.");

    public static final ConfigOption<Integer> SINK_MAX_RETRIES = ConfigOptions.key("sink.max-retries")
            .intType().defaultValue(3).withDescription("Max flushing retry times of the row batch.");

    public static final ConfigOption<Integer> SINK_RETRY_INTERVAL = ConfigOptions.key("sink.retry.interval-ms")
            .intType().defaultValue(10000).withDescription("Interval in milliseconds between tries.");

    public static final ConfigOption<Long> SINK_BATCH_OFFER_TIMEOUT = ConfigOptions.key("sink.buffer-flush.enqueue-timeout-ms")
            .longType().defaultValue(600000L).withDescription("Offer to flushQueue timeout in millisecond.");
    public static final ConfigOption<Integer> SINK_METRIC_HISTOGRAM_WINDOW_SIZE = ConfigOptions.key("sink.metric.histogram-window-size")
            .intType().defaultValue(100).withDescription("Window size of histogram metrics.");

    public static final ConfigOption<Boolean> SINK_JSON_COLUMNS_FROM_FLINK_SCHEMA =
            ConfigOptions.key("sink.json.columns-from-flink-schema")
            .booleanType().defaultValue(false).withDescription("Whether the Stream Load columns header is derived " +
                    "from the Flink table schema when the format is json. By default no header is sent for json, so " +
                    "the server declares every table column and a column the payload does not carry is stored as NULL " +
                    "even when it has a DEFAULT. When true, the Flink table's columns are sent as the header, so a " +
                    "column the Flink schema does not declare is left off and the server applies its DEFAULT. " +
                    "Requires a Flink schema and sink.properties.format=json; cannot be combined with " +
                    "sink.properties.columns or sink.properties.jsonpaths.");
    public static final ConfigOption<String> SINK_FLEXIBLE_PARTIAL_UPDATE_UNAVAILABLE_VALUE =
            ConfigOptions.key("sink.flexible-partial-update.unavailable-value")
            .stringType().noDefaultValue().withDescription("Only valid with " +
                    "sink.properties.partial_update_mode=flexible_row. The value a CDC source emits for a column " +
                    "it could not read, such as __debezium_unavailable_value for an unchanged PostgreSQL TOAST " +
                    "column. A non primary key column holding exactly this value is left out of the row, so " +
                    "StarRocks keeps the column's current value instead of storing the placeholder.");

    /** What to do with an INSERT row that carries the unavailable value. */
    public enum UnavailableValueOnInsert {
        /** Write the row without the column, and report it in the log and a metric. */
        LOG,
        /** Fail the job. */
        FAIL
    }

    public static final ConfigOption<UnavailableValueOnInsert> SINK_FLEXIBLE_PARTIAL_UPDATE_UNAVAILABLE_VALUE_ON_INSERT =
            ConfigOptions.key("sink.flexible-partial-update.unavailable-value-on-insert")
            .enumType(UnavailableValueOnInsert.class).defaultValue(UnavailableValueOnInsert.LOG)
            .withDescription("What to do with an INSERT row that carries the unavailable value. Such a row is " +
                    "either the first change of a key the job has not seen, which Flink SQL emits as an INSERT and " +
                    "where leaving the column out is correct, or the new row of an UPDATE that changed the primary " +
                    "key, where the column has no stored value and takes its default. 'log' writes the row " +
                    "without the column, and reports it in a WARN log and the metric " +
                    "totalUnavailableValueInsertRows. 'fail' fails the job, and only suits a job that starts from " +
                    "a full snapshot and keeps every key in state.");
    public static final ConfigOption<Boolean> SINK_IGNORE_UPDATE_BEFORE = ConfigOptions.key("sink.ignore.update-before")
            .booleanType().defaultValue(true).withDescription("Whether to ignore update_before records. In general, update_before " +
                    "and update_after have the same primary key, and appear in pair, so we only need to write the update_after " +
                    "record to StarRocks, and ignore the update_before. But that hasn't always been the case, for example, if the " +
                    "user updates one row with the primary key changed in the OLTP, and Flink cdc will generate a before and after" +
                    "records, but they have the different primary keys. The connector should delete the update_before row, and " +
                    "insert the update_after row in StarRocks, and this options should be set false for this case. Note that how " +
                    "to set this options depends on the user case.");

    public static final ConfigOption<Boolean> SINK_ENABLE_EXACTLY_ONCE_LABEL_GEN = ConfigOptions.key("sink.exactly-once.enable-label-gen")
            .booleanType().defaultValue(true).withDescription("Only available when using exactly-once and sink.label-prefix is set. " +
                    "When it's true, the connector will generate label in the format '{labelPrefix}-{tableName}-{subtaskIndex}-{id}'. " +
                    "This format could be used to track lingering transactions.");

    public static final ConfigOption<Boolean> SINK_ABORT_LINGERING_TXNS = ConfigOptions.key("sink.exactly-once.enable-abort-lingering-txn")
            .booleanType().defaultValue(true).withDescription("Only available when using exactly-once and sink.label-prefix is set. " +
                    "Whether to abort lingering transactions when the job restore.");

    public static final ConfigOption<Integer> SINK_ABORT_CHECK_NUM_TXNS = ConfigOptions.key("sink.exactly-once.check-num-lingering-txn")
            .intType().defaultValue(-1).withDescription("Only available when sink.exactly-once.abort-lingering-txn is enabled. " +
                    "The number of transactions to check if they are lingering. -1 indicates that check until finding the first " +
                    "transaction that is not lingering.");

    public static final ConfigOption<Boolean> SINK_IGNORE_COMMIT_ERROR = ConfigOptions.key("sink.exactly-once.ignore-commit-error")
            .booleanType().defaultValue(false).withDescription("Only available when using exactly-once with the unified " +
                    "sink api (sink.use.new-sink-api, always on Flink 2.x). Whether to log and " +
                    "skip a transaction that still fails to commit after sink.max-retries, instead of failing the job. Only " +
                    "use it to recover a job whose checkpointed transactions have expired, for example when restoring from " +
                    "an old checkpoint: the data of a skipped transaction is lost.");

    public static final ConfigOption<Boolean> SINK_USE_NEW_SINK_API = ConfigOptions.key("sink.use.new-sink-api")
            .booleanType().defaultValue(false).withDescription("Whether to use the implementation with the unified sink api " +
                    "described in Flink FLIP-191. When not set explicitly, it defaults to false on Flink 1.x (where the " +
                    "legacy SinkFunction api still exists) and to true on Flink 2.x (where the legacy api was removed, " +
                    "making the unified sink the only choice). Note that it's not compatible after changing the flag, " +
                    "that's, you can't recover from the previous job after changing the flag.");

    public static final ConfigOption<Boolean> SINK_BLACKHOLE = ConfigOptions.key("sink.blackhole").booleanType().defaultValue(false);

    public static final ConfigOption<Integer> SINK_PARALLELISM = FactoryUtil.SINK_PARALLELISM;

    public static final ConfigOption<Boolean> SINK_WRAP_JSON_AS_ARRAY = ConfigOptions.key("sink.wrap-json-as-array")
            .booleanType()
            .defaultValue(false)
            .withDescription("Whether wrap data as array or not.");

    public static final ConfigOption<Boolean> SINK_SANITIZE_ERROR_LOG = ConfigOptions.key("sink.sanitize-error-log")
            .booleanType()
            .defaultValue(false)
            .withDescription("When true, row data and column values in Stream-Load error logs are redacted.");

    public static final ConfigOption<Integer> SINK_PUBLISH_TIMEOUT = ConfigOptions.key("sink.publish-timeout.ms")
            .intType()
            .defaultValue(-1)
            .withDescription("Timeout in milliseconds for publish phase. If the transaction stays in COMMITTED " +
                    "status longer than this timeout, consider it as success. Default is -1 which means using " +
                    "StarRocks server-side default behavior. When merge commit is enabled, default is 10000ms.");

    // Sink semantic
    private static final Set<String> SINK_SEMANTIC_ENUMS = Arrays.stream(StarRocksSinkSemantic.values()).map(s -> s.getName()).collect(Collectors.toSet());
    // wild stream load properties' prefix
    public static final String SINK_PROPERTIES_PREFIX = "sink.properties.";
    public static final String COLUMNS_KEY = "columns";
    /** Raised wherever the Flink schema is needed to derive the header and there is none. */
    public static final String COLUMNS_FROM_FLINK_SCHEMA_NEEDS_SCHEMA_MESSAGE =
            "sink.json.columns-from-flink-schema=true needs a Flink schema, which this sink does not have. "
            + "Use the table API or a schema aware sink, or set " + SINK_PROPERTIES_PREFIX + COLUMNS_KEY
            + " explicitly.";
    public static final String PARTIAL_UPDATE_KEY = "partial_update";
    public static final String PARTIAL_UPDATE_MODE_KEY = "partial_update_mode";
    /** The server matches this value case sensitively. Any other spelling is a plain partial update. */
    public static final String FLEXIBLE_ROW_MODE = "flexible_row";
    private static final String FLEXIBLE_ROW_OPTION =
            SINK_PROPERTIES_PREFIX + PARTIAL_UPDATE_MODE_KEY + "=" + FLEXIBLE_ROW_MODE;
    // The server refuses these headers in a flexible partial update, for the reason given. A columns
    // header is allowed: it adds mappings and temporary source fields, and each row's JSON keys still
    // decide which columns the row writes.
    private static final Map<String, String> HEADERS_REFUSED_BY_FLEXIBLE_ROW = new LinkedHashMap<>();

    static {
        HEADERS_REFUSED_BY_FLEXIBLE_ROW.put("jsonpaths", "each column is read from the JSON key of its name, and a "
                + "jsonpath cannot tell a key the row leaves out from a null");
        HEADERS_REFUSED_BY_FLEXIBLE_ROW.put("where", "the filter runs before the current values are read, so a row "
                + "that leaves out a column it names would lose its update");
        HEADERS_REFUSED_BY_FLEXIBLE_ROW.put("merge_condition", "the server has no conditional update for rows that "
                + "write different columns");
    }

    private final ReadableConfig tableOptions;
    private final Map<String, String> streamLoadProps = new HashMap<>();
    private final boolean columnsFromFlinkSchema;
    private final Map<String, String> tableOptionsMap;
    private StarRocksSinkSemantic sinkSemantic;
    private boolean supportUpsertDelete;
    private String[] tableSchemaFieldNames;

    private boolean supportTransactionStreamLoad = false;

    private final List<StreamLoadTableProperties> tablePropertiesList = new ArrayList<>();

    public StarRocksSinkOptions(ReadableConfig options, Map<String, String> optionsMap) {
        this.tableOptions = options;
        this.tableOptionsMap = optionsMap;
        this.columnsFromFlinkSchema = options.get(SINK_JSON_COLUMNS_FROM_FLINK_SCHEMA);
        parseSinkStreamLoadProperties();
        this.validate();
    }

    public StarRocksSinkOptions addTableProperties(StreamLoadTableProperties tableProperties) {
        tablePropertiesList.add(tableProperties);
        return this;
    }

    public List<Tuple2<String, String>> getDbTables() {
        Set<Tuple2<String, String>> dbTables = new HashSet<>();
        if (getDatabaseName() != null && getTableName() != null) {
            dbTables.add(Tuple2.of(getDatabaseName(), getTableName()));
        }

        for (StreamLoadTableProperties properties : tablePropertiesList) {
            dbTables.add(Tuple2.of(properties.getDatabase(), properties.getTable()));
        }

        return new ArrayList<>(dbTables);
    }

    private void validate() {
        validateRequired();
        validateStreamLoadUrl();
        validateSinkSemantic();
        validateParamsRange();
        validateMergeCommit();
        validateMultiTableTransaction();
        validateFlexiblePartialUpdate();
        validateColumnsSource();
    }

    /**
     * Refuses a flexible partial update the server could not run as one. These settings either fail
     * every load, or worse, turn it into a plain partial update, which overwrites the columns a row
     * leaves out with NULL.
     */
    private void validateFlexiblePartialUpdate() {
        if (tableOptions.getOptional(SINK_FLEXIBLE_PARTIAL_UPDATE_UNAVAILABLE_VALUE_ON_INSERT).isPresent()
                && !tableOptions.getOptional(SINK_FLEXIBLE_PARTIAL_UPDATE_UNAVAILABLE_VALUE).isPresent()) {
            throw new ValidationException("'" + SINK_FLEXIBLE_PARTIAL_UPDATE_UNAVAILABLE_VALUE_ON_INSERT.key()
                    + "' only applies with '" + SINK_FLEXIBLE_PARTIAL_UPDATE_UNAVAILABLE_VALUE.key()
                    + "'. Set that option or remove this one.");
        }
        String mode = streamLoadProps.get(PARTIAL_UPDATE_MODE_KEY);
        if (!FLEXIBLE_ROW_MODE.equals(mode)) {
            if (mode != null && FLEXIBLE_ROW_MODE.equalsIgnoreCase(mode.trim())) {
                throw new ValidationException("'" + SINK_PROPERTIES_PREFIX + PARTIAL_UPDATE_MODE_KEY + "' must be "
                        + "exactly '" + FLEXIBLE_ROW_MODE + "', which is case sensitive, but it is '" + mode + "'. The "
                        + "server would run a plain partial update and write NULL to the columns a row leaves out.");
            }
            if (tableOptions.getOptional(SINK_FLEXIBLE_PARTIAL_UPDATE_UNAVAILABLE_VALUE).isPresent()) {
                throw new ValidationException("'" + SINK_FLEXIBLE_PARTIAL_UPDATE_UNAVAILABLE_VALUE.key()
                        + "' only applies to '" + FLEXIBLE_ROW_OPTION + "'. Without it the placeholder would be "
                        + "stored as the column value. Set that property or remove this option.");
            }
            return;
        }
        if (getStreamLoadFormat() != StreamLoadFormat.JSON) {
            throw flexibleRowError("needs '" + SINK_PROPERTIES_PREFIX + FORMAT_KEY + "=json', because a row "
                    + "tells which columns it updates by the keys of its JSON object.");
        }
        if (!"true".equalsIgnoreCase(streamLoadProps.get(PARTIAL_UPDATE_KEY))) {
            throw flexibleRowError("needs '" + SINK_PROPERTIES_PREFIX + PARTIAL_UPDATE_KEY + "=true'.");
        }
        // A transaction stream load without channels, which the sdk uses for exactly-once and for
        // at-least-once by default, can run a flexible partial update. A multi-table transaction and merge
        // commit cannot: the server plans their loads for several nodes under one transaction.
        if (tableOptions.get(SINK_MULTI_TABLE_TXN_ENABLED)) {
            throw flexibleRowError("does not support multi-table transactions, which the server cannot run as a "
                    + "flexible partial update. Remove '" + SINK_MULTI_TABLE_TXN_ENABLED.key() + "'.");
        }
        if ("true".equalsIgnoreCase(streamLoadProps.get(LoadParameters.ENABLE_MERGE_COMMIT))) {
            throw flexibleRowError("does not support merge commit, which the server cannot run as a flexible "
                    + "partial update. Remove '" + SINK_PROPERTIES_PREFIX + LoadParameters.ENABLE_MERGE_COMMIT + "'.");
        }
        // The module's SinkFunctionFactory owns the version names; the Flink 2.x one has no V1 at all.
        if ("V1".equalsIgnoreCase(tableOptions.get(SINK_VERSION).trim())) {
            throw flexibleRowError("is not supported by sink.version V1, whose rows always carry every column. "
                    + "Set '" + SINK_VERSION.key() + "' to V2 or AUTO.");
        }
        for (Map.Entry<String, String> header : HEADERS_REFUSED_BY_FLEXIBLE_ROW.entrySet()) {
            if (streamLoadProps.containsKey(header.getKey())) {
                throw flexibleRowError("cannot be combined with '" + SINK_PROPERTIES_PREFIX + header.getKey()
                        + "': " + header.getValue() + ". Remove it.");
            }
        }
        if (columnsFromFlinkSchema) {
            throw flexibleRowError("cannot be combined with '" + SINK_JSON_COLUMNS_FROM_FLINK_SCHEMA.key() + "=true', "
                    + "which picks the columns a load writes from the Flink schema, while here the JSON keys of each "
                    + "row pick them. Remove it.");
        }
        if (!tableOptions.get(SINK_IGNORE_UPDATE_BEFORE)) {
            throw flexibleRowError("needs '" + SINK_IGNORE_UPDATE_BEFORE.key() + "=true'. An UPDATE_BEFORE is written "
                    + "as a delete, and if its UPDATE_AFTER lands in a later flush it inserts a new row, whose "
                    + "unsent columns take their defaults instead of keeping their values.");
        }
        if (tableOptions.getOptional(SINK_FLEXIBLE_PARTIAL_UPDATE_UNAVAILABLE_VALUE).map(String::isEmpty).orElse(false)) {
            throw new ValidationException("'" + SINK_FLEXIBLE_PARTIAL_UPDATE_UNAVAILABLE_VALUE.key() + "' must not be "
                    + "empty, or every empty string would be treated as an unavailable value.");
        }
    }

    private static ValidationException flexibleRowError(String reason) {
        return new ValidationException("'" + FLEXIBLE_ROW_OPTION + "' " + reason);
    }

    private void validateColumnsSource() {
        if (!columnsFromFlinkSchema) {
            return;
        }
        String option = SINK_JSON_COLUMNS_FROM_FLINK_SCHEMA.key();
        if (streamLoadProps.containsKey(COLUMNS_KEY)) {
            throw new IllegalArgumentException(option + "=true cannot be combined with an explicit "
                    + SINK_PROPERTIES_PREFIX + COLUMNS_KEY + ". Remove one of them.");
        }
        if (getStreamLoadFormat() != StreamLoadFormat.JSON) {
            throw new IllegalArgumentException(option + "=true only applies to " + SINK_PROPERTIES_PREFIX
                    + "format=json. The csv format already derives the header from the Flink schema "
                    + "whenever the Flink and StarRocks schemas differ.");
        }
        if (streamLoadProps.containsKey("jsonpaths")) {
            throw new IllegalArgumentException(option + "=true cannot be combined with " + SINK_PROPERTIES_PREFIX
                    + "jsonpaths, because jsonpaths are matched to the columns header by position.");
        }
    }

    public void setTableSchemaFieldNames(String[] fieldNames) {
        this.tableSchemaFieldNames = new String[fieldNames.length];
        System.arraycopy(fieldNames, 0, tableSchemaFieldNames, 0, fieldNames.length);
    }

    public String[] getTableSchemaFieldNames() {
        return tableSchemaFieldNames;
    }

    public String getJdbcUrl() {
        return tableOptions.get(JDBC_URL);
    }

    public String getDatabaseName() {
        return tableOptions.get(DATABASE_NAME);
    }

    public String getTableName() {
        return tableOptions.get(TABLE_NAME);
    }

    public String getUsername() {
        return tableOptions.get(USERNAME);
    }

    public String getPassword() {
        return tableOptions.get(PASSWORD);
    }

    public String getSinkVersion() {
        return tableOptions.get(SINK_VERSION);
    }

    public List<String> getLoadUrlList() {
        return tableOptions.getOptional(LOAD_URL).orElse(null);
    }

    public String getLabelPrefix() {
        return tableOptions.getOptional(SINK_LABEL_PREFIX).orElse(null);
    }

    public int getSinkMaxRetries() {
        return tableOptions.get(SINK_MAX_RETRIES);
    }

    public int getRetryIntervalMs() {
        return tableOptions.get(SINK_RETRY_INTERVAL);
    }

    public long getSinkMaxFlushInterval() {
        return tableOptions.get(SINK_BATCH_FLUSH_INTERVAL);
    }

    public long getSinkMaxRows() {
        return tableOptions.get(SINK_BATCH_MAX_ROWS);
    }

    public long getSinkMaxBytes() {
        return tableOptions.get(SINK_BATCH_MAX_SIZE);
    }

    public int getConnectTimeout() {
        int connectTimeout = tableOptions.get(SINK_CONNECT_TIMEOUT);
        if (connectTimeout < 100) {
            return 100;
        }
        return Math.min(connectTimeout, 60000);
    }

    public int getSocketTimeout() {
        return tableOptions.get(SINK_SOCKET_TIMEOUT);
    }

    public int getWaitForContinueTimeout() {
        int waitForContinueTimeoutMs = tableOptions.get(SINK_WAIT_FOR_CONTINUE_TIMEOUT);
        if (waitForContinueTimeoutMs < DEFAULT_WAIT_FOR_CONTINUE) {
            return DEFAULT_WAIT_FOR_CONTINUE;
        }
        return Math.min(waitForContinueTimeoutMs, 600000);
    }

    public int getIoThreadCount() {
        return tableOptions.get(SINK_IO_THREAD_COUNT);
    }

    public boolean isHttpKeepAliveEnabled() {
        return tableOptions.get(SINK_HTTP_KEEP_ALIVE_ENABLED);
    }

    public int getHttpKeepAliveIdleTimeoutMs() {
        return tableOptions.get(SINK_HTTP_KEEP_ALIVE_IDLE_TIMEOUT);
    }

    public long getChunkLimit() {
        return tableOptions.get(SINK_CHUNK_LIMIT);
    }

    public long getScanFrequency() {
        return tableOptions.get(SINK_SCAN_FREQUENCY);
    }

    public long getSinkOfferTimeout() {
        return tableOptions.get(SINK_BATCH_OFFER_TIMEOUT);
    }

    public int getSinkHistogramWindowSize() {
        return tableOptions.get(SINK_METRIC_HISTOGRAM_WINDOW_SIZE);
    }

    public Integer getSinkParallelism() {
        return tableOptions.getOptional(SINK_PARALLELISM).orElse(null);
    }

    public boolean getIgnoreUpdateBefore() {
        return tableOptions.get(SINK_IGNORE_UPDATE_BEFORE);
    }

    public static Builder builder() {
        return new Builder();
    }

    public StarRocksSinkSemantic getSemantic() {
        return this.sinkSemantic;
    }

    public boolean getSinkAtLeastOnceUseTransactionStreamLoad() {
        return tableOptions.get(SINK_AT_LEAST_ONCE_USE_TRANSACTION_LOAD);
    }

    /** Whether each row updates only the columns it carries, leaving the others at their current value. */
    public boolean isFlexiblePartialUpdate() {
        return FLEXIBLE_ROW_MODE.equals(streamLoadProps.get(PARTIAL_UPDATE_MODE_KEY));
    }

    /** The value that marks a column the CDC source could not read, or null when none is configured. */
    @Nullable
    public String getFlexiblePartialUpdateUnavailableValue() {
        return tableOptions.getOptional(SINK_FLEXIBLE_PARTIAL_UPDATE_UNAVAILABLE_VALUE).orElse(null);
    }

    public UnavailableValueOnInsert getFlexiblePartialUpdateUnavailableValueOnInsert() {
        return tableOptions.get(SINK_FLEXIBLE_PARTIAL_UPDATE_UNAVAILABLE_VALUE_ON_INSERT);
    }

    /**
     * Refuses the unavailable value on a sink that does not build its rows: one that writes JSON strings
     * or uses the caller's RecordSerializationSchema. Such a sink sends every key it is given, so the
     * placeholder would be stored as the column value.
     */
    public void checkUnavailableValueNeedsRowBuilder() {
        if (getFlexiblePartialUpdateUnavailableValue() != null) {
            throw new ValidationException("'" + SINK_FLEXIBLE_PARTIAL_UPDATE_UNAVAILABLE_VALUE.key() + "' only works "
                    + "when the sink builds the JSON rows from a Flink schema: the table API, or a sink created with a "
                    + "schema and a row transformer. This sink writes the rows it is given unchanged, so the "
                    + "placeholder would be stored as the column value. Leave such keys out of the rows and remove "
                    + "this option.");
        }
    }

    /**
     * Refuses flexible partial update on the V1 sink, whose rows always carry every column, so a placeholder
     * would be stored as the column value. The validation refuses 'sink.version=V1'; this also covers a V1
     * sink created directly, or picked by AUTO for exactly-once on a StarRocks without transaction stream load.
     */
    public void checkNotOnV1Sink() {
        if (isFlexiblePartialUpdate()) {
            throw flexibleRowError("is not supported by the V1 sink, whose rows always carry every column. Set '"
                    + SINK_VERSION.key() + "' to V2, and create a DataStream sink with StarRocksSink rather than as "
                    + "a StarRocksDynamicSinkFunction.");
        }
    }

    /**
     * Refuses mini-batch together with the unavailable value. Mini-batch makes ChangelogNormalize keep only
     * the last change of a key in each batch, so a TOAST value that an earlier change wrote is lost when the
     * last change holds the unavailable value.
     */
    public void checkNoMiniBatchWithUnavailableValue(ReadableConfig sessionConfig) {
        if (isFlexiblePartialUpdate()
                && getFlexiblePartialUpdateUnavailableValue() != null
                && sessionConfig.get(ExecutionConfigOptions.TABLE_EXEC_MINIBATCH_ENABLED)) {
            throw new ValidationException("'" + SINK_FLEXIBLE_PARTIAL_UPDATE_UNAVAILABLE_VALUE.key()
                    + "' cannot be used with '" + ExecutionConfigOptions.TABLE_EXEC_MINIBATCH_ENABLED.key()
                    + "=true'. Mini-batch keeps only the last change of a key in each batch, so a change to a TOAST "
                    + "column is lost when a later change of the same row holds the unavailable value. "
                    + "Disable mini-batch for this job.");
        }
    }

    /**
     * The columns that a Stream Load columns header computes with a mapping, such as h for
     * {@code h=hll_hash(k)}, compared case insensitively like the server compares column names. A comma
     * or '=' inside parentheses or quotes belongs to the expression. A header with an SQL comment is
     * refused: the server skips the comment, which can hide a comma or a mapping from this parser.
     */
    public static Set<String> columnsMappingTargets(@Nullable String columnsHeader) {
        Set<String> targets = new TreeSet<>(String.CASE_INSENSITIVE_ORDER);
        if (columnsHeader == null) {
            return targets;
        }
        int depth = 0;
        char quote = 0;
        int itemStart = 0;
        int assign = -1;
        for (int i = 0; i < columnsHeader.length(); i++) {
            char c = columnsHeader.charAt(i);
            if (quote != 0) {
                if (c == '\\' && quote != '`') {
                    i++;
                } else if (c == quote) {
                    // A doubled quote escapes it: the second one opens the quote again.
                    quote = 0;
                }
                continue;
            }
            if (columnsHeader.startsWith("--", i) || columnsHeader.startsWith("/*", i)) {
                throw new IllegalArgumentException("The columns header '" + columnsHeader + "' has an SQL comment. "
                        + "Flexible partial update reads the header to refuse the mappings it cannot run, and does "
                        + "not skip comments as the server does. Remove the comment.");
            }
            if (c == '\'' || c == '"' || c == '`') {
                quote = c;
            } else if (c == '(') {
                depth++;
            } else if (c == ')') {
                depth--;
            } else if (c == '=' && depth == 0 && assign < 0) {
                assign = i;
            } else if (c == ',' && depth == 0) {
                addMappingTarget(columnsHeader, itemStart, assign, targets);
                itemStart = i + 1;
                assign = -1;
            }
        }
        addMappingTarget(columnsHeader, itemStart, assign, targets);
        return targets;
    }

    private static void addMappingTarget(String header, int itemStart, int assign, Set<String> targets) {
        if (assign < 0) {
            return;
        }
        String name = header.substring(itemStart, assign).trim();
        if (name.length() >= 2 && name.startsWith("`") && name.endsWith("`")) {
            // The server's parser drops every backtick of a quoted name, a doubled one included.
            name = name.replace("`", "");
        }
        if (!name.isEmpty()) {
            targets.add(name);
        }
    }

    /**
     * The columns header that a load into this sink's own table sends. The sdk looks up an override by the
     * table's unique key, uses the last one registered under it in place of the sink's table properties,
     * and sends its headers over the sink's, so a check that read only 'sink.properties.columns' would
     * judge a header the load does not send.
     */
    @Nullable
    public String getColumnsHeaderOfSinkTable() {
        String registered = registeredColumnsHeaderOfSinkTable();
        return registered != null ? registered : getSinkStreamLoadProperties().get(COLUMNS_KEY);
    }

    /** Names where {@link #getColumnsHeaderOfSinkTable()} is set, for error messages. */
    public String describeColumnsHeaderOfSinkTable() {
        if (registeredColumnsHeaderOfSinkTable() != null) {
            return "the '" + COLUMNS_KEY + "' property registered for " + getDatabaseName() + "." + getTableName();
        }
        return "'" + SINK_PROPERTIES_PREFIX + COLUMNS_KEY + "'";
    }

    @Nullable
    private String registeredColumnsHeaderOfSinkTable() {
        if (getDatabaseName() == null || getTableName() == null) {
            return null;
        }
        // An override registered under another unique key is never used for this table. The sdk sends the
        // per table map of an override as headers, and never its common map.
        String uniqueKey = StreamLoadUtils.getTableUniqueKey(getDatabaseName(), getTableName());
        StreamLoadTableProperties registered = null;
        for (StreamLoadTableProperties tableProperties : tablePropertiesList) {
            if (uniqueKey.equals(tableProperties.getUniqueKey())) {
                registered = tableProperties;
            }
        }
        if (registered == null) {
            return null;
        }
        if (!getDatabaseName().equals(registered.getDatabase()) || !getTableName().equals(registered.getTable())) {
            // An override of another table registered under this key is rebound to this table the way
            // StreamLoadProperties#getTableProperties rebinds it, and the load sends the headers of that copy.
            registered = StreamLoadTableProperties.builder().copyFrom(registered)
                    .database(getDatabaseName()).table(getTableName()).build();
        }
        return lookupIgnoreCase(registered.getProperties(), COLUMNS_KEY);
    }

    public boolean isMultiTableTransactionEnabled() {
        return tableOptions.get(SINK_MULTI_TABLE_TXN_ENABLED);
    }

    public long getMultiTableTransactionBufferSize() {
        return tableOptions.get(SINK_MULTI_TABLE_TXN_BUFFER_SIZE);
    }

    public long getMultiTableMiniSwitchIntervalMs() {
        return tableOptions.get(SINK_MULTI_TABLE_TXN_MINI_SWITCH_INTERVAL_MS);
    }

    public long getMultiTableMinSwitchBytes() {
        return tableOptions.get(SINK_MULTI_TABLE_TXN_MIN_SWITCH_BYTES);
    }

    public long getMultiTableMaxTxnBytes() {
        return tableOptions.get(SINK_MULTI_TABLE_TXN_MAX_TXN_BYTES);
    }

    public Map<String, String> getSinkStreamLoadProperties() {
        return streamLoadProps;
    }

    public boolean hasColumnMappingProperty() {
        return streamLoadProps.containsKey(COLUMNS_KEY);
    }

    /**
     * Whether the Stream Load columns header is derived from the Flink schema. A column the Flink
     * schema does not declare is then left off the header, so the server applies that column's
     * DEFAULT instead of receiving an explicit NULL for it.
     */
    public boolean isColumnsFromFlinkSchema() {
        return columnsFromFlinkSchema;
    }

    public StreamLoadFormat getStreamLoadFormat() {
        Map<String, String> loadProsp = getSinkStreamLoadProperties();
        String format = loadProsp.get(FORMAT_KEY);
        if (StreamLoadFormat.JSON.name().equalsIgnoreCase(format)) {
            return StreamLoadFormat.JSON;
        }
        return StreamLoadFormat.CSV;
    }

    public void enableUpsertDelete() {
        supportUpsertDelete = true;
    }

    public boolean supportUpsertDelete() {
        return supportUpsertDelete;
    }

    public void setSupportTransactionStreamLoad(boolean supportTransactionStreamLoad) {
        this.supportTransactionStreamLoad = supportTransactionStreamLoad;
    }

    public boolean isSupportTransactionStreamLoad() {
        return supportTransactionStreamLoad;
    }

    public boolean isEnableExactlyOnceLabelGen() {
        return tableOptions.get(SINK_ENABLE_EXACTLY_ONCE_LABEL_GEN);
    }

    public boolean isAbortLingeringTxns() {
        return tableOptions.get(SINK_ABORT_LINGERING_TXNS);
    }

    public int getAbortCheckNumTxns() {
        return tableOptions.get(SINK_ABORT_CHECK_NUM_TXNS);
    }

    public boolean isIgnoreCommitError() {
        return tableOptions.get(SINK_IGNORE_COMMIT_ERROR);
    }

    public boolean isUseUnifiedSinkApi() {
        return tableOptions.getOptional(SINK_USE_NEW_SINK_API)
                .orElse(!LEGACY_SINK_FUNCTION_API_AVAILABLE);
    }

    /**
     * The legacy SinkFunction api was removed in Flink 2.0; its absence flips the
     * effective default of {@link #SINK_USE_NEW_SINK_API} to true.
     */
    private static final boolean LEGACY_SINK_FUNCTION_API_AVAILABLE = detectLegacySinkFunctionApi();

    private static boolean detectLegacySinkFunctionApi() {
        try {
            Class.forName("org.apache.flink.streaming.api.functions.sink.SinkFunction",
                    false, StarRocksSinkOptions.class.getClassLoader());
            return true;
        } catch (ClassNotFoundException e) {
            return false;
        }
    }

    public boolean isWrapJsonAsArray() {
        return tableOptions.get(SINK_WRAP_JSON_AS_ARRAY);
    }

    public boolean isSanitizeErrorLog() {
        return tableOptions.get(SINK_SANITIZE_ERROR_LOG);
    }

    public int getPublishTimeoutMs() {
        return tableOptions.get(SINK_PUBLISH_TIMEOUT);
    }

    public boolean isBlackhole() {
        return tableOptions.get(SINK_BLACKHOLE);
    }

    private void validateStreamLoadUrl() {
        tableOptions.getOptional(LOAD_URL).ifPresent(urlList -> {
            for (String host : urlList) {
                if (host.split(":").length < 2) {
                    throw new ValidationException(String.format(
                            "Could not parse host '%s' in option '%s'. It should follow the format 'host_name:port'.",
                            host,
                            LOAD_URL.key()));
                }
            }
        });
    }

    private void validateSinkSemantic() {
        tableOptions.getOptional(SINK_SEMANTIC).ifPresent(semantic -> {
            if (!SINK_SEMANTIC_ENUMS.contains(semantic)){
                throw new ValidationException(
                        String.format("Unsupported value '%s' for '%s'. Supported values are ['at-least-once', 'exactly-once'].",
                                semantic, SINK_SEMANTIC.key()));
            }
        });
        this.sinkSemantic = StarRocksSinkSemantic.fromName(tableOptions.get(SINK_SEMANTIC));
    }

    private void validateParamsRange() {
        tableOptions.getOptional(SINK_MAX_RETRIES).ifPresent(val -> {
            if (val < 0 || val > 1000) {
                throw new ValidationException(
                        String.format("Unsupported value '%d' for '%s'. Supported value range: [0, 1000].",
                                val, SINK_MAX_RETRIES.key()));
            }
        });
        tableOptions.getOptional(SINK_BATCH_FLUSH_INTERVAL).ifPresent(val -> {
            if (val <= 0 || val > 3600000L) {
                throw new ValidationException(
                        String.format("Unsupported value '%d' for '%s'. Supported value range: (0, 3600000].",
                                val, SINK_BATCH_FLUSH_INTERVAL.key()));
            }
        });
        tableOptions.getOptional(SINK_BATCH_MAX_ROWS).ifPresent(val -> {
            if (val < 64000 || val > 5000000) {
                throw new ValidationException(
                        String.format("Unsupported value '%d' for '%s'. Supported value range: [64000, 5000000].",
                                val, SINK_BATCH_MAX_ROWS.key()));
            }
        });
        tableOptions.getOptional(SINK_BATCH_MAX_SIZE).ifPresent(val -> {
            if (val < 64 * MEGA_BYTES_SCALE || val > 10 * GIGA_BYTES_SCALE) {
                throw new ValidationException(
                        String.format("Unsupported value '%d' for '%s'. Supported value range: [%d, %d].",
                                val, SINK_BATCH_MAX_SIZE.key(), 64 * MEGA_BYTES_SCALE, 10 * GIGA_BYTES_SCALE));
            }
        });
        tableOptions.getOptional(SINK_BATCH_OFFER_TIMEOUT).ifPresent(val -> {
            if (val < 300000) {
                throw new ValidationException(
                        String.format("Unsupported value '%d' for '%s'. Supported value range: [300000, Long.MAX_VALUE].",
                                val, SINK_BATCH_OFFER_TIMEOUT.key()));
            }
        });
        tableOptions.getOptional(SINK_HTTP_KEEP_ALIVE_IDLE_TIMEOUT).ifPresent(val -> {
            if (val <= 0) {
                throw new ValidationException(
                        String.format("Unsupported value '%d' for '%s'. Supported value range: [1, Integer.MAX_VALUE].",
                                val, SINK_HTTP_KEEP_ALIVE_IDLE_TIMEOUT.key()));
            }
        });
    }

    private void validateRequired() {
        ConfigOption<?>[] configOptions = new ConfigOption[]{
                USERNAME,
                PASSWORD,
                TABLE_NAME,
                DATABASE_NAME,
                JDBC_URL,
                LOAD_URL
        };
        int presentCount = 0;
        for (ConfigOption<?> configOption : configOptions) {
            if (tableOptions.getOptional(configOption).isPresent()) {
                presentCount++;
            }
        }
        String[] propertyNames = Arrays.stream(configOptions).map(ConfigOption::key).toArray(String[]::new);
        Preconditions.checkArgument(configOptions.length == presentCount || presentCount == 0,
                "Either all or none of the following options should be provided:\n" + String.join("\n", propertyNames));
    }

    private void validateMergeCommit() {
        if (!"true".equalsIgnoreCase(streamLoadProps.get(LoadParameters.ENABLE_MERGE_COMMIT))) {
            return;
        }
        if (!streamLoadProps.containsKey(LoadParameters.MERGE_COMMIT_INTERVAL_MS)) {
            throw new IllegalArgumentException("Must set 'sink.properties.merge_commit_interval_ms' when " +
                    "'sink.properties.enable_merge_commit' is true");
        }
    }

    private void validateMultiTableTransaction() {
        if (!tableOptions.get(SINK_MULTI_TABLE_TXN_ENABLED)) {
            return;
        }
        if (sinkSemantic == StarRocksSinkSemantic.EXACTLY_ONCE) {
            throw new ValidationException(
                    "Multi-table transaction stream load does not support exactly-once semantics. " +
                    "Please use at-least-once semantics with '" + SINK_MULTI_TABLE_TXN_ENABLED.key() + "'.");
        }
        if ("V1".equalsIgnoreCase(tableOptions.get(SINK_VERSION))) {
            throw new ValidationException(
                    "Multi-table transaction stream load requires sink.version=V2 or AUTO. " +
                    "Current sink.version='V1'.");
        }
        if ("true".equalsIgnoreCase(streamLoadProps.get(LoadParameters.ENABLE_MERGE_COMMIT))) {
            throw new ValidationException(
                    "Multi-table transaction stream load is incompatible with merge commit. " +
                    "Please disable '" + SINK_PROPERTIES_PREFIX + LoadParameters.ENABLE_MERGE_COMMIT +
                    "' when '" + SINK_MULTI_TABLE_TXN_ENABLED.key() + "' is enabled.");
        }
        long maxTxnBytes = tableOptions.get(SINK_MULTI_TABLE_TXN_MAX_TXN_BYTES);
        if (maxTxnBytes < 0) {
            throw new ValidationException(
                    "'" + SINK_MULTI_TABLE_TXN_MAX_TXN_BYTES.key() + "' must be >= 0 (0 = unlimited), got " +
                    maxTxnBytes + ".");
        }
    }

    private void parseSinkStreamLoadProperties() {
        tableOptionsMap.keySet().stream()
                .filter(key -> key.startsWith(SINK_PROPERTIES_PREFIX))
                .forEach(key -> {
                    final String value = tableOptionsMap.get(key);
                    final String subKey = key.substring((SINK_PROPERTIES_PREFIX).length()).toLowerCase();
                    streamLoadProps.put(subKey, value);
                });
    }

    /**
     * Whether a columns header is sent at all. Today json sends none on any modern server, which
     * makes the FE declare every table column and the BE store NULL for any key a row lacks, over
     * that column's DEFAULT. sink.json.columns-from-flink-schema forces the header so the Flink schema
     * decides which columns the load supplies. Package private so the decision can be tested
     * without a live FE, since getProperties reads the server version.
     */
    static boolean shouldSendColumnsHeader(boolean csvFormat,
                                           boolean flinkAndStarRocksAligned,
                                           boolean supportUpsertDelete,
                                           boolean opAutoProjectionInJson,
                                           boolean columnsFromFlinkSchema) {
        if (columnsFromFlinkSchema) {
            return true;
        }
        if (csvFormat) {
            return !flinkAndStarRocksAligned;
        }
        return supportUpsertDelete && !opAutoProjectionInJson;
    }

    /**
     * Builder for {@link StarRocksSinkOptions}.
     */
    public static final class Builder {
        private final Configuration conf;
        public Builder() {
            conf = new Configuration();
        }

        public Builder withProperty(String key, String value) {
            conf.setString(key, value);
            return this;
        }

        public StarRocksSinkOptions build() {
            return new StarRocksSinkOptions(conf, conf.toMap());
        }
    }

    /**
     * Refuses a Flink schema that omits a key column rows merge on. Primary, unique and aggregate
     * keys all identify a row, so leaving one off the derived header makes the server fill the same
     * default for every row, and they then replace or aggregate into one another. A duplicate key
     * table's key is only a sort key, nothing merges on it, so omitting one is allowed.
     */
    public static void checkMergingKeysDeclared(List<Map<String, Object>> starRocksColumns,
                                         String[] flinkFieldNames, String tableName) {
        Set<String> declared = new HashSet<>();
        for (String name : flinkFieldNames) {
            declared.add(name.toLowerCase());
        }
        for (Map<String, Object> column : starRocksColumns) {
            Object keyType = column.get("COLUMN_KEY");
            if (keyType == null) {
                continue;
            }
            String key = keyType.toString();
            boolean mergesRows = "PRI".equalsIgnoreCase(key) || "UNI".equalsIgnoreCase(key)
                    || "AGG".equalsIgnoreCase(key);
            if (!mergesRows) {
                continue;
            }
            String name = column.get("COLUMN_NAME").toString();
            if (!declared.contains(name.toLowerCase())) {
                throw new IllegalArgumentException(SINK_JSON_COLUMNS_FROM_FLINK_SCHEMA.key()
                        + "=true requires the Flink schema of " + tableName + " to declare key column "
                        + name + ". Rows merge on that key, so filling it from its default would give "
                        + "every row the same key.");
            }
        }
    }

    /**
     * Quotes a column name for the Stream Load columns header. An embedded backtick is doubled,
     * which is how the header's parser escapes one, rather than stripped: stripping renames the
     * column, and the serializer still emits the original Flink field name, so the header would
     * point at a column that does not exist. The name is not trimmed for the same reason.
     */
    public static String quoteColumnName(String name) {
        return "`" + name.replace("`", "``") + "`";
    }

    /**
     * Carries the derived header onto a registered override for this sink's own table. The sdk picks
     * an exact database and table override over the default properties, so without this the option
     * would silently do nothing for that table.
     *
     * <p>Only an override for this sink's own table qualifies. The header is built from this sink's
     * Flink schema, so handing it to a different table would name that table's columns wrongly.
     */
    private StreamLoadTableProperties withDerivedColumns(StreamLoadTableProperties tableProperties,
                                                         String derivedColumns) {
        if (derivedColumns == null
                || tableProperties.getColumns() != null
                || headerValue(tableProperties, COLUMNS_KEY) != null
                || !isSameTable(tableProperties)) {
            return tableProperties;
        }
        // The global validation runs before addTableProperties, so it never saw this override.
        // jsonpaths are matched to the header by position, so pairing them with a derived subset
        // would load values into the wrong columns.
        if (headerValue(tableProperties, "jsonpaths") != null) {
            throw new IllegalArgumentException(SINK_JSON_COLUMNS_FROM_FLINK_SCHEMA.key()
                    + "=true cannot be combined with jsonpaths, but the properties registered for "
                    + tableProperties.getDatabase() + "." + tableProperties.getTable() + " set it.");
        }
        StreamLoadTableProperties.Builder overrideBuilder = StreamLoadTableProperties.builder()
                .copyFrom(tableProperties)
                // copyFrom carries neither the unique key nor the per table headers. The key is what
                // registers this entry, and the headers can carry load semantics, so losing either
                // would quietly change how the table is written.
                .uniqueKey(tableProperties.getUniqueKey())
                .database(tableProperties.getDatabase())
                .table(tableProperties.getTable())
                .columns(derivedColumns);
        for (Map.Entry<String, String> property : tableProperties.getProperties().entrySet()) {
            overrideBuilder.addProperty(property.getKey(), property.getValue());
        }
        return overrideBuilder.build();
    }

    private boolean isSameTable(StreamLoadTableProperties tableProperties) {
        return getDatabaseName() != null && getTableName() != null
                && getDatabaseName().equals(tableProperties.getDatabase())
                && getTableName().equals(tableProperties.getTable());
    }

    /**
     * Reads the effective value of a per table header. Two maps can carry one: the per table map and
     * the common map, and the sdk merges the common map first so the per table map wins. Both are
     * searched, in that precedence, or a header set through addCommonProperties would look absent.
     *
     * <p>Case is not assumed either. Headers set through addProperty keep the caller's spelling,
     * unlike the sink.properties path which lowercases every key, and the server treats header names
     * case insensitively.
     */
    private static String headerValue(StreamLoadTableProperties tableProperties, String header) {
        String value = lookupIgnoreCase(tableProperties.getProperties(), header);
        return value != null ? value : lookupIgnoreCase(tableProperties.getCommonProperties(), header);
    }

    /**
     * The global validation runs before addTableProperties, so it never saw these overrides. The sdk
     * prefers an override over the sink's headers, so one could turn this table back into a plain
     * partial update, or enable flexible partial update without the checks that keep it safe.
     */
    private void checkTableOverrideForFlexibleRow(StreamLoadTableProperties tableProperties) {
        String table = tableProperties.getDatabase() + "." + tableProperties.getTable();
        if (!isFlexiblePartialUpdate()) {
            // Every spelling counts: the load sends only one of them, and any could be this one.
            for (String mode : headerValues(tableProperties, PARTIAL_UPDATE_MODE_KEY)) {
                if (FLEXIBLE_ROW_MODE.equalsIgnoreCase(mode.trim())) {
                    throw new ValidationException("The properties registered for " + table + " set '"
                            + PARTIAL_UPDATE_MODE_KEY + "=" + mode + "'. Enable it with '" + FLEXIBLE_ROW_OPTION
                            + "' on the sink instead, so that the options it depends on are checked.");
                }
            }
            return;
        }
        // The load sends one value for each header whatever its case, and which one depends on the order of a
        // hash map, so the checks below could judge a value the load does not send.
        Set<String> headers = new TreeSet<>(String.CASE_INSENSITIVE_ORDER);
        for (String header : tableProperties.getProperties().keySet()) {
            if (!headers.add(header)) {
                throw new ValidationException("The properties registered for " + table + " set the header '"
                        + header + "' more than once in different cases, and a load would send only one of them, so "
                        + "flexible partial update cannot check it. Set it once.");
            }
        }
        String mode = headerValue(tableProperties, PARTIAL_UPDATE_MODE_KEY);
        for (String header : HEADERS_REFUSED_BY_FLEXIBLE_ROW.keySet()) {
            if (headerValue(tableProperties, header) != null) {
                throw flexibleRowError("cannot be combined with '" + header + "', but the properties registered for "
                        + table + " set it.");
            }
        }
        if ("true".equalsIgnoreCase(headerValue(tableProperties, LoadParameters.ENABLE_MERGE_COMMIT))) {
            throw flexibleRowError("does not support merge commit, but the properties registered for " + table
                    + " enable it.");
        }
        String partialUpdate = headerValue(tableProperties, PARTIAL_UPDATE_KEY);
        if ((mode != null && !FLEXIBLE_ROW_MODE.equals(mode))
                || (partialUpdate != null && !"true".equalsIgnoreCase(partialUpdate))) {
            throw flexibleRowError("is set on the sink, but the properties registered for " + table
                    + " turn it off, and that table would get a plain partial update.");
        }
        String format = headerValue(tableProperties, FORMAT_KEY);
        if (!(tableProperties.getDataFormat() instanceof StreamLoadDataFormat.JSONFormat)
                || (format != null && !StreamLoadFormat.JSON.name().equalsIgnoreCase(format))) {
            throw flexibleRowError("needs the json format, but the properties registered for " + table
                    + " set another one.");
        }
    }

    /** Every value an override gives a header, in any case, from its per table map and its common map. */
    private static List<String> headerValues(StreamLoadTableProperties tableProperties, String header) {
        List<String> values = new ArrayList<>();
        for (Map<String, String> properties
                : Arrays.asList(tableProperties.getProperties(), tableProperties.getCommonProperties())) {
            if (properties == null) {
                continue;
            }
            for (Map.Entry<String, String> property : properties.entrySet()) {
                if (header.equalsIgnoreCase(property.getKey()) && property.getValue() != null) {
                    values.add(property.getValue());
                }
            }
        }
        return values;
    }

    private static String lookupIgnoreCase(Map<String, String> properties, String header) {
        if (properties == null) {
            return null;
        }
        for (Map.Entry<String, String> property : properties.entrySet()) {
            if (header.equalsIgnoreCase(property.getKey())) {
                return property.getValue();
            }
        }
        return null;
    }

    public StreamLoadProperties getProperties(@Nullable StarRocksSinkTable table) {
        StarRocksSinkTable sinkTable = table;
        if (sinkTable == null) {
            // Without a sink table nothing builds the rows from a schema, so nothing removes the placeholder.
            // This covers a sink created directly, not only through SinkFunctionFactory.
            checkUnavailableValueNeedsRowBuilder();
            sinkTable = StarRocksSinkTable.builder()
                    .sinkOptions(this)
                    .build();
        }

        StreamLoadDataFormat dataFormat;
        if (getStreamLoadFormat() == StarRocksSinkOptions.StreamLoadFormat.CSV) {
            dataFormat = new StreamLoadDataFormat.CSVFormat(StarRocksDelimiterParser
                    .parse(getSinkStreamLoadProperties().get("row_delimiter"), "\n"));
        } else if (getStreamLoadFormat() == StarRocksSinkOptions.StreamLoadFormat.JSON) {
            dataFormat = StreamLoadDataFormat.JSON;
        } else {
            throw new RuntimeException("data format are not support");
        }

        StreamLoadTableProperties.Builder defaultTablePropertiesBuilder = StreamLoadTableProperties.builder()
                .database(getDatabaseName())
                .table(getTableName())
                .streamLoadDataFormat(dataFormat)
                .chunkLimit(getChunkLimit())
                .enableUpsertDelete(supportUpsertDelete());

        String derivedColumns = null;
        if (columnsFromFlinkSchema && getTableSchemaFieldNames() == null) {
            // The raw DataStream sink carries no Flink schema, so there is nothing to derive from.
            // Fail here rather than silently sending no header, which is the behavior this option
            // exists to replace.
            throw new IllegalArgumentException(COLUMNS_FROM_FLINK_SCHEMA_NEEDS_SCHEMA_MESSAGE);
        }
        if (hasColumnMappingProperty()) {
            defaultTablePropertiesBuilder.columns(streamLoadProps.get(COLUMNS_KEY));
        } else if (getTableSchemaFieldNames() != null && !isFlexiblePartialUpdate()) {
            // A flexible partial update sends no header: the columns of each row are the keys of its JSON.
            // Today no header is sent for csv when the schemas are aligned, and none for json except
            // a primary key table on StarRocks 1.x. sink.json.columns-from-flink-schema overrides that so the
            // Flink schema decides which columns the load supplies.
            boolean csvFormat = dataFormat instanceof StreamLoadDataFormat.CSVFormat;
            boolean sendHeader = shouldSendColumnsHeader(
                    csvFormat,
                    csvFormat && sinkTable.isFlinkAndStarRocksColumnsAligned(),
                    supportUpsertDelete(),
                    !csvFormat && sinkTable.isOpAutoProjectionInJson(),
                    columnsFromFlinkSchema);

            if (sendHeader) {
                String[] columns;
                if (supportUpsertDelete()) {
                    columns = new String[getTableSchemaFieldNames().length + 1];
                    System.arraycopy(getTableSchemaFieldNames(), 0, columns, 0, getTableSchemaFieldNames().length);
                    columns[getTableSchemaFieldNames().length] = "__op";
                } else {
                    columns = getTableSchemaFieldNames();
                }

                derivedColumns = Arrays.stream(columns)
                        .map(StarRocksSinkOptions::quoteColumnName)
                        .collect(Collectors.joining(","));
                defaultTablePropertiesBuilder.columns(derivedColumns);
            }
        }

        Map<String, String> streamLoadProperties = new HashMap<>(getSinkStreamLoadProperties());
        // By default, using json format should enable strip_outer_array and ignore_json_size,
        // which will simplify the configurations
        if (dataFormat instanceof StreamLoadDataFormat.JSONFormat) {
            if (!streamLoadProperties.containsKey("strip_outer_array") || isWrapJsonAsArray()) {
                // When sink.wrap_json_as_array is enabled, strip_outer_array should be set to true as well.
                // Because users know the source data contains json array, and they need strip_outer_array.
                streamLoadProperties.put("strip_outer_array", "true");
            }

            if (!streamLoadProperties.containsKey("ignore_json_size")) {
                streamLoadProperties.put("ignore_json_size", "true");
            }
        }

        StreamLoadProperties.Builder builder = StreamLoadProperties.builder()
                .loadUrls(getLoadUrlList().toArray(new String[0]))
                .jdbcUrl(getJdbcUrl())
                .cacheMaxBytes(getSinkMaxBytes())
                .connectTimeout(getConnectTimeout())
                .waitForContinueTimeoutMs(getWaitForContinueTimeout())
                .socketTimeout(getSocketTimeout())
                .ioThreadCount(getIoThreadCount())
                .enableHttpKeepAlive(isHttpKeepAliveEnabled())
                .httpKeepAliveIdleTimeoutMs(getHttpKeepAliveIdleTimeoutMs())
                .scanningFrequency(getScanFrequency())
                .labelPrefix(getLabelPrefix())
                .username(getUsername())
                .password(getPassword())
                .version(sinkTable.getVersion())
                .expectDelayTime(getSinkMaxFlushInterval())
                // Retries are enabled only in multi-table transaction mode, where the
                // transient TXN_IN_PROCESSING response (concurrent loads on the shared
                // label) must be retried with backoff instead of failing the job.
                // Other paths keep the legacy no-retry behavior.
                .maxRetries(isMultiTableTransactionEnabled() ? getSinkMaxRetries() : 0)
                .retryIntervalInMs(getRetryIntervalMs())
                .sanitizeErrorLog(isSanitizeErrorLog())
                .setPublishTimeoutMs(getPublishTimeoutMs())
                .setBlackhole(isBlackhole());
        MergeCommitOptions.buildMergeCommitOptions(tableOptions, streamLoadProperties, defaultTablePropertiesBuilder, builder);
        defaultTablePropertiesBuilder.addCommonProperties(streamLoadProperties);
        builder.addHeaders(streamLoadProperties)
                .defaultTableProperties(defaultTablePropertiesBuilder.build());
        for (StreamLoadTableProperties tableProperties : tablePropertiesList) {
            checkTableOverrideForFlexibleRow(tableProperties);
            builder.addTableProperties(withDerivedColumns(tableProperties, derivedColumns));
        }

        if (isSupportTransactionStreamLoad() &&
                (getSemantic() == StarRocksSinkSemantic.EXACTLY_ONCE
                        || getSinkAtLeastOnceUseTransactionStreamLoad())) {
            builder.enableTransaction();
            log.info("Enable transaction stream load");
        }
        if (isMultiTableTransactionEnabled()) {
            builder.enableTransaction();
            builder.enableMultiTableTransaction();
            builder.multiTableTransactionBufferSize(getMultiTableTransactionBufferSize());
            builder.multiTableMiniSwitchIntervalMs(getMultiTableMiniSwitchIntervalMs());
            builder.multiTableMinSwitchBytes(getMultiTableMinSwitchBytes());
            builder.multiTableMaxTxnBytes(getMultiTableMaxTxnBytes());
            log.info("Enable multi-table transaction stream load");
        }
        return builder.build();
    }

}
