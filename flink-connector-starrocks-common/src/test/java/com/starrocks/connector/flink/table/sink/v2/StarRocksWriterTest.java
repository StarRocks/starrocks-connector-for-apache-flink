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
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */

package com.starrocks.connector.flink.table.sink.v2;

import org.apache.flink.metrics.MetricGroup;

import com.starrocks.connector.flink.table.sink.ExactlyOnceLabelGeneratorSnapshot;
import com.starrocks.connector.flink.table.sink.LingeringTransactionAborterTest.MockStreamLoader;
import com.starrocks.connector.flink.table.sink.StarRocksSinkOptions;
import com.starrocks.connector.flink.tools.EnvUtils;
import com.starrocks.data.load.stream.LabelGeneratorFactory;
import com.starrocks.data.load.stream.StreamLoader;
import com.starrocks.data.load.stream.TransactionStatus;
import com.starrocks.data.load.stream.mergecommit.MetricListener;
import com.starrocks.data.load.stream.properties.StreamLoadProperties;
import com.starrocks.data.load.stream.v2.StreamLoadListener;
import com.starrocks.data.load.stream.v2.StreamLoadManagerV2;
import mockit.Mock;
import mockit.MockUp;
import mockit.Mocked;
import org.junit.Test;

import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.Assert.assertEquals;

public class StarRocksWriterTest {

    private static final String VERSION = "v" + EnvUtils.getSRFCVersion().replace('.', '_');

    @Mocked
    private MetricGroup metricGroup;

    @Mocked
    private RecordSerializationSchema<Object> serializationSchema;

    private StarRocksWriter<Object> restore(StarRocksSinkOptions options, long checkpointId,
                                            List<StarRocksWriterState> state) throws Exception {
        return new StarRocksWriter<>(options, checkpointId, new DefaultStarRocksSinkContext(1, 0, options),
                metricGroup, null, serializationSchema, null, state);
    }

    @Test
    public void testUuidLabels() throws Exception {
        AtomicReference<LabelGeneratorFactory> factory = mockSinkManager(new MockStreamLoader());
        restore(StarRocksSinkOptions.builder().build(), 0, Collections.emptyList());
        assertUuidLabel("flink-" + VERSION + "-", factory.get().create("db", "table").next());

        // A missing user prefix must still select UUID labels even with exactly-once delivery.
        restore(StarRocksSinkOptions.builder().withProperty("sink.semantic", "exactly-once").build(),
                0, Collections.emptyList());
        assertUuidLabel("flink-" + VERSION + "-", factory.get().create("db", "table").next());
        restore(buildExactlyOnceSinkOptions().withProperty("sink.exactly-once.enable-label-gen", "false").build(),
                0, Collections.emptyList());
        assertUuidLabel("prefix-" + VERSION + "-", factory.get().create("db", "table").next());

        restore(StarRocksSinkOptions.builder().withProperty("sink.label.include-version", "false").build(),
                0, Collections.emptyList());
        assertUuidLabel("flink-", factory.get().create("db", "table").next());
        // 91 characters, a hyphen and a 36-character UUID fill the label.
        String longPrefix = String.join("", Collections.nCopies(91, "x"));
        restore(StarRocksSinkOptions.builder().withProperty("sink.label-prefix", longPrefix).build(),
                0, Collections.emptyList());
        assertUuidLabel(longPrefix + "-", factory.get().create("db", "table").next());
    }

    private static void assertUuidLabel(String prefix, String label) {
        assertEquals(prefix, label.substring(0, label.length() - 36));
        String uuid = label.substring(label.length() - 36);
        assertEquals(uuid, UUID.fromString(uuid).toString());
    }

    @Test
    public void testUpgradeAndRepeatedRestore() throws Exception {
        MockStreamLoader loader = new MockStreamLoader();
        AtomicReference<LabelGeneratorFactory> factory = mockSinkManager(loader);
        StarRocksSinkOptions options = buildExactlyOnceSinkOptions().build();
        // Serialized by 1.2.17 for Flink 1.20 at checkpoint 5 after three loads.
        StarRocksWriterStateSerializer serializer = new StarRocksWriterStateSerializer();
        String oldState = "{\"labelSnapshots\":[{\"checkpointId\":5,\"db\":\"db\",\"labelPrefix\":\"prefix\","
                + "\"nextId\":4,\"numberOfSubtasks\":1,\"subTaskIndex\":0,\"table\":\"table\"}]}";
        List<StarRocksWriterState> state = Collections.singletonList(
                serializer.deserialize(1, oldState.getBytes(StandardCharsets.UTF_8)));
        loader.addLabelStatus("db", "table", "prefix-table-0-4", TransactionStatus.PREPARED);
        restore(options, 5, state);
        assertEquals(TransactionStatus.ABORTED, loader.getLoadStatus("db", "table", "prefix-table-0-4"));
        String first = factory.get().create("db", "table").next();
        assertEquals("prefix-" + VERSION + "-table-0-6", first);

        // Fail before completing another checkpoint. Only the current prefix can find this transaction.
        loader.addLabelStatus("db", "table", first, TransactionStatus.PREPARED);
        StarRocksWriter<Object> writer = restore(options, 5, state);
        assertEquals(TransactionStatus.ABORTED, loader.getLoadStatus("db", "table", first));
        assertEquals(first, factory.get().create("db", "table").next());

        StarRocksWriterState saved = writer.snapshotState(8).get(0);
        List<StarRocksWriterState> restored = Collections.singletonList(
                serializer.deserialize(serializer.getVersion(), serializer.serialize(saved)));
        restore(options, 8, restored);
        String next = factory.get().create("db", "table").next();
        assertEquals("prefix-" + VERSION + "-table-0-7", next);

        // Turning off version labels still cleans up the versioned checkpoint's transactions.
        loader.addLabelStatus("db", "table", next, TransactionStatus.PREPARED);
        restore(buildExactlyOnceSinkOptions().withProperty("sink.label.include-version", "false").build(),
                8, restored);
        assertEquals(TransactionStatus.ABORTED, loader.getLoadStatus("db", "table", next));
        assertEquals("prefix-table-0-9", factory.get().create("db", "table").next());
    }

    @Test
    public void testRescaleProtectsRunningSubtaskButCleansPreviousVersion() throws Exception {
        MockStreamLoader loader = new MockStreamLoader();
        mockSinkManager(loader);
        StarRocksSinkOptions options = buildExactlyOnceSinkOptions().build();
        // Subtask 0 received snapshots of subtask 1. Only subtask 1 can check labels it may now use.
        String prefix = "prefix-" + VERSION;
        String running = prefix + "-table-1-6";
        String old = "prefix-v1_2_17-other-1-6";
        loader.addLabelStatus("db", "table", running, TransactionStatus.PREPARE);
        loader.addLabelStatus("db", "other", old, TransactionStatus.PREPARED);
        StarRocksWriterState state = new StarRocksWriterState(Arrays.asList(
                new ExactlyOnceLabelGeneratorSnapshot(5, "db", "table", prefix, 3, 1, 6),
                new ExactlyOnceLabelGeneratorSnapshot(5, "db", "other", "prefix-v1_2_17", 3, 1, 6)));
        new StarRocksWriter<>(options, 5, new DefaultStarRocksSinkContext(2, 0, options),
                metricGroup, null, serializationSchema, null, Collections.singletonList(state));
        assertEquals(TransactionStatus.PREPARE, loader.getLoadStatus("db", "table", running));
        assertEquals(TransactionStatus.ABORTED, loader.getLoadStatus("db", "other", old));
    }

    @Test
    public void testLengthFallbackIsPerTableAndSurvivesRestore() throws Exception {
        MockStreamLoader loader = new MockStreamLoader();
        AtomicReference<LabelGeneratorFactory> factory = mockSinkManager(loader);
        StarRocksSinkOptions options = buildExactlyOnceSinkOptions().build();
        StarRocksWriter<Object> writer = restore(options, 5, Collections.emptyList());
        String table = String.join("", Collections.nCopies(117, "t"));
        String prefix = "prefix-" + table + "-0-";
        assertEquals(prefix + "6", factory.get().create("db", table).next());
        assertEquals("prefix-" + VERSION + "-table-0-6", factory.get().create("db", "table").next());
        loader.addLabelStatus("db", table, prefix + "7", TransactionStatus.PREPARED);
        restore(options, 8, writer.snapshotState(8));
        assertEquals(TransactionStatus.ABORTED, loader.getLoadStatus("db", table, prefix + "7"));
        assertEquals(prefix + "7", factory.get().create("db", table).next());
    }

    @Test
    public void testRestoredLabelsContinueFromSnapshot() throws Exception {
        AtomicReference<LabelGeneratorFactory> factoryGivenToManager = mockSinkManager(null);
        StarRocksSinkOptions sinkOptions = buildExactlyOnceSinkOptions()
                .withProperty("sink.label.include-version", "false")
                // Skip the abort, which would ask StarRocks about the transactions.
                .withProperty("sink.exactly-once.enable-abort-lingering-txn", "false")
                .build();
        // At checkpoint 5, the next label number of subtask 0 for db.table was 4,
        // because no label was used for the table in one checkpoint interval.
        StarRocksWriterState recoveredState = new StarRocksWriterState(Collections.singletonList(
                new ExactlyOnceLabelGeneratorSnapshot(5L, "db", "table", "prefix", 1, 0, 4L)));

        // Restore subtask 0 of 1 from checkpoint 5.
        new StarRocksWriter<>(sinkOptions, 5L, new DefaultStarRocksSinkContext(1, 0, sinkOptions), metricGroup,
                null, serializationSchema, null, Collections.singletonList(recoveredState));

        // The writer goes on from label 4. That is where LingeringTransactionAborter starts
        // to look for lingering transactions if the job restores from checkpoint 5 again.
        assertEquals("prefix-table-0-4", factoryGivenToManager.get().create("db", "table").next());
    }

    @Test
    public void testFirstWriteChecksTablesNotInSinkOptions() throws Exception {
        MockStreamLoader streamLoader = new MockStreamLoader();
        AtomicReference<LabelGeneratorFactory> factoryGivenToManager = mockSinkManager(streamLoader);
        StarRocksSinkOptions sinkOptions = buildExactlyOnceSinkOptions().build();
        // The job also writes to db.other, which is not in the sink options. An earlier restore
        // from checkpoint 5 began a transaction on it with label number 6, and failed.
        String lingeringLabel = "prefix-other-0-6";
        streamLoader.addLabelStatus("db", "other", lingeringLabel, TransactionStatus.PREPARED);
        String versionedLabel = "prefix-" + VERSION + "-other-0-6";
        streamLoader.addLabelStatus("db", "other", versionedLabel, TransactionStatus.PREPARED);

        // Restore subtask 0 of 1 from checkpoint 5.
        new StarRocksWriter<>(sinkOptions, 5L, new DefaultStarRocksSinkContext(1, 0, sinkOptions), metricGroup,
                null, serializationSchema, null, Collections.emptyList());

        assertEquals(versionedLabel, factoryGivenToManager.get().create("db", "other").next());
        assertEquals(TransactionStatus.ABORTED, streamLoader.getLoadStatus("db", "other", lingeringLabel));
        assertEquals(TransactionStatus.ABORTED, streamLoader.getLoadStatus("db", "other", versionedLabel));
    }

    // Replace the sink manager methods that would connect to StarRocks, and record
    // the label generator factory that the writer gives it.
    private static AtomicReference<LabelGeneratorFactory> mockSinkManager(StreamLoader streamLoader) {
        AtomicReference<LabelGeneratorFactory> factoryGivenToManager = new AtomicReference<>();
        new MockUp<StreamLoadManagerV2>() {
            @Mock
            public void $init(StreamLoadProperties properties, boolean enableAutoCommit) {
            }

            @Mock
            public void setStreamLoadListener(StreamLoadListener streamLoadListener) {
            }

            @Mock
            public void setMetricListener(MetricListener metricListener) {
            }

            @Mock
            public void setLabelGeneratorFactory(LabelGeneratorFactory labelGeneratorFactory) {
                factoryGivenToManager.set(labelGeneratorFactory);
            }

            @Mock
            public void init() {
            }

            @Mock
            public StreamLoader getStreamLoader() {
                return streamLoader;
            }
        };
        return factoryGivenToManager;
    }

    private static StarRocksSinkOptions.Builder buildExactlyOnceSinkOptions() {
        return StarRocksSinkOptions.builder()
                .withProperty("jdbc-url", "jdbc:mysql://127.0.0.1:9030")
                .withProperty("load-url", "127.0.0.1:8030")
                .withProperty("username", "root")
                .withProperty("password", "")
                .withProperty("database-name", "db")
                .withProperty("table-name", "table")
                .withProperty("sink.semantic", "exactly-once")
                .withProperty("sink.label-prefix", "prefix");
    }
}
