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

package com.starrocks.connector.flink.table.sink;

import com.starrocks.data.load.stream.LabelGeneratorFactory;
import org.apache.flink.annotation.VisibleForTesting;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Label generator factory for exactly-once.
 */
public class ExactlyOnceLabelGeneratorFactory implements LabelGeneratorFactory {

    private static final Logger LOG = LoggerFactory.getLogger(ExactlyOnceLabelGeneratorFactory.class);

    private final String labelPrefix;
    private final boolean includeVersion;
    private final int numberOfSubtasks;
    private final int subtaskIndex;
    private final long restoreCheckpointId;
    // Label generators. The mapping is db -> table -> generator.
    private final Map<String, Map<String, ExactlyOnceLabelGenerator>> labelGenerators;
    // Aborts the lingering transactions of a table before this factory creates its generator
    // from restoreCheckpointId + 1. Null if the sink does not abort lingering transactions.
    private LingeringTransactionAborter lingeringTransactionAborter;

    public ExactlyOnceLabelGeneratorFactory(String labelPrefix, int numberOfSubtasks, int subtaskIndex, long restoreCheckpointId) {
        this(labelPrefix, numberOfSubtasks, subtaskIndex, restoreCheckpointId, false);
    }

    public ExactlyOnceLabelGeneratorFactory(String labelPrefix, int numberOfSubtasks, int subtaskIndex,
                                            long restoreCheckpointId, boolean includeVersion) {
        this.labelPrefix = labelPrefix;
        this.includeVersion = includeVersion;
        this.numberOfSubtasks = numberOfSubtasks;
        this.subtaskIndex = subtaskIndex;
        this.restoreCheckpointId = restoreCheckpointId;
        this.labelGenerators = new ConcurrentHashMap<>();
        LOG.info("Create label generator factory. labelPrefix: {}, numberOfSubtasks: {}, subtaskIndex: {}, " +
                "restoreCheckpointId: {}", labelPrefix, numberOfSubtasks, subtaskIndex, restoreCheckpointId);
    }

    synchronized void setLingeringTransactionAborter(LingeringTransactionAborter lingeringTransactionAborter) {
        this.lingeringTransactionAborter = lingeringTransactionAborter;
    }

    // The generator checkpoints this exact prefix. Cleanup must use the same per-table length decision.
    String labelPrefixFor(String table) {
        return includeVersion ? StreamLoadLabelPrefix.forExactlyOnce(labelPrefix, table) : labelPrefix;
    }

    @Override
    public synchronized ExactlyOnceLabelGenerator create(String db, String table) {
            Map<String, ExactlyOnceLabelGenerator> tableMap = labelGenerators.computeIfAbsent(db, key -> new HashMap<>());
            ExactlyOnceLabelGenerator generator = tableMap.get(table);
            if (generator == null) {
                if (lingeringTransactionAborter != null) {
                    try {
                        lingeringTransactionAborter.abortLingeringTransactions(db, table);
                    } catch (Exception e) {
                        throw new RuntimeException(String.format(
                                "Failed to abort lingering transactions, db: %s, table: %s", db, table), e);
                    }
                }
                // use restoreCheckpointId + 1 as the initial id rather than 0 to avoid
                // conflicts because the same labelPrefix is switched repeatedly
                generator = new ExactlyOnceLabelGenerator(labelPrefixFor(table), db, table,
                        numberOfSubtasks, subtaskIndex, restoreCheckpointId + 1);
                tableMap.put(table, generator);
                LOG.info("Create label generator: {}", generator);
            }
            return generator;
    }

    public synchronized List<ExactlyOnceLabelGeneratorSnapshot> snapshot(long checkpointId) {
        List<ExactlyOnceLabelGeneratorSnapshot> metas = new ArrayList<>();
        for (Map.Entry<String, Map<String, ExactlyOnceLabelGenerator>> entry : labelGenerators.entrySet()) {
            for (ExactlyOnceLabelGenerator generator : entry.getValue().values()) {
                metas.add(generator.snapshot(checkpointId));
            }
        }
        return metas;
    }

    public synchronized void restore(List<ExactlyOnceLabelGeneratorSnapshot> snapshots) {
        Map<ExactlyOnceLabelGenerator.LabelDbTableSubtask, ExactlyOnceLabelGeneratorSnapshot> map = new HashMap<>();
        for (ExactlyOnceLabelGeneratorSnapshot snapshot : snapshots) {
            if (snapshot.getSubTaskIndex() != subtaskIndex
                    || !snapshot.getLabelPrefix().equals(labelPrefixFor(snapshot.getTable()))) {
                LOG.info("Skip snapshot: {}", snapshot);
                continue;
            }

            ExactlyOnceLabelGenerator.LabelDbTableSubtask meta = snapshot.createLabelDbTableSubtask();
            ExactlyOnceLabelGeneratorSnapshot oldSnapshot = map.get(meta);
            // Sanity check that there should not have duplicated snapshot for a LabelDbTableSubtask
            if (oldSnapshot != null) {
                LOG.warn("Find duplicate snapshot, old snapshot: {}, new snapshot: {}", oldSnapshot, snapshot);
                if (snapshot.getNextId() < oldSnapshot.getNextId()) {
                    continue;
                }
            }
            map.put(meta, snapshot);
        }

        for (ExactlyOnceLabelGeneratorSnapshot snapshot : map.values()) {
            ExactlyOnceLabelGenerator generator = new ExactlyOnceLabelGenerator(
                    snapshot.getLabelPrefix(), snapshot.getDb(), snapshot.getTable(),
                    numberOfSubtasks, subtaskIndex, snapshot.getNextId());
            labelGenerators.computeIfAbsent(snapshot.getDb(), key -> new HashMap<>())
                    .put(snapshot.getTable(), generator);
            LOG.info("Restore snapshot: {}, generator: {}", snapshot, generator);
        }
    }

    @VisibleForTesting
    public long numGenerators() {
        return labelGenerators.values().stream()
                .mapToInt(m -> m.values().size())
                .sum();
    }
}
