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

package com.starrocks.connector.flink.table.source;

import org.apache.flink.api.connector.source.SourceOutput;
import org.apache.flink.connector.base.source.reader.RecordEmitter;
import org.apache.flink.metrics.Counter;
import org.apache.flink.metrics.MetricGroup;
import org.apache.flink.table.data.GenericRowData;
import org.apache.flink.table.data.RowData;

public class StarRocksRecordEmitter
        implements RecordEmitter<GenericRowData, RowData, StarRocksSourceSplit> {

    // same metric as the 1.x StarRocksDynamicSourceFunction
    static final String TOTAL_SCANNED_ROWS = "totalScannedRows";

    private final Counter totalScannedRows;

    public StarRocksRecordEmitter(MetricGroup metricGroup) {
        this.totalScannedRows = metricGroup.counter(TOTAL_SCANNED_ROWS);
    }

    @Override
    public void emitRecord(GenericRowData element, SourceOutput<RowData> output, StarRocksSourceSplit splitState) {
        totalScannedRows.inc();
        output.collect(element);
    }
}
