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

package com.starrocks.connector.flink.catalog;

import org.apache.flink.table.api.DataTypes;
import org.apache.flink.table.api.Schema;
import org.apache.flink.table.catalog.Column;
import org.apache.flink.table.catalog.ResolvedSchema;
import org.apache.flink.table.catalog.UniqueConstraint;

import org.junit.Test;

import java.util.Arrays;
import java.util.Collections;

import static org.junit.Assert.assertEquals;

public class StarRocksUtilsTest {

    @Test
    public void testToResolvedSchemaKeepsColumnsAndPrimaryKey() {
        Schema schema = Schema.newBuilder()
                .column("id", DataTypes.BIGINT().notNull())
                .column("name", DataTypes.STRING())
                .primaryKey("id")
                .build();

        ResolvedSchema expected = new ResolvedSchema(
                Arrays.asList(
                        Column.physical("id", DataTypes.BIGINT().notNull()),
                        Column.physical("name", DataTypes.STRING())),
                Collections.emptyList(),
                UniqueConstraint.primaryKey("PK_id", Collections.singletonList("id")));
        assertEquals(expected, StarRocksUtils.toResolvedSchema(schema));
    }

    @Test(expected = IllegalArgumentException.class)
    public void testToResolvedSchemaRejectsComputedColumns() {
        StarRocksUtils.toResolvedSchema(Schema.newBuilder()
                .column("id", DataTypes.INT())
                .columnByExpression("id2", "id * 2")
                .build());
    }

    @Test(expected = IllegalArgumentException.class)
    public void testToResolvedSchemaRejectsUnresolvedTypes() {
        StarRocksUtils.toResolvedSchema(Schema.newBuilder().column("id", "INT").build());
    }

    @Test(expected = IllegalArgumentException.class)
    public void testToResolvedSchemaRejectsWatermarks() {
        StarRocksUtils.toResolvedSchema(Schema.newBuilder()
                .column("ts", DataTypes.TIMESTAMP(3))
                .watermark("ts", "ts")
                .build());
    }
}
