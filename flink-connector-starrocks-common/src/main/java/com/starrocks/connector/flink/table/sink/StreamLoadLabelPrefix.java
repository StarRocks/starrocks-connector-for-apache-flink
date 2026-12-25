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

import com.starrocks.connector.flink.tools.EnvUtils;
import org.apache.flink.annotation.Internal;

import javax.annotation.Nullable;

/** Keeps the connector version out of the SDK and the user-supplied label prefix. */
@Internal
public final class StreamLoadLabelPrefix {

    private static final int MAX_LABEL_LENGTH = 128;
    private static final int UUID_SUFFIX_LENGTH = 1 + 36; // "-" and the UUID
    // Reserve space for all three separators, the subtask index and the ID. This keeps the
    // prefix stable for a table across rescaling and as the ID grows.
    private static final int EXACTLY_ONCE_OVERHEAD = 3 + Integer.toString(Integer.MAX_VALUE).length()
            + Long.toString(Long.MAX_VALUE).length();
    private static final String VERSION = versionToken(EnvUtils.getSRFCVersion());

    private StreamLoadLabelPrefix() {
    }

    static String versionToken(String version) {
        // An unfiltered Maven placeholder or an unknown version must not break a load.
        return version.matches("[0-9][A-Za-z0-9._-]*") ? "v" + version.replace('.', '_') : "";
    }

    public static String forUuid(StarRocksSinkOptions options) {
        String prefix = options.getLabelPrefix();
        String base = prefix == null ? "flink" : prefix;
        return options.isLabelVersionEnabled() && fits(base, UUID_SUFFIX_LENGTH) ? base + "-" + VERSION : base;
    }

    @Nullable
    public static String forLegacyUuid(StarRocksSinkOptions options) {
        // V1 appends the UUID directly, whereas the SDK adds a hyphen itself.
        String prefix = options.getLabelPrefix();
        String base = prefix == null ? "flink" : prefix;
        return options.isLabelVersionEnabled() && fits(base, UUID_SUFFIX_LENGTH) ? base + "-" + VERSION + "-" : prefix;
    }

    static String forExactlyOnce(String prefix, String table) {
        return fits(prefix, table.length() + EXACTLY_ONCE_OVERHEAD) ? prefix + "-" + VERSION : prefix;
    }

    private static boolean fits(String prefix, int suffixLength) {
        return !VERSION.isEmpty() && prefix.length() + 1 + VERSION.length() + suffixLength <= MAX_LABEL_LENGTH;
    }
}
