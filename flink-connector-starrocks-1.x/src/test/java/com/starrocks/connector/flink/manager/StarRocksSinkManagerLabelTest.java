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

package com.starrocks.connector.flink.manager;

import com.starrocks.connector.flink.table.sink.StarRocksSinkOptions;
import com.starrocks.connector.flink.tools.EnvUtils;
import mockit.Expectations;
import mockit.Injectable;
import org.junit.Test;

import java.io.IOException;
import java.util.Collections;

import static org.junit.Assert.assertEquals;

public class StarRocksSinkManagerLabelTest {

    @Test
    public void testBatchLabels(@Injectable StarRocksQueryVisitor visitor) throws IOException {
        new Expectations() {{
            visitor.getStarRocksVersion();
            result = "3.3.0";
        }};
        StarRocksSinkOptions.Builder options = StarRocksSinkOptions.builder().withProperty("sink.version", "V1");
        String version = "v" + EnvUtils.getSRFCVersion().replace('.', '_');
        assertPrefix(visitor, options.build(), "flink-" + version + "-");
        options.withProperty("sink.label-prefix", "job");
        assertPrefix(visitor, options.build(), "job-" + version + "-");
        // V1 did not put a separator between a configured prefix and the UUID.
        assertPrefix(visitor, options.withProperty("sink.label.include-version", "false").build(), "job");
        String full = String.join("", Collections.nCopies(92, "x"));
        assertPrefix(visitor, StarRocksSinkOptions.builder().withProperty("sink.label-prefix", full).build(), full);
    }

    private static void assertPrefix(StarRocksQueryVisitor visitor, StarRocksSinkOptions options, String expected)
            throws IOException {
        StarRocksSinkManager manager = new StarRocksSinkManager(options, null, null, visitor);
        manager.writeRecords("db", "table", "row");
        StarRocksSinkBufferEntity batch = manager.getBufferedBatchMap().get("db,table");
        assertEquals(expected, batch.getLabel().substring(0, batch.getLabel().length() - 36));
        String retry = batch.reGenerateLabel();
        assertEquals(expected, retry.substring(0, retry.length() - 36));
    }
}
