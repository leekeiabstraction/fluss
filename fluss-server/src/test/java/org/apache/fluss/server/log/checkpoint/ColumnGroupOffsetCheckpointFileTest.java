/*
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

package org.apache.fluss.server.log.checkpoint;

import org.apache.fluss.metadata.TableBucket;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.File;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.util.Collections;
import java.util.HashMap;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

/** Tests for {@link ColumnGroupOffsetCheckpointFile}. */
class ColumnGroupOffsetCheckpointFileTest {

    private @TempDir File tempDir;

    private static Map<TableBucket, Map<String, Long>> offsets() {
        Map<String, Long> first = new HashMap<>();
        first.put("geo", 10L);
        first.put("risk", 4L);
        Map<TableBucket, Map<String, Long>> offsets = new HashMap<>();
        offsets.put(new TableBucket(150001L, 0), first);
        offsets.put(new TableBucket(150001L, 20241121L, 1), Collections.singletonMap("geo", 5L));
        return offsets;
    }

    @Test
    void testRoundTrip() {
        File file = new File(tempDir, "checkpoint");
        new ColumnGroupOffsetCheckpointFile(file).write(offsets());

        ColumnGroupOffsetCheckpointFile reopened = new ColumnGroupOffsetCheckpointFile(file);
        assertThat(reopened.read()).isEqualTo(offsets());
        assertThat(reopened.fetch(new TableBucket(150001L, 20241121L, 1)))
                .isEqualTo(Collections.singletonMap("geo", 5L));
        assertThat(reopened.fetch(new TableBucket(7L, 0))).isEmpty();
    }

    @Test
    void testNoFileUntilThereIsSomethingToWrite() {
        File file = new File(tempDir, "checkpoint");
        ColumnGroupOffsetCheckpointFile checkpoint = new ColumnGroupOffsetCheckpointFile(file);
        // a server without column groups: reads see nothing, periodic writes leave no file
        assertThat(checkpoint.read()).isEmpty();
        checkpoint.write(Collections.emptyMap());
        checkpoint.write(Collections.emptyMap());
        assertThat(file).doesNotExist();

        checkpoint.write(offsets());
        assertThat(file).exists();
        // the last column group is gone: the entries are cleared once, then left alone
        checkpoint.write(Collections.emptyMap());
        assertThat(checkpoint.read()).isEmpty();
        assertThat(file.setLastModified(file.lastModified() - 60_000)).isTrue();
        long marked = file.lastModified();
        checkpoint.write(Collections.emptyMap());
        assertThat(file.lastModified()).isEqualTo(marked);

        // a file with entries left by an earlier run is cleared by the first empty write
        File existing = new File(tempDir, "existing");
        new ColumnGroupOffsetCheckpointFile(existing).write(offsets());
        ColumnGroupOffsetCheckpointFile reopened = new ColumnGroupOffsetCheckpointFile(existing);
        reopened.write(Collections.emptyMap());
        assertThat(reopened.read()).isEmpty();
    }

    @Test
    void testUnreadableFileIsAnEmptyCheckpoint() throws Exception {
        String[] contents = {
            "garbage",
            "0\n1\n150001 0 geo notANumber\n",
            "0\n2\n150001 0 geo 10\n",
            "7\n1\n150001 0 geo 10\n",
            "0\n1\ntoo many fields in this line\n",
            ""
        };
        for (int i = 0; i < contents.length; i++) {
            String content = contents[i];
            File file = new File(tempDir, "corrupt-" + i);
            Files.write(file.toPath(), content.getBytes(StandardCharsets.UTF_8));
            ColumnGroupOffsetCheckpointFile checkpoint = new ColumnGroupOffsetCheckpointFile(file);
            assertThat(checkpoint.read()).as(content).isEmpty();
            assertThat(checkpoint.fetch(new TableBucket(150001L, 0))).as(content).isEmpty();
            // and it is replaced by the next write
            checkpoint.write(offsets());
            assertThat(new ColumnGroupOffsetCheckpointFile(file).read()).isEqualTo(offsets());
        }
    }
}
