/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.fluss.server.log.checkpoint;

import org.apache.fluss.annotation.Internal;
import org.apache.fluss.exception.LogStorageException;
import org.apache.fluss.metadata.TableBucket;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.annotation.Nullable;

import java.io.File;
import java.io.IOException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.regex.Pattern;

/**
 * Persists the column-group high watermarks (FIP-45 committed enrichment watermarks) of the
 * replicas in one data directory, next to the base high watermark checkpoint.
 *
 * <pre>
 * The format of the checkpoint file is:
 * ------ checkpoint file begin -----
 * 0                                  <- ColumnGroupOffsetCheckpointFile.CURRENT_VERSION
 * 2                                  <- following entries size
 * 150001 0 geo 10                    <- (tableId, bucket, column group, offset)
 * 150001 20241121 1 geo 5            <- (tableId, partitionId, bucket, column group, offset)
 * ----- checkpoint file end  ------
 * </pre>
 *
 * <p>Column group names follow the identifier rules of table names, so they never contain
 * whitespace.
 */
@Internal
public final class ColumnGroupOffsetCheckpointFile {
    private static final Pattern WHITE_SPACES_PATTERN = Pattern.compile("\\s+");
    static final int CURRENT_VERSION = 0;

    private static final Logger LOG =
            LoggerFactory.getLogger(ColumnGroupOffsetCheckpointFile.class);

    private final File file;
    private final Object lock = new Object();

    /** Created with the first write, so that a server without column groups has no such file. */
    @Nullable private CheckpointFile<Entry> checkpoint;

    /** Whether the file is known to hold no entry (or not to exist). */
    private boolean knownEmpty;

    public ColumnGroupOffsetCheckpointFile(File file) {
        this.file = file;
        this.knownEmpty = !file.exists();
    }

    private CheckpointFile<Entry> checkpoint() throws IOException {
        if (checkpoint == null) {
            checkpoint = new CheckpointFile<>(file, CURRENT_VERSION, new Formatter());
        }
        return checkpoint;
    }

    /**
     * Replaces the checkpoint with {@code offsets}: bucket to (column group to offset). Nothing is
     * written when there is no offset and the file holds none either.
     */
    public void write(Map<TableBucket, Map<String, Long>> offsets) {
        synchronized (lock) {
            if (offsets.isEmpty() && knownEmpty) {
                return;
            }
            doWrite(offsets);
            knownEmpty = offsets.isEmpty();
        }
    }

    private void doWrite(Map<TableBucket, Map<String, Long>> offsets) {
        List<Entry> entries = new ArrayList<>();
        for (Map.Entry<TableBucket, Map<String, Long>> bucketEntry : offsets.entrySet()) {
            for (Map.Entry<String, Long> groupEntry : bucketEntry.getValue().entrySet()) {
                entries.add(
                        new Entry(
                                bucketEntry.getKey(), groupEntry.getKey(), groupEntry.getValue()));
            }
        }
        try {
            checkpoint().write(entries);
        } catch (IOException e) {
            throw new LogStorageException("Error while writing to checkpoint file " + file, e);
        }
    }

    /**
     * Reads the checkpoint: bucket to (column group to offset). A missing file is an empty
     * checkpoint, and so is one that cannot be read or parsed: the committed enrichment watermarks
     * then restart as they do without a checkpoint (from 0, advancing as the in-sync replicas
     * report), which is safe, whereas failing would keep the replica from being created.
     */
    public Map<TableBucket, Map<String, Long>> read() {
        List<Entry> entries;
        synchronized (lock) {
            if (!file.exists()) {
                return Collections.emptyMap();
            }
            try {
                entries = checkpoint().read();
            } catch (Exception e) {
                LOG.warn(
                        "Ignoring the unreadable column group checkpoint file {}; the column "
                                + "group high watermarks restart as without a checkpoint.",
                        file,
                        e);
                return Collections.emptyMap();
            }
        }
        Map<TableBucket, Map<String, Long>> result = new HashMap<>();
        for (Entry entry : entries) {
            result.computeIfAbsent(entry.tableBucket, ignored -> new HashMap<>())
                    .put(entry.columnGroup, entry.offset);
        }
        return result;
    }

    /** The checkpointed offsets of one bucket, keyed by column group; empty when none. */
    public Map<String, Long> fetch(TableBucket tableBucket) {
        Map<String, Long> offsets = read().get(tableBucket);
        return offsets == null ? Collections.emptyMap() : offsets;
    }

    /** One line of the checkpoint file. */
    private static final class Entry {
        private final TableBucket tableBucket;
        private final String columnGroup;
        private final long offset;

        private Entry(TableBucket tableBucket, String columnGroup, long offset) {
            this.tableBucket = tableBucket;
            this.columnGroup = columnGroup;
            this.offset = offset;
        }
    }

    /** Formatter of the checkpoint entries. */
    private static final class Formatter implements CheckpointFile.EntryFormatter<Entry> {

        @Override
        public String toString(Entry entry) {
            TableBucket tableBucket = entry.tableBucket;
            StringBuilder builder = new StringBuilder();
            builder.append(tableBucket.getTableId()).append(' ');
            if (tableBucket.getPartitionId() != null) {
                builder.append(tableBucket.getPartitionId()).append(' ');
            }
            builder.append(tableBucket.getBucket())
                    .append(' ')
                    .append(entry.columnGroup)
                    .append(' ')
                    .append(entry.offset);
            return builder.toString();
        }

        @Override
        public Optional<Entry> fromString(String line) {
            String[] parts = WHITE_SPACES_PATTERN.split(line);
            if (parts.length == 4) {
                return Optional.of(
                        new Entry(
                                new TableBucket(
                                        Long.parseLong(parts[0]), Integer.parseInt(parts[1])),
                                parts[2],
                                Long.parseLong(parts[3])));
            } else if (parts.length == 5) {
                return Optional.of(
                        new Entry(
                                new TableBucket(
                                        Long.parseLong(parts[0]),
                                        Long.parseLong(parts[1]),
                                        Integer.parseInt(parts[2])),
                                parts[3],
                                Long.parseLong(parts[4])));
            } else {
                return Optional.empty();
            }
        }
    }
}
