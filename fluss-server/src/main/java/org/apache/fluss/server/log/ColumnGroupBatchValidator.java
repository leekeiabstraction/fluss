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

package org.apache.fluss.server.log;

import org.apache.fluss.annotation.Internal;
import org.apache.fluss.exception.InvalidColumnGroupRecordsException;
import org.apache.fluss.metadata.Schema;
import org.apache.fluss.metadata.SchemaGetter;
import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.record.DefaultLogRecordBatch;
import org.apache.fluss.record.LogRecordBatch;
import org.apache.fluss.record.LogRecordBatchFormat;
import org.apache.fluss.record.MemoryLogRecords;
import org.apache.fluss.utils.ArrowUtils;

import javax.annotation.concurrent.ThreadSafe;

import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Validates the record batches of an {@code appendColumns} request (FIP-45) on the leader, before
 * anything of the request is written.
 *
 * <p>A column-group log is append-only and a reader of the group cannot get past a batch it cannot
 * read. So a batch is only stored when a reader will be able to read it as rows of the group: it is
 * intact (as a base append is checked), it is in the Arrow format of a column-group log, its schema
 * id names a schema of the table that has the group, it holds at least one row, and its Arrow body
 * is one record batch of the shape of the group's row type that holds as many rows as the batch
 * header declares. The header count is what decides which base offsets the batch fills.
 *
 * <p>The checks read the batch header and the metadata of the Arrow record batch, and compute the
 * CRC over the batch. No column is decoded. What they cannot see: a batch whose columns have the
 * layout of the group's columns but other types (a batch does not carry its types), and buffers
 * that are intact but do not hold valid values.
 */
@Internal
@ThreadSafe
public final class ColumnGroupBatchValidator {

    private final TableBucket tableBucket;
    private final SchemaGetter schemaGetter;

    /** Group and schema id to the field node and buffer count of the group's rows. */
    private final Map<String, int[]> layouts = new ConcurrentHashMap<>();

    public ColumnGroupBatchValidator(TableBucket tableBucket, SchemaGetter schemaGetter) {
        this.tableBucket = tableBucket;
        this.schemaGetter = schemaGetter;
    }

    /**
     * Validates {@code records}, which are to fill the base offsets from {@code firstSourceOffset}
     * on for column group {@code groupName}. All batches are checked: a request is accepted or
     * rejected as a whole.
     *
     * @return the number of rows of the request
     * @throws InvalidColumnGroupRecordsException naming the batch and the reason
     */
    public long validate(String groupName, MemoryLogRecords records, long firstSourceOffset) {
        if (firstSourceOffset < 0) {
            throw invalid(
                    groupName, -1, "the first source offset " + firstSourceOffset + " is negative");
        }
        try {
            return validateBatches(groupName, records, firstSourceOffset);
        } catch (InvalidColumnGroupRecordsException e) {
            throw e;
        } catch (RuntimeException e) {
            // a header that cannot be read: an unknown magic value, a length that is not one
            throw invalid(groupName, -1, e.getMessage(), e);
        }
    }

    private long validateBatches(
            String groupName, MemoryLogRecords records, long firstSourceOffset) {
        long rowCount = 0;
        int index = 0;
        int validBytes = 0;
        for (LogRecordBatch batch : records.batches()) {
            if (!(batch instanceof DefaultLogRecordBatch)) {
                throw invalid(groupName, index, "it is not a log record batch");
            }
            DefaultLogRecordBatch defaultBatch = (DefaultLogRecordBatch) batch;
            try {
                // the size and the CRC, as for a base append
                defaultBatch.ensureValid();
            } catch (RuntimeException e) {
                throw invalid(groupName, index, e.getMessage(), e);
            }
            byte magic = defaultBatch.magic();
            if (magic < LogRecordBatchFormat.LOG_MAGIC_VALUE_V0
                    || magic > LogRecordBatchFormat.LOG_MAGIC_VALUE_V2) {
                throw invalid(groupName, index, "its magic value " + magic + " is not supported");
            }
            int recordCount = defaultBatch.getRecordCount();
            if (recordCount <= 0) {
                throw invalid(groupName, index, "it declares " + recordCount + " records");
            }
            rowCount += recordCount;
            if (firstSourceOffset > Long.MAX_VALUE - rowCount) {
                throw invalid(groupName, index, "its rows run past the largest offset");
            }
            int[] layout = layoutOf(groupName, defaultBatch.schemaId(), index);
            try {
                defaultBatch.ensureArrowBodyMatches(layout[0], layout[1]);
            } catch (RuntimeException e) {
                throw invalid(
                        groupName,
                        index,
                        "it does not hold rows of the column group as of schema "
                                + defaultBatch.schemaId()
                                + ": "
                                + e.getMessage(),
                        e);
            }
            validBytes += defaultBatch.sizeInBytes();
            index++;
        }
        if (validBytes != records.sizeInBytes()) {
            throw invalid(
                    groupName,
                    index,
                    "the request holds "
                            + (records.sizeInBytes() - validBytes)
                            + " bytes that are not a whole record batch");
        }
        return rowCount;
    }

    private int[] layoutOf(String groupName, int schemaId, int index) {
        String key = schemaId + "/" + groupName;
        int[] layout = layouts.get(key);
        if (layout != null) {
            return layout;
        }
        Schema schema;
        try {
            schema = schemaGetter.getSchema(schemaId);
        } catch (RuntimeException e) {
            throw invalid(
                    groupName,
                    index,
                    "its schema id " + schemaId + " is not a schema of the table",
                    e);
        }
        if (schema == null) {
            throw invalid(
                    groupName,
                    index,
                    "its schema id " + schemaId + " is not a schema of the table");
        }
        if (!schema.getColumnGroups().containsKey(groupName)) {
            throw invalid(
                    groupName,
                    index,
                    "schema " + schemaId + " of the table does not have the column group");
        }
        layout = ArrowUtils.nodeAndBufferCount(schema.getColumnGroupRowType(groupName));
        layouts.put(key, layout);
        return layout;
    }

    private InvalidColumnGroupRecordsException invalid(String groupName, int index, String reason) {
        return invalid(groupName, index, reason, null);
    }

    private InvalidColumnGroupRecordsException invalid(
            String groupName, int index, String reason, Throwable cause) {
        return new InvalidColumnGroupRecordsException(
                String.format(
                        "Invalid records for column group '%s' of bucket %s%s: %s. Nothing was "
                                + "written.",
                        groupName, tableBucket, index < 0 ? "" : ", batch " + index, reason),
                cause);
    }
}
