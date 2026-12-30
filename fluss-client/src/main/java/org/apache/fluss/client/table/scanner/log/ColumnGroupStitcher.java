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

package org.apache.fluss.client.table.scanner.log;

import org.apache.fluss.annotation.Internal;
import org.apache.fluss.record.BufferIndependentRecords;
import org.apache.fluss.record.LogRecord;
import org.apache.fluss.record.LogRecordBatch;
import org.apache.fluss.record.LogRecordReadContext;
import org.apache.fluss.row.GenericRow;
import org.apache.fluss.row.InternalRow;
import org.apache.fluss.rpc.entity.ColumnGroupFetchResult;
import org.apache.fluss.utils.CloseableIterator;

import javax.annotation.Nullable;

import java.io.Closeable;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/**
 * Stitches column-group rows onto base rows by offset (FIP-45).
 *
 * <p>The base batches and every group's batches are ordered by base offset, so the stitch is a
 * merge-join: for each base record the cursor of every touched group is advanced to the same
 * offset. Batch boundaries need not line up between the base log and the group logs.
 *
 * <p>A stitcher either serves one completed fetch, or, for fetches answered from a tablet server's
 * log, lives as long as the reader holds rows of the bucket: the rows of a group batch that a fetch
 * could not use, because the base rows or another group ran out first, stay in the cursor of that
 * group ({@link #retain}), and the group rows of the next response are {@link #add added} behind
 * them. Such a stitcher needs group read contexts of its own (a batch stays decoded between
 * fetches, and a context decodes into one set of vectors).
 */
@Internal
final class ColumnGroupStitcher implements Closeable {

    private final ColumnGroupReadPlan plan;
    private final GroupCursor[] cursors;
    private final InternalRow.FieldGetter[][] groupFieldGetters;

    /** A stitcher without rows yet; see {@link #add}. */
    private long responseWatermark = Long.MAX_VALUE;

    ColumnGroupStitcher(
            ColumnGroupReadPlan plan,
            Map<String, LogRecordReadContext> groupReadContexts,
            boolean checkCrcs) {
        this.plan = plan;
        List<String> groups = plan.touchedGroups();
        this.cursors = new GroupCursor[groups.size()];
        this.groupFieldGetters = new InternalRow.FieldGetter[groups.size()][];
        for (int i = 0; i < groups.size(); i++) {
            String group = groups.get(i);
            cursors[i] = new GroupCursor(groupReadContexts.get(group), checkCrcs);
            groupFieldGetters[i] = plan.groupFieldGetters(group);
        }
    }

    /** A stitcher for the group rows of one fetch result. */
    ColumnGroupStitcher(
            ColumnGroupReadPlan plan,
            Map<String, LogRecordReadContext> groupReadContexts,
            Map<String, ColumnGroupFetchResult> groupResults,
            boolean checkCrcs) {
        this(plan, groupReadContexts, checkCrcs);
        add(groupResults);
    }

    /** Appends the group rows of a fetch result behind the rows already there. */
    void add(Map<String, ColumnGroupFetchResult> groupResults) {
        List<String> groups = plan.touchedGroups();
        long watermark = Long.MAX_VALUE;
        for (int i = 0; i < groups.size(); i++) {
            ColumnGroupFetchResult result = groupResults.get(groups.get(i));
            if (result != null) {
                cursors[i].batches.add(result.getRecords());
                watermark = Math.min(watermark, result.getHighWatermark());
            }
        }
        responseWatermark = watermark;
    }

    /**
     * The smallest watermark of a column group that the last response added reported ({@link
     * Long#MAX_VALUE} if it reported none). The response was built for a range that ends at or
     * below it, so no base batch of that response starts at or beyond it.
     */
    long responseWatermark() {
        return responseWatermark;
    }

    /**
     * Positions every group cursor at {@code offset}. Returns false when some group has no row for
     * it, which means the fetch ran out of group records: the caller must stop consuming this fetch
     * at {@code offset} and fetch again from there.
     */
    boolean prepare(long offset) {
        for (GroupCursor cursor : cursors) {
            if (!cursor.advanceTo(offset)) {
                return false;
            }
        }
        return true;
    }

    /** Builds the output row of {@code baseRecord} after a successful {@link #prepare}. */
    InternalRow stitch(LogRecord baseRecord, InternalRow.FieldGetter[] baseFieldGetters) {
        GenericRow row = new GenericRow(plan.outputCount());
        InternalRow baseRow = baseRecord.getRow();
        for (int i = 0; i < plan.outputCount(); i++) {
            int source = plan.outputSource(i);
            int field = plan.outputField(i);
            if (source < 0) {
                row.setField(i, baseFieldGetters[field].getFieldOrNull(baseRow));
            } else {
                InternalRow groupRow = cursors[source].currentRow();
                row.setField(i, groupFieldGetters[source][field].getFieldOrNull(groupRow));
            }
        }
        return row;
    }

    /**
     * To be called when the fetch that was being stitched ends at {@code nextOffset} (the next row
     * to emit) while its response buffer is still alive: keeps, in memory of their own, the group
     * rows from {@code nextOffset} on and drops everything else.
     *
     * @return whether some group has rows from {@code nextOffset} on
     */
    boolean retain(long nextOffset) {
        boolean held = false;
        for (GroupCursor cursor : cursors) {
            held |= cursor.retain(nextOffset);
        }
        return held;
    }

    /**
     * Per group whose rows are held from {@code nextOffset} on, without a gap: the exclusive end of
     * its rows. A group whose cursor is not on the row at {@code nextOffset} is not included.
     */
    Map<String, Long> heldEndOffsets(long nextOffset) {
        Map<String, Long> heldEndOffsets = new HashMap<>();
        List<String> groups = plan.touchedGroups();
        for (int i = 0; i < groups.size(); i++) {
            if (cursors[i].isOn(nextOffset)) {
                heldEndOffsets.put(groups.get(i), cursors[i].batches.endOffset());
            }
        }
        return heldEndOffsets;
    }

    /** The bytes of group batches kept in memory of their own (not in a response buffer). */
    long ownedBytes() {
        long bytes = 0;
        for (GroupCursor cursor : cursors) {
            bytes += cursor.batches.ownedBytes();
        }
        return bytes;
    }

    /** The bytes of group batches copied out of responses so far. */
    long bytesCopied() {
        long bytes = 0;
        for (GroupCursor cursor : cursors) {
            bytes += cursor.batches.bytesCopied();
        }
        return bytes;
    }

    /** Whether some group batch is still read in place from a response buffer. */
    boolean readsFromResponse() {
        for (GroupCursor cursor : cursors) {
            if (cursor.batches.readsFromResponse()) {
                return true;
            }
        }
        return false;
    }

    /** The number of group batches received so far, over all groups. */
    long batchesAdded() {
        long batches = 0;
        for (GroupCursor cursor : cursors) {
            batches += cursor.batches.batchesAdded();
        }
        return batches;
    }

    @Override
    public void close() {
        for (GroupCursor cursor : cursors) {
            cursor.close();
        }
    }

    /** A cursor over the records of one column group, ordered by base offset. */
    private static final class GroupCursor implements Closeable {
        private final HeldBatches batches = new HeldBatches();
        private final LogRecordReadContext readContext;
        private final boolean checkCrcs;
        @Nullable private CloseableIterator<LogRecord> records;
        @Nullable private LogRecord current;

        GroupCursor(LogRecordReadContext readContext, boolean checkCrcs) {
            this.readContext = readContext;
            this.checkCrcs = checkCrcs;
        }

        boolean advanceTo(long offset) {
            while (current == null || current.logOffset() < offset) {
                if (records != null && records.hasNext()) {
                    current = records.next();
                    continue;
                }
                if (records != null) {
                    records.close();
                    records = null;
                }
                if (!batches.hasNext()) {
                    current = null;
                    return false;
                }
                LogRecordBatch batch = batches.next();
                if (checkCrcs) {
                    batch.ensureValid();
                }
                records = batch.records(readContext);
            }
            return current.logOffset() == offset;
        }

        InternalRow currentRow() {
            if (current == null) {
                throw new IllegalStateException("No column group row prepared.");
            }
            return current.getRow();
        }

        /** Whether the cursor is on the row at {@code offset}. */
        boolean isOn(long offset) {
            return current != null && current.logOffset() == offset;
        }

        /**
         * Keeps the rows from {@code nextOffset} on if the group has the row at {@code nextOffset},
         * and nothing otherwise (rows that do not start there cannot be announced as held from
         * there). The cursor ends on that row.
         */
        boolean retain(long nextOffset) {
            // only rows that follow one another from nextOffset on: "held up to the end" is
            // what the next fetch says, and the stream may have gaps (see HeldBatches)
            if (batches.endOffset() <= nextOffset
                    || nextOffset < batches.lastRunStart()
                    || !advanceTo(nextOffset)) {
                close();
                return false;
            }
            HeldBatches.Detached replacement =
                    batches.detach(true, records instanceof BufferIndependentRecords);
            if (replacement != null && replacement.reopen) {
                // the batch moved into memory of its own: open it there, at the same row
                records.close();
                records = replacement.batch.records(readContext);
                current = null;
                if (!advanceTo(nextOffset)) {
                    throw new IllegalStateException(
                            "Lost the column group row at offset " + nextOffset + ".");
                }
            }
            return true;
        }

        @Override
        public void close() {
            if (records != null) {
                records.close();
                records = null;
            }
            current = null;
            batches.clear();
        }
    }
}
