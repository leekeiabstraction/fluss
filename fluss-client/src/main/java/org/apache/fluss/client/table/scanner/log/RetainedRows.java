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

package org.apache.fluss.client.table.scanner.log;

import org.apache.fluss.annotation.Internal;
import org.apache.fluss.record.LogRecord;
import org.apache.fluss.record.LogRecordBatch;
import org.apache.fluss.utils.CloseableIterator;

import javax.annotation.Nullable;

import java.util.Collections;
import java.util.Map;

/**
 * Rows of a bucket that a reader of column groups received but could not emit yet, because the
 * fetch carried rows of one stream (the base log or a column group) for fewer offsets than of the
 * others (FIP-45).
 *
 * <p>Batches are never split, and the batches of the streams do not line up: a batch of narrow rows
 * covers many more offsets than a fetch can carry wide rows for. Instead of dropping the rest of
 * such a batch and having the server ship it again with every fetch, the reader keeps it, decoded
 * as far as it got, and tells the server in its next fetch for the bucket up to which offset it
 * holds rows of each stream. That fetch then only brings what is missing.
 *
 * <p>The state is only valid for a fetch that starts at {@link #nextOffset()} and goes to the node
 * the rows came from; everything else (seek, unsubscribe, leader change, error, a fetch answered
 * from remote storage) drops it, after which the reader fetches as if it held nothing.
 */
@Internal
final class RetainedRows {
    private final long nextOffset;
    private final int sourceNode;
    // base rows: null when none are held
    @Nullable private final LogRecord pendingRecord;
    @Nullable private CloseableIterator<LogRecord> records;
    @Nullable private final LogRecordBatch currentBatch;
    private final int currentBatchSchemaId;
    @Nullable private final HeldBatches baseBatches;
    // column-group rows: the stitcher that holds them, in its cursors
    private final ColumnGroupStitcher stitcher;
    private final Map<String, Long> groupHeldEndOffsets;
    private boolean released;

    /**
     * @param pendingRecord the decoded base record at {@code nextOffset}, null when no base rows
     *     are held; with it come the rest of its batch ({@code records}), the batch itself and the
     *     batches after it ({@code baseBatches})
     * @param stitcher holds the column-group rows from {@code nextOffset} on, if any
     */
    RetainedRows(
            long nextOffset,
            int sourceNode,
            @Nullable LogRecord pendingRecord,
            @Nullable CloseableIterator<LogRecord> records,
            @Nullable LogRecordBatch currentBatch,
            int currentBatchSchemaId,
            @Nullable HeldBatches baseBatches,
            ColumnGroupStitcher stitcher) {
        this.nextOffset = nextOffset;
        this.sourceNode = sourceNode;
        this.pendingRecord = pendingRecord;
        this.records = records;
        this.currentBatch = currentBatch;
        this.currentBatchSchemaId = currentBatchSchemaId;
        this.baseBatches = baseBatches;
        this.stitcher = stitcher;
        this.groupHeldEndOffsets = Collections.unmodifiableMap(stitcher.heldEndOffsets(nextOffset));
    }

    /** The next row the reader emits; the first row held of every stream that is held. */
    long nextOffset() {
        return nextOffset;
    }

    /** The exclusive end of the base rows held, -1 when none are held. */
    long baseHeldEndOffset() {
        return pendingRecord == null || baseBatches == null ? -1L : baseBatches.endOffset();
    }

    /** Per column group of which rows are held: the exclusive end of those rows. */
    Map<String, Long> groupHeldEndOffsets() {
        return groupHeldEndOffsets;
    }

    /** The node the rows were fetched from, -1 when unknown. */
    int sourceNode() {
        return sourceNode;
    }

    /** The decoded base record at {@link #nextOffset()}, null when no base rows are held. */
    @Nullable
    LogRecord pendingRecord() {
        return pendingRecord;
    }

    /** The rest of the batch the pending record belongs to; the caller takes ownership. */
    @Nullable
    CloseableIterator<LogRecord> takeRecords() {
        CloseableIterator<LogRecord> taken = records;
        records = null;
        return taken;
    }

    @Nullable
    LogRecordBatch currentBatch() {
        return currentBatch;
    }

    int currentBatchSchemaId() {
        return currentBatchSchemaId;
    }

    /** The base batches after the current one, null when no base rows are held. */
    @Nullable
    HeldBatches baseBatches() {
        return baseBatches;
    }

    /** The stitcher holding the column-group rows. */
    ColumnGroupStitcher stitcher() {
        return stitcher;
    }

    /** The rows held, over the streams: the offsets from the position to the end of each. */
    long heldRows() {
        if (released) {
            return 0;
        }
        long rows = Math.max(0, baseHeldEndOffset() - nextOffset);
        for (long heldEnd : groupHeldEndOffsets.values()) {
            rows += heldEnd - nextOffset;
        }
        return rows;
    }

    /** The bytes of batches held in memory of their own. */
    long ownedBytes() {
        if (released) {
            return 0;
        }
        return (baseBatches == null ? 0 : baseBatches.ownedBytes()) + stitcher.ownedBytes();
    }

    /** Whether something held still lives in a response buffer (it must not, between fetches). */
    boolean readsFromResponse() {
        return !released
                && ((baseBatches != null && baseBatches.readsFromResponse())
                        || stitcher.readsFromResponse());
    }

    /** Marks the state as handed over to a new fetch: {@link #release()} then does nothing. */
    void markHandedOver() {
        released = true;
    }

    boolean isReleased() {
        return released;
    }

    /** Closes the open batches and forgets the rows. Idempotent. */
    void release() {
        if (released) {
            return;
        }
        released = true;
        if (records != null) {
            records.close();
            records = null;
        }
        if (baseBatches != null) {
            baseBatches.clear();
        }
        stitcher.close();
    }
}
