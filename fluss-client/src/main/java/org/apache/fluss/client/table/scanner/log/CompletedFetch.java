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
import org.apache.fluss.client.table.scanner.ScanRecord;
import org.apache.fluss.exception.CorruptRecordException;
import org.apache.fluss.exception.FetchException;
import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.metadata.TablePath;
import org.apache.fluss.record.ArrowBatchData;
import org.apache.fluss.record.BufferIndependentRecords;
import org.apache.fluss.record.ChangeType;
import org.apache.fluss.record.CompactedLogRecord;
import org.apache.fluss.record.IndexedLogRecord;
import org.apache.fluss.record.LogRecord;
import org.apache.fluss.record.LogRecordBatch;
import org.apache.fluss.record.LogRecordReadContext;
import org.apache.fluss.row.GenericRow;
import org.apache.fluss.row.InternalRow;
import org.apache.fluss.rpc.protocol.ApiError;
import org.apache.fluss.utils.CloseableIterator;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.annotation.Nullable;

import java.io.Closeable;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Iterator;
import java.util.List;

import static org.apache.fluss.utils.Preconditions.checkArgument;

/**
 * {@link CompletedFetch} represents the result that was returned from the tablet server via a fetch
 * log request, which can be a {@link LogRecordBatch} or remote log segments path. It contains logic
 * to maintain state between calls to {@link #fetchRecords(int)}.
 */
@Internal
public abstract class CompletedFetch {
    static final Logger LOG = LoggerFactory.getLogger(CompletedFetch.class);
    static final long NO_FILTERED_END_OFFSET = -1L;

    final TableBucket tableBucket;
    final TablePath tablePath;
    final ApiError error;
    final int sizeInBytes;
    final long highWatermark;
    private final long fetchOffset;
    private final long filteredEndOffset;

    private final boolean isCheckCrcs;
    private final Iterator<LogRecordBatch> batches;
    protected final LogScannerStatus logScannerStatus;
    protected final LogRecordReadContext readContext;

    private LogRecordBatch currentBatch;
    private int currentBatchSchemaId = -1;
    private LogRecord lastRecord;
    private CloseableIterator<LogRecord> records;
    private int recordsRead = 0;
    private Exception cachedRecordException = null;
    private boolean corruptLastRecord = false;
    private long nextFetchOffset;
    private boolean isConsumed = false;
    private boolean initialized = false;
    // FIP-45: stitches column-group rows onto base rows; null when no group is projected
    @Nullable private ColumnGroupStitcher columnGroupStitcher;
    // FIP-45: a decoded base record carried over from the previous fetch of this bucket, which
    // ended at it for lack of column-group rows; it is the next record to emit
    @Nullable private LogRecord pendingRecord;
    // FIP-45: when rows that cannot be emitted are kept for the next fetch of the bucket, the
    // base batches this fetch reads (the same object as "batches"); null when they are dropped
    @Nullable private HeldBatches heldBaseBatches;
    // the node this fetch was answered by, -1 when unknown
    private int sourceNode = -1;

    public CompletedFetch(
            TableBucket tableBucket,
            TablePath tablePath,
            ApiError error,
            int sizeInBytes,
            long highWatermark,
            Iterator<LogRecordBatch> batches,
            LogRecordReadContext readContext,
            LogScannerStatus logScannerStatus,
            boolean isCheckCrcs,
            long fetchOffset,
            long filteredEndOffset) {
        this(
                tableBucket,
                tablePath,
                error,
                sizeInBytes,
                highWatermark,
                batches,
                readContext,
                logScannerStatus,
                isCheckCrcs,
                fetchOffset,
                filteredEndOffset,
                null);
    }

    public CompletedFetch(
            TableBucket tableBucket,
            TablePath tablePath,
            ApiError error,
            int sizeInBytes,
            long highWatermark,
            Iterator<LogRecordBatch> batches,
            LogRecordReadContext readContext,
            LogScannerStatus logScannerStatus,
            boolean isCheckCrcs,
            long fetchOffset,
            long filteredEndOffset,
            @Nullable ColumnGroupStitcher columnGroupStitcher) {
        this(
                tableBucket,
                tablePath,
                error,
                sizeInBytes,
                highWatermark,
                batches,
                readContext,
                logScannerStatus,
                isCheckCrcs,
                fetchOffset,
                filteredEndOffset,
                columnGroupStitcher,
                null,
                null);
    }

    /**
     * @param carriedOver rows of the bucket held from the previous fetch (FIP-45): the base row and
     *     batch this fetch resumes at, if base rows are held; their remaining batches are the head
     *     of {@code heldBaseBatches}. Null when there are none
     * @param heldBaseBatches when not null, the fetch keeps the rows it cannot emit (base rows and
     *     the column-group rows in {@code columnGroupStitcher}), and {@code batches} must be this
     *     object
     */
    CompletedFetch(
            TableBucket tableBucket,
            TablePath tablePath,
            ApiError error,
            int sizeInBytes,
            long highWatermark,
            Iterator<LogRecordBatch> batches,
            LogRecordReadContext readContext,
            LogScannerStatus logScannerStatus,
            boolean isCheckCrcs,
            long fetchOffset,
            long filteredEndOffset,
            @Nullable ColumnGroupStitcher columnGroupStitcher,
            @Nullable RetainedRows carriedOver,
            @Nullable HeldBatches heldBaseBatches) {
        checkArgument(
                heldBaseBatches == null || heldBaseBatches == batches,
                "the held base batches must be the batches the fetch reads");
        checkArgument(
                heldBaseBatches == null || columnGroupStitcher != null,
                "rows are only held with column groups projected");
        this.columnGroupStitcher = columnGroupStitcher;
        this.heldBaseBatches = heldBaseBatches;
        this.tableBucket = tableBucket;
        this.tablePath = tablePath;
        this.error = error;
        this.sizeInBytes = sizeInBytes;
        this.highWatermark = highWatermark;
        this.batches = batches;
        this.readContext = readContext;
        this.isCheckCrcs = isCheckCrcs;
        this.logScannerStatus = logScannerStatus;
        this.fetchOffset = fetchOffset;
        checkArgument(
                filteredEndOffset == NO_FILTERED_END_OFFSET || filteredEndOffset >= fetchOffset,
                "filteredEndOffset (%s) must be %s (NO_FILTERED_END_OFFSET) or >= fetchOffset (%s) for bucket %s.",
                filteredEndOffset,
                NO_FILTERED_END_OFFSET,
                fetchOffset,
                tableBucket);
        this.filteredEndOffset = filteredEndOffset;
        this.nextFetchOffset = fetchOffset;
        if (carriedOver != null && carriedOver.pendingRecord() != null) {
            // last, so that a failed construction leaves the carried-over rows with the caller
            this.pendingRecord = carriedOver.pendingRecord();
            this.currentBatch = carriedOver.currentBatch();
            this.currentBatchSchemaId = carriedOver.currentBatchSchemaId();
            this.records = carriedOver.takeRecords();
        }
    }

    // TODO: optimize this to avoid deep copying the record.
    //  refactor #fetchRecords to return an iterator which lazily deserialize
    //  from underlying record stream and arrow buffer.
    ScanRecord toScanRecord(LogRecord record) {
        long tableId = tableBucket.getTableId();
        int schemaId = currentBatchSchemaId;
        InternalRow.FieldGetter[] selectedFieldGetters =
                readContext.getSelectedFieldGetters(schemaId);

        final InternalRow newRow;
        if (columnGroupStitcher != null) {
            // FIP-45: splice the column-group values onto the base row by offset
            newRow = columnGroupStitcher.stitch(record, selectedFieldGetters);
        } else {
            GenericRow row = new GenericRow(selectedFieldGetters.length);
            InternalRow internalRow = record.getRow();
            for (int i = 0; i < selectedFieldGetters.length; i++) {
                row.setField(i, selectedFieldGetters[i].getFieldOrNull(internalRow));
            }
            newRow = row;
        }

        return new ScanRecord(
                tableId,
                schemaId,
                record.logOffset(),
                record.timestamp(),
                record.getChangeType(),
                newRow,
                getRecordSizeInBytes(record));
    }

    /**
     * Returns an approximate size in bytes for the given record, used for metrics and flow control.
     *
     * <p>For {@link IndexedLogRecord} and {@link CompactedLogRecord}, the size is read directly
     * from the record's serialized framing (includes length header and attributes overhead). For
     * other record types (e.g., arrow-format or projection-pushdown records backed by {@link
     * org.apache.fluss.record.GenericRecord}), per-record size is unavailable, so the batch-level
     * average ({@link LogRecordBatch#sizeInBytes()} / record count) is used as a fallback. Returns
     * {@code -1} if no estimate is available.
     */
    private int getRecordSizeInBytes(LogRecord record) {
        if (record instanceof IndexedLogRecord) {
            return ((IndexedLogRecord) record).getSizeInBytes();
        } else if (record instanceof CompactedLogRecord) {
            return ((CompactedLogRecord) record).getSizeInBytes();
        }
        // For GenericRecord (arrow/projected), use batch-level average
        if (currentBatch != null && currentBatch.getRecordCount() > 0) {
            return currentBatch.sizeInBytes() / currentBatch.getRecordCount();
        }
        return ScanRecord.UNKNOWN_SIZE_IN_BYTES;
    }

    boolean isConsumed() {
        return isConsumed;
    }

    boolean isInitialized() {
        return initialized;
    }

    long fetchOffset() {
        return fetchOffset;
    }

    long nextFetchOffset() {
        return nextFetchOffset;
    }

    void setInitialized() {
        this.initialized = true;
    }

    /** Records the node that answered this fetch. */
    void setSourceNode(int sourceNode) {
        this.sourceNode = sourceNode;
    }

    /**
     * FIP-45: this fetch ends at {@link #nextFetchOffset} with rows of some stream left over: base
     * rows from {@code record} on (it carried column-group rows for fewer offsets), or, with {@code
     * record} null, column-group rows beyond the last base row. Keeps them for the next fetch of
     * the bucket, if this fetch supports that. They are moved out of the response buffer, which is
     * released with this fetch.
     */
    private void retainRows(@Nullable LogRecord record) {
        if (heldBaseBatches == null || columnGroupStitcher == null) {
            return;
        }
        if (record != null && record.logOffset() < heldBaseBatches.lastRunStart()) {
            // Base batches behind a gap follow (a record batch filter dropped rows in
            // between): "every base row up to the end" could not be said of them. The server
            // sends base batches only as far as the group rows reach, so this is not expected;
            // the rows are fetched again.
            record = null;
        }
        boolean holdsGroupRows = columnGroupStitcher.retain(nextFetchOffset);
        if (record == null && !holdsGroupRows) {
            return;
        }
        LogRecord pending = null;
        CloseableIterator<LogRecord> remaining = null;
        LogRecordBatch batch = null;
        HeldBatches held = null;
        if (record != null) {
            held = heldBaseBatches;
            pending = record;
            remaining = records;
            batch = currentBatch;
            // an open batch that was decoded into memory of the read context goes on as it is
            HeldBatches.Detached replacement =
                    held.detach(true, remaining instanceof BufferIndependentRecords);
            if (replacement != null && !replacement.reopen) {
                batch = replacement.batch;
            } else if (replacement != null) {
                // the batch moved into memory of its own: open it there, at the same record
                if (remaining != null) {
                    remaining.close();
                }
                batch = replacement.batch;
                remaining = batch.records(readContext);
                pending = null;
                while (pending == null && remaining.hasNext()) {
                    LogRecord next = remaining.next();
                    if (next.logOffset() >= record.logOffset()) {
                        pending = next;
                    }
                }
                checkArgument(
                        pending != null && pending.logOffset() == record.logOffset(),
                        "Lost the record at offset %s of bucket %s while keeping it.",
                        record.logOffset(),
                        tableBucket);
            }
            // ownership of the open batch and of the batches moves: drain() must not touch them
            records = null;
            heldBaseBatches = null;
        }
        ColumnGroupStitcher stitcher = columnGroupStitcher;
        columnGroupStitcher = null;
        logScannerStatus.retainRows(
                tableBucket,
                new RetainedRows(
                        nextFetchOffset,
                        sourceNode,
                        pending,
                        remaining,
                        batch,
                        currentBatchSchemaId,
                        held,
                        stitcher));
    }

    /**
     * Draining a {@link CompletedFetch} will signal that the data has been consumed and the
     * underlying resources are closed. This is somewhat analogous to {@link Closeable#close()
     * closing}, though no error will result if a caller invokes {@link #fetchRecords(int)}; an
     * empty {@link List list} will be returned instead.
     */
    void drain() {
        if (!isConsumed) {
            maybeCloseRecordStream();
            if (columnGroupStitcher != null) {
                columnGroupStitcher.close();
            }
            if (heldBaseBatches != null) {
                // base batches that were not handed on to the next fetch
                heldBaseBatches.clear();
                heldBaseBatches = null;
            }
            cachedRecordException = null;
            isConsumed = true;

            // we move the bucket to the end if we received some bytes.
            if (recordsRead > 0) {
                logScannerStatus.moveBucketToEnd(tableBucket);
            }
        }
    }

    /**
     * The {@link LogRecordBatch batch} of {@link LogRecord records} is converted to a {@link List
     * list} of {@link ScanRecord scan records} and returned.
     *
     * @param maxRecords The number of records to return; the number returned may be {@code 0 <=
     *     maxRecords}
     * @return {@link ScanRecord scan records}
     */
    public List<ScanRecord> fetchRecords(int maxRecords) {
        if (corruptLastRecord) {
            throw new FetchException(
                    "Received exception when fetching the next record from "
                            + tableBucket
                            + ". If needed, please back to past the record to continue scanning.",
                    cachedRecordException);
        }

        if (isConsumed) {
            return Collections.emptyList();
        }

        List<ScanRecord> scanRecords = new ArrayList<>();
        try {
            for (int i = 0; i < maxRecords; i++) {
                fetchRecord(scanRecords);
                if (lastRecord == null) {
                    break;
                }
            }

            // Guarantee that UPDATE_BEFORE (-U) and UPDATE_AFTER (+U) are never split
            // across two consecutive poll batches. If the last fetched record is an
            // UPDATE_BEFORE, fetch one more record so the matching UPDATE_AFTER is
            // included in the same batch. This prevents downstream converters (e.g.,
            // BinlogRowConverter) from seeing an orphaned -U when records from multiple
            // buckets are interleaved across polls.
            if (lastRecord != null && lastRecord.getChangeType() == ChangeType.UPDATE_BEFORE) {
                fetchRecord(scanRecords);
            }
        } catch (Exception e) {
            cachedRecordException = e;
            if (scanRecords.isEmpty()) {
                throw new FetchException(
                        "Received exception when fetching the next record from "
                                + tableBucket
                                + ". If needed, please back to past the record to continue scanning.",
                        e);
            }
        }

        return scanRecords;
    }

    private void fetchRecord(List<ScanRecord> scanRecords) throws Exception {
        // Only move to next record if there was no exception in the last fetch.
        if (cachedRecordException == null) {
            corruptLastRecord = true;
            lastRecord = nextFetchedRecord();
            corruptLastRecord = false;
        }

        if (lastRecord == null) {
            return;
        }

        ScanRecord record = toScanRecord(lastRecord);
        scanRecords.add(record);
        recordsRead++;
        // Per-record offset is a best-effort value; the authoritative offset
        // comes from the batch's nextLogOffset once the batch is fully consumed.
        nextFetchOffset = lastRecord.logOffset() + 1;
        cachedRecordException = null;
    }

    /**
     * The {@link LogRecordBatch batches} are loaded as {@link ArrowBatchData Arrow batches} and
     * returned.
     *
     * @param maxRecords A soft upper bound on the number of records to return. Because batches are
     *     returned whole (never split), the actual number of records may exceed this value. At
     *     least one batch is always returned if available, even if it alone exceeds the limit.
     * @return {@link ArrowBatchData Arrow batches}
     */
    List<ArrowBatchData> fetchArrowBatches(int maxRecords) {
        if (cachedRecordException != null) {
            throw new FetchException(
                    "Received exception when fetching the next Arrow batch from "
                            + tableBucket
                            + ". If needed, please back past the batch to continue scanning.",
                    cachedRecordException);
        }

        if (isConsumed) {
            return Collections.emptyList();
        }
        if (columnGroupStitcher != null) {
            throw new UnsupportedOperationException(
                    "Arrow batch polling is not supported for projections touching column groups.");
        }

        List<ArrowBatchData> arrowBatches = new ArrayList<>();
        int recordsFetched = 0;
        try {
            while (recordsFetched < maxRecords || arrowBatches.isEmpty()) {
                LogRecordBatch batch = nextFetchedBatch();
                if (batch == null) {
                    break;
                }

                ArrowBatchData arrowBatchData = batch.loadArrowBatch(readContext);
                if (arrowBatchData.getRecordCount() == 0) {
                    arrowBatchData.close();
                    continue;
                }

                // Skip records that are before nextFetchOffset, analogous to the
                // record-level filtering in nextFetchedRecord() for the row-based path.
                long batchBaseOffset = arrowBatchData.getBaseLogOffset();
                if (batchBaseOffset < nextFetchOffset) {
                    int skipRows = (int) (nextFetchOffset - batchBaseOffset);
                    if (skipRows >= arrowBatchData.getRecordCount()) {
                        arrowBatchData.close();
                        continue;
                    }
                    arrowBatchData = arrowBatchData.sliceAndTransferOwnership(skipRows);
                }

                arrowBatches.add(arrowBatchData);
                recordsRead += arrowBatchData.getRecordCount();
                recordsFetched += arrowBatchData.getRecordCount();
                nextFetchOffset = batch.nextLogOffset();
            }
        } catch (Exception e) {
            // Deliver partial results when possible, mirroring fetchRecords() semantics.
            // The batch iterator is single-pass (batches.next()), so already-consumed
            // batches cannot be re-read. Rolling back nextFetchOffset would leave it
            // pointing at batches the iterator has already passed, causing a different
            // kind of inconsistency. Delivering partial results keeps offsets, recordsRead,
            // and the iterator position all in sync.
            cachedRecordException = e;
            if (arrowBatches.isEmpty()) {
                throw new FetchException(
                        "Received exception when fetching the next Arrow batch from "
                                + tableBucket
                                + ". If needed, please back past the batch to continue scanning.",
                        e);
            }
        }

        return arrowBatches;
    }

    private LogRecord nextFetchedRecord() throws Exception {
        while (true) {
            LogRecord record;
            if (pendingRecord != null) {
                record = pendingRecord;
                pendingRecord = null;
            } else if (records == null || !records.hasNext()) {
                LogRecordBatch batch = nextFetchedBatch();
                if (batch == null) {
                    return null;
                }
                currentBatchSchemaId = batch.schemaId();
                records = batch.records(readContext);
                continue;
            } else {
                record = records.next();
            }
            // skip any records out of range.
            if (record.logOffset() >= nextFetchOffset) {
                if (columnGroupStitcher != null
                        && !columnGroupStitcher.prepare(record.logOffset())) {
                    // FIP-45: the fetch carried column-group rows for fewer offsets than base
                    // rows. Stop here and fetch again from this offset; the base rows from here
                    // on are kept so that they are not shipped and decoded again.
                    if (record.logOffset() > nextFetchOffset
                            && record.logOffset() >= columnGroupStitcher.responseWatermark()) {
                        // The response leaves out base rows (a record batch filter dropped
                        // them) and goes on at or beyond a watermark of a column group. A
                        // response covers a range below every such watermark, and only base
                        // rows of that range were looked at by the filter: moving on to
                        // this record would skip rows nobody looked at. Fail instead.
                        throw new IllegalStateException(
                                String.format(
                                        "The fetch of bucket %s at offset %s returned a base "
                                                + "record at offset %s, behind a gap and not "
                                                + "below the column group watermark %s of the "
                                                + "same response.",
                                        tableBucket,
                                        nextFetchOffset,
                                        record.logOffset(),
                                        columnGroupStitcher.responseWatermark()));
                    }
                    nextFetchOffset = record.logOffset();
                    retainRows(record);
                    drain();
                    return null;
                }
                return record;
            }
        }
    }

    private LogRecordBatch nextFetchedBatch() {
        maybeCloseRecordStream();
        if (!batches.hasNext()) {
            finishFetchedBatches();
            return null;
        }

        currentBatch = batches.next();
        // TODO get last epoch.
        maybeEnsureValid(currentBatch);
        return currentBatch;
    }

    private void finishFetchedBatches() {
        // In batch, we preserve the last offset in a batch. By using the next offset
        // computed from the last offset in the batch, we ensure that the offset of the
        // next fetch will point to the next batch, which avoids unnecessary re-fetching
        // of the same batch (in the worst case, the scanner could get stuck fetching
        // the same batch repeatedly).
        // When filteredEndOffset is set, use the max of the batch-derived offset and
        // filteredEndOffset to skip already-scanned-and-filtered trailing batches.
        if (currentBatch != null) {
            nextFetchOffset = Math.max(currentBatch.nextLogOffset(), filteredEndOffset);
        } else if (filteredEndOffset != NO_FILTERED_END_OFFSET) {
            nextFetchOffset = filteredEndOffset;
        }
        // FIP-45: the base rows are used up; column-group rows beyond them are kept
        retainRows(null);
        drain();
    }

    private void maybeEnsureValid(LogRecordBatch batch) {
        if (isCheckCrcs) {
            if (readContext.isProjectionPushDowned()) {
                LOG.debug("Skipping CRC check for column projected log record batch.");
                return;
            }
            try {
                batch.ensureValid();
            } catch (CorruptRecordException e) {
                throw new FetchException(
                        "Record batch for bucket "
                                + tableBucket
                                + " at offset "
                                + batch.baseLogOffset()
                                + " is invalid, cause: "
                                + e.getMessage());
            }
        }
    }

    private void maybeCloseRecordStream() {
        if (records != null) {
            // release underlying resources
            records.close();
            records = null;
        }
    }
}
