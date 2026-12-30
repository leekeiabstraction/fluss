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

package org.apache.fluss.server.log;

import org.apache.fluss.annotation.Internal;
import org.apache.fluss.metadata.Schema;
import org.apache.fluss.predicate.Predicate;
import org.apache.fluss.predicate.PredicateBuilder;
import org.apache.fluss.record.BytesViewLogRecords;
import org.apache.fluss.record.FileLogProjection;
import org.apache.fluss.record.LogRecordBatch;
import org.apache.fluss.record.LogRecords;
import org.apache.fluss.record.MemoryLogRecords;
import org.apache.fluss.record.bytesview.MultiBytesView;
import org.apache.fluss.rpc.entity.ColumnGroupFetchResult;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.annotation.Nullable;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/**
 * The column-group side of a log fetch (FIP-45): which offset range a response for a bucket covers
 * when the projection touches column groups, and the group records that go with it.
 *
 * <p>A response for a bucket covers one common offset range. The base records and the records of
 * every touched group are each bounded by the bucket's fetch size, and a reader can only use the
 * rows that all of them cover. So the end of the range is the smallest offset that any of them
 * reaches within its budget, and no stream ships batches that lie wholly at or beyond it. Batches
 * are never split, so a stream may still end with a batch that runs past the range end.
 */
@Internal
public final class ColumnGroupReads {

    private static final Logger LOG = LoggerFactory.getLogger(ColumnGroupReads.class);

    private ColumnGroupReads() {}

    /**
     * The rows of the touched column groups that go with a remote base segment (mixed sourcing):
     * from {@code fetchOffset} up to the smallest committed enrichment watermark, every group
     * ending at the same offset (the smallest any of them reaches within {@code maxBytes}). Empty
     * records for every group when the reader is at the watermark.
     */
    public static Map<String, ColumnGroupFetchResult> readForRemoteBase(
            LogTablet logTablet, List<String> touchedGroups, long fetchOffset, int maxBytes)
            throws IOException {
        ClientRange range = clientRange(logTablet, touchedGroups, fetchOffset, maxBytes);
        Map<String, ColumnGroupFetchResult> groupResults = new HashMap<>();
        long lastOffset = range.endOffset - 1;
        for (String group : touchedGroups) {
            LogRecords groupRecords = MemoryLogRecords.EMPTY;
            ColumnGroupLog columnGroupLog = logTablet.getColumnGroupLog(group);
            if (lastOffset >= fetchOffset && columnGroupLog != null) {
                ColumnGroupLog.ReadResult plannedResult = range.planned.get(group);
                groupRecords =
                        plannedResult != null && plannedResult.getNextOffset() == lastOffset + 1
                                ? plannedResult.getRecords()
                                : readBelow(
                                                columnGroupLog,
                                                fetchOffset,
                                                lastOffset,
                                                logTablet.getColumnGroupHighWatermark(group),
                                                maxBytes)
                                        .getRecords();
            }
            groupResults.put(
                    group,
                    new ColumnGroupFetchResult(
                            group, logTablet.getColumnGroupHighWatermark(group), groupRecords));
        }
        return groupResults;
    }

    /**
     * The offset range of a client fetch that touches column groups, starting at {@code
     * readOffset}, for a reader that holds nothing.
     */
    public static ClientRange clientRange(
            LogTablet logTablet, List<String> touchedGroups, long readOffset, int maxBytes)
            throws IOException {
        return clientRange(
                logTablet, touchedGroups, readOffset, maxBytes, -1L, Collections.emptyMap());
    }

    /**
     * The offset range of a client fetch that touches column groups, starting at {@code readOffset}
     * (the next row the reader emits), for a reader that may already hold rows of some of the
     * streams from earlier responses: the base rows {@code [readOffset, baseHeldEndOffset)} (-1
     * when it holds none) and, per column group, the rows {@code [readOffset, held end)}.
     *
     * <p>Every stream (the base log and each touched group) is read from where the reader's rows of
     * that stream end, so that a batch the reader could not finish, because another stream ran out
     * first, is not shipped again. The range ends at the smallest offset that any stream reaches
     * with what the reader holds and what the response can carry.
     *
     * <p>What the reader says it holds is only used when it is plausible: the read offset is not
     * below the log storage start offset, the held end lies beyond the read offset and not beyond
     * what the stream has committed, and at least one stream is not held (a reader emits rows until
     * some stream runs out, so it never holds rows of all of them). Otherwise it is ignored and the
     * stream is read from the read offset, which at worst sends rows again.
     */
    public static ClientRange clientRange(
            LogTablet logTablet,
            List<String> touchedGroups,
            long readOffset,
            int maxBytes,
            long baseHeldEndOffset,
            Map<String, Long> groupHeldEndOffsets)
            throws IOException {
        // the ceiling: nothing at or beyond the smallest committed enrichment watermark
        long ceiling = ceilingOf(logTablet, touchedGroups);
        // where each stream is read from
        Map<String, Long> groupStarts = new HashMap<>();
        long baseStart =
                streamStarts(
                        logTablet,
                        touchedGroups,
                        readOffset,
                        baseHeldEndOffset,
                        groupHeldEndOffsets,
                        groupStarts);

        Map<String, ColumnGroupLog.ReadResult> planned = new HashMap<>();
        long endOffset = ceiling;
        if (readOffset < ceiling) {
            for (String group : touchedGroups) {
                long start = groupStarts.getOrDefault(group, readOffset);
                ColumnGroupLog columnGroupLog = logTablet.getColumnGroupLog(group);
                if (columnGroupLog == null) {
                    // nothing to stitch below the ceiling (it lies below the log storage start)
                    endOffset = readOffset;
                    continue;
                }
                if (start >= ceiling) {
                    // the reader holds this group up to the ceiling or beyond
                    continue;
                }
                ColumnGroupLog.ReadResult result =
                        readBelow(
                                columnGroupLog,
                                start,
                                ceiling - 1,
                                logTablet.getColumnGroupHighWatermark(group),
                                maxBytes);
                planned.put(group, result);
                // with nothing new to send the reader still reaches as far as it holds rows
                endOffset = Math.min(endOffset, Math.max(start, result.getNextOffset()));
            }
        }
        return new ClientRange(
                touchedGroups, readOffset, endOffset, maxBytes, planned, baseStart, groupStarts);
    }

    /** The smallest committed enrichment watermark of the touched groups, as readers see it. */
    private static long ceilingOf(LogTablet logTablet, List<String> touchedGroups) {
        long ceiling = Long.MAX_VALUE;
        for (String group : touchedGroups) {
            ceiling = Math.min(ceiling, logTablet.getColumnGroupHighWatermark(group));
        }
        return ceiling;
    }

    /**
     * Where each stream is read from, given what the reader says it holds and whether that is
     * plausible (see {@link #clientRange}).
     *
     * @param groupStarts filled with, per group whose held rows are honoured, the end of them
     * @return the end of the held base rows if they are honoured, -1 otherwise
     */
    private static long streamStarts(
            LogTablet logTablet,
            List<String> touchedGroups,
            long readOffset,
            long baseHeldEndOffset,
            Map<String, Long> groupHeldEndOffsets,
            Map<String, Long> groupStarts) {
        boolean heldUsable = readOffset >= logTablet.logStartOffsetExcludingLake();
        long baseStart = heldUsable && baseHeldEndOffset > readOffset ? baseHeldEndOffset : -1L;
        boolean everyStreamHeld = baseStart >= 0;
        for (String group : touchedGroups) {
            Long heldEnd = heldUsable ? groupHeldEndOffsets.get(group) : null;
            ColumnGroupLog columnGroupLog = logTablet.getColumnGroupLog(group);
            if (heldEnd != null
                    && heldEnd > readOffset
                    && columnGroupLog != null
                    && heldEnd <= columnGroupLog.logEndOffset()
                    && heldEnd <= logTablet.getColumnGroupHighWatermark(group)) {
                groupStarts.put(group, heldEnd);
            } else {
                everyStreamHeld = false;
            }
        }
        if (everyStreamHeld) {
            groupStarts.clear();
            return -1L;
        }
        return baseStart;
    }

    /** Reads base records from an offset, below an exclusive upper bound. */
    public interface BaseReader {
        /** Reads from {@code readOffset}; no batch that starts at or beyond the bound. */
        FetchDataInfo read(long readOffset, long upperBoundOffset) throws IOException;
    }

    /** What {@link #readFiltered} read: the base records and the records of every touched group. */
    public static final class FilteredRead {
        private final FetchDataInfo baseData;
        private final Map<String, ColumnGroupFetchResult> groupResults;

        private FilteredRead(
                FetchDataInfo baseData, Map<String, ColumnGroupFetchResult> groupResults) {
            this.baseData = baseData;
            this.groupResults = groupResults;
        }

        /** The base records, and the filtered end offset if there is one. */
        public FetchDataInfo baseData() {
            return baseData;
        }

        /** The records of every touched group (possibly none) and its watermark. */
        public Map<String, ColumnGroupFetchResult> groupResults() {
            return groupResults;
        }
    }

    /**
     * A client fetch that touches column groups and has a record batch filter. The base log is read
     * first, with the filter, up to the ceiling of the touched groups: where the filter drops base
     * batches nothing has to be stitched, so nothing of a group is read or sent for those offsets,
     * and a run of dropped batches is crossed by the filtered scan of the base log alone. Of each
     * group only the batches are sent that have a row of a base batch that passed the filter, or of
     * the base rows the reader holds.
     *
     * <p>If a group cannot supply, within its byte budget, the rows for everything the base read
     * returned, the base log is read again up to the first offset that lacks a group row: a base
     * batch is only sent if every row of it below that offset comes with its group rows, so what a
     * reader is left holding of the base log is the rest of one batch, as without a filter. What
     * the reader says it holds is treated as in {@link #clientRange}.
     */
    public static FilteredRead readFiltered(
            LogTablet logTablet,
            FetchParams fetchParams,
            long readOffset,
            long baseHeldEndOffset,
            FilterContext filterContext)
            throws IOException {
        return readFiltered(
                logTablet,
                fetchParams.currentColumnGroups(),
                readOffset,
                fetchParams.maxFetchBytes(),
                baseHeldEndOffset,
                fetchParams.currentColumnGroupHeldEndOffsets(),
                (offset, bound) ->
                        logTablet.readWithUpperBound(
                                offset,
                                fetchParams.maxFetchBytes(),
                                fetchParams.isolation(),
                                fetchParams.minOneMessage(),
                                fetchParams.projection(),
                                filterContext,
                                bound));
    }

    /** See {@link #readFiltered(LogTablet, FetchParams, long, long, FilterContext)}. */
    static FilteredRead readFiltered(
            LogTablet logTablet,
            List<String> touchedGroups,
            long readOffset,
            int maxBytes,
            long baseHeldEndOffset,
            Map<String, Long> groupHeldEndOffsets,
            BaseReader baseReader)
            throws IOException {
        long ceiling = ceilingOf(logTablet, touchedGroups);
        Map<String, Long> groupStarts = new HashMap<>();
        long baseStart =
                streamStarts(
                        logTablet,
                        touchedGroups,
                        readOffset,
                        baseHeldEndOffset,
                        groupHeldEndOffsets,
                        groupStarts);
        long end = ceiling;
        for (String group : touchedGroups) {
            if (logTablet.getColumnGroupLog(group) == null) {
                // nothing to stitch (the ceiling lies below the log storage start)
                end = readOffset;
            }
        }
        FetchDataInfo baseData = null;
        Map<String, ColumnGroupFetchResult> groupResults = null;
        // at most twice: the second time up to where the groups reached the first time
        for (int pass = 0; pass < 2; pass++) {
            long baseReadOffset = baseStart >= 0 ? baseStart : readOffset;
            if (baseStart >= 0 && baseReadOffset >= end) {
                // group rows for base rows the reader holds: no base records at all
                baseData = new FetchDataInfo(MemoryLogRecords.EMPTY);
            } else {
                // at or beyond the ceiling this answers empty (or out of range) at the offset
                baseData = baseReader.read(baseReadOffset, Math.max(end, 0L));
            }
            List<long[]> needed = neededOffsets(readOffset, baseStart, baseData, end);
            long lastNeeded = needed.isEmpty() ? -1L : needed.get(needed.size() - 1)[1];
            long reached = Long.MAX_VALUE;
            groupResults = new HashMap<>();
            for (String group : touchedGroups) {
                LogRecords groupRecords = MemoryLogRecords.EMPTY;
                long start = groupStarts.getOrDefault(group, readOffset);
                ColumnGroupLog columnGroupLog = logTablet.getColumnGroupLog(group);
                if (columnGroupLog != null && lastNeeded >= start) {
                    ColumnGroupLog.ReadResult result =
                            readNeeded(
                                    columnGroupLog,
                                    start,
                                    needed,
                                    logTablet.getColumnGroupHighWatermark(group),
                                    maxBytes);
                    groupRecords = result.getRecords();
                    if (result.getNextOffset() <= lastNeeded) {
                        reached = Math.min(reached, firstAtOrAfter(needed, result.getNextOffset()));
                    }
                }
                groupResults.put(
                        group,
                        new ColumnGroupFetchResult(
                                group, logTablet.getColumnGroupHighWatermark(group), groupRecords));
            }
            if (reached == Long.MAX_VALUE) {
                break;
            }
            end = reached;
        }
        return new FilteredRead(baseData, groupResults);
    }

    /**
     * The offsets below {@code end} a reader needs column-group rows for: the base rows it holds
     * and the base batches of {@code baseData}. Ascending ranges of first and last offset.
     */
    private static List<long[]> neededOffsets(
            long readOffset, long baseStart, FetchDataInfo baseData, long end) {
        List<long[]> needed = new ArrayList<>();
        if (baseStart > readOffset && end > readOffset) {
            needed.add(new long[] {readOffset, Math.min(baseStart, end) - 1});
        }
        List<long[]> included = baseData.getIncludedOffsetRanges();
        if (included == null && baseData.getRecords().sizeInBytes() > 0) {
            // not recorded by the read: take the batches as following one another
            long first = Long.MAX_VALUE;
            long last = -1L;
            for (LogRecordBatch batch : baseData.getRecords().batches()) {
                first = Math.min(first, batch.baseLogOffset());
                last = batch.lastLogOffset();
            }
            included = Collections.singletonList(new long[] {first, last});
        }
        if (included != null) {
            for (long[] range : included) {
                long from = Math.max(range[0], readOffset);
                long to = Math.min(range[1], end - 1);
                if (from > to) {
                    continue;
                }
                long[] last = needed.isEmpty() ? null : needed.get(needed.size() - 1);
                if (last != null && from <= last[1] + 1) {
                    last[1] = Math.max(last[1], to);
                } else {
                    needed.add(new long[] {from, to});
                }
            }
        }
        return needed;
    }

    /** The first offset of {@code ranges} at or after {@code offset}; they reach beyond it. */
    private static long firstAtOrAfter(List<long[]> ranges, long offset) {
        for (long[] range : ranges) {
            if (range[1] >= offset) {
                return Math.max(range[0], offset);
            }
        }
        return offset;
    }

    /**
     * Reads, from {@code startOffset} on, the batches of a column group that hold a row of one of
     * the {@code needed} offset ranges, in order and each once, within {@code maxBytes} (at least
     * one batch) and never a batch with a row at or beyond {@code ceiling} (see {@link
     * #readBelow}). Batches that lie between the ranges are left out.
     *
     * @return the records, and the offset up to which every needed row from {@code startOffset} on
     *     is in them
     */
    static ColumnGroupLog.ReadResult readNeeded(
            ColumnGroupLog columnGroupLog,
            long startOffset,
            List<long[]> needed,
            long ceiling,
            int maxBytes)
            throws IOException {
        MultiBytesView.Builder builder = null;
        int budget = maxBytes;
        long cursor = startOffset;
        for (long[] range : needed) {
            if (range[1] < cursor) {
                continue;
            }
            if (builder != null && budget <= 0) {
                break;
            }
            long from = Math.max(range[0], cursor);
            ColumnGroupLog.ReadResult piece =
                    readBelow(columnGroupLog, from, range[1], ceiling, budget);
            LogRecords records = piece.getRecords();
            if (!(records instanceof BytesViewLogRecords) || records.sizeInBytes() == 0) {
                // the group has no batch for it that may be sent
                break;
            }
            if (builder == null) {
                builder = MultiBytesView.builder();
            }
            builder.addBytes(((BytesViewLogRecords) records).getBytesView());
            budget -= records.sizeInBytes();
            cursor = piece.getNextOffset();
            if (cursor <= range[1]) {
                // out of budget in the middle of the range
                break;
            }
        }
        return builder == null
                ? ColumnGroupLog.ReadResult.of(MemoryLogRecords.EMPTY, startOffset)
                : ColumnGroupLog.ReadResult.of(new BytesViewLogRecords(builder.build()), cursor);
    }

    /**
     * Reads the batches of a column group covering {@code [startOffset, endOffsetInclusive]} for a
     * reader, never returning a batch with a row at or beyond {@code ceiling}: this group's own
     * committed enrichment watermark as exposed to readers (not the smallest one of the touched
     * groups; a batch may well run past the rows another group can supply, the reader stops where
     * the shortest group ends). The reader does not clamp to the watermark: it emits every row it
     * is sent, so a batch that straddles the watermark must not be sent. The watermark is expected
     * to fall on a batch boundary (followers hold whole batches); if it ever does not, the read
     * stops before the straddling batch and the anomaly is logged.
     */
    static ColumnGroupLog.ReadResult readBelow(
            ColumnGroupLog columnGroupLog,
            long startOffset,
            long endOffsetInclusive,
            long ceiling,
            int maxBytes)
            throws IOException {
        ColumnGroupLog.ReadResult result =
                columnGroupLog.readRange(startOffset, endOffsetInclusive, maxBytes);
        if (result.getNextOffset() <= ceiling || result.getRecords().sizeInBytes() == 0) {
            return result;
        }
        long straddlingBatchStart = -1L;
        for (LogRecordBatch batch : result.getRecords().batches()) {
            straddlingBatchStart = batch.baseLogOffset();
        }
        // reads repeat (every check of a parked fetch does one): report the state once
        if (columnGroupLog.shouldReportStraddle(ceiling)) {
            LOG.warn(
                    "Column group '{}': the committed enrichment watermark {} is not on a batch "
                            + "boundary (a batch covers [{}, {})); not serving that batch to "
                            + "readers.",
                    columnGroupLog.getGroupName(),
                    ceiling,
                    straddlingBatchStart,
                    result.getNextOffset());
        }
        return columnGroupLog.readRange(startOffset, straddlingBatchStart - 1, maxBytes);
    }

    /**
     * Reads, for each column group a follower sent a cursor for, the group batches from the cursor
     * to the group's log end offset (bounded by the bucket's fetch size, at least one batch). Every
     * declared group gets an entry even when there is nothing to ship, so that the follower learns
     * the group's high watermark, log start offset and log end offset.
     */
    public static Map<String, ColumnGroupFetchResult> readForFollower(
            LogTablet logTablet, Map<String, Long> cursors, Schema schema, int maxBytes)
            throws IOException {
        if (cursors.isEmpty()) {
            return Collections.emptyMap();
        }
        Map<String, ColumnGroupFetchResult> groupResults = new HashMap<>();
        for (Map.Entry<String, Long> cursor : cursors.entrySet()) {
            String group = cursor.getKey();
            if (!schema.getColumnGroups().containsKey(group)) {
                continue;
            }
            ColumnGroupLog columnGroupLog = logTablet.getColumnGroupLog(group);
            if (columnGroupLog == null) {
                groupResults.put(
                        group,
                        new ColumnGroupFetchResult(group, 0L, MemoryLogRecords.EMPTY, 0L, 0L));
                continue;
            }
            // capture the watermark before the end offset: the shipped watermark must never
            // be ahead of what the same response lets the follower hold
            long groupHighWatermark = columnGroupLog.highWatermark();
            long groupLogEndOffset = columnGroupLog.logEndOffset();
            long fetchOffset = cursor.getValue();
            LogRecords groupRecords =
                    fetchOffset >= groupLogEndOffset
                            ? MemoryLogRecords.EMPTY
                            : columnGroupLog.read(fetchOffset, groupLogEndOffset - 1, maxBytes);
            groupResults.put(
                    group,
                    new ColumnGroupFetchResult(
                            group,
                            groupHighWatermark,
                            groupRecords,
                            columnGroupLog.logStartOffset(),
                            groupLogEndOffset));
        }
        return groupResults;
    }

    /**
     * Moves a record batch filter that is written against the whole row of {@code schema} onto the
     * base row: the base batches, and the statistics a filter is evaluated on, only have the
     * columns of the default group.
     *
     * @return the filter for base batches, or null when it uses a column of a column group. Such a
     *     filter cannot be decided from base batches, and nothing is filtered.
     */
    @Nullable
    public static Predicate toBasePredicate(Predicate predicate, Schema schema) {
        int[] toBaseIndex = new int[schema.getRowType().getFieldCount()];
        Arrays.fill(toBaseIndex, -1);
        int[] baseColumns = schema.getDefaultGroupColumnIndices();
        for (int i = 0; i < baseColumns.length; i++) {
            toBaseIndex[baseColumns[i]] = i;
        }
        return PredicateBuilder.transformFieldMapping(predicate, toBaseIndex).orElse(null);
    }

    /** The last base offset contained in a read result, or -1 when it holds no records. */
    static long lastOffsetOf(FetchDataInfo fetchDataInfo, @Nullable FileLogProjection projection) {
        LogRecords records = fetchDataInfo.getRecords();
        if (records.sizeInBytes() == 0) {
            return -1L;
        }
        if (projection != null) {
            // the projection walked the batch headers already
            return projection.lastProjectedOffset();
        }
        long last = -1L;
        for (LogRecordBatch batch : records.batches()) {
            last = batch.lastLogOffset();
        }
        return last;
    }

    /** The common offset range of one client fetch response for a bucket. */
    public static final class ClientRange {
        private final List<String> touchedGroups;
        private final long readOffset;
        private final long endOffset;
        private final int maxBytes;
        private final Map<String, ColumnGroupLog.ReadResult> planned;
        private final long baseHeldEndOffset;
        // per group the reader holds rows of: where its read starts
        private final Map<String, Long> groupStarts;

        private ClientRange(
                List<String> touchedGroups,
                long readOffset,
                long endOffset,
                int maxBytes,
                Map<String, ColumnGroupLog.ReadResult> planned,
                long baseHeldEndOffset,
                Map<String, Long> groupStarts) {
            this.groupStarts = groupStarts;
            this.touchedGroups = touchedGroups;
            this.readOffset = readOffset;
            this.endOffset = endOffset;
            this.maxBytes = maxBytes;
            this.planned = planned;
            this.baseHeldEndOffset = baseHeldEndOffset;
        }

        /** Where the base read starts: after the base rows the reader already holds. */
        public long baseReadOffset() {
            return baseHeldEndOffset < 0 ? readOffset : baseHeldEndOffset;
        }

        /**
         * Whether no base records are to be read at all: the reader holds base rows up to the end
         * of the range, the response carries column-group rows only.
         */
        public boolean coveredByHeldBaseRows() {
            return baseHeldEndOffset >= 0 && endOffset <= baseHeldEndOffset;
        }

        /**
         * The exclusive end of the range: the bound for the base read. At or below the read offset
         * when the reader is at the ceiling (nothing to return).
         */
        public long endOffset() {
            return endOffset;
        }

        /** Whether the reader's held rows of {@code group} are honoured: its read starts later. */
        public boolean startsAfterHeldRows(String group) {
            return groupStarts.containsKey(group);
        }

        /**
         * The records of every touched group for the base rows the reader will hold (those it held
         * already and those that were read), which may be fewer than planned when the base read ran
         * out of its own budget first. A group whose rows the reader holds up to there gets no
         * records.
         */
        public Map<String, ColumnGroupFetchResult> groupResults(
                LogTablet logTablet, FetchDataInfo baseData, @Nullable FileLogProjection projection)
                throws IOException {
            // the last base row the reader will hold: what it held already, or what is shipped now
            long lastBaseOffset =
                    Math.max(lastOffsetOf(baseData, projection), baseHeldEndOffset - 1);
            // the base read may end with a batch running past the range; group rows never do
            long lastOffset = Math.min(lastBaseOffset, endOffset - 1);
            Map<String, ColumnGroupFetchResult> groupResults = new HashMap<>();
            for (String group : touchedGroups) {
                LogRecords groupRecords = MemoryLogRecords.EMPTY;
                long start = groupStarts.getOrDefault(group, readOffset);
                if (lastOffset >= readOffset && lastOffset >= start) {
                    ColumnGroupLog.ReadResult plannedResult = planned.get(group);
                    if (plannedResult != null && plannedResult.getNextOffset() == lastOffset + 1) {
                        groupRecords = plannedResult.getRecords();
                    } else {
                        ColumnGroupLog columnGroupLog = logTablet.getColumnGroupLog(group);
                        if (columnGroupLog != null) {
                            groupRecords =
                                    readBelow(
                                                    columnGroupLog,
                                                    start,
                                                    lastOffset,
                                                    logTablet.getColumnGroupHighWatermark(group),
                                                    maxBytes)
                                            .getRecords();
                        }
                    }
                }
                groupResults.put(
                        group,
                        new ColumnGroupFetchResult(
                                group, logTablet.getColumnGroupHighWatermark(group), groupRecords));
            }
            return groupResults;
        }
    }
}
