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
import org.apache.fluss.config.ConfigOptions;
import org.apache.fluss.config.Configuration;
import org.apache.fluss.exception.FlussRuntimeException;
import org.apache.fluss.exception.InvalidColumnGroupOffsetException;
import org.apache.fluss.metadata.LogFormat;
import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.record.BytesViewLogRecords;
import org.apache.fluss.record.DefaultLogRecordBatch;
import org.apache.fluss.record.FileLogRecords;
import org.apache.fluss.record.LogRecordBatch;
import org.apache.fluss.record.LogRecords;
import org.apache.fluss.record.MemoryLogRecords;
import org.apache.fluss.record.bytesview.MultiBytesView;
import org.apache.fluss.utils.FileUtils;
import org.apache.fluss.utils.FlussPaths;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.annotation.Nullable;
import javax.annotation.concurrent.NotThreadSafe;

import java.io.Closeable;
import java.io.File;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.NoSuchFileException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.HashSet;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.atomic.AtomicLong;

/**
 * The shadow log of one column group of a log bucket (FIP-45).
 *
 * <p>A column group is stored as a chain of standard {@link LogSegment}s that live in their own
 * directory next to the base segments ({@code {tabletDir}/col-{group}/}). Every batch holds only
 * the group's columns and is addressed by the <em>base-log offsets</em> it fills: the batch base
 * offset is the source offset of its first row and rows are contiguous from there. This makes the
 * group's log end offset the <em>enrichment watermark</em> (the exclusive offset up to which the
 * group is filled) and the group's high watermark the <em>committed enrichment watermark</em>, so
 * the base log's offset index, recovery, truncation and zero-copy read machinery apply unchanged.
 *
 * <p>All mutating methods must be called while holding the owning {@link LogTablet}'s lock.
 */
@Internal
@NotThreadSafe
public final class ColumnGroupLog implements Closeable {

    private static final Logger LOG = LoggerFactory.getLogger(ColumnGroupLog.class);

    private final File groupDir;
    private final String groupName;
    private final Configuration conf;
    private final LogSegments segments;
    private final int maxSegmentFileSize;
    private final TableBucket tableBucket;

    /** Exclusive end offset of the filled range: the enrichment watermark of the group. */
    private volatile long logEndOffset;

    /** Committed enrichment watermark: filled range replicated to the ISR (min over ISR LEOs). */
    private volatile long highWatermark;

    /** The first offset the group log holds data for. */
    private volatile long logStartOffset;

    /**
     * Guards every change of the high watermark. Advancing it is the one mutation that does not
     * happen under the owning {@link LogTablet}'s lock (concurrent follower fetches advance it), so
     * it has its own lock to stay monotonic.
     */
    private final Object highWatermarkLock = new Object();

    /** The high watermark for which a batch straddling it was last reported, -1 for none. */
    private final AtomicLong straddleReportedAt = new AtomicLong(-1L);

    /**
     * Every row below this offset has been forced to disk. In memory only: unlike the base log
     * there is no checkpointed recovery point, so after an unclean shutdown all segments are
     * recovered.
     */
    private volatile long flushedOffset;

    /** Run when a segment rolls, to have the rolled segment flushed off the append path. */
    @Nullable private volatile Runnable rollListener;

    private ColumnGroupLog(
            File groupDir,
            String groupName,
            Configuration conf,
            LogSegments segments,
            TableBucket tableBucket,
            long logStartOffset,
            long logEndOffset) {
        this.groupDir = groupDir;
        this.groupName = groupName;
        this.conf = conf;
        this.segments = segments;
        this.tableBucket = tableBucket;
        this.maxSegmentFileSize = (int) conf.get(ConfigOptions.LOG_SEGMENT_FILE_SIZE).getBytes();
        this.logStartOffset = logStartOffset;
        this.logEndOffset = logEndOffset;
        this.highWatermark = 0L;
        // what was found on disk is either flushed (clean shutdown) or was just recovered
        this.flushedOffset = logEndOffset;
    }

    /** Sets what runs when a segment rolls; expected to schedule a {@link #flush()}. */
    /**
     * Whether a batch that straddles the high watermark {@code highWatermark} is to be reported
     * now: true once per value of the watermark, so that a state that lasts is logged once and not
     * with every read.
     */
    boolean shouldReportStraddle(long highWatermark) {
        // reads run on several request threads: exactly one of them reports a value
        return straddleReportedAt.getAndSet(highWatermark) != highWatermark;
    }

    void setRollListener(Runnable rollListener) {
        this.rollListener = rollListener;
    }

    /** Every row below this offset has been forced to disk. */
    public long flushedOffset() {
        return flushedOffset;
    }

    /** Names of the column groups that have a log directory under {@code tabletDir}. */
    public static Set<String> discoverGroups(File tabletDir) {
        Set<String> groups = new HashSet<>();
        File[] children = tabletDir.listFiles();
        if (children == null) {
            return groups;
        }
        for (File child : children) {
            if (child.isDirectory()) {
                String group = FlussPaths.columnGroupNameFromDir(child);
                if (group != null) {
                    groups.add(group);
                }
            }
        }
        return groups;
    }

    /** Opens (or creates) the column-group log for {@code groupName}, recovering it if needed. */
    public static ColumnGroupLog load(
            File tabletDir,
            String groupName,
            Configuration conf,
            TableBucket tableBucket,
            boolean isCleanShutdown)
            throws IOException {
        File groupDir = FlussPaths.columnGroupLogDir(tabletDir, groupName);
        Files.createDirectories(groupDir.toPath());
        LogSegments segments = new LogSegments(tableBucket);

        File[] files = groupDir.listFiles();
        if (files != null) {
            Arrays.sort(files, Comparator.comparing(File::getName));
            for (File file : files) {
                if (!file.isFile()) {
                    continue;
                }
                if (LocalLog.isIndexFile(file)) {
                    long offset = FlussPaths.offsetFromFile(file);
                    if (!FlussPaths.logFile(groupDir, offset).exists()) {
                        Files.deleteIfExists(file.toPath());
                    }
                } else if (LocalLog.isLogFile(file)) {
                    long baseOffset = FlussPaths.offsetFromFile(file);
                    LogSegment segment =
                            LogSegment.open(groupDir, baseOffset, conf, true, 0, LogFormat.ARROW);
                    try {
                        segment.sanityCheck();
                    } catch (NoSuchFileException e) {
                        LOG.warn(
                                "Rebuilding index of column group '{}' segment {} for bucket {}",
                                groupName,
                                baseOffset,
                                tableBucket);
                        segment.recover();
                    }
                    segments.add(segment);
                }
            }
        }

        long logEndOffset = 0L;
        long logStartOffset = 0L;
        if (!segments.isEmpty()) {
            if (!isCleanShutdown) {
                recoverSegments(segments, groupName, tableBucket);
            }
            LogSegment last = segments.lastSegment().get();
            logEndOffset = last.readNextOffset();
            logStartOffset = segments.firstSegmentBaseOffset().get();
        }
        return new ColumnGroupLog(
                groupDir, groupName, conf, segments, tableBucket, logStartOffset, logEndOffset);
    }

    public String getGroupName() {
        return groupName;
    }

    /** The enrichment watermark: exclusive end of the contiguously filled offset range. */
    public long logEndOffset() {
        return logEndOffset;
    }

    /** The committed enrichment watermark of the group. */
    public long highWatermark() {
        return highWatermark;
    }

    public long logStartOffset() {
        return logStartOffset;
    }

    public List<LogSegment> segments() {
        return segments.values();
    }

    /**
     * Seeds the high watermark from the checkpoint when the replica is created: the checkpointed
     * value capped at what this replica actually holds. Never seeded from the log end offset.
     */
    public void seedHighWatermark(long checkpointedHighWatermark) {
        synchronized (highWatermarkLock) {
            highWatermark = Math.max(0L, Math.min(checkpointedHighWatermark, logEndOffset));
        }
    }

    /**
     * Raises the high watermark to {@code newHighWatermark}, bounded by the log end offset. Safe to
     * call concurrently: the watermark never moves backwards through this method.
     */
    public boolean maybeIncrementHighWatermark(long newHighWatermark) {
        synchronized (highWatermarkLock) {
            long bounded = Math.min(newHighWatermark, logEndOffset);
            if (bounded > highWatermark) {
                highWatermark = bounded;
                return true;
            }
            return false;
        }
    }

    /** Lowers the high watermark to {@code bound} when it is above it (truncation only). */
    private void capHighWatermark(long bound) {
        synchronized (highWatermarkLock) {
            highWatermark = Math.min(highWatermark, bound);
        }
    }

    /**
     * Appends {@code records} whose first row fills base offset {@code firstOffset}. The caller has
     * validated that {@code firstOffset == logEndOffset()}. Batch base offsets and commit
     * timestamps are stamped in place; the CRC does not cover them.
     */
    public ColumnGroupAppendInfo append(
            MemoryLogRecords records, long firstOffset, long commitTimestamp) throws IOException {
        long nextOffset = firstOffset;
        int rowCount = 0;
        for (LogRecordBatch batch : records.batches()) {
            if (!(batch instanceof DefaultLogRecordBatch)) {
                throw new FlussRuntimeException(
                        "Currently, we only support DefaultLogRecordBatch.");
            }
            DefaultLogRecordBatch defaultBatch = (DefaultLogRecordBatch) batch;
            defaultBatch.setBaseLogOffset(nextOffset);
            defaultBatch.setCommitTimestamp(commitTimestamp);
            rowCount += batch.getRecordCount();
            nextOffset = batch.nextLogOffset();
        }
        if (rowCount == 0) {
            return new ColumnGroupAppendInfo(firstOffset, firstOffset - 1, 0, false);
        }
        long lastOffset = nextOffset - 1;

        appendToActiveSegment(records, firstOffset, lastOffset, commitTimestamp);
        return new ColumnGroupAppendInfo(firstOffset, lastOffset, rowCount, false);
    }

    /**
     * Appends batches replicated from the leader, as they are: base offsets and commit timestamps
     * were assigned by the leader and are not touched. The first batch must start exactly at the
     * log end offset and the batches must be contiguous.
     *
     * @return the append info, with {@code rowCount == 0} when {@code records} is empty
     */
    public ColumnGroupAppendInfo appendAsFollower(MemoryLogRecords records) throws IOException {
        long firstOffset = -1L;
        long nextOffset = logEndOffset;
        long maxTimestamp = -1L;
        int rowCount = 0;
        for (LogRecordBatch batch : records.batches()) {
            if (batch.baseLogOffset() != nextOffset) {
                throw new InvalidColumnGroupOffsetException(
                        String.format(
                                "Out of order batch replicated for column group '%s' of bucket %s: "
                                        + "expected base offset %d but the batch starts at %d.",
                                groupName, tableBucket, nextOffset, batch.baseLogOffset()),
                        nextOffset);
            }
            if (firstOffset < 0) {
                firstOffset = batch.baseLogOffset();
            }
            rowCount += batch.getRecordCount();
            maxTimestamp = Math.max(maxTimestamp, batch.commitTimestamp());
            nextOffset = batch.nextLogOffset();
        }
        if (rowCount == 0) {
            return new ColumnGroupAppendInfo(logEndOffset, logEndOffset - 1, 0, false);
        }
        appendToActiveSegment(records, firstOffset, nextOffset - 1, maxTimestamp);
        return new ColumnGroupAppendInfo(firstOffset, nextOffset - 1, rowCount, false);
    }

    private void appendToActiveSegment(
            MemoryLogRecords records, long firstOffset, long lastOffset, long maxTimestamp)
            throws IOException {
        if (segments.isEmpty()) {
            segments.add(LogSegment.open(groupDir, firstOffset, conf, LogFormat.ARROW));
            logStartOffset = firstOffset;
        }
        LogSegment active = segments.activeSegment();
        if (active.shouldRoll(
                new RollParams(maxSegmentFileSize, lastOffset, records.sizeInBytes()))) {
            active.onBecomeInactiveSegment();
            active = LogSegment.open(groupDir, firstOffset, conf, LogFormat.ARROW);
            segments.add(active);
            // like the base log, the rolled segment is flushed off the append path (and not
            // under the tablet lock that the caller holds)
            Runnable listener = rollListener;
            if (listener != null) {
                listener.run();
            }
            LOG.info(
                    "Rolled new segment for column group '{}' of bucket {} at offset {}",
                    groupName,
                    tableBucket,
                    firstOffset);
        }
        active.append(lastOffset, maxTimestamp, firstOffset, records);
        logEndOffset = lastOffset + 1;
    }

    /**
     * Reads the group records covering base offsets {@code [startOffset, endOffsetInclusive]} as
     * zero-copy file slices. See {@link #readRange(long, long, int)}.
     */
    public LogRecords read(long startOffset, long endOffsetInclusive, int maxBytes)
            throws IOException {
        return readRange(startOffset, endOffsetInclusive, maxBytes).getRecords();
    }

    /**
     * Reads the group records covering base offsets {@code [startOffset, endOffsetInclusive]} as
     * zero-copy file slices of whole batches. The result may start at a batch containing {@code
     * startOffset} (thus include earlier rows), may end with a batch running past {@code
     * endOffsetInclusive}, and ends earlier when {@code maxBytes} is exhausted (it always holds at
     * least one batch when there is one). The result reports the offset it ends at, so callers do
     * not have to walk the batches.
     *
     * <p>Both ends of the range are located through the segment's offset index; the batches in
     * between are never visited.
     */
    public ReadResult readRange(long startOffset, long endOffsetInclusive, int maxBytes)
            throws IOException {
        if (segments.isEmpty() || endOffsetInclusive < startOffset) {
            return ReadResult.empty(startOffset);
        }
        MultiBytesView.Builder builder = MultiBytesView.builder();
        boolean wroteAny = false;
        int budget = maxBytes;
        long nextOffset = startOffset;
        Optional<LogSegment> segmentOpt = segments.floorSegment(startOffset);
        if (!segmentOpt.isPresent()) {
            segmentOpt = segments.firstSegment();
        }
        long cursor = startOffset;
        while (segmentOpt.isPresent() && cursor <= endOffsetInclusive) {
            LogSegment segment = segmentOpt.get();
            if (segment.getBaseOffset() > endOffsetInclusive) {
                break;
            }
            FileLogRecords fileRecords = segment.getFileLogRecords();
            FileLogRecords.LogOffsetPosition first =
                    segment.translateOffset(Math.max(cursor, segment.getBaseOffset()));
            if (first == null) {
                segmentOpt = segments.higherSegment(segment.getBaseOffset());
                continue;
            }
            int startPosition = first.getPosition();
            // the batch holding the end of the range, or the last batch of the segment
            FileLogRecords.LogOffsetPosition last = segment.translateOffset(endOffsetInclusive);
            boolean rangeEndsHere = last != null;
            if (last == null) {
                last = segment.translateOffset(segment.readNextOffset() - 1);
                if (last == null) {
                    break;
                }
            }
            if (last.getPosition() + last.getSize() - startPosition > budget) {
                // does not fit: the last batch that still does, at least one if nothing was
                // read yet
                last = lastBatchWithin(segment, first, last, budget, !wroteAny);
                rangeEndsHere = true;
                if (last == null) {
                    break;
                }
            }
            int length = last.getPosition() + last.getSize() - startPosition;
            builder.addBytes(fileRecords.channel(), startPosition, length);
            wroteAny = true;
            budget -= length;
            nextOffset = last.getOffset() + 1;
            if (rangeEndsHere) {
                break;
            }
            cursor = nextOffset;
            segmentOpt = segments.higherSegment(segment.getBaseOffset());
        }
        return wroteAny
                ? new ReadResult(new BytesViewLogRecords(builder.build()), nextOffset)
                : ReadResult.empty(startOffset);
    }

    /**
     * The last batch between {@code first} and {@code last} (both inclusive) that ends within
     * {@code budget} bytes from the start of {@code first}. Found by bisecting on offsets through
     * the offset index rather than by walking batch headers. Returns {@code first} when not even
     * the first batch fits and {@code atLeastOne} is set, null when it is not.
     */
    @Nullable
    private static FileLogRecords.LogOffsetPosition lastBatchWithin(
            LogSegment segment,
            FileLogRecords.LogOffsetPosition first,
            FileLogRecords.LogOffsetPosition last,
            int budget,
            boolean atLeastOne)
            throws IOException {
        int startPosition = first.getPosition();
        FileLogRecords.LogOffsetPosition best = null;
        if (first.getSize() <= budget) {
            best = first;
        } else if (atLeastOne) {
            return first;
        } else {
            return null;
        }
        long low = first.getOffset() + 1;
        long high = last.getOffset();
        while (low <= high) {
            long mid = low + (high - low) / 2;
            FileLogRecords.LogOffsetPosition candidate = segment.translateOffset(mid);
            if (candidate == null) {
                high = mid - 1;
            } else if (candidate.getPosition() + candidate.getSize() - startPosition <= budget) {
                best = candidate;
                low = candidate.getOffset() + 1;
            } else {
                high = mid - 1;
            }
        }
        return best;
    }

    /** Records read from a column-group log together with the offset the read ends at. */
    public static final class ReadResult {
        private final LogRecords records;
        private final long nextOffset;

        private ReadResult(LogRecords records, long nextOffset) {
            this.records = records;
            this.nextOffset = nextOffset;
        }

        static ReadResult of(LogRecords records, long nextOffset) {
            return new ReadResult(records, nextOffset);
        }

        private static ReadResult empty(long startOffset) {
            return new ReadResult(MemoryLogRecords.EMPTY, startOffset);
        }

        public LogRecords getRecords() {
            return records;
        }

        /**
         * The offset after the last row of the records; the start offset of the read when it
         * returned nothing.
         */
        public long getNextOffset() {
            return nextOffset;
        }
    }

    /**
     * Truncates the log so that it holds no row at or beyond {@code targetOffset}. Batches are
     * removed whole, and unlike the base log (whose truncation points are always batch boundaries)
     * the base log may end in the middle of a group batch. The log end offset therefore becomes the
     * end of the last batch that survives, which may be below {@code targetOffset}: the group never
     * claims an offset it holds no row for.
     */
    public void truncateTo(long targetOffset) throws IOException {
        if (targetOffset >= logEndOffset) {
            return;
        }
        if (targetOffset <= logStartOffset || segments.isEmpty()) {
            truncateFullyAndStartAt(targetOffset);
            return;
        }
        List<LogSegment> deletable = new ArrayList<>();
        for (LogSegment segment : segments.values()) {
            if (segment.getBaseOffset() >= targetOffset) {
                deletable.add(segment);
            }
        }
        for (LogSegment segment : deletable) {
            segments.remove(segment.getBaseOffset());
        }
        LocalLog.deleteSegmentFiles(deletable, LocalLog.SegmentDeletionReason.LOG_TRUNCATION);
        // the first segment starts below the target (targetOffset > logStartOffset), so at least
        // one segment is left
        LogSegment active = segments.activeSegment();
        active.truncateTo(targetOffset);
        logEndOffset = Math.min(targetOffset, active.readNextOffset());
        capHighWatermark(logEndOffset);
        flushedOffset = Math.min(flushedOffset, logEndOffset);
        LOG.info(
                "Truncated column group '{}' of bucket {} to offset {} (requested {})",
                groupName,
                tableBucket,
                logEndOffset,
                targetOffset);
    }

    /** Deletes all data and restarts the log at {@code newOffset}. */
    public void truncateFullyAndStartAt(long newOffset) throws IOException {
        List<LogSegment> all = segments.values();
        for (LogSegment segment : all) {
            segments.remove(segment.getBaseOffset());
        }
        LocalLog.deleteSegmentFiles(all, LocalLog.SegmentDeletionReason.LOG_TRUNCATION);
        logStartOffset = newOffset;
        logEndOffset = newOffset;
        capHighWatermark(newOffset);
        flushedOffset = newOffset;
    }

    /**
     * Retention advance: base offsets below {@code newStartOffset} no longer exist, so the group is
     * trivially complete up to there. Moves the log start, log end and high watermark forward when
     * they are behind.
     */
    public void advanceStartOffsetTo(long newStartOffset) throws IOException {
        if (newStartOffset <= logEndOffset) {
            return;
        }
        LOG.info(
                "Advancing column group '{}' of bucket {} from {} to base log start offset {}",
                groupName,
                tableBucket,
                logEndOffset,
                newStartOffset);
        List<LogSegment> all = segments.values();
        for (LogSegment segment : all) {
            segments.remove(segment.getBaseOffset());
        }
        LocalLog.deleteSegmentFiles(all, LocalLog.SegmentDeletionReason.LOG_RETENTION);
        logStartOffset = newStartOffset;
        logEndOffset = newStartOffset;
        flushedOffset = newStartOffset;
        synchronized (highWatermarkLock) {
            highWatermark = Math.max(highWatermark, newStartOffset);
        }
    }

    /**
     * Forces the rows appended since the last flush to disk. Like the flush of the base log this
     * does not take the tablet lock: appends go on while segments are synced.
     */
    public void flush() throws IOException {
        long flushUpTo = logEndOffset;
        long flushedSoFar = flushedOffset;
        if (flushUpTo <= flushedSoFar || segments.isEmpty()) {
            return;
        }
        for (LogSegment segment : segments.values(flushedSoFar, flushUpTo)) {
            segment.flush();
        }
        synchronized (highWatermarkLock) {
            // a truncation in the meantime lowered both: never claim more than is held
            flushedOffset = Math.max(flushedOffset, Math.min(flushUpTo, logEndOffset));
        }
    }

    /**
     * Recovers every segment after an unclean shutdown: there is no recovery point for column group
     * logs, so any of them may hold a tail that never reached the disk. A segment that had invalid
     * bytes cut off, or that does not continue where the previous one ends, ends the log: the
     * segments after it are deleted, since the log has to stay contiguous.
     */
    private static void recoverSegments(
            LogSegments segments, String groupName, TableBucket tableBucket) throws IOException {
        List<LogSegment> all = segments.values();
        long expectedBaseOffset = -1L;
        int firstToDelete = -1;
        for (int i = 0; i < all.size(); i++) {
            LogSegment segment = all.get(i);
            if (expectedBaseOffset >= 0 && segment.getBaseOffset() != expectedBaseOffset) {
                firstToDelete = i;
                break;
            }
            int truncated = segment.recover();
            expectedBaseOffset = segment.readNextOffset();
            if (truncated > 0) {
                LOG.warn(
                        "Truncated {} bytes of column group '{}' segment {} for bucket {} during "
                                + "recovery",
                        truncated,
                        groupName,
                        segment.getBaseOffset(),
                        tableBucket);
                firstToDelete = i + 1;
                break;
            }
        }
        if (firstToDelete >= 0 && firstToDelete < all.size()) {
            List<LogSegment> deletable = new ArrayList<>(all.subList(firstToDelete, all.size()));
            LOG.warn(
                    "Dropping {} segments of column group '{}' for bucket {} that follow a segment "
                            + "with lost rows",
                    deletable.size(),
                    groupName,
                    tableBucket);
            for (LogSegment segment : deletable) {
                segments.remove(segment.getBaseOffset());
            }
            LocalLog.deleteSegmentFiles(deletable, LocalLog.SegmentDeletionReason.LOG_TRUNCATION);
        }
    }

    @Override
    public void close() {
        segments.close();
    }

    /** Closes the log and deletes its directory with everything in it. */
    public void drop() throws IOException {
        segments.close();
        FileUtils.deleteDirectory(groupDir);
    }

    @Override
    public String toString() {
        return "ColumnGroupLog("
                + "group="
                + groupName
                + ", bucket="
                + tableBucket
                + ", logStartOffset="
                + logStartOffset
                + ", logEndOffset="
                + logEndOffset
                + ", highWatermark="
                + highWatermark
                + ')';
    }
}
