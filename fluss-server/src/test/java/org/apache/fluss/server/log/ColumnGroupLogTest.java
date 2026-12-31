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

import org.apache.fluss.config.ConfigOptions;
import org.apache.fluss.config.MemorySize;
import org.apache.fluss.exception.ColumnGroupSourceNotCommittedException;
import org.apache.fluss.exception.ColumnGroupSourceOffsetTruncatedException;
import org.apache.fluss.exception.CorruptRecordException;
import org.apache.fluss.exception.InvalidColumnGroupOffsetException;
import org.apache.fluss.exception.RetriableException;
import org.apache.fluss.metadata.LogFormat;
import org.apache.fluss.metadata.PhysicalTablePath;
import org.apache.fluss.record.BytesViewLogRecords;
import org.apache.fluss.record.LogRecordBatch;
import org.apache.fluss.record.LogRecords;
import org.apache.fluss.record.LogTestBase;
import org.apache.fluss.record.MemoryLogRecords;
import org.apache.fluss.server.metrics.group.TestingMetricGroups;
import org.apache.fluss.utils.FlussPaths;
import org.apache.fluss.utils.clock.SystemClock;
import org.apache.fluss.utils.concurrent.FlussScheduler;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.File;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.StandardOpenOption;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Random;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;

import static org.apache.fluss.record.TestData.DATA1_TABLE_ID;
import static org.apache.fluss.record.TestData.DATA1_TABLE_PATH;
import static org.apache.fluss.testutils.DataTestUtils.genMemoryLogRecordsByObject;
import static org.apache.fluss.testutils.DataTestUtils.genMemoryLogRecordsWithBaseOffset;
import static org.apache.fluss.testutils.common.CommonTestUtils.retry;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Tests for the column-group shadow log ({@link ColumnGroupLog}) hosted by a {@link LogTablet}. */
class ColumnGroupLogTest extends LogTestBase {

    private static final String GROUP = "geo";

    private @TempDir File tempDir;
    private File logDir;
    private FlussScheduler scheduler;
    private LogTablet logTablet;

    @BeforeEach
    void setup() throws Exception {
        super.before();
        // small segments so group logs roll within a test
        conf.set(ConfigOptions.LOG_SEGMENT_FILE_SIZE, MemorySize.parse("2kb"));
        conf.set(ConfigOptions.LOG_INDEX_INTERVAL_SIZE, MemorySize.parse("256b"));
        logDir =
                LogTestUtils.makeRandomLogTabletDir(
                        tempDir,
                        DATA1_TABLE_PATH.getDatabaseName(),
                        DATA1_TABLE_ID,
                        DATA1_TABLE_PATH.getTableName());
        scheduler = new FlussScheduler(1);
        scheduler.startup();
        logTablet = createLogTablet(true);
    }

    @AfterEach
    void teardown() throws Exception {
        if (logTablet != null) {
            logTablet.close();
        }
        scheduler.shutdown();
    }

    private LogTablet createLogTablet(boolean cleanShutdown) throws Exception {
        return LogTablet.create(
                tempDir,
                PhysicalTablePath.of(DATA1_TABLE_PATH),
                logDir,
                conf,
                new AtomicBoolean(false),
                TestingMetricGroups.TABLET_SERVER_METRICS,
                0,
                scheduler,
                LogFormat.ARROW,
                1,
                false,
                SystemClock.getInstance(),
                cleanShutdown);
    }

    private static MemoryLogRecords rows(int from, int toExclusive) throws Exception {
        List<Object[]> objects = new ArrayList<>();
        for (int i = from; i < toExclusive; i++) {
            objects.add(new Object[] {i, "row-" + i});
        }
        return genMemoryLogRecordsByObject(objects);
    }

    /** Appends {@code count} base rows in one batch and moves the high watermark to the end. */
    private void appendBase(int count) throws Exception {
        long from = logTablet.localLogEndOffset();
        logTablet.appendAsLeader(rows((int) from, (int) from + count));
        logTablet.updateHighWatermark(logTablet.localLogEndOffset());
    }

    private static List<long[]> batchRanges(LogRecords records) {
        List<long[]> ranges = new ArrayList<>();
        for (LogRecordBatch batch : records.batches()) {
            ranges.add(new long[] {batch.baseLogOffset(), batch.lastLogOffset()});
        }
        return ranges;
    }

    @Test
    void testAppendStampsBaseOffsetsAndAdvancesWatermark() throws Exception {
        appendBase(10);

        ColumnGroupAppendInfo info = logTablet.appendColumnsAsLeader(GROUP, rows(0, 4), 0L);
        assertThat(info.firstOffset()).isEqualTo(0L);
        assertThat(info.lastOffset()).isEqualTo(3L);
        assertThat(info.rowCount()).isEqualTo(4);
        assertThat(info.isDuplicated()).isFalse();
        assertThat(logTablet.getColumnGroupLogEndOffset(GROUP)).isEqualTo(4L);
        // the high watermark is the replica's business; the log alone leaves it at 0
        assertThat(logTablet.getColumnGroupHighWatermark(GROUP)).isEqualTo(0L);

        info = logTablet.appendColumnsAsLeader(GROUP, rows(4, 10), 4L);
        assertThat(info.lastOffset()).isEqualTo(9L);
        assertThat(logTablet.getColumnGroupLogEndOffset(GROUP)).isEqualTo(10L);

        // batches carry the base offsets they fill and a real commit timestamp
        LogRecords all = logTablet.readColumnGroup(GROUP, 0L, 9L, Integer.MAX_VALUE);
        assertThat(batchRanges(all)).containsExactly(new long[] {0, 3}, new long[] {4, 9});
        for (LogRecordBatch batch : all.batches()) {
            assertThat(batch.commitTimestamp()).isGreaterThan(0L);
            assertThat(batch.schemaId()).isEqualTo(schemaId);
        }
        assertThat(logTablet.getColumnGroupLog(GROUP).highWatermark()).isEqualTo(0L);
        assertThat(FlussPaths.columnGroupLogDir(logDir, GROUP)).isDirectory();
    }

    @Test
    void testValidation() throws Exception {
        appendBase(10);

        // gap
        assertThatThrownBy(() -> logTablet.appendColumnsAsLeader(GROUP, rows(2, 4), 2L))
                .isInstanceOf(InvalidColumnGroupOffsetException.class)
                .satisfies(
                        e ->
                                assertThat(
                                                ((InvalidColumnGroupOffsetException) e)
                                                        .getExpectedSourceOffset())
                                        .isEqualTo(0L));
        // past the base high watermark: retriable, distinct from an offset mismatch
        assertThatThrownBy(() -> logTablet.appendColumnsAsLeader(GROUP, rows(0, 11), 0L))
                .isInstanceOf(ColumnGroupSourceNotCommittedException.class)
                .isInstanceOf(RetriableException.class)
                .hasMessageContaining("high watermark");

        logTablet.appendColumnsAsLeader(GROUP, rows(0, 5), 0L);

        // whole-batch replay is a no-op
        ColumnGroupAppendInfo dup = logTablet.appendColumnsAsLeader(GROUP, rows(1, 3), 1L);
        assertThat(dup.isDuplicated()).isTrue();
        assertThat(logTablet.getColumnGroupLogEndOffset(GROUP)).isEqualTo(5L);

        // straddling batch carries the expected offset
        assertThatThrownBy(() -> logTablet.appendColumnsAsLeader(GROUP, rows(3, 8), 3L))
                .isInstanceOf(InvalidColumnGroupOffsetException.class)
                .satisfies(
                        e ->
                                assertThat(
                                                ((InvalidColumnGroupOffsetException) e)
                                                        .getExpectedSourceOffset())
                                        .isEqualTo(5L));
    }

    @Test
    void testRollAndRangedReadAcrossSegments() throws Exception {
        appendBase(200);
        for (int i = 0; i < 200; i += 10) {
            logTablet.appendColumnsAsLeader(GROUP, rows(i, i + 10), i);
        }
        ColumnGroupLog columnGroupLog = logTablet.getColumnGroupLog(GROUP);
        assertThat(columnGroupLog.logEndOffset()).isEqualTo(200L);
        assertThat(columnGroupLog.segments().size()).isGreaterThan(1);

        // a range inside one batch returns just that batch
        assertThat(batchRanges(logTablet.readColumnGroup(GROUP, 42L, 47L, Integer.MAX_VALUE)))
                .containsExactly(new long[] {40, 49});
        // a range spanning segments returns every batch covering it and nothing beyond
        List<long[]> ranges =
                batchRanges(logTablet.readColumnGroup(GROUP, 95L, 133L, Integer.MAX_VALUE));
        assertThat(ranges.get(0)).containsExactly(90L, 99L);
        assertThat(ranges.get(ranges.size() - 1)).containsExactly(130L, 139L);
        assertThat(ranges).hasSize(5);
        // a byte budget cuts at whole batches but always returns at least one
        List<long[]> budgeted = batchRanges(logTablet.readColumnGroup(GROUP, 0L, 199L, 1));
        assertThat(budgeted).hasSize(1);
        assertThat(budgeted.get(0)).containsExactly(0L, 9L);
        // nothing beyond the log end
        assertThat(logTablet.readColumnGroup(GROUP, 200L, 250L, Integer.MAX_VALUE).sizeInBytes())
                .isEqualTo(0);
    }

    @Test
    void testTruncateFollowsBaseLog() throws Exception {
        appendBase(50);
        for (int i = 0; i < 50; i += 10) {
            logTablet.appendColumnsAsLeader(GROUP, rows(i, i + 10), i);
        }
        assertThat(logTablet.getColumnGroupLogEndOffset(GROUP)).isEqualTo(50L);

        // batches are truncated whole: the batch [20, 29] straddles the truncation point and is
        // dropped, so the group ends at 20. It must not claim [20, 25): it holds no rows there.
        logTablet.truncateTo(25L);
        assertThat(logTablet.localLogEndOffset()).isEqualTo(25L);
        assertThat(logTablet.getColumnGroupLogEndOffset(GROUP)).isEqualTo(20L);
        assertThat(batchRanges(logTablet.readColumnGroup(GROUP, 0L, 49L, Integer.MAX_VALUE)))
                .containsExactly(new long[] {0, 9}, new long[] {10, 19});

        // the group continues from where its data ends
        logTablet.appendAsLeader(rows(25, 30));
        logTablet.updateHighWatermark(30L);
        assertThatThrownBy(() -> logTablet.appendColumnsAsLeader(GROUP, rows(25, 30), 25L))
                .isInstanceOf(InvalidColumnGroupOffsetException.class);
        logTablet.appendColumnsAsLeader(GROUP, rows(20, 30), 20L);
        assertThat(logTablet.getColumnGroupLogEndOffset(GROUP)).isEqualTo(30L);
        assertThat(batchRanges(logTablet.readColumnGroup(GROUP, 0L, 49L, Integer.MAX_VALUE)))
                .containsExactly(new long[] {0, 9}, new long[] {10, 19}, new long[] {20, 29});
    }

    @Test
    void testReopenRecoversGroupLog() throws Exception {
        appendBase(60);
        for (int i = 0; i < 60; i += 10) {
            logTablet.appendColumnsAsLeader(GROUP, rows(i, i + 10), i);
        }
        logTablet.flush(true);
        logTablet.close();

        // an unclean reopen re-scans the last segment and restores the watermark
        logTablet = createLogTablet(false);
        assertThat(logTablet.getColumnGroupLogs()).containsKey(GROUP);
        assertThat(logTablet.getColumnGroupLogEndOffset(GROUP)).isEqualTo(60L);
        assertThat(batchRanges(logTablet.readColumnGroup(GROUP, 55L, 59L, Integer.MAX_VALUE)))
                .containsExactly(new long[] {50, 59});

        // and appends continue where they stopped: a replay of filled rows is a no-op, a gap is
        // rejected with the recovered offset
        logTablet.updateHighWatermark(60L);
        assertThat(logTablet.appendColumnsAsLeader(GROUP, rows(0, 5), 0L).isDuplicated()).isTrue();
        assertThat(logTablet.getColumnGroupLogEndOffset(GROUP)).isEqualTo(60L);
        assertThatThrownBy(() -> logTablet.appendColumnsAsLeader(GROUP, rows(0, 5), 70L))
                .isInstanceOf(InvalidColumnGroupOffsetException.class)
                .hasMessageContaining("expects rows to start at offset 60")
                .satisfies(
                        e ->
                                assertThat(
                                                ((InvalidColumnGroupOffsetException) e)
                                                        .getExpectedSourceOffset())
                                        .isEqualTo(60L));
    }

    /** Group batches as a leader would ship them: base offsets already stamped. */
    private MemoryLogRecords leaderGroupBatches(int[]... ranges) throws Exception {
        // build them on a scratch leader log, then read them back as replicated bytes
        File leaderDir =
                LogTestUtils.makeRandomLogTabletDir(
                        tempDir, "leader_db", DATA1_TABLE_ID + 1, "leader_table");
        LogTablet leader =
                LogTablet.create(
                        tempDir,
                        PhysicalTablePath.of(DATA1_TABLE_PATH),
                        leaderDir,
                        conf,
                        new AtomicBoolean(false),
                        TestingMetricGroups.TABLET_SERVER_METRICS,
                        0,
                        scheduler,
                        LogFormat.ARROW,
                        1,
                        false,
                        SystemClock.getInstance(),
                        true);
        try {
            int end = ranges[ranges.length - 1][1];
            int start = ranges[0][0];
            if (start > 0) {
                leader.truncateFullyAndStartAt(start);
            }
            leader.appendAsLeader(rows(start, end));
            leader.updateHighWatermark(end);
            for (int[] range : ranges) {
                leader.appendColumnsAsLeader(GROUP, rows(range[0], range[1]), range[0]);
            }
            LogRecords shipped = leader.readColumnGroup(GROUP, start, end - 1, Integer.MAX_VALUE);
            return MemoryLogRecords.pointToBytesView(
                    ((BytesViewLogRecords) shipped).getBytesView());
        } finally {
            leader.close();
        }
    }

    @Test
    void testFollowerRejectsACorruptGroupBatchAndAppendsNothing() throws Exception {
        logTablet.appendAsFollower(genMemoryLogRecordsWithBaseOffset(0L, objects(0, 25)));
        MemoryLogRecords shipped = leaderGroupBatches(new int[] {0, 10}, new int[] {10, 20});
        // one byte of the second batch changed on the way: as for a base batch, the follower
        // appends nothing of the response and fetches from the same cursor again
        MemoryLogRecords damaged = ColumnGroupTestRecords.withFlippedBodyByte(shipped);
        assertThatThrownBy(() -> logTablet.appendColumnsAsFollower(GROUP, damaged, 0L, -1L, 20L))
                .isInstanceOf(CorruptRecordException.class)
                .hasMessageContaining("column group '" + GROUP + "'")
                .hasMessageContaining("stored crc");
        assertThat(logTablet.getColumnGroupLocalLogEndOffset(GROUP)).isEqualTo(0L);
        assertThat(logTablet.getColumnGroupHighWatermark(GROUP)).isEqualTo(0L);

        assertThat(logTablet.appendColumnsAsFollower(GROUP, shipped, 0L, -1L, 20L))
                .isEqualTo(shipped.sizeInBytes());
        assertThat(logTablet.getColumnGroupLocalLogEndOffset(GROUP)).isEqualTo(20L);
    }

    @Test
    void testFollowerAppendKeepsLeaderOffsetsAndNeverRunsPastBase() throws Exception {
        // the follower holds base rows [0, 25)
        logTablet.appendAsFollower(genMemoryLogRecordsWithBaseOffset(0L, objects(0, 25)));
        MemoryLogRecords shipped =
                leaderGroupBatches(new int[] {0, 10}, new int[] {10, 20}, new int[] {20, 30});

        // only the batches that end below the local base log end are appended; the leader's
        // group high watermark (30) is capped at what this replica holds
        int appended = logTablet.appendColumnsAsFollower(GROUP, shipped, 0L, -1L, 30L);
        assertThat(appended).isGreaterThan(0).isLessThan(shipped.sizeInBytes());
        ColumnGroupLog group = logTablet.getColumnGroupLog(GROUP);
        assertThat(group.logEndOffset()).isEqualTo(20L);
        assertThat(group.highWatermark()).isEqualTo(20L);
        assertThat(batchRanges(logTablet.readColumnGroup(GROUP, 0L, 49L, Integer.MAX_VALUE)))
                .containsExactly(new long[] {0, 9}, new long[] {10, 19});

        // the same response again (a re-sent batch) changes nothing
        assertThat(logTablet.appendColumnsAsFollower(GROUP, shipped, 0L, -1L, 30L)).isEqualTo(0);
        assertThat(group.logEndOffset()).isEqualTo(20L);

        // once the base log has caught up, the rest is appended; held batches are skipped
        logTablet.appendAsFollower(genMemoryLogRecordsWithBaseOffset(25L, objects(25, 30)));
        assertThat(logTablet.appendColumnsAsFollower(GROUP, shipped, 0L, -1L, 12L))
                .isGreaterThan(0);
        assertThat(group.logEndOffset()).isEqualTo(30L);
        // the group high watermark never moves backwards on a follower
        assertThat(group.highWatermark()).isEqualTo(20L);
        logTablet.appendColumnsAsFollower(GROUP, MemoryLogRecords.EMPTY, 0L, -1L, 27L);
        assertThat(group.highWatermark()).isEqualTo(27L);

        // batches that do not line up with the local group log are rejected
        MemoryLogRecords gap = leaderGroupBatches(new int[] {40, 45});
        logTablet.appendAsFollower(genMemoryLogRecordsWithBaseOffset(30L, objects(30, 50)));
        assertThatThrownBy(() -> logTablet.appendColumnsAsFollower(GROUP, gap, 0L, -1L, 27L))
                .isInstanceOf(InvalidColumnGroupOffsetException.class)
                .hasMessageContaining("expected base offset 30");
        assertThat(group.logEndOffset()).isEqualTo(30L);
    }

    @Test
    void testFollowerFollowsLeaderGroupStartOnlyWithinItsBaseLog() throws Exception {
        MemoryLogRecords shipped = leaderGroupBatches(new int[] {40, 50});

        // the leader's group log starts at 40 (base retention removed [0, 40)), but this
        // follower's base log has not reached it: nothing moves, nothing is appended
        logTablet.appendAsFollower(genMemoryLogRecordsWithBaseOffset(0L, objects(0, 10)));
        assertThat(logTablet.appendColumnsAsFollower(GROUP, shipped, 40L, -1L, 50L)).isEqualTo(0);
        assertThat(logTablet.getColumnGroupLocalLogEndOffset(GROUP)).isEqualTo(0L);
        assertThat(logTablet.getColumnGroupLog(GROUP).highWatermark()).isEqualTo(0L);

        // after the base log restarted at the leader's start, the group follows and replicates
        logTablet.truncateFullyAndStartAt(40L);
        // restarting the base log alone does not move the group forward
        assertThat(logTablet.getColumnGroupLocalLogEndOffset(GROUP)).isEqualTo(0L);
        logTablet.appendAsFollower(genMemoryLogRecordsWithBaseOffset(40L, objects(40, 50)));
        assertThat(logTablet.appendColumnsAsFollower(GROUP, shipped, 40L, -1L, 50L))
                .isGreaterThan(0);
        ColumnGroupLog group = logTablet.getColumnGroupLog(GROUP);
        assertThat(group.logStartOffset()).isEqualTo(40L);
        assertThat(group.logEndOffset()).isEqualTo(50L);
        assertThat(group.highWatermark()).isEqualTo(50L);
    }

    @Test
    void testBaseRestartKeepsGroupRowsBelowTheNewStart() throws Exception {
        appendBase(30);
        logTablet.appendColumnsAsLeader(GROUP, rows(0, 10), 0L);
        logTablet.appendColumnsAsLeader(GROUP, rows(10, 20), 10L);
        ColumnGroupLog group = logTablet.getColumnGroupLog(GROUP);
        group.maybeIncrementHighWatermark(20L);

        // the base log restarts beyond the group (a follower bootstrapping from the tiered
        // base): the group keeps its rows and its end offset does not jump to the base start
        logTablet.truncateFullyAndStartAt(100L);
        assertThat(logTablet.localLogStartOffset()).isEqualTo(100L);
        assertThat(group.logEndOffset()).isEqualTo(20L);
        assertThat(group.highWatermark()).isEqualTo(20L);
        assertThat(batchRanges(logTablet.readColumnGroup(GROUP, 0L, 99L, Integer.MAX_VALUE)))
                .containsExactly(new long[] {0, 9}, new long[] {10, 19});

        // the base log restarts inside the group: the group is cut back to it
        logTablet.truncateFullyAndStartAt(15L);
        assertThat(group.logEndOffset()).isEqualTo(10L);
        assertThat(group.highWatermark()).isEqualTo(10L);
    }

    @Test
    void testTruncateGroupsToTheirOwnHighWatermark() throws Exception {
        appendBase(30);
        logTablet.appendColumnsAsLeader(GROUP, rows(0, 10), 0L);
        logTablet.appendColumnsAsLeader(GROUP, rows(10, 20), 10L);
        logTablet.appendColumnsAsLeader(GROUP, rows(20, 30), 20L);
        ColumnGroupLog group = logTablet.getColumnGroupLog(GROUP);
        group.maybeIncrementHighWatermark(10L);

        // truncating the base log to its high watermark (30) leaves the group untouched...
        logTablet.truncateTo(30L);
        assertThat(group.logEndOffset()).isEqualTo(30L);
        // ...its uncommitted tail goes with the group's own high watermark
        logTablet.truncateColumnGroupsToHighWatermark();
        assertThat(group.logEndOffset()).isEqualTo(10L);
        assertThat(group.highWatermark()).isEqualTo(10L);
        assertThat(batchRanges(logTablet.readColumnGroup(GROUP, 0L, 29L, Integer.MAX_VALUE)))
                .containsExactly(new long[] {0, 9});
    }

    @Test
    void testValidationPrecedenceAndExpectedOffsets() throws Exception {
        // base rows [0, 40) were tiered and expired: the true log start offset is 40
        logTablet.truncateFullyAndStartAt(40L);
        logTablet.appendAsLeader(rows(40, 60));
        logTablet.updateHighWatermark(60L);
        assertThat(logTablet.logStartOffset()).isEqualTo(40L);

        // below the base log start: truncated, with the offset the group expects next
        assertThatThrownBy(() -> logTablet.appendColumnsAsLeader(GROUP, rows(30, 45), 30L))
                .isInstanceOf(ColumnGroupSourceOffsetTruncatedException.class)
                .satisfies(
                        e ->
                                assertThat(
                                                ((ColumnGroupSourceOffsetTruncatedException) e)
                                                        .getExpectedSourceOffset())
                                        .isEqualTo(40L));
        // a batch entirely below it is a duplicate: retention made those offsets complete
        assertThat(logTablet.appendColumnsAsLeader(GROUP, rows(10, 20), 10L).isDuplicated())
                .isTrue();
        // retention moved the group to the base log start
        assertThat(logTablet.getColumnGroupLocalLogEndOffset(GROUP)).isEqualTo(40L);
        assertThat(logTablet.getColumnGroupHighWatermark(GROUP)).isEqualTo(40L);

        // mismatch (gap) wins over "not committed": it carries the expected offset
        assertThatThrownBy(() -> logTablet.appendColumnsAsLeader(GROUP, rows(50, 70), 50L))
                .isInstanceOf(InvalidColumnGroupOffsetException.class)
                .satisfies(
                        e ->
                                assertThat(
                                                ((InvalidColumnGroupOffsetException) e)
                                                        .getExpectedSourceOffset())
                                        .isEqualTo(40L));
        // well placed but past the base high watermark: retriable
        assertThatThrownBy(() -> logTablet.appendColumnsAsLeader(GROUP, rows(40, 70), 40L))
                .isInstanceOf(ColumnGroupSourceNotCommittedException.class);
        logTablet.appendColumnsAsLeader(GROUP, rows(40, 60), 40L);
        assertThat(logTablet.getColumnGroupLocalLogEndOffset(GROUP)).isEqualTo(60L);
    }

    @Test
    void testFollowerTruncatesDownToLeaderGroupLogEnd() throws Exception {
        appendBase(30);
        logTablet.appendColumnsAsLeader(GROUP, rows(0, 10), 0L);
        logTablet.appendColumnsAsLeader(GROUP, rows(10, 20), 10L);
        logTablet.appendColumnsAsLeader(GROUP, rows(20, 30), 20L);
        ColumnGroupLog group = logTablet.getColumnGroupLog(GROUP);

        // this replica, now a follower, holds [0, 30) but the leader's group log ends at 15:
        // it cuts back to the last whole batch at or below the leader's end
        logTablet.appendColumnsAsFollower(GROUP, MemoryLogRecords.EMPTY, 0L, 15L, 10L);
        assertThat(group.logEndOffset()).isEqualTo(10L);
        assertThat(group.highWatermark()).isEqualTo(10L);
        // a leader at or beyond the local end truncates nothing
        logTablet.appendColumnsAsFollower(GROUP, MemoryLogRecords.EMPTY, 0L, 10L, 10L);
        assertThat(group.logEndOffset()).isEqualTo(10L);
    }

    @Test
    void testFollowerDoesNotApplyRetentionFromItsOwnBaseLogStart() throws Exception {
        // As leader: the true log start is 499,990 and the group is filled up to 500,000.
        logTablet.truncateFullyAndStartAt(499_990L);
        logTablet.appendAsLeader(rows(499_990, 500_000));
        logTablet.updateHighWatermark(500_000L);
        logTablet.appendColumnsAsLeader(GROUP, rows(499_990, 500_000), 499_990L);
        ColumnGroupLog group = logTablet.getColumnGroupLog(GROUP);
        group.maybeIncrementHighWatermark(500_000L);
        ByteBuffer held = groupBytes(499_990L, 499_999L);

        // The replica is reset as a follower whose base log restarts at 1,000,000 (the base was
        // tiered). It does not know the remote log start offset (it only learns it from the
        // leader's notification), so its own "log start offset" reads 1,000,000 > group end.
        logTablet.truncateFullyAndStartAt(1_000_000L);
        assertThat(logTablet.logStartOffset()).isEqualTo(1_000_000L);
        // It must not conclude that retention passed the group: the committed rows stay, the
        // group still ends at 500,000 and that is the cursor it reports to the leader.
        assertThat(group.logStartOffset()).isEqualTo(499_990L);
        assertThat(group.logEndOffset()).isEqualTo(500_000L);
        assertThat(group.highWatermark()).isEqualTo(500_000L);
        assertThat(logTablet.getColumnGroupLocalLogEndOffset(GROUP)).isEqualTo(500_000L);
        assertThat(groupBytes(499_990L, 499_999L)).isEqualTo(held);

        // Replication from the leader continues from there: no start moves (the leader's group
        // log starts at 499,990 too), nothing is dropped.
        logTablet.appendAsFollower(
                genMemoryLogRecordsWithBaseOffset(1_000_000L, objects(1_000_000, 1_000_010)));
        MemoryLogRecords shipped = leaderGroupBatches(new int[] {500_000, 500_010});
        assertThat(logTablet.appendColumnsAsFollower(GROUP, shipped, 499_990L, 500_010L, 500_010L))
                .isGreaterThan(0);
        assertThat(group.logStartOffset()).isEqualTo(499_990L);
        assertThat(group.logEndOffset()).isEqualTo(500_010L);
        assertThat(groupBytes(499_990L, 499_999L)).isEqualTo(held);
    }

    @Test
    void testUncleanShutdownRecoversGroupSegments() throws Exception {
        appendBase(200);
        for (int i = 0; i < 200; i += 10) {
            logTablet.appendColumnsAsLeader(GROUP, rows(i, i + 10), i);
        }
        ColumnGroupLog group = logTablet.getColumnGroupLog(GROUP);
        // the 2kb segments rolled several times; every rolled segment was flushed when it
        // rolled, the base flush takes the active one along
        assertThat(group.segments().size()).isGreaterThan(2);
        logTablet.flush(true);
        ByteBuffer held = groupBytes(0L, 199L);
        List<LogSegment> segments = group.segments();
        File activeFile = segments.get(segments.size() - 1).getFileLogRecords().file();
        long validLength = activeFile.length();
        File groupDir = activeFile.getParentFile();
        logTablet.close();

        // a crash left a torn batch at the end of the active group segment, and the index of
        // an older segment never reached the disk
        try (FileChannel channel =
                FileChannel.open(activeFile.toPath(), StandardOpenOption.APPEND)) {
            channel.write(ByteBuffer.wrap(new byte[] {1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12}));
        }
        File[] indexFiles = groupDir.listFiles((dir, name) -> name.endsWith(".index"));
        assertThat(indexFiles).isNotEmpty();
        Arrays.sort(indexFiles);
        assertThat(indexFiles[0].delete()).isTrue();

        logTablet = createLogTablet(false);
        group = logTablet.getColumnGroupLog(GROUP);
        // the torn bytes are cut off, the missing index is rebuilt, no row is lost
        assertThat(activeFile.length()).isEqualTo(validLength);
        assertThat(group.logStartOffset()).isEqualTo(0L);
        assertThat(group.logEndOffset()).isEqualTo(200L);
        assertThat(groupBytes(0L, 199L)).isEqualTo(held);
        assertThat(batchRanges(logTablet.readColumnGroup(GROUP, 15L, 34L, Integer.MAX_VALUE)))
                .containsExactly(new long[] {10, 19}, new long[] {20, 29}, new long[] {30, 39});
    }

    @Test
    void testGroupRowsBeyondTheRecoveredBaseLogAreDropped() throws Exception {
        appendBase(30);
        logTablet.appendColumnsAsLeader(GROUP, rows(0, 10), 0L);
        logTablet.appendColumnsAsLeader(GROUP, rows(10, 20), 10L);
        logTablet.appendColumnsAsLeader(GROUP, rows(20, 30), 20L);
        logTablet.flush(true);
        logTablet.close();

        // the base log lost everything (its files are gone), the group log did not
        File[] baseFiles = logDir.listFiles(File::isFile);
        assertThat(baseFiles).isNotEmpty();
        for (File file : baseFiles) {
            assertThat(file.delete()).isTrue();
        }
        logTablet = createLogTablet(false);
        assertThat(logTablet.localLogEndOffset()).isEqualTo(0L);
        // a replica never holds group rows for base rows it does not have
        assertThat(logTablet.getColumnGroupLog(GROUP).logEndOffset()).isEqualTo(0L);
    }

    @Test
    void testPromotionTruncatesGroupsToTheBaseLogEnd() throws Exception {
        appendBase(25);
        logTablet.appendColumnsAsLeader(GROUP, rows(0, 10), 0L);
        logTablet.appendColumnsAsLeader(GROUP, rows(10, 20), 10L);
        ColumnGroupLog group = logTablet.getColumnGroupLog(GROUP);
        // rows for base offsets this replica does not hold (written straight to the group
        // log: no path of the log tablet lets a group run past the base log)
        group.append(rows(20, 30), 20L, 1L);
        group.append(rows(30, 40), 30L, 1L);
        group.maybeIncrementHighWatermark(40L);
        assertThat(group.logEndOffset()).isEqualTo(40L);

        // what a replica does when it becomes leader: min(group log end, base log end), cut at
        // a batch boundary
        logTablet.truncateColumnGroupsToBaseLogEnd();
        assertThat(group.logEndOffset()).isEqualTo(20L);
        assertThat(group.highWatermark()).isEqualTo(20L);
        assertThat(batchRanges(logTablet.readColumnGroup(GROUP, 0L, 99L, Integer.MAX_VALUE)))
                .containsExactly(new long[] {0, 9}, new long[] {10, 19});
        // a group that ends below the base log end is left alone
        logTablet.truncateColumnGroupsToBaseLogEnd();
        assertThat(group.logEndOffset()).isEqualTo(20L);
    }

    @Test
    void testResetDropsTheUncommittedTailBeforeTheWholeGroup() throws Exception {
        appendBase(30);
        logTablet.appendColumnsAsLeader(GROUP, rows(0, 10), 0L);
        logTablet.appendColumnsAsLeader(GROUP, rows(10, 20), 10L);
        logTablet.appendColumnsAsLeader(GROUP, rows(20, 30), 20L);
        ColumnGroupLog group = logTablet.getColumnGroupLog(GROUP);
        group.maybeIncrementHighWatermark(10L);
        ByteBuffer committed = groupBytes(0L, 9L);

        // first the rows above the local high watermark go, the committed rows stay
        assertThat(logTablet.resetColumnGroup(GROUP)).isFalse();
        assertThat(group.logEndOffset()).isEqualTo(10L);
        assertThat(group.highWatermark()).isEqualTo(10L);
        assertThat(groupBytes(0L, 9L)).isEqualTo(committed);

        // nothing above the high watermark is left: only now is the group dropped
        assertThat(logTablet.resetColumnGroup(GROUP)).isTrue();
        assertThat(group.logEndOffset()).isEqualTo(0L);
        assertThat(group.highWatermark()).isEqualTo(0L);
        assertThat(group.segments()).isEmpty();
    }

    @Test
    void testHighWatermarkIsMonotonicUnderConcurrentAdvances() throws Exception {
        appendBase(1000);
        logTablet.appendColumnsAsLeader(GROUP, rows(0, 1000), 0L);
        ColumnGroupLog group = logTablet.getColumnGroupLog(GROUP);

        int threads = 8;
        ExecutorService executor = Executors.newFixedThreadPool(threads + 1);
        AtomicBoolean stop = new AtomicBoolean(false);
        AtomicLong regressions = new AtomicLong();
        CountDownLatch start = new CountDownLatch(1);
        try {
            // an observer: the watermark it sees never goes down
            Future<?> observer =
                    executor.submit(
                            () -> {
                                long seen = 0L;
                                while (!stop.get()) {
                                    long now = group.highWatermark();
                                    if (now < seen) {
                                        regressions.incrementAndGet();
                                    }
                                    seen = Math.max(seen, now);
                                }
                            });
            List<Future<?>> writers = new ArrayList<>();
            for (int t = 0; t < threads; t++) {
                final int seed = t;
                writers.add(
                        executor.submit(
                                () -> {
                                    Random random = new Random(seed);
                                    start.await();
                                    for (int i = 0; i < 200_000; i++) {
                                        // as concurrent follower fetches do: each computes a
                                        // minimum from a different snapshot, in any order
                                        long candidate = random.nextInt(1001);
                                        group.maybeIncrementHighWatermark(candidate);
                                        if (group.highWatermark() < candidate) {
                                            regressions.incrementAndGet();
                                        }
                                    }
                                    return null;
                                }));
            }
            start.countDown();
            for (Future<?> writer : writers) {
                writer.get();
            }
            stop.set(true);
            observer.get();
        } finally {
            executor.shutdownNow();
        }
        assertThat(regressions.get()).isEqualTo(0L);
        assertThat(group.highWatermark()).isEqualTo(1000L);
    }

    @Test
    void testRestartOfAGroupThatAdvancedButHoldsNoRows() throws Exception {
        // base rows [0, 40) were removed by retention: the log storage starts at 40
        logTablet.truncateFullyAndStartAt(40L);
        logTablet.appendAsLeader(rows(40, 60));
        logTablet.updateHighWatermark(60L);
        // the leader advances the group to 40 (lazily, on an append); it holds no row
        assertThat(logTablet.appendColumnsAsLeader(GROUP, rows(0, 10), 0L).isDuplicated()).isTrue();
        ColumnGroupLog group = logTablet.getColumnGroupLog(GROUP);
        assertThat(group.logStartOffset()).isEqualTo(40L);
        assertThat(group.logEndOffset()).isEqualTo(40L);
        assertThat(group.segments()).isEmpty();
        logTablet.flush(true);
        logTablet.close();

        // the group directory is empty, so the reloaded group log starts from 0 again...
        logTablet = createLogTablet(true);
        logTablet.updateHighWatermark(60L);
        group = logTablet.getColumnGroupLog(GROUP);
        assertThat(group).isNotNull();
        assertThat(group.logEndOffset()).isEqualTo(0L);
        assertThat(logTablet.getColumnGroupLocalLogEndOffset(GROUP)).isEqualTo(0L);
        // ...but what the leader exposes and accepts is unchanged: offsets below the log
        // storage start are complete, the next rows are expected at 40
        assertThat(logTablet.getColumnGroupHighWatermark(GROUP)).isEqualTo(40L);
        assertThat(logTablet.getColumnGroupLogEndOffset(GROUP)).isEqualTo(40L);
        assertThatThrownBy(() -> logTablet.appendColumnsAsLeader(GROUP, rows(45, 50), 45L))
                .isInstanceOf(InvalidColumnGroupOffsetException.class)
                .satisfies(
                        e ->
                                assertThat(
                                                ((InvalidColumnGroupOffsetException) e)
                                                        .getExpectedSourceOffset())
                                        .isEqualTo(40L));
        logTablet.appendColumnsAsLeader(GROUP, rows(40, 50), 40L);
        assertThat(group.logStartOffset()).isEqualTo(40L);
        assertThat(group.logEndOffset()).isEqualTo(50L);
    }

    @Test
    void testLakeStartOffsetDoesNotMoveColumnGroups() throws Exception {
        // a lake-enabled table: [0, 40) only survives in the lake, the log itself (local and
        // remote) starts at 40
        logTablet.truncateFullyAndStartAt(40L);
        logTablet.appendAsLeader(rows(40, 60));
        logTablet.updateHighWatermark(60L);
        logTablet.updateLakeLogStartOffset(0L);
        assertThat(logTablet.logStartOffset()).isEqualTo(0L);
        assertThat(logTablet.logStartOffsetExcludingLake()).isEqualTo(40L);

        // The rows below 40 can no longer be enriched (their base rows are not in log storage),
        // so they count as complete: readers of the group are not stuck behind them and the
        // group expects its next rows at 40. With min(local, remote, lake) the group would wait
        // at 0 forever.
        assertThat(logTablet.getColumnGroupHighWatermark(GROUP)).isEqualTo(40L);
        assertThat(logTablet.getColumnGroupLogEndOffset(GROUP)).isEqualTo(40L);
        assertThat(logTablet.appendColumnsAsLeader(GROUP, rows(0, 10), 0L).isDuplicated()).isTrue();
        logTablet.appendColumnsAsLeader(GROUP, rows(40, 50), 40L);
        assertThat(logTablet.getColumnGroupLocalLogEndOffset(GROUP)).isEqualTo(50L);

        // and a lake start offset that moves (or is loaded late) changes nothing
        logTablet.updateLakeLogStartOffset(45L);
        assertThat(logTablet.logStartOffsetExcludingLake()).isEqualTo(40L);
        assertThat(logTablet.getColumnGroupLogEndOffset(GROUP)).isEqualTo(50L);
        // rows tiered to remote storage and deleted locally still count as stored
        logTablet.updateRemoteLogOffsets(40L, -1L, -1L);
        logTablet.truncateFullyAndStartAt(60L);
        assertThat(logTablet.localLogStartOffset()).isEqualTo(60L);
        assertThat(logTablet.logStartOffsetExcludingLake()).isEqualTo(40L);
    }

    @Test
    void testRangeReadReportsItsEndAndHonoursTheByteBudget() throws Exception {
        // 200 one-row batches over many segments
        appendBase(200);
        for (int i = 0; i < 200; i++) {
            logTablet.appendColumnsAsLeader(GROUP, rows(i, i + 1), i);
        }
        ColumnGroupLog group = logTablet.getColumnGroupLog(GROUP);
        assertThat(group.segments().size()).isGreaterThan(3);
        int batchSize = group.readRange(0L, 0L, Integer.MAX_VALUE).getRecords().sizeInBytes();
        assertThat(batchSize).isGreaterThan(0);

        Random random = new Random(7);
        for (int round = 0; round < 300; round++) {
            int start = random.nextInt(200);
            int end = start + random.nextInt(200 - start);
            int maxBatches = 1 + random.nextInt(60);
            // a budget that is not a multiple of the batch size, and sometimes below one batch
            int budget = round % 10 == 0 ? 1 : maxBatches * batchSize + batchSize / 2;
            ColumnGroupLog.ReadResult result = group.readRange(start, end, budget);

            int expectedBatches = round % 10 == 0 ? 1 : Math.min(end - start + 1, maxBatches);
            List<long[]> ranges = batchRanges(result.getRecords());
            assertThat(ranges).hasSize(expectedBatches);
            for (int i = 0; i < expectedBatches; i++) {
                assertThat(ranges.get(i)).containsExactly(start + i, start + i);
            }
            // whole batches only, at least one, never more than the budget allows
            assertThat(result.getRecords().sizeInBytes()).isEqualTo(expectedBatches * batchSize);
            assertThat(result.getNextOffset()).isEqualTo((long) start + expectedBatches);
        }

        // nothing to read: the result ends where it started
        assertThat(group.readRange(200L, 250L, Integer.MAX_VALUE).getNextOffset()).isEqualTo(200L);
        assertThat(group.readRange(50L, 40L, Integer.MAX_VALUE).getRecords().sizeInBytes())
                .isEqualTo(0);
    }

    @Test
    void testReadersAreNeverSentABatchStraddlingTheWatermark() throws Exception {
        appendBase(30);
        logTablet.appendColumnsAsLeader(GROUP, rows(0, 10), 0L);
        logTablet.appendColumnsAsLeader(GROUP, rows(10, 20), 10L);
        logTablet.appendColumnsAsLeader(GROUP, rows(20, 30), 20L);
        ColumnGroupLog group = logTablet.getColumnGroupLog(GROUP);

        // the watermark on a batch boundary: everything below it
        ColumnGroupLog.ReadResult aligned =
                ColumnGroupReads.readBelow(group, 0L, 19L, 20L, Integer.MAX_VALUE);
        assertThat(batchRanges(aligned.getRecords()))
                .containsExactly(new long[] {0, 9}, new long[] {10, 19});
        // A watermark inside the batch [10, 19]. This does not happen (followers hold whole
        // batches), but a reader emits every row it is sent, so the batch must not go out.
        ColumnGroupLog.ReadResult straddling =
                ColumnGroupReads.readBelow(group, 0L, 14L, 15L, Integer.MAX_VALUE);
        assertThat(batchRanges(straddling.getRecords())).containsExactly(new long[] {0, 9});
        assertThat(straddling.getNextOffset()).isEqualTo(10L);
        // nothing at all when the first batch already straddles
        ColumnGroupLog.ReadResult nothing =
                ColumnGroupReads.readBelow(group, 10L, 14L, 15L, Integer.MAX_VALUE);
        assertThat(nothing.getRecords().sizeInBytes()).isEqualTo(0);

        // the same through the range a client fetch is planned with
        group.maybeIncrementHighWatermark(15L);
        assertThat(logTablet.getColumnGroupHighWatermark(GROUP)).isEqualTo(15L);
        ColumnGroupReads.ClientRange range =
                ColumnGroupReads.clientRange(
                        logTablet, Collections.singletonList(GROUP), 0L, Integer.MAX_VALUE);
        assertThat(range.endOffset()).isEqualTo(10L);
        assertThat(
                        batchRanges(
                                ColumnGroupReads.readForRemoteBase(
                                                logTablet,
                                                Collections.singletonList(GROUP),
                                                0L,
                                                Integer.MAX_VALUE)
                                        .get(GROUP)
                                        .getRecords()))
                .containsExactly(new long[] {0, 9});
        // a reader at 10 gets nothing and is at the end of what it may read
        assertThat(
                        ColumnGroupReads.clientRange(
                                        logTablet,
                                        Collections.singletonList(GROUP),
                                        10L,
                                        Integer.MAX_VALUE)
                                .endOffset())
                .isEqualTo(10L);
    }

    @Test
    void testBaseRollAndGroupRollFlushGroupSegmentsOffTheAppendPath() throws Exception {
        appendBase(10);
        logTablet.appendColumnsAsLeader(GROUP, rows(0, 10), 0L);
        ColumnGroupLog group = logTablet.getColumnGroupLog(GROUP);
        // appended, not flushed: nothing has rolled yet
        assertThat(group.logEndOffset()).isEqualTo(10L);
        assertThat(group.flushedOffset()).isEqualTo(0L);

        // base rows until the base log rolls (2kb segments): the roll schedules a flush of the
        // base log, which takes the active group segment along
        int baseSegments = logTablet.logSegments().size();
        while (logTablet.logSegments().size() == baseSegments) {
            appendBase(10);
        }
        retry(Duration.ofSeconds(30), () -> assertThat(group.flushedOffset()).isEqualTo(10L));

        // group rows until the group log rolls: the rolled group segment is flushed by the
        // scheduler, the new active one is not
        int groupSegments = group.segments().size();
        long next = 10L;
        long base = logTablet.localLogEndOffset();
        while (group.segments().size() == groupSegments) {
            assertThat(next + 10).isLessThanOrEqualTo(base);
            logTablet.appendColumnsAsLeader(GROUP, rows((int) next, (int) next + 10), next);
            next += 10;
        }
        List<LogSegment> segments = group.segments();
        long activeBaseOffset = segments.get(segments.size() - 1).getBaseOffset();
        assertThat(activeBaseOffset).isGreaterThan(10L);
        retry(
                Duration.ofSeconds(30),
                () -> assertThat(group.flushedOffset()).isGreaterThanOrEqualTo(activeBaseOffset));
        // a clean shutdown flushes the rest
        logTablet.flush(true);
        assertThat(group.flushedOffset()).isEqualTo(group.logEndOffset());
    }

    @Test
    void testUncleanShutdownDropsGroupSegmentsAfterALostTail() throws Exception {
        appendBase(200);
        for (int i = 0; i < 200; i += 10) {
            logTablet.appendColumnsAsLeader(GROUP, rows(i, i + 10), i);
        }
        ColumnGroupLog group = logTablet.getColumnGroupLog(GROUP);
        List<LogSegment> segments = group.segments();
        assertThat(segments.size()).isGreaterThan(2);
        // the first segment loses its last batch (a rolled segment whose flush never ran)
        long secondBaseOffset = segments.get(1).getBaseOffset();
        File firstFile = segments.get(0).getFileLogRecords().file();
        logTablet.flush(true);
        logTablet.close();
        try (FileChannel channel = FileChannel.open(firstFile.toPath(), StandardOpenOption.WRITE)) {
            channel.truncate(channel.size() - 20);
        }

        logTablet = createLogTablet(false);
        group = logTablet.getColumnGroupLog(GROUP);
        // the log stays contiguous: it ends where the first segment's valid rows end
        assertThat(group.segments()).hasSize(1);
        assertThat(group.logStartOffset()).isEqualTo(0L);
        assertThat(group.logEndOffset()).isEqualTo(secondBaseOffset - 10);
        logTablet.updateHighWatermark(200L);
        long end = group.logEndOffset();
        logTablet.appendColumnsAsLeader(GROUP, rows((int) end, (int) end + 10), end);
        assertThat(group.logEndOffset()).isEqualTo(end + 10);
    }

    @Test
    void testDropRemovesTheGroupLogs() throws Exception {
        appendBase(30);
        logTablet.appendColumnsAsLeader(GROUP, rows(0, 30), 0L);
        File groupDir =
                logTablet
                        .getColumnGroupLog(GROUP)
                        .segments()
                        .get(0)
                        .getFileLogRecords()
                        .file()
                        .getParentFile();
        assertThat(groupDir).isDirectory();

        logTablet.drop();
        logTablet = null;
        assertThat(groupDir).doesNotExist();
        assertThat(logDir).doesNotExist();
    }

    private ByteBuffer groupBytes(long from, long to) throws Exception {
        LogRecords records = logTablet.readColumnGroup(GROUP, from, to, Integer.MAX_VALUE);
        ByteBuffer buffer = ((BytesViewLogRecords) records).getBytesView().getByteBuf().nioBuffer();
        ByteBuffer copy = ByteBuffer.allocate(buffer.remaining());
        copy.put(buffer);
        copy.flip();
        return copy;
    }

    private static List<Object[]> objects(int from, int toExclusive) {
        List<Object[]> objects = new ArrayList<>();
        for (int i = from; i < toExclusive; i++) {
            objects.add(new Object[] {i, "row-" + i});
        }
        return objects;
    }
}
