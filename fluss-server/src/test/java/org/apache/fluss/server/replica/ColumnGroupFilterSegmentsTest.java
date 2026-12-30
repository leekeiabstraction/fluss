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

package org.apache.fluss.server.replica;

import org.apache.fluss.config.ConfigOptions;
import org.apache.fluss.config.Configuration;
import org.apache.fluss.config.MemorySize;
import org.apache.fluss.memory.ManagedPagedOutputView;
import org.apache.fluss.memory.TestingMemorySegmentPool;
import org.apache.fluss.metadata.PhysicalTablePath;
import org.apache.fluss.metadata.Schema;
import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.metadata.TablePath;
import org.apache.fluss.predicate.Predicate;
import org.apache.fluss.predicate.PredicateBuilder;
import org.apache.fluss.record.ChangeType;
import org.apache.fluss.record.LogRecordBatch;
import org.apache.fluss.record.LogRecordBatchStatisticsCollector;
import org.apache.fluss.record.LogRecords;
import org.apache.fluss.record.MemoryLogRecords;
import org.apache.fluss.record.MemoryLogRecordsArrowBuilder;
import org.apache.fluss.row.arrow.ArrowWriter;
import org.apache.fluss.row.arrow.ArrowWriterPool;
import org.apache.fluss.rpc.entity.FetchLogResultForBucket;
import org.apache.fluss.rpc.entity.ProduceLogColumnsResultForBucket;
import org.apache.fluss.rpc.entity.ProduceLogResultForBucket;
import org.apache.fluss.rpc.util.PredicateMessageUtils;
import org.apache.fluss.server.entity.ColumnGroupWriteData;
import org.apache.fluss.server.entity.FetchReqInfo;
import org.apache.fluss.server.entity.NotifyLeaderAndIsrData;
import org.apache.fluss.server.log.FetchParamsBuilder;
import org.apache.fluss.server.log.FilterInfo;
import org.apache.fluss.server.log.LogSegment;
import org.apache.fluss.server.zk.data.LeaderAndIsr;
import org.apache.fluss.shaded.arrow.org.apache.arrow.memory.BufferAllocator;
import org.apache.fluss.shaded.arrow.org.apache.arrow.memory.RootAllocator;
import org.apache.fluss.types.DataTypes;
import org.apache.fluss.types.RowType;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.TreeSet;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

import static org.apache.fluss.compression.ArrowCompressionInfo.DEFAULT_COMPRESSION;
import static org.apache.fluss.record.LogRecordBatchFormat.LOG_MAGIC_VALUE_V2;
import static org.apache.fluss.server.coordinator.CoordinatorContext.INITIAL_COORDINATOR_EPOCH;
import static org.apache.fluss.server.zk.data.LeaderAndIsr.INITIAL_BUCKET_EPOCH;
import static org.apache.fluss.server.zk.data.LeaderAndIsr.INITIAL_LEADER_EPOCH;
import static org.apache.fluss.testutils.DataTestUtils.genMemoryLogRecordsByObject;
import static org.apache.fluss.testutils.DataTestUtils.row;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * Leader-side tests of a record batch filter on a reader of column groups (FIP-45) when the log has
 * several segments and the column group lags: the filtered read must not go beyond the range the
 * response covers, or base rows that were never looked at are skipped.
 */
class ColumnGroupFilterSegmentsTest extends ReplicaTestBase {

    private static final String GROUP = "geo";
    private static final long TABLE_ID = 250042L;
    private static final TablePath TABLE_PATH =
            TablePath.of("test_db_1", "test_column_group_filter_segments_table");

    private static final Schema SCHEMA =
            Schema.newBuilder()
                    .column("a", DataTypes.INT())
                    .column("geo", DataTypes.STRING())
                    .columnGroup(GROUP)
                    .column("seq", DataTypes.INT())
                    .build();

    private static final int SEQ = 2;
    private static final int BATCH = 10;
    private static final int TOTAL = 200;

    private final TableBucket tb = new TableBucket(TABLE_ID, 0);

    @Override
    protected Configuration getServerConf() {
        Configuration conf = super.getServerConf();
        // a few base batches per segment
        conf.set(ConfigOptions.LOG_SEGMENT_FILE_SIZE, MemorySize.parse("2kb"));
        return conf;
    }

    /**
     * Base batches of ten rows with seq = offset over several segments; the column group has the
     * rows below {@code enriched}.
     *
     * @return the base offset of the second segment
     */
    private long writeRows(int enriched) throws Exception {
        return writeRows(enriched, enriched);
    }

    /** The same with the column group written in batches of {@code groupBatchRows} rows. */
    private long writeRows(int enriched, int groupBatchRows) throws Exception {
        registerTableInZkClient(
                TABLE_PATH, SCHEMA, TABLE_ID, Collections.emptyList(), Collections.emptyMap());
        makeLeaderAndFollower(
                Collections.singletonList(
                        new NotifyLeaderAndIsrData(
                                PhysicalTablePath.of(TABLE_PATH),
                                tb,
                                Collections.singletonList(TABLET_SERVER_ID),
                                new LeaderAndIsr(
                                        TABLET_SERVER_ID,
                                        INITIAL_LEADER_EPOCH,
                                        Collections.singletonList(TABLET_SERVER_ID),
                                        Collections.emptyList(),
                                        INITIAL_COORDINATOR_EPOCH,
                                        INITIAL_BUCKET_EPOCH))));
        for (int i = 0; i < TOTAL; i += BATCH) {
            CompletableFuture<List<ProduceLogResultForBucket>> future = new CompletableFuture<>();
            replicaManager.appendRecordsToLog(
                    20000,
                    1,
                    Collections.singletonMap(tb, baseRowsWithStatistics(i, BATCH)),
                    null,
                    future::complete);
            assertThat(future.get().get(0).succeeded()).isTrue();
        }
        for (int i = 0; i < enriched; i += groupBatchRows) {
            appendGroup(i, Math.min(enriched, i + groupBatchRows));
        }
        List<LogSegment> segments =
                replicaManager.getReplicaOrException(tb).getLogTablet().logSegments();
        // the layout the tests need: the first segment has batches behind the enriched rows,
        // and there are segments behind it
        assertThat(segments.size()).isGreaterThanOrEqualTo(3);
        long secondSegment = segments.get(1).getBaseOffset();
        if (enriched < TOTAL) {
            assertThat(secondSegment).isGreaterThanOrEqualTo(enriched + 2L * BATCH);
        }
        return secondSegment;
    }

    private void appendGroup(int from, int toExclusive) throws Exception {
        List<Object[]> geo = new ArrayList<>();
        for (int i = from; i < toExclusive; i++) {
            geo.add(new Object[] {i, "geo" + i});
        }
        CompletableFuture<ProduceLogColumnsResultForBucket> appended = new CompletableFuture<>();
        replicaManager.appendColumnsToLog(
                20000,
                1,
                GROUP,
                Collections.singletonMap(
                        tb, new ColumnGroupWriteData(from, genMemoryLogRecordsByObject(geo))),
                results -> appended.complete(results.get(0)));
        assertThat(appended.get().succeeded()).isTrue();
    }

    @Test
    void testFilteredReadStopsAtTheEndOfTheRange() throws Exception {
        // the group has the first base batch only; the watermark lies in the first segment
        long secondSegment = writeRows(BATCH);
        // drops everything below the watermark, matches everything behind it
        Predicate filter = new PredicateBuilder(SCHEMA.getRowType()).greaterOrEqual(SEQ, BATCH);

        // The response covers [0, 10). Its base batch is dropped by the filter: the reader is
        // told so, and nothing else. In particular no base batch of a later segment, which
        // would move the reader over the rows in between that nobody looked at.
        FetchLogResultForBucket result = fetch(0L, filter, 500).get(30, TimeUnit.SECONDS);
        assertThat(batchRanges(result.recordsOrEmpty()))
                .as("second segment starts at %s", secondSegment)
                .isEmpty();
        assertThat(result.getFilteredEndOffset()).isEqualTo(BATCH);

        // the group catches up: a reader that follows the responses gets every base batch
        // that matches, once
        appendGroup(BATCH, TOTAL);
        List<long[]> received = new ArrayList<>();
        long position = 0;
        int fetches = 0;
        while (position < TOTAL && fetches++ < 1000) {
            result = fetch(position, filter, 500).get(30, TimeUnit.SECONDS);
            for (long[] range : batchRanges(result.recordsOrEmpty())) {
                assertThat(range[0]).isGreaterThanOrEqualTo(position);
                received.add(range);
                position = range[1] + 1;
            }
            if (result.hasFilteredEndOffset()) {
                position = Math.max(position, result.getFilteredEndOffset());
            }
        }
        List<long[]> expected = new ArrayList<>();
        for (long i = BATCH; i < TOTAL; i += BATCH) {
            expected.add(new long[] {i, i + BATCH - 1});
        }
        assertThat(received).containsExactlyElementsOf(expected);
    }

    @Test
    void testFilteredEndOffsetStaysInTheRangeWhenNothingMatches() throws Exception {
        writeRows(BATCH);
        Predicate nothing = new PredicateBuilder(SCHEMA.getRowType()).greaterOrEqual(SEQ, 9_999);
        // not the end of a later segment, nor the end of the log
        FetchLogResultForBucket result = fetch(0L, nothing, 500).get(30, TimeUnit.SECONDS);
        assertThat(result.recordsOrEmpty().sizeInBytes()).isEqualTo(0);
        assertThat(result.getFilteredEndOffset()).isEqualTo(BATCH);

        // and matches that only exist beyond the range are not returned either
        Predicate late = new PredicateBuilder(SCHEMA.getRowType()).greaterOrEqual(SEQ, 150);
        result = fetch(0L, late, 500).get(30, TimeUnit.SECONDS);
        assertThat(batchRanges(result.recordsOrEmpty())).isEmpty();
        assertThat(result.getFilteredEndOffset()).isEqualTo(BATCH);
    }

    @Test
    void testReaderMovedBeyondTheWatermarkByAFilteredBatchWaitsAndIsWoken() throws Exception {
        // the watermark lies in the middle of the second base batch
        writeRows(BATCH + 5);
        Predicate filter = new PredicateBuilder(SCHEMA.getRowType()).greaterOrEqual(SEQ, 50);

        // base batches are never split: the batch [10, 20) is looked at as a whole and
        // dropped, so the reader is moved to 20, beyond the watermark at 15
        FetchLogResultForBucket result = fetch(0L, filter, 500).get(30, TimeUnit.SECONDS);
        assertThat(result.recordsOrEmpty().sizeInBytes()).isEqualTo(0);
        assertThat(result.getFilteredEndOffset()).isEqualTo(2L * BATCH);

        // there it waits
        CompletableFuture<FetchLogResultForBucket> parked = fetch(2L * BATCH, filter, 60_000);
        Thread.sleep(500);
        assertThat(parked).isNotDone();
        // a watermark that is still below its position does not wake it
        appendGroup(BATCH + 5, BATCH + 8);
        Thread.sleep(300);
        assertThat(parked).isNotDone();

        // until the group passes its position
        appendGroup(BATCH + 8, TOTAL);
        result = parked.get(30, TimeUnit.SECONDS);
        List<long[]> ranges = batchRanges(result.recordsOrEmpty());
        assertThat(ranges).isNotEmpty();
        assertThat(ranges.get(0)).containsExactly(50, 59);
        assertThat(batchRanges(result.columnGroups().get(GROUP).getRecords())).isNotEmpty();
    }

    /**
     * A reader that follows the fetch protocol reads the table with a filter that lets three
     * separate runs of base batches through, for several sizes of group batches and of the fetch.
     * Whatever the sizes: it returns exactly the rows that match, every base and group batch
     * arrives once, no group batch arrives that has no row of a base batch that matched, what the
     * reader holds of the base log between two fetches follows without a gap, and it gets there in
     * a bounded number of fetches.
     */
    @ParameterizedTest
    @CsvSource({
        "5, 1",
        "5, 400",
        "5, 1000000",
        "10, 1",
        "10, 1000000",
        "25, 1",
        "25, 400",
        "25, 1000000",
        "200, 1",
        "200, 400",
        "200, 1000000"
    })
    void testReaderGetsOnlyTheGroupBatchesOfBaseBatchesThatPass(int groupBatchRows, int maxBytes)
            throws Exception {
        writeRows(TOTAL, groupBatchRows);
        PredicateBuilder builder = new PredicateBuilder(SCHEMA.getRowType());
        Predicate filter =
                PredicateBuilder.or(
                        builder.between(SEQ, 30, 39),
                        builder.between(SEQ, 120, 139),
                        builder.between(SEQ, 190, 199));
        List<Long> expected = new ArrayList<>();
        for (long i = 30; i < 40; i++) {
            expected.add(i);
        }
        for (long i = 120; i < 140; i++) {
            expected.add(i);
        }
        for (long i = 190; i < 200; i++) {
            expected.add(i);
        }
        // the group batches that hold a row of those
        long neededGroupRows = 0;
        for (int i = 0; i < TOTAL; i += groupBatchRows) {
            for (long offset : expected) {
                if (offset >= i && offset < i + groupBatchRows) {
                    neededGroupRows += Math.min(groupBatchRows, TOTAL - i);
                    break;
                }
            }
        }

        List<Long> emitted = new ArrayList<>();
        ArrayDeque<Long> baseHeld = new ArrayDeque<>();
        TreeSet<Long> groupHeld = new TreeSet<>();
        long baseRowsReceived = 0;
        long groupRowsReceived = 0;
        long position = 0;
        int fetches = 0;
        while (position < TOTAL) {
            assertThat(++fetches).isLessThan(60);
            // what the reader says it holds: rows that follow one another from its position
            long baseHeldEnd = -1L;
            if (!baseHeld.isEmpty()) {
                assertThat(baseHeld.peekFirst()).isEqualTo(position);
                assertThat(baseHeld.peekLast() - baseHeld.peekFirst() + 1)
                        .as("held base rows follow one another")
                        .isEqualTo(baseHeld.size());
                baseHeldEnd = baseHeld.peekLast() + 1;
            }
            Long groupHeldEnd = null;
            if (groupHeld.contains(position)) {
                long end = position;
                while (groupHeld.contains(end)) {
                    end++;
                }
                assertThat(groupHeld.last())
                        .as("held group rows follow one another")
                        .isLessThan(end);
                groupHeldEnd = end;
            } else {
                groupHeld.clear();
            }
            FetchLogResultForBucket result =
                    fetch(position, filter, 300, maxBytes, baseHeldEnd, groupHeldEnd)
                            .get(30, TimeUnit.SECONDS);
            for (long[] range : batchRanges(result.recordsOrEmpty())) {
                for (long offset = range[0]; offset <= range[1]; offset++) {
                    assertThat(baseHeld.isEmpty() || baseHeld.peekLast() < offset).isTrue();
                    baseHeld.add(offset);
                    baseRowsReceived++;
                }
            }
            for (long[] range : batchRanges(result.columnGroups().get(GROUP).getRecords())) {
                boolean needed = false;
                for (long offset = range[0]; offset <= range[1]; offset++) {
                    assertThat(groupHeld.add(offset))
                            .as("group row %s sent twice", offset)
                            .isTrue();
                    needed |= expected.contains(offset);
                    groupRowsReceived++;
                }
                assertThat(needed)
                        .as("group batch [%s, %s] is needed", range[0], range[1])
                        .isTrue();
            }
            // emit while both streams have the row
            while (!baseHeld.isEmpty() && groupHeld.contains(baseHeld.peekFirst())) {
                long offset = baseHeld.pollFirst();
                emitted.add(offset);
                position = offset + 1;
            }
            if (!baseHeld.isEmpty()) {
                position = baseHeld.peekFirst();
            } else if (result.hasFilteredEndOffset()) {
                position = Math.max(position, result.getFilteredEndOffset());
            }
            groupHeld.headSet(position).clear();
        }
        assertThat(emitted).isEqualTo(expected);
        assertThat(baseRowsReceived).isEqualTo(expected.size());
        assertThat(groupRowsReceived).isEqualTo(neededGroupRows);
    }

    @Test
    void testNothingOfTheGroupIsSentWhenNoBaseBatchPasses() throws Exception {
        writeRows(TOTAL, 25);
        Predicate nothing = new PredicateBuilder(SCHEMA.getRowType()).greaterOrEqual(SEQ, 9_999);
        long position = 0;
        int fetches = 0;
        while (position < TOTAL) {
            assertThat(++fetches).isLessThan(20);
            FetchLogResultForBucket result =
                    fetch(position, nothing, 300).get(30, TimeUnit.SECONDS);
            assertThat(result.recordsOrEmpty().sizeInBytes()).isEqualTo(0);
            assertThat(result.columnGroups().get(GROUP).getRecords().sizeInBytes()).isEqualTo(0);
            assertThat(result.getFilteredEndOffset()).isGreaterThan(position);
            position = result.getFilteredEndOffset();
        }
        assertThat(position).isEqualTo(TOTAL);
    }

    // ------------------------------------------------------------------------------------------

    /** A fetch of all columns with a filter by a reader that holds nothing. */
    private CompletableFuture<FetchLogResultForBucket> fetch(
            long offset, Predicate filter, long maxWaitMs) {
        return fetch(offset, filter, maxWaitMs, Integer.MAX_VALUE, -1L, null);
    }

    /** The same with a fetch size, by a reader that holds rows up to the given ends. */
    private CompletableFuture<FetchLogResultForBucket> fetch(
            long offset,
            Predicate filter,
            long maxWaitMs,
            int maxBytes,
            long baseHeldEndOffset,
            Long groupHeldEndOffset) {
        Map<Long, FilterInfo> filters =
                Collections.singletonMap(
                        TABLE_ID,
                        new FilterInfo(
                                PredicateMessageUtils.toPbPredicate(filter, SCHEMA.getRowType()),
                                1));
        CompletableFuture<FetchLogResultForBucket> future = new CompletableFuture<>();
        replicaManager.fetchLogRecords(
                new FetchParamsBuilder(-1, Integer.MAX_VALUE)
                        .withMinFetchBytes(1)
                        .withMaxWaitMs(maxWaitMs)
                        .withTableFilterInfoMap(filters)
                        .build(),
                Collections.singletonMap(
                        tb,
                        new FetchReqInfo(
                                TABLE_ID,
                                offset,
                                maxBytes,
                                null,
                                Collections.emptyMap(),
                                Collections.emptyMap(),
                                baseHeldEndOffset,
                                groupHeldEndOffset == null
                                        ? Collections.emptyMap()
                                        : Collections.singletonMap(GROUP, groupHeldEndOffset))),
                null,
                results -> future.complete(results.get(tb)));
        return future.thenApply(
                result -> {
                    assertThat(result.succeeded()).isTrue();
                    return result;
                });
    }

    /** A base batch (a, seq) = (i, i) with statistics, as a writer of the table produces it. */
    private static MemoryLogRecords baseRowsWithStatistics(int from, int count) throws Exception {
        RowType rowType = SCHEMA.getBaseRowType();
        try (BufferAllocator allocator = new RootAllocator(Long.MAX_VALUE);
                ArrowWriterPool writerPool = new ArrowWriterPool(allocator)) {
            ArrowWriter writer =
                    writerPool.getOrCreateWriter(
                            1L, 1, Integer.MAX_VALUE, rowType, DEFAULT_COMPRESSION);
            int[] statsMapping = new int[rowType.getFieldCount()];
            for (int i = 0; i < statsMapping.length; i++) {
                statsMapping[i] = i;
            }
            MemoryLogRecordsArrowBuilder builder =
                    MemoryLogRecordsArrowBuilder.builder(
                            0L,
                            LOG_MAGIC_VALUE_V2,
                            1,
                            writer,
                            new ManagedPagedOutputView(new TestingMemorySegmentPool(10 * 1024)),
                            new LogRecordBatchStatisticsCollector(rowType, statsMapping));
            for (int i = from; i < from + count; i++) {
                builder.append(ChangeType.APPEND_ONLY, row(i, i));
            }
            builder.close();
            return MemoryLogRecords.pointToBytesView(builder.build());
        }
    }

    private static List<long[]> batchRanges(LogRecords records) {
        List<long[]> ranges = new ArrayList<>();
        for (LogRecordBatch batch : records.batches()) {
            ranges.add(new long[] {batch.baseLogOffset(), batch.lastLogOffset()});
        }
        return ranges;
    }
}
