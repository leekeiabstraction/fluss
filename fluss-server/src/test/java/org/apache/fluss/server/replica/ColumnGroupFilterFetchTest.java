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
import org.apache.fluss.row.BinaryString;
import org.apache.fluss.row.arrow.ArrowWriter;
import org.apache.fluss.row.arrow.ArrowWriterPool;
import org.apache.fluss.rpc.entity.FetchLogResultForBucket;
import org.apache.fluss.rpc.entity.ProduceLogColumnsResultForBucket;
import org.apache.fluss.rpc.entity.ProduceLogResultForBucket;
import org.apache.fluss.rpc.messages.FetchLogRequest;
import org.apache.fluss.rpc.messages.PbFetchLogReqForBucket;
import org.apache.fluss.rpc.util.PredicateMessageUtils;
import org.apache.fluss.server.entity.ColumnGroupWriteData;
import org.apache.fluss.server.entity.FetchReqInfo;
import org.apache.fluss.server.entity.NotifyLeaderAndIsrData;
import org.apache.fluss.server.log.FetchParamsBuilder;
import org.apache.fluss.server.log.FilterInfo;
import org.apache.fluss.server.utils.ServerRpcMessageUtils;
import org.apache.fluss.server.zk.data.LeaderAndIsr;
import org.apache.fluss.shaded.arrow.org.apache.arrow.memory.BufferAllocator;
import org.apache.fluss.shaded.arrow.org.apache.arrow.memory.RootAllocator;
import org.apache.fluss.types.DataTypes;
import org.apache.fluss.types.RowType;

import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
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
 * Leader-side tests of client fetches that combine a record batch filter with a projection that
 * touches column groups (FIP-45), and of the request fields a reader announces held rows with.
 */
class ColumnGroupFilterFetchTest extends ReplicaTestBase {

    private static final String GROUP = "geo";
    private static final long TABLE_ID = 250041L;
    private static final TablePath TABLE_PATH =
            TablePath.of("test_db_1", "test_column_group_filter_table");

    /**
     * The group column lies between the base columns: the base row is (a, seq), so a filter on
     * "seq" (column 2 of the table) is one on column 1 of the base batches.
     */
    private static final Schema SCHEMA =
            Schema.newBuilder()
                    .column("a", DataTypes.INT())
                    .column("geo", DataTypes.STRING())
                    .columnGroup(GROUP)
                    .column("seq", DataTypes.INT())
                    .build();

    private static final int SEQ = 2;
    private static final int TOTAL = 60;

    private final TableBucket tb = new TableBucket(TABLE_ID, 0);

    /** Base batches of ten rows with seq = offset, and the whole column group in one batch. */
    private void writeRows() throws Exception {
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
        for (int i = 0; i < TOTAL; i += 10) {
            CompletableFuture<List<ProduceLogResultForBucket>> future = new CompletableFuture<>();
            replicaManager.appendRecordsToLog(
                    20000,
                    1,
                    Collections.singletonMap(tb, baseRowsWithStatistics(i, 10)),
                    null,
                    future::complete);
            assertThat(future.get().get(0).succeeded()).isTrue();
        }
        List<Object[]> geo = new ArrayList<>();
        for (int i = 0; i < TOTAL; i++) {
            geo.add(new Object[] {i, "geo" + i});
        }
        CompletableFuture<ProduceLogColumnsResultForBucket> appended = new CompletableFuture<>();
        replicaManager.appendColumnsToLog(
                20000,
                1,
                GROUP,
                Collections.singletonMap(
                        tb, new ColumnGroupWriteData(0, genMemoryLogRecordsByObject(geo))),
                results -> appended.complete(results.get(0)));
        assertThat(appended.get().succeeded()).isTrue();
    }

    @Test
    void testFilterIsEvaluatedOnTheBaseRow() throws Exception {
        writeRows();
        PredicateBuilder builder = new PredicateBuilder(SCHEMA.getRowType());

        // seq >= 40: the batches before are dropped, the group batch comes whole
        FetchLogResultForBucket result = fetch(0L, builder.greaterOrEqual(SEQ, 40), -1L, null);
        assertThat(batchRanges(result.recordsOrEmpty()))
                .containsExactly(new long[] {40, 49}, new long[] {50, 59});
        assertThat(batchRanges(result.columnGroups().get(GROUP).getRecords()))
                .containsExactly(new long[] {0, 59});

        // seq < 20: the batches behind are dropped and the reader is told up to where
        result = fetch(0L, builder.lessThan(SEQ, 20), -1L, null);
        assertThat(batchRanges(result.recordsOrEmpty()))
                .containsExactly(new long[] {0, 9}, new long[] {10, 19});
        assertThat(result.getFilteredEndOffset()).isEqualTo(TOTAL);
        assertThat(batchRanges(result.columnGroups().get(GROUP).getRecords()))
                .containsExactly(new long[] {0, 59});

        // a filter on a column of a column group cannot be decided from base batches: nothing
        // is dropped
        result = fetch(0L, builder.equal(1, BinaryString.fromString("geo7")), -1L, null);
        assertThat(batchRanges(result.recordsOrEmpty())).hasSize(6);
        assertThat(result.hasFilteredEndOffset()).isFalse();
        // nor is a filter that only partly lies on base columns
        result =
                fetch(
                        0L,
                        PredicateBuilder.and(
                                builder.lessThan(SEQ, 20),
                                builder.equal(1, BinaryString.fromString("geo7"))),
                        -1L,
                        null);
        assertThat(batchRanges(result.recordsOrEmpty())).hasSize(6);
    }

    @Test
    void testFilteredRunIsAnsweredAtOnceToAReaderHoldingRows() throws Exception {
        writeRows();
        Predicate filter = new PredicateBuilder(SCHEMA.getRowType()).lessThan(SEQ, 20);

        // A reader that emitted [0, 20) and holds the rest of the group batch. Every base batch
        // from 20 on is dropped by the filter: the response has no records of either stream,
        // only the offset up to which the base rows do not match. It is answered at once
        // although the fetch asks for a minimum and would wait a minute (the reader moves on to
        // that offset; treated as "nothing" it was answered and repeated in a loop).
        long start = System.nanoTime();
        FetchLogResultForBucket result = fetch(20L, filter, -1L, 60L);
        assertThat(result.recordsOrEmpty().sizeInBytes()).isEqualTo(0);
        assertThat(result.getFilteredEndOffset()).isEqualTo(TOTAL);
        assertThat(result.columnGroups().get(GROUP).getRecords().sizeInBytes()).isEqualTo(0);
        // the same for a reader that holds nothing
        result = fetch(20L, filter, -1L, null);
        assertThat(result.recordsOrEmpty().sizeInBytes()).isEqualTo(0);
        assertThat(result.getFilteredEndOffset()).isEqualTo(TOTAL);
        assertThat(System.nanoTime() - start).isLessThan(TimeUnit.SECONDS.toNanos(20));

        // A reader that holds the base rows [5, 10): the base read starts where they end, with
        // the filter, and the group rows come from its position.
        result = fetch(5L, filter, 10L, null);
        assertThat(batchRanges(result.recordsOrEmpty())).containsExactly(new long[] {10, 19});
        assertThat(result.getFilteredEndOffset()).isEqualTo(TOTAL);
        assertThat(batchRanges(result.columnGroups().get(GROUP).getRecords()))
                .containsExactly(new long[] {0, 59});

        // and one whose held base rows are all the filter lets through: the group rows for
        // them, and the offset to go on from
        result = fetch(15L, filter, 20L, null);
        assertThat(result.recordsOrEmpty().sizeInBytes()).isEqualTo(0);
        assertThat(result.getFilteredEndOffset()).isEqualTo(TOTAL);
        assertThat(batchRanges(result.columnGroups().get(GROUP).getRecords()))
                .containsExactly(new long[] {0, 59});
    }

    @Test
    void testBytesOutCountsTheColumnGroupRecords() throws Exception {
        writeRows();
        long before = replicaManager.getServerMetricGroup().bytesOut().getCount();
        // everything passes: six base batches and the group batch
        FetchLogResultForBucket result =
                fetch(
                        0L,
                        new PredicateBuilder(SCHEMA.getRowType()).lessThan(SEQ, 9_999),
                        -1L,
                        null);
        int baseBytes = result.recordsOrEmpty().sizeInBytes();
        int groupBytes = result.columnGroups().get(GROUP).getRecords().sizeInBytes();
        assertThat(baseBytes).isPositive();
        assertThat(groupBytes).isPositive();
        assertThat(replicaManager.getServerMetricGroup().bytesOut().getCount() - before)
                .isEqualTo(baseBytes + groupBytes);
    }

    @Test
    void testHeldRowsAndFollowerCursorsAreSeparateRequestFields() {
        // a request that carries both a follower cursor and held rows for the bucket
        FetchLogRequest request = new FetchLogRequest().setMaxBytes(1024);
        PbFetchLogReqForBucket bucketReq =
                request.addTablesReq()
                        .setTableId(TABLE_ID)
                        .setProjectionPushdownEnabled(false)
                        .addBucketsReq()
                        .setBucketId(0)
                        .setFetchOffset(20L)
                        .setMaxFetchBytes(1024)
                        .setBaseHeldEndOffset(30L);
        bucketReq.addColumnGroupFetche().setGroupName(GROUP).setFetchOffset(7L);
        bucketReq.addColumnGroupsHeld().setGroupName(GROUP).setHeldEndOffset(60L);

        // from a reader: the held rows count, the follower cursor is ignored
        request.setFollowerServerId(-1);
        FetchReqInfo fromReader = ServerRpcMessageUtils.getFetchLogData(request).get(tb);
        assertThat(fromReader.getColumnGroupFetchOffsets()).isEmpty();
        assertThat(fromReader.getColumnGroupHeldEndOffsets())
                .isEqualTo(Collections.singletonMap(GROUP, 60L));
        assertThat(fromReader.getBaseHeldEndOffset()).isEqualTo(30L);

        // from a follower: its cursor counts, what a reader would say is ignored
        request.setFollowerServerId(2);
        FetchReqInfo fromFollower = ServerRpcMessageUtils.getFetchLogData(request).get(tb);
        assertThat(fromFollower.getColumnGroupFetchOffsets())
                .isEqualTo(Collections.singletonMap(GROUP, 7L));
        assertThat(fromFollower.getColumnGroupHeldEndOffsets()).isEmpty();
        assertThat(fromFollower.getBaseHeldEndOffset()).isEqualTo(-1L);
    }

    // ------------------------------------------------------------------------------------------

    /**
     * A fetch of all columns with a filter, by a reader that holds the base rows up to {@code
     * baseHeldEndOffset} (-1 for none) and the group rows up to {@code groupHeldEndOffset} (null
     * for none). It asks for a minimum of bytes and would wait a minute for them.
     */
    private FetchLogResultForBucket fetch(
            long offset, Predicate filter, long baseHeldEndOffset, Long groupHeldEndOffset)
            throws Exception {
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
                        .withMaxWaitMs(60_000)
                        .withTableFilterInfoMap(filters)
                        .build(),
                Collections.singletonMap(
                        tb,
                        new FetchReqInfo(
                                TABLE_ID,
                                offset,
                                Integer.MAX_VALUE,
                                null,
                                Collections.emptyMap(),
                                Collections.emptyMap(),
                                baseHeldEndOffset,
                                groupHeldEndOffset == null
                                        ? Collections.emptyMap()
                                        : Collections.singletonMap(GROUP, groupHeldEndOffset))),
                null,
                results -> future.complete(results.get(tb)));
        FetchLogResultForBucket result = future.get(30, TimeUnit.SECONDS);
        assertThat(result.succeeded()).isTrue();
        return result;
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
