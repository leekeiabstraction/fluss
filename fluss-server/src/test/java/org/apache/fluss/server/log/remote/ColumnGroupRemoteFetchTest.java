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

package org.apache.fluss.server.log.remote;

import org.apache.fluss.config.ConfigOptions;
import org.apache.fluss.exception.LogOffsetOutOfRangeException;
import org.apache.fluss.metadata.PhysicalTablePath;
import org.apache.fluss.metadata.Schema;
import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.metadata.TablePath;
import org.apache.fluss.record.LogRecordBatch;
import org.apache.fluss.record.LogRecords;
import org.apache.fluss.record.MemoryLogRecords;
import org.apache.fluss.rpc.entity.FetchLogResultForBucket;
import org.apache.fluss.rpc.entity.ProduceLogColumnsResultForBucket;
import org.apache.fluss.rpc.messages.NotifyRemoteLogOffsetsResponse;
import org.apache.fluss.rpc.protocol.FetchLogReadPreference;
import org.apache.fluss.server.entity.ColumnGroupWriteData;
import org.apache.fluss.server.entity.FetchReqInfo;
import org.apache.fluss.server.entity.NotifyLeaderAndIsrData;
import org.apache.fluss.server.entity.NotifyRemoteLogOffsetsData;
import org.apache.fluss.server.log.FetchParamsBuilder;
import org.apache.fluss.server.log.LogTablet;
import org.apache.fluss.server.zk.data.LeaderAndIsr;
import org.apache.fluss.types.DataTypes;

import org.junit.jupiter.api.Test;

import javax.annotation.Nullable;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

import static org.apache.fluss.server.coordinator.CoordinatorContext.INITIAL_COORDINATOR_EPOCH;
import static org.apache.fluss.server.zk.data.LeaderAndIsr.INITIAL_BUCKET_EPOCH;
import static org.apache.fluss.server.zk.data.LeaderAndIsr.INITIAL_LEADER_EPOCH;
import static org.apache.fluss.testutils.DataTestUtils.genMemoryLogRecordsByObject;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Tests of client fetches that touch column groups (FIP-45) while the base rows are served from
 * remote log storage: the rows of the groups ride inline in the response.
 */
class ColumnGroupRemoteFetchTest extends RemoteLogTestBase {

    private static final long TABLE_ID = 250021L;
    private static final TablePath TABLE_PATH =
            TablePath.of("test_db_1", "test_column_group_remote_fetch");

    /** The base columns (a, b) have the layout of the rows the base class writes. */
    private static final Schema SCHEMA =
            Schema.newBuilder()
                    .column("a", DataTypes.INT())
                    .column("b", DataTypes.STRING())
                    .column("geo", DataTypes.STRING())
                    .columnGroup("geo")
                    .column("risk", DataTypes.STRING())
                    .columnGroup("risk")
                    .build();

    private final TableBucket tb = new TableBucket(TABLE_ID, 0);

    @Test
    void testRetentionPassingAParkedReaderThatHoldsBaseRows() throws Exception {
        // one local segment is kept once segments are copied to remote storage
        makeLeader(
                Collections.singletonMap(ConfigOptions.TABLE_TIERED_LOG_LOCAL_SEGMENTS.key(), "1"));
        LogTablet logTablet = replicaManager.getReplicaOrException(tb).getLogTablet();
        addMultiSegmentsToLogTablet(logTablet, 5);
        logTablet.updateHighWatermark(logTablet.localLogEndOffset());
        assertThat(logTablet.logStartOffsetExcludingLake()).isEqualTo(0L);
        // both groups enriched up to 35, in batches of five rows
        for (int i = 0; i < 35; i += 5) {
            appendColumns("geo", i, 5);
            appendColumns("risk", i, 5);
        }

        // A reader that emitted [0, 35) and holds the base rows [35, 40): it waits at the
        // committed enrichment watermark. Its response would carry no base records.
        CompletableFuture<FetchLogResultForBucket> parked = localFetch(35L, 40L, 60_000);
        Thread.sleep(300);
        assertThat(parked).isNotDone();

        // Retention passes it: the segments are copied, deleted locally, and then expire in
        // remote storage too. The log storage start offset is now 40.
        remoteLogTaskScheduler.triggerPeriodicScheduledTasks();
        CompletableFuture<NotifyRemoteLogOffsetsResponse> notified = new CompletableFuture<>();
        replicaManager.notifyRemoteLogOffsets(
                new NotifyRemoteLogOffsetsData(tb, 40L, 40L, 0), notified::complete);
        notified.get(20, TimeUnit.SECONDS);
        assertThat(logTablet.localLogStartOffset()).isEqualTo(40L);
        assertThat(logTablet.logStartOffsetExcludingLake()).isEqualTo(40L);
        // offsets below it count as enriched, so the reader is below its ceiling now
        assertThat(logTablet.getColumnGroupHighWatermark("geo")).isEqualTo(40L);

        // It is told that its offset is gone, like a reader that holds nothing. (The rows it
        // holds made the server skip the base read, the only place that notices: the fetch
        // was answered empty and repeated forever.)
        assertThatThrownBy(() -> parked.get(20, TimeUnit.SECONDS))
                .hasCauseInstanceOf(LogOffsetOutOfRangeException.class);
        // and so is every later fetch from there, at once
        assertThatThrownBy(() -> localFetch(35L, 40L, 60_000).get(20, TimeUnit.SECONDS))
                .hasCauseInstanceOf(LogOffsetOutOfRangeException.class);
        assertThatThrownBy(() -> localFetch(35L, -1L, 60_000).get(20, TimeUnit.SECONDS))
                .hasCauseInstanceOf(LogOffsetOutOfRangeException.class);
    }

    @Test
    void testRetentionPassingAParkedReaderThatHoldsGroupRows() throws Exception {
        makeLeader(
                Collections.singletonMap(ConfigOptions.TABLE_TIERED_LOG_LOCAL_SEGMENTS.key(), "1"));
        LogTablet logTablet = replicaManager.getReplicaOrException(tb).getLogTablet();
        addMultiSegmentsToLogTablet(logTablet, 5);
        logTablet.updateHighWatermark(logTablet.localLogEndOffset());
        // "geo" is enriched up to 40, "risk" up to 35
        for (int i = 0; i < 35; i += 5) {
            appendColumns("geo", i, 5);
            appendColumns("risk", i, 5);
        }
        appendColumns("geo", 35, 5);

        // A reader that emitted [0, 35) and holds the rows [35, 40) of "geo": it waits for
        // "risk" at the smallest committed enrichment watermark.
        Map<String, Long> held = Collections.singletonMap("geo", 40L);
        CompletableFuture<FetchLogResultForBucket> parked =
                localFetch(35L, -1L, held, null, 60_000);
        Thread.sleep(300);
        assertThat(parked).isNotDone();

        // retention passes it
        remoteLogTaskScheduler.triggerPeriodicScheduledTasks();
        CompletableFuture<NotifyRemoteLogOffsetsResponse> notified = new CompletableFuture<>();
        replicaManager.notifyRemoteLogOffsets(
                new NotifyRemoteLogOffsetsData(tb, 40L, 40L, 0), notified::complete);
        notified.get(20, TimeUnit.SECONDS);
        assertThat(logTablet.logStartOffsetExcludingLake()).isEqualTo(40L);

        // it is told that its offset is gone, and so is every later fetch from there, whatever
        // it says it holds
        assertThatThrownBy(() -> parked.get(20, TimeUnit.SECONDS))
                .hasCauseInstanceOf(LogOffsetOutOfRangeException.class);
        assertThatThrownBy(() -> localFetch(35L, -1L, held, null, 60_000).get(20, TimeUnit.SECONDS))
                .hasCauseInstanceOf(LogOffsetOutOfRangeException.class);
        Map<String, Long> heldBoth = new HashMap<>();
        heldBoth.put("geo", 40L);
        heldBoth.put("risk", 40L);
        assertThatThrownBy(
                        () ->
                                localFetch(35L, -1L, heldBoth, null, 60_000)
                                        .get(20, TimeUnit.SECONDS))
                .hasCauseInstanceOf(LogOffsetOutOfRangeException.class);
    }

    @Test
    void testReaderBelowTheLogStorageStartOfALakeTableWaitsLikeAPlainReader() throws Exception {
        makeLeader(
                Collections.singletonMap(ConfigOptions.TABLE_TIERED_LOG_LOCAL_SEGMENTS.key(), "1"));
        LogTablet logTablet = replicaManager.getReplicaOrException(tb).getLogTablet();
        addMultiSegmentsToLogTablet(logTablet, 5);
        logTablet.updateHighWatermark(logTablet.localLogEndOffset());
        for (int i = 0; i < 40; i += 5) {
            appendColumns("geo", i, 5);
            appendColumns("risk", i, 5);
        }
        // the rows below 40 are gone from the log (local and remote) but are in the lake
        remoteLogTaskScheduler.triggerPeriodicScheduledTasks();
        CompletableFuture<NotifyRemoteLogOffsetsResponse> notified = new CompletableFuture<>();
        replicaManager.notifyRemoteLogOffsets(
                new NotifyRemoteLogOffsetsData(tb, 40L, 40L, 0), notified::complete);
        notified.get(20, TimeUnit.SECONDS);
        logTablet.updateLakeLogStartOffset(0L);
        logTablet.updateLakeLogEndOffset(40L);
        assertThat(logTablet.logStartOffsetExcludingLake()).isEqualTo(40L);
        assertThat(logTablet.canFetchFromLakeLog(35L)).isTrue();

        // A fetch for an offset that only the lake has is answered empty, without an error. A
        // reader of a projection without column groups waits out its max wait for that answer,
        // and so does a reader of column groups, with or without rows held. (It used to be
        // answered at once, every time: a reader in this state fetched in a tight loop.)
        long maxWaitMs = 1500;
        long start = System.nanoTime();
        CompletableFuture<FetchLogResultForBucket> plain =
                localFetch(35L, -1L, Collections.emptyMap(), new int[] {0, 1}, maxWaitMs);
        CompletableFuture<FetchLogResultForBucket> groups =
                localFetch(35L, -1L, Collections.emptyMap(), null, maxWaitMs);
        CompletableFuture<FetchLogResultForBucket> holdingBase =
                localFetch(35L, 40L, Collections.emptyMap(), null, maxWaitMs);
        CompletableFuture<FetchLogResultForBucket> holdingGroup =
                localFetch(35L, -1L, Collections.singletonMap("geo", 40L), null, maxWaitMs);
        Thread.sleep(500);
        assertThat(plain).isNotDone();
        assertThat(groups).isNotDone();
        assertThat(holdingBase).isNotDone();
        assertThat(holdingGroup).isNotDone();
        for (CompletableFuture<FetchLogResultForBucket> fetch :
                Arrays.asList(plain, groups, holdingBase, holdingGroup)) {
            FetchLogResultForBucket result = fetch.get(20, TimeUnit.SECONDS);
            assertThat(result.recordsOrEmpty().sizeInBytes()).isEqualTo(0);
            assertThat(result.fetchFromRemote()).isFalse();
        }
        assertThat(System.nanoTime() - start)
                .isGreaterThanOrEqualTo(TimeUnit.MILLISECONDS.toNanos(maxWaitMs - 100));
    }

    private CompletableFuture<FetchLogResultForBucket> localFetch(
            long offset, long baseHeldEndOffset, long maxWaitMs) {
        return localFetch(offset, baseHeldEndOffset, Collections.emptyMap(), null, maxWaitMs);
    }

    private CompletableFuture<FetchLogResultForBucket> localFetch(
            long offset,
            long baseHeldEndOffset,
            Map<String, Long> groupHeldEndOffsets,
            @Nullable int[] projection,
            long maxWaitMs) {
        CompletableFuture<FetchLogResultForBucket> future = new CompletableFuture<>();
        replicaManager.fetchLogRecords(
                new FetchParamsBuilder(-1, Integer.MAX_VALUE)
                        .withMinFetchBytes(1)
                        .withMaxWaitMs(maxWaitMs)
                        .build(),
                Collections.singletonMap(
                        tb,
                        new FetchReqInfo(
                                TABLE_ID,
                                offset,
                                Integer.MAX_VALUE,
                                projection,
                                Collections.emptyMap(),
                                Collections.emptyMap(),
                                baseHeldEndOffset,
                                groupHeldEndOffsets)),
                null,
                results -> {
                    FetchLogResultForBucket result = results.get(tb);
                    if (result.succeeded()) {
                        future.complete(result);
                    } else {
                        future.completeExceptionally(result.getError().exception());
                    }
                });
        return future;
    }

    private void makeLeader(Map<String, String> tableProperties) throws Exception {
        registerTableInZkClient(
                TABLE_PATH, SCHEMA, TABLE_ID, Collections.emptyList(), tableProperties);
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
    }

    @Test
    void testGatedReaderOfRemoteBaseRowsWakesAndGetsOneCommonRange() throws Exception {
        makeLeader(Collections.emptyMap());
        LogTablet logTablet = replicaManager.getReplicaOrException(tb).getLogTablet();
        // five segments of ten base rows, four of them copied to remote storage
        addMultiSegmentsToLogTablet(logTablet, 5);
        logTablet.updateHighWatermark(logTablet.localLogEndOffset());
        remoteLogTaskScheduler.triggerPeriodicScheduledTasks();
        logTablet.updateRemoteLogOffsets(0L, 40L, 40L);

        // base rows alone are answered from remote storage at once
        FetchLogResultForBucket baseOnly =
                remoteFirstFetch(0L, new int[] {0, 1}).get(20, TimeUnit.SECONDS);
        assertThat(baseOnly.fetchFromRemote()).isTrue();

        // A reader of both groups: nothing is enriched, it is at its ceiling. It gets no remote
        // segment and waits on the server instead of polling.
        CompletableFuture<FetchLogResultForBucket> parked = remoteFirstFetch(0L, null);
        Thread.sleep(300);
        assertThat(parked).isNotDone();
        // one group is not enough
        appendColumns("geo", 0, 10);
        Thread.sleep(300);
        assertThat(parked).isNotDone();
        // with the second group the ceiling moves: the reader is woken (before, a fetch gated on
        // this path was never looked at again and ran into its max wait)
        appendColumns("risk", 0, 5);
        FetchLogResultForBucket woken = parked.get(20, TimeUnit.SECONDS);
        assertThat(woken.fetchFromRemote()).isTrue();
        assertThat(batchRanges(woken.columnGroups().get("risk").getRecords()))
                .containsExactly(new long[] {0, 4});
        assertThat(batchRanges(woken.columnGroups().get("geo").getRecords()))
                .containsExactly(new long[] {0, 9});

        // One common range for the groups: "geo" is enriched far ahead, but only the batch
        // that covers the rows "risk" can supply is sent, not everything up to its watermark.
        appendColumns("geo", 10, 10);
        appendColumns("geo", 20, 10);
        appendColumns("geo", 30, 10);
        FetchLogResultForBucket again = remoteFirstFetch(0L, null).get(20, TimeUnit.SECONDS);
        assertThat(again.fetchFromRemote()).isTrue();
        assertThat(batchRanges(again.columnGroups().get("risk").getRecords()))
                .containsExactly(new long[] {0, 4});
        assertThat(batchRanges(again.columnGroups().get("geo").getRecords()))
                .containsExactly(new long[] {0, 9});

        // at the ceiling again (5): parked, and a timeout answers cleanly without a segment
        FetchLogResultForBucket timedOut =
                remoteFirstFetch(5L, null, 400).get(20, TimeUnit.SECONDS);
        assertThat(timedOut.fetchFromRemote()).isFalse();
        assertThat(timedOut.recordsOrEmpty().sizeInBytes()).isEqualTo(0);
        assertThat(timedOut.columnGroups().get("risk").getRecords().sizeInBytes()).isEqualTo(0);
    }

    private CompletableFuture<FetchLogResultForBucket> remoteFirstFetch(
            long offset, int[] projection) {
        return remoteFirstFetch(offset, projection, 60_000);
    }

    private CompletableFuture<FetchLogResultForBucket> remoteFirstFetch(
            long offset, int[] projection, long maxWaitMs) {
        CompletableFuture<FetchLogResultForBucket> future = new CompletableFuture<>();
        replicaManager.fetchLogRecords(
                new FetchParamsBuilder(-1, Integer.MAX_VALUE)
                        .withMinFetchBytes(1)
                        .withMaxWaitMs(maxWaitMs)
                        .withReadPreference(FetchLogReadPreference.REMOTE_FIRST)
                        .build(),
                Collections.singletonMap(
                        tb,
                        new FetchReqInfo(
                                TABLE_ID,
                                offset,
                                Integer.MAX_VALUE,
                                projection,
                                Collections.emptyMap())),
                null,
                results -> {
                    FetchLogResultForBucket result = results.get(tb);
                    if (result.succeeded()) {
                        future.complete(result);
                    } else {
                        future.completeExceptionally(result.getError().exception());
                    }
                });
        return future;
    }

    /** Appends {@code count} rows of a group as one batch and checks they are committed. */
    private void appendColumns(String group, int firstSourceOffset, int count) throws Exception {
        List<Object[]> objects = new ArrayList<>();
        for (int i = firstSourceOffset; i < firstSourceOffset + count; i++) {
            objects.add(new Object[] {i, group + i});
        }
        MemoryLogRecords records = genMemoryLogRecordsByObject(objects);
        CompletableFuture<ProduceLogColumnsResultForBucket> future = new CompletableFuture<>();
        replicaManager.appendColumnsToLog(
                20000,
                1,
                group,
                Collections.singletonMap(tb, new ColumnGroupWriteData(firstSourceOffset, records)),
                results -> future.complete(results.get(0)));
        ProduceLogColumnsResultForBucket result = future.get(20, TimeUnit.SECONDS);
        assertThat(result.succeeded()).isTrue();
        assertThat(result.getHighWatermark()).isEqualTo((long) firstSourceOffset + count);
    }

    private static List<long[]> batchRanges(LogRecords records) {
        List<long[]> ranges = new ArrayList<>();
        for (LogRecordBatch batch : records.batches()) {
            ranges.add(new long[] {batch.baseLogOffset(), batch.lastLogOffset()});
        }
        return ranges;
    }
}
