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
import org.apache.fluss.exception.InvalidRequiredAcksException;
import org.apache.fluss.exception.NotLeaderOrFollowerException;
import org.apache.fluss.metadata.PhysicalTablePath;
import org.apache.fluss.metadata.Schema;
import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.metadata.TablePath;
import org.apache.fluss.record.FileLogRecords;
import org.apache.fluss.record.LogRecordBatch;
import org.apache.fluss.record.LogRecords;
import org.apache.fluss.record.MemoryLogRecords;
import org.apache.fluss.rpc.entity.ColumnGroupFetchResult;
import org.apache.fluss.rpc.entity.FetchLogResultForBucket;
import org.apache.fluss.rpc.entity.ProduceLogColumnsResultForBucket;
import org.apache.fluss.rpc.entity.ProduceLogResultForBucket;
import org.apache.fluss.rpc.messages.FetchLogResponse;
import org.apache.fluss.rpc.protocol.Errors;
import org.apache.fluss.server.entity.ColumnGroupWriteData;
import org.apache.fluss.server.entity.FetchReqInfo;
import org.apache.fluss.server.entity.NotifyLeaderAndIsrData;
import org.apache.fluss.server.log.ColumnGroupLog;
import org.apache.fluss.server.log.FetchParamsBuilder;
import org.apache.fluss.server.log.LogManager;
import org.apache.fluss.server.log.LogTablet;
import org.apache.fluss.server.log.checkpoint.ColumnGroupOffsetCheckpointFile;
import org.apache.fluss.server.metrics.group.TestingMetricGroups;
import org.apache.fluss.server.utils.ServerRpcMessageUtils;
import org.apache.fluss.server.zk.data.LeaderAndIsr;
import org.apache.fluss.types.DataTypes;
import org.apache.fluss.utils.concurrent.FlussScheduler;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

import javax.annotation.Nullable;

import java.io.File;
import java.nio.ByteBuffer;
import java.nio.file.Files;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;

import static org.apache.fluss.server.coordinator.CoordinatorContext.INITIAL_COORDINATOR_EPOCH;
import static org.apache.fluss.server.log.ColumnGroupTestRecords.stringGroupRecords;
import static org.apache.fluss.server.replica.ColumnGroupReplicaSupport.COLUMN_GROUP_HIGH_WATERMARK_CHECKPOINT_FILE_NAME;
import static org.apache.fluss.server.zk.data.LeaderAndIsr.INITIAL_BUCKET_EPOCH;
import static org.apache.fluss.server.zk.data.LeaderAndIsr.INITIAL_LEADER_EPOCH;
import static org.apache.fluss.testutils.DataTestUtils.genMemoryLogRecordsByObject;
import static org.apache.fluss.testutils.common.CommonTestUtils.retry;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Leader-side tests of column-group replication (FIP-45): the column-group high watermark (the
 * committed enrichment watermark, CEW) as the minimum over the ISR, its durability, the ISR rules
 * and {@code acks=all} on column appends. Followers are simulated by fetch requests that carry
 * column-group cursors.
 */
class ColumnGroupReplicaTest extends ReplicaTestBase {

    private static final String GROUP = "geo";
    private static final long TABLE_ID = 250001L;
    private static final TablePath TABLE_PATH =
            TablePath.of("test_db_1", "test_column_group_table");

    /** Base columns (a, b) are the physical base row; "geo" lives in column group "geo". */
    private static final Schema SCHEMA =
            Schema.newBuilder()
                    .column("a", DataTypes.INT())
                    .column("b", DataTypes.STRING())
                    .column("geo", DataTypes.STRING())
                    .columnGroup(GROUP)
                    .build();

    private final TableBucket tb = new TableBucket(TABLE_ID, 0);
    private FlussScheduler restartScheduler;

    @AfterEach
    void stopRestartScheduler() throws Exception {
        if (restartScheduler != null) {
            restartScheduler.shutdown();
        }
    }

    @Override
    public Configuration getServerConf() {
        Configuration conf = new Configuration();
        conf.set(ConfigOptions.LOG_REPLICA_MAX_LAG_TIME, Duration.ofSeconds(3));
        return conf;
    }

    // ------------------------------------------------------------------------------------------

    @Test
    void testCewNeverExceedsMinIsrGroupLeo() throws Exception {
        Replica replica = makeLeader(Arrays.asList(1, 2, 3), Arrays.asList(1, 2, 3));
        appendBaseAndCommit(10);

        // the leader holds [0, 6) of the group, no in-sync follower has reported anything of it
        ProduceLogColumnsResultForBucket result = appendColumns(0, 6, 1).get();
        assertThat(result.getLogEndOffset()).isEqualTo(6L);
        // a follower that has never reported counts as holding nothing: it is not ignored
        assertThat(result.getHighWatermark()).isEqualTo(0L);
        assertThat(groupHighWatermark(replica)).isEqualTo(0L);

        // follower 2 holds everything, follower 3 still has not reported
        followerFetch(2, 10L, 6L);
        assertThat(groupHighWatermark(replica)).isEqualTo(0L);

        // follower 3 holds [0, 4): the watermark is the minimum over the ISR
        followerFetch(3, 10L, 4L);
        assertThat(groupHighWatermark(replica)).isEqualTo(4L);
        followerFetch(3, 10L, 6L);
        assertThat(groupHighWatermark(replica)).isEqualTo(6L);

        // more rows on the leader only: the watermark stays at what the ISR holds
        appendColumns(6, 4, 1).get();
        assertThat(replica.getLogTablet().getColumnGroupLocalLogEndOffset(GROUP)).isEqualTo(10L);
        assertThat(groupHighWatermark(replica)).isEqualTo(6L);
        followerFetch(2, 10L, 10L);
        assertThat(groupHighWatermark(replica)).isEqualTo(6L);

        // monotonic within the leader epoch: a follower reporting less does not pull it back
        followerFetch(3, 10L, 2L);
        assertThat(groupHighWatermark(replica)).isEqualTo(6L);
        followerFetch(3, 10L, 10L);
        assertThat(groupHighWatermark(replica)).isEqualTo(10L);
        assertThat(replica.getFollowerColumnGroupEndOffsets().get(3)).containsEntry(GROUP, 10L);
    }

    @Test
    void testFollowerFetchShipsGroupRecordsFromCursor() throws Exception {
        Replica replica = makeLeader(Arrays.asList(1, 2, 3), Arrays.asList(1, 2, 3));
        appendBaseAndCommit(10);
        appendColumns(0, 4, 1).get();
        appendColumns(4, 2, 1).get();

        // a follower that holds nothing gets the group batches from its cursor, independently
        // of the consumer gate (the group high watermark is still 0)
        ColumnGroupFetchResult shipped = followerFetch(2, 10L, 0L).columnGroups().get(GROUP);
        assertThat(batchRanges(shipped.getRecords()))
                .containsExactly(new long[] {0, 3}, new long[] {4, 5});
        assertThat(shipped.getLogStartOffset()).isEqualTo(0L);
        assertThat(shipped.getHighWatermark()).isEqualTo(0L);

        // from the middle: only the missing batch
        shipped = followerFetch(2, 10L, 4L).columnGroups().get(GROUP);
        assertThat(batchRanges(shipped.getRecords())).containsExactly(new long[] {4, 5});

        // caught up: an entry is still returned, carrying the group high watermark
        followerFetch(3, 10L, 6L);
        shipped = followerFetch(2, 10L, 6L).columnGroups().get(GROUP);
        assertThat(shipped.getRecords().sizeInBytes()).isEqualTo(0);
        assertThat(shipped.getHighWatermark()).isEqualTo(6L);
        assertThat(groupHighWatermark(replica)).isEqualTo(6L);

        // a fetch without cursors (e.g. a follower that does not know the group yet) reports
        // nothing: it holds the watermark back from then on
        appendColumns(6, 2, 1).get();
        followerFetch(2, 10L, null);
        followerFetch(3, 10L, 8L);
        assertThat(groupHighWatermark(replica)).isEqualTo(6L);
    }

    @Test
    void testGroupLaggingFollowerOnlyHoldsBackGroupReaders() throws Exception {
        Replica replica = makeLeader(Arrays.asList(1, 2, 3), Arrays.asList(1, 2, 3));
        appendBaseAndCommit(10);
        // two group batches: [0, 6] and [7, 9]
        appendColumns(0, 7, 1).get();
        appendColumns(7, 3, 1).get();

        // follower 2 replicates the group, follower 3 keeps up on the base log only
        followerFetch(2, 10L, 10L);
        followerFetch(3, 10L, 0L);
        assertThat(groupHighWatermark(replica)).isEqualTo(0L);

        // within the replica lag time the lagging follower stays in the ISR
        manualClock.advanceTime(
                conf.get(ConfigOptions.LOG_REPLICA_MAX_LAG_TIME).toMillis() - 1,
                TimeUnit.MILLISECONDS);
        followerFetch(2, 10L, 10L);
        followerFetch(3, 10L, 0L);
        replica.maybeShrinkIsr();
        assertThat(replica.getIsr()).containsExactlyInAnyOrder(1, 2, 3);
        assertThat(replica.getLogHighWatermark()).isEqualTo(10L);

        // a base-only projection reads to the high watermark
        FetchLogResultForBucket baseOnly = clientFetch(0L, new int[] {0, 1});
        assertThat(lastOffset(baseOnly.recordsOrEmpty())).isEqualTo(9L);
        assertThat(baseOnly.columnGroups()).isEmpty();

        // a projection touching the group is held at the group high watermark (0)
        FetchLogResultForBucket withGroup = clientFetch(0L, new int[] {0, 2});
        assertThat(withGroup.recordsOrEmpty().sizeInBytes()).isEqualTo(0);
        assertThat(withGroup.getHighWatermark()).isEqualTo(10L);
        // and so is a fetch without projection (every group is touched)
        assertThat(clientFetch(0L, null).recordsOrEmpty().sizeInBytes()).isEqualTo(0);

        // A watermark inside a group batch cannot happen (followers hold whole batches). If it
        // did, the batch would not be served: the reader emits every row it is sent.
        followerFetch(3, 10L, 3L);
        assertThat(groupHighWatermark(replica)).isEqualTo(3L);
        withGroup = clientFetch(0L, new int[] {0, 2});
        assertThat(withGroup.recordsOrEmpty().sizeInBytes()).isEqualTo(0);
        assertThat(withGroup.columnGroups().get(GROUP).getRecords().sizeInBytes()).isEqualTo(0);

        // once the lagging follower holds [0, 7), exactly that much is exposed: the base batch
        // containing the watermark is shipped whole, the group rows stop at the watermark
        followerFetch(3, 10L, 7L);
        assertThat(groupHighWatermark(replica)).isEqualTo(7L);
        withGroup = clientFetch(0L, new int[] {0, 2});
        ColumnGroupFetchResult group = withGroup.columnGroups().get(GROUP);
        assertThat(group.getHighWatermark()).isEqualTo(7L);
        // only the group batch below the watermark; the reader stops where the group rows
        // end, see CompletedFetch and ColumnGroupReplicationITCase for the client side
        assertThat(batchRanges(group.getRecords())).containsExactly(new long[] {0, 6});
        assertThat(lastOffset(withGroup.recordsOrEmpty())).isEqualTo(9L);
        // a reader that already consumed up to the watermark gets nothing more
        assertThat(clientFetch(7L, new int[] {0, 2}).recordsOrEmpty().sizeInBytes()).isEqualTo(0);
    }

    @Test
    void testIsrShrinksOnStuckGroupReplicationButNotOnEnrichmentLag() throws Exception {
        Replica replica = makeLeader(Arrays.asList(1, 2, 3), Arrays.asList(1, 2, 3));
        appendBaseAndCommit(10);
        long maxLag = conf.get(ConfigOptions.LOG_REPLICA_MAX_LAG_TIME).toMillis();

        // The enrichment job is far behind the base log: the group log exists and holds [0, 2)
        // of 10 base rows, on every replica, for longer than the lag time. That is not
        // replication lag: nobody leaves the ISR.
        appendColumns(0, 2, 1).get();
        followerFetch(2, 10L, 2L);
        followerFetch(3, 10L, 2L);
        assertThat(replica.getLogTablet().getColumnGroupLog(GROUP)).isNotNull();
        assertThat(groupHighWatermark(replica)).isEqualTo(2L);
        manualClock.advanceTime(maxLag + 1, TimeUnit.MILLISECONDS);
        followerFetch(2, 10L, 2L);
        followerFetch(3, 10L, 2L);
        manualClock.advanceTime(maxLag - 1, TimeUnit.MILLISECONDS);
        replica.maybeShrinkIsr();
        assertThat(replica.getIsr()).containsExactlyInAnyOrder(1, 2, 3);
        assertThat(replica.getLogHighWatermark()).isEqualTo(10L);

        // The job enriches [2, 6). Follower 2 replicates it; follower 3 keeps fetching the base
        // log but its group replication is stuck at 2.
        appendColumns(2, 4, 1).get();
        followerFetch(2, 10L, 6L);
        followerFetch(3, 10L, 2L);
        replica.maybeShrinkIsr();
        assertThat(replica.getIsr()).containsExactlyInAnyOrder(1, 2, 3);
        assertThat(groupHighWatermark(replica)).isEqualTo(2L);

        // past the lag time it is removed, like a replica stuck on the base log, so that it
        // cannot pin the committed enrichment watermark forever
        manualClock.advanceTime(maxLag + 1, TimeUnit.MILLISECONDS);
        followerFetch(2, 10L, 6L);
        followerFetch(3, 10L, 2L);
        replica.maybeShrinkIsr();
        retry(
                Duration.ofSeconds(20),
                () -> assertThat(replica.getIsr()).containsExactlyInAnyOrder(1, 2));
        assertThat(groupHighWatermark(replica)).isEqualTo(6L);

        // and it only comes back once it holds the group up to the watermark
        followerFetch(3, 10L, 3L);
        assertThat(replica.getIsr()).containsExactlyInAnyOrder(1, 2);
        followerFetch(3, 10L, 6L);
        retry(
                Duration.ofSeconds(20),
                () -> assertThat(replica.getIsr()).containsExactlyInAnyOrder(1, 2, 3));
    }

    @Test
    void testIsrExpansionRequiresGroupCatchUp() throws Exception {
        // follower 3 is out of the ISR
        Replica replica = makeLeader(Arrays.asList(1, 2, 3), Arrays.asList(1, 2));
        appendBase(10);
        followerFetch(2, 10L, 0L);
        assertThat(replica.getLogHighWatermark()).isEqualTo(10L);
        appendColumns(0, 6, 1).get();
        followerFetch(2, 10L, 6L);
        // the committed enrichment watermark advanced while follower 3 was out of the ISR
        assertThat(groupHighWatermark(replica)).isEqualTo(6L);

        // follower 3 catches up on the base log only: by the base rule alone (log end offset
        // >= high watermark) it would be re-admitted, but it misses group rows below the CEW
        followerFetch(3, 10L, 0L);
        followerFetch(3, 10L, 5L);
        assertThat(replica.getIsr()).containsExactlyInAnyOrder(1, 2);
        // being out of the ISR, it does not hold the watermark back either
        assertThat(groupHighWatermark(replica)).isEqualTo(6L);

        // it is admitted once its group cursor has reached the CEW
        followerFetch(3, 10L, 6L);
        retry(
                Duration.ofSeconds(20),
                () -> assertThat(replica.getIsr()).containsExactlyInAnyOrder(1, 2, 3));

        // and from then on it counts in the minimum
        appendColumns(6, 4, 1).get();
        followerFetch(2, 10L, 10L);
        assertThat(groupHighWatermark(replica)).isEqualTo(6L);
        followerFetch(3, 10L, 10L);
        assertThat(groupHighWatermark(replica)).isEqualTo(10L);
    }

    @Test
    void testAcksAllWaitsForGroupHighWatermark() throws Exception {
        Replica replica = makeLeader(Arrays.asList(1, 2, 3), Arrays.asList(1, 2, 3));
        appendBaseAndCommit(10);

        // acks=1 answers after the local append
        ProduceLogColumnsResultForBucket acksOne = appendColumns(0, 3, 1).get();
        assertThat(acksOne.succeeded()).isTrue();
        assertThat(acksOne.getHighWatermark()).isEqualTo(0L);

        // acks=all waits until the group high watermark has passed the batch
        CompletableFuture<ProduceLogColumnsResultForBucket> acksAll = appendColumns(3, 4, -1);
        assertThat(acksAll).isNotDone();
        followerFetch(2, 10L, 7L);
        assertThat(acksAll).isNotDone();
        followerFetch(3, 10L, 5L);
        assertThat(groupHighWatermark(replica)).isEqualTo(5L);
        assertThat(acksAll).isNotDone();
        followerFetch(3, 10L, 7L);
        ProduceLogColumnsResultForBucket acked = acksAll.get(20, TimeUnit.SECONDS);
        assertThat(acked.succeeded()).isTrue();
        assertThat(acked.getLogEndOffset()).isEqualTo(7L);
        assertThat(acked.getHighWatermark()).isEqualTo(7L);

        // a replay of committed rows is acknowledged at once
        ProduceLogColumnsResultForBucket replay = appendColumns(3, 4, -1).get(20, TimeUnit.SECONDS);
        assertThat(replay.succeeded()).isTrue();

        // nobody replicates: the request times out, the rows stay appended but uncommitted
        CompletableFuture<ProduceLogColumnsResultForBucket> timedOut = appendColumns(7, 3, -1, 200);
        ProduceLogColumnsResultForBucket timeout = timedOut.get(20, TimeUnit.SECONDS);
        assertThat(timeout.getErrorCode()).isEqualTo(Errors.REQUEST_TIME_OUT.code());
        assertThat(replica.getLogTablet().getColumnGroupLocalLogEndOffset(GROUP)).isEqualTo(10L);
        assertThat(groupHighWatermark(replica)).isEqualTo(7L);

        // a replay of rows the leader holds but that are not committed yet is a duplicate, and
        // under acks=all it is acknowledged only once the watermark has passed its last row
        CompletableFuture<ProduceLogColumnsResultForBucket> uncommittedReplay =
                appendColumns(7, 3, -1);
        assertThat(uncommittedReplay).isNotDone();
        followerFetch(2, 10L, 10L);
        followerFetch(3, 10L, 9L);
        assertThat(uncommittedReplay).isNotDone();
        followerFetch(3, 10L, 10L);
        ProduceLogColumnsResultForBucket replayed = uncommittedReplay.get(20, TimeUnit.SECONDS);
        assertThat(replayed.succeeded()).isTrue();
        assertThat(replayed.getHighWatermark()).isEqualTo(10L);
        assertThat(replica.getLogTablet().getColumnGroupLocalLogEndOffset(GROUP)).isEqualTo(10L);
    }

    @Test
    void testGroupHighWatermarkCheckpointRoundTrip() throws Exception {
        Replica replica = makeLeader(Arrays.asList(1, 2, 3), Arrays.asList(1, 2, 3));
        appendBaseAndCommit(10);
        appendColumns(0, 8, 1).get();
        followerFetch(2, 10L, 5L);
        followerFetch(3, 10L, 5L);
        assertThat(groupHighWatermark(replica)).isEqualTo(5L);

        replicaManager.checkpointHighWatermarks();
        File dataDir = replica.getLogTablet().getDataDir();
        ColumnGroupOffsetCheckpointFile checkpoint =
                new ColumnGroupOffsetCheckpointFile(
                        new File(dataDir, COLUMN_GROUP_HIGH_WATERMARK_CHECKPOINT_FILE_NAME));
        assertThat(checkpoint.read())
                .containsOnlyKeys(tb)
                .containsEntry(tb, Collections.singletonMap(GROUP, 5L));

        restartTabletServer();

        // the new leader holds [0, 8) of the group but only [0, 5) was committed: the watermark
        // comes from the checkpoint, never from the local group log end offset
        Replica restarted = makeLeader(Arrays.asList(1, 2, 3), Arrays.asList(1, 2, 3));
        assertThat(restarted).isNotSameAs(replica);
        assertThat(restarted.getLogTablet().getColumnGroupLocalLogEndOffset(GROUP)).isEqualTo(8L);
        assertThat(groupHighWatermark(restarted)).isEqualTo(5L);
        // readers that had consumed [0, 5) still find those rows, and nothing beyond
        FetchLogResultForBucket withGroup = clientFetch(0L, new int[] {0, 2});
        assertThat(withGroup.columnGroups().get(GROUP).getHighWatermark()).isEqualTo(5L);
        assertThat(clientFetch(5L, new int[] {0, 2}).recordsOrEmpty().sizeInBytes()).isEqualTo(0);

        // it advances again only as the in-sync followers report
        followerFetch(2, 10L, 8L);
        assertThat(groupHighWatermark(restarted)).isEqualTo(5L);
        followerFetch(3, 10L, 8L);
        assertThat(groupHighWatermark(restarted)).isEqualTo(8L);
    }

    @Test
    void testCheckpointedWatermarkIsCappedAtLocalGroupLogEnd() throws Exception {
        Replica replica = makeLeader(Arrays.asList(1, 2, 3), Arrays.asList(1, 2, 3));
        appendBaseAndCommit(10);
        appendColumns(0, 4, 1).get();
        assertThat(groupHighWatermark(replica)).isEqualTo(0L);

        // absent from the checkpoint: 0
        replica.seedColumnGroupHighWatermarks(Collections.emptyMap());
        assertThat(groupHighWatermark(replica)).isEqualTo(0L);
        // a checkpoint ahead of the local group log (e.g. the log lost its unflushed tail)
        replica.seedColumnGroupHighWatermarks(Collections.singletonMap(GROUP, 9L));
        assertThat(groupHighWatermark(replica)).isEqualTo(4L);
        replica.seedColumnGroupHighWatermarks(Collections.singletonMap(GROUP, 3L));
        assertThat(groupHighWatermark(replica)).isEqualTo(3L);
    }

    @Test
    void testCorruptCheckpointDoesNotPreventReplicaCreation() throws Exception {
        Replica replica = makeLeader(Arrays.asList(1, 2, 3), Arrays.asList(1, 2, 3));
        appendBaseAndCommit(10);
        appendColumns(0, 8, 1).get();
        followerFetch(2, 10L, 8L);
        followerFetch(3, 10L, 8L);
        assertThat(groupHighWatermark(replica)).isEqualTo(8L);
        File checkpointFile =
                new File(
                        replica.getLogTablet().getDataDir(),
                        COLUMN_GROUP_HIGH_WATERMARK_CHECKPOINT_FILE_NAME);

        replicaManager.shutdown();
        logManager.shutdown();
        assertThat(checkpointFile).exists();
        Files.write(checkpointFile.toPath(), "not a checkpoint\n\u0000\u0001".getBytes());
        startTabletServer();

        // the replica is created; the watermark restarts as it does without a checkpoint
        Replica restarted = makeLeader(Arrays.asList(1, 2, 3), Arrays.asList(1, 2, 3));
        assertThat(restarted.getLogTablet().getColumnGroupLocalLogEndOffset(GROUP)).isEqualTo(8L);
        assertThat(groupHighWatermark(restarted)).isEqualTo(0L);
        followerFetch(2, 10L, 8L);
        followerFetch(3, 10L, 8L);
        assertThat(groupHighWatermark(restarted)).isEqualTo(8L);
        // and the next checkpoint replaces the unreadable file
        replicaManager.checkpointHighWatermarks();
        assertThat(new ColumnGroupOffsetCheckpointFile(checkpointFile).read())
                .containsEntry(tb, Collections.singletonMap(GROUP, 8L));
    }

    @Test
    void testAcksZeroIsRejected() {
        assertThatThrownBy(() -> appendColumns(0, 3, 0))
                .isInstanceOf(InvalidRequiredAcksException.class)
                .hasMessageContaining("Invalid required acks for a column group append: 0");
    }

    @Test
    void testFollowerBelowCommittedWatermarkLeavesIsrWithoutWaitingForLagTime() throws Exception {
        Replica replica = makeLeader(Arrays.asList(1, 2, 3), Arrays.asList(1, 2, 3));
        appendBaseAndCommit(10);
        appendColumns(0, 6, 1).get();
        followerFetch(2, 10L, 6L);
        followerFetch(3, 10L, 6L);
        assertThat(groupHighWatermark(replica)).isEqualTo(6L);

        // follower 3 dropped its group log (it did not line up with the leader's) and reports
        // 0: one such fetch is tolerated (it also happens right after a leader change)
        followerFetch(3, 10L, 0L);
        replica.maybeShrinkIsr();
        assertThat(replica.getIsr()).containsExactlyInAnyOrder(1, 2, 3);
        // a second one in a row: it does not hold rows readers were served, so it leaves the
        // ISR right away, although no lag time has passed
        followerFetch(3, 10L, 3L);
        replica.maybeShrinkIsr();
        retry(
                Duration.ofSeconds(20),
                () -> assertThat(replica.getIsr()).containsExactlyInAnyOrder(1, 2));
        // the committed watermark did not move back
        assertThat(groupHighWatermark(replica)).isEqualTo(6L);

        // it is re-admitted once it holds the committed rows again
        followerFetch(3, 10L, 6L);
        retry(
                Duration.ofSeconds(20),
                () -> assertThat(replica.getIsr()).containsExactlyInAnyOrder(1, 2, 3));
    }

    @Test
    void testBecomingLeaderTruncatesGroupsToTheBaseLogEnd() throws Exception {
        Replica replica = makeLeader(Arrays.asList(1, 2, 3), Arrays.asList(1, 2, 3));
        appendBaseAndCommit(10);
        appendColumns(0, 10, 1).get();
        // Group rows for base offsets this replica does not hold, and a group high watermark
        // that covers them. No path of the server produces this state on a healthy replica (it
        // stands for a replica elected uncleanly after its base log was cut), so the rows are
        // written straight to the group log.
        ColumnGroupLog group = replica.getLogTablet().getColumnGroupLog(GROUP);
        group.append(groupRows(10, 10), 10L, 1L);
        group.maybeIncrementHighWatermark(20L);
        assertThat(group.logEndOffset()).isEqualTo(20L);

        // as a follower it keeps them: a follower truncates a group to its own high watermark
        elect(2, INITIAL_LEADER_EPOCH + 1, Arrays.asList(1, 2, 3), Arrays.asList(1, 2, 3));
        assertThat(replica.isLeader()).isFalse();
        assertThat(group.logEndOffset()).isEqualTo(20L);

        // on promotion the group is cut to min(group log end, base log end)
        elect(1, INITIAL_LEADER_EPOCH + 2, Arrays.asList(1, 2, 3), Arrays.asList(1, 2, 3));
        assertThat(replica.isLeader()).isTrue();
        assertThat(replica.getLocalLogEndOffset()).isEqualTo(10L);
        assertThat(group.logEndOffset()).isEqualTo(10L);
        assertThat(group.highWatermark()).isEqualTo(10L);
    }

    @Test
    void testCewIsMonotonicUnderConcurrentFollowerFetchesAndWrites() throws Exception {
        Replica replica = makeLeader(Arrays.asList(1, 2, 3), Arrays.asList(1, 2, 3));
        int total = 600;
        appendBaseAndCommit(total);
        ColumnGroupLog[] group = new ColumnGroupLog[1];
        ExecutorService executor = Executors.newFixedThreadPool(6);
        AtomicBoolean stop = new AtomicBoolean(false);
        AtomicLong regressions = new AtomicLong();
        AtomicLong overClaims = new AtomicLong();
        try {
            Future<?> observer =
                    executor.submit(
                            () -> {
                                long seen = 0L;
                                while (!stop.get()) {
                                    ColumnGroupLog log =
                                            replica.getLogTablet().getColumnGroupLog(GROUP);
                                    if (log == null) {
                                        continue;
                                    }
                                    long highWatermark = log.highWatermark();
                                    if (highWatermark < seen) {
                                        regressions.incrementAndGet();
                                    }
                                    if (highWatermark > log.logEndOffset()) {
                                        overClaims.incrementAndGet();
                                    }
                                    seen = Math.max(seen, highWatermark);
                                }
                            });
            // the enrichment writer
            Future<?> writer =
                    executor.submit(
                            () -> {
                                for (int offset = 0; offset < total; offset += 3) {
                                    appendColumns(offset, 3, 1).get();
                                }
                                return null;
                            });
            // two fetch threads per follower: reports of one follower arrive concurrently and
            // out of order, each reporting some offset at or below the leader's group log end
            List<Future<?>> fetchers = new ArrayList<>();
            for (int i = 0; i < 4; i++) {
                final int follower = 2 + i % 2;
                final int seed = i;
                fetchers.add(
                        executor.submit(
                                () -> {
                                    Random random = new Random(seed);
                                    for (int n = 0; n < 400; n++) {
                                        long leaderEnd =
                                                replica.getLogTablet()
                                                        .getColumnGroupLocalLogEndOffset(GROUP);
                                        long cursor =
                                                leaderEnd == 0
                                                        ? 0
                                                        : leaderEnd
                                                                - random.nextInt(4)
                                                                        % (leaderEnd + 1);
                                        followerFetch(follower, total, Math.max(0L, cursor));
                                    }
                                    return null;
                                }));
            }
            writer.get(2, TimeUnit.MINUTES);
            for (Future<?> fetcher : fetchers) {
                fetcher.get(2, TimeUnit.MINUTES);
            }
            stop.set(true);
            observer.get(1, TimeUnit.MINUTES);
        } finally {
            executor.shutdownNow();
        }
        assertThat(regressions.get()).isEqualTo(0L);
        assertThat(overClaims.get()).isEqualTo(0L);
        group[0] = replica.getLogTablet().getColumnGroupLog(GROUP);
        assertThat(group[0].logEndOffset()).isEqualTo(total);
        followerFetch(2, total, (long) total);
        followerFetch(3, total, (long) total);
        assertThat(group[0].highWatermark()).isEqualTo(total);
    }

    @Test
    void testResponseCoversOneCommonOffsetRangeWideGroup() throws Exception {
        // a single replica, so that the committed enrichment watermark is the group log end
        makeLeader(Collections.singletonList(1), Collections.singletonList(1));
        int total = 600;
        // narrow base rows in batches of 10, wide group rows (about 2 KB each) in batches of 20
        for (int i = 0; i < total; i += 10) {
            appendBase(10);
        }
        for (int i = 0; i < total; i += 20) {
            appendColumns(i, wideGroupRows(i, 20, 2048), 1).get();
        }
        int maxBytes = 64 * 1024;

        long offset = 0;
        int fetches = 0;
        long baseRowsShipped = 0;
        while (offset < total) {
            FetchLogResultForBucket result =
                    clientFetch(offset, new int[] {0, 2}, maxBytes, 0, 0).get(20, TimeUnit.SECONDS);
            fetches++;
            List<long[]> base = batchRanges(result.recordsOrEmpty());
            List<long[]> groupBatches = batchRanges(result.columnGroups().get(GROUP).getRecords());
            assertThat(base).isNotEmpty();
            assertThat(groupBatches).isNotEmpty();
            long baseEnd = base.get(base.size() - 1)[1] + 1;
            long groupEnd = groupBatches.get(groupBatches.size() - 1)[1] + 1;
            // the group budget carries one batch of 20 wide rows...
            assertThat(groupEnd - offset).isLessThanOrEqualTo(20L);
            // ...and the base records stop with it: no base batch that lies wholly beyond the
            // rows the reader can use is shipped (before, each response carried all the base
            // batches its own 64 KB could hold, hundreds of rows, to be shipped again)
            long usableEnd = Math.min(baseEnd, groupEnd);
            assertThat(usableEnd).isGreaterThan(offset);
            assertThat(base.get(base.size() - 1)[0]).isLessThan(usableEnd);
            assertThat(groupBatches.get(groupBatches.size() - 1)[0]).isLessThan(usableEnd);
            for (long[] batch : base) {
                baseRowsShipped += batch[1] - Math.max(batch[0], offset) + 1;
            }
            offset = usableEnd;
        }
        assertThat(offset).isEqualTo(total);
        // one group batch per fetch, and every base row shipped exactly once
        assertThat(fetches).isEqualTo(total / 20);
        assertThat(baseRowsShipped).isEqualTo(total);
    }

    @Test
    void testBaseBatchIsShippedOnceToAReaderThatHoldsIt() throws Exception {
        makeLeader(Collections.singletonList(1), Collections.singletonList(1));
        int total = 600;
        // narrow base rows in batches of 200, wide group rows (about 2 KB each) in batches of 20:
        // a fetch carries one group batch, a tenth of a base batch
        for (int i = 0; i < total; i += 200) {
            appendBase(200);
        }
        for (int i = 0; i < total; i += 20) {
            appendColumns(i, wideGroupRows(i, 20, 2048), 1).get();
        }
        int maxBytes = 64 * 1024;

        // what a reader does: it keeps the base rows it could not emit and says so
        long offset = 0;
        long heldEnd = -1;
        int fetches = 0;
        int fetchesWithoutBase = 0;
        long baseRowsShipped = 0;
        while (offset < total) {
            long announced = heldEnd > offset ? heldEnd : -1L;
            FetchLogResultForBucket result =
                    clientFetch(offset, new int[] {0, 2}, maxBytes, 0, 0, announced)
                            .get(20, TimeUnit.SECONDS);
            fetches++;
            List<long[]> base = batchRanges(result.recordsOrEmpty());
            List<long[]> groupBatches = batchRanges(result.columnGroups().get(GROUP).getRecords());
            assertThat(groupBatches).isNotEmpty();
            // group rows always start at the next row to emit
            assertThat(groupBatches.get(0)[0]).isLessThanOrEqualTo(offset);
            long groupEnd = groupBatches.get(groupBatches.size() - 1)[1] + 1;
            assertThat(groupEnd).isGreaterThan(offset);
            if (base.isEmpty()) {
                fetchesWithoutBase++;
                // only when the reader holds base rows up to the end of the group rows
                assertThat(announced).isGreaterThanOrEqualTo(groupEnd);
            } else {
                // base records start where the reader's rows end, never before
                assertThat(base.get(0)[0]).isEqualTo(Math.max(announced, offset));
                for (long[] batch : base) {
                    baseRowsShipped += batch[1] - batch[0] + 1;
                }
                heldEnd = base.get(base.size() - 1)[1] + 1;
            }
            // group rows never run past the base rows the reader holds
            assertThat(groupEnd).isLessThanOrEqualTo(heldEnd);
            offset = Math.min(heldEnd, groupEnd);
        }
        assertThat(offset).isEqualTo(total);
        // one group batch per fetch; every base batch shipped exactly once
        assertThat(fetches).isEqualTo(total / 20);
        assertThat(baseRowsShipped).isEqualTo(total);
        assertThat(fetchesWithoutBase).isEqualTo(total / 20 - 3);

        // a reader that claims more than the leader has committed is served as if it held nothing
        FetchLogResultForBucket bogus =
                clientFetch(0L, new int[] {0, 2}, maxBytes, 0, 0, total + 500L)
                        .get(20, TimeUnit.SECONDS);
        assertThat(batchRanges(bogus.recordsOrEmpty()).get(0)[0]).isEqualTo(0L);
        // and the field means nothing for a projection without column groups
        FetchLogResultForBucket baseOnly =
                clientFetch(0L, new int[] {0, 1}, maxBytes, 0, 0, 400L).get(20, TimeUnit.SECONDS);
        assertThat(batchRanges(baseOnly.recordsOrEmpty()).get(0)[0]).isEqualTo(0L);
    }

    @Test
    void testGroupBatchIsShippedOnceToAReaderThatHoldsIt() throws Exception {
        makeLeader(Collections.singletonList(1), Collections.singletonList(1));
        int total = 600;
        // the mirror image of the test above: wide base rows (about 2 KB each) in batches of
        // 20, narrow group rows in batches of 200. A fetch carries one base batch, a tenth of a
        // group batch.
        for (int i = 0; i < total; i += 20) {
            appendBase(wideRows(i, 20, 2048));
        }
        for (int i = 0; i < total; i += 200) {
            appendColumns(i, 200, 1).get();
        }
        ReadStats stats = readHoldingRows(total, 64 * 1024);
        // one base batch per fetch; every batch of either stream shipped exactly once
        assertThat(stats.fetches).isEqualTo(total / 20);
        assertThat(stats.baseRowsShipped).isEqualTo(total);
        assertThat(stats.groupRowsShipped).isEqualTo(total);
        // the group batches come with 3 of the fetches, the others carry base records only
        assertThat(stats.mixed).isEqualTo(3);
        assertThat(stats.baseOnly).isEqualTo(total / 20 - 3);
        assertThat(stats.groupOnly).isEqualTo(0);

        // without the announcement the group batch is sent again with every fetch
        FetchLogResultForBucket notHolding =
                clientFetch(20L, null, 64 * 1024, 0, 0).get(20, TimeUnit.SECONDS);
        assertThat(batchRanges(notHolding.columnGroups().get(GROUP).getRecords()))
                .containsExactly(new long[] {0, 199});
    }

    @Test
    void testResponsesAreBaseOnlyGroupOnlyOrMixedAsTheWideStreamChanges() throws Exception {
        makeLeader(Collections.singletonList(1), Collections.singletonList(1));
        // [0, 400): narrow base rows in batches of 200, wide group rows in batches of 20;
        // [400, 800): wide base rows in batches of 20, narrow group rows in batches of 200
        appendBase(200);
        appendBase(200);
        for (int i = 400; i < 800; i += 20) {
            appendBase(wideRows(i, 20, 2048));
        }
        for (int i = 0; i < 400; i += 20) {
            appendColumns(i, wideGroupRows(i, 20, 2048), 1).get();
        }
        appendColumns(400, 200, 1).get();
        appendColumns(600, 200, 1).get();

        ReadStats stats = readHoldingRows(800, 64 * 1024);
        assertThat(stats.baseRowsShipped).isEqualTo(800);
        assertThat(stats.groupRowsShipped).isEqualTo(800);
        // One wide batch per fetch, and a narrow batch with the fetch that needs it first: base
        // [0, 200) with group [0, 20); base [200, 400) with group [200, 220); group [380, 400)
        // and [400, 600) with base [400, 420), where the wide stream changes; group [600, 800)
        // with base [600, 620). All other fetches carry the wide stream only.
        assertThat(stats.mixed).isEqualTo(4);
        assertThat(stats.groupOnly).isEqualTo(17);
        assertThat(stats.baseOnly).isEqualTo(18);
        assertThat(stats.fetches).isEqualTo(39);
    }

    @Test
    void testHeldGroupRowsAreOnlyHonouredWhenPlausible() throws Exception {
        Replica replica = makeLeader(Arrays.asList(1, 2, 3), Arrays.asList(1, 2, 3));
        appendBaseAndCommit(10);
        appendBaseAndCommit(10);
        appendColumns(0, 10, 1).get();
        appendColumns(10, 10, 1).get();
        followerFetch(2, 20L, 10L);
        followerFetch(3, 20L, 10L);
        assertThat(groupHighWatermark(replica)).isEqualTo(10L);
        int[] projection = new int[] {0, 2};

        // honoured: the reader emitted [0, 4) and holds the group batch [0, 10). It gets base
        // records only, although the base batch [0, 10) starts before its position.
        FetchLogResultForBucket result = fetchHolding(4L, projection, -1L, 10L);
        assertThat(batchRanges(result.recordsOrEmpty())).containsExactly(new long[] {0, 9});
        assertThat(result.columnGroups().get(GROUP).getRecords().sizeInBytes()).isEqualTo(0);
        // the watermark of the group is still reported
        assertThat(result.columnGroups().get(GROUP).getHighWatermark()).isEqualTo(10L);

        // beyond the committed enrichment watermark: ignored, the group is sent from the
        // position (and only below the watermark)
        result = fetchHolding(4L, projection, -1L, 20L);
        assertThat(batchRanges(result.recordsOrEmpty())).containsExactly(new long[] {0, 9});
        assertThat(batchRanges(result.columnGroups().get(GROUP).getRecords()))
                .containsExactly(new long[] {0, 9});

        // not beyond the position: ignored
        for (long heldEnd : new long[] {4L, 3L, 0L, -1L}) {
            result = fetchHolding(4L, projection, -1L, heldEnd);
            assertThat(batchRanges(result.columnGroups().get(GROUP).getRecords()))
                    .containsExactly(new long[] {0, 9});
        }

        // rows of every stream: no reader is in that state (it would have emitted them), so
        // nothing is believed and everything is sent
        result = fetchHolding(4L, projection, 10L, 10L);
        assertThat(batchRanges(result.recordsOrEmpty())).containsExactly(new long[] {0, 9});
        assertThat(batchRanges(result.columnGroups().get(GROUP).getRecords()))
                .containsExactly(new long[] {0, 9});

        // a group the table does not have, or that the projection does not touch
        CompletableFuture<FetchLogResultForBucket> unknown =
                clientFetch(
                        4L,
                        projection,
                        Integer.MAX_VALUE,
                        0,
                        0,
                        -1L,
                        Collections.singletonMap("nope", 10L));
        assertThat(
                        batchRanges(
                                unknown.get(20, TimeUnit.SECONDS)
                                        .columnGroups()
                                        .get(GROUP)
                                        .getRecords()))
                .containsExactly(new long[] {0, 9});
        result = fetchHolding(4L, new int[] {0, 1}, -1L, 10L);
        assertThat(batchRanges(result.recordsOrEmpty()).get(0)).containsExactly(0, 9);
        assertThat(result.columnGroups()).isEmpty();

        // a reader that holds the group rows up to the watermark and has all base rows below
        // it: nothing lets it emit a row, so it waits; it is answered when the watermark moves
        CompletableFuture<FetchLogResultForBucket> parked =
                clientFetch(
                        10L, projection, Integer.MAX_VALUE, 1, 60_000, -1L, Collections.emptyMap());
        Thread.sleep(300);
        assertThat(parked).isNotDone();
        followerFetch(2, 20L, 20L);
        followerFetch(3, 20L, 20L);
        FetchLogResultForBucket woken = parked.get(20, TimeUnit.SECONDS);
        assertThat(batchRanges(woken.recordsOrEmpty())).containsExactly(new long[] {10, 19});
        assertThat(batchRanges(woken.columnGroups().get(GROUP).getRecords()))
                .containsExactly(new long[] {10, 19});

        // A reader holding group rows is answered at once with the base records, also when it
        // asks for a minimum and is willing to wait: the response lets it emit rows.
        FetchLogResultForBucket immediate =
                clientFetch(
                                12L,
                                projection,
                                Integer.MAX_VALUE,
                                1,
                                60_000,
                                -1L,
                                Collections.singletonMap(GROUP, 20L))
                        .get(5, TimeUnit.SECONDS);
        assertThat(batchRanges(immediate.recordsOrEmpty())).containsExactly(new long[] {10, 19});
        assertThat(immediate.columnGroups().get(GROUP).getRecords().sizeInBytes()).isEqualTo(0);
        assertThat(
                        replica.hasRowsForColumnGroupReader(
                                Collections.singletonList(GROUP),
                                12L,
                                -1L,
                                Collections.singletonMap(GROUP, 20L)))
                .isTrue();
        // at the end of everything it has nothing to wait for but new rows
        assertThat(
                        replica.hasRowsForColumnGroupReader(
                                Collections.singletonList(GROUP),
                                20L,
                                -1L,
                                Collections.singletonMap(GROUP, 20L)))
                .isFalse();
    }

    @Test
    void testReaderHoldingBaseRowsParksAtTheCeilingAndWakes() throws Exception {
        Replica replica = makeLeader(Arrays.asList(1, 2, 3), Arrays.asList(1, 2, 3));
        appendBaseAndCommit(10);
        appendColumns(0, 5, 1).get();
        appendColumns(5, 5, 1).get();
        followerFetch(2, 10L, 5L);
        followerFetch(3, 10L, 5L);
        assertThat(groupHighWatermark(replica)).isEqualTo(5L);

        // the reader emitted [0, 5) and holds the whole base batch [0, 10): at the watermark
        // it waits, although the response would not carry any base record anyway
        CompletableFuture<FetchLogResultForBucket> parked =
                clientFetch(5L, new int[] {0, 2}, Integer.MAX_VALUE, 1, 60_000, 10L);
        Thread.sleep(300);
        assertThat(parked).isNotDone();
        followerFetch(2, 10L, 10L);
        followerFetch(3, 10L, 10L);
        FetchLogResultForBucket woken = parked.get(20, TimeUnit.SECONDS);
        // group rows only: it already holds the base rows
        assertThat(woken.recordsOrEmpty().sizeInBytes()).isEqualTo(0);
        assertThat(batchRanges(woken.columnGroups().get(GROUP).getRecords()))
                .containsExactly(new long[] {5, 9});

        // with group rows available for held base rows the fetch is answered at once, even
        // though it returns no base bytes and asks for a minimum
        FetchLogResultForBucket immediate =
                clientFetch(5L, new int[] {0, 2}, Integer.MAX_VALUE, 1, 60_000, 10L)
                        .get(5, TimeUnit.SECONDS);
        assertThat(immediate.recordsOrEmpty().sizeInBytes()).isEqualTo(0);
        assertThat(immediate.columnGroups().get(GROUP).getRecords().sizeInBytes()).isGreaterThan(0);
    }

    @Test
    void testReaderWithNothingServableBelowTheCeilingParks() throws Exception {
        Replica replica = makeLeader(Arrays.asList(1, 2, 3), Arrays.asList(1, 2, 3));
        appendBaseAndCommit(10);
        appendColumns(0, 10, 1).get();
        // A watermark inside the only group batch [0, 9] (it cannot happen with real followers,
        // which hold whole batches): the reader at 0 is below its ceiling (3), but the batch is
        // not sent to it.
        followerFetch(2, 10L, 3L);
        followerFetch(3, 10L, 3L);
        assertThat(groupHighWatermark(replica)).isEqualTo(3L);
        assertThat(replica.columnGroupFetchCeiling(Collections.singletonList(GROUP))).isEqualTo(3L);
        assertThat(hasRowsFor(replica, 0L)).isFalse();

        // it waits like a reader at the ceiling (it used to be answered empty at once, again and
        // again), with and without base rows held
        CompletableFuture<FetchLogResultForBucket> parked =
                clientFetch(0L, new int[] {0, 2}, Integer.MAX_VALUE, 1, 60_000);
        CompletableFuture<FetchLogResultForBucket> parkedHolding =
                clientFetch(0L, new int[] {0, 2}, Integer.MAX_VALUE, 1, 60_000, 10L);
        Thread.sleep(300);
        assertThat(parked).isNotDone();
        assertThat(parkedHolding).isNotDone();
        // a watermark that moves but still leaves nothing to send does not complete it either
        followerFetch(2, 10L, 6L);
        followerFetch(3, 10L, 6L);
        assertThat(groupHighWatermark(replica)).isEqualTo(6L);
        Thread.sleep(300);
        assertThat(parked).isNotDone();
        assertThat(parkedHolding).isNotDone();

        followerFetch(2, 10L, 10L);
        followerFetch(3, 10L, 10L);
        assertThat(hasRowsFor(replica, 0L)).isTrue();
        FetchLogResultForBucket woken = parked.get(20, TimeUnit.SECONDS);
        assertThat(lastOffset(woken.recordsOrEmpty())).isEqualTo(9L);
        assertThat(batchRanges(woken.columnGroups().get(GROUP).getRecords()))
                .containsExactly(new long[] {0, 9});
        FetchLogResultForBucket wokenHolding = parkedHolding.get(20, TimeUnit.SECONDS);
        assertThat(wokenHolding.recordsOrEmpty().sizeInBytes()).isEqualTo(0);
        assertThat(batchRanges(wokenHolding.columnGroups().get(GROUP).getRecords()))
                .containsExactly(new long[] {0, 9});
    }

    @Test
    void testParkedGroupReaderIsAnsweredAtOnceWhenTheReplicaStopsLeading() throws Exception {
        Replica replica = makeLeader(Arrays.asList(1, 2, 3), Arrays.asList(1, 2, 3));
        appendBaseAndCommit(10);
        appendColumns(0, 10, 1).get();
        assertThat(groupHighWatermark(replica)).isEqualTo(0L);
        // parked at its ceiling, without and with base rows held
        CompletableFuture<FetchLogResultForBucket> parked =
                clientFetch(0L, new int[] {0, 2}, Integer.MAX_VALUE, 1, 60_000);
        CompletableFuture<FetchLogResultForBucket> parkedHolding =
                clientFetch(0L, new int[] {0, 2}, Integer.MAX_VALUE, 1, 60_000, 10L);
        Thread.sleep(300);
        assertThat(parked).isNotDone();
        assertThat(parkedHolding).isNotDone();

        // The replica becomes a follower. The reader must hear of it now, not after its max
        // wait: leadership is checked before the ceiling.
        elect(2, INITIAL_LEADER_EPOCH + 1, Arrays.asList(1, 2, 3), Arrays.asList(1, 2, 3));
        assertThatThrownBy(() -> parked.get(10, TimeUnit.SECONDS))
                .hasCauseInstanceOf(NotLeaderOrFollowerException.class);
        assertThatThrownBy(() -> parkedHolding.get(10, TimeUnit.SECONDS))
                .hasCauseInstanceOf(NotLeaderOrFollowerException.class);
    }

    @Test
    void testResponseCoversOneCommonOffsetRangeWideBase() throws Exception {
        makeLeader(Collections.singletonList(1), Collections.singletonList(1));
        int total = 400;
        // wide base rows (about 2 KB each) in batches of 10, narrow group rows in batches of 5
        for (int i = 0; i < total; i += 10) {
            appendBase(wideRows(i, 10, 2048));
        }
        for (int i = 0; i < total; i += 5) {
            appendColumns(i, 5, 1).get();
        }
        int maxBytes = 64 * 1024;

        long offset = 0;
        int fetches = 0;
        long groupRowsShipped = 0;
        while (offset < total) {
            // no projection: the base batches are shipped as they are
            FetchLogResultForBucket result =
                    clientFetch(offset, null, maxBytes, 0, 0).get(20, TimeUnit.SECONDS);
            fetches++;
            List<long[]> base = batchRanges(result.recordsOrEmpty());
            List<long[]> groupBatches = batchRanges(result.columnGroups().get(GROUP).getRecords());
            assertThat(base).isNotEmpty();
            assertThat(groupBatches).isNotEmpty();
            long baseEnd = base.get(base.size() - 1)[1] + 1;
            long groupEnd = groupBatches.get(groupBatches.size() - 1)[1] + 1;
            // here the base budget ends first, and the group rows stop with it: the narrow
            // group could ship every remaining row within its own 64 KB, but no group batch
            // that lies wholly beyond the base rows is shipped
            assertThat(baseEnd - offset).isLessThan(total / 2);
            assertThat(groupEnd).isEqualTo(baseEnd);
            for (long[] batch : groupBatches) {
                groupRowsShipped += batch[1] - Math.max(batch[0], offset) + 1;
            }
            offset = Math.min(baseEnd, groupEnd);
        }
        assertThat(offset).isEqualTo(total);
        assertThat(groupRowsShipped).isEqualTo(total);
        assertThat(fetches).isGreaterThan(1);
    }

    @Test
    void testGatedReaderParksUntilTheCeilingMoves() throws Exception {
        Replica replica = makeLeader(Arrays.asList(1, 2, 3), Arrays.asList(1, 2, 3));
        appendBaseAndCommit(10);
        // two group batches: [0, 5] and [6, 9]
        appendColumns(0, 6, 1).get();
        appendColumns(6, 4, 1).get();
        assertThat(groupHighWatermark(replica)).isEqualTo(0L);
        assertThat(replica.getLogHighWatermark()).isEqualTo(10L);

        // A reader of the group at the committed enrichment watermark, with base rows available
        // beyond it: it has nothing to return, so it waits like a reader that is caught up to
        // the high watermark (it used to be answered at once, in a loop).
        CompletableFuture<FetchLogResultForBucket> parked =
                clientFetch(0L, new int[] {0, 2}, Integer.MAX_VALUE, 1, 60_000);
        // a reader that does not touch the group is served immediately
        FetchLogResultForBucket baseOnly =
                clientFetch(0L, new int[] {0, 1}, Integer.MAX_VALUE, 1, 60_000)
                        .get(20, TimeUnit.SECONDS);
        assertThat(lastOffset(baseOnly.recordsOrEmpty())).isEqualTo(9L);
        Thread.sleep(300);
        assertThat(parked).isNotDone();

        // more base rows do not wake it: its ceiling did not move
        appendBaseAndCommit(5);
        assertThat(replica.getLogHighWatermark()).isEqualTo(15L);
        // one follower holding the group is not enough either
        followerFetch(2, 15L, 10L);
        Thread.sleep(300);
        assertThat(parked).isNotDone();

        // the watermark of the group advances: the reader is completed with the rows below it
        followerFetch(3, 15L, 6L);
        assertThat(groupHighWatermark(replica)).isEqualTo(6L);
        FetchLogResultForBucket woken = parked.get(20, TimeUnit.SECONDS);
        assertThat(woken.recordsOrEmpty().sizeInBytes()).isGreaterThan(0);
        assertThat(woken.columnGroups().get(GROUP).getHighWatermark()).isEqualTo(6L);

        // parked again at the new ceiling, with a max wait this time: it times out cleanly
        long start = System.nanoTime();
        FetchLogResultForBucket timedOut =
                clientFetch(6L, new int[] {0, 2}, Integer.MAX_VALUE, 1, 400)
                        .get(20, TimeUnit.SECONDS);
        long waitedMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - start);
        assertThat(timedOut.succeeded()).isTrue();
        assertThat(timedOut.recordsOrEmpty().sizeInBytes()).isEqualTo(0);
        assertThat(timedOut.columnGroups().get(GROUP).getHighWatermark()).isEqualTo(6L);
        assertThat(waitedMs).isGreaterThanOrEqualTo(350L);

        // a write that commits right away (the remaining followers already hold the rows)
        // wakes a parked reader too
        CompletableFuture<FetchLogResultForBucket> parkedAgain =
                clientFetch(6L, new int[] {0, 2}, Integer.MAX_VALUE, 1, 60_000);
        Thread.sleep(200);
        assertThat(parkedAgain).isNotDone();
        followerFetch(3, 15L, 10L);
        assertThat(parkedAgain.get(20, TimeUnit.SECONDS).recordsOrEmpty().sizeInBytes())
                .isGreaterThan(0);
    }

    @Test
    void testTableWithoutColumnGroupsIsUntouched() throws Exception {
        TablePath plainPath = TablePath.of("test_db_1", "test_plain_table");
        long plainTableId = 250009L;
        TableBucket plain = new TableBucket(plainTableId, 0);
        Schema plainSchema =
                Schema.newBuilder()
                        .column("a", DataTypes.INT())
                        .column("b", DataTypes.STRING())
                        .build();
        registerTableInZkClient(
                plainPath,
                plainSchema,
                plainTableId,
                Collections.emptyList(),
                Collections.emptyMap());
        makeLeaderAndFollower(
                Collections.singletonList(
                        new NotifyLeaderAndIsrData(
                                PhysicalTablePath.of(plainPath),
                                plain,
                                Arrays.asList(1, 2, 3),
                                new LeaderAndIsr(
                                        TABLET_SERVER_ID,
                                        INITIAL_LEADER_EPOCH,
                                        Arrays.asList(1, 2, 3),
                                        Collections.emptyList(),
                                        INITIAL_COORDINATOR_EPOCH,
                                        INITIAL_BUCKET_EPOCH))));
        Replica replica = replicaManager.getReplicaOrException(plain);
        CompletableFuture<List<ProduceLogResultForBucket>> appended = new CompletableFuture<>();
        replicaManager.appendRecordsToLog(
                20000, 1, Collections.singletonMap(plain, rows(0, 10)), null, appended::complete);
        assertThat(appended.get().get(0).succeeded()).isTrue();

        // a follower of such a table sends no cursor and gets no column-group entry
        assertThat(replica.columnGroupFetchOffsets()).isEmpty();
        for (int follower : Arrays.asList(2, 3)) {
            CompletableFuture<Map<TableBucket, FetchLogResultForBucket>> future =
                    new CompletableFuture<>();
            replicaManager.fetchLogRecords(
                    new FetchParamsBuilder(follower, Integer.MAX_VALUE).build(),
                    Collections.singletonMap(
                            plain, new FetchReqInfo(plainTableId, 10L, Integer.MAX_VALUE)),
                    null,
                    future::complete);
            assertThat(future.get(20, TimeUnit.SECONDS).get(plain).columnGroups()).isEmpty();
        }
        assertThat(replica.getLogHighWatermark()).isEqualTo(10L);
        assertThat(replica.getFollowerColumnGroupEndOffsets()).isEmpty();
        assertThat(replica.columnGroupFetchCeiling(Collections.emptyList()))
                .isEqualTo(Long.MAX_VALUE);

        // a reader gets the bytes of the log segment as they are on disk, and nothing else
        CompletableFuture<Map<TableBucket, FetchLogResultForBucket>> future =
                new CompletableFuture<>();
        replicaManager.fetchLogRecords(
                new FetchParamsBuilder(-1, Integer.MAX_VALUE).build(),
                Collections.singletonMap(
                        plain, new FetchReqInfo(plainTableId, 0L, Integer.MAX_VALUE)),
                null,
                future::complete);
        FetchLogResultForBucket result = future.get(20, TimeUnit.SECONDS).get(plain);
        assertThat(result.columnGroups()).isEmpty();
        LogTablet logTablet = replica.getLogTablet();
        File segmentFile = logTablet.logSegments().get(0).getFileLogRecords().file();
        assertThat(result.recordsOrEmpty()).isInstanceOf(FileLogRecords.class);
        ByteBuffer shipped = ByteBuffer.allocate(result.recordsOrEmpty().sizeInBytes());
        ((FileLogRecords) result.recordsOrEmpty()).readInto(shipped, 0);
        assertThat(shipped.array()).isEqualTo(Files.readAllBytes(segmentFile.toPath()));
        FetchLogResponse response =
                ServerRpcMessageUtils.makeFetchLogResponse(Collections.singletonMap(plain, result));
        assertThat(response.getTablesRespAt(0).getBucketsRespAt(0).getColumnGroupsCount())
                .isEqualTo(0);

        // no shadow artefact on disk: no group directory, and no group checkpoint file
        assertThat(logTablet.getColumnGroupLogs()).isEmpty();
        assertThat(ColumnGroupLog.discoverGroups(segmentFile.getParentFile())).isEmpty();
        replicaManager.checkpointHighWatermarks();
        assertThat(new File(logTablet.getDataDir(), "high-watermark-checkpoint")).exists();
        assertThat(
                        new File(
                                logTablet.getDataDir(),
                                COLUMN_GROUP_HIGH_WATERMARK_CHECKPOINT_FILE_NAME))
                .doesNotExist();
    }

    // ------------------------------------------------------------------------------------------

    private void restartTabletServer() throws Exception {
        replicaManager.shutdown();
        logManager.shutdown();
        startTabletServer();
    }

    /** Starts the log manager and the replica manager again on the same data directory. */
    private void startTabletServer() throws Exception {
        restartScheduler = new FlussScheduler(2);
        restartScheduler.startup();
        logManager =
                LogManager.create(
                        conf,
                        zkClient,
                        restartScheduler,
                        manualClock,
                        TestingMetricGroups.TABLET_SERVER_METRICS,
                        localDiskManager);
        logManager.startup();
        replicaManager = buildReplicaManager(testCoordinatorGateway);
        replicaManager.startup();
    }

    private Replica makeLeader(List<Integer> replicas, List<Integer> isr) throws Exception {
        return elect(TABLET_SERVER_ID, INITIAL_LEADER_EPOCH, replicas, isr);
    }

    private Replica elect(int leader, int leaderEpoch, List<Integer> replicas, List<Integer> isr)
            throws Exception {
        if (!zkClient.tableExist(TABLE_PATH)) {
            registerTableInZkClient(
                    TABLE_PATH, SCHEMA, TABLE_ID, Collections.emptyList(), Collections.emptyMap());
        }
        makeLeaderAndFollower(
                Collections.singletonList(
                        new NotifyLeaderAndIsrData(
                                PhysicalTablePath.of(TABLE_PATH),
                                tb,
                                replicas,
                                new LeaderAndIsr(
                                        leader,
                                        leaderEpoch,
                                        isr,
                                        Collections.emptyList(),
                                        INITIAL_COORDINATOR_EPOCH,
                                        INITIAL_BUCKET_EPOCH))));
        return replicaManager.getReplicaOrException(tb);
    }

    private static boolean hasRowsFor(Replica replica, long offset) {
        return replica.hasRowsForColumnGroupReader(
                Collections.singletonList(GROUP), offset, -1L, Collections.emptyMap());
    }

    private static long groupHighWatermark(Replica replica) {
        return replica.getLogTablet().getColumnGroupLog(GROUP).highWatermark();
    }

    private static MemoryLogRecords rows(int from, int count) throws Exception {
        List<Object[]> objects = new ArrayList<>();
        for (int i = from; i < from + count; i++) {
            objects.add(new Object[] {i, "v" + i});
        }
        return genMemoryLogRecordsByObject(objects);
    }

    private static MemoryLogRecords groupRows(int from, int count) throws Exception {
        List<Object[]> objects = new ArrayList<>();
        for (int i = from; i < from + count; i++) {
            objects.add(new Object[] {"v" + i});
        }
        return stringGroupRecords(objects);
    }

    /** Rows whose string column holds {@code width} hard-to-compress characters. */
    private static MemoryLogRecords wideRows(int from, int count, int width) throws Exception {
        return genMemoryLogRecordsByObject(wideObjects(from, count, width));
    }

    /** The rows of {@link #wideRows} as rows of the column group. */
    private static MemoryLogRecords wideGroupRows(int from, int count, int width) throws Exception {
        return stringGroupRecords(wideObjects(from, count, width));
    }

    private static List<Object[]> wideObjects(int from, int count, int width) {
        List<Object[]> objects = new ArrayList<>();
        for (int i = from; i < from + count; i++) {
            Random random = new Random(i);
            StringBuilder builder = new StringBuilder(width);
            for (int c = 0; c < width; c++) {
                builder.append((char) ('!' + random.nextInt(90)));
            }
            objects.add(new Object[] {i, builder.toString()});
        }
        return objects;
    }

    private void appendBase(int count) throws Exception {
        LogTablet logTablet = replicaManager.getReplicaOrException(tb).getLogTablet();
        appendBase(rows((int) logTablet.localLogEndOffset(), count));
    }

    private void appendBase(MemoryLogRecords records) throws Exception {
        CompletableFuture<List<ProduceLogResultForBucket>> future = new CompletableFuture<>();
        replicaManager.appendRecordsToLog(
                20000, 1, Collections.singletonMap(tb, records), null, future::complete);
        assertThat(future.get().get(0).succeeded()).isTrue();
    }

    /** Appends base rows and lets both followers replicate them, so they are committed. */
    private void appendBaseAndCommit(int count) throws Exception {
        appendBase(count);
        Replica replica = replicaManager.getReplicaOrException(tb);
        long logEndOffset = replica.getLocalLogEndOffset();
        // followers that have not fetched any column group yet send their cursors as they are
        Map<Integer, Map<String, Long>> cursors = replica.getFollowerColumnGroupEndOffsets();
        for (int follower : Arrays.asList(2, 3)) {
            Map<String, Long> known = cursors.get(follower);
            followerFetch(follower, logEndOffset, known == null ? null : known.get(GROUP));
        }
        assertThat(replica.getLogHighWatermark()).isEqualTo(logEndOffset);
    }

    private CompletableFuture<ProduceLogColumnsResultForBucket> appendColumns(
            int firstSourceOffset, int count, int acks) throws Exception {
        return appendColumns(firstSourceOffset, count, acks, 20000);
    }

    private CompletableFuture<ProduceLogColumnsResultForBucket> appendColumns(
            int firstSourceOffset, int count, int acks, int timeoutMs) throws Exception {
        return appendColumns(
                firstSourceOffset, groupRows(firstSourceOffset, count), acks, timeoutMs);
    }

    private CompletableFuture<ProduceLogColumnsResultForBucket> appendColumns(
            int firstSourceOffset, MemoryLogRecords records, int acks) throws Exception {
        return appendColumns(firstSourceOffset, records, acks, 20000);
    }

    private CompletableFuture<ProduceLogColumnsResultForBucket> appendColumns(
            int firstSourceOffset, MemoryLogRecords records, int acks, int timeoutMs)
            throws Exception {
        CompletableFuture<ProduceLogColumnsResultForBucket> future = new CompletableFuture<>();
        replicaManager.appendColumnsToLog(
                timeoutMs,
                acks,
                GROUP,
                Collections.singletonMap(tb, new ColumnGroupWriteData(firstSourceOffset, records)),
                results -> future.complete(results.get(0)));
        return future;
    }

    /**
     * A fetch from {@code followerId} whose base log ends at {@code baseOffset} and whose log of
     * the column group ends at {@code groupCursor} (null: the follower sends no cursor).
     */
    private FetchLogResultForBucket followerFetch(
            int followerId, long baseOffset, @Nullable Long groupCursor) throws Exception {
        Map<String, Long> cursors =
                groupCursor == null
                        ? Collections.emptyMap()
                        : Collections.singletonMap(GROUP, groupCursor);
        CompletableFuture<Map<TableBucket, FetchLogResultForBucket>> future =
                new CompletableFuture<>();
        replicaManager.fetchLogRecords(
                new FetchParamsBuilder(
                                followerId,
                                (int)
                                        conf.get(ConfigOptions.LOG_REPLICA_FETCH_MAX_BYTES)
                                                .getBytes())
                        .build(),
                Collections.singletonMap(
                        tb,
                        new FetchReqInfo(
                                TABLE_ID,
                                baseOffset,
                                Integer.MAX_VALUE,
                                null,
                                Collections.emptyMap(),
                                cursors,
                                -1L,
                                Collections.emptyMap())),
                null,
                future::complete);
        FetchLogResultForBucket result = future.get(20, TimeUnit.SECONDS).get(tb);
        assertThat(result.succeeded()).isTrue();
        return result;
    }

    /** A client fetch that may wait on the server: {@code maxWaitMs} 0 answers at once. */
    private CompletableFuture<FetchLogResultForBucket> clientFetch(
            long offset, @Nullable int[] projection, int maxBytes, int minBytes, long maxWaitMs) {
        return clientFetch(offset, projection, maxBytes, minBytes, maxWaitMs, -1L);
    }

    /** A client fetch of a reader that holds the base rows {@code [offset, baseHeldEndOffset)}. */
    private CompletableFuture<FetchLogResultForBucket> clientFetch(
            long offset,
            @Nullable int[] projection,
            int maxBytes,
            int minBytes,
            long maxWaitMs,
            long baseHeldEndOffset) {
        return clientFetch(
                offset,
                projection,
                maxBytes,
                minBytes,
                maxWaitMs,
                baseHeldEndOffset,
                Collections.emptyMap());
    }

    /**
     * A client fetch of a reader that holds the base rows {@code [offset, baseHeldEndOffset)} and,
     * per group in {@code groupHeldEndOffsets}, the group's rows from {@code offset} to the given
     * end.
     */
    private CompletableFuture<FetchLogResultForBucket> clientFetch(
            long offset,
            @Nullable int[] projection,
            int maxBytes,
            int minBytes,
            long maxWaitMs,
            long baseHeldEndOffset,
            Map<String, Long> groupHeldEndOffsets) {
        CompletableFuture<FetchLogResultForBucket> future = new CompletableFuture<>();
        replicaManager.fetchLogRecords(
                new FetchParamsBuilder(-1, maxBytes)
                        .withMinFetchBytes(minBytes)
                        .withMaxWaitMs(maxWaitMs)
                        .build(),
                Collections.singletonMap(
                        tb,
                        new FetchReqInfo(
                                TABLE_ID,
                                offset,
                                maxBytes,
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

    private FetchLogResultForBucket clientFetch(long offset, @Nullable int[] projection)
            throws Exception {
        CompletableFuture<Map<TableBucket, FetchLogResultForBucket>> future =
                new CompletableFuture<>();
        replicaManager.fetchLogRecords(
                new FetchParamsBuilder(-1, Integer.MAX_VALUE).build(),
                Collections.singletonMap(
                        tb,
                        new FetchReqInfo(
                                TABLE_ID,
                                offset,
                                Integer.MAX_VALUE,
                                projection,
                                Collections.emptyMap())),
                null,
                future::complete);
        FetchLogResultForBucket result = future.get(20, TimeUnit.SECONDS).get(tb);
        assertThat(result.succeeded()).isTrue();
        return result;
    }

    private FetchLogResultForBucket fetchHolding(
            long offset, int[] projection, long baseHeldEndOffset, long groupHeldEndOffset)
            throws Exception {
        return clientFetch(
                        offset,
                        projection,
                        Integer.MAX_VALUE,
                        0,
                        0,
                        baseHeldEndOffset,
                        Collections.singletonMap(GROUP, groupHeldEndOffset))
                .get(20, TimeUnit.SECONDS);
    }

    /** What {@link #readHoldingRows} saw. */
    private static final class ReadStats {
        private int fetches;
        private int baseOnly;
        private int groupOnly;
        private int mixed;
        private long baseRowsShipped;
        private long groupRowsShipped;
    }

    /**
     * Reads {@code [0, total)} with all columns the way a reader does: it emits rows as far as it
     * has them of both streams, keeps the rest of the stream that reaches further, and announces it
     * with its next fetch. Checks that every response continues each stream exactly where the
     * reader's rows of it end.
     */
    private ReadStats readHoldingRows(int total, int maxBytes) throws Exception {
        ReadStats stats = new ReadStats();
        long offset = 0;
        long baseEnd = 0;
        long groupEnd = 0;
        while (offset < total) {
            long baseHeld = baseEnd > offset ? baseEnd : -1L;
            Map<String, Long> groupHeld =
                    groupEnd > offset
                            ? Collections.singletonMap(GROUP, groupEnd)
                            : Collections.emptyMap();
            // a reader never holds rows of both
            assertThat(baseHeld >= 0 && !groupHeld.isEmpty()).isFalse();
            FetchLogResultForBucket result =
                    clientFetch(offset, null, maxBytes, 0, 0, baseHeld, groupHeld)
                            .get(20, TimeUnit.SECONDS);
            stats.fetches++;
            List<long[]> base = batchRanges(result.recordsOrEmpty());
            List<long[]> group = batchRanges(result.columnGroups().get(GROUP).getRecords());
            if (base.isEmpty()) {
                assertThat(group).isNotEmpty();
                stats.groupOnly++;
            } else if (group.isEmpty()) {
                stats.baseOnly++;
            } else {
                stats.mixed++;
            }
            if (!base.isEmpty()) {
                // continues the base rows held (batches are whole, and contiguous)
                assertThat(base.get(0)[0]).isEqualTo(baseEnd);
                for (long[] batch : base) {
                    assertThat(batch[0]).isEqualTo(baseEnd);
                    baseEnd = batch[1] + 1;
                    stats.baseRowsShipped += batch[1] - batch[0] + 1;
                }
            }
            if (!group.isEmpty()) {
                for (long[] batch : group) {
                    assertThat(batch[0]).isEqualTo(groupEnd);
                    groupEnd = batch[1] + 1;
                    stats.groupRowsShipped += batch[1] - batch[0] + 1;
                }
            }
            long emittedTo = Math.min(baseEnd, groupEnd);
            // every response lets the reader emit at least one more row
            assertThat(emittedTo).isGreaterThan(offset);
            offset = emittedTo;
        }
        assertThat(offset).isEqualTo(total);
        return stats;
    }

    private static List<long[]> batchRanges(LogRecords records) {
        List<long[]> ranges = new ArrayList<>();
        for (LogRecordBatch batch : records.batches()) {
            ranges.add(new long[] {batch.baseLogOffset(), batch.lastLogOffset()});
        }
        return ranges;
    }

    private static long lastOffset(LogRecords records) {
        long last = -1L;
        for (LogRecordBatch batch : records.batches()) {
            last = batch.lastLogOffset();
        }
        return last;
    }
}
