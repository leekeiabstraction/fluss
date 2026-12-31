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

package org.apache.fluss.server.replica.fetcher;

import org.apache.fluss.cluster.Endpoint;
import org.apache.fluss.cluster.ServerNode;
import org.apache.fluss.cluster.ServerType;
import org.apache.fluss.config.ConfigOptions;
import org.apache.fluss.config.Configuration;
import org.apache.fluss.exception.FlussRuntimeException;
import org.apache.fluss.metadata.PhysicalTablePath;
import org.apache.fluss.metadata.Schema;
import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.metadata.TableDescriptor;
import org.apache.fluss.metadata.TablePath;
import org.apache.fluss.record.BytesViewLogRecords;
import org.apache.fluss.record.LogRecordBatch;
import org.apache.fluss.record.LogRecords;
import org.apache.fluss.record.MemoryLogRecords;
import org.apache.fluss.rpc.RpcClient;
import org.apache.fluss.rpc.entity.ColumnGroupFetchResult;
import org.apache.fluss.rpc.entity.FetchLogResultForBucket;
import org.apache.fluss.rpc.entity.ProduceLogColumnsResultForBucket;
import org.apache.fluss.rpc.entity.ProduceLogResultForBucket;
import org.apache.fluss.rpc.metrics.TestingClientMetricGroup;
import org.apache.fluss.server.coordinator.LakeCatalogDynamicLoader;
import org.apache.fluss.server.coordinator.MetadataManager;
import org.apache.fluss.server.coordinator.TestCoordinatorGateway;
import org.apache.fluss.server.entity.ColumnGroupWriteData;
import org.apache.fluss.server.entity.FetchReqInfo;
import org.apache.fluss.server.entity.NotifyLeaderAndIsrData;
import org.apache.fluss.server.entity.NotifyLeaderAndIsrResultForBucket;
import org.apache.fluss.server.kv.scan.ScannerManager;
import org.apache.fluss.server.kv.snapshot.TestingCompletedKvSnapshotCommitter;
import org.apache.fluss.server.log.ColumnGroupLog;
import org.apache.fluss.server.log.FetchParamsBuilder;
import org.apache.fluss.server.log.LogManager;
import org.apache.fluss.server.log.LogTablet;
import org.apache.fluss.server.metadata.ClusterMetadata;
import org.apache.fluss.server.metadata.ServerInfo;
import org.apache.fluss.server.metadata.TabletServerMetadataCache;
import org.apache.fluss.server.metrics.group.TestingMetricGroups;
import org.apache.fluss.server.replica.Replica;
import org.apache.fluss.server.replica.ReplicaManager;
import org.apache.fluss.server.storage.LocalDiskManager;
import org.apache.fluss.server.zk.NOPErrorHandler;
import org.apache.fluss.server.zk.ZooKeeperClient;
import org.apache.fluss.server.zk.ZooKeeperExtension;
import org.apache.fluss.server.zk.data.LeaderAndIsr;
import org.apache.fluss.server.zk.data.TableRegistration;
import org.apache.fluss.testutils.common.AllCallbackWrapper;
import org.apache.fluss.types.DataTypes;
import org.apache.fluss.utils.clock.ManualClock;
import org.apache.fluss.utils.concurrent.FlussScheduler;
import org.apache.fluss.utils.concurrent.Scheduler;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.junit.jupiter.api.io.TempDir;

import javax.annotation.Nullable;

import java.io.File;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;

import static org.apache.fluss.record.TestData.DEFAULT_REMOTE_DATA_DIR;
import static org.apache.fluss.server.coordinator.CoordinatorContext.INITIAL_COORDINATOR_EPOCH;
import static org.apache.fluss.server.log.ColumnGroupTestRecords.stringGroupRecords;
import static org.apache.fluss.server.metrics.group.TestingMetricGroups.USER_METRICS;
import static org.apache.fluss.server.zk.data.LeaderAndIsr.INITIAL_BUCKET_EPOCH;
import static org.apache.fluss.server.zk.data.LeaderAndIsr.INITIAL_LEADER_EPOCH;
import static org.apache.fluss.testutils.DataTestUtils.genMemoryLogRecordsByObject;
import static org.apache.fluss.testutils.common.CommonTestUtils.retry;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * Tests of column-group replication (FIP-45) with three replicas and real {@link
 * ReplicaFetcherThread}s: propagation of group rows and of the group high watermark (committed
 * enrichment watermark, CEW) to followers, leader failover, and follower bootstrap.
 */
class ColumnGroupReplicationTest {

    @RegisterExtension
    public static final AllCallbackWrapper<ZooKeeperExtension> ZOO_KEEPER_EXTENSION_WRAPPER =
            new AllCallbackWrapper<>(new ZooKeeperExtension());

    private static final String GROUP = "geo";
    private static final long TABLE_ID = 250002L;
    private static final TablePath TABLE_PATH =
            TablePath.of("test_db_1", "test_column_group_replication");

    private static final Schema SCHEMA =
            Schema.newBuilder()
                    .column("a", DataTypes.INT())
                    .column("b", DataTypes.STRING())
                    .column("geo", DataTypes.STRING())
                    .columnGroup(GROUP)
                    .build();

    private static final Duration TIMEOUT = Duration.ofSeconds(30);

    private static ZooKeeperClient zkClient;

    private @TempDir File tempDir;
    private final TableBucket tb = new TableBucket(TABLE_ID, 0);
    private final ManualClock manualClock = new ManualClock(System.currentTimeMillis());
    private final Map<Integer, ReplicaManager> replicaManagers = new HashMap<>();
    private final Map<Integer, LocalDiskManager> diskManagers = new HashMap<>();
    private final Map<Integer, ReplicaFetcherThread> fetchers = new HashMap<>();
    private final List<Scheduler> schedulers = new ArrayList<>();
    private ExecutorService ioExecutor;
    private int leaderEpoch = INITIAL_LEADER_EPOCH;
    private int leaderId;
    private List<Integer> assignedReplicas = Collections.emptyList();

    @BeforeAll
    static void baseBeforeAll() {
        zkClient =
                ZOO_KEEPER_EXTENSION_WRAPPER
                        .getCustomExtension()
                        .getZooKeeperClient(NOPErrorHandler.INSTANCE);
    }

    @BeforeEach
    void setup() throws Exception {
        ZOO_KEEPER_EXTENSION_WRAPPER.getCustomExtension().cleanupRoot();
        ioExecutor = Executors.newSingleThreadExecutor();
        zkClient.registerTable(
                TABLE_PATH,
                TableRegistration.newTable(
                        TABLE_ID,
                        DEFAULT_REMOTE_DATA_DIR,
                        TableDescriptor.builder().schema(SCHEMA).distributedBy(1).build()));
        zkClient.registerFirstSchema(TABLE_PATH, SCHEMA);
        for (int serverId : Arrays.asList(1, 2, 3)) {
            LocalDiskManager diskManager = createLocalDiskManager(serverId);
            diskManagers.put(serverId, diskManager);
            replicaManagers.put(serverId, createReplicaManager(serverId, diskManager));
        }
    }

    @AfterEach
    void tearDown() throws Exception {
        stopFetchers();
        for (ReplicaManager replicaManager : replicaManagers.values()) {
            replicaManager.shutdown();
        }
        for (Scheduler scheduler : schedulers) {
            scheduler.shutdown();
        }
        for (LocalDiskManager diskManager : diskManagers.values()) {
            diskManager.close();
        }
        ioExecutor.shutdownNow();
    }

    // ------------------------------------------------------------------------------------------

    @Test
    void testGroupRowsAndHighWatermarkPropagateToFollowers() throws Exception {
        elect(1, Arrays.asList(1, 2, 3), Arrays.asList(1, 2, 3));
        startFetchers();
        appendBase(20);

        // acks=all returns once every in-sync follower holds the rows
        ProduceLogColumnsResultForBucket result =
                appendColumns(0, 10, -1).get(30, TimeUnit.SECONDS);
        assertThat(result.succeeded()).isTrue();
        assertThat(result.getHighWatermark()).isEqualTo(10L);
        appendColumns(10, 5, 1).get(30, TimeUnit.SECONDS);

        ByteBuffer leaderBytes = groupBytes(1, 0, 14);
        for (int follower : Arrays.asList(2, 3)) {
            retry(
                    TIMEOUT,
                    () -> {
                        // the rows, byte for byte, and the watermark the leader computed
                        assertThat(groupLog(follower).logEndOffset()).isEqualTo(15L);
                        assertThat(groupLog(follower).highWatermark()).isEqualTo(15L);
                    });
            assertThat(groupBytes(follower, 0, 14)).isEqualTo(leaderBytes);
            assertThat(batchRanges(follower))
                    .containsExactly(new long[] {0, 9}, new long[] {10, 14});
            // a replica never holds group rows for base rows it does not have
            assertThat(groupLog(follower).logEndOffset())
                    .isLessThanOrEqualTo(replica(follower).getLocalLogEndOffset());
        }
        assertThat(groupLog(1).highWatermark()).isEqualTo(15L);
        // replicating a group does not disturb the ISR
        assertThat(replica(1).getIsr()).containsExactlyInAnyOrder(1, 2, 3);
    }

    @Test
    void testFailoverDropsUncommittedGroupTailAndNeverRegressesBelowReadRows() throws Exception {
        elect(1, Arrays.asList(1, 2, 3), Arrays.asList(1, 2, 3));
        startFetchers();
        appendBase(20);
        appendColumns(0, 10, -1).get(30, TimeUnit.SECONDS);
        for (int server : Arrays.asList(1, 2, 3)) {
            retry(TIMEOUT, () -> assertThat(groupLog(server).highWatermark()).isEqualTo(10L));
        }
        // a reader projecting the group has consumed [0, 10) from the leader
        ByteBuffer committedRows = groupBytes(1, 0, 9);
        assertThat(clientGroupHighWatermark(1)).isEqualTo(10L);

        // follower 3 stops fetching; the leader and follower 2 take rows [10, 15) that never
        // commit: the watermark stays at what the whole ISR holds
        fetchers.get(3).removeBuckets(Collections.singleton(tb));
        appendColumns(10, 5, 1, 0).get(30, TimeUnit.SECONDS);
        retry(TIMEOUT, () -> assertThat(groupLog(2).logEndOffset()).isEqualTo(15L));
        assertThat(groupLog(1).highWatermark()).isEqualTo(10L);
        assertThat(groupLog(2).highWatermark()).isEqualTo(10L);
        ByteBuffer staleTail = groupBytes(1, 10, 14);

        // the leader fails over to replica 3, which holds exactly the committed rows
        stopFetchers();
        elect(3, Arrays.asList(1, 2, 3), Arrays.asList(1, 2, 3));
        // the new leader's CEW is not above what it holds, and not below what readers consumed
        assertThat(groupLog(3).logEndOffset()).isEqualTo(10L);
        assertThat(groupLog(3).highWatermark()).isEqualTo(10L);
        assertThat(clientGroupHighWatermark(3)).isEqualTo(10L);
        assertThat(groupBytes(3, 0, 9)).isEqualTo(committedRows);
        // the old leader and the other follower cut their group logs back to their own group
        // high watermark: the base truncation alone (to base HW 20) would have kept [10, 15)
        for (int follower : Arrays.asList(1, 2)) {
            assertThat(replica(follower).getLocalLogEndOffset()).isEqualTo(20L);
            assertThat(groupLog(follower).logEndOffset()).isEqualTo(10L);
            assertThat(groupLog(follower).highWatermark()).isEqualTo(10L);
        }

        // the new leader accepts different rows for the same offsets
        startFetchers();
        ProduceLogColumnsResultForBucket result =
                appendColumns(10, 5, -1, 1000).get(30, TimeUnit.SECONDS);
        assertThat(result.succeeded()).isTrue();
        ByteBuffer newTail = groupBytes(3, 10, 14);
        assertThat(newTail).isNotEqualTo(staleTail);
        for (int follower : Arrays.asList(1, 2)) {
            retry(TIMEOUT, () -> assertThat(groupLog(follower).highWatermark()).isEqualTo(15L));
            // every replica ends up with the new leader's rows, not with the stale ones
            assertThat(groupBytes(follower, 10, 14)).isEqualTo(newTail);
            assertThat(groupBytes(follower, 0, 9)).isEqualTo(committedRows);
        }
    }

    @Test
    void testNewLeaderSeedsNothingFromItsLocalGroupLogEnd() throws Exception {
        elect(1, Arrays.asList(1, 2, 3), Arrays.asList(1, 2, 3));
        startFetchers();
        appendBase(20);
        appendColumns(0, 10, -1).get(30, TimeUnit.SECONDS);
        retry(TIMEOUT, () -> assertThat(groupLog(2).highWatermark()).isEqualTo(10L));

        // replica 2 holds [0, 15) of the group, replica 3 only the committed [0, 10)
        fetchers.get(3).removeBuckets(Collections.singleton(tb));
        appendColumns(10, 5, 1).get(30, TimeUnit.SECONDS);
        retry(TIMEOUT, () -> assertThat(groupLog(2).logEndOffset()).isEqualTo(15L));

        stopFetchers();
        elect(2, Arrays.asList(1, 2, 3), Arrays.asList(1, 2, 3));
        // the new leader holds more than was committed. Its CEW is its last known group high
        // watermark, not its group log end: [10, 15) is not exposed, replica 3 does not hold it
        assertThat(groupLog(2).logEndOffset()).isEqualTo(15L);
        assertThat(groupLog(2).highWatermark()).isEqualTo(10L);
        assertThat(clientGroupHighWatermark(2)).isEqualTo(10L);
        assertThat(clientFetch(2, 10L, new int[] {0, 2}).recordsOrEmpty().sizeInBytes())
                .isEqualTo(0);
        assertThat(replica(2).getFollowerColumnGroupEndOffsets()).isEmpty();

        // it advances only once the in-sync followers have reported in the new epoch
        startFetchers();
        for (int server : Arrays.asList(1, 2, 3)) {
            retry(TIMEOUT, () -> assertThat(groupLog(server).highWatermark()).isEqualTo(15L));
        }
        assertThat(groupBytes(3, 0, 14)).isEqualTo(groupBytes(2, 0, 14));
        assertThat(groupBytes(1, 0, 14)).isEqualTo(groupBytes(2, 0, 14));
    }

    @Test
    void testBootstrappingFollowerNeverClaimsMoreGroupRowsThanTheLeader() throws Exception {
        elect(1, Arrays.asList(1, 2), Collections.singletonList(1));
        // the leader's base log starts locally at 50: [0, 50) was tiered to remote storage, so
        // the true log start offset is still 0
        LogTablet leaderLog = replica(1).getLogTablet();
        replica(1).truncateFullyAndStartAt(50L);
        leaderLog.updateRemoteLogOffsets(0L, -1L, -1L);
        assertThat(leaderLog.localLogStartOffset()).isEqualTo(50L);
        assertThat(leaderLog.logStartOffset()).isEqualTo(0L);
        appendBase(20);
        assertThat(replica(1).getLogHighWatermark()).isEqualTo(70L);
        // late enrichment of the tiered range: the group ends at 30, below the base local start
        appendColumns(0, 30, 1).get(30, TimeUnit.SECONDS);
        assertThat(groupLog(1).logEndOffset()).isEqualTo(30L);

        // a new follower joins: its base log restarts at the leader's local start offset
        startFetchers();
        retry(
                TIMEOUT,
                () -> {
                    // at no point does it claim group rows it did not replicate
                    assertThat(replica(2).getLogTablet().getColumnGroupLocalLogEndOffset(GROUP))
                            .isLessThanOrEqualTo(30L);
                    assertThat(replica(2).getLocalLogEndOffset()).isEqualTo(70L);
                    assertThat(groupLog(2)).isNotNull();
                    assertThat(groupLog(2).logEndOffset()).isEqualTo(30L);
                });
        assertThat(replica(2).getLocalLogStartOffset()).isEqualTo(50L);
        assertThat(groupLog(2).logStartOffset()).isEqualTo(0L);
        assertThat(groupBytes(2, 0, 29)).isEqualTo(groupBytes(1, 0, 29));
        assertThat(replica(1).getFollowerColumnGroupEndOffsets().get(2)).containsEntry(GROUP, 30L);

        // and it keeps converging to the leader's group log end
        appendColumns(30, 10, 1).get(30, TimeUnit.SECONDS);
        retry(TIMEOUT, () -> assertThat(groupLog(2).logEndOffset()).isEqualTo(40L));
        assertThat(groupLog(2).logEndOffset()).isEqualTo(groupLog(1).logEndOffset());
    }

    @Test
    void testFailoverWhileFollowerHighWatermarkTrails() throws Exception {
        elect(1, Arrays.asList(1, 2, 3), Arrays.asList(1, 2, 3));
        startFetchers();
        appendBase(20);
        stopFetchers();
        // from here on every follower fetch is issued by the test, one at a time
        ReplicaFetcherThread fetcher2 = manualFetcher(2);
        ReplicaFetcherThread fetcher3 = manualFetcher(3);

        CompletableFuture<ProduceLogColumnsResultForBucket> acked = appendColumns(0, 10, -1);
        // first round: both followers receive [0, 10); the leader still knows of no follower
        // holding it
        fetcher2.doWork();
        fetcher3.doWork();
        assertThat(groupLog(2).logEndOffset()).isEqualTo(10L);
        assertThat(groupLog(3).logEndOffset()).isEqualTo(10L);
        assertThat(groupLog(1).highWatermark()).isEqualTo(0L);
        assertThat(acked).isNotDone();
        // second round: they report 10. Follower 2 is answered before follower 3 reported, so it
        // is told a group high watermark of 0; with the report of follower 3 the leader commits.
        fetcher2.doWork();
        fetcher3.doWork();
        assertThat(acked.get(30, TimeUnit.SECONDS).getHighWatermark()).isEqualTo(10L);
        assertThat(groupLog(1).highWatermark()).isEqualTo(10L);
        assertThat(groupLog(2).highWatermark()).isEqualTo(0L);
        // follower 3 is answered after its own report committed the rows: it is told 10
        long follower3HighWatermark = groupLog(3).highWatermark();
        assertThat(follower3HighWatermark).isEqualTo(10L);
        // a reader is served the acknowledged rows by the leader...
        assertThat(clientGroupHighWatermark(1)).isEqualTo(10L);
        ByteBuffer servedRows = groupBytes(1, 0, 9);
        // ...and the leader takes five more rows that no follower ever fetches
        appendColumns(10, 5, 1, 0).get(30, TimeUnit.SECONDS);
        assertThat(clientGroupHighWatermark(1)).isEqualTo(10L);

        // The leader dies. Replica 2, whose own group high watermark (0) trails the committed
        // one (10), becomes the leader; the old leader is not told.
        electOn(Arrays.asList(2, 3), 2, Arrays.asList(1, 2, 3), Arrays.asList(2, 3));

        // No acknowledged and served row is lost: a replica that becomes leader keeps its group
        // log (it is only cut to its base log end), and as a member of the ISR it held every row
        // below the committed watermark.
        assertThat(groupLog(2).logEndOffset()).isEqualTo(10L);
        assertThat(groupBytes(2, 0, 9)).isEqualTo(servedRows);
        // No unreplicated row is visible: the watermark restarts from the new leader's own
        // (trailing) one, and the five rows only the old leader held are gone for readers.
        assertThat(groupLog(2).highWatermark()).isEqualTo(0L);
        assertThat(clientGroupHighWatermark(2)).isEqualTo(0L);
        // What is NOT guaranteed (the residual window, closed only by leader epochs on the
        // group logs, like for the base log): the visible watermark moved back from 10 to 0.
        // A reader that was served [0, 10) and comes back at 10 is not failed, it gets nothing
        // until the watermark passes its position again.
        FetchLogResultForBucket beyond = clientFetch(2, 10L, new int[] {0, 2});
        assertThat(beyond.recordsOrEmpty().sizeInBytes()).isEqualTo(0);
        assertThat(beyond.columnGroups().get(GROUP).getHighWatermark()).isEqualTo(0L);
        // The other follower cut its group log to its own high watermark when it changed
        // leader. If that one trailed too, it holds none of the served rows for now: a second
        // failover to it inside this window would lose them.
        assertThat(groupLog(3).logEndOffset()).isEqualTo(follower3HighWatermark);

        // One fetch round in the new epoch restores the watermark, over the very same rows.
        ReplicaFetcherThread newFetcher3 = manualFetcher(3);
        for (int i = 0; i < 3; i++) {
            newFetcher3.doWork();
        }
        assertThat(groupLog(2).highWatermark()).isEqualTo(10L);
        assertThat(clientGroupHighWatermark(2)).isEqualTo(10L);
        assertThat(groupBytes(3, 0, 9)).isEqualTo(servedRows);
        FetchLogResultForBucket again = clientFetch(2, 0L, new int[] {0, 2});
        assertThat(lastOffset(again.columnGroups().get(GROUP).getRecords())).isEqualTo(9L);
        // and the new leader expects the next rows at 10: the unreplicated [10, 15) is gone
        assertThat(replica(2).getLogTablet().getColumnGroupLogEndOffset(GROUP)).isEqualTo(10L);
    }

    @Test
    void testFollowerWhoseGroupLogDoesNotLineUpResetsThroughTheFetcher() throws Exception {
        elect(1, Arrays.asList(1, 2, 3), Arrays.asList(1, 2, 3));
        startFetchers();
        appendBase(20);
        appendColumns(0, 10, -1).get(30, TimeUnit.SECONDS);
        for (int server : Arrays.asList(1, 2, 3)) {
            retry(TIMEOUT, () -> assertThat(groupLog(server).highWatermark()).isEqualTo(10L));
        }
        stopFetchers();
        appendColumns(10, 10, 1).get(30, TimeUnit.SECONDS);
        ByteBuffer committedRows = groupBytes(1, 0, 9);
        ByteBuffer leaderRows = groupBytes(1, 0, 19);

        // Follower 3 holds a tail the leader does not have: a batch [10, 14] above its group
        // high watermark, where the leader has [10, 19] (what an unclean leader change leaves).
        groupLog(3).append(groupRows(10, 5, 7), 10L, 1L);
        assertThat(groupLog(3).logEndOffset()).isEqualTo(15L);
        ReplicaFetcherThread fetcher3 = manualFetcher(3);
        // its cursor (15) lies inside the leader's batch: the fetcher drops only the rows above
        // the local high watermark, the committed rows stay
        fetcher3.doWork();
        assertThat(groupLog(3).logEndOffset()).isEqualTo(10L);
        assertThat(groupLog(3).highWatermark()).isEqualTo(10L);
        assertThat(groupBytes(3, 0, 9)).isEqualTo(committedRows);
        // the leader never saw it below the committed watermark
        assertThat(replica(1).getFollowerColumnGroupEndOffsets().get(3)).containsEntry(GROUP, 15L);
        // and the next fetch lines up
        fetcher3.doWork();
        assertThat(groupLog(3).logEndOffset()).isEqualTo(20L);
        assertThat(groupBytes(3, 0, 19)).isEqualTo(leaderRows);

        // Follower 2 holds committed rows in batches the leader does not have: [0, 4] and [5, 6]
        // where the leader has [0, 9]. Nothing above its high watermark can be dropped, so the
        // whole group log is dropped and replicated again.
        groupLog(2).truncateFullyAndStartAt(0L);
        groupLog(2).append(groupRows(0, 5, 7), 0L, 1L);
        groupLog(2).append(groupRows(5, 2, 7), 5L, 1L);
        groupLog(2).maybeIncrementHighWatermark(7L);
        ReplicaFetcherThread fetcher2 = manualFetcher(2);
        fetcher2.doWork();
        assertThat(groupLog(2).logEndOffset()).isEqualTo(0L);
        assertThat(groupLog(2).highWatermark()).isEqualTo(0L);
        assertThat(replica(1).getFollowerColumnGroupEndOffsets().get(2)).containsEntry(GROUP, 7L);
        // The leader notices: the second fetch in a row below the committed watermark (10)
        // takes the replica out of the ISR without waiting for the lag time, and the committed
        // watermark does not move back.
        fetcher2.doWork();
        assertThat(replica(1).getFollowerColumnGroupEndOffsets().get(2)).containsEntry(GROUP, 0L);
        // (the periodic ISR check of the leader does it; the manual clock never advances, so
        // this cannot be the lag-time rule)
        retry(TIMEOUT, () -> assertThat(replica(1).getIsr()).containsExactlyInAnyOrder(1, 3));
        assertThat(groupLog(1).highWatermark()).isEqualTo(10L);
        // it replicated the leader's rows again
        assertThat(groupLog(2).logEndOffset()).isEqualTo(20L);
        assertThat(groupBytes(2, 0, 19)).isEqualTo(leaderRows);
        // and is taken back once it reports them
        retry(
                TIMEOUT,
                () -> {
                    fetcher2.doWork();
                    assertThat(replica(1).getIsr()).containsExactlyInAnyOrder(1, 2, 3);
                });
        // follower 3 last reported 10: the watermark waits for its next fetch
        assertThat(groupLog(1).highWatermark()).isEqualTo(10L);
        fetcher3.doWork();
        assertThat(groupLog(1).highWatermark()).isEqualTo(20L);
    }

    // ------------------------------------------------------------------------------------------

    private Replica replica(int serverId) {
        return replicaManagers.get(serverId).getReplicaOrException(tb);
    }

    @Nullable
    private ColumnGroupLog groupLog(int serverId) {
        return replica(serverId).getLogTablet().getColumnGroupLog(GROUP);
    }

    /** Makes {@code newLeader} the leader of a new leader epoch on every assigned replica. */
    private void elect(int newLeader, List<Integer> replicas, List<Integer> isr) {
        electOn(replicas, newLeader, replicas, isr);
    }

    /**
     * Makes {@code newLeader} the leader of a new leader epoch, telling only {@code servers}: the
     * others stand for tablet servers that are down.
     */
    private void electOn(
            List<Integer> servers, int newLeader, List<Integer> replicas, List<Integer> isr) {
        leaderEpoch++;
        leaderId = newLeader;
        assignedReplicas = replicas;
        for (int serverId : servers) {
            replicaManagers
                    .get(serverId)
                    .becomeLeaderOrFollower(
                            INITIAL_COORDINATOR_EPOCH,
                            Collections.singletonList(
                                    new NotifyLeaderAndIsrData(
                                            PhysicalTablePath.of(TABLE_PATH),
                                            tb,
                                            replicas,
                                            new LeaderAndIsr(
                                                    newLeader,
                                                    leaderEpoch,
                                                    isr,
                                                    Collections.emptyList(),
                                                    INITIAL_COORDINATOR_EPOCH,
                                                    INITIAL_BUCKET_EPOCH))),
                            result -> {});
        }
    }

    /** Starts a fetcher to the current leader for every other replica hosting the bucket. */
    private void startFetchers() throws Exception {
        Configuration conf = new Configuration();
        for (Map.Entry<Integer, ReplicaManager> entry : replicaManagers.entrySet()) {
            int serverId = entry.getKey();
            ReplicaManager replicaManager = entry.getValue();
            if (serverId == leaderId || !assignedReplicas.contains(serverId)) {
                continue;
            }
            ServerNode node =
                    new ServerNode(
                            serverId, "localhost", 10000 + serverId, ServerType.TABLET_SERVER, "r");
            ReplicaFetcherThread fetcher =
                    new ReplicaFetcherThread(
                            "test-fetcher-" + serverId + "-epoch-" + leaderEpoch,
                            replicaManager,
                            new TestingLeaderEndpoint(conf, replicaManagers.get(leaderId), node),
                            50);
            fetcher.addBuckets(
                    Collections.singletonMap(
                            tb,
                            new InitialFetchStatus(
                                    TABLE_ID,
                                    TABLE_PATH,
                                    leaderId,
                                    replica(serverId).getLocalLogEndOffset())));
            fetcher.start();
            fetchers.put(serverId, fetcher);
        }
    }

    /**
     * A fetcher of {@code serverId} to the current leader that is not started: every call of {@link
     * ReplicaFetcherThread#doWork()} sends one fetch and applies its response.
     */
    private ReplicaFetcherThread manualFetcher(int serverId) throws Exception {
        ServerNode node =
                new ServerNode(
                        serverId, "localhost", 10000 + serverId, ServerType.TABLET_SERVER, "r");
        ReplicaFetcherThread fetcher =
                new ReplicaFetcherThread(
                        "manual-fetcher-" + serverId + "-epoch-" + leaderEpoch,
                        replicaManagers.get(serverId),
                        new TestingLeaderEndpoint(
                                new Configuration(), replicaManagers.get(leaderId), node),
                        50);
        fetcher.addBuckets(
                Collections.singletonMap(
                        tb,
                        new InitialFetchStatus(
                                TABLE_ID,
                                TABLE_PATH,
                                leaderId,
                                replica(serverId).getLocalLogEndOffset())));
        return fetcher;
    }

    private static long lastOffset(LogRecords records) {
        long last = -1L;
        for (LogRecordBatch batch : records.batches()) {
            last = batch.lastLogOffset();
        }
        return last;
    }

    private void stopFetchers() throws Exception {
        for (ReplicaFetcherThread fetcher : fetchers.values()) {
            fetcher.shutdown();
        }
        fetchers.clear();
    }

    private static MemoryLogRecords groupRows(int from, int count, int salt) throws Exception {
        List<Object[]> objects = new ArrayList<>();
        for (int i = from; i < from + count; i++) {
            objects.add(new Object[] {"v" + (i + salt)});
        }
        return stringGroupRecords(objects);
    }

    private static MemoryLogRecords rows(int from, int count, int salt) throws Exception {
        List<Object[]> objects = new ArrayList<>();
        for (int i = from; i < from + count; i++) {
            objects.add(new Object[] {i + salt, "v" + (i + salt)});
        }
        return genMemoryLogRecordsByObject(objects);
    }

    /** Appends base rows on the leader and waits until they are committed. */
    private void appendBase(int count) throws Exception {
        Replica leader = replica(leaderId);
        long expectedEnd = leader.getLocalLogEndOffset() + count;
        CompletableFuture<List<ProduceLogResultForBucket>> future = new CompletableFuture<>();
        replicaManagers
                .get(leaderId)
                .appendRecordsToLog(
                        20000,
                        1,
                        Collections.singletonMap(
                                tb, rows((int) leader.getLocalLogEndOffset(), count, 0)),
                        null,
                        future::complete);
        assertThat(future.get().get(0).succeeded()).isTrue();
        retry(TIMEOUT, () -> assertThat(leader.getLogHighWatermark()).isEqualTo(expectedEnd));
    }

    private CompletableFuture<ProduceLogColumnsResultForBucket> appendColumns(
            int firstSourceOffset, int count, int acks) throws Exception {
        return appendColumns(firstSourceOffset, count, acks, 0);
    }

    /** Appends group rows on the leader; {@code salt} makes their content differ. */
    private CompletableFuture<ProduceLogColumnsResultForBucket> appendColumns(
            int firstSourceOffset, int count, int acks, int salt) throws Exception {
        CompletableFuture<ProduceLogColumnsResultForBucket> future = new CompletableFuture<>();
        replicaManagers
                .get(leaderId)
                .appendColumnsToLog(
                        20000,
                        acks,
                        GROUP,
                        Collections.singletonMap(
                                tb,
                                new ColumnGroupWriteData(
                                        firstSourceOffset,
                                        groupRows(firstSourceOffset, count, salt))),
                        results -> future.complete(results.get(0)));
        return future;
    }

    /** The bytes a replica holds of the group for base offsets {@code [from, to]}. */
    private ByteBuffer groupBytes(int serverId, long from, long to) throws Exception {
        LogRecords records =
                replica(serverId)
                        .getLogTablet()
                        .readColumnGroup(GROUP, from, to, Integer.MAX_VALUE);
        assertThat(records).isInstanceOf(BytesViewLogRecords.class);
        ByteBuffer buffer = ((BytesViewLogRecords) records).getBytesView().getByteBuf().nioBuffer();
        ByteBuffer copy = ByteBuffer.allocate(buffer.remaining());
        copy.put(buffer);
        copy.flip();
        return copy;
    }

    /** A metadata cache that knows tablet servers 1, 2 and 3: only live servers join an ISR. */
    private static TabletServerMetadataCache metadataCacheWithAllServersAlive(Configuration conf) {
        TabletServerMetadataCache metadataCache =
                new TabletServerMetadataCache(
                        new MetadataManager(
                                null, conf, new LakeCatalogDynamicLoader(conf, null, true)));
        Set<ServerInfo> tabletServers = new HashSet<>();
        for (int serverId : Arrays.asList(1, 2, 3)) {
            tabletServers.add(
                    new ServerInfo(
                            serverId,
                            "rack" + serverId,
                            Endpoint.fromListenersString("CLIENT://localhost:" + (90 + serverId)),
                            ServerType.TABLET_SERVER));
        }
        metadataCache.updateClusterMetadata(
                new ClusterMetadata(
                        new ServerInfo(
                                0,
                                null,
                                Endpoint.fromListenersString("CLIENT://localhost:1234"),
                                ServerType.COORDINATOR),
                        tabletServers));
        return metadataCache;
    }

    private List<long[]> batchRanges(int serverId) throws Exception {
        List<long[]> ranges = new ArrayList<>();
        LogRecords records =
                replica(serverId)
                        .getLogTablet()
                        .readColumnGroup(GROUP, 0L, Long.MAX_VALUE - 1, Integer.MAX_VALUE);
        for (LogRecordBatch batch : records.batches()) {
            ranges.add(new long[] {batch.baseLogOffset(), batch.lastLogOffset()});
        }
        return ranges;
    }

    private FetchLogResultForBucket clientFetch(int serverId, long offset, int[] projection)
            throws Exception {
        CompletableFuture<Map<TableBucket, FetchLogResultForBucket>> future =
                new CompletableFuture<>();
        replicaManagers
                .get(serverId)
                .fetchLogRecords(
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
        FetchLogResultForBucket result = future.get(30, TimeUnit.SECONDS).get(tb);
        assertThat(result.succeeded()).isTrue();
        return result;
    }

    /** The CEW a reader projecting the group is told by {@code serverId} (the leader). */
    private long clientGroupHighWatermark(int serverId) throws Exception {
        ColumnGroupFetchResult group =
                clientFetch(serverId, 0L, new int[] {0, 2}).columnGroups().get(GROUP);
        assertThat(group).isNotNull();
        return group.getHighWatermark();
    }

    private LocalDiskManager createLocalDiskManager(int serverId) throws Exception {
        Configuration conf = new Configuration();
        conf.set(ConfigOptions.TABLET_SERVER_ID, serverId);
        conf.setString(ConfigOptions.DATA_DIR, tempDir.getAbsolutePath() + "/server-" + serverId);
        // keep the test independent of the host machine's actual disk usage
        conf.set(ConfigOptions.SERVER_DATA_DISK_WRITE_LIMIT_RATIO, 1.0);
        return LocalDiskManager.create(conf);
    }

    private ReplicaManager createReplicaManager(int serverId, LocalDiskManager localDiskManager)
            throws Exception {
        Configuration conf = new Configuration();
        conf.set(ConfigOptions.TABLET_SERVER_ID, serverId);
        conf.setString(ConfigOptions.DATA_DIR, tempDir.getAbsolutePath() + "/server-" + serverId);
        // keep the test independent of the host machine's actual disk usage
        conf.set(ConfigOptions.SERVER_DATA_DISK_WRITE_LIMIT_RATIO, 1.0);
        conf.set(ConfigOptions.WRITER_ID_EXPIRATION_TIME, Duration.ofHours(12));
        // the ISR is checked every half of this (on the manual clock no replica ever lags)
        conf.set(ConfigOptions.LOG_REPLICA_MAX_LAG_TIME, Duration.ofSeconds(2));
        Scheduler scheduler = new FlussScheduler(2);
        scheduler.startup();
        schedulers.add(scheduler);

        LogManager logManager =
                LogManager.create(
                        conf,
                        zkClient,
                        scheduler,
                        manualClock,
                        TestingMetricGroups.TABLET_SERVER_METRICS,
                        localDiskManager);
        logManager.startup();
        ReplicaManager replicaManager =
                new TestingReplicaManager(
                        conf, scheduler, logManager, serverId, ioExecutor, localDiskManager);
        replicaManager.startup();
        return replicaManager;
    }

    /**
     * A {@link ReplicaManager} that applies leader and follower transitions like the real one
     * (including the truncation a new follower performs) but leaves the fetchers to the test.
     *
     * <p>NOTE: {@link #becomeLeaderOrFollower} below is a re-implementation, not the production
     * method. It calls the real {@code Replica#makeLeader}, {@code Replica#makeFollower} and {@code
     * ReplicaManager#truncateToHighWatermark}, but the order of these calls, the epoch checks, the
     * fetcher management and the error handling of {@code ReplicaManager#becomeLeaderOrFollower}
     * are NOT exercised by the tests of this class. The production path is covered by {@code
     * ColumnGroupReplicaTest} (single server, no fetchers) and by the client {@code
     * ColumnGroupReplicationITCase} (real cluster).
     */
    private class TestingReplicaManager extends ReplicaManager {
        private final int serverId;

        TestingReplicaManager(
                Configuration conf,
                Scheduler scheduler,
                LogManager logManager,
                int serverId,
                ExecutorService ioExecutor,
                LocalDiskManager localDiskManager)
                throws IOException {
            super(
                    conf,
                    scheduler,
                    logManager,
                    null,
                    zkClient,
                    serverId,
                    metadataCacheWithAllServersAlive(conf),
                    RpcClient.create(conf, TestingClientMetricGroup.newInstance()),
                    new TestCoordinatorGateway(),
                    new TestingCompletedKvSnapshotCommitter(),
                    NOPErrorHandler.INSTANCE,
                    TestingMetricGroups.TABLET_SERVER_METRICS,
                    USER_METRICS,
                    new ScannerManager(conf, scheduler),
                    manualClock,
                    ioExecutor,
                    localDiskManager,
                    null);
            this.serverId = serverId;
        }

        @Override
        public void becomeLeaderOrFollower(
                int requestCoordinatorEpoch,
                List<NotifyLeaderAndIsrData> notifyLeaderAndIsrDataList,
                Consumer<List<NotifyLeaderAndIsrResultForBucket>> responseCallback) {
            for (NotifyLeaderAndIsrData data : notifyLeaderAndIsrDataList) {
                Optional<Replica> replicaOpt = maybeCreateReplica(data);
                if (replicaOpt.isPresent() && data.getReplicas().contains(serverId)) {
                    Replica replica = replicaOpt.get();
                    if (data.getLeader() == serverId) {
                        try {
                            replica.makeLeader(data);
                        } catch (IOException e) {
                            throw new FlussRuntimeException(e);
                        }
                    } else if (replica.makeFollower(data)) {
                        // what ReplicaManager#makeFollowers does before it adds the fetchers
                        truncateToHighWatermark(Collections.singletonList(replica));
                    }
                }
            }
        }
    }
}
