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

package org.apache.fluss.client.table;

import org.apache.fluss.client.Connection;
import org.apache.fluss.client.ConnectionFactory;
import org.apache.fluss.client.admin.ClientToServerITCaseBase;
import org.apache.fluss.client.table.scanner.ScanRecord;
import org.apache.fluss.client.table.scanner.log.LogScanner;
import org.apache.fluss.client.table.writer.AppendColumnsResult;
import org.apache.fluss.client.table.writer.AppendWriter;
import org.apache.fluss.config.ConfigOptions;
import org.apache.fluss.config.Configuration;
import org.apache.fluss.metadata.Schema;
import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.metadata.TableDescriptor;
import org.apache.fluss.metadata.TablePath;
import org.apache.fluss.record.LogRecordBatch;
import org.apache.fluss.row.InternalRow;
import org.apache.fluss.rpc.messages.ProduceLogColumnsRequest;
import org.apache.fluss.server.log.ColumnGroupLog;
import org.apache.fluss.server.replica.ReplicaManager;
import org.apache.fluss.server.tablet.TabletServer;
import org.apache.fluss.testutils.TestTableNames;
import org.apache.fluss.types.DataTypes;

import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

import static org.apache.fluss.testutils.DataTestUtils.row;
import static org.apache.fluss.testutils.common.CommonTestUtils.retry;
import static org.apache.fluss.testutils.common.CommonTestUtils.waitUntil;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * End-to-end tests of the batching of column-group writes (FIP-45): rows handed over one at a time
 * are stored in few batches, the writer keeps its rows in order across a leader change, and
 * enrichment writes are acknowledged by all in-sync replicas whatever the writer's acks.
 */
class ColumnGroupBatchingITCase extends ClientToServerITCaseBase {

    private static final String GROUP = "geo_group";

    private static final Schema SCHEMA =
            Schema.newBuilder()
                    .column("id", DataTypes.INT())
                    .column("name", DataTypes.STRING())
                    .column("geo", DataTypes.STRING())
                    .columnGroup(GROUP)
                    .build();

    private final TestTableNames tableNames = new TestTableNames();

    @Test
    void testRowsAppendedOneByOneAreStoredInFewBatches() throws Exception {
        TablePath tablePath = tableNames.tablePath("test_db_cg_batching", "one_by_one");
        createTable(tablePath, descriptor(), true);
        int total = 4_000;
        try (Table table = conn.getTable(tablePath)) {
            TableBucket bucket = new TableBucket(table.getTableInfo().getTableId(), 0);
            FLUSS_CLUSTER_EXTENSION.waitUntilAllReplicaReady(bucket);
            writeBaseRows(table, total);

            AppendWriter writer = table.newAppend().createWriter();
            List<CompletableFuture<AppendColumnsResult>> calls = new ArrayList<>();
            for (int i = 0; i < total; i++) {
                calls.add(
                        writer.appendColumns(
                                GROUP, bucket, i, Collections.singletonList(row("geo" + i))));
            }
            // the flush of the append writer covers the column-group rows
            writer.flush();
            for (CompletableFuture<AppendColumnsResult> call : calls) {
                assertThat(call).isCompleted();
            }
            assertThat(calls.get(total - 1).get().getLogEndOffset()).isEqualTo(total);
            assertThat(calls.get(total - 1).get().getHighWatermark()).isEqualTo(total);

            // one request per call would have stored one batch of some hundred bytes per row
            ColumnGroupLog groupLog = leaderGroupLog(bucket);
            int batches = 0;
            long bytes = 0;
            long next = 0;
            for (LogRecordBatch batch :
                    groupLog.readRange(0, total - 1, Integer.MAX_VALUE).getRecords().batches()) {
                assertThat(batch.baseLogOffset()).isEqualTo(next);
                next = batch.nextLogOffset();
                batches++;
                bytes += batch.sizeInBytes();
            }
            assertThat(next).isEqualTo(total);
            assertThat(batches).isLessThan(total / 20);
            assertThat(bytes / (double) total).isLessThan(40.0);

            try (LogScanner scanner = createLogScanner(table, new int[] {0, 2})) {
                scanner.subscribe(0, 0L);
                assertGeoRows(pollUpTo(scanner, total, Duration.ofMinutes(1)), total);
                assertThat(pollUpTo(scanner, 1, Duration.ofSeconds(1))).isEmpty();
            }
        }
    }

    @Test
    void testWritesContinueAcrossALeaderChange() throws Exception {
        TablePath tablePath = tableNames.tablePath("test_db_cg_batching", "leader_change");
        createTable(tablePath, descriptor(), true);
        int total = 3_000;
        TableBucket bucket;
        int oldLeader;
        List<CompletableFuture<AppendColumnsResult>> calls = new ArrayList<>();
        // A batch is retried for client.request-timeout after its first failure. The election
        // must not outlast that on a loaded machine, so this client waits longer than the default.
        Configuration patientConf = new Configuration(clientConf);
        patientConf.set(ConfigOptions.CLIENT_REQUEST_TIMEOUT, Duration.ofMinutes(3));
        try (Connection patientConn = ConnectionFactory.createConnection(patientConf);
                Table table = patientConn.getTable(tablePath)) {
            bucket = new TableBucket(table.getTableInfo().getTableId(), 0);
            FLUSS_CLUSTER_EXTENSION.waitUntilAllReplicaReady(bucket);
            writeBaseRows(table, total);
            oldLeader = FLUSS_CLUSTER_EXTENSION.waitAndGetLeader(bucket);

            AppendWriter writer = table.newAppend().createWriter();
            try {
                for (int i = 0; i < total; i++) {
                    if (i == total / 3) {
                        // rows are buffered and a batch may be in flight when the leader goes
                        FLUSS_CLUSTER_EXTENSION.stopTabletServer(oldLeader);
                    }
                    if (i == 2 * total / 3) {
                        // what was sent to the old leader has to be sent again to the new one
                        waitUntil(
                                () -> FLUSS_CLUSTER_EXTENSION.waitAndGetLeader(bucket) != oldLeader,
                                Duration.ofMinutes(1),
                                "no new leader was elected");
                    }
                    calls.add(
                            writer.appendColumns(
                                    GROUP, bucket, i, Collections.singletonList(row("geo" + i))));
                }
                writer.flush();

                // nothing was lost: every call was acknowledged by the in-sync replicas
                for (CompletableFuture<AppendColumnsResult> call : calls) {
                    assertThat(call).isCompleted();
                }
                assertThat(calls.get(total - 1).get().getLogEndOffset()).isEqualTo(total);
                assertThat(calls.get(total - 1).get().getHighWatermark()).isEqualTo(total);

                // nothing was duplicated or misplaced: the new leader's batches are contiguous
                // and every row carries the value written for its offset
                ColumnGroupLog groupLog = leaderGroupLog(bucket);
                assertThat(groupLog.logEndOffset()).isEqualTo(total);
                long next = 0;
                for (LogRecordBatch batch :
                        groupLog.readRange(0, total - 1, Integer.MAX_VALUE)
                                .getRecords()
                                .batches()) {
                    assertThat(batch.baseLogOffset()).isEqualTo(next);
                    next = batch.nextLogOffset();
                }
                assertThat(next).isEqualTo(total);
                try (LogScanner scanner = createLogScanner(table, new int[] {0, 2})) {
                    scanner.subscribe(0, 0L);
                    assertGeoRows(pollUpTo(scanner, total, Duration.ofMinutes(1)), total);
                }
            } finally {
                FLUSS_CLUSTER_EXTENSION.startTabletServer(oldLeader);
            }
        }

        // the old leader comes back as a follower and converges to the same group log
        FLUSS_CLUSTER_EXTENSION.waitUntilAllReplicaReady(bucket);
        TabletServer restarted = FLUSS_CLUSTER_EXTENSION.getTabletServerById(oldLeader);
        retry(
                Duration.ofMinutes(1),
                () -> {
                    ColumnGroupLog groupLog = groupLog(restarted, bucket);
                    assertThat(groupLog).isNotNull();
                    assertThat(groupLog.logEndOffset()).isEqualTo(total);
                    assertThat(groupLog.highWatermark()).isEqualTo(total);
                });
    }

    @Test
    void testEnrichmentWritesAreAcknowledgedByAllWhateverTheWriterAcks() throws Exception {
        TablePath tablePath = tableNames.tablePath("test_db_cg_batching", "acks");
        createTable(tablePath, descriptor(), true);
        int total = 50;
        TableBucket bucket;
        try (Table table = conn.getTable(tablePath)) {
            bucket = new TableBucket(table.getTableInfo().getTableId(), 0);
            FLUSS_CLUSTER_EXTENSION.waitUntilAllReplicaReady(bucket);
            writeBaseRows(table, total);
        }

        // the RPC refuses acks=0: without the response a writer cannot keep its rows in order
        ProduceLogColumnsRequest request =
                new ProduceLogColumnsRequest()
                        .setAcks(0)
                        .setTableId(bucket.getTableId())
                        .setTimeoutMs(10_000)
                        .setColumnGroup(GROUP);
        request.addBucketsReq()
                .setBucketId(bucket.getBucket())
                .setFirstSourceOffset(0L)
                .setRoutingBucketCount(1)
                .setRecords(new byte[0]);
        assertThatThrownBy(
                        () ->
                                FLUSS_CLUSTER_EXTENSION
                                        .newTabletServerClientForNode(
                                                FLUSS_CLUSTER_EXTENSION.waitAndGetLeader(bucket))
                                        .produceLogColumns(request)
                                        .get(30, TimeUnit.SECONDS))
                .hasMessageContaining("Invalid required acks for a column group append: 0");

        // a client whose base appends are not acknowledged at all still writes column groups
        // with acks=all: the result reports the rows as committed on the three replicas
        Configuration conf = new Configuration(clientConf);
        conf.set(ConfigOptions.CLIENT_WRITER_ENABLE_IDEMPOTENCE, false);
        conf.set(ConfigOptions.CLIENT_WRITER_ACKS, "0");
        try (Connection connection = ConnectionFactory.createConnection(conf);
                Table table = connection.getTable(tablePath)) {
            AppendWriter writer = table.newAppend().createWriter();
            List<InternalRow> geo = new ArrayList<>();
            for (int i = 0; i < total; i++) {
                geo.add(row("geo" + i));
            }
            AppendColumnsResult result =
                    writer.appendColumns(GROUP, bucket, 0L, geo).get(1, TimeUnit.MINUTES);
            assertThat(result.getLogEndOffset()).isEqualTo(total);
            assertThat(result.getHighWatermark()).isEqualTo(total);
            for (TabletServer server : FLUSS_CLUSTER_EXTENSION.getTabletServers()) {
                assertThat(groupLog(server, bucket).logEndOffset()).isEqualTo(total);
            }
        }
    }

    @Test
    void testWriterFollowsATableCreatedAgainUnderItsPath() throws Exception {
        // one path for both tables: that is what is tested
        TablePath tablePath = tableNames.tablePath("test_db_cg_batching", "created_again");
        createTable(tablePath, descriptor(), true);
        long firstTableId;
        try (Table table = conn.getTable(tablePath)) {
            firstTableId = table.getTableInfo().getTableId();
            TableBucket bucket = new TableBucket(firstTableId, 0);
            FLUSS_CLUSTER_EXTENSION.waitUntilAllReplicaReady(bucket);
            writeBaseRows(table, 10);
            AppendWriter writer = table.newAppend().createWriter();
            assertThat(
                            writer.appendColumns(GROUP, bucket, 0, geoRows(10))
                                    .get(1, TimeUnit.MINUTES)
                                    .getLogEndOffset())
                    .isEqualTo(10);
        }

        admin.dropTable(tablePath, false).get();
        admin.createTable(tablePath, descriptor(), false).get();
        // the base rows through another connection: only the column-group writer of the first
        // one, which was created for the table that is gone, is of interest here
        try (Connection other = ConnectionFactory.createConnection(clientConf);
                Table table = other.getTable(tablePath)) {
            TableBucket bucket = new TableBucket(table.getTableInfo().getTableId(), 0);
            FLUSS_CLUSTER_EXTENSION.waitUntilAllReplicaReady(bucket);
            writeBaseRows(table, 6);
        }
        try (Table table = conn.getTable(tablePath)) {
            long tableId = table.getTableInfo().getTableId();
            assertThat(tableId).isNotEqualTo(firstTableId);
            TableBucket bucket = new TableBucket(tableId, 0);
            AppendWriter writer = table.newAppend().createWriter();
            AppendColumnsResult result =
                    writer.appendColumns(GROUP, bucket, 0, geoRows(6)).get(1, TimeUnit.MINUTES);
            assertThat(result.getLogEndOffset()).isEqualTo(6);
            assertThat(result.getHighWatermark()).isEqualTo(6);
            assertThat(leaderGroupLog(bucket).logEndOffset()).isEqualTo(6);
            try (LogScanner scanner = createLogScanner(table, new int[] {0, 2})) {
                scanner.subscribe(0, 0L);
                assertGeoRows(pollUpTo(scanner, 6, Duration.ofMinutes(1)), 6);
            }
        }
    }

    // ------------------------------------------------------------------------------------------

    private static List<InternalRow> geoRows(int count) {
        List<InternalRow> rows = new ArrayList<>();
        for (int i = 0; i < count; i++) {
            rows.add(row("geo" + i));
        }
        return rows;
    }

    private static TableDescriptor descriptor() {
        // the cluster default replication factor is 3
        return TableDescriptor.builder().schema(SCHEMA).distributedBy(1).build();
    }

    private static ColumnGroupLog leaderGroupLog(TableBucket bucket) {
        return groupLog(
                FLUSS_CLUSTER_EXTENSION.getTabletServerById(
                        FLUSS_CLUSTER_EXTENSION.waitAndGetLeader(bucket)),
                bucket);
    }

    private static ColumnGroupLog groupLog(TabletServer server, TableBucket bucket) {
        ReplicaManager.HostedReplica hosted = server.getReplicaManager().getReplica(bucket);
        assertThat(hosted).isInstanceOf(ReplicaManager.OnlineReplica.class);
        return ((ReplicaManager.OnlineReplica) hosted)
                .getReplica()
                .getLogTablet()
                .getColumnGroupLog(GROUP);
    }

    private static void writeBaseRows(Table table, int count) throws Exception {
        AppendWriter writer = table.newAppend().createWriter();
        for (int i = 0; i < count; i++) {
            writer.append(row(i, "name" + i, null));
        }
        writer.flush();
    }

    private static void assertGeoRows(List<ScanRecord> records, int count) {
        assertThat(records).hasSize(count);
        for (int i = 0; i < count; i++) {
            ScanRecord record = records.get(i);
            assertThat(record.logOffset()).isEqualTo(i);
            assertThat(record.getRow().getInt(0)).isEqualTo(i);
            assertThat(record.getRow().getString(1).toString()).isEqualTo("geo" + i);
        }
    }

    private static List<ScanRecord> pollUpTo(LogScanner scanner, int expected, Duration timeout) {
        List<ScanRecord> records = new ArrayList<>();
        long deadline = System.currentTimeMillis() + timeout.toMillis();
        while (records.size() < expected && System.currentTimeMillis() < deadline) {
            for (ScanRecord record : scanner.poll(Duration.ofMillis(200))) {
                records.add(record);
            }
        }
        return records;
    }
}
