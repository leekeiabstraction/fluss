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
import org.apache.fluss.client.table.scanner.log.LogScannerImpl;
import org.apache.fluss.client.table.scanner.log.ScanRecords;
import org.apache.fluss.client.table.writer.AppendColumnsResult;
import org.apache.fluss.client.table.writer.AppendWriter;
import org.apache.fluss.config.ConfigOptions;
import org.apache.fluss.config.Configuration;
import org.apache.fluss.config.MemorySize;
import org.apache.fluss.metadata.Schema;
import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.metadata.TableDescriptor;
import org.apache.fluss.metadata.TablePath;
import org.apache.fluss.row.InternalRow;
import org.apache.fluss.server.log.ColumnGroupLog;
import org.apache.fluss.server.replica.Replica;
import org.apache.fluss.server.replica.ReplicaManager;
import org.apache.fluss.server.tablet.TabletServer;
import org.apache.fluss.types.DataTypes;

import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Random;

import static org.apache.fluss.testutils.DataTestUtils.row;
import static org.apache.fluss.testutils.common.CommonTestUtils.retry;
import static org.apache.fluss.testutils.common.CommonTestUtils.waitUntil;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * End-to-end tests of column groups (FIP-45) with replication factor 3: the committed enrichment
 * watermark is what every in-sync replica holds, readers never pass it, and it survives a leader
 * failover.
 */
class ColumnGroupReplicationITCase extends ClientToServerITCaseBase {

    private static final String GROUP = "geo_group";

    private static final Schema SCHEMA =
            Schema.newBuilder()
                    .column("id", DataTypes.INT())
                    .column("name", DataTypes.STRING())
                    .column("geo", DataTypes.STRING())
                    .columnGroup(GROUP)
                    .build();

    private static final int BASE_ROWS = 20;

    @Test
    void testGroupRowsReplicateAndReadersStopAtCommittedWatermark() throws Exception {
        TablePath tablePath = createReplicatedTable("replicated");
        try (Table table = conn.getTable(tablePath)) {
            TableBucket bucket = new TableBucket(table.getTableInfo().getTableId(), 0);
            FLUSS_CLUSTER_EXTENSION.waitUntilAllReplicaReady(bucket);
            writeBaseRows(table, BASE_ROWS);
            AppendWriter writer = table.newAppend().createWriter();

            // the default acks=all: acknowledged once every in-sync replica holds the rows
            AppendColumnsResult result =
                    writer.appendColumns(GROUP, bucket, 0L, geoRows(0, 8)).get();
            assertThat(result.getLogEndOffset()).isEqualTo(8L);
            assertThat(result.getHighWatermark()).isEqualTo(8L);
            for (TabletServer server : FLUSS_CLUSTER_EXTENSION.getTabletServers()) {
                // at the acknowledgement every replica holds the rows already
                assertThat(groupLog(server, bucket).logEndOffset()).isEqualTo(8L);
                // a replica never holds group rows beyond its base rows
                assertThat(groupLog(server, bucket).logEndOffset())
                        .isLessThanOrEqualTo(replica(server, bucket).getLocalLogEndOffset());
            }
            // the committed watermark reaches the followers with their next fetch
            retry(
                    Duration.ofMinutes(1),
                    () -> {
                        for (TabletServer server : FLUSS_CLUSTER_EXTENSION.getTabletServers()) {
                            assertThat(groupLog(server, bucket).highWatermark()).isEqualTo(8L);
                        }
                    });
            // replicating a group leaves the ISR alone
            assertThat(FLUSS_CLUSTER_EXTENSION.waitAndGetLeaderReplica(bucket).getIsr()).hasSize(3);

            // a reader projecting the group sees exactly the committed prefix
            try (LogScanner scanner = createLogScanner(table, new int[] {0, 2})) {
                scanner.subscribe(0, 0L);
                List<ScanRecord> records = pollUpTo(scanner, 8, Duration.ofSeconds(20));
                assertGeoRows(records, 0, 8);
                assertThat(pollUpTo(scanner, 1, Duration.ofSeconds(1))).isEmpty();
            }
            // while a base-only reader reads to the high watermark
            try (LogScanner scanner = createLogScanner(table, new int[] {0, 1})) {
                scanner.subscribe(0, 0L);
                assertThat(pollUpTo(scanner, BASE_ROWS, Duration.ofSeconds(20))).hasSize(BASE_ROWS);
            }
        }
    }

    @Test
    void testLeaderFailoverKeepsCommittedEnrichment() throws Exception {
        TablePath tablePath = createReplicatedTable("failover");
        long tableId;
        TableBucket bucket;
        int oldLeader;
        try (Table table = conn.getTable(tablePath)) {
            tableId = table.getTableInfo().getTableId();
            bucket = new TableBucket(tableId, 0);
            FLUSS_CLUSTER_EXTENSION.waitUntilAllReplicaReady(bucket);
            writeBaseRows(table, BASE_ROWS);
            AppendWriter writer = table.newAppend().createWriter();
            writer.appendColumns(GROUP, bucket, 0L, geoRows(0, 6)).get();
            writer.appendColumns(GROUP, bucket, 6L, geoRows(6, 12)).get();

            // a reader has consumed [0, 12) before the failover
            try (LogScanner scanner = createLogScanner(table, new int[] {0, 2})) {
                scanner.subscribe(0, 0L);
                assertGeoRows(pollUpTo(scanner, 12, Duration.ofSeconds(20)), 0, 12);
            }
            oldLeader = FLUSS_CLUSTER_EXTENSION.waitAndGetLeader(bucket);
        }

        // the leader's tablet server goes away
        FLUSS_CLUSTER_EXTENSION.stopTabletServer(oldLeader);
        try {
            waitUntil(
                    () -> FLUSS_CLUSTER_EXTENSION.waitAndGetLeader(bucket) != oldLeader,
                    Duration.ofMinutes(1),
                    "no new leader was elected");
            int newLeader = FLUSS_CLUSTER_EXTENSION.waitAndGetLeader(bucket);
            TabletServer newLeaderServer = FLUSS_CLUSTER_EXTENSION.getTabletServerById(newLeader);
            retry(
                    Duration.ofMinutes(1),
                    () -> assertThat(replica(newLeaderServer, bucket).isLeader()).isTrue());
            ColumnGroupLog newLeaderGroup = groupLog(newLeaderServer, bucket);
            // the new leader does not claim more than it holds, and holds everything that was
            // acknowledged with acks=all
            assertThat(newLeaderGroup.highWatermark())
                    .isLessThanOrEqualTo(newLeaderGroup.logEndOffset());
            assertThat(newLeaderGroup.logEndOffset()).isEqualTo(12L);

            try (Connection newConn = ConnectionFactory.createConnection(clientConf);
                    Table table = newConn.getTable(tablePath)) {
                // the rows read before the failover are still readable, with the same values
                try (LogScanner scanner = createLogScanner(table, new int[] {0, 2})) {
                    scanner.subscribe(0, 0L);
                    assertGeoRows(pollUpTo(scanner, 12, Duration.ofMinutes(1)), 0, 12);
                    // and nothing beyond the committed watermark shows up
                    assertThat(pollUpTo(scanner, 1, Duration.ofSeconds(1))).isEmpty();

                    // enrichment continues on the new leader from where it was
                    AppendWriter writer = table.newAppend().createWriter();
                    AppendColumnsResult result =
                            writer.appendColumns(GROUP, bucket, 12L, geoRows(12, BASE_ROWS)).get();
                    assertThat(result.getLogEndOffset()).isEqualTo(BASE_ROWS);
                    assertThat(result.getHighWatermark()).isEqualTo(BASE_ROWS);
                    assertGeoRows(pollUpTo(scanner, 8, Duration.ofMinutes(1)), 12, BASE_ROWS);
                }
            }
        } finally {
            FLUSS_CLUSTER_EXTENSION.startTabletServer(oldLeader);
        }

        // the old leader comes back as a follower and converges to the new leader's group log
        FLUSS_CLUSTER_EXTENSION.waitUntilAllReplicaReady(bucket);
        TabletServer restarted = FLUSS_CLUSTER_EXTENSION.getTabletServerById(oldLeader);
        retry(
                Duration.ofMinutes(1),
                () -> {
                    assertThat(groupLog(restarted, bucket)).isNotNull();
                    assertThat(groupLog(restarted, bucket).logEndOffset()).isEqualTo(BASE_ROWS);
                    assertThat(groupLog(restarted, bucket).highWatermark()).isEqualTo(BASE_ROWS);
                });
    }

    @Test
    void testReaderHoldingGroupRowsFollowsALeaderChange() throws Exception {
        TablePath tablePath = createReplicatedTable("held_rows_failover");
        // wide base rows (1 KB) and the whole column group in one batch: with 64 KB per fetch
        // the reader holds the rest of that batch between its fetches
        int total = 3_000;
        Configuration scanConf = new Configuration(clientConf);
        scanConf.set(
                ConfigOptions.CLIENT_SCANNER_LOG_FETCH_MAX_BYTES_FOR_BUCKET,
                MemorySize.parse("64kb"));
        int oldLeader = -1;
        try (Connection scanConn = ConnectionFactory.createConnection(scanConf);
                Table writeTable = conn.getTable(tablePath);
                Table table = scanConn.getTable(tablePath)) {
            TableBucket bucket = new TableBucket(table.getTableInfo().getTableId(), 0);
            FLUSS_CLUSTER_EXTENSION.waitUntilAllReplicaReady(bucket);
            AppendWriter writer = writeTable.newAppend().createWriter();
            for (int i = 0; i < total; i++) {
                writer.append(row(i, wideName(i), null));
                if (i % 50 == 49) {
                    writer.flush();
                }
            }
            writer.flush();
            writer.appendColumns(GROUP, bucket, 0L, geoRows(0, total)).get();

            try (LogScanner scanner = table.newScan().createLogScanner()) {
                LogScannerImpl scannerImpl = (LogScannerImpl) scanner;
                scanner.subscribe(0, 0L);
                int position = 0;
                while (position < 500) {
                    for (ScanRecord record : scanner.poll(Duration.ofMillis(200))) {
                        assertWideRow(record, position++);
                    }
                }
                // the group batch was sent once so far, and the reader holds the rest of it
                assertThat(position).isLessThan(total - 1_000);
                assertThat(scannerImpl.columnGroupReadStats().columnGroupRowsReceived())
                        .isEqualTo(total);
                assertThat(scannerImpl.columnGroupReadStats().maxRetainedRowsPerBucket())
                        .isGreaterThan(0);

                // the leader goes away while the reader holds rows that came from it
                oldLeader = FLUSS_CLUSTER_EXTENSION.waitAndGetLeader(bucket);
                FLUSS_CLUSTER_EXTENSION.stopTabletServer(oldLeader);

                // The reader goes on with the new leader, without a row missing, twice or
                // stitched to the wrong one. What it held is not announced to the new leader
                // (the rows did not come from it): the group batch is sent again.
                long deadline = System.currentTimeMillis() + 180_000;
                while (position < total && System.currentTimeMillis() < deadline) {
                    for (ScanRecord record : scanner.poll(Duration.ofMillis(200))) {
                        assertWideRow(record, position++);
                    }
                }
                assertThat(position).isEqualTo(total);
                long groupRowsReceived =
                        scannerImpl.columnGroupReadStats().columnGroupRowsReceived();
                assertThat(groupRowsReceived).isGreaterThanOrEqualTo(2L * total);
                assertThat(groupRowsReceived % total).isEqualTo(0);
                assertThat(scannerImpl.columnGroupReadStats().retainedRows()).isEqualTo(0);
                assertThat(scannerImpl.columnGroupReadStats().retainedBytes()).isEqualTo(0);
            }
        } finally {
            if (oldLeader >= 0) {
                FLUSS_CLUSTER_EXTENSION.startTabletServer(oldLeader);
            }
        }
    }

    private static String wideName(int offset) {
        Random random = new Random(offset);
        StringBuilder builder = new StringBuilder(1024);
        builder.append(offset).append(':');
        while (builder.length() < 1024) {
            builder.append((char) ('a' + random.nextInt(26)));
        }
        return builder.toString();
    }

    private static void assertWideRow(ScanRecord record, int offset) {
        assertThat(record.logOffset()).isEqualTo(offset);
        assertThat(record.getRow().getInt(0)).isEqualTo(offset);
        assertThat(record.getRow().getString(1).toString()).isEqualTo(wideName(offset));
        assertThat(record.getRow().getString(2).toString()).isEqualTo("geo" + offset);
    }

    // ------------------------------------------------------------------------------------------

    private TablePath createReplicatedTable(String name) throws Exception {
        TablePath tablePath = TablePath.of("test_db_cg_replication", name);
        // the cluster default replication factor is 3
        createTable(
                tablePath, TableDescriptor.builder().schema(SCHEMA).distributedBy(1).build(), true);
        return tablePath;
    }

    private static Replica replica(TabletServer server, TableBucket bucket) {
        ReplicaManager.HostedReplica hosted = server.getReplicaManager().getReplica(bucket);
        assertThat(hosted).isInstanceOf(ReplicaManager.OnlineReplica.class);
        return ((ReplicaManager.OnlineReplica) hosted).getReplica();
    }

    private static ColumnGroupLog groupLog(TabletServer server, TableBucket bucket) {
        return replica(server, bucket).getLogTablet().getColumnGroupLog(GROUP);
    }

    private static void writeBaseRows(Table table, int count) throws Exception {
        AppendWriter writer = table.newAppend().createWriter();
        for (int i = 0; i < count; i++) {
            writer.append(row(i, "name" + i, null));
        }
        writer.flush();
    }

    private static List<InternalRow> geoRows(int from, int toExclusive) {
        List<InternalRow> rows = new ArrayList<>();
        for (int i = from; i < toExclusive; i++) {
            rows.add(row("geo" + i));
        }
        return rows;
    }

    private static void assertGeoRows(List<ScanRecord> records, int from, int toExclusive) {
        assertThat(records).hasSize(toExclusive - from);
        for (int i = 0; i < records.size(); i++) {
            ScanRecord record = records.get(i);
            assertThat(record.logOffset()).isEqualTo(from + i);
            assertThat(record.getRow().getInt(0)).isEqualTo(from + i);
            assertThat(record.getRow().getString(1).toString()).isEqualTo("geo" + (from + i));
        }
    }

    private static List<ScanRecord> pollUpTo(LogScanner scanner, int expected, Duration timeout) {
        List<ScanRecord> records = new ArrayList<>();
        long deadline = System.currentTimeMillis() + timeout.toMillis();
        while (records.size() < expected && System.currentTimeMillis() < deadline) {
            ScanRecords scanRecords = scanner.poll(Duration.ofMillis(200));
            for (ScanRecord record : scanRecords) {
                records.add(record);
            }
        }
        return records;
    }
}
