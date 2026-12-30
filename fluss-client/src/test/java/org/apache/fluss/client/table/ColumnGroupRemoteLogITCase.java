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
import org.apache.fluss.client.admin.Admin;
import org.apache.fluss.client.table.scanner.ScanRecord;
import org.apache.fluss.client.table.scanner.log.LogScanner;
import org.apache.fluss.client.table.scanner.log.ScanRecords;
import org.apache.fluss.client.table.writer.AppendColumnsResult;
import org.apache.fluss.client.table.writer.AppendWriter;
import org.apache.fluss.config.ConfigOptions;
import org.apache.fluss.config.Configuration;
import org.apache.fluss.config.MemorySize;
import org.apache.fluss.exception.InvalidColumnGroupOffsetException;
import org.apache.fluss.metadata.DatabaseDescriptor;
import org.apache.fluss.metadata.Schema;
import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.metadata.TableDescriptor;
import org.apache.fluss.metadata.TablePath;
import org.apache.fluss.row.InternalRow;
import org.apache.fluss.server.log.ColumnGroupLog;
import org.apache.fluss.server.log.LogTablet;
import org.apache.fluss.server.replica.Replica;
import org.apache.fluss.server.testutils.FlussClusterExtension;
import org.apache.fluss.types.DataTypes;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ExecutionException;

import static org.apache.fluss.testutils.DataTestUtils.row;
import static org.apache.fluss.testutils.common.CommonTestUtils.retry;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Column groups (FIP-45) with remote log storage: tiering and local deletion of base segments do
 * not wait for enrichment, enrichment of offsets whose base rows only live in remote storage is
 * accepted, and a read stitches remote base rows with local group rows.
 */
class ColumnGroupRemoteLogITCase {

    private static final String GROUP = "geo_group";

    private static final Schema SCHEMA =
            Schema.newBuilder()
                    .column("id", DataTypes.INT())
                    .column("name", DataTypes.STRING())
                    .column("geo", DataTypes.STRING())
                    .columnGroup(GROUP)
                    .build();

    private static final int BASE_ROWS = 60;

    @RegisterExtension
    public static final FlussClusterExtension FLUSS_CLUSTER_EXTENSION =
            FlussClusterExtension.builder()
                    .setNumOfTabletServers(3)
                    .setClusterConf(initConfig())
                    .build();

    private Connection conn;
    private Admin admin;

    @BeforeEach
    void setup() {
        conn = ConnectionFactory.createConnection(FLUSS_CLUSTER_EXTENSION.getClientConfig());
        admin = conn.getAdmin();
    }

    @AfterEach
    void teardown() throws Exception {
        admin.close();
        conn.close();
    }

    @Test
    void testBaseTiersWhileGroupLagsAndLateEnrichmentIsAcceptedAndStitched() throws Exception {
        TablePath tablePath = TablePath.of("test_db_cg_remote", "wedge");
        admin.createDatabase(tablePath.getDatabaseName(), DatabaseDescriptor.EMPTY, true).get();
        admin.createTable(
                        tablePath,
                        TableDescriptor.builder().schema(SCHEMA).distributedBy(1).build(),
                        false)
                .get();
        try (Table table = conn.getTable(tablePath)) {
            TableBucket bucket = new TableBucket(table.getTableInfo().getTableId(), 0);
            FLUSS_CLUSTER_EXTENSION.waitUntilAllReplicaReady(bucket);
            AppendWriter writer = table.newAppend().createWriter();
            // one base batch per row, so that the 1kb segments roll every few rows
            for (int i = 0; i < BASE_ROWS; i++) {
                writer.append(
                                row(
                                        i,
                                        "name-" + i + "-0123456789012345678901234567890123456789",
                                        null))
                        .get();
            }

            // Nothing was enriched, yet the base segments are tiered and deleted locally exactly
            // as for a plain log table: the local log start moves, the log start does not.
            Replica leader = FLUSS_CLUSTER_EXTENSION.waitAndGetLeaderReplica(bucket);
            LogTablet leaderLog = leader.getLogTablet();
            retry(
                    Duration.ofMinutes(2),
                    () -> assertThat(leaderLog.localLogStartOffset()).isGreaterThan(20L));
            long localStart = leaderLog.localLogStartOffset();
            assertThat(leaderLog.logStartOffset()).isEqualTo(0L);
            assertThat(leaderLog.getColumnGroupLocalLogEndOffset(GROUP)).isEqualTo(0L);
            assertThat(leaderLog.getColumnGroupHighWatermark(GROUP)).isEqualTo(0L);

            // a base-only reader reads everything (remote then local) meanwhile
            try (LogScanner scanner = table.newScan().project(new int[] {0}).createLogScanner()) {
                scanner.subscribe(0, 0L);
                assertThat(pollUpTo(scanner, BASE_ROWS, Duration.ofMinutes(1))).hasSize(BASE_ROWS);
            }
            // a reader of the group is held at the committed enrichment watermark (0): it does
            // not get base rows without their group columns from the remote segments
            try (LogScanner scanner =
                    table.newScan().project(new int[] {0, 2}).createLogScanner()) {
                scanner.subscribe(0, 0L);
                assertThat(pollUpTo(scanner, 1, Duration.ofSeconds(3))).isEmpty();
            }

            // The wedge: enrichment for offsets whose base rows are no longer local. It must be
            // accepted (the rows still exist, in remote storage), not treated as "retention
            // already completed these offsets" and not rejected as truncated.
            AppendColumnsResult first =
                    writer.appendColumns(GROUP, bucket, 0L, geoRows(0, 10)).get();
            assertThat(first.getLogEndOffset()).isEqualTo(10L);
            assertThat(first.getHighWatermark()).isEqualTo(10L);
            assertThat((long) 10).isLessThan(localStart);
            ColumnGroupLog leaderGroup = leaderLog.getColumnGroupLog(GROUP);
            assertThat(leaderGroup.logStartOffset()).isEqualTo(0L);
            assertThat(leaderGroup.logEndOffset()).isEqualTo(10L);

            // Mixed sourcing: base rows [0, 10) come from a remote segment, their group rows
            // from the leader's local shadow log. The reader stops at the watermark.
            try (LogScanner scanner =
                    table.newScan().project(new int[] {2, 0}).createLogScanner()) {
                scanner.subscribe(0, 0L);
                assertGeoRows(pollUpTo(scanner, 10, Duration.ofMinutes(1)), 0, 10);
                assertThat(pollUpTo(scanner, 1, Duration.ofSeconds(2))).isEmpty();

                // enrich the rest in pieces that straddle remote segments and the local start
                int next = 10;
                while (next < BASE_ROWS) {
                    int end = Math.min(BASE_ROWS, next + 17);
                    writer.appendColumns(GROUP, bucket, (long) next, geoRows(next, end)).get();
                    next = end;
                }
                assertGeoRows(
                        pollUpTo(scanner, BASE_ROWS - 10, Duration.ofMinutes(1)), 10, BASE_ROWS);
            }
            // a fresh reader from the start, across remote and local base segments
            try (LogScanner scanner = table.newScan().createLogScanner()) {
                scanner.subscribe(0, 0L);
                List<ScanRecord> records = pollUpTo(scanner, BASE_ROWS, Duration.ofMinutes(1));
                assertThat(records).hasSize(BASE_ROWS);
                for (int i = 0; i < BASE_ROWS; i++) {
                    InternalRow row = records.get(i).getRow();
                    assertThat(records.get(i).logOffset()).isEqualTo(i);
                    assertThat(row.getInt(0)).isEqualTo(i);
                    assertThat(row.getString(1).toString()).startsWith("name-" + i + "-");
                    assertThat(row.getString(2).toString()).isEqualTo("geo" + i);
                }
            }

            // the group rows are the only copy (they are not tiered): none were deleted locally
            assertThat(leaderGroup.logStartOffset()).isEqualTo(0L);
            assertThat(leaderGroup.logEndOffset()).isEqualTo(BASE_ROWS);
            // nothing here is below the true log start, so nothing is "truncated"
            assertThatThrownBy(
                            () -> writer.appendColumns(GROUP, bucket, 70L, geoRows(70, 71)).get())
                    .isInstanceOf(ExecutionException.class)
                    .cause()
                    .isInstanceOf(InvalidColumnGroupOffsetException.class)
                    .satisfies(
                            e ->
                                    assertThat(
                                                    ((InvalidColumnGroupOffsetException) e)
                                                            .getExpectedSourceOffset())
                                            .isEqualTo((long) BASE_ROWS));
        }
    }

    // ------------------------------------------------------------------------------------------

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
            assertThat(record.getRow().getString(0).toString()).isEqualTo("geo" + (from + i));
            assertThat(record.getRow().getInt(1)).isEqualTo(from + i);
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

    private static Configuration initConfig() {
        Configuration conf = new Configuration();
        conf.setInt(ConfigOptions.DEFAULT_REPLICATION_FACTOR, 3);
        conf.set(ConfigOptions.REMOTE_LOG_TASK_INTERVAL_DURATION, Duration.ofSeconds(1));
        conf.set(ConfigOptions.LOG_RETENTION_CHECK_INTERVAL, Duration.ofSeconds(1));
        conf.set(ConfigOptions.LOG_RETENTION_ROLL_ACTIVE_SEGMENT_ENABLED, true);
        conf.set(ConfigOptions.LOG_SEGMENT_FILE_SIZE, MemorySize.parse("1kb"));
        return conf;
    }
}
