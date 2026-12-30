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
import org.apache.fluss.client.table.scanner.log.LogScannerImpl;
import org.apache.fluss.client.table.writer.AppendWriter;
import org.apache.fluss.config.ConfigOptions;
import org.apache.fluss.config.Configuration;
import org.apache.fluss.config.MemorySize;
import org.apache.fluss.metadata.DatabaseDescriptor;
import org.apache.fluss.metadata.Schema;
import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.metadata.TableDescriptor;
import org.apache.fluss.metadata.TablePath;
import org.apache.fluss.predicate.Predicate;
import org.apache.fluss.predicate.PredicateBuilder;
import org.apache.fluss.row.InternalRow;
import org.apache.fluss.server.log.LogSegment;
import org.apache.fluss.server.testutils.FlussClusterExtension;
import org.apache.fluss.types.DataTypes;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;

import static org.apache.fluss.testutils.DataTestUtils.row;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * End-to-end test of a record batch filter on a reader of a column group (FIP-45) when the base log
 * has several segments and the group lags by more than a segment: no row that matches the filter
 * may be skipped.
 */
class ColumnGroupFilterSegmentsITCase {

    private static final String GEO = "geo_group";

    /** (id, geo, seq); the id is the offset of the row. */
    private static final Schema SCHEMA =
            Schema.newBuilder()
                    .column("id", DataTypes.INT())
                    .column("geo", DataTypes.STRING())
                    .columnGroup(GEO)
                    .column("seq", DataTypes.INT())
                    .build();

    private static final int SEQ = 2;
    private static final int BATCH = 100;

    @RegisterExtension
    public static final FlussClusterExtension FLUSS_CLUSTER_EXTENSION =
            FlussClusterExtension.builder()
                    .setNumOfTabletServers(1)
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
    void testNoMatchingRowIsSkippedWhileTheGroupLagsBySegments() throws Exception {
        TablePath tablePath = TablePath.of("test_db_cg_filter_segments", "lagging_group");
        admin.createDatabase(tablePath.getDatabaseName(), DatabaseDescriptor.EMPTY, true).get();
        admin.createTable(
                        tablePath,
                        TableDescriptor.builder()
                                .schema(SCHEMA)
                                .distributedBy(1)
                                .property(ConfigOptions.TABLE_STATISTICS_COLUMNS.key(), "*")
                                .build(),
                        false)
                .get();
        int total = 6_000;
        try (Table table = conn.getTable(tablePath)) {
            TableBucket bucket = new TableBucket(table.getTableInfo().getTableId(), 0);
            FLUSS_CLUSTER_EXTENSION.waitUntilAllReplicaReady(bucket);
            AppendWriter writer = table.newAppend().createWriter();
            // base batches of 100 rows with seq = offset, over several segments
            for (int i = 0; i < total; i++) {
                writer.append(row(i, null, i));
                if (i % BATCH == BATCH - 1) {
                    writer.flush();
                }
            }
            writer.flush();
            // the group has the first base batch only: its watermark lies in the first
            // segment, with base batches behind it in that segment and in later ones
            writer.appendColumns(GEO, bucket, 0, geoRows(0, BATCH)).get();
            List<LogSegment> segments =
                    FLUSS_CLUSTER_EXTENSION
                            .getTabletServerById(FLUSS_CLUSTER_EXTENSION.waitAndGetLeader(bucket))
                            .getReplicaManager()
                            .getReplicaOrException(bucket)
                            .getLogTablet()
                            .logSegments();
            assertThat(segments.size()).isGreaterThanOrEqualTo(3);
            long secondSegment = segments.get(1).getBaseOffset();
            assertThat(secondSegment).isGreaterThanOrEqualTo(3L * BATCH);

            // drops everything below the watermark and matches everything behind it
            Predicate filter = new PredicateBuilder(SCHEMA.getRowType()).greaterOrEqual(SEQ, BATCH);
            try (LogScanner scanner = table.newScan().filter(filter).createLogScanner()) {
                scanner.subscribe(0, 0L);
                // nothing can be returned yet; the reader fetches and waits
                assertThat(poll(scanner, 1, Duration.ofSeconds(3))).isEmpty();

                // the group catches up: every row that matches, once, in order, by value
                for (int i = BATCH; i < total; i += 1_000) {
                    int end = Math.min(total, i + 1_000);
                    writer.appendColumns(GEO, bucket, i, geoRows(i, end)).get();
                }
                List<ScanRecord> records = poll(scanner, total - BATCH, Duration.ofSeconds(60));
                assertThat(records).isNotEmpty();
                assertThat(records.get(0).logOffset())
                        .as("first row returned; the second segment starts at %s", secondSegment)
                        .isEqualTo(BATCH);
                assertThat(records).hasSize(total - BATCH);
                for (int i = 0; i < records.size(); i++) {
                    ScanRecord record = records.get(i);
                    int offset = BATCH + i;
                    assertThat(record.logOffset()).isEqualTo(offset);
                    assertThat(record.getRow().getInt(0)).isEqualTo(offset);
                    assertThat(record.getRow().getString(1).toString()).isEqualTo("geo" + offset);
                    assertThat(record.getRow().getInt(2)).isEqualTo(offset);
                }
                assertThat(poll(scanner, 1, Duration.ofSeconds(1))).isEmpty();
                assertThat(((LogScannerImpl) scanner).columnGroupReadStats().baseRowsReceived())
                        .isEqualTo(total - BATCH);
            }
        }
    }

    @Test
    void testSparseMatchesAcrossSegmentsWhileTheGroupLags() throws Exception {
        TablePath tablePath = TablePath.of("test_db_cg_filter_segments_sparse", "sparse");
        admin.createDatabase(tablePath.getDatabaseName(), DatabaseDescriptor.EMPTY, true).get();
        admin.createTable(
                        tablePath,
                        TableDescriptor.builder()
                                .schema(SCHEMA)
                                .distributedBy(1)
                                .property(ConfigOptions.TABLE_STATISTICS_COLUMNS.key(), "*")
                                .build(),
                        false)
                .get();
        int total = 6_000;
        try (Table table = conn.getTable(tablePath)) {
            TableBucket bucket = new TableBucket(table.getTableInfo().getTableId(), 0);
            FLUSS_CLUSTER_EXTENSION.waitUntilAllReplicaReady(bucket);
            AppendWriter writer = table.newAppend().createWriter();
            // base batches of 100 rows with seq = number of the batch, over several segments
            for (int i = 0; i < total; i++) {
                writer.append(row(i, null, i / BATCH));
                if (i % BATCH == BATCH - 1) {
                    writer.flush();
                }
            }
            writer.flush();
            writer.appendColumns(GEO, bucket, 0, geoRows(0, BATCH)).get();

            // the batches 5, 20, 21 and 47: all behind the watermark of the group for now
            PredicateBuilder builder = new PredicateBuilder(SCHEMA.getRowType());
            Predicate filter =
                    PredicateBuilder.or(
                            builder.equal(SEQ, 5),
                            builder.between(SEQ, 20, 21),
                            builder.equal(SEQ, 47));
            try (LogScanner scanner = table.newScan().filter(filter).createLogScanner()) {
                scanner.subscribe(0, 0L);
                assertThat(poll(scanner, 1, Duration.ofSeconds(3))).isEmpty();

                // the group catches up in batches of 1,000 rows, one at a time
                List<ScanRecord> records = new ArrayList<>();
                for (int i = BATCH; i < total; i += 1_000) {
                    int end = Math.min(total, i + 1_000);
                    writer.appendColumns(GEO, bucket, i, geoRows(i, end)).get();
                    records.addAll(poll(scanner, 1, Duration.ofMillis(300)));
                }
                records.addAll(poll(scanner, 400 - records.size(), Duration.ofSeconds(60)));
                assertThat(records).hasSize(400);
                int[] starts = {500, 2_000, 2_100, 4_700};
                for (int i = 0; i < records.size(); i++) {
                    ScanRecord record = records.get(i);
                    int offset = starts[i / BATCH] + i % BATCH;
                    assertThat(record.logOffset()).isEqualTo(offset);
                    assertThat(record.getRow().getInt(0)).isEqualTo(offset);
                    assertThat(record.getRow().getString(1).toString()).isEqualTo("geo" + offset);
                    assertThat(record.getRow().getInt(2)).isEqualTo(offset / BATCH);
                }
                assertThat(poll(scanner, 1, Duration.ofSeconds(1))).isEmpty();
                // of the group: [100, 1100) for the batch 5, [1100, 2100) and [2100, 3100) for
                // 20 and 21, [4100, 5100) for 47; each once, and no other batch
                assertThat(((LogScannerImpl) scanner).columnGroupReadStats().baseRowsReceived())
                        .isEqualTo(400);
                assertThat(
                                ((LogScannerImpl) scanner)
                                        .columnGroupReadStats()
                                        .columnGroupRowsReceived())
                        .isEqualTo(4_000);
            }
        }
    }

    private static List<InternalRow> geoRows(int from, int toExclusive) {
        List<InternalRow> rows = new ArrayList<>();
        for (int i = from; i < toExclusive; i++) {
            rows.add(row("geo" + i));
        }
        return rows;
    }

    private static List<ScanRecord> poll(LogScanner scanner, int expected, Duration timeout) {
        List<ScanRecord> records = new ArrayList<>();
        long deadline = System.currentTimeMillis() + timeout.toMillis();
        while (records.size() < expected && System.currentTimeMillis() < deadline) {
            for (ScanRecord record : scanner.poll(Duration.ofMillis(200))) {
                records.add(record);
            }
        }
        return records;
    }

    private static Configuration initConfig() {
        Configuration conf = new Configuration();
        conf.setInt(ConfigOptions.DEFAULT_REPLICATION_FACTOR, 1);
        // a few base batches per segment
        conf.set(ConfigOptions.LOG_SEGMENT_FILE_SIZE, MemorySize.parse("8kb"));
        // The segments stay on the tablet server: with remote log storage the small segments
        // are copied away within the test, the reader then gets the base rows from remote
        // storage, and what it counts as received from the server is something else.
        conf.set(ConfigOptions.REMOTE_LOG_TASK_INTERVAL_DURATION, Duration.ZERO);
        return conf;
    }
}
