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
import org.apache.fluss.client.table.scanner.log.ColumnGroupReadStats;
import org.apache.fluss.client.table.scanner.log.LogScanner;
import org.apache.fluss.client.table.scanner.log.LogScannerImpl;
import org.apache.fluss.client.table.writer.AppendWriter;
import org.apache.fluss.config.ConfigOptions;
import org.apache.fluss.config.Configuration;
import org.apache.fluss.config.MemorySize;
import org.apache.fluss.metadata.Schema;
import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.metadata.TableDescriptor;
import org.apache.fluss.metadata.TablePath;
import org.apache.fluss.predicate.Predicate;
import org.apache.fluss.predicate.PredicateBuilder;
import org.apache.fluss.row.BinaryString;
import org.apache.fluss.row.InternalRow;
import org.apache.fluss.types.DataTypes;

import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;

import static org.apache.fluss.testutils.DataTestUtils.row;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * End-to-end tests of a record batch filter on a reader that projects a column group (FIP-45): the
 * filter is decided on the base batches, whose statistics only cover the default-group columns, and
 * the reader moves past the base rows it drops while holding rows of either stream.
 */
class ColumnGroupFilterITCase extends ClientToServerITCaseBase {

    private static final String GEO = "geo_group";
    private static final String RISK = "risk_group";

    /**
     * (id, geo, seq) with the group column between the base columns: "seq" is column 2 of the table
     * and column 1 of a base batch. The id is the offset of the row.
     */
    private static final Schema SCHEMA =
            Schema.newBuilder()
                    .column("id", DataTypes.INT())
                    .column("geo", DataTypes.STRING())
                    .columnGroup(GEO)
                    .column("seq", DataTypes.INT())
                    .build();

    private static final int SEQ = 2;
    private static final int BASE_BATCH_ROWS = 100;

    @Test
    void testFilterWithGroupProjectionByValue() throws Exception {
        TablePath tablePath = TablePath.of("test_db_cg_filter", "by_value");
        createTable(tablePath, descriptor(), false);
        int total = 6_000;
        try (Connection connection = ConnectionFactory.createConnection(clientConf);
                Table table = connection.getTable(tablePath)) {
            TableBucket bucket = new TableBucket(table.getTableInfo().getTableId(), 0);
            AppendWriter writer = table.newAppend().createWriter();
            // seq = offset, in base batches of 100 rows; the group in batches of 1,000 rows
            appendBase(writer, 0, total, i -> i);
            for (int i = 0; i < total; i += 1_000) {
                writer.appendColumns(GEO, bucket, i, geoRows(i, i + 1_000)).get();
            }
            PredicateBuilder builder = new PredicateBuilder(SCHEMA.getRowType());
            Predicate middle =
                    PredicateBuilder.and(
                            builder.greaterOrEqual(SEQ, 2_000), builder.lessThan(SEQ, 4_000));

            // all columns: exactly the rows of the base batches that match, each with its own
            // group value, and the server sent no other base batch
            try (LogScanner scanner = table.newScan().filter(middle).createLogScanner()) {
                scanner.subscribe(0, 0L);
                assertRows(poll(scanner, 2_000, Duration.ofSeconds(120)), 2_000, 4_000, i -> i);
                assertThat(poll(scanner, 1, Duration.ofSeconds(2))).isEmpty();
                assertThat(stats(scanner).baseRowsReceived()).isEqualTo(2_000);
                assertThat(stats(scanner).retainedRows()).isEqualTo(0);
            }

            // projected to (seq, geo)
            try (LogScanner scanner =
                    table.newScan().project(new int[] {2, 1}).filter(middle).createLogScanner()) {
                scanner.subscribe(0, 0L);
                List<ScanRecord> records = poll(scanner, 2_000, Duration.ofSeconds(120));
                assertThat(records).hasSize(2_000);
                for (int i = 0; i < records.size(); i++) {
                    ScanRecord record = records.get(i);
                    assertThat(record.logOffset()).isEqualTo(2_000L + i);
                    assertThat(record.getRow().getInt(0)).isEqualTo(2_000 + i);
                    assertThat(record.getRow().getString(1).toString())
                            .isEqualTo("geo" + (2_000 + i));
                }
                assertThat(poll(scanner, 1, Duration.ofSeconds(2))).isEmpty();
            }

            // only the group column, which no base batch has: the filter on a base column
            // still applies
            try (LogScanner scanner =
                    table.newScan().project(new int[] {1}).filter(middle).createLogScanner()) {
                scanner.subscribe(0, 0L);
                List<ScanRecord> records = poll(scanner, 2_000, Duration.ofSeconds(120));
                assertThat(records).hasSize(2_000);
                for (int i = 0; i < records.size(); i++) {
                    assertThat(records.get(i).logOffset()).isEqualTo(2_000L + i);
                    assertThat(records.get(i).getRow().getString(0).toString())
                            .isEqualTo("geo" + (2_000 + i));
                }
            }

            // a filter on the group column cannot be decided from base batches: every row is
            // returned (filtering by row is up to the reader, as for any record batch filter)
            Predicate onGroup = builder.equal(1, BinaryString.fromString("geo7"));
            try (LogScanner scanner = table.newScan().filter(onGroup).createLogScanner()) {
                scanner.subscribe(0, 0L);
                assertRows(poll(scanner, total, Duration.ofSeconds(120)), 0, total, i -> i);
                assertThat(stats(scanner).baseRowsReceived()).isEqualTo(total);
            }

            // a reader of base columns only, with the filter: no group is touched
            try (LogScanner scanner =
                    table.newScan().project(new int[] {2, 0}).filter(middle).createLogScanner()) {
                scanner.subscribe(0, 0L);
                List<ScanRecord> records = poll(scanner, 2_000, Duration.ofSeconds(120));
                assertThat(records).hasSize(2_000);
                for (int i = 0; i < records.size(); i++) {
                    assertThat(records.get(i).logOffset()).isEqualTo(2_000L + i);
                    assertThat(records.get(i).getRow().getInt(0)).isEqualTo(2_000 + i);
                    assertThat(records.get(i).getRow().getInt(1)).isEqualTo(2_000 + i);
                }
                // it reads as a table without column groups does
                assertThat(stats(scanner).openBucketContexts()).isEqualTo(0);
                assertThat(stats(scanner).bucketResponses()).isEqualTo(0);
            }
        }
    }

    @Test
    void testFilterDropsTheRestOfTheLogUnderAHeldGroupBatch() throws Exception {
        TablePath tablePath = TablePath.of("test_db_cg_filter", "rest_dropped_group_held");
        createTable(tablePath, descriptor(), false);
        int total = 6_000;
        // a response carries a few base batches, so the one group batch outlasts many fetches
        Configuration scanConf = new Configuration(clientConf);
        scanConf.set(
                ConfigOptions.CLIENT_SCANNER_LOG_FETCH_MAX_BYTES_FOR_BUCKET,
                MemorySize.parse("4kb"));
        try (Connection connection = ConnectionFactory.createConnection(scanConf);
                Table table = connection.getTable(tablePath)) {
            TableBucket bucket = new TableBucket(table.getTableInfo().getTableId(), 0);
            AppendWriter writer = table.newAppend().createWriter();
            appendBase(writer, 0, total, i -> i);
            // the whole group in one batch
            writer.appendColumns(GEO, bucket, 0, geoRows(0, total)).get();

            Predicate filter = new PredicateBuilder(SCHEMA.getRowType()).lessThan(SEQ, 1_000);
            try (LogScanner scanner = table.newScan().filter(filter).createLogScanner()) {
                scanner.subscribe(0, 0L);
                assertRows(poll(scanner, 1_000, Duration.ofSeconds(120)), 0, 1_000, i -> i);
                ColumnGroupReadStats stats = stats(scanner);
                // the group batch was held between the fetches
                assertThat(stats.maxRetainedRowsPerBucket()).isGreaterThan(0);
                assertThat(stats.columnGroupRowsReceived()).isEqualTo(total);

                // Every base batch from 1,000 on is dropped by the filter while the reader
                // holds the group rows up to 6,000: the response with the last matching batch
                // says up to where. The reader moves there and drops the rows it held.
                assertThat(poll(scanner, 1, Duration.ofSeconds(2))).isEmpty();
                assertThat(stats(scanner).retainedRows()).isEqualTo(0);
                long responses = stats(scanner).bucketResponses();
                assertThat(poll(scanner, 1, Duration.ofSeconds(3))).isEmpty();
                // waiting at the end of the log: a fetch per maximum wait time, not a loop
                assertThat(stats(scanner).bucketResponses() - responses).isLessThan(60);
                assertThat(stats(scanner).baseRowsReceived()).isEqualTo(1_000);

                // rows that match again, behind a run that does not
                appendBase(writer, total, total + 100, i -> 9_999);
                appendBase(writer, total + 100, total + 200, i -> 7);
                writer.appendColumns(GEO, bucket, total, geoRows(total, total + 200)).get();
                assertRows(
                        poll(scanner, 100, Duration.ofSeconds(120)),
                        total + 100,
                        total + 200,
                        i -> 7);
                assertThat(poll(scanner, 1, Duration.ofSeconds(1))).isEmpty();
                // no group row was sent twice
                assertThat(stats(scanner).columnGroupRowsReceived()).isEqualTo(total + 200);
                assertThat(stats(scanner).baseRowsReceived()).isEqualTo(1_100);
            }
        }
    }

    @Test
    void testFilterDropsARunOfBaseBatchesWhileGroupRowsAreHeld() throws Exception {
        TablePath tablePath = TablePath.of("test_db_cg_filter", "run_dropped_group_held");
        Schema schema =
                Schema.newBuilder()
                        .column("id", DataTypes.INT())
                        .column("geo", DataTypes.STRING())
                        .columnGroup(GEO)
                        .column("seq", DataTypes.INT())
                        .column("risk", DataTypes.STRING())
                        .columnGroup(RISK)
                        .build();
        createTable(tablePath, descriptor(schema), false);
        try (Connection connection = ConnectionFactory.createConnection(clientConf);
                Table table = connection.getTable(tablePath)) {
            TableBucket bucket = new TableBucket(table.getTableInfo().getTableId(), 0);
            AppendWriter writer = table.newAppend().createWriter();
            // [0, 100) matches, [100, 300) does not. One group has all 300 rows in one batch,
            // the other only the first hundred.
            for (int i = 0; i < 300; i++) {
                writer.append(row(i, null, i < 100 ? 1 : 9_999, null));
                if (i % 100 == 99) {
                    writer.flush();
                }
            }
            writer.appendColumns(GEO, bucket, 0, geoRows(0, 300)).get();
            writer.appendColumns(RISK, bucket, 0, riskRows(0, 100)).get();

            Predicate filter = new PredicateBuilder(schema.getRowType()).lessThan(SEQ, 1_000);
            try (LogScanner scanner = table.newScan().filter(filter).createLogScanner()) {
                scanner.subscribe(0, 0L);
                // The read ends at the watermark of the lagging group, 100: the base batches
                // behind are not looked at yet, and the rest of the geo batch is held.
                assertTwoGroupRows(poll(scanner, 100, Duration.ofSeconds(120)), 0, 100, 1);
                assertThat(poll(scanner, 1, Duration.ofSeconds(1))).isEmpty();
                assertThat(stats(scanner).retainedRows()).isEqualTo(200);

                // The lagging group catches up. Every base batch from 100 on is dropped by
                // the filter: the response has no base records, so no group records either,
                // only the offset up to which nothing matches. The reader must take it: it
                // moves to 300 and drops the geo rows below. (Taking the response for
                // "nothing new", it kept its position, asked again at once, and the server
                // answered at once: a loop without end.)
                writer.appendColumns(RISK, bucket, 100, riskRows(100, 300)).get();
                long deadline = System.currentTimeMillis() + 60_000;
                while (stats(scanner).retainedRows() != 0
                        && System.currentTimeMillis() < deadline) {
                    assertThat(scanner.poll(Duration.ofMillis(200)).isEmpty()).isTrue();
                }
                assertThat(stats(scanner).retainedRows()).isEqualTo(0);
                long responses = stats(scanner).bucketResponses();
                assertThat(poll(scanner, 1, Duration.ofSeconds(3))).isEmpty();
                // waiting at the end of the log: a fetch per maximum wait time, not a loop
                assertThat(stats(scanner).bucketResponses() - responses).isLessThan(60);
                // neither the dropped base rows nor the risk rows for them were sent
                assertThat(stats(scanner).baseRowsReceived()).isEqualTo(100);
                assertThat(stats(scanner).columnGroupRowsReceived()).isEqualTo(300 + 100);

                // rows that match again are read from there
                for (int i = 300; i < 400; i++) {
                    writer.append(row(i, null, 2, null));
                }
                writer.flush();
                writer.appendColumns(GEO, bucket, 300, geoRows(300, 400)).get();
                writer.appendColumns(RISK, bucket, 300, riskRows(300, 400)).get();
                assertTwoGroupRows(poll(scanner, 100, Duration.ofSeconds(120)), 300, 400, 2);
                assertThat(stats(scanner).baseRowsReceived()).isEqualTo(200);
            }
        }
    }

    @Test
    void testFilterDropsARunOfBaseBatchesWhileBaseRowsAreHeld() throws Exception {
        TablePath tablePath = TablePath.of("test_db_cg_filter", "run_dropped_base_held");
        createTable(tablePath, descriptor(), false);
        try (Connection connection = ConnectionFactory.createConnection(clientConf);
                Table table = connection.getTable(tablePath)) {
            TableBucket bucket = new TableBucket(table.getTableInfo().getTableId(), 0);
            AppendWriter writer = table.newAppend().createWriter();
            // [0, 100) matches, [100, 300) does not, [300, 400) matches; the group is written
            // up to the middle of the last batch
            appendBase(writer, 0, 100, i -> 1);
            appendBase(writer, 100, 300, i -> 9_999);
            appendBase(writer, 300, 400, i -> 2);
            writer.appendColumns(GEO, bucket, 0, geoRows(0, 350)).get();

            Predicate filter = new PredicateBuilder(SCHEMA.getRowType()).lessThan(SEQ, 1_000);
            try (LogScanner scanner = table.newScan().filter(filter).createLogScanner()) {
                scanner.subscribe(0, 0L);
                List<ScanRecord> records = poll(scanner, 150, Duration.ofSeconds(120));
                assertRows(records.subList(0, 100), 0, 100, i -> 1);
                assertRows(records.subList(100, records.size()), 300, 350, i -> 2);
                assertThat(poll(scanner, 1, Duration.ofSeconds(1))).isEmpty();
                // it waits for the group with the rest of the base batch held
                assertThat(stats(scanner).retainedRows()).isEqualTo(50);
                assertThat(stats(scanner).baseRowsReceived()).isEqualTo(200);

                // base batches that the filter drops follow, and then the group rows for
                // everything: the held base rows are returned, and the reader moves past the
                // dropped ones
                appendBase(writer, 400, 600, i -> 9_999);
                writer.appendColumns(GEO, bucket, 350, geoRows(350, 600)).get();
                assertRows(poll(scanner, 50, Duration.ofSeconds(120)), 350, 400, i -> 2);
                assertThat(poll(scanner, 1, Duration.ofSeconds(2))).isEmpty();
                assertThat(stats(scanner).retainedRows()).isEqualTo(0);
                long responses = stats(scanner).bucketResponses();
                assertThat(poll(scanner, 1, Duration.ofSeconds(3))).isEmpty();
                assertThat(stats(scanner).bucketResponses() - responses).isLessThan(60);

                appendBase(writer, 600, 700, i -> 3);
                writer.appendColumns(GEO, bucket, 600, geoRows(600, 700)).get();
                assertRows(poll(scanner, 100, Duration.ofSeconds(120)), 600, 700, i -> 3);
                // the held base batch was sent once
                assertThat(stats(scanner).baseRowsReceived()).isEqualTo(300);
            }
        }
    }

    @Test
    void testSparseMatchesGetOnlyTheGroupBatchesTheyNeed() throws Exception {
        // 6,000 rows in base batches of 100 with seq = number of the batch; the filter lets the
        // batches 5, 6, 23 and 59 through. Group batches that cover no row of those are not
        // sent, each of the others once.
        // group batches as long as base batches: exactly the four that match
        sparseScan("sparse_100", 100, null, 400);
        // of 1,000 rows: [0, 1000) for the batches 5 and 6, [2000, 3000) and [5000, 6000)
        sparseScan("sparse_1000", 1_000, null, 3_000);
        // one group batch for everything: it spans all matches and the gaps between them
        sparseScan("sparse_6000", 6_000, null, 6_000);
        // The same with fetches that carry one base batch: the reader holds the group batch
        // [0, 1000) between the batches 5 and 6, and moves over the gaps holding rows.
        sparseScan("sparse_1000_small_fetches", 1_000, "1kb", 3_000);
        sparseScan("sparse_6000_small_fetches", 6_000, "1kb", 6_000);
        // and with group batches that are smaller than a base batch
        sparseScan("sparse_30_small_fetches", 30, "1kb", -1);
    }

    /**
     * @param expectedGroupRows the group rows the reader is to receive, -1 for "less than a tenth
     *     of the table"
     */
    private void sparseScan(
            String tableName, int groupBatchRows, String fetchMaxBytes, int expectedGroupRows)
            throws Exception {
        // (the helper creates the database with the table)
        TablePath tablePath = TablePath.of("test_db_cg_filter_" + tableName, tableName);
        createTable(tablePath, descriptor(), false);
        int total = 6_000;
        Configuration scanConf = new Configuration(clientConf);
        if (fetchMaxBytes != null) {
            scanConf.set(
                    ConfigOptions.CLIENT_SCANNER_LOG_FETCH_MAX_BYTES_FOR_BUCKET,
                    MemorySize.parse(fetchMaxBytes));
        }
        try (Connection connection = ConnectionFactory.createConnection(scanConf);
                Table table = connection.getTable(tablePath)) {
            TableBucket bucket = new TableBucket(table.getTableInfo().getTableId(), 0);
            AppendWriter writer = table.newAppend().createWriter();
            appendBase(writer, 0, total, i -> i / BASE_BATCH_ROWS);
            for (int i = 0; i < total; i += groupBatchRows) {
                writer.appendColumns(
                                GEO, bucket, i, geoRows(i, Math.min(total, i + groupBatchRows)))
                        .get();
            }
            PredicateBuilder builder = new PredicateBuilder(SCHEMA.getRowType());
            Predicate filter =
                    PredicateBuilder.or(
                            builder.equal(SEQ, 5),
                            builder.equal(SEQ, 6),
                            builder.equal(SEQ, 23),
                            builder.equal(SEQ, 59));
            try (LogScanner scanner = table.newScan().filter(filter).createLogScanner()) {
                scanner.subscribe(0, 0L);
                List<ScanRecord> records = poll(scanner, 400, Duration.ofSeconds(120));
                assertThat(records).as(tableName).hasSize(400);
                assertRows(records.subList(0, 200), 500, 700, i -> i / BASE_BATCH_ROWS);
                assertRows(records.subList(200, 300), 2_300, 2_400, i -> 23);
                assertRows(records.subList(300, 400), 5_900, 6_000, i -> 59);
                assertThat(poll(scanner, 1, Duration.ofSeconds(1))).isEmpty();
                ColumnGroupReadStats stats = stats(scanner);
                assertThat(stats.baseRowsReceived()).as(tableName).isEqualTo(400);
                if (expectedGroupRows >= 0) {
                    assertThat(stats.columnGroupRowsReceived())
                            .as(tableName)
                            .isEqualTo(expectedGroupRows);
                } else {
                    assertThat(stats.columnGroupRowsReceived()).as(tableName).isBetween(400L, 600L);
                }
                assertThat(stats.retainedRows()).isEqualTo(0);
            }
        }
    }

    @Test
    void testALongFilteredRunIsCrossedWithoutReadingTheGroup() throws Exception {
        TablePath tablePath = TablePath.of("test_db_cg_filter", "long_filtered_run");
        createTable(tablePath, descriptor(), false);
        int total = 6_000;
        // the group rows of the table are many times what one fetch may carry
        Configuration scanConf = new Configuration(clientConf);
        scanConf.set(
                ConfigOptions.CLIENT_SCANNER_LOG_FETCH_MAX_BYTES_FOR_BUCKET,
                MemorySize.parse("2kb"));
        try (Connection connection = ConnectionFactory.createConnection(scanConf);
                Table table = connection.getTable(tablePath)) {
            TableBucket bucket = new TableBucket(table.getTableInfo().getTableId(), 0);
            AppendWriter writer = table.newAppend().createWriter();
            appendBase(writer, 0, total, i -> i / BASE_BATCH_ROWS);
            for (int i = 0; i < total; i += 100) {
                writer.appendColumns(GEO, bucket, i, geoRows(i, i + 100)).get();
            }
            // only the last base batch matches
            Predicate filter = new PredicateBuilder(SCHEMA.getRowType()).equal(SEQ, 59);
            try (LogScanner scanner = table.newScan().filter(filter).createLogScanner()) {
                scanner.subscribe(0, 0L);
                assertRows(poll(scanner, 100, Duration.ofSeconds(120)), 5_900, 6_000, i -> 59);
                ColumnGroupReadStats stats = stats(scanner);
                // The 5,900 rows before are crossed as for a table without column groups: by
                // the filtered scan of the base log, not in steps of what a fetch can carry
                // of the group.
                assertThat(stats.bucketResponses()).isLessThanOrEqualTo(3);
                assertThat(stats.columnGroupRowsReceived()).isEqualTo(100);
                assertThat(stats.baseRowsReceived()).isEqualTo(100);
            }
        }
    }

    @Test
    void testSparseMatchesWithTwoGroups() throws Exception {
        TablePath tablePath = TablePath.of("test_db_cg_filter", "sparse_two_groups");
        Schema schema =
                Schema.newBuilder()
                        .column("id", DataTypes.INT())
                        .column("geo", DataTypes.STRING())
                        .columnGroup(GEO)
                        .column("seq", DataTypes.INT())
                        .column("risk", DataTypes.STRING())
                        .columnGroup(RISK)
                        .build();
        createTable(tablePath, descriptor(schema), false);
        int total = 3_000;
        Configuration scanConf = new Configuration(clientConf);
        scanConf.set(
                ConfigOptions.CLIENT_SCANNER_LOG_FETCH_MAX_BYTES_FOR_BUCKET,
                MemorySize.parse("1kb"));
        try (Connection connection = ConnectionFactory.createConnection(scanConf);
                Table table = connection.getTable(tablePath)) {
            TableBucket bucket = new TableBucket(table.getTableInfo().getTableId(), 0);
            AppendWriter writer = table.newAppend().createWriter();
            for (int i = 0; i < total; i++) {
                writer.append(row(i, null, i / BASE_BATCH_ROWS, null));
                if (i % BASE_BATCH_ROWS == BASE_BATCH_ROWS - 1) {
                    writer.flush();
                }
            }
            // one group in batches of 250 rows, the other in batches of 70
            for (int i = 0; i < total; i += 250) {
                writer.appendColumns(GEO, bucket, i, geoRows(i, i + 250)).get();
            }
            for (int i = 0; i < total; i += 70) {
                writer.appendColumns(RISK, bucket, i, riskRows(i, Math.min(total, i + 70))).get();
            }
            PredicateBuilder builder = new PredicateBuilder(schema.getRowType());
            Predicate filter =
                    PredicateBuilder.or(
                            builder.equal(SEQ, 3), builder.equal(SEQ, 4), builder.equal(SEQ, 27));
            try (LogScanner scanner = table.newScan().filter(filter).createLogScanner()) {
                scanner.subscribe(0, 0L);
                List<ScanRecord> records = poll(scanner, 300, Duration.ofSeconds(120));
                assertThat(records).hasSize(300);
                assertTwoGroupRows(records.subList(0, 100), 300, 400, 3);
                assertTwoGroupRows(records.subList(100, 200), 400, 500, 4);
                assertTwoGroupRows(records.subList(200, 300), 2_700, 2_800, 27);
                assertThat(poll(scanner, 1, Duration.ofSeconds(1))).isEmpty();
                ColumnGroupReadStats stats = stats(scanner);
                assertThat(stats.baseRowsReceived()).isEqualTo(300);
                // geo: [250, 500) and [2750, 3000) ... the batches that overlap [300, 500) and
                // [2700, 2800): [250, 500), [2500, 2750), [2750, 3000) = 750 rows; risk:
                // [280, 350), [350, 420), [420, 490), [490, 560), [2660, 2730), [2730, 2800) =
                // 420 rows. Each once.
                assertThat(stats.columnGroupRowsReceived()).isEqualTo(750 + 420);
            }
        }
        // the same with fetches that could carry the whole table
        try (Table table = conn.getTable(tablePath);
                LogScanner scanner =
                        table.newScan()
                                .filter(
                                        new PredicateBuilder(schema.getRowType())
                                                .between(SEQ, 3, 4))
                                .createLogScanner()) {
            scanner.subscribe(0, 0L);
            List<ScanRecord> records = poll(scanner, 200, Duration.ofSeconds(120));
            assertThat(records).hasSize(200);
            assertTwoGroupRows(records.subList(0, 100), 300, 400, 3);
            assertTwoGroupRows(records.subList(100, 200), 400, 500, 4);
            assertThat(poll(scanner, 1, Duration.ofSeconds(1))).isEmpty();
            // geo [250, 500), risk [280, 560)
            assertThat(stats(scanner).columnGroupRowsReceived()).isEqualTo(250 + 280);
        }
    }

    // ------------------------------------------------------------------------------------------

    private interface Seq {
        int of(int offset);
    }

    private static TableDescriptor descriptor() {
        return descriptor(SCHEMA);
    }

    private static TableDescriptor descriptor(Schema schema) {
        return TableDescriptor.builder()
                .schema(schema)
                .distributedBy(1)
                .property(ConfigOptions.TABLE_REPLICATION_FACTOR.key(), "1")
                .property(ConfigOptions.TABLE_STATISTICS_COLUMNS.key(), "*")
                .build();
    }

    /** Appends the base rows of the offsets [from, toExclusive) in batches of 100 rows. */
    private static void appendBase(AppendWriter writer, int from, int toExclusive, Seq seq) {
        for (int i = from; i < toExclusive; i++) {
            writer.append(row(i, null, seq.of(i)));
            if ((i + 1 - from) % BASE_BATCH_ROWS == 0) {
                writer.flush();
            }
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

    private static List<InternalRow> riskRows(int from, int toExclusive) {
        List<InternalRow> rows = new ArrayList<>();
        for (int i = from; i < toExclusive; i++) {
            rows.add(row("risk" + i));
        }
        return rows;
    }

    /** Rows (id, geo, seq, risk) of the table with two column groups. */
    private static void assertTwoGroupRows(
            List<ScanRecord> records, int from, int toExclusive, int seq) {
        assertThat(records).hasSize(toExclusive - from);
        for (int i = from; i < toExclusive; i++) {
            ScanRecord record = records.get(i - from);
            assertThat(record.logOffset()).isEqualTo(i);
            assertThat(record.getRow().getInt(0)).isEqualTo(i);
            assertThat(record.getRow().getString(1).toString()).isEqualTo("geo" + i);
            assertThat(record.getRow().getInt(2)).isEqualTo(seq);
            assertThat(record.getRow().getString(3).toString()).isEqualTo("risk" + i);
        }
    }

    private static void assertRows(List<ScanRecord> records, int from, int toExclusive, Seq seq) {
        assertThat(records).hasSize(toExclusive - from);
        for (int i = from; i < toExclusive; i++) {
            ScanRecord record = records.get(i - from);
            assertThat(record.logOffset()).isEqualTo(i);
            assertThat(record.getRow().getInt(0)).isEqualTo(i);
            assertThat(record.getRow().getString(1).toString()).isEqualTo("geo" + i);
            assertThat(record.getRow().getInt(2)).isEqualTo(seq.of(i));
        }
    }

    private static ColumnGroupReadStats stats(LogScanner scanner) {
        return ((LogScannerImpl) scanner).columnGroupReadStats();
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
}
