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
import org.apache.fluss.client.table.scanner.log.ColumnGroupReadPlan;
import org.apache.fluss.client.table.scanner.log.ColumnGroupReadStats;
import org.apache.fluss.client.table.scanner.log.LogScanner;
import org.apache.fluss.client.table.scanner.log.LogScannerImpl;
import org.apache.fluss.client.table.scanner.log.ScanRecords;
import org.apache.fluss.client.table.writer.AppendWriter;
import org.apache.fluss.config.ConfigOptions;
import org.apache.fluss.config.Configuration;
import org.apache.fluss.config.MemorySize;
import org.apache.fluss.metadata.PartitionInfo;
import org.apache.fluss.metadata.PartitionSpec;
import org.apache.fluss.metadata.Schema;
import org.apache.fluss.metadata.SchemaInfo;
import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.metadata.TableDescriptor;
import org.apache.fluss.metadata.TablePath;
import org.apache.fluss.record.LogRecord;
import org.apache.fluss.record.LogRecordBatch;
import org.apache.fluss.record.LogRecordReadContext;
import org.apache.fluss.record.TestingSchemaGetter;
import org.apache.fluss.row.InternalRow;
import org.apache.fluss.server.log.ColumnGroupLog;
import org.apache.fluss.server.log.LogSegment;
import org.apache.fluss.server.log.LogTablet;
import org.apache.fluss.server.replica.ReplicaManager;
import org.apache.fluss.shaded.arrow.org.apache.arrow.memory.ChunkedAllocationManager;
import org.apache.fluss.types.DataTypes;
import org.apache.fluss.utils.CloseableIterator;

import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;

import static org.apache.fluss.testutils.DataTestUtils.row;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * End-to-end tests of the reader side of FIP-45 when the batches of the base log and of the column
 * groups do not line up: the reader keeps the rest of a batch it could not emit, of whichever
 * stream reaches further, and every batch of every stream is sent to it once.
 */
class ColumnGroupHeldRowsITCase extends ClientToServerITCaseBase {

    private static final String GEO = "geo_group";
    private static final String RISK = "risk_group";

    /** Base rows (id, payload) and one narrow column group. */
    private static final Schema SCHEMA =
            Schema.newBuilder()
                    .column("id", DataTypes.INT())
                    .column("payload", DataTypes.STRING())
                    .column("geo", DataTypes.STRING())
                    .columnGroup(GEO)
                    .build();

    @Test
    void testLargeShadowBatchesAgainstSmallBaseFetches() throws Exception {
        TablePath tablePath = TablePath.of("test_db_cg_held", "large_shadow_batches");
        createTable(tablePath, descriptor(SCHEMA, 1), false);
        // 100,000 base rows of about 110 bytes, written in batches of 500 rows; the column
        // group in two batches of 50,000 rows. With 64 KB per fetch a response carries about
        // one base batch: the reader needs some 200 fetches, and a group batch outlasts about
        // a hundred of them.
        int total = 100_000;
        int groupBatchRows = 50_000;
        Configuration scanConf = new Configuration(clientConf);
        scanConf.set(
                ConfigOptions.CLIENT_SCANNER_LOG_FETCH_MAX_BYTES_FOR_BUCKET,
                MemorySize.parse("64kb"));
        // The column-group writer seals a batch at client.writer.batch-size (256 KB in the test
        // client configuration, some 21,000 of these rows): raised, for the column-group rows
        // only, so that one call of 50,000 rows is one shadow batch.
        Configuration writeConf = new Configuration(clientConf);
        writeConf.set(ConfigOptions.CLIENT_WRITER_BATCH_SIZE, MemorySize.parse("8mb"));
        // the writer buffer has to hold two batches
        writeConf.set(ConfigOptions.CLIENT_WRITER_BUFFER_MEMORY_SIZE, MemorySize.parse("32mb"));
        try (Connection scanConn = ConnectionFactory.createConnection(scanConf);
                Connection groupConn = ConnectionFactory.createConnection(writeConf);
                Table writeTable = conn.getTable(tablePath);
                Table groupTable = groupConn.getTable(tablePath);
                Table table = scanConn.getTable(tablePath)) {
            TableBucket bucket = new TableBucket(table.getTableInfo().getTableId(), 0);
            AppendWriter writer = writeTable.newAppend().createWriter();
            for (int i = 0; i < total; i++) {
                writer.append(row(i, payload(i, 100), null));
                if (i % 500 == 499) {
                    writer.flush();
                }
            }
            writer.flush();
            AppendWriter groupWriter = groupTable.newAppend().createWriter();
            for (int i = 0; i < total; i += groupBatchRows) {
                groupWriter.appendColumns(GEO, bucket, i, geoRows(i, i + groupBatchRows)).get();
            }
            long largestGroupBatch = largestBatch(bucket, GEO, total);
            // what the reader really holds: decoded batches, at most one of each stream
            long decodedBound = largestDecodedBatches(table, bucket, GEO, total);

            try (LogScanner scanner = table.newScan().createLogScanner()) {
                scanner.subscribe(0, 0L);
                long position = 0;
                long deadline = System.currentTimeMillis() + 180_000;
                long maxAllocated = 0;
                while (position < total && System.currentTimeMillis() < deadline) {
                    for (ScanRecord record : scanner.poll(Duration.ofMillis(200))) {
                        // every row, by value, in order
                        assertRow(record, position++, 100);
                    }
                    // at every point of the scan (some 200 fetches, two group batches): the
                    // read contexts of the bucket never hold more than one decoded batch of
                    // the base log and one of the group
                    long allocated = stats(scanner).bucketContextAllocatedBytes();
                    assertThat(allocated).isLessThanOrEqualTo(decodedBound);
                    maxAllocated = Math.max(maxAllocated, allocated);
                }
                // the decoded batches the reader keeps open are what it holds in memory
                assertThat(maxAllocated).isGreaterThan(0);
                System.out.println(
                        "ColumnGroupHeldRowsITCase: largest group batch "
                                + largestGroupBatch
                                + " bytes on the wire; max bytes allocated by the read contexts"
                                + " of the bucket, sampled after polls: "
                                + maxAllocated
                                + "; one decoded batch of each stream: "
                                + decodedBound);
                assertThat(position).isEqualTo(total);
                assertThat(poll(scanner, 1, Duration.ofSeconds(1))).isEmpty();

                ColumnGroupReadStats stats = stats(scanner);
                // every batch of either stream was sent once: not a single row twice
                assertThat(stats.baseRowsReceived()).isEqualTo(total);
                assertThat(stats.columnGroupRowsReceived()).isEqualTo(total);
                // The reader held group rows between fetches, and never more than one group
                // batch (base batches end where group batches end here, so no base rows are
                // ever left over): the memory bound of one batch per stream and bucket.
                // The open group batch stays decoded and none of its wire bytes are kept; wire
                // bytes are only kept of batches that were not opened yet.
                assertThat(stats.maxRetainedRowsPerBucket()).isBetween(1L, groupBatchRows - 1L);
                assertThat(stats.maxRetainedBytesPerBucket())
                        .isLessThanOrEqualTo(largestGroupBatch);
                assertThat(stats.retainedRows()).isEqualTo(0);
                assertThat(stats.retainedBytes()).isEqualTo(0);
            }

            // a seek drops the group rows held; the rows from the new position are right
            try (LogScanner scanner = table.newScan().createLogScanner()) {
                scanner.subscribe(0, 0L);
                long position = 0;
                while (position < 20_000) {
                    for (ScanRecord record : scanner.poll(Duration.ofMillis(200))) {
                        assertRow(record, position++, 100);
                    }
                }
                // in the middle of the first group batch, of which it holds the rest
                assertThat(position).isLessThan(groupBatchRows - 10_000);
                assertThat(stats(scanner).maxRetainedRowsPerBucket()).isGreaterThan(0);
                long receivedBeforeSeek = stats(scanner).columnGroupRowsReceived();
                assertThat(receivedBeforeSeek).isEqualTo(groupBatchRows);

                // into the same group batch, behind the position: with the held rows kept
                // the reader would stitch the wrong rows or wait for ever
                long target = position + 7_777;
                scanner.subscribe(0, target);
                assertThat(stats(scanner).retainedRows()).isEqualTo(0);
                assertThat(stats(scanner).retainedBytes()).isEqualTo(0);
                position = target;
                while (position < total) {
                    for (ScanRecord record : scanner.poll(Duration.ofMillis(200))) {
                        assertRow(record, position++, 100);
                    }
                }
                // the group batch it was in was sent again, once, and then the second one
                assertThat(stats(scanner).columnGroupRowsReceived())
                        .isEqualTo(receivedBeforeSeek + total);

                // backwards, to the very beginning
                scanner.subscribe(0, 0L);
                position = 0;
                while (position < 1_000) {
                    for (ScanRecord record : scanner.poll(Duration.ofMillis(200))) {
                        assertRow(record, position++, 100);
                    }
                }
            }
        }
    }

    @Test
    void testOneWideAndOneNarrowGroup() throws Exception {
        TablePath tablePath = TablePath.of("test_db_cg_held", "wide_and_narrow_group");
        Schema schema =
                Schema.newBuilder()
                        .column("id", DataTypes.INT())
                        .column("payload", DataTypes.STRING())
                        .column("geo", DataTypes.STRING())
                        .columnGroup(GEO)
                        .column("score", DataTypes.DOUBLE())
                        .columnGroup(RISK)
                        .build();
        createTable(tablePath, descriptor(schema, 1), false);
        // Narrow base rows in batches of 700, a wide group (2 KB a row) in batches of 25 and a
        // narrow group in batches of 1,300: with 128 KB per fetch the reader holds the rest of
        // a base batch and the rest of a batch of the narrow group at the same time.
        int total = 5_200;
        Configuration scanConf = new Configuration(clientConf);
        scanConf.set(
                ConfigOptions.CLIENT_SCANNER_LOG_FETCH_MAX_BYTES_FOR_BUCKET,
                MemorySize.parse("128kb"));
        try (Connection scanConn = ConnectionFactory.createConnection(scanConf);
                Table writeTable = conn.getTable(tablePath);
                Table table = scanConn.getTable(tablePath)) {
            TableBucket bucket = new TableBucket(table.getTableInfo().getTableId(), 0);
            AppendWriter writer = writeTable.newAppend().createWriter();
            for (int i = 0; i < total; i++) {
                writer.append(row(i, payload(i, 10), null, null));
                if (i % 700 == 699) {
                    writer.flush();
                }
            }
            writer.flush();
            for (int i = 0; i < total; i += 1_300) {
                List<InternalRow> rows = new ArrayList<>();
                for (int j = i; j < i + 1_300; j++) {
                    rows.add(row(j * 0.5d));
                }
                writer.appendColumns(RISK, bucket, i, rows).get();
            }
            // the wide group lags: 3,000 rows for now
            int enriched = 3_000;
            for (int i = 0; i < enriched; i += 25) {
                writer.appendColumns(GEO, bucket, i, wideRows(i, i + 25)).get();
            }

            // all columns, in an order that is not the one of the schema
            try (LogScanner scanner = createLogScanner(table, new int[] {3, 0, 2, 1})) {
                scanner.subscribe(0, 0L);
                List<ScanRecord> records = poll(scanner, enriched, Duration.ofSeconds(120));
                assertTwoGroupRows(records, 0, enriched);
                assertThat(poll(scanner, 1, Duration.ofSeconds(1))).isEmpty();
                // waiting at the watermark of the wide group it holds rows of the other two
                // streams
                assertThat(stats(scanner).retainedRows()).isGreaterThan(0);

                for (int i = enriched; i < total; i += 25) {
                    writer.appendColumns(GEO, bucket, i, wideRows(i, i + 25)).get();
                }
                records = poll(scanner, total - enriched, Duration.ofSeconds(120));
                assertTwoGroupRows(records, enriched, total);

                ColumnGroupReadStats stats = stats(scanner);
                assertThat(stats.baseRowsReceived()).isEqualTo(total);
                // both groups: every row once
                assertThat(stats.columnGroupRowsReceived()).isEqualTo(2L * total);
                assertThat(stats.retainedRows()).isEqualTo(0);
                assertThat(stats.retainedBytes()).isEqualTo(0);
                assertThat(stats.maxRetainedBytesPerBucket())
                        .isLessThanOrEqualTo(
                                largestBatch(bucket, RISK, total)
                                        + largestBatch(bucket, GEO, total)
                                        + largestBaseBatch(bucket));
            }

            // only the narrow group, and only the wide one, from the middle of their batches
            try (LogScanner scanner = createLogScanner(table, new int[] {0, 3})) {
                scanner.subscribe(0, 1_234L);
                List<ScanRecord> records = poll(scanner, total - 1_234, Duration.ofSeconds(60));
                assertThat(records).hasSize(total - 1_234);
                for (int i = 0; i < records.size(); i++) {
                    assertThat(records.get(i).logOffset()).isEqualTo(1_234 + i);
                    assertThat(records.get(i).getRow().getInt(0)).isEqualTo(1_234 + i);
                    assertThat(records.get(i).getRow().getDouble(1)).isEqualTo((1_234 + i) * 0.5d);
                }
            }
            try (LogScanner scanner = createLogScanner(table, new int[] {2, 0})) {
                scanner.subscribe(0, 4_321L);
                List<ScanRecord> records = poll(scanner, total - 4_321, Duration.ofSeconds(60));
                assertThat(records).hasSize(total - 4_321);
                for (int i = 0; i < records.size(); i++) {
                    assertThat(records.get(i).logOffset()).isEqualTo(4_321 + i);
                    assertThat(records.get(i).getRow().getString(0).toString())
                            .isEqualTo(payload(4_321 + i, 2048));
                    assertThat(records.get(i).getRow().getInt(1)).isEqualTo(4_321 + i);
                }
                assertThat(stats(scanner).columnGroupRowsReceived())
                        .isLessThanOrEqualTo(total - 4_300);
            }
        }
    }

    @Test
    void testBucketsOfAPartitionedTableKeepTheirOwnRows() throws Exception {
        TablePath tablePath = TablePath.of("test_db_cg_held", "partitioned_held");
        Schema schema =
                Schema.newBuilder()
                        .column("id", DataTypes.INT())
                        .column("payload", DataTypes.STRING())
                        .column("pt", DataTypes.STRING())
                        .column("geo", DataTypes.STRING())
                        .columnGroup(GEO)
                        .build();
        createTable(
                tablePath,
                TableDescriptor.builder()
                        .schema(schema)
                        .partitionedBy("pt")
                        .distributedBy(1)
                        .property(ConfigOptions.TABLE_REPLICATION_FACTOR.key(), "1")
                        .build(),
                false);
        List<String> partitions = Arrays.asList("a", "b", "c");
        for (String partition : partitions) {
            admin.createPartition(
                            tablePath,
                            new PartitionSpec(Collections.singletonMap("pt", partition)),
                            false)
                    .get();
        }
        Map<String, Long> partitionIds = new HashMap<>();
        for (PartitionInfo partitionInfo : admin.listPartitionInfos(tablePath).get()) {
            partitionIds.put(partitionInfo.getPartitionName(), partitionInfo.getPartitionId());
        }

        // In every partition wide base rows (1 KB) and the column group in batches of 4,000
        // rows: the reader holds an open, partly read group batch for each of the three buckets
        // at the same time, and the fetches of the buckets interleave.
        int perPartition = 8_000;
        Configuration scanConf = new Configuration(clientConf);
        scanConf.set(
                ConfigOptions.CLIENT_SCANNER_LOG_FETCH_MAX_BYTES_FOR_BUCKET,
                MemorySize.parse("64kb"));
        try (Connection scanConn = ConnectionFactory.createConnection(scanConf);
                Table writeTable = conn.getTable(tablePath);
                Table table = scanConn.getTable(tablePath)) {
            long tableId = table.getTableInfo().getTableId();
            AppendWriter writer = writeTable.newAppend().createWriter();
            for (int i = 0; i < perPartition; i++) {
                for (int p = 0; p < partitions.size(); p++) {
                    writer.append(
                            row(i, payload(p * 1_000_000 + i, 1024), partitions.get(p), null));
                }
                if (i % 50 == 49) {
                    writer.flush();
                }
            }
            writer.flush();
            Map<TableBucket, Integer> partitionOf = new HashMap<>();
            long largestGroupBatch = 0;
            for (int p = 0; p < partitions.size(); p++) {
                TableBucket bucket =
                        new TableBucket(tableId, partitionIds.get(partitions.get(p)), 0);
                partitionOf.put(bucket, p);
                for (int i = 0; i < perPartition; i += 4_000) {
                    List<InternalRow> rows = new ArrayList<>();
                    for (int j = i; j < i + 4_000; j++) {
                        rows.add(row("geo-" + partitions.get(p) + j));
                    }
                    writer.appendColumns(GEO, bucket, i, rows).get();
                }
                largestGroupBatch =
                        Math.max(largestGroupBatch, largestBatch(bucket, GEO, perPartition));
            }

            try (LogScanner scanner = createLogScanner(table, new int[] {3, 0, 1})) {
                for (String partition : partitions) {
                    scanner.subscribe(partitionIds.get(partition), 0, 0L);
                }
                Map<TableBucket, Integer> positions = new HashMap<>();
                long deadline = System.currentTimeMillis() + 180_000;
                int count = 0;
                while (count < 3 * perPartition && System.currentTimeMillis() < deadline) {
                    ScanRecords polled = scanner.poll(Duration.ofMillis(200));
                    for (TableBucket polledBucket : polled.buckets()) {
                        int p = partitionOf.get(polledBucket);
                        for (ScanRecord record : polled.records(polledBucket)) {
                            int position = positions.merge(polledBucket, 1, Integer::sum) - 1;
                            assertThat(record.logOffset()).isEqualTo(position);
                            assertThat(record.getRow().getString(0).toString())
                                    .isEqualTo("geo-" + partitions.get(p) + position);
                            assertThat(record.getRow().getInt(1)).isEqualTo(position);
                            assertThat(record.getRow().getString(2).toString())
                                    .isEqualTo(payload(p * 1_000_000 + position, 1024));
                            count++;
                        }
                    }
                }
                assertThat(count).isEqualTo(3 * perPartition);
                ColumnGroupReadStats stats = stats(scanner);
                assertThat(stats.baseRowsReceived()).isEqualTo(3L * perPartition);
                assertThat(stats.columnGroupRowsReceived()).isEqualTo(3L * perPartition);
                // group rows were held between fetches, never more than one batch for a bucket
                assertThat(stats.maxRetainedRowsPerBucket()).isGreaterThan(0);
                assertThat(stats.maxRetainedBytesPerBucket())
                        .isLessThanOrEqualTo(largestGroupBatch);
                assertThat(stats.openBucketContexts()).isEqualTo(3);

                // The read contexts of a bucket are closed once it is unsubscribed (with the
                // next fetch that is prepared).
                scanner.unsubscribe(partitionIds.get("b"), 0);
                scanner.poll(Duration.ofMillis(300));
                scanner.poll(Duration.ofMillis(300));
                assertThat(stats(scanner).openBucketContexts()).isEqualTo(2);
                // and a bucket that is subscribed again reads on with new ones
                scanner.subscribe(partitionIds.get("b"), 0, 7_990L);
                List<ScanRecord> records = poll(scanner, 10, Duration.ofSeconds(60));
                assertThat(records).hasSize(10);
                for (int i = 0; i < 10; i++) {
                    assertThat(records.get(i).logOffset()).isEqualTo(7_990 + i);
                    assertThat(records.get(i).getRow().getString(0).toString())
                            .isEqualTo("geo-b" + (7_990 + i));
                }
                assertThat(stats(scanner).openBucketContexts()).isEqualTo(3);
            }
        }
    }

    // ------------------------------------------------------------------------------------------

    private static TableDescriptor descriptor(Schema schema, int buckets) {
        return TableDescriptor.builder()
                .schema(schema)
                .distributedBy(buckets)
                .property(ConfigOptions.TABLE_REPLICATION_FACTOR.key(), "1")
                .build();
    }

    private static ColumnGroupReadStats stats(LogScanner scanner) {
        return ((LogScannerImpl) scanner).columnGroupReadStats();
    }

    /** A value of {@code width} characters that starts with the offset and does not compress. */
    private static String payload(int offset, int width) {
        Random random = new Random(offset);
        StringBuilder builder = new StringBuilder(width);
        builder.append(offset).append(':');
        while (builder.length() < width) {
            builder.append((char) ('a' + random.nextInt(26)));
        }
        return builder.toString();
    }

    private static List<InternalRow> geoRows(int from, int toExclusive) {
        List<InternalRow> rows = new ArrayList<>();
        for (int i = from; i < toExclusive; i++) {
            rows.add(row("geo" + i));
        }
        return rows;
    }

    private static List<InternalRow> wideRows(int from, int toExclusive) {
        List<InternalRow> rows = new ArrayList<>();
        for (int i = from; i < toExclusive; i++) {
            rows.add(row(payload(i, 2048)));
        }
        return rows;
    }

    /** A row of the table of {@link #SCHEMA} read with all columns. */
    private static void assertRow(ScanRecord record, long offset, int payloadWidth) {
        assertThat(record.logOffset()).isEqualTo(offset);
        assertThat(record.getRow().getInt(0)).isEqualTo((int) offset);
        assertThat(record.getRow().getString(1).toString())
                .isEqualTo(payload((int) offset, payloadWidth));
        assertThat(record.getRow().getString(2).toString()).isEqualTo("geo" + offset);
    }

    /** Rows projected as (score, id, geo, payload). */
    private static void assertTwoGroupRows(List<ScanRecord> records, int from, int toExclusive) {
        assertThat(records).hasSize(toExclusive - from);
        for (int i = from; i < toExclusive; i++) {
            ScanRecord record = records.get(i - from);
            assertThat(record.logOffset()).isEqualTo(i);
            assertThat(record.getRow().getDouble(0)).isEqualTo(i * 0.5d);
            assertThat(record.getRow().getInt(1)).isEqualTo(i);
            assertThat(record.getRow().getString(2).toString()).isEqualTo(payload(i, 2048));
            assertThat(record.getRow().getString(3).toString()).isEqualTo(payload(i, 10));
        }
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

    /** The size in bytes of the largest batch of a column group, as stored by the leader. */
    private static long largestBatch(TableBucket bucket, String group, int rows) throws Exception {
        ColumnGroupLog groupLog =
                leaderReplicaManager(bucket)
                        .getReplicaOrException(bucket)
                        .getLogTablet()
                        .getColumnGroupLog(group);
        long largest = 0;
        for (LogRecordBatch batch :
                groupLog.readRange(0, rows - 1, Integer.MAX_VALUE).getRecords().batches()) {
            largest = Math.max(largest, batch.sizeInBytes());
        }
        assertThat(largest).isGreaterThan(0);
        return largest;
    }

    /**
     * The bytes a read context allocates for the largest decoded batch of the base log plus those
     * for the largest decoded batch of a column group, measured by opening every batch the leader
     * stores, one at a time.
     */
    private static long largestDecodedBatches(
            Table table, TableBucket bucket, String group, int rows) throws Exception {
        Schema schema = table.getTableInfo().getSchema();
        TestingSchemaGetter schemaGetter = new TestingSchemaGetter(new SchemaInfo(schema, 1));
        ChunkedAllocationManager.ChunkedFactory allocation =
                new ChunkedAllocationManager.ChunkedFactory();
        ColumnGroupReadPlan plan = ColumnGroupReadPlan.of(schema, null);
        LogTablet logTablet =
                leaderReplicaManager(bucket).getReplicaOrException(bucket).getLogTablet();
        long largestBase = 0;
        try (LogRecordReadContext context =
                plan.createBaseContext(
                        table.getTableInfo(),
                        false,
                        LogRecordReadContext.SchemaResolution.DYNAMIC,
                        schemaGetter,
                        allocation)) {
            for (LogSegment segment : logTablet.logSegments()) {
                for (LogRecordBatch batch : segment.getFileLogRecords().batches()) {
                    largestBase = Math.max(largestBase, decodedBytes(batch, context));
                }
            }
        }
        long largestGroup = 0;
        Map<String, LogRecordReadContext> contexts =
                plan.createGroupContexts(table.getTableInfo(), schemaGetter, allocation);
        try {
            for (LogRecordBatch batch :
                    logTablet
                            .getColumnGroupLog(group)
                            .readRange(0, rows - 1, Integer.MAX_VALUE)
                            .getRecords()
                            .batches()) {
                largestGroup = Math.max(largestGroup, decodedBytes(batch, contexts.get(group)));
            }
        } finally {
            contexts.values().forEach(LogRecordReadContext::close);
        }
        assertThat(largestBase).isGreaterThan(0);
        assertThat(largestGroup).isGreaterThan(0);
        return largestBase + largestGroup;
    }

    private static long decodedBytes(LogRecordBatch batch, LogRecordReadContext context) {
        try (CloseableIterator<LogRecord> records = batch.records(context)) {
            assertThat(records.hasNext()).isTrue();
            return context.getBufferAllocator().getAllocatedMemory();
        }
    }

    /** The size in bytes of the largest base batch of a bucket, as stored by the leader. */
    private static long largestBaseBatch(TableBucket bucket) throws Exception {
        long largest = 0;
        for (org.apache.fluss.server.log.LogSegment segment :
                leaderReplicaManager(bucket)
                        .getReplicaOrException(bucket)
                        .getLogTablet()
                        .logSegments()) {
            for (LogRecordBatch batch : segment.getFileLogRecords().batches()) {
                largest = Math.max(largest, batch.sizeInBytes());
            }
        }
        assertThat(largest).isGreaterThan(0);
        return largest;
    }

    private static ReplicaManager leaderReplicaManager(TableBucket bucket) {
        int leader = FLUSS_CLUSTER_EXTENSION.waitAndGetLeader(bucket);
        return FLUSS_CLUSTER_EXTENSION.getTabletServerById(leader).getReplicaManager();
    }
}
