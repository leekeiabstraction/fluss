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

package org.apache.fluss.client.table;

import org.apache.fluss.client.FlussConnection;
import org.apache.fluss.client.admin.ClientToServerITCaseBase;
import org.apache.fluss.client.admin.OffsetSpec;
import org.apache.fluss.client.metadata.MetadataUpdater;
import org.apache.fluss.client.table.scanner.ScanRecord;
import org.apache.fluss.client.table.scanner.log.LogScanner;
import org.apache.fluss.client.table.scanner.log.ScanRecords;
import org.apache.fluss.client.table.writer.AppendWriter;
import org.apache.fluss.client.write.ColumnGroupWriter;
import org.apache.fluss.cluster.Cluster;
import org.apache.fluss.cluster.ServerNode;
import org.apache.fluss.config.Configuration;
import org.apache.fluss.exception.InvalidBucketRoutingException;
import org.apache.fluss.metadata.PartitionInfo;
import org.apache.fluss.metadata.Schema;
import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.metadata.TableChange;
import org.apache.fluss.metadata.TableDescriptor;
import org.apache.fluss.metadata.TableOrPartition;
import org.apache.fluss.metadata.TablePath;
import org.apache.fluss.row.InternalRow;
import org.apache.fluss.rpc.gateway.TabletServerGateway;
import org.apache.fluss.rpc.messages.ListOffsetsRequest;
import org.apache.fluss.rpc.messages.ListOffsetsResponse;
import org.apache.fluss.rpc.messages.PbProduceLogColumnsReqForBucket;
import org.apache.fluss.rpc.messages.PbProduceLogColumnsRespForBucket;
import org.apache.fluss.rpc.messages.ProduceLogColumnsRequest;
import org.apache.fluss.rpc.protocol.Errors;
import org.apache.fluss.testutils.TestTableNames;
import org.apache.fluss.types.DataTypes;

import org.junit.jupiter.api.Test;

import javax.annotation.Nullable;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.apache.fluss.testutils.DataTestUtils.row;
import static org.apache.fluss.testutils.common.CommonTestUtils.retry;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * FIP-45 column groups on a table whose bucket count was changed: a partition keeps the count it
 * was created with, so a column-group append names a bucket of that partition's layout and carries
 * the count of that layout, which the leader checks like the count of a base append.
 */
class ColumnGroupRescaleITCase extends ClientToServerITCaseBase {

    private static final int OLD_BUCKET_NUM = 2;
    private static final int NEW_BUCKET_NUM = 4;
    private static final int ROWS_PER_PARTITION = 60;
    private static final String GROUP = "geo_group";

    private static final Schema SCHEMA =
            Schema.newBuilder()
                    .column("id", DataTypes.INT())
                    .column("name", DataTypes.STRING())
                    .column("pt", DataTypes.STRING())
                    .column("geo", DataTypes.STRING())
                    .columnGroup(GROUP)
                    .build();

    private final TestTableNames tableNames = new TestTableNames();

    @Test
    void testAppendColumnsAndStitchedReadsOnPartitionsOfEitherBucketCount() throws Exception {
        TablePath tablePath = tableNames.tablePath("test_db_cg_rescale", "append_and_read");
        List<PartitionInfo> partitions = createRescaledTable(tablePath);

        try (Table table = conn.getTable(tablePath)) {
            AppendWriter writer = table.newAppend().createWriter();
            for (PartitionInfo partition : partitions) {
                for (int i = 0; i < ROWS_PER_PARTITION; i++) {
                    writer.append(row(i, "name" + i, partition.getPartitionName(), null));
                }
            }
            writer.flush();

            // the base rows of every bucket, in offset order
            int total = partitions.size() * ROWS_PER_PARTITION;
            Map<TableBucket, List<Integer>> idsByBucket = new HashMap<>();
            try (LogScanner scanner = createLogScanner(table, new int[] {0})) {
                subscribeAllBuckets(scanner, partitions);
                for (Map.Entry<TableBucket, List<ScanRecord>> entry :
                        pollByBucket(scanner, total).entrySet()) {
                    List<Integer> ids = new ArrayList<>();
                    for (ScanRecord record : entry.getValue()) {
                        assertThat(record.logOffset()).isEqualTo(ids.size());
                        ids.add(record.getRow().getInt(0));
                    }
                    idsByBucket.put(entry.getKey(), ids);
                }
            }
            // the rows of the partition created after the change are spread over its own layout
            for (PartitionInfo partition : partitions) {
                int bucketsWithRows = 0;
                int rows = 0;
                for (Map.Entry<TableBucket, List<Integer>> entry : idsByBucket.entrySet()) {
                    TableBucket bucket = entry.getKey();
                    if (partition.getPartitionId() == bucket.getPartitionId()) {
                        assertThat(bucket.getBucket()).isLessThan(partition.getBucketCount());
                        bucketsWithRows++;
                        rows += entry.getValue().size();
                    }
                }
                assertThat(rows).isEqualTo(ROWS_PER_PARTITION);
                assertThat(bucketsWithRows).isEqualTo(partition.getBucketCount());
            }

            // enrich every bucket of every partition: the bucket is the caller's, the count of
            // its layout is filled in by the writer (a request without one is rejected, see below)
            for (Map.Entry<TableBucket, List<Integer>> entry : idsByBucket.entrySet()) {
                List<InternalRow> geo = new ArrayList<>();
                for (int id : entry.getValue()) {
                    geo.add(row(geo(entry.getKey(), id)));
                }
                assertThat(
                                writer.appendColumns(GROUP, entry.getKey(), 0L, geo)
                                        .get(30, TimeUnit.SECONDS)
                                        .getLogEndOffset())
                        .isEqualTo(geo.size());
            }

            // and every row comes back with the group row of its own bucket and offset
            try (LogScanner scanner = createLogScanner(table, new int[] {3, 0})) {
                subscribeAllBuckets(scanner, partitions);
                Map<TableBucket, List<ScanRecord>> stitched = pollByBucket(scanner, total);
                assertThat(stitched.keySet()).isEqualTo(idsByBucket.keySet());
                for (Map.Entry<TableBucket, List<ScanRecord>> entry : stitched.entrySet()) {
                    List<Integer> ids = idsByBucket.get(entry.getKey());
                    assertThat(entry.getValue()).hasSameSizeAs(ids);
                    for (int i = 0; i < ids.size(); i++) {
                        ScanRecord record = entry.getValue().get(i);
                        assertThat(record.logOffset()).isEqualTo(i);
                        assertThat(record.getRow().getInt(1)).isEqualTo(ids.get(i));
                        assertThat(record.getRow().getString(0).toString())
                                .isEqualTo(geo(entry.getKey(), ids.get(i)));
                    }
                }
            }
        }
    }

    @Test
    void testRequestWithWrongOrMissingBucketCountIsRejected() throws Exception {
        TablePath tablePath = tableNames.tablePath("test_db_cg_rescale", "rejected");
        List<PartitionInfo> partitions = createRescaledTable(tablePath);
        long tableId = admin.getTableInfo(tablePath).get().getTableId();

        for (PartitionInfo partition : partitions) {
            TableBucket bucket = new TableBucket(tableId, partition.getPartitionId(), 0);
            int otherCount =
                    partition.getBucketCount() == OLD_BUCKET_NUM ? NEW_BUCKET_NUM : OLD_BUCKET_NUM;
            // the count of the other layout: the bucket id may mean another bucket there
            assertThat(produceLogColumns(bucket, otherCount).getErrorCode())
                    .isEqualTo(Errors.INVALID_BUCKET_ROUTING.code());
            // no count at all, on a table whose bucket count was changed. The tablet servers
            // learn of the change through a metadata update, hence the retry.
            retry(
                    Duration.ofSeconds(30),
                    () ->
                            assertThat(produceLogColumns(bucket, null).getErrorCode())
                                    .isEqualTo(Errors.INVALID_BUCKET_ROUTING.code()));
            // the right count passes the check: the request then fails on its (empty) records
            // or is applied, but not on its routing
            PbProduceLogColumnsRespForBucket accepted;
            try {
                accepted = produceLogColumns(bucket, partition.getBucketCount());
            } catch (Exception e) {
                assertThat(e.toString()).doesNotContain("Invalid bucket routing");
                continue;
            }
            assertThat(accepted.hasErrorCode() ? accepted.getErrorCode() : Errors.NONE.code())
                    .isNotEqualTo(Errors.INVALID_BUCKET_ROUTING.code());
        }
    }

    @Test
    void testWriterRefreshesAStaleBucketCountAndSendsTheRequestOnceMore() throws Exception {
        TablePath tablePath = tableNames.tablePath("test_db_cg_rescale", "stale_count");
        List<PartitionInfo> partitions = createRescaledTable(tablePath);

        try (Table table = conn.getTable(tablePath)) {
            Map.Entry<TableBucket, List<ScanRecord>> bucketRows = writeBaseRows(table, partitions);
            TableBucket bucket = bucketRows.getKey();
            List<InternalRow> geo = geoRows(bucket, bucketRows.getValue());

            AtomicInteger refreshes = new AtomicInteger();
            MetadataUpdater real = ((FlussConnection) conn).getMetadataUpdater();
            MetadataUpdater stale =
                    new StaleBucketCountMetadataUpdater(real, bucket, refreshes, true);
            try (ColumnGroupWriter writer =
                    new ColumnGroupWriter(tablePath, table.getTableInfo(), stale, clientConf, -1)) {
                // the first request carries the wrong count and is rejected; the writer fetches
                // the metadata again and the same request is then applied
                assertThat(
                                writer.appendColumns(GROUP, bucket, 0L, geo)
                                        .get(30, TimeUnit.SECONDS)
                                        .getLogEndOffset())
                        .isEqualTo(geo.size());
                assertThat(refreshes).hasValue(1);
            }
        }
    }

    @Test
    void testWriterFailsWhenTheBucketCountIsRejectedAgain() throws Exception {
        TablePath tablePath = tableNames.tablePath("test_db_cg_rescale", "rejected_twice");
        List<PartitionInfo> partitions = createRescaledTable(tablePath);

        try (Table table = conn.getTable(tablePath)) {
            Map.Entry<TableBucket, List<ScanRecord>> bucketRows = writeBaseRows(table, partitions);
            TableBucket bucket = bucketRows.getKey();
            List<InternalRow> geo = geoRows(bucket, bucketRows.getValue());

            AtomicInteger refreshes = new AtomicInteger();
            MetadataUpdater real = ((FlussConnection) conn).getMetadataUpdater();
            // a refresh that does not correct the count
            MetadataUpdater stale =
                    new StaleBucketCountMetadataUpdater(real, bucket, refreshes, false);
            try (ColumnGroupWriter writer =
                    new ColumnGroupWriter(tablePath, table.getTableInfo(), stale, clientConf, -1)) {
                assertThatThrownBy(
                                () ->
                                        writer.appendColumns(GROUP, bucket, 0L, geo)
                                                .get(30, TimeUnit.SECONDS))
                        .hasRootCauseInstanceOf(InvalidBucketRoutingException.class);
                // sent once more, not again and again
                assertThat(refreshes).hasValue(1);
            }

            // neither rejected request applied anything: the group still starts at offset 0
            assertThat(
                            table.newAppend()
                                    .createWriter()
                                    .appendColumns(GROUP, bucket, 0L, geo)
                                    .get(30, TimeUnit.SECONDS)
                                    .getLogEndOffset())
                    .isEqualTo(geo.size());
        }
    }

    /**
     * Client metadata with the bucket count of the other layout for the table or partition of one
     * bucket, as a client would have it that missed a change. Everything else is the metadata of
     * {@code real}.
     */
    private static final class StaleBucketCountMetadataUpdater extends MetadataUpdater {
        private final MetadataUpdater real;
        private final AtomicInteger refreshes;
        private final boolean refreshCorrects;

        StaleBucketCountMetadataUpdater(
                MetadataUpdater real,
                TableBucket bucket,
                AtomicInteger refreshes,
                boolean refreshCorrects) {
            super(null, new Configuration(), withOtherBucketCount(real.getCluster(), bucket));
            this.real = real;
            this.refreshes = refreshes;
            this.refreshCorrects = refreshCorrects;
        }

        @Override
        public void updateTableOrPartitionMetadata(
                TablePath tablePath, @Nullable Long partitionId) {
            refreshes.incrementAndGet();
            if (refreshCorrects) {
                real.updateTableOrPartitionMetadata(tablePath, partitionId);
                cluster = real.getCluster();
            }
        }

        @Override
        public TabletServerGateway newTabletServerClientForNode(ServerNode serverNode) {
            return real.newTabletServerClientForNode(serverNode);
        }

        private static Cluster withOtherBucketCount(Cluster cluster, TableBucket bucket) {
            TableOrPartition tableOrPartition =
                    TableOrPartition.of(bucket.getTableId(), bucket.getPartitionId());
            Map<TableOrPartition, Integer> counts =
                    new HashMap<>(cluster.getBucketCountByTableOrPartition());
            int count = cluster.getBucketCountOrElseThrow(tableOrPartition);
            counts.put(tableOrPartition, count == OLD_BUCKET_NUM ? NEW_BUCKET_NUM : OLD_BUCKET_NUM);
            return new Cluster(
                    cluster.getAliveTabletServers(),
                    cluster.getCoordinatorServer(),
                    cluster.getBucketLocationsByPath(),
                    cluster.getTableIdByPath(),
                    cluster.getPartitionIdByPath(),
                    counts,
                    cluster.getBucketCountEpochByTableId(),
                    cluster.getIndexMetadataById(),
                    cluster.getIndexBucketLocationsById());
        }
    }

    /** Appends base rows to every partition and returns one bucket with its rows. */
    private Map.Entry<TableBucket, List<ScanRecord>> writeBaseRows(
            Table table, List<PartitionInfo> partitions) throws Exception {
        AppendWriter writer = table.newAppend().createWriter();
        for (PartitionInfo partition : partitions) {
            for (int i = 0; i < ROWS_PER_PARTITION; i++) {
                writer.append(row(i, "name" + i, partition.getPartitionName(), null));
            }
        }
        writer.flush();
        try (LogScanner scanner = createLogScanner(table, new int[] {0})) {
            subscribeAllBuckets(scanner, partitions);
            return pollByBucket(scanner, partitions.size() * ROWS_PER_PARTITION)
                    .entrySet()
                    .iterator()
                    .next();
        }
    }

    private static List<InternalRow> geoRows(TableBucket bucket, List<ScanRecord> baseRows) {
        List<InternalRow> geo = new ArrayList<>();
        for (ScanRecord record : baseRows) {
            geo.add(row(geo(bucket, record.getRow().getInt(0))));
        }
        return geo;
    }

    @Test
    void testListOffsetsOfAColumnGroupChecksTheBucketCount() throws Exception {
        TablePath tablePath = tableNames.tablePath("test_db_cg_rescale", "list_offsets");
        List<PartitionInfo> partitions = createRescaledTable(tablePath);

        try (Table table = conn.getTable(tablePath)) {
            PartitionInfo partition = partitions.get(0);
            AppendWriter writer = table.newAppend().createWriter();
            // one bucket key value: every row lands in one bucket
            for (int i = 0; i < 5; i++) {
                writer.append(row(7, "name" + i, partition.getPartitionName(), null));
            }
            writer.flush();
            TableBucket bucket;
            try (LogScanner scanner = createLogScanner(table, new int[] {0})) {
                subscribeAllBuckets(scanner, Collections.singletonList(partition));
                bucket = pollByBucket(scanner, 5).keySet().iterator().next();
            }
            List<InternalRow> geo = new ArrayList<>();
            for (int i = 0; i < 3; i++) {
                geo.add(row("geo" + i));
            }
            writer.appendColumns(GROUP, bucket, 0L, geo).get(30, TimeUnit.SECONDS);

            TableBucket tb = bucket;
            // with the count of the partition's layout: the committed enrichment watermark
            retry(
                    Duration.ofSeconds(30),
                    () -> {
                        ListOffsetsResponse response =
                                listGroupOffsets(tb, partition.getBucketCount());
                        assertThat(response.getBucketsRespsCount()).isEqualTo(1);
                        assertThat(response.getBucketsRespAt(0).getOffset()).isEqualTo(3L);
                    });
            // with another count, or with none after the change: rejected like a plain listOffsets
            int otherCount =
                    partition.getBucketCount() == OLD_BUCKET_NUM ? NEW_BUCKET_NUM : OLD_BUCKET_NUM;
            assertThatThrownBy(() -> listGroupOffsets(tb, otherCount))
                    .hasRootCauseInstanceOf(InvalidBucketRoutingException.class);
            retry(
                    Duration.ofSeconds(30),
                    () ->
                            assertThatThrownBy(() -> listGroupOffsets(tb, null))
                                    .hasRootCauseInstanceOf(InvalidBucketRoutingException.class));
        }
    }

    private static String geo(TableBucket bucket, int id) {
        return "geo-" + bucket.getPartitionId() + "-" + bucket.getBucket() + "-" + id;
    }

    /**
     * A partitioned table with a column group, one partition created with {@link #OLD_BUCKET_NUM}
     * buckets and one, after the bucket count of the table was changed, with {@link
     * #NEW_BUCKET_NUM}.
     */
    private List<PartitionInfo> createRescaledTable(TablePath tablePath) throws Exception {
        createTable(
                tablePath,
                TableDescriptor.builder()
                        .schema(SCHEMA)
                        .distributedBy(OLD_BUCKET_NUM, "id")
                        .partitionedBy("pt")
                        .build(),
                true);
        admin.createPartition(tablePath, newPartitionSpec("pt", "old"), false).get();
        admin.alterTable(
                        tablePath,
                        Collections.singletonList(TableChange.modifyBucketCount(NEW_BUCKET_NUM)),
                        false)
                .get();
        admin.createPartition(tablePath, newPartitionSpec("pt", "new"), false).get();
        FLUSS_CLUSTER_EXTENSION.waitUntilPartitionsCreated(tablePath, 2);

        List<PartitionInfo> partitions = admin.listPartitionInfos(tablePath).get();
        Map<String, Integer> counts = new HashMap<>();
        long tableId = admin.getTableInfo(tablePath).get().getTableId();
        for (PartitionInfo partition : partitions) {
            counts.put(partition.getPartitionName(), partition.getBucketCount());
            for (int bucket = 0; bucket < partition.getBucketCount(); bucket++) {
                FLUSS_CLUSTER_EXTENSION.waitUntilAllReplicaReady(
                        new TableBucket(tableId, partition.getPartitionId(), bucket));
            }
        }
        assertThat(counts)
                .containsEntry("old", OLD_BUCKET_NUM)
                .containsEntry("new", NEW_BUCKET_NUM);
        return partitions;
    }

    private static void subscribeAllBuckets(LogScanner scanner, List<PartitionInfo> partitions) {
        for (PartitionInfo partition : partitions) {
            for (int bucket = 0; bucket < partition.getBucketCount(); bucket++) {
                scanner.subscribeFromBeginning(partition.getPartitionId(), bucket);
            }
        }
    }

    private static Map<TableBucket, List<ScanRecord>> pollByBucket(
            LogScanner scanner, int expected) {
        Map<TableBucket, List<ScanRecord>> records = new HashMap<>();
        int count = 0;
        long deadline = System.currentTimeMillis() + Duration.ofMinutes(1).toMillis();
        while (count < expected && System.currentTimeMillis() < deadline) {
            ScanRecords polled = scanner.poll(Duration.ofMillis(500));
            for (TableBucket bucket : polled.buckets()) {
                records.computeIfAbsent(bucket, k -> new ArrayList<>())
                        .addAll(polled.records(bucket));
            }
            count += polled.count();
        }
        assertThat(count).isEqualTo(expected);
        return records;
    }

    /**
     * Sends a column-group append for {@code bucket} as a client would, with the given routing
     * bucket count or without one. Only the routing of the request matters here; it has no rows.
     */
    private static PbProduceLogColumnsRespForBucket produceLogColumns(
            TableBucket bucket, @Nullable Integer routingBucketCount) throws Exception {
        ProduceLogColumnsRequest request =
                new ProduceLogColumnsRequest()
                        .setAcks(-1)
                        .setTableId(bucket.getTableId())
                        .setTimeoutMs(10_000)
                        .setColumnGroup(GROUP);
        PbProduceLogColumnsReqForBucket bucketReq =
                request.addBucketsReq()
                        .setPartitionId(bucket.getPartitionId())
                        .setBucketId(bucket.getBucket())
                        .setFirstSourceOffset(0L)
                        .setRecords(new byte[0]);
        if (routingBucketCount != null) {
            bucketReq.setRoutingBucketCount(routingBucketCount);
        }
        return leaderGateway(bucket)
                .produceLogColumns(request)
                .get(30, TimeUnit.SECONDS)
                .getBucketsRespAt(0);
    }

    private static ListOffsetsResponse listGroupOffsets(
            TableBucket bucket, @Nullable Integer routingBucketCount) throws Exception {
        ListOffsetsRequest request =
                new ListOffsetsRequest()
                        .setFollowerServerId(-1)
                        .setOffsetType(OffsetSpec.LIST_LATEST_OFFSET)
                        .setTableId(bucket.getTableId())
                        .setPartitionId(bucket.getPartitionId())
                        .setBucketIds(new int[] {bucket.getBucket()})
                        .setColumnGroup(GROUP);
        if (routingBucketCount != null) {
            request.setRoutingBucketCount(routingBucketCount);
        }
        return leaderGateway(bucket).listOffsets(request).get(30, TimeUnit.SECONDS);
    }

    private static TabletServerGateway leaderGateway(TableBucket bucket) {
        return FLUSS_CLUSTER_EXTENSION.newTabletServerClientForNode(
                FLUSS_CLUSTER_EXTENSION.waitAndGetLeader(bucket));
    }
}
