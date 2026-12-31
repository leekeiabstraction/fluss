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

package org.apache.fluss.server.replica;

import org.apache.fluss.exception.InvalidColumnGroupRecordsException;
import org.apache.fluss.metadata.LogFormat;
import org.apache.fluss.metadata.PhysicalTablePath;
import org.apache.fluss.metadata.Schema;
import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.metadata.TablePath;
import org.apache.fluss.record.MemoryLogRecords;
import org.apache.fluss.rpc.entity.ProduceLogColumnsResultForBucket;
import org.apache.fluss.rpc.entity.ProduceLogResultForBucket;
import org.apache.fluss.rpc.protocol.Errors;
import org.apache.fluss.server.entity.ColumnGroupWriteData;
import org.apache.fluss.server.entity.NotifyLeaderAndIsrData;
import org.apache.fluss.server.log.ColumnGroupLog;
import org.apache.fluss.server.log.LogSegment;
import org.apache.fluss.server.zk.data.LeaderAndIsr;
import org.apache.fluss.types.DataTypes;
import org.apache.fluss.types.RowType;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.CompletableFuture;

import static org.apache.fluss.record.LogRecordBatch.CURRENT_LOG_MAGIC_VALUE;
import static org.apache.fluss.record.TestData.DEFAULT_SCHEMA_ID;
import static org.apache.fluss.server.coordinator.CoordinatorContext.INITIAL_COORDINATOR_EPOCH;
import static org.apache.fluss.server.log.ColumnGroupTestRecords.bytesOf;
import static org.apache.fluss.server.log.ColumnGroupTestRecords.concat;
import static org.apache.fluss.server.log.ColumnGroupTestRecords.emptyBatchOf;
import static org.apache.fluss.server.log.ColumnGroupTestRecords.groupRecords;
import static org.apache.fluss.server.log.ColumnGroupTestRecords.withFlippedBodyByte;
import static org.apache.fluss.server.log.ColumnGroupTestRecords.withMagic;
import static org.apache.fluss.server.log.ColumnGroupTestRecords.withRecordCount;
import static org.apache.fluss.server.zk.data.LeaderAndIsr.INITIAL_BUCKET_EPOCH;
import static org.apache.fluss.server.zk.data.LeaderAndIsr.INITIAL_LEADER_EPOCH;
import static org.apache.fluss.testutils.DataTestUtils.createRecordsWithoutBaseLogOffset;
import static org.apache.fluss.testutils.DataTestUtils.genMemoryLogRecordsByObject;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * The leader validates the batches of an {@code appendColumns} request before it writes anything
 * (FIP-45): a batch that a reader of the column group could not read is rejected, the whole request
 * with it, and the column-group log is left as it was.
 */
class ColumnGroupBatchValidationTest extends ReplicaTestBase {

    private static final String GEO = "geo";
    private static final String RISK = "risk";
    private static final long TABLE_ID = 250071L;
    private static final TablePath TABLE_PATH =
            TablePath.of("test_db_1", "test_column_group_validation_table");

    /** Base (a, b); group "geo" holds one STRING; group "risk" holds an INT and a STRING. */
    private static final Schema SCHEMA =
            Schema.newBuilder()
                    .column("a", DataTypes.INT())
                    .column("b", DataTypes.STRING())
                    .column("geo", DataTypes.STRING())
                    .columnGroup(GEO)
                    .column("score", DataTypes.INT())
                    .columnGroup(RISK)
                    .column("label", DataTypes.STRING())
                    .columnGroup(RISK)
                    .build();

    private static final RowType GEO_TYPE = RowType.of(DataTypes.STRING());
    private static final RowType RISK_TYPE = RowType.of(DataTypes.INT(), DataTypes.STRING());

    private final TableBucket tb = new TableBucket(TABLE_ID, 0);

    @BeforeEach
    void writeBaseRows() throws Exception {
        registerTableInZkClient(
                TABLE_PATH, SCHEMA, TABLE_ID, Collections.emptyList(), Collections.emptyMap());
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
        List<Object[]> base = new ArrayList<>();
        for (int i = 0; i < 20; i++) {
            base.add(new Object[] {i, "b" + i});
        }
        CompletableFuture<List<ProduceLogResultForBucket>> future = new CompletableFuture<>();
        replicaManager.appendRecordsToLog(
                20000,
                1,
                Collections.singletonMap(tb, genMemoryLogRecordsByObject(base)),
                null,
                future::complete);
        assertThat(future.get().get(0).succeeded()).isTrue();
        assertThat(replicaManager.getReplicaOrException(tb).getLogHighWatermark()).isEqualTo(20L);
    }

    @Test
    void testValidBatchesAreAccepted() throws Exception {
        // one batch, then a request of two batches, then the other group with its own row type
        assertThat(append(GEO, 0, geo(0, 4)).succeeded()).isTrue();
        ProduceLogColumnsResultForBucket two = append(GEO, 4, concat(geo(4, 3), geo(7, 5)));
        assertThat(two.succeeded()).isTrue();
        assertThat(two.getLogEndOffset()).isEqualTo(12L);
        assertThat(append(RISK, 0, risk(0, 6)).succeeded()).isTrue();
        assertThat(logEndOffset(GEO)).isEqualTo(12L);
        assertThat(logEndOffset(RISK)).isEqualTo(6L);
        // a batch with a change type vector in front of the Arrow body is read the same way
        List<Object[]> rows = new ArrayList<>();
        rows.add(new Object[] {"g12"});
        rows.add(new Object[] {"g13"});
        MemoryLogRecords withChangeTypes =
                createRecordsWithoutBaseLogOffset(
                        GEO_TYPE,
                        DEFAULT_SCHEMA_ID,
                        0L,
                        1L,
                        CURRENT_LOG_MAGIC_VALUE,
                        rows,
                        LogFormat.ARROW,
                        false);
        assertThat(append(GEO, 12, withChangeTypes).succeeded()).isTrue();
        assertThat(logEndOffset(GEO)).isEqualTo(14L);
    }

    @Test
    void testCorruptBatchIsRejected() throws Exception {
        assertRejected(GEO, 0, withFlippedBodyByte(geo(0, 4)), "stored crc");
        assertStillOpen(GEO, 0);
    }

    @Test
    void testUnknownSchemaIdIsRejected() throws Exception {
        assertRejected(
                GEO,
                0,
                groupRecords(GEO_TYPE, 42, values(0, 4)),
                "schema id 42 is not a schema of the table");
        assertStillOpen(GEO, 0);
    }

    @Test
    void testBatchOfTheBaseRowTypeIsRejected() throws Exception {
        // what a writer that encodes whole base rows would send: (a INT, b STRING)
        List<Object[]> base = new ArrayList<>();
        for (int i = 0; i < 4; i++) {
            base.add(new Object[] {i, "b" + i});
        }
        assertRejected(
                GEO,
                0,
                groupRecords(RISK_TYPE, DEFAULT_SCHEMA_ID, base),
                "Expected 1 Arrow field nodes, but found 2");
        assertStillOpen(GEO, 0);
    }

    @Test
    void testBatchOfAnotherGroupIsRejected() throws Exception {
        assertRejected(GEO, 0, risk(0, 4), "does not hold rows of the column group");
        assertRejected(RISK, 0, geo(0, 4), "Expected 2 Arrow field nodes, but found 1");
        assertStillOpen(GEO, 0);
        assertStillOpen(RISK, 0);
    }

    @Test
    void testEmptyBatchIsRejected() throws Exception {
        assertRejected(GEO, 0, emptyBatchOf(geo(0, 4)), "it declares 0 records");
        // also between two batches that are fine
        assertRejected(
                GEO,
                0,
                concat(geo(0, 2), emptyBatchOf(geo(0, 4)), geo(2, 2)),
                "batch 1: it declares");
        assertStillOpen(GEO, 0);
    }

    @Test
    void testHeaderRecordCountMustBeTheArrowRowCount() throws Exception {
        // the header count decides which base offsets are declared filled: one more would mark
        // offset 4 filled without a value for it, one less would shift every later row
        assertRejected(
                GEO,
                0,
                withRecordCount(geo(0, 4), 5),
                "header declares 5 records but the Arrow body holds 4 rows");
        assertRejected(
                GEO,
                0,
                withRecordCount(geo(0, 4), 3),
                "header declares 3 records but the Arrow body holds 4 rows");
        assertRejected(GEO, 0, withRecordCount(geo(0, 4), -1), "it declares -1 records");
        assertStillOpen(GEO, 0);
    }

    @Test
    void testUnsupportedMagicIsRejected() throws Exception {
        assertRejected(GEO, 0, withMagic(geo(0, 4), (byte) 9), "");
        assertStillOpen(GEO, 0);
    }

    @Test
    void testRequestIsAllOrNothing() throws Exception {
        assertThat(append(GEO, 0, geo(0, 4)).succeeded()).isTrue();
        // the first batch of the request is fine, the second is not: neither is written
        assertRejected(GEO, 4, concat(geo(4, 3), withFlippedBodyByte(geo(7, 5))), "batch 1: ");
        assertRejected(
                GEO,
                4,
                concat(geo(4, 3), groupRecords(GEO_TYPE, 42, values(7, 5))),
                "batch 1: its schema id 42");
        // bytes after the last whole batch
        byte[] padded = Arrays.copyOf(bytesOf(geo(4, 3)), geo(4, 3).sizeInBytes() + 7);
        assertRejected(GEO, 4, MemoryLogRecords.pointToBytes(padded), "not a whole record batch");
        assertStillOpen(GEO, 4);
    }

    /**
     * The request fails with the error that names the reason, the group log holds what it held, and
     * the same offsets are still open for a valid request.
     */
    private void assertRejected(
            String group, int firstSourceOffset, MemoryLogRecords records, String reason)
            throws Exception {
        long endBefore = logEndOffset(group);
        long sizeBefore = sizeInBytes(group);
        ProduceLogColumnsResultForBucket result = append(group, firstSourceOffset, records);
        assertThat(result.failed()).isTrue();
        assertThat(result.getError().error()).isEqualTo(Errors.INVALID_COLUMN_GROUP_RECORDS);
        assertThat(result.getError().exception())
                .isInstanceOf(InvalidColumnGroupRecordsException.class);
        assertThat(result.getErrorMessage())
                .contains("column group '" + group + "'")
                .contains(reason)
                .contains("Nothing was written");
        assertThat(logEndOffset(group)).isEqualTo(endBefore);
        assertThat(sizeInBytes(group)).isEqualTo(sizeBefore);
        assertThat(endBefore).isEqualTo(firstSourceOffset);
    }

    /** Nothing was declared filled: a valid row for the offset is accepted, as the next one. */
    private void assertStillOpen(String group, int offset) throws Exception {
        ProduceLogColumnsResultForBucket accepted =
                append(group, offset, group.equals(GEO) ? geo(offset, 1) : risk(offset, 1));
        assertThat(accepted.succeeded()).isTrue();
        assertThat(accepted.getLogEndOffset()).isEqualTo(offset + 1L);
    }

    private long logEndOffset(String group) {
        return replicaManager
                .getReplicaOrException(tb)
                .getLogTablet()
                .getColumnGroupLocalLogEndOffset(group);
    }

    private long sizeInBytes(String group) {
        ColumnGroupLog log =
                replicaManager.getReplicaOrException(tb).getLogTablet().getColumnGroupLog(group);
        long size = 0;
        if (log != null) {
            for (LogSegment segment : log.segments()) {
                size += segment.getSizeInBytes();
            }
        }
        return size;
    }

    private ProduceLogColumnsResultForBucket append(
            String group, int firstSourceOffset, MemoryLogRecords records) throws Exception {
        CompletableFuture<ProduceLogColumnsResultForBucket> future = new CompletableFuture<>();
        replicaManager.appendColumnsToLog(
                20000,
                1,
                group,
                Collections.singletonMap(tb, new ColumnGroupWriteData(firstSourceOffset, records)),
                results -> future.complete(results.get(0)));
        return future.get();
    }

    private static List<Object[]> values(int from, int count) {
        List<Object[]> rows = new ArrayList<>();
        for (int i = from; i < from + count; i++) {
            rows.add(new Object[] {"g" + i});
        }
        return rows;
    }

    private static MemoryLogRecords geo(int from, int count) throws Exception {
        return groupRecords(GEO_TYPE, DEFAULT_SCHEMA_ID, values(from, count));
    }

    private static MemoryLogRecords risk(int from, int count) throws Exception {
        List<Object[]> rows = new ArrayList<>();
        for (int i = from; i < from + count; i++) {
            rows.add(new Object[] {i, "r" + i});
        }
        return groupRecords(RISK_TYPE, DEFAULT_SCHEMA_ID, rows);
    }
}
