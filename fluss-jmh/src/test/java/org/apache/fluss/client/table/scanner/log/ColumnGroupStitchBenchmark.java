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

package org.apache.fluss.client.table.scanner.log;

import org.apache.fluss.client.table.scanner.ScanRecord;
import org.apache.fluss.metadata.LogFormat;
import org.apache.fluss.metadata.Schema;
import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.metadata.TableDescriptor;
import org.apache.fluss.metadata.TableInfo;
import org.apache.fluss.metadata.TablePath;
import org.apache.fluss.record.LogRecordReadContext;
import org.apache.fluss.record.MemoryLogRecords;
import org.apache.fluss.record.TestingSchemaGetter;
import org.apache.fluss.rpc.entity.ColumnGroupFetchResult;
import org.apache.fluss.rpc.entity.FetchLogResultForBucket;
import org.apache.fluss.shaded.arrow.org.apache.arrow.memory.ChunkedAllocationManager;
import org.apache.fluss.types.DataTypes;
import org.apache.fluss.types.RowType;

import org.openjdk.jmh.annotations.Benchmark;
import org.openjdk.jmh.annotations.BenchmarkMode;
import org.openjdk.jmh.annotations.Fork;
import org.openjdk.jmh.annotations.Level;
import org.openjdk.jmh.annotations.Measurement;
import org.openjdk.jmh.annotations.Mode;
import org.openjdk.jmh.annotations.OperationsPerInvocation;
import org.openjdk.jmh.annotations.OutputTimeUnit;
import org.openjdk.jmh.annotations.Param;
import org.openjdk.jmh.annotations.Scope;
import org.openjdk.jmh.annotations.Setup;
import org.openjdk.jmh.annotations.State;
import org.openjdk.jmh.annotations.TearDown;
import org.openjdk.jmh.annotations.Warmup;
import org.openjdk.jmh.runner.Runner;
import org.openjdk.jmh.runner.RunnerException;
import org.openjdk.jmh.runner.options.Options;
import org.openjdk.jmh.runner.options.OptionsBuilder;

import java.io.ByteArrayOutputStream;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.concurrent.TimeUnit;

import static org.apache.fluss.record.LogRecordBatchFormat.LOG_MAGIC_VALUE_V1;
import static org.apache.fluss.testutils.DataTestUtils.createRecordsWithoutBaseLogOffset;

/**
 * Microbenchmark of the client side of a FIP-45 column-group read: turning the bytes of one fetch
 * response into {@link ScanRecord}s, without network or server.
 *
 * <ul>
 *   <li>{@code flat}: a plain table holding base and enrichment columns in one row (table B).
 *   <li>{@code baseOnly}: the base rows of the column-group table, no group projected.
 *   <li>{@code stitched}: base rows plus one group, merge-joined by {@link ColumnGroupStitcher}.
 * </ul>
 *
 * <p>The records are on the heap here, while a real fetch reads them from a network buffer.
 */
@State(Scope.Benchmark)
@BenchmarkMode(Mode.Throughput)
@OutputTimeUnit(TimeUnit.SECONDS)
@Warmup(iterations = 5, time = 2)
@Measurement(iterations = 5, time = 2)
@Fork(1)
public class ColumnGroupStitchBenchmark {

    private static final int ROWS = 21_000;
    private static final int BASE_BATCH_ROWS = 700;
    private static final long TABLE_ID = 1L;
    private static final int SCHEMA_ID = 1;
    private static final String GROUP = "g";

    @Param({"wide", "narrow"})
    public String shape;

    @Param({"1", "10", "100", "1000"})
    public int groupBatchRows;

    private final TableBucket bucket = new TableBucket(TABLE_ID, 0);
    private final TablePath tablePath = TablePath.of("bench", "t");

    private TableInfo groupedInfo;
    private TableInfo flatInfo;
    private MemoryLogRecords flatRecords;
    private MemoryLogRecords baseRecords;
    private MemoryLogRecords groupRecords;
    private LogRecordReadContext flatContext;
    private LogRecordReadContext baseContext;
    private Map<String, LogRecordReadContext> groupContexts;
    private ColumnGroupReadPlan plan;
    private LogScannerStatus status;

    @Setup(Level.Trial)
    public void setup() throws Exception {
        List<String> names = new ArrayList<>();
        List<Character> kinds = new ArrayList<>();
        int baseCount;
        if ("wide".equals(shape)) {
            for (int i = 0; i < 10; i++) {
                names.add("i" + i);
                kinds.add('i');
            }
            for (int i = 0; i < 10; i++) {
                names.add("l" + i);
                kinds.add('l');
            }
            for (int i = 0; i < 5; i++) {
                names.add("d" + i);
                kinds.add('d');
            }
            for (int i = 0; i < 15; i++) {
                names.add("s" + i);
                kinds.add('s');
            }
            baseCount = names.size();
            names.add("geo");
            kinds.add('s');
            names.add("score");
            kinds.add('d');
        } else {
            names.add("id");
            kinds.add('l');
            names.add("ts");
            kinds.add('l');
            names.add("name");
            kinds.add('s');
            baseCount = names.size();
            names.add("embedding");
            kinds.add('b');
        }

        Schema.Builder grouped = Schema.newBuilder();
        Schema.Builder flat = Schema.newBuilder();
        for (int i = 0; i < names.size(); i++) {
            addColumn(grouped, names.get(i), kinds.get(i));
            addColumn(flat, names.get(i), kinds.get(i));
            if (i >= baseCount) {
                grouped.columnGroup(GROUP);
            }
        }
        groupedInfo = tableInfo(grouped.build());
        flatInfo = tableInfo(flat.build());
        RowType flatType = flatInfo.getSchema().getRowType();
        RowType baseType = groupedInfo.getSchema().getBaseRowType();
        RowType groupType = groupedInfo.getSchema().getColumnGroupRowType(GROUP);

        Random random = new Random(42);
        List<Object[]> flatRows = new ArrayList<>();
        List<Object[]> baseRows = new ArrayList<>();
        List<Object[]> groupRows = new ArrayList<>();
        for (int r = 0; r < ROWS; r++) {
            Object[] row = new Object[names.size()];
            for (int c = 0; c < row.length; c++) {
                row[c] = value(kinds.get(c), random);
            }
            flatRows.add(row);
            Object[] base = new Object[baseCount];
            System.arraycopy(row, 0, base, 0, baseCount);
            baseRows.add(base);
            Object[] group = new Object[row.length - baseCount];
            System.arraycopy(row, baseCount, group, 0, group.length);
            groupRows.add(group);
        }
        flatRecords = encode(flatType, flatRows, BASE_BATCH_ROWS);
        baseRecords = encode(baseType, baseRows, BASE_BATCH_ROWS);
        groupRecords = encode(groupType, groupRows, groupBatchRows);

        TestingSchemaGetter flatGetter = new TestingSchemaGetter(SCHEMA_ID, flatInfo.getSchema());
        TestingSchemaGetter groupedGetter =
                new TestingSchemaGetter(SCHEMA_ID, groupedInfo.getSchema());
        flatContext =
                LogRecordReadContext.createReadContext(
                        flatInfo,
                        false,
                        LogRecordReadContext.SchemaResolution.DYNAMIC,
                        null,
                        flatGetter,
                        new ChunkedAllocationManager.ChunkedFactory());
        plan = ColumnGroupReadPlan.of(groupedInfo.getSchema(), null);
        baseContext =
                plan.createBaseContext(
                        groupedInfo,
                        false,
                        LogRecordReadContext.SchemaResolution.DYNAMIC,
                        groupedGetter,
                        new ChunkedAllocationManager.ChunkedFactory());
        groupContexts =
                plan.createGroupContexts(
                        groupedInfo, groupedGetter, new ChunkedAllocationManager.ChunkedFactory());
        status = new LogScannerStatus();
        status.assignScanBuckets(Collections.singletonMap(bucket, 0L));

        // every variant must return all rows
        if (drain(newFlatFetch()) != ROWS
                || drain(newBaseFetch()) != ROWS
                || drain(newStitchedFetch()) != ROWS) {
            throw new IllegalStateException("A variant did not return all rows.");
        }
    }

    @TearDown(Level.Trial)
    public void teardown() {
        flatContext.close();
        baseContext.close();
        for (LogRecordReadContext context : groupContexts.values()) {
            context.close();
        }
    }

    @Benchmark
    @OperationsPerInvocation(ROWS)
    public long flat() {
        return drain(newFlatFetch());
    }

    @Benchmark
    @OperationsPerInvocation(ROWS)
    public long baseOnly() {
        return drain(newBaseFetch());
    }

    @Benchmark
    @OperationsPerInvocation(ROWS)
    public long stitched() {
        return drain(newStitchedFetch());
    }

    private DefaultCompletedFetch newFlatFetch() {
        return new DefaultCompletedFetch(
                bucket,
                tablePath,
                FetchLogResultForBucket.records(bucket, flatRecords, ROWS, -1L, -1L),
                flatContext,
                status,
                false,
                0L,
                null);
    }

    private DefaultCompletedFetch newBaseFetch() {
        return new DefaultCompletedFetch(
                bucket,
                tablePath,
                FetchLogResultForBucket.records(bucket, baseRecords, ROWS, -1L, -1L),
                baseContext,
                status,
                false,
                0L,
                null);
    }

    private DefaultCompletedFetch newStitchedFetch() {
        Map<String, ColumnGroupFetchResult> groups = new HashMap<>();
        groups.put(GROUP, new ColumnGroupFetchResult(GROUP, ROWS, groupRecords));
        return new DefaultCompletedFetch(
                bucket,
                tablePath,
                FetchLogResultForBucket.records(bucket, baseRecords, ROWS, -1L, -1L),
                baseContext,
                status,
                false,
                0L,
                null,
                new ColumnGroupStitcher(plan, groupContexts, groups, false));
    }

    private static long drain(DefaultCompletedFetch fetch) {
        long count = 0;
        long sink = 0;
        while (true) {
            List<ScanRecord> records = fetch.fetchRecords(500);
            if (records.isEmpty()) {
                break;
            }
            count += records.size();
            ScanRecord last = records.get(records.size() - 1);
            sink += last.logOffset() + last.getRow().getFieldCount();
        }
        fetch.drain();
        if (sink == 0) {
            throw new IllegalStateException("Nothing was read.");
        }
        return count;
    }

    private static void addColumn(Schema.Builder builder, String name, char kind) {
        switch (kind) {
            case 'i':
                builder.column(name, DataTypes.INT());
                break;
            case 'l':
                builder.column(name, DataTypes.BIGINT());
                break;
            case 'd':
                builder.column(name, DataTypes.DOUBLE());
                break;
            case 's':
                builder.column(name, DataTypes.STRING());
                break;
            default:
                builder.column(name, DataTypes.BYTES());
                break;
        }
    }

    private static Object value(char kind, Random random) {
        switch (kind) {
            case 'i':
                return random.nextInt();
            case 'l':
                return random.nextLong();
            case 'd':
                return random.nextDouble();
            case 's':
                return "v" + (100_000_000 + random.nextInt(1000));
            default:
                byte[] bytes = new byte[768];
                random.nextBytes(bytes);
                return bytes;
        }
    }

    private TableInfo tableInfo(Schema schema) {
        return TableInfo.of(
                tablePath,
                TABLE_ID,
                SCHEMA_ID,
                TableDescriptor.builder().schema(schema).distributedBy(1).build(),
                "/tmp/unused",
                0L,
                0L);
    }

    /** Encodes the rows as consecutive Arrow batches (ZSTD level 3) of {@code batchRows} rows. */
    private static MemoryLogRecords encode(RowType rowType, List<Object[]> rows, int batchRows)
            throws Exception {
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        for (int from = 0; from < rows.size(); from += batchRows) {
            int to = Math.min(rows.size(), from + batchRows);
            MemoryLogRecords batch =
                    createRecordsWithoutBaseLogOffset(
                            rowType,
                            SCHEMA_ID,
                            from,
                            1000L,
                            LOG_MAGIC_VALUE_V1,
                            rows.subList(from, to),
                            LogFormat.ARROW);
            byte[] bytes = new byte[batch.sizeInBytes()];
            batch.getMemorySegment().get(batch.getPosition(), bytes, 0, bytes.length);
            out.write(bytes, 0, bytes.length);
        }
        return MemoryLogRecords.pointToBytes(out.toByteArray());
    }

    public static void main(String[] args) throws RunnerException {
        Options opt =
                new OptionsBuilder()
                        .include(".*" + ColumnGroupStitchBenchmark.class.getSimpleName() + ".*")
                        .build();
        new Runner(opt).run();
    }
}
