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

package org.apache.fluss.client.table.benchmark;

import org.apache.fluss.client.Connection;
import org.apache.fluss.client.ConnectionFactory;
import org.apache.fluss.client.admin.Admin;
import org.apache.fluss.client.table.Table;
import org.apache.fluss.client.table.scanner.ScanRecord;
import org.apache.fluss.client.table.scanner.log.LogScanner;
import org.apache.fluss.client.table.scanner.log.ScanRecords;
import org.apache.fluss.client.table.writer.AppendColumnsResult;
import org.apache.fluss.client.table.writer.AppendWriter;
import org.apache.fluss.config.ConfigOptions;
import org.apache.fluss.config.Configuration;
import org.apache.fluss.config.MemorySize;
import org.apache.fluss.exception.ColumnGroupSourceNotCommittedException;
import org.apache.fluss.metadata.DatabaseDescriptor;
import org.apache.fluss.metadata.Schema;
import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.metadata.TableDescriptor;
import org.apache.fluss.metadata.TablePath;
import org.apache.fluss.record.FileLogRecords;
import org.apache.fluss.record.LogRecordBatch;
import org.apache.fluss.row.BinaryString;
import org.apache.fluss.row.GenericRow;
import org.apache.fluss.row.InternalRow;
import org.apache.fluss.server.replica.Replica;
import org.apache.fluss.server.testutils.FlussClusterExtension;
import org.apache.fluss.types.DataTypes;

import java.io.File;
import java.lang.management.ManagementFactory;
import java.lang.management.ThreadMXBean;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;

/**
 * Hand-rolled end-to-end benchmark harness for FIP-45 column groups. It runs an in-process cluster
 * ({@link FlussClusterExtension}), so client, tablet servers, coordinator and ZooKeeper share one
 * JVM and one machine; numbers are comparative, not absolute.
 *
 * <p>Usage: {@code ColumnGroupBenchmark <mode> [args]}; every result line starts with {@code
 * RESULT} and is tab separated. Modes:
 *
 * <ul>
 *   <li>{@code read <wide1|narrow|wide2> <rows> <rowsPerAppendColumns>}
 *   <li>{@code batch <wide1|narrow> <rows>}
 *   <li>{@code write <replicationFactor> <wide1|narrow>}: base appends; appendColumns with one
 *       request per call ("sync", "16-calls-per-flush"); and appendColumns through the batching
 *       writer ("batched": no call awaited, one flush per repetition), each with the bytes on disk
 *   <li>{@code gate}
 *   <li>{@code wire <wide1|narrow|wide2> <rows> <rowsPerAppendColumns>}
 *   <li>{@code filter <wide1|narrow|wide2> <rows> <rowsPerAppendColumns>}
 *   <li>{@code latency <replicationFactor>}
 *   <li>{@code groups <replicationFactor> <numGroups> <rows>}
 * </ul>
 */
public class ColumnGroupBenchmark {

    private static final String DB = "bench";
    private static final int WARMUP = Integer.parseInt(System.getProperty("bench.warmup", "2"));
    private static final int REPS = Integer.parseInt(System.getProperty("bench.reps", "7"));
    // a timed sample is this many consecutive full scans (for tables that scan in under a second)
    private static final int SCANS_PER_SAMPLE =
            Integer.parseInt(System.getProperty("bench.scansPerSample", "1"));

    private static FlussClusterExtension cluster;
    private static Connection conn;
    // for enrich(): its writer seals a batch at the request size, so that a call is one batch
    private static Connection callConn;
    private static Admin admin;
    private static int replicationFactor = 1;

    // ------------------------------------------------------------------------------------------
    // schema specs and deterministic data
    // ------------------------------------------------------------------------------------------

    private static final int INT = 0;
    private static final int LONG = 1;
    private static final int DOUBLE = 2;
    private static final int STR = 3;
    private static final int BYTES = 4;
    private static final int ID = 5;

    private static final class Col {
        final String name;
        final int kind;
        final int len;
        final int cardinality;
        final String group;

        Col(String name, int kind, int len, int cardinality, String group) {
            this.name = name;
            this.kind = kind;
            this.len = len;
            this.cardinality = cardinality;
            this.group = group;
        }
    }

    private static final class Spec {
        final String name;
        final List<Col> cols = new ArrayList<>();
        int baseCount;

        Spec(String name) {
            this.name = name;
        }

        Spec base(String colName, int kind, int len, int cardinality) {
            cols.add(new Col(colName, kind, len, cardinality, null));
            baseCount++;
            return this;
        }

        Spec group(String group, String colName, int kind, int len, int cardinality) {
            cols.add(new Col(colName, kind, len, cardinality, group));
            return this;
        }

        List<String> groups() {
            List<String> groups = new ArrayList<>();
            for (Col c : cols) {
                if (c.group != null && !groups.contains(c.group)) {
                    groups.add(c.group);
                }
            }
            return groups;
        }

        int[] groupIndices(String group) {
            List<Integer> idx = new ArrayList<>();
            for (int i = 0; i < cols.size(); i++) {
                if (group.equals(cols.get(i).group)) {
                    idx.add(i);
                }
            }
            return toArray(idx);
        }

        int[] baseIndices() {
            int[] idx = new int[baseCount];
            for (int i = 0; i < baseCount; i++) {
                idx[i] = i;
            }
            return idx;
        }

        /** Schema of the column-group table (withGroups) or of plain table A / B. */
        Schema schema(boolean includeGroupCols, boolean declareGroups) {
            Schema.Builder builder = Schema.newBuilder();
            for (Col c : cols) {
                if (c.group != null && !includeGroupCols) {
                    continue;
                }
                switch (c.kind) {
                    case INT:
                        builder.column(c.name, DataTypes.INT());
                        break;
                    case LONG:
                    case ID:
                        builder.column(c.name, DataTypes.BIGINT());
                        break;
                    case DOUBLE:
                        builder.column(c.name, DataTypes.DOUBLE());
                        break;
                    case STR:
                        builder.column(c.name, DataTypes.STRING());
                        break;
                    default:
                        builder.column(c.name, DataTypes.BYTES());
                        break;
                }
                if (c.group != null && declareGroups) {
                    builder.columnGroup(c.group);
                }
            }
            return builder.build();
        }
    }

    private static int[] toArray(List<Integer> list) {
        int[] a = new int[list.size()];
        for (int i = 0; i < a.length; i++) {
            a[i] = list.get(i);
        }
        return a;
    }

    /** About 40 mixed base columns; the groups are added by the callers. */
    private static Spec wideBase(String name) {
        Spec s = new Spec(name);
        s.base("id", ID, 0, 0);
        for (int i = 0; i < 9; i++) {
            s.base("i" + i, INT, 0, 0);
        }
        for (int i = 0; i < 10; i++) {
            s.base("l" + i, LONG, 0, 0);
        }
        for (int i = 0; i < 5; i++) {
            s.base("d" + i, DOUBLE, 0, 0);
        }
        for (int i = 0; i < 10; i++) {
            // low cardinality strings (dimension-like values)
            s.base("s" + i, STR, 12, 1000);
        }
        for (int i = 0; i < 5; i++) {
            // high cardinality strings (ids, urls)
            s.base("u" + i, STR, 24, 0);
        }
        return s;
    }

    private static Spec spec(String name) {
        if ("wide1".equals(name)) {
            return wideBase(name)
                    .group("g1", "geo", STR, 10, 5000)
                    .group("g1", "score", DOUBLE, 0, 0);
        } else if ("wide2".equals(name)) {
            return wideBase(name)
                    .group("g1", "geo", STR, 10, 5000)
                    .group("g1", "score", DOUBLE, 0, 0)
                    .group("g2", "label", STR, 32, 0)
                    .group("g2", "flag", INT, 0, 0);
        } else if ("narrowsmall".equals(name)) {
            // write benchmark: the base is irrelevant, the group is two small columns
            Spec s = new Spec(name);
            s.base("id", ID, 0, 0);
            s.base("ts", LONG, 0, 0);
            s.base("name", STR, 16, 0);
            s.group("g1", "geo", STR, 10, 5000);
            s.group("g1", "score", DOUBLE, 0, 0);
            return s;
        } else if ("narrow".equals(name)) {
            Spec s = new Spec(name);
            s.base("id", ID, 0, 0);
            s.base("ts", LONG, 0, 0);
            s.base("name", STR, 16, 0);
            // 768 random bytes stand in for an embedding (incompressible)
            s.group("emb", "embedding", BYTES, 768, 0);
            return s;
        } else if (name.startsWith("idle")) {
            // 10 base columns and N one-column groups, for the many-groups measurement
            int n = Integer.parseInt(name.substring(4));
            Spec s = new Spec(name);
            s.base("id", ID, 0, 0);
            for (int i = 0; i < 3; i++) {
                s.base("i" + i, INT, 0, 0);
            }
            for (int i = 0; i < 3; i++) {
                s.base("l" + i, LONG, 0, 0);
            }
            for (int i = 0; i < 3; i++) {
                s.base("s" + i, STR, 16, 1000);
            }
            for (int g = 0; g < n; g++) {
                s.group("g" + g, "e" + g, STR, 10, 5000);
            }
            return s;
        }
        throw new IllegalArgumentException("unknown spec " + name);
    }

    private static long mix(long z) {
        z = (z ^ (z >>> 30)) * 0xbf58476d1ce4e5b9L;
        z = (z ^ (z >>> 27)) * 0x94d049bb133111ebL;
        return z ^ (z >>> 31);
    }

    private static final char[] ALNUM =
            "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789".toCharArray();

    private static Object value(Col c, int colIdx, long offset) {
        long h = mix(offset * 0x9e3779b97f4a7c15L + (colIdx + 1) * 0xd1b54a32d192ed03L);
        switch (c.kind) {
            case ID:
                return offset;
            case INT:
                return (int) h;
            case LONG:
                return h;
            case DOUBLE:
                return (h >>> 11) * 0x1.0p-53;
            case STR:
                {
                    char[] chars = new char[c.len];
                    if (c.cardinality > 0) {
                        long v = (h >>> 1) % c.cardinality;
                        for (int i = c.len - 1; i >= 0; i--) {
                            chars[i] = (char) ('0' + (v % 10));
                            v /= 10;
                        }
                        chars[0] = 'v';
                    } else {
                        long x = h;
                        for (int i = 0; i < c.len; i++) {
                            if (i % 10 == 0 && i > 0) {
                                x = mix(x + i);
                            }
                            chars[i] = ALNUM[(int) ((x >>> ((i % 10) * 6)) & 63) % ALNUM.length];
                        }
                    }
                    return BinaryString.fromString(new String(chars));
                }
            default:
                {
                    byte[] bytes = new byte[c.len];
                    long x = h;
                    for (int i = 0; i < c.len; i++) {
                        if ((i & 7) == 0) {
                            x = mix(x + i + 1);
                        }
                        bytes[i] = (byte) (x >>> ((i & 7) * 8));
                    }
                    return bytes;
                }
        }
    }

    /** Full-width row; group columns are null when {@code withGroupValues} is false. */
    private static GenericRow fullRow(Spec spec, long offset, boolean withGroupValues) {
        GenericRow row = new GenericRow(spec.cols.size());
        for (int i = 0; i < spec.cols.size(); i++) {
            Col c = spec.cols.get(i);
            if (c.group == null || withGroupValues) {
                row.setField(i, value(c, i, offset));
            }
        }
        return row;
    }

    private static GenericRow baseRow(Spec spec, long offset) {
        GenericRow row = new GenericRow(spec.baseCount);
        for (int i = 0; i < spec.baseCount; i++) {
            row.setField(i, value(spec.cols.get(i), i, offset));
        }
        return row;
    }

    private static GenericRow groupRow(Spec spec, int[] groupIdx, long offset) {
        GenericRow row = new GenericRow(groupIdx.length);
        for (int i = 0; i < groupIdx.length; i++) {
            row.setField(i, value(spec.cols.get(groupIdx[i]), groupIdx[i], offset));
        }
        return row;
    }

    // ------------------------------------------------------------------------------------------
    // cluster and tables
    // ------------------------------------------------------------------------------------------

    private static void startCluster(int tabletServers) throws Exception {
        Configuration conf = new Configuration();
        conf.setInt(ConfigOptions.DEFAULT_REPLICATION_FACTOR, tabletServers);
        // the benchmark machine's disk is nearly full: disable the write protection here only
        conf.set(ConfigOptions.SERVER_DATA_DISK_WRITE_LIMIT_RATIO, 1.0);
        // no remote tiering: every timed read is served from local segments
        conf.set(ConfigOptions.REMOTE_LOG_TASK_INTERVAL_DURATION, Duration.ZERO);
        replicationFactor = tabletServers;
        FlussClusterExtension.Builder builder =
                FlussClusterExtension.builder()
                        .setNumOfTabletServers(tabletServers)
                        .setClusterConf(conf);
        if (tabletServers > 1) {
            String[] racks = new String[tabletServers];
            for (int i = 0; i < tabletServers; i++) {
                racks[i] = "rack-" + i;
            }
            builder.setRacks(racks);
        }
        cluster = builder.build();
        cluster.start();
        Configuration clientConf = cluster.getClientConfig();
        // -Dbench.client.<key>=<value> overrides a client option, e.g.
        // -Dbench.client.client.scanner.log.fetch.max-bytes-for-bucket=8mb
        for (String name : System.getProperties().stringPropertyNames()) {
            if (name.startsWith("bench.client.")) {
                String key = name.substring("bench.client.".length());
                clientConf.setString(key, System.getProperty(name));
                System.out.println("INFO client option " + key + "=" + System.getProperty(name));
            }
        }
        conn = ConnectionFactory.createConnection(clientConf);
        Configuration callConf = new Configuration(clientConf);
        callConf.set(
                ConfigOptions.CLIENT_WRITER_BATCH_SIZE,
                clientConf.get(ConfigOptions.CLIENT_WRITER_REQUEST_MAX_SIZE));
        callConf.set(ConfigOptions.CLIENT_WRITER_BUFFER_MEMORY_SIZE, MemorySize.parse("64mb"));
        callConn = ConnectionFactory.createConnection(callConf);
        admin = conn.getAdmin();
        admin.createDatabase(DB, DatabaseDescriptor.EMPTY, true).get();
    }

    private static void stopCluster() throws Exception {
        admin.close();
        callConn.close();
        conn.close();
        cluster.close();
    }

    private static Table createTable(String name, Schema schema) throws Exception {
        TablePath path = TablePath.of(DB, name);
        TableDescriptor.Builder builder =
                TableDescriptor.builder()
                        .schema(schema)
                        .distributedBy(1)
                        .property(
                                ConfigOptions.TABLE_REPLICATION_FACTOR.key(),
                                String.valueOf(replicationFactor));
        // -Dbench.statsColumns=<value of table.statistics.columns>: batch statistics on
        String statsColumns = System.getProperty("bench.statsColumns");
        if (statsColumns != null) {
            builder.property(ConfigOptions.TABLE_STATISTICS_COLUMNS.key(), statsColumns);
        }
        TableDescriptor descriptor = builder.build();
        admin.createTable(path, descriptor, false).get();
        Table table = conn.getTable(path);
        cluster.waitUntilAllReplicaReady(new TableBucket(table.getTableInfo().getTableId(), 0));
        return table;
    }

    private static TableBucket bucket(Table table) {
        return new TableBucket(table.getTableInfo().getTableId(), 0);
    }

    /** Appends rows [from, to) through the normal batched writer; returns seconds. */
    private static double appendRows(Table table, Spec spec, int mode, long from, long to)
            throws Exception {
        // mode 0: base-width rows (plain A), 1: full rows with group values (plain B),
        // 2: full-width rows with null group values (column-group table)
        List<GenericRow> rows = new ArrayList<>((int) (to - from));
        for (long o = from; o < to; o++) {
            rows.add(mode == 0 ? baseRow(spec, o) : fullRow(spec, o, mode == 1));
        }
        AppendWriter writer = table.newAppend().createWriter();
        // diagnostic: -Dbench.cgBaseFlushRows=N flushes the base writer of the column-group table
        // every N rows, which caps its base batches at N rows
        int flushRows =
                mode == 2 ? Integer.parseInt(System.getProperty("bench.cgBaseFlushRows", "0")) : 0;
        long start = System.nanoTime();
        int sinceFlush = 0;
        for (GenericRow row : rows) {
            writer.append(row);
            if (flushRows > 0 && ++sinceFlush == flushRows) {
                writer.flush();
                sinceFlush = 0;
            }
        }
        writer.flush();
        return (System.nanoTime() - start) / 1e9;
    }

    private static void load(Table table, Spec spec, int mode, long rows) throws Exception {
        long chunk = 100_000;
        double seconds = 0;
        for (long from = 0; from < rows; from += chunk) {
            seconds += appendRows(table, spec, mode, from, Math.min(rows, from + chunk));
        }
        System.out.printf(
                Locale.ROOT,
                "INFO loaded %s rows=%d mode=%d append+flush %.1fs (%.0f rows/s)%n",
                table.getTableInfo().getTablePath().getTableName(),
                rows,
                mode,
                seconds,
                rows / seconds);
    }

    /**
     * One appendColumns call sent as one request and awaited: the flush seals the batch of the call
     * at once, so that the writer's batching (batch-timeout) neither delays the call nor merges it
     * with the next one. The shadow batches are therefore the calls, as before the writer batched.
     */
    private static AppendColumnsResult appendColumnsSync(
            AppendWriter writer, String group, TableBucket tb, long first, List<InternalRow> rows)
            throws Exception {
        while (true) {
            try {
                CompletableFuture<AppendColumnsResult> result =
                        writer.appendColumns(group, tb, first, rows);
                writer.flush();
                return result.get();
            } catch (ExecutionException e) {
                if (e.getCause() instanceof ColumnGroupSourceNotCommittedException) {
                    Thread.sleep(5);
                    continue;
                }
                throw e;
            }
        }
    }

    /**
     * Enriches offsets [from, to) of one group with {@code perCall} rows per appendColumns call,
     * one synchronous request at a time. Returns seconds spent in the calls (rows are generated
     * before the clock starts).
     */
    private static double enrich(
            Table table, Spec spec, String group, long from, long to, int perCall)
            throws Exception {
        int[] idx = spec.groupIndices(group);
        TableBucket tb = bucket(table);
        // not closed: the writer belongs to the connection
        AppendWriter writer =
                callConn.getTable(table.getTableInfo().getTablePath()).newAppend().createWriter();
        double seconds = 0;
        long slab = Math.max(perCall, 50_000);
        for (long s = from; s < to; s += slab) {
            long slabEnd = Math.min(to, s + slab);
            List<List<InternalRow>> calls = new ArrayList<>();
            for (long o = s; o < slabEnd; o += perCall) {
                List<InternalRow> rows = new ArrayList<>(perCall);
                for (long r = o; r < Math.min(slabEnd, o + perCall); r++) {
                    rows.add(groupRow(spec, idx, r));
                }
                calls.add(rows);
            }
            long start = System.nanoTime();
            long o = s;
            for (List<InternalRow> rows : calls) {
                appendColumnsSync(writer, group, tb, o, rows);
                o += rows.size();
            }
            seconds += (System.nanoTime() - start) / 1e9;
        }
        return seconds;
    }

    // ------------------------------------------------------------------------------------------
    // disk
    // ------------------------------------------------------------------------------------------

    private static final class DiskStats {
        long logBytes;
        long otherBytes;
        int logFiles;
        int files;
        long batches;
        long records;
    }

    private static DiskStats statDir(File dir) throws Exception {
        DiskStats stats = new DiskStats();
        File[] files = dir.listFiles();
        if (files == null) {
            return stats;
        }
        for (File f : files) {
            if (!f.isFile()) {
                continue;
            }
            stats.files++;
            if (f.getName().endsWith(".log")) {
                stats.logFiles++;
                stats.logBytes += f.length();
                FileLogRecords records = FileLogRecords.open(f);
                try {
                    for (LogRecordBatch batch : records.batches()) {
                        stats.batches++;
                        stats.records += batch.getRecordCount();
                    }
                } finally {
                    records.close();
                }
            } else {
                stats.otherBytes += f.length();
            }
        }
        return stats;
    }

    private static File leaderLogDir(Table table) {
        Replica leader = cluster.waitAndGetLeaderReplica(bucket(table));
        return leader.getLogTablet().getLogDir();
    }

    /** Prints the on-disk size of the base log and of each shadow log; returns total log bytes. */
    private static Map<String, DiskStats> reportDisk(String label, Table table, long rows)
            throws Exception {
        File dir = leaderLogDir(table);
        Map<String, DiskStats> result = new LinkedHashMap<>();
        result.put("base", statDir(dir));
        File[] subs = dir.listFiles();
        int subDirs = 0;
        if (subs != null) {
            Arrays.sort(subs);
            for (File sub : subs) {
                if (sub.isDirectory()) {
                    subDirs++;
                    if (sub.getName().startsWith("col-")) {
                        result.put(sub.getName(), statDir(sub));
                    }
                }
            }
        }
        for (Map.Entry<String, DiskStats> e : result.entrySet()) {
            DiskStats s = e.getValue();
            System.out.printf(
                    Locale.ROOT,
                    "RESULT\tdisk\t%s\t%s\tlogBytes=%d\tbytesPerRow=%.2f\tsegments=%d\t"
                            + "batches=%d\trowsPerBatch=%.1f\tbytesPerBatch=%.1f\trecords=%d\t"
                            + "files=%d\tnonLogFileBytes=%d%n",
                    label,
                    e.getKey(),
                    s.logBytes,
                    rows == 0 ? 0.0 : s.logBytes / (double) rows,
                    s.logFiles,
                    s.batches,
                    s.batches == 0 ? 0.0 : s.records / (double) s.batches,
                    s.batches == 0 ? 0.0 : s.logBytes / (double) s.batches,
                    s.records,
                    s.files,
                    s.otherBytes);
        }
        System.out.printf(Locale.ROOT, "RESULT\tdirs\t%s\tsubDirsOfBucketDir=%d%n", label, subDirs);
        return result;
    }

    private static long totalLogBytes(Map<String, DiskStats> stats) {
        long total = 0;
        for (DiskStats s : stats.values()) {
            total += s.logBytes;
        }
        return total;
    }

    // ------------------------------------------------------------------------------------------
    // reads
    // ------------------------------------------------------------------------------------------

    private static final class ReadConfig {
        final String label;
        final Table table;
        // projection in the table's own column indexes, null for no projection
        final int[] projection;
        // for every output field, the column index in the spec (to verify values)
        final int[] specColumns;
        final Spec spec;
        final long rows;
        final long logBytes;
        final List<double[]> samples = new ArrayList<>();
        long checksum = Long.MIN_VALUE;

        ReadConfig(
                String label,
                Table table,
                int[] projection,
                int[] specColumns,
                Spec spec,
                long rows,
                long logBytes) {
            this.label = label;
            this.table = table;
            this.projection = projection;
            this.specColumns = specColumns;
            this.spec = spec;
            this.rows = rows;
            this.logBytes = logBytes;
        }
    }

    private static long fieldChecksum(InternalRow row, int pos, Col c) {
        if (row.isNullAt(pos)) {
            return 31;
        }
        switch (c.kind) {
            case INT:
                return row.getInt(pos);
            case LONG:
            case ID:
                return row.getLong(pos);
            case DOUBLE:
                return Double.doubleToLongBits(row.getDouble(pos));
            case STR:
                {
                    BinaryString s = row.getString(pos);
                    int n = s.getSizeInBytes();
                    return n * 131L + s.byteAt(0) + 7L * s.byteAt(n - 1);
                }
            default:
                {
                    byte[] b = row.getBytes(pos);
                    return b.length * 131L + b[0] + 7L * b[b.length - 1];
                }
        }
    }

    private static void verifyField(InternalRow row, int pos, Col c, int colIdx, long offset) {
        Object expected = value(c, colIdx, offset);
        boolean ok;
        if (row.isNullAt(pos)) {
            ok = false;
        } else {
            switch (c.kind) {
                case INT:
                    ok = row.getInt(pos) == (Integer) expected;
                    break;
                case LONG:
                case ID:
                    ok = row.getLong(pos) == (Long) expected;
                    break;
                case DOUBLE:
                    ok = row.getDouble(pos) == (Double) expected;
                    break;
                case STR:
                    ok = row.getString(pos).toString().equals(expected.toString());
                    break;
                default:
                    ok = Arrays.equals(row.getBytes(pos), (byte[]) expected);
                    break;
            }
        }
        if (!ok) {
            throw new IllegalStateException(
                    "Wrong value at offset " + offset + " column " + c.name + " (pos " + pos + ")");
        }
    }

    /**
     * One full scan from offset 0 to {@code rows}. Returns {seconds, pollThreadCpuSeconds,
     * processCpuSeconds, checksum}. With {@code verify} every field of every row is compared with
     * the generator (untimed use only).
     */
    private static double[] scan(ReadConfig cfg, boolean verify) throws Exception {
        ThreadMXBean threads = ManagementFactory.getThreadMXBean();
        com.sun.management.OperatingSystemMXBean os =
                (com.sun.management.OperatingSystemMXBean)
                        ManagementFactory.getOperatingSystemMXBean();
        TableBucket tb = bucket(cfg.table);
        long count = 0;
        long checksum = 0;
        long expectedOffset = 0;
        int n = cfg.specColumns.length;
        Col[] cols = new Col[n];
        for (int i = 0; i < n; i++) {
            cols[i] = cfg.spec.cols.get(cfg.specColumns[i]);
        }
        Replica leader = cluster.waitAndGetLeaderReplica(tb);
        long fetch0 = leader.tableMetrics().totalFetchLogRequests().getCount();
        long cpu0 = threads.getCurrentThreadCpuTime();
        long proc0 = os.getProcessCpuTime();
        long start = System.nanoTime();
        LogScanner scanner =
                cfg.projection == null
                        ? cfg.table.newScan().createLogScanner()
                        : cfg.table.newScan().project(cfg.projection).createLogScanner();
        try {
            scanner.subscribe(0, 0L);
            long lastProgress = System.nanoTime();
            while (count < cfg.rows) {
                ScanRecords records = scanner.poll(Duration.ofMillis(1000));
                if (records.isEmpty()) {
                    if (System.nanoTime() - lastProgress > 60_000_000_000L) {
                        throw new IllegalStateException(
                                cfg.label + ": no progress for 60s at row " + count);
                    }
                    continue;
                }
                lastProgress = System.nanoTime();
                for (ScanRecord record : records.records(tb)) {
                    if (record.logOffset() != expectedOffset) {
                        throw new IllegalStateException(
                                cfg.label
                                        + ": expected offset "
                                        + expectedOffset
                                        + " but got "
                                        + record.logOffset());
                    }
                    InternalRow row = record.getRow();
                    if (row.getFieldCount() != n) {
                        throw new IllegalStateException(cfg.label + ": wrong field count");
                    }
                    if (verify) {
                        for (int i = 0; i < n; i++) {
                            verifyField(row, i, cols[i], cfg.specColumns[i], expectedOffset);
                        }
                    }
                    // touch the first and the last output field of every row
                    checksum += fieldChecksum(row, 0, cols[0]);
                    checksum = checksum * 31 + fieldChecksum(row, n - 1, cols[n - 1]);
                    expectedOffset++;
                    count++;
                }
            }
        } finally {
            readStats(scanner);
            scanner.close();
        }
        double seconds = (System.nanoTime() - start) / 1e9;
        double cpu = (threads.getCurrentThreadCpuTime() - cpu0) / 1e9;
        double proc = (os.getProcessCpuTime() - proc0) / 1e9;
        // fetch requests the leader saw for this table during the scan (with replication factor
        // 1 and no other reader these are the scanner's own)
        double fetches = leader.tableMetrics().totalFetchLogRequests().getCount() - fetch0;
        if (count != cfg.rows) {
            throw new IllegalStateException(cfg.label + ": read " + count + " rows");
        }
        if (cfg.checksum == Long.MIN_VALUE) {
            cfg.checksum = checksum;
        } else if (cfg.checksum != checksum) {
            throw new IllegalStateException(cfg.label + ": checksum changed between runs");
        }
        return new double[] {
            seconds, cpu, proc, fetches, LAST_STATS[0], LAST_STATS[1], LAST_STATS[2]
        };
    }

    private static double median(double[] v) {
        double[] s = v.clone();
        Arrays.sort(s);
        return s.length % 2 == 1 ? s[s.length / 2] : (s[s.length / 2 - 1] + s[s.length / 2]) / 2;
    }

    private static String stats(double[] v) {
        double[] s = v.clone();
        Arrays.sort(s);
        return String.format(
                Locale.ROOT, "median=%.0f\tmin=%.0f\tmax=%.0f", median(v), s[0], s[s.length - 1]);
    }

    /** Verifies every config once, then runs them round-robin: warm-up rounds, timed rounds. */
    private static void runReads(String scenario, List<ReadConfig> configs) throws Exception {
        for (ReadConfig cfg : configs) {
            scan(cfg, true);
            System.out.println("INFO verified all values of " + cfg.label);
        }
        for (int round = 0; round < WARMUP + REPS; round++) {
            for (ReadConfig cfg : configs) {
                double[] sample = scan(cfg, false);
                for (int extra = 1; extra < SCANS_PER_SAMPLE; extra++) {
                    double[] more = scan(cfg, false);
                    for (int i = 0; i < sample.length; i++) {
                        sample[i] += more[i];
                    }
                }
                for (int i = 0; i < sample.length; i++) {
                    // every figure is per scan
                    sample[i] /= SCANS_PER_SAMPLE;
                }
                if (round >= WARMUP) {
                    cfg.samples.add(sample);
                }
            }
        }
        for (ReadConfig cfg : configs) {
            int k = cfg.samples.size();
            double[] rowsPerSec = new double[k];
            double[] mbPerSec = new double[k];
            double[] pollCpuNs = new double[k];
            double[] procCpuNs = new double[k];
            double[] secs = new double[k];
            double[] fetches = new double[k];
            for (int i = 0; i < k; i++) {
                double[] s = cfg.samples.get(i);
                fetches[i] = s[3];
                secs[i] = s[0] * 1000;
                rowsPerSec[i] = cfg.rows / s[0];
                mbPerSec[i] = cfg.logBytes / 1e6 / s[0] * 100;
                pollCpuNs[i] = s[1] * 1e9 / cfg.rows;
                procCpuNs[i] = s[2] * 1e9 / cfg.rows;
            }
            System.out.printf(
                    Locale.ROOT,
                    "RESULT\tread\t%s\t%s\trows=%d\treps=%d\trowsPerSec\t%s\t"
                            + "logMBx100PerSec\t%s\tpollThreadCpuNsPerRow\t%s\t"
                            + "processCpuNsPerRow\t%s\trunMillis\t%s\tfetchRequestsPerScan\t%s\t"
                            + "scansPerSample=%d\tchecksum=%d%n",
                    scenario,
                    cfg.label,
                    cfg.rows,
                    k,
                    stats(rowsPerSec),
                    stats(mbPerSec),
                    stats(pollCpuNs),
                    stats(procCpuNs),
                    stats(secs),
                    stats(fetches),
                    SCANS_PER_SAMPLE,
                    cfg.checksum);
            printShipped(scenario, cfg);
        }
    }

    private static int[] concat(int[] a, int[] b) {
        int[] r = Arrays.copyOf(a, a.length + b.length);
        System.arraycopy(b, 0, r, a.length, b.length);
        return r;
    }

    private static int[] range(int n) {
        int[] r = new int[n];
        for (int i = 0; i < n; i++) {
            r[i] = i;
        }
        return r;
    }

    private static int[] fewBase(Spec spec) {
        // id plus a spread of base columns (at most 5)
        if (spec.baseCount <= 5) {
            return range(spec.baseCount);
        }
        int step = spec.baseCount / 5;
        return new int[] {0, step, 2 * step, 3 * step, 4 * step};
    }

    private static void checkSameChecksum(ReadConfig a, ReadConfig b) {
        if (a.checksum != b.checksum) {
            throw new IllegalStateException(
                    "checksums differ between " + a.label + " and " + b.label);
        }
        System.out.println("INFO same checksum: " + a.label + " == " + b.label);
    }

    // ------------------------------------------------------------------------------------------
    // mode: read (items 1, 2, 4)
    // ------------------------------------------------------------------------------------------

    private static void modeRead(String specName, long rows, int perCall) throws Exception {
        startCluster(1);
        Spec spec = spec(specName);
        Table cg = createTable(specName + "_cg", spec.schema(true, true));
        Table a = createTable(specName + "_a", spec.schema(false, false));
        Table b = createTable(specName + "_b", spec.schema(true, false));
        load(cg, spec, 2, rows);
        load(a, spec, 0, rows);
        load(b, spec, 1, rows);
        for (String group : spec.groups()) {
            double s = enrich(cg, spec, group, 0, rows, perCall);
            System.out.printf(
                    Locale.ROOT,
                    "INFO enriched %s rowsPerCall=%d in %.1fs (%.0f rows/s)%n",
                    group,
                    perCall,
                    s,
                    rows / s);
        }
        String scenario = specName + "/rows=" + rows + "/rowsPerCall=" + perCall;
        Map<String, DiskStats> cgStats = reportDisk(scenario + "/CG", cg, rows);
        long cgBytes = totalLogBytes(cgStats);
        long cgBaseBytes = cgStats.get("base").logBytes;
        long aBytes = totalLogBytes(reportDisk(scenario + "/A", a, rows));
        long bBytes = totalLogBytes(reportDisk(scenario + "/B", b, rows));
        System.out.printf(
                Locale.ROOT,
                "RESULT\tstorage\t%s\tcgBasePlusShadow=%d\tplainA=%d\tplainB=%d\t"
                        + "AplusB=%d\tcgOverAplusB=%.4f\tcgOverB=%.4f%n",
                scenario,
                cgBytes,
                aBytes,
                bBytes,
                aBytes + bBytes,
                cgBytes / (double) (aBytes + bBytes),
                cgBytes / (double) bBytes);

        int[] few = fewBase(spec);
        int[] allBase = spec.baseIndices();
        int[] allCols = range(spec.cols.size());
        int[] groupCols = new int[0];
        for (String group : spec.groups()) {
            groupCols = concat(groupCols, spec.groupIndices(group));
        }
        int[] fewPlusGroups = concat(few, groupCols);

        List<ReadConfig> configs = new ArrayList<>();
        // item 1: base-only projections, column-group table against plain table A
        ReadConfig aFew = new ReadConfig("A.project(fewBase)", a, few, few, spec, rows, aBytes);
        ReadConfig cgFew =
                new ReadConfig("CG.project(fewBase)", cg, few, few, spec, rows, cgBaseBytes);
        ReadConfig aAll =
                new ReadConfig("A.project(allBase)", a, allBase, allBase, spec, rows, aBytes);
        ReadConfig cgAll =
                new ReadConfig(
                        "CG.project(allBase)", cg, allBase, allBase, spec, rows, cgBaseBytes);
        ReadConfig aNone = new ReadConfig("A.noProjection", a, null, allBase, spec, rows, aBytes);
        // the base-only consumer that had to read table B in the two-table pipeline
        ReadConfig bFewBase = new ReadConfig("B.project(fewBase)", b, few, few, spec, rows, bBytes);
        ReadConfig bAllBase =
                new ReadConfig("B.project(allBase)", b, allBase, allBase, spec, rows, bBytes);
        // item 2: stitched reads against plain table B
        ReadConfig bProj =
                new ReadConfig(
                        "B.project(fewBase+groups)",
                        b,
                        fewPlusGroups,
                        fewPlusGroups,
                        spec,
                        rows,
                        bBytes);
        ReadConfig cgProj =
                new ReadConfig(
                        "CG.project(fewBase+groups)",
                        cg,
                        fewPlusGroups,
                        fewPlusGroups,
                        spec,
                        rows,
                        cgBytes);
        ReadConfig bStar = new ReadConfig("B.noProjection", b, null, allCols, spec, rows, bBytes);
        ReadConfig cgStar =
                new ReadConfig("CG.noProjection", cg, null, allCols, spec, rows, cgBytes);
        configs.addAll(
                Arrays.asList(
                        aFew, cgFew, aAll, cgAll, aNone, bFewBase, bAllBase, bProj, cgProj, bStar,
                        cgStar));
        if (spec.groups().size() > 1) {
            // one of two groups projected
            int[] one = concat(few, spec.groupIndices(spec.groups().get(0)));
            configs.add(new ReadConfig("B.project(fewBase+g1)", b, one, one, spec, rows, bBytes));
            configs.add(
                    new ReadConfig("CG.project(fewBase+g1)", cg, one, one, spec, rows, cgBytes));
        }
        runReads(scenario, configs);
        checkSameChecksum(aFew, cgFew);
        checkSameChecksum(aAll, cgAll);
        checkSameChecksum(bProj, cgProj);
        checkSameChecksum(bStar, cgStar);
        cg.close();
        a.close();
        b.close();
        stopCluster();
    }

    // ------------------------------------------------------------------------------------------
    // mode: batch (items 3, 4 and the single-replica part of 5)
    // ------------------------------------------------------------------------------------------

    private static void modeBatch(String specName, long rows, int[] perCalls) throws Exception {
        startCluster(1);
        Spec spec = spec(specName);
        Table b = createTable(specName + "_b", spec.schema(true, false));
        load(b, spec, 1, rows);
        String scenario = specName + "/rows=" + rows;
        long bBytes = totalLogBytes(reportDisk(scenario + "/B", b, rows));

        int[] few = fewBase(spec);
        int[] allCols = range(spec.cols.size());
        int[] groupCols = new int[0];
        for (String group : spec.groups()) {
            groupCols = concat(groupCols, spec.groupIndices(group));
        }
        int[] proj = concat(few, groupCols);

        List<ReadConfig> configs = new ArrayList<>();
        ReadConfig bProj =
                new ReadConfig("B.project(fewBase+groups)", b, proj, proj, spec, rows, bBytes);
        ReadConfig bStar = new ReadConfig("B.noProjection", b, null, allCols, spec, rows, bBytes);
        configs.add(bProj);
        configs.add(bStar);
        List<Table> tables = new ArrayList<>();
        for (int perCall : perCalls) {
            Table cg = createTable(specName + "_cg_" + perCall, spec.schema(true, true));
            tables.add(cg);
            load(cg, spec, 2, rows);
            for (String group : spec.groups()) {
                double s = enrich(cg, spec, group, 0, rows, perCall);
                System.out.printf(
                        Locale.ROOT,
                        "RESULT\tenrichLoad\t%s\tgroup=%s\trowsPerCall=%d\tseconds=%.2f\t"
                                + "rowsPerSec=%.0f\tcallsPerSec=%.0f%n",
                        scenario,
                        group,
                        perCall,
                        s,
                        rows / s,
                        rows / s / perCall);
            }
            long cgBytes =
                    totalLogBytes(reportDisk(scenario + "/CG.rowsPerCall=" + perCall, cg, rows));
            configs.add(
                    new ReadConfig(
                            "CG.rowsPerCall=" + perCall + ".project(fewBase+groups)",
                            cg,
                            proj,
                            proj,
                            spec,
                            rows,
                            cgBytes));
            configs.add(
                    new ReadConfig(
                            "CG.rowsPerCall=" + perCall + ".noProjection",
                            cg,
                            null,
                            allCols,
                            spec,
                            rows,
                            cgBytes));
        }
        runReads(scenario, configs);
        for (int i = 2; i < configs.size(); i += 2) {
            checkSameChecksum(bProj, configs.get(i));
            checkSameChecksum(bStar, configs.get(i + 1));
        }
        for (Table t : tables) {
            t.close();
        }
        b.close();
        stopCluster();
    }

    // ------------------------------------------------------------------------------------------
    // mode: write (item 5)
    // ------------------------------------------------------------------------------------------

    private static void printWrite(String scenario, String label, long rowsPerRep, double[] secs) {
        double[] rate = new double[secs.length];
        for (int i = 0; i < secs.length; i++) {
            rate[i] = rowsPerRep / secs[i];
        }
        double[] millis = new double[secs.length];
        for (int i = 0; i < secs.length; i++) {
            millis[i] = secs[i] * 1000;
        }
        System.out.printf(
                Locale.ROOT,
                "RESULT\twrite\t%s\t%s\trowsPerRep=%d\treps=%d\trowsPerSec\t%s\trunMillis\t%s%n",
                scenario,
                label,
                rowsPerRep,
                secs.length,
                stats(rate),
                stats(millis));
    }

    private static void modeWrite(int rf, String specName, long chunk) throws Exception {
        startCluster(rf);
        Spec spec = spec(specName);
        String scenario = specName + "/rf=" + rf;
        int reps = Integer.parseInt(System.getProperty("bench.writeReps", "5"));
        int warm = 1;
        long total = chunk * (warm + reps);

        // normal batched appends: plain A (base columns), plain B (all columns), and the base
        // part of a column-group table; round-robin so that drift hits all three alike
        Table a = createTable(specName + "_a", spec.schema(false, false));
        Table b = createTable(specName + "_b", spec.schema(true, false));
        Table cgBase = createTable(specName + "_cgbase", spec.schema(true, true));
        double[] aSecs = new double[reps];
        double[] bSecs = new double[reps];
        double[] cSecs = new double[reps];
        for (int r = 0; r < warm + reps; r++) {
            long from = r * chunk;
            // -Dbench.writeCgFirst=true: column-group table first, to expose position effects
            boolean cgFirst =
                    Boolean.parseBoolean(System.getProperty("bench.writeCgFirst", "false"));
            double sc = cgFirst ? appendRows(cgBase, spec, 2, from, from + chunk) : 0;
            double sa = appendRows(a, spec, 0, from, from + chunk);
            double sb = appendRows(b, spec, 1, from, from + chunk);
            if (!cgFirst) {
                sc = appendRows(cgBase, spec, 2, from, from + chunk);
            }
            if (r >= warm) {
                aSecs[r - warm] = sa;
                bSecs[r - warm] = sb;
                cSecs[r - warm] = sc;
            }
        }
        printWrite(scenario, "append plain A (base columns)", chunk, aSecs);
        printWrite(scenario, "append plain B (all columns)", chunk, bSecs);
        printWrite(scenario, "append column-group table (base part)", chunk, cSecs);
        reportDisk(scenario + "/A", a, total);
        reportDisk(scenario + "/B", b, total);
        reportDisk(scenario + "/CGbase", cgBase, total);

        String group = spec.groups().get(0);
        int[] perCalls = {1, 10, 100, 1000};
        for (int perCall : perCalls) {
            // rows per timed repetition: enough calls to last, bounded for the 1-row case
            long targetCalls = perCall <= 10 ? 20_000L : (perCall <= 100 ? 5_000L : 1_000L);
            long rowsPerRep = Math.min(chunk, perCall * targetCalls);
            long need = rowsPerRep * (warm + reps);
            Table cg = createTable(specName + "_cg_" + perCall, spec.schema(true, true));
            load(cg, spec, 2, need);
            double[] secs = new double[reps];
            for (int r = 0; r < warm + reps; r++) {
                double s = enrich(cg, spec, group, r * rowsPerRep, (r + 1) * rowsPerRep, perCall);
                if (r >= warm) {
                    secs[r - warm] = s;
                }
            }
            printWrite(scenario, "appendColumns sync rowsPerCall=" + perCall, rowsPerRep, secs);
            reportDisk(scenario + "/CG.rowsPerCall=" + perCall, cg, need);
            cg.close();
            admin.dropTable(TablePath.of(DB, specName + "_cg_" + perCall), false).get();

            // the same with 16 calls handed to the writer before it is flushed and awaited: the
            // writer sends them as one batch (before it batched, they were 16 requests in flight)
            Table cgp = createTable(specName + "_cgp_" + perCall, spec.schema(true, true));
            load(cgp, spec, 2, need);
            try {
                double[] psecs = new double[reps];
                for (int r = 0; r < warm + reps; r++) {
                    double s =
                            enrichPipelined(
                                    cgp,
                                    spec,
                                    group,
                                    r * rowsPerRep,
                                    (r + 1) * rowsPerRep,
                                    perCall,
                                    16);
                    if (r >= warm) {
                        psecs[r - warm] = s;
                    }
                }
                printWrite(
                        scenario,
                        "appendColumns 16-calls-per-flush rowsPerCall=" + perCall,
                        rowsPerRep,
                        psecs);
            } catch (Exception e) {
                Throwable cause = e.getCause() == null ? e : e.getCause();
                System.out.println(
                        "RESULT\twrite\t"
                                + scenario
                                + "\tappendColumns 16-calls-per-flush rowsPerCall="
                                + perCall
                                + "\tFAILED\t"
                                + cause);
            }
            cgp.close();
            admin.dropTable(TablePath.of(DB, specName + "_cgp_" + perCall), false).get();
            Thread.sleep(3000);
        }
        // the batching writer as an enrichment job uses it: rows handed over one call at a time,
        // nothing awaited per call, one flush per repetition
        for (int perCall : new int[] {1, 1000}) {
            long need = chunk * (warm + reps);
            String name = specName + "_cgb_" + perCall;
            Table cgb = createTable(name, spec.schema(true, true));
            load(cgb, spec, 2, need);
            double[] secs = new double[reps];
            for (int r = 0; r < warm + reps; r++) {
                double s = enrichBatched(cgb, spec, group, r * chunk, (r + 1) * chunk, perCall);
                if (r >= warm) {
                    secs[r - warm] = s;
                }
            }
            printWrite(scenario, "appendColumns batched rowsPerCall=" + perCall, chunk, secs);
            reportDisk(scenario + "/CG.batched.rowsPerCall=" + perCall, cgb, need);
            cgb.close();
            admin.dropTable(TablePath.of(DB, name), false).get();
        }
        a.close();
        b.close();
        cgBase.close();
        stopCluster();
    }

    private static double enrichPipelined(
            Table table, Spec spec, String group, long from, long to, int perCall, int window)
            throws Exception {
        int[] idx = spec.groupIndices(group);
        TableBucket tb = bucket(table);
        AppendWriter writer = table.newAppend().createWriter();
        List<List<InternalRow>> calls = new ArrayList<>();
        for (long o = from; o < to; o += perCall) {
            List<InternalRow> rows = new ArrayList<>(perCall);
            for (long r = o; r < Math.min(to, o + perCall); r++) {
                rows.add(groupRow(spec, idx, r));
            }
            calls.add(rows);
        }
        long start = System.nanoTime();
        long o = from;
        List<CompletableFuture<AppendColumnsResult>> inFlight = new ArrayList<>();
        for (List<InternalRow> rows : calls) {
            inFlight.add(writer.appendColumns(group, tb, o, rows));
            o += rows.size();
            if (inFlight.size() == window) {
                writer.flush();
                for (CompletableFuture<AppendColumnsResult> f : inFlight) {
                    f.get();
                }
                inFlight.clear();
            }
        }
        writer.flush();
        for (CompletableFuture<AppendColumnsResult> f : inFlight) {
            f.get();
        }
        return (System.nanoTime() - start) / 1e9;
    }

    /**
     * Enriches offsets [from, to) of one group through the batching writer: {@code perCall} rows
     * per appendColumns call, no call awaited, one flush at the end. The writer decides the shadow
     * batches (client.writer.batch-size and batch-timeout). Returns the seconds from the first call
     * to the acknowledgement of the last row.
     */
    private static double enrichBatched(
            Table table, Spec spec, String group, long from, long to, int perCall)
            throws Exception {
        int[] idx = spec.groupIndices(group);
        TableBucket tb = bucket(table);
        AppendWriter writer = table.newAppend().createWriter();
        double seconds = 0;
        long slab = Math.max(perCall, 50_000);
        for (long s = from; s < to; s += slab) {
            long slabEnd = Math.min(to, s + slab);
            List<List<InternalRow>> calls = new ArrayList<>();
            for (long o = s; o < slabEnd; o += perCall) {
                List<InternalRow> rows = new ArrayList<>(perCall);
                for (long r = o; r < Math.min(slabEnd, o + perCall); r++) {
                    rows.add(groupRow(spec, idx, r));
                }
                calls.add(rows);
            }
            List<CompletableFuture<AppendColumnsResult>> results = new ArrayList<>(calls.size());
            long start = System.nanoTime();
            long o = s;
            for (List<InternalRow> rows : calls) {
                results.add(writer.appendColumns(group, tb, o, rows));
                o += rows.size();
            }
            writer.flush();
            seconds += (System.nanoTime() - start) / 1e9;
            for (CompletableFuture<AppendColumnsResult> result : results) {
                // fails the run if a row was not acknowledged
                result.get();
            }
        }
        return seconds;
    }

    // ------------------------------------------------------------------------------------------
    // mode: gate (item 6)
    // ------------------------------------------------------------------------------------------

    private static void fetchRate(String label, Table table, int[] projection, long expectRows)
            throws Exception {
        com.sun.management.OperatingSystemMXBean os =
                (com.sun.management.OperatingSystemMXBean)
                        ManagementFactory.getOperatingSystemMXBean();
        Replica leader = cluster.waitAndGetLeaderReplica(bucket(table));
        LogScanner scanner = table.newScan().project(projection).createLogScanner();
        try {
            scanner.subscribe(0, 0L);
            long count = 0;
            long deadline = System.currentTimeMillis() + 60_000;
            while (count < expectRows && System.currentTimeMillis() < deadline) {
                count += scanner.poll(Duration.ofMillis(200)).count();
            }
            if (count != expectRows) {
                throw new IllegalStateException(label + ": read " + count + " rows");
            }
            // caught up: poll for a fixed window and count the fetch requests the leader sees
            int windows = 5;
            double[] perSec = new double[windows];
            double[] cpuPct = new double[windows];
            long extra = 0;
            for (int w = 0; w < windows; w++) {
                long c0 = leader.tableMetrics().totalFetchLogRequests().getCount();
                long p0 = os.getProcessCpuTime();
                long t0 = System.nanoTime();
                while (System.nanoTime() - t0 < 5_000_000_000L) {
                    extra += scanner.poll(Duration.ofMillis(200)).count();
                }
                double secs = (System.nanoTime() - t0) / 1e9;
                perSec[w] = (leader.tableMetrics().totalFetchLogRequests().getCount() - c0) / secs;
                cpuPct[w] = (os.getProcessCpuTime() - p0) / 1e9 / secs * 100;
            }
            System.out.printf(
                    Locale.ROOT,
                    "RESULT\tgate\t%s\twindows=%d x 5s\tfetchRequestsPerSec\t%s\t"
                            + "processCpuPercentOfOneCore\t%s\trowsReturnedWhileWaiting=%d%n",
                    label,
                    windows,
                    stats(perSec),
                    stats(cpuPct),
                    extra);
        } finally {
            scanner.close();
        }
    }

    /**
     * Wake-up latency of a reader that waits at the end of what it may read: the reader polls until
     * it is caught up, one more poll leaves a fetch request waiting in the server, then {@code
     * write} makes {@code newRows} rows readable and the time until the reader has them is taken,
     * from just before the write call.
     */
    private static void wakeLatency(
            String label,
            Table table,
            int[] projection,
            long caughtUpRows,
            int newRows,
            java.util.concurrent.Callable<Void> write)
            throws Exception {
        LogScanner scanner = table.newScan().project(projection).createLogScanner();
        try {
            scanner.subscribe(0, 0L);
            long count = 0;
            long deadline = System.currentTimeMillis() + 60_000;
            while (count < caughtUpRows && System.currentTimeMillis() < deadline) {
                count += scanner.poll(Duration.ofMillis(200)).count();
            }
            if (count != caughtUpRows) {
                throw new IllegalStateException(label + ": read " + count + " rows");
            }
            int warm = 5;
            int n = 40;
            double[] total = new double[n];
            double[] afterAck = new double[n];
            for (int i = 0; i < warm + n; i++) {
                // leaves a fetch request waiting in the server
                if (scanner.poll(Duration.ofMillis(120)).count() != 0) {
                    throw new IllegalStateException(label + ": rows while waiting");
                }
                long t0 = System.nanoTime();
                write.call();
                long t1 = System.nanoTime();
                int got = 0;
                while (got < newRows) {
                    got += scanner.poll(Duration.ofMillis(2000)).count();
                    if (System.nanoTime() - t0 > 30_000_000_000L) {
                        throw new IllegalStateException(label + ": no rows 30s after the write");
                    }
                }
                long t2 = System.nanoTime();
                if (got != newRows) {
                    throw new IllegalStateException(label + ": got " + got + " rows");
                }
                if (i >= warm) {
                    total[i - warm] = (t2 - t0) / 1e3;
                    afterAck[i - warm] = (t2 - t1) / 1e3;
                }
            }
            System.out.printf(
                    Locale.ROOT,
                    "RESULT\twake\t%s\tsamples=%d\tmicrosFromWriteCallToRows\t%s\t"
                            + "microsFromWriteAckToRows\t%s%n",
                    label,
                    n,
                    stats(total),
                    stats(afterAck));
        } finally {
            scanner.close();
        }
    }

    // ------------------------------------------------------------------------------------------
    // mode: wire (what one fetch response carries, read with the raw gateway)
    // ------------------------------------------------------------------------------------------

    /**
     * Reads the table from offset 0 to {@code rows} with raw fetch requests (no projection), as the
     * scanner does: the next request starts where the usable rows of the response end. Counts the
     * bytes and rows shipped in the base stream and in the group streams against the rows a reader
     * can use (those covered by the base stream and by every group stream). Like the scanner, it
     * keeps the rows it could not use, of the base stream and of each group stream, and announces
     * them in the next request ({@code base_held_end_offset}, {@code column_groups_held}); {@code
     * -Dbench.wireNoHold=true} reads as a reader that keeps nothing.
     */
    private static void wire(
            String label, Table table, List<String> groups, long rows, int maxBytesForBucket)
            throws Exception {
        TableBucket tb = bucket(table);
        TablePath path = table.getTableInfo().getTablePath();
        int leader = cluster.waitAndGetLeader(tb);
        org.apache.fluss.rpc.gateway.TabletServerGateway gateway =
                cluster.newTabletServerClientForNode(leader);
        long offset = 0;
        long responses = 0;
        long empty = 0;
        long baseBytes = 0;
        long groupBytes = 0;
        long baseRows = 0;
        long groupRows = 0;
        long baseBatches = 0;
        long groupBatches = 0;
        long baseRowsBeyondUsable = 0;
        boolean hold = !Boolean.parseBoolean(System.getProperty("bench.wireNoHold"));
        long heldEnd = -1;
        java.util.Map<String, Long> groupHeldEnds = new java.util.HashMap<>();
        long start = System.nanoTime();
        while (offset < rows) {
            org.apache.fluss.rpc.messages.FetchLogRequest request =
                    new org.apache.fluss.rpc.messages.FetchLogRequest()
                            .setFollowerServerId(-1)
                            .setMaxBytes(16 * 1024 * 1024)
                            .setMinBytes(1)
                            .setMaxWaitMs(500);
            org.apache.fluss.rpc.messages.PbFetchLogReqForTable tableReq =
                    request.addTablesReq()
                            .setTableId(tb.getTableId())
                            .setProjectionPushdownEnabled(false);
            org.apache.fluss.rpc.messages.PbFetchLogReqForBucket bucketReq =
                    tableReq.addBucketsReq()
                            .setBucketId(0)
                            .setFetchOffset(offset)
                            .setMaxFetchBytes(maxBytesForBucket);
            boolean holding = hold && heldEnd > offset;
            if (holding) {
                bucketReq.setBaseHeldEndOffset(heldEnd);
            }
            if (hold) {
                for (java.util.Map.Entry<String, Long> held : groupHeldEnds.entrySet()) {
                    if (held.getValue() > offset) {
                        bucketReq
                                .addColumnGroupsHeld()
                                .setGroupName(held.getKey())
                                .setHeldEndOffset(held.getValue());
                    }
                }
            }
            org.apache.fluss.rpc.messages.FetchLogResponse response =
                    gateway.fetchLog(request).get();
            org.apache.fluss.shaded.netty4.io.netty.buffer.ByteBuf buf =
                    response.getParsedByteBuf();
            try {
                org.apache.fluss.rpc.entity.FetchLogResultForBucket result =
                        org.apache.fluss.rpc.util.CommonRpcMessageUtils.getFetchLogResultForBucket(
                                tb, path, response.getTablesRespAt(0).getBucketsRespAt(0));
                if (result.failed()) {
                    throw new IllegalStateException(label + ": " + result.getErrorMessage());
                }
                responses++;
                long baseEnd = holding ? heldEnd : offset;
                long respBaseRows = 0;
                for (LogRecordBatch batch : result.recordsOrEmpty().batches()) {
                    baseBatches++;
                    baseBytes += batch.sizeInBytes();
                    respBaseRows += batch.getRecordCount();
                    baseEnd = Math.max(baseEnd, batch.nextLogOffset());
                }
                baseRows += respBaseRows;
                long usableEnd = baseEnd;
                if (!hold) {
                    groupHeldEnds.clear();
                }
                for (org.apache.fluss.rpc.entity.ColumnGroupFetchResult group :
                        result.columnGroups().values()) {
                    long groupEnd =
                            hold
                                    ? Math.max(
                                            offset,
                                            groupHeldEnds.getOrDefault(group.getGroupName(), -1L))
                                    : offset;
                    for (LogRecordBatch batch : group.getRecords().batches()) {
                        groupBatches++;
                        groupBytes += batch.sizeInBytes();
                        groupRows += batch.getRecordCount();
                        groupEnd = Math.max(groupEnd, batch.nextLogOffset());
                    }
                    groupHeldEnds.put(group.getGroupName(), groupEnd);
                }
                // rows are usable up to the least end over the base and every group; a group
                // that is not in the response ends where the rows held of it end
                for (String group : groups) {
                    usableEnd =
                            Math.min(
                                    usableEnd,
                                    Math.max(offset, groupHeldEnds.getOrDefault(group, -1L)));
                }
                baseRowsBeyondUsable += Math.max(0, baseEnd - usableEnd);
                heldEnd = baseEnd;
                if (usableEnd <= offset) {
                    empty++;
                    if (empty > 10_000) {
                        throw new IllegalStateException(label + ": no progress at " + offset);
                    }
                }
                offset = Math.max(offset, usableEnd);
            } finally {
                if (buf != null) {
                    buf.release();
                }
            }
        }
        double seconds = (System.nanoTime() - start) / 1e9;
        System.out.printf(
                Locale.ROOT,
                "RESULT\twire\t%s\tmaxBytesForBucket=%d\trowsUsed=%d\tresponses=%d\t"
                        + "responsesWithoutProgress=%d\trowsUsedPerResponse=%.1f\t"
                        + "baseBytesShipped=%d\tbaseRowsShipped=%d\tbaseBatchesShipped=%d\t"
                        + "baseRowsShippedPerRowUsed=%.3f\tbaseRowsBeyondUsableEnd=%d\t"
                        + "groupBytesShipped=%d\tgroupRowsShipped=%d\tgroupBatchesShipped=%d\t"
                        + "groupRowsShippedPerRowUsed=%.3f\tbytesPerResponse=%.0f\t"
                        + "seconds=%.2f%n",
                label,
                maxBytesForBucket,
                offset,
                responses,
                empty,
                offset / (double) responses,
                baseBytes,
                baseRows,
                baseBatches,
                baseRows / (double) offset,
                baseRowsBeyondUsable,
                groupBytes,
                groupRows,
                groupBatches,
                groupRows / (double) offset,
                (baseBytes + groupBytes) / (double) responses,
                seconds);
    }

    private static void modeWire(String specName, long rows, int perCall) throws Exception {
        startCluster(1);
        Spec spec = spec(specName);
        Table cg = createTable(specName + "_cg", spec.schema(true, true));
        Table b = createTable(specName + "_b", spec.schema(true, false));
        load(cg, spec, 2, rows);
        load(b, spec, 1, rows);
        for (String group : spec.groups()) {
            enrich(cg, spec, group, 0, rows, perCall);
        }
        String scenario = specName + "/rows=" + rows + "/rowsPerCall=" + perCall;
        reportDisk(scenario + "/CG", cg, rows);
        reportDisk(scenario + "/B", b, rows);
        for (int maxBytes : new int[] {1024 * 1024, 8 * 1024 * 1024}) {
            wire(scenario + "/B", b, new ArrayList<String>(), rows, maxBytes);
            wire(scenario + "/CG", cg, spec.groups(), rows, maxBytes);
        }
        cg.close();
        b.close();
        stopCluster();
    }

    // ------------------------------------------------------------------------------------------
    // mode: filter (record batch filter pushed down on a base column, with batch statistics)
    // ------------------------------------------------------------------------------------------

    /**
     * One scan from offset 0 with the batch filter {@code lo <= id < hi}, until every row of that
     * range was returned. The filter works on whole batches, so rows outside the range come back
     * from the batches at its edges; they are counted, not used. Every row returned must be in
     * offset order, the rows of the range must come without a gap, and with {@code verify} every
     * field is compared with the generator. Returns {seconds, pollThreadCpuSeconds,
     * processCpuSeconds, fetchRequests, baseRowsReceived, groupRowsReceived, rowsReturned,
     * checksumOfRowsInRange}.
     */
    private static double[] filterScan(
            String label,
            Table table,
            int[] projection,
            Spec spec,
            org.apache.fluss.predicate.Predicate filter,
            long lo,
            long hi,
            long[] sparse,
            boolean verify)
            throws Exception {
        ThreadMXBean threads = ManagementFactory.getThreadMXBean();
        com.sun.management.OperatingSystemMXBean os =
                (com.sun.management.OperatingSystemMXBean)
                        ManagementFactory.getOperatingSystemMXBean();
        TableBucket tb = bucket(table);
        int n = projection.length;
        Col[] cols = new Col[n];
        for (int i = 0; i < n; i++) {
            cols[i] = spec.cols.get(projection[i]);
        }
        long matched = 0;
        long returned = 0;
        long checksum = 0;
        long lastOffset = -1;
        Replica leader = cluster.waitAndGetLeaderReplica(tb);
        long fetch0 = leader.tableMetrics().totalFetchLogRequests().getCount();
        // base-log bytes the server put in fetch responses (the counter leaves out the bytes of
        // column groups); server-wide, and this scanner is the only reader
        org.apache.fluss.metrics.Counter bytesOut =
                leader.tableMetrics().getServerMetricGroup().bytesOut();
        long bytes0 = bytesOut.getCount();
        long cpu0 = threads.getCurrentThreadCpuTime();
        long proc0 = os.getProcessCpuTime();
        long start = System.nanoTime();
        LogScanner scanner = table.newScan().project(projection).filter(filter).createLogScanner();
        try {
            scanner.subscribe(0, 0L);
            long lastProgress = System.nanoTime();
            // sparse = {period, width, start}: the rows with start <= offset % period < start +
            // width, below hi, instead of one range
            long target = sparse == null ? hi - lo : hi / sparse[0] * sparse[1];
            while (matched < target) {
                ScanRecords records = scanner.poll(Duration.ofMillis(1000));
                if (records.isEmpty()) {
                    if (System.nanoTime() - lastProgress > 60_000_000_000L) {
                        throw new IllegalStateException(
                                label + ": no progress for 60s after offset " + lastOffset);
                    }
                    continue;
                }
                lastProgress = System.nanoTime();
                for (ScanRecord record : records.records(tb)) {
                    long offset = record.logOffset();
                    if (offset <= lastOffset) {
                        throw new IllegalStateException(
                                label + ": offset " + offset + " after " + lastOffset);
                    }
                    lastOffset = offset;
                    InternalRow row = record.getRow();
                    // the id column (first field) holds the offset
                    if (row.getFieldCount() != n || row.getLong(0) != offset) {
                        throw new IllegalStateException(label + ": wrong row at " + offset);
                    }
                    if (verify) {
                        for (int i = 0; i < n; i++) {
                            verifyField(row, i, cols[i], projection[i], offset);
                        }
                    }
                    returned++;
                    boolean inRange =
                            sparse == null
                                    ? offset >= lo && offset < hi
                                    : offset < hi
                                            && offset % sparse[0] >= sparse[2]
                                            && offset % sparse[0] < sparse[2] + sparse[1];
                    long next =
                            sparse == null
                                    ? lo + matched
                                    : matched / sparse[1] * sparse[0]
                                            + sparse[2]
                                            + matched % sparse[1];
                    if (inRange) {
                        if (offset != next) {
                            throw new IllegalStateException(
                                    label
                                            + ": rows of the range skipped, expected "
                                            + next
                                            + " but got "
                                            + offset);
                        }
                        matched++;
                        checksum += fieldChecksum(row, 0, cols[0]);
                        checksum = checksum * 31 + fieldChecksum(row, n - 1, cols[n - 1]);
                    }
                }
            }
        } finally {
            readStats(scanner);
            scanner.close();
        }
        double seconds = (System.nanoTime() - start) / 1e9;
        double cpu = (threads.getCurrentThreadCpuTime() - cpu0) / 1e9;
        double proc = (os.getProcessCpuTime() - proc0) / 1e9;
        double fetches = leader.tableMetrics().totalFetchLogRequests().getCount() - fetch0;
        return new double[] {
            seconds,
            cpu,
            proc,
            fetches,
            LAST_STATS[0],
            LAST_STATS[1],
            returned,
            bytesOut.getCount() - bytes0,
            checksum
        };
    }

    private static final class FilterConfig {
        final String label;
        final Table table;
        final int[] projection;
        final List<double[]> samples = new ArrayList<>();
        double checksum = Double.NaN;

        FilterConfig(String label, Table table, int[] projection) {
            this.label = label;
            this.table = table;
            this.projection = projection;
        }
    }

    /**
     * Tables with batch statistics on {@code id} (monotonic, so batches are prunable); for each of
     * three ranges holding a tenth of the rows (the last, the first and the middle tenth), the
     * filtered scans: column-group table projecting a group against plain table B, and column-group
     * table base-only against plain table A.
     */
    private static void modeFilter(String specName, long rows, int perCall) throws Exception {
        if (System.getProperty("bench.statsColumns") == null) {
            System.setProperty("bench.statsColumns", "id");
        }
        startCluster(1);
        Spec spec = spec(specName);
        Table cg = createTable(specName + "_cg", spec.schema(true, true));
        Table a = createTable(specName + "_a", spec.schema(false, false));
        Table b = createTable(specName + "_b", spec.schema(true, false));
        load(cg, spec, 2, rows);
        load(a, spec, 0, rows);
        load(b, spec, 1, rows);
        for (String group : spec.groups()) {
            enrich(cg, spec, group, 0, rows, perCall);
        }
        String scenario = specName + "/rows=" + rows + "/rowsPerCall=" + perCall;
        reportDisk(scenario + "/CG", cg, rows);
        reportDisk(scenario + "/A", a, rows);
        reportDisk(scenario + "/B", b, rows);
        int[] few = fewBase(spec);
        int[] fewPlusGroups = few;
        for (String group : spec.groups()) {
            fewPlusGroups = concat(fewPlusGroups, spec.groupIndices(group));
        }
        long tenth = rows / 10;
        List<String> shapes =
                new ArrayList<>(Arrays.asList("last10pct", "first10pct", "middle10pct"));
        long[] los = {rows - tenth, 0, rows / 2 - tenth / 2};
        // -Dbench.filterSparse=period,width,start[;period,width,start...]: many short ranges
        List<long[]> sparseShapes = new ArrayList<>();
        for (String one : System.getProperty("bench.filterSparse", "").split(";")) {
            if (!one.isEmpty()) {
                String[] parts = one.split(",");
                sparseShapes.add(
                        new long[] {
                            Long.parseLong(parts[0]),
                            Long.parseLong(parts[1]),
                            Long.parseLong(parts[2])
                        });
                shapes.add("sparse(" + one + ")");
            }
        }
        if (Boolean.parseBoolean(System.getProperty("bench.filterSparseOnly", "false"))) {
            shapes.subList(0, 3).clear();
        }
        for (int shape = 0; shape < shapes.size(); shape++) {
            boolean contiguous = !shapes.get(shape).startsWith("sparse");
            final long[] sparse =
                    contiguous
                            ? null
                            : sparseShapes.get(shape - (shapes.size() - sparseShapes.size()));
            long lo = contiguous ? los[shape] : 0;
            long hi = contiguous ? lo + tenth : rows;
            long inRangeRows = contiguous ? tenth : rows / sparse[0] * sparse[1];
            List<FilterConfig> configs = new ArrayList<>();
            configs.add(new FilterConfig("B.project(fewBase+groups)", b, fewPlusGroups));
            configs.add(new FilterConfig("CG.project(fewBase+groups)", cg, fewPlusGroups));
            configs.add(new FilterConfig("A.project(fewBase)", a, few));
            configs.add(new FilterConfig("CG.project(fewBase)", cg, few));
            for (int round = -1; round < WARMUP + REPS; round++) {
                for (FilterConfig cfg : configs) {
                    org.apache.fluss.predicate.PredicateBuilder builder =
                            new org.apache.fluss.predicate.PredicateBuilder(
                                    cfg.table.getTableInfo().getRowType());
                    org.apache.fluss.predicate.Predicate filter;
                    if (contiguous) {
                        filter =
                                org.apache.fluss.predicate.PredicateBuilder.and(
                                        builder.greaterOrEqual(0, lo), builder.lessThan(0, hi));
                    } else {
                        List<org.apache.fluss.predicate.Predicate> ranges = new ArrayList<>();
                        for (long from = sparse[2]; from < rows; from += sparse[0]) {
                            ranges.add(
                                    org.apache.fluss.predicate.PredicateBuilder.and(
                                            builder.greaterOrEqual(0, from),
                                            builder.lessThan(0, from + sparse[1])));
                        }
                        filter = org.apache.fluss.predicate.PredicateBuilder.or(ranges);
                    }
                    int scans = round < 0 ? 1 : SCANS_PER_SAMPLE;
                    double[] sample = null;
                    for (int i = 0; i < scans; i++) {
                        double[] one =
                                filterScan(
                                        cfg.label,
                                        cfg.table,
                                        cfg.projection,
                                        spec,
                                        filter,
                                        lo,
                                        hi,
                                        sparse,
                                        round < 0);
                        if (Double.isNaN(cfg.checksum)) {
                            cfg.checksum = one[8];
                        } else if (cfg.checksum != one[8]) {
                            throw new IllegalStateException(cfg.label + ": checksum changed");
                        }
                        if (sample == null) {
                            sample = one;
                        } else {
                            for (int j = 0; j < 8; j++) {
                                sample[j] += one[j];
                            }
                        }
                    }
                    for (int j = 0; j < 8; j++) {
                        sample[j] /= scans;
                    }
                    if (round >= WARMUP) {
                        cfg.samples.add(sample);
                    }
                }
            }
            if (configs.get(0).checksum != configs.get(1).checksum
                    || configs.get(2).checksum != configs.get(3).checksum) {
                throw new IllegalStateException("checksums differ for " + shapes.get(shape));
            }
            for (FilterConfig cfg : configs) {
                int k = cfg.samples.size();
                double[][] v = new double[8][k];
                double[] rowsPerSec = new double[k];
                for (int i = 0; i < k; i++) {
                    for (int j = 0; j < 8; j++) {
                        v[j][i] = cfg.samples.get(i)[j];
                    }
                    rowsPerSec[i] = inRangeRows / v[0][i];
                    v[0][i] *= 1e6;
                    v[1][i] *= 1e6;
                    v[2][i] *= 1e6;
                }
                System.out.printf(
                        Locale.ROOT,
                        "RESULT\tfilter\t%s\t%s\t%s\trowsInRange=%d\treps=%d\t"
                                + "rowsInRangePerSec\t%s\tscanMicros\t%s\tpollCpuMicros\t%s\t"
                                + "processCpuMicros\t%s\tfetchRequests\t%s\trowsReturned\t%s\t"
                                + "baseRowsReceived\t%s\tgroupRowsReceived\t%s\tserverBytesOut\t%s%n",
                        scenario,
                        shapes.get(shape),
                        cfg.label,
                        inRangeRows,
                        k,
                        stats(rowsPerSec),
                        stats(v[0]),
                        stats(v[1]),
                        stats(v[2]),
                        stats(v[3]),
                        stats(v[6]),
                        stats(v[4]),
                        stats(v[5]),
                        stats(v[7]));
            }
        }
        cg.close();
        a.close();
        b.close();
        stopCluster();
    }

    // ------------------------------------------------------------------------------------------
    // mode: mem (peak buffer use of the JVM while one table is scanned; one JVM per table)
    // ------------------------------------------------------------------------------------------

    /**
     * Scans one table (the column-group table or plain table B) with and without projection while a
     * sampler records the peak of the JVM's buffer use every millisecond: direct memory tracked by
     * the shaded Netty, the NIO direct buffer pool, and the heap in use. The cluster shares the
     * JVM, so the figures are compared between a run with {@code cg} and a run with {@code b}.
     */
    private static void modeMem(String specName, long rows, int perCall, String which)
            throws Exception {
        startCluster(1);
        Spec spec = spec(specName);
        boolean isCg = "cg".equals(which);
        Table t = createTable(specName + "_" + which, spec.schema(true, isCg));
        load(t, spec, isCg ? 2 : 1, rows);
        if (isCg) {
            for (String group : spec.groups()) {
                enrich(t, spec, group, 0, rows, perCall);
            }
        }
        String scenario = specName + "/rows=" + rows + "/rowsPerCall=" + perCall + "/" + which;
        int[] few = fewBase(spec);
        int[] allCols = range(spec.cols.size());
        int[] groupCols = new int[0];
        for (String group : spec.groups()) {
            groupCols = concat(groupCols, spec.groupIndices(group));
        }
        int[] proj = concat(few, groupCols);
        ReadConfig[] configs = {
            new ReadConfig("project(fewBase+groups)", t, proj, proj, spec, rows, 0),
            new ReadConfig("noProjection", t, null, allCols, spec, rows, 0)
        };
        java.lang.management.BufferPoolMXBean nioDirect = null;
        for (java.lang.management.BufferPoolMXBean pool :
                ManagementFactory.getPlatformMXBeans(java.lang.management.BufferPoolMXBean.class)) {
            if ("direct".equals(pool.getName())) {
                nioDirect = pool;
            }
        }
        final java.lang.management.BufferPoolMXBean nio = nioDirect;
        for (ReadConfig cfg : configs) {
            scan(cfg, false);
            scan(cfg, false);
            System.gc();
            Thread.sleep(500);
            final long[] peak = new long[3];
            final long[] floor = {
                org.apache.fluss.shaded.netty4.io.netty.util.internal.PlatformDependent
                        .usedDirectMemory(),
                nio == null ? -1 : nio.getMemoryUsed(),
                Runtime.getRuntime().totalMemory() - Runtime.getRuntime().freeMemory()
            };
            final boolean[] stop = {false};
            Thread sampler =
                    new Thread(
                            () -> {
                                while (!stop[0]) {
                                    peak[0] =
                                            Math.max(
                                                    peak[0],
                                                    org.apache.fluss.shaded.netty4.io.netty.util
                                                            .internal.PlatformDependent
                                                            .usedDirectMemory());
                                    if (nio != null) {
                                        peak[1] = Math.max(peak[1], nio.getMemoryUsed());
                                    }
                                    Runtime rt = Runtime.getRuntime();
                                    peak[2] = Math.max(peak[2], rt.totalMemory() - rt.freeMemory());
                                    try {
                                        Thread.sleep(1);
                                    } catch (InterruptedException e) {
                                        return;
                                    }
                                }
                            });
            sampler.setDaemon(true);
            sampler.start();
            for (int i = 0; i < 5; i++) {
                scan(cfg, false);
            }
            stop[0] = true;
            sampler.join();
            System.out.printf(
                    Locale.ROOT,
                    "RESULT\tmem\t%s\t%s\tnettyDirectBytes before=%d peak=%d\t"
                            + "nioDirectPoolBytes before=%d peak=%d\theapUsedBytes afterGc=%d "
                            + "peak=%d%n",
                    scenario,
                    cfg.label,
                    floor[0],
                    peak[0],
                    floor[1],
                    peak[1],
                    floor[2],
                    peak[2]);
        }
        t.close();
        stopCluster();
    }

    // ------------------------------------------------------------------------------------------
    // round 5: what the reader holds between polls, and a multi-bucket read
    // ------------------------------------------------------------------------------------------

    private static java.lang.reflect.Field field(Class<?> type, String name) throws Exception {
        for (Class<?> c = type; c != null; c = c.getSuperclass()) {
            try {
                java.lang.reflect.Field f = c.getDeclaredField(name);
                f.setAccessible(true);
                return f;
            } catch (NoSuchFieldException e) {
                // look in the superclass
            }
        }
        throw new NoSuchFieldException(type.getName() + "." + name);
    }

    private static Object get(Object target, String name) throws Exception {
        return field(target.getClass(), name).get(target);
    }

    // what the scanner's own counters said when the last scan ended:
    // {base rows received, column-group rows received, max retained bytes of one bucket}
    private static final double[] LAST_STATS = new double[4];

    private static void readStats(LogScanner scanner) {
        Arrays.fill(LAST_STATS, 0);
        if (scanner instanceof org.apache.fluss.client.table.scanner.log.LogScannerImpl) {
            org.apache.fluss.client.table.scanner.log.ColumnGroupReadStats stats =
                    ((org.apache.fluss.client.table.scanner.log.LogScannerImpl) scanner)
                            .columnGroupReadStats();
            LAST_STATS[0] = stats.baseRowsReceived();
            LAST_STATS[1] = stats.columnGroupRowsReceived();
            LAST_STATS[2] = stats.maxRetainedBytesPerBucket();
            LAST_STATS[3] = stats.maxRetainedRowsPerBucket();
        }
    }

    private static void printShipped(String scenario, ReadConfig cfg) {
        int k = cfg.samples.size();
        double[] base = new double[k];
        double[] group = new double[k];
        double maxRetained = 0;
        for (int i = 0; i < k; i++) {
            double[] s = cfg.samples.get(i);
            base[i] = s[4] / cfg.rows * 1000;
            group[i] = s[5] / cfg.rows * 1000;
            maxRetained = Math.max(maxRetained, s[6]);
        }
        System.out.printf(
                Locale.ROOT,
                "RESULT\tshipped\t%s\t%s\tbaseRowsReceivedPer1000RowsRead\t%s\t"
                        + "groupRowsReceivedPer1000RowsRead\t%s\t"
                        + "scannerMaxRetainedBytesPerBucket=%.0f%n",
                scenario,
                cfg.label,
                stats(base),
                stats(group),
                maxRetained);
    }

    /**
     * Records, after a poll, what a scanner references: the network buffers of the fetches queued
     * or being drained, the bytes pinned in the pooled allocator (shared with the in-process
     * servers), the batches held across fetches (copies owned by the scanner, and views of a
     * response buffer), and the memory allocated by the Arrow allocators of the read contexts.
     * Everything is read by reflection from the scanner's own structures.
     */
    private static final class HeldSampler {
        private static final String[] NAMES = {
            "liveResponseBuffers",
            "liveResponseBufferBytes",
            "allocatorPinnedBytes",
            "heldOwnedBytesMaxBucket",
            "heldOwnedBytesAllBuckets",
            "heldBytesStillInResponse",
            "arrowBytesMaxBucketContexts",
            "arrowBytesAllBucketContexts",
            "arrowBytesSharedContexts",
            "scannerRetainedBytesCounter",
            "heldBatchesMaxBucket",
            "scannerRetainedRowsCounter",
            "scannerBucketContextBytesCounter"
        };
        private final List<long[]> series = new ArrayList<>();
        private long skipped;

        void sample(LogScanner scanner) throws Exception {
            try {
                series.add(read(scanner));
            } catch (java.util.ConcurrentModificationException e) {
                skipped++;
            }
        }

        private static void addStitcher(Map<Object, Object> held, Object stitcher, Object bucket)
                throws Exception {
            if (stitcher == null) {
                return;
            }
            for (Object cursor : (Object[]) get(stitcher, "cursors")) {
                held.put(get(cursor, "batches"), bucket);
            }
        }

        private static long arrow(Object context) {
            if (context == null) {
                return 0;
            }
            org.apache.fluss.shaded.arrow.org.apache.arrow.memory.BufferAllocator allocator =
                    ((org.apache.fluss.record.LogRecordReadContext) context).getBufferAllocator();
            return allocator == null ? 0 : allocator.getAllocatedMemory();
        }

        private long[] read(LogScanner scanner) throws Exception {
            Object fetcher = get(scanner, "logFetcher");
            Object fetchBuffer = get(fetcher, "logFetchBuffer");
            Object status = get(scanner, "logScannerStatus");
            Map<Object, Long> buffers = new java.util.IdentityHashMap<>();
            Map<Object, Object> held = new java.util.IdentityHashMap<>();
            Map<Object, Long> owned = new java.util.HashMap<>();
            Map<Object, Long> batches = new java.util.HashMap<>();
            long inResponse = 0;
            java.util.concurrent.locks.Lock lock =
                    (java.util.concurrent.locks.Lock) get(fetchBuffer, "lock");
            lock.lock();
            try {
                synchronized (status) {
                    List<Object> fetches =
                            new ArrayList<Object>(
                                    (java.util.Collection<?>) get(fetchBuffer, "completedFetches"));
                    Object next = get(fetchBuffer, "nextInLineFetch");
                    if (next != null) {
                        fetches.add(next);
                    }
                    for (Object fetch : fetches) {
                        Object bucket = get(fetch, "tableBucket");
                        try {
                            Object buffer = get(fetch, "parsedByteBuf");
                            if (buffer != null) {
                                org.apache.fluss.shaded.netty4.io.netty.buffer.ByteBuf buf =
                                        (org.apache.fluss.shaded.netty4.io.netty.buffer.ByteBuf)
                                                buffer;
                                if (buf.refCnt() > 0) {
                                    buffers.put(buf, (long) buf.capacity());
                                }
                            }
                        } catch (NoSuchFieldException e) {
                            // not a fetch backed by a network buffer
                        }
                        Object base = get(fetch, "heldBaseBatches");
                        if (base != null) {
                            held.put(base, bucket);
                        }
                        addStitcher(held, get(fetch, "columnGroupStitcher"), bucket);
                    }
                    for (Map.Entry<?, ?> retained :
                            new ArrayList<Map.Entry<?, ?>>(
                                    ((Map<?, ?>) get(status, "retainedRows")).entrySet())) {
                        Object base = get(retained.getValue(), "baseBatches");
                        if (base != null) {
                            held.put(base, retained.getKey());
                        }
                        addStitcher(held, get(retained.getValue(), "stitcher"), retained.getKey());
                    }
                    for (Map.Entry<Object, Object> entry : held.entrySet()) {
                        for (Object part :
                                new ArrayList<Object>(
                                        (java.util.Collection<?>) get(entry.getKey(), "parts"))) {
                            org.apache.fluss.record.LogRecords records =
                                    (org.apache.fluss.record.LogRecords) get(part, "records");
                            if ((Boolean) get(part, "owned")) {
                                owned.merge(
                                        entry.getValue(), (long) records.sizeInBytes(), Long::sum);
                                long count = 0;
                                for (LogRecordBatch ignored : records.batches()) {
                                    count++;
                                }
                                batches.merge(entry.getValue(), count, Long::sum);
                            } else {
                                inResponse += records.sizeInBytes();
                            }
                        }
                    }
                }
            } finally {
                lock.unlock();
            }
            long arrowMaxBucket = 0;
            long arrowBuckets = 0;
            long arrowShared = 0;
            for (Object trc :
                    new ArrayList<Object>(
                            ((Map<?, ?>) get(fetcher, "tableReadContexts")).values())) {
                arrowShared += arrow(get(trc, "readContext"));
                Object groupContexts = get(trc, "groupReadContexts");
                if (groupContexts != null) {
                    for (Object context : ((Map<?, ?>) groupContexts).values()) {
                        arrowShared += arrow(context);
                    }
                }
                for (Object contexts :
                        new ArrayList<Object>(((Map<?, ?>) get(trc, "bucketContexts")).values())) {
                    long bytes = arrow(get(contexts, "base"));
                    for (Object context : ((Map<?, ?>) get(contexts, "groups")).values()) {
                        bytes += arrow(context);
                    }
                    arrowMaxBucket = Math.max(arrowMaxBucket, bytes);
                    arrowBuckets += bytes;
                }
            }
            long bufferBytes = 0;
            for (Long b : buffers.values()) {
                bufferBytes += b;
            }
            long ownedMax = 0;
            long ownedAll = 0;
            for (Long b : owned.values()) {
                ownedMax = Math.max(ownedMax, b);
                ownedAll += b;
            }
            long batchesMax = 0;
            for (Long b : batches.values()) {
                batchesMax = Math.max(batchesMax, b);
            }
            org.apache.fluss.shaded.netty4.io.netty.buffer.PooledByteBufAllocator alloc =
                    org.apache.fluss.shaded.netty4.io.netty.buffer.PooledByteBufAllocator.DEFAULT;
            long counter = 0;
            long rowsCounter = 0;
            long contextCounter = 0;
            if (scanner instanceof org.apache.fluss.client.table.scanner.log.LogScannerImpl) {
                org.apache.fluss.client.table.scanner.log.ColumnGroupReadStats stats =
                        ((org.apache.fluss.client.table.scanner.log.LogScannerImpl) scanner)
                                .columnGroupReadStats();
                counter = stats.retainedBytes();
                rowsCounter = stats.retainedRows();
                contextCounter = stats.bucketContextAllocatedBytes();
            }
            return new long[] {
                buffers.size(),
                bufferBytes,
                alloc.pinnedDirectMemory() + alloc.pinnedHeapMemory(),
                ownedMax,
                ownedAll,
                inResponse,
                arrowMaxBucket,
                arrowBuckets,
                arrowShared,
                counter,
                batchesMax,
                rowsCounter,
                contextCounter
            };
        }

        void report(String scenario, String label, long rows, double fetches) {
            int n = series.size();
            long[] hist = new long[8];
            for (long[] s : series) {
                hist[(int) Math.min(7, s[0])]++;
            }
            StringBuilder out = new StringBuilder();
            for (int c = 1; c < NAMES.length; c++) {
                long max = 0;
                double sum = 0;
                double firstHalf = 0;
                double secondHalf = 0;
                for (int i = 0; i < n; i++) {
                    long v = series.get(i)[c];
                    max = Math.max(max, v);
                    sum += v;
                    if (i < n / 2) {
                        firstHalf += v;
                    } else {
                        secondHalf += v;
                    }
                }
                out.append(
                        String.format(
                                Locale.ROOT,
                                "\t%s max=%d mean=%.0f meanFirstHalf=%.0f meanSecondHalf=%.0f",
                                NAMES[c],
                                max,
                                sum / Math.max(1, n),
                                firstHalf / Math.max(1, n / 2),
                                secondHalf / Math.max(1, n - n / 2)));
            }
            System.out.printf(
                    Locale.ROOT,
                    "RESULT\theld\t%s\t%s\trows=%d\tfetchRequests=%.0f\tpollsSampled=%d\t"
                            + "samplesSkipped=%d\tliveResponseBuffersHistogram[0..7+]=%s%s\t"
                            + "scannerMaxRetainedBytesPerBucket=%.0f	"
                            + "scannerMaxRetainedRowsPerBucket=%.0f%n",
                    scenario,
                    label,
                    rows,
                    fetches,
                    n,
                    skipped,
                    Arrays.toString(hist),
                    out,
                    LAST_STATS[2],
                    LAST_STATS[3]);
        }
    }

    /** One single-bucket scan with a {@link HeldSampler} sample after every poll. */
    private static void bufferScan(String scenario, ReadConfig cfg) throws Exception {
        TableBucket tb = bucket(cfg.table);
        Replica leader = cluster.waitAndGetLeaderReplica(tb);
        long fetch0 = leader.tableMetrics().totalFetchLogRequests().getCount();
        LogScanner scanner =
                cfg.projection == null
                        ? cfg.table.newScan().createLogScanner()
                        : cfg.table.newScan().project(cfg.projection).createLogScanner();
        HeldSampler sampler = new HeldSampler();
        long count = 0;
        long expectedOffset = 0;
        try {
            scanner.subscribe(0, 0L);
            while (count < cfg.rows) {
                ScanRecords records = scanner.poll(Duration.ofMillis(1000));
                for (ScanRecord record : records.records(tb)) {
                    if (record.logOffset() != expectedOffset++) {
                        throw new IllegalStateException(cfg.label + ": offset gap");
                    }
                    count++;
                }
                if (!records.isEmpty()) {
                    sampler.sample(scanner);
                }
            }
        } finally {
            readStats(scanner);
            scanner.close();
        }
        double fetches = leader.tableMetrics().totalFetchLogRequests().getCount() - fetch0;
        sampler.report(scenario, cfg.label, count, fetches);
        org.apache.fluss.shaded.netty4.io.netty.buffer.PooledByteBufAllocator alloc =
                org.apache.fluss.shaded.netty4.io.netty.buffer.PooledByteBufAllocator.DEFAULT;
        System.out.println(
                "INFO allocator pinned bytes after close: "
                        + (alloc.pinnedDirectMemory() + alloc.pinnedHeapMemory()));
    }

    private static void modeBuffers(String specName, long rows, int perCall) throws Exception {
        startCluster(1);
        Spec spec = spec(specName);
        Table cg = createTable(specName + "_cg", spec.schema(true, true));
        Table b = createTable(specName + "_b", spec.schema(true, false));
        load(cg, spec, 2, rows);
        load(b, spec, 1, rows);
        int[] groupCols = new int[0];
        for (String group : spec.groups()) {
            enrich(cg, spec, group, 0, rows, perCall);
            groupCols = concat(groupCols, spec.groupIndices(group));
        }
        String scenario = specName + "/rows=" + rows + "/rowsPerCall=" + perCall;
        int[] proj = concat(fewBase(spec), groupCols);
        int[] allCols = range(spec.cols.size());
        ReadConfig[] configs = {
            new ReadConfig("B.project(fewBase+groups)", b, proj, proj, spec, rows, 0),
            new ReadConfig("CG.project(fewBase+groups)", cg, proj, proj, spec, rows, 0),
            new ReadConfig("B.noProjection", b, null, allCols, spec, rows, 0),
            new ReadConfig("CG.noProjection", cg, null, allCols, spec, rows, 0)
        };
        for (int round = 0; round < 2; round++) {
            for (ReadConfig cfg : configs) {
                bufferScan(scenario + "/round=" + round, cfg);
            }
        }
        cg.close();
        b.close();
        stopCluster();
    }

    private static Table createBucketedTable(String name, Schema schema, int buckets)
            throws Exception {
        TablePath path = TablePath.of(DB, name);
        TableDescriptor descriptor =
                TableDescriptor.builder()
                        .schema(schema)
                        .distributedBy(buckets, "id")
                        .property(
                                ConfigOptions.TABLE_REPLICATION_FACTOR.key(),
                                String.valueOf(replicationFactor))
                        .build();
        admin.createTable(path, descriptor, false).get();
        Table table = conn.getTable(path);
        for (int i = 0; i < buckets; i++) {
            cluster.waitUntilAllReplicaReady(new TableBucket(table.getTableInfo().getTableId(), i));
        }
        return table;
    }

    /**
     * One scan of every bucket with one scanner. Output field 0 must be the id column: every row is
     * identified by it, the offsets of each bucket must be contiguous, and with {@code verify}
     * every field is compared with the generator. Returns {seconds, pollThreadCpuSeconds,
     * processCpuSeconds, fetchRequests}; {@code checksumOut[0]} gets an order-independent checksum.
     * With {@code idsOut} the ids of each bucket are collected in offset order.
     */
    private static double[] scanBuckets(
            ReadConfig cfg,
            int buckets,
            boolean verify,
            long[] checksumOut,
            List<List<Long>> idsOut,
            HeldSampler sampler)
            throws Exception {
        ThreadMXBean threads = ManagementFactory.getThreadMXBean();
        com.sun.management.OperatingSystemMXBean os =
                (com.sun.management.OperatingSystemMXBean)
                        ManagementFactory.getOperatingSystemMXBean();
        long tableId = cfg.table.getTableInfo().getTableId();
        int n = cfg.specColumns.length;
        Col[] cols = new Col[n];
        for (int i = 0; i < n; i++) {
            cols[i] = cfg.spec.cols.get(cfg.specColumns[i]);
        }
        long fetch0 = 0;
        List<Replica> leaders = new ArrayList<>();
        for (int i = 0; i < buckets; i++) {
            Replica leader = cluster.waitAndGetLeaderReplica(new TableBucket(tableId, i));
            leaders.add(leader);
        }
        // the table metrics are shared by the buckets of a table on one server
        fetch0 = leaders.get(0).tableMetrics().totalFetchLogRequests().getCount();
        long[] next = new long[buckets];
        long count = 0;
        long checksum = 0;
        long cpu0 = threads.getCurrentThreadCpuTime();
        long proc0 = os.getProcessCpuTime();
        long start = System.nanoTime();
        LogScanner scanner =
                cfg.projection == null
                        ? cfg.table.newScan().createLogScanner()
                        : cfg.table.newScan().project(cfg.projection).createLogScanner();
        try {
            for (int i = 0; i < buckets; i++) {
                scanner.subscribe(i, 0L);
            }
            long lastProgress = System.nanoTime();
            while (count < cfg.rows) {
                ScanRecords records = scanner.poll(Duration.ofMillis(1000));
                if (records.isEmpty()) {
                    if (System.nanoTime() - lastProgress > 60_000_000_000L) {
                        throw new IllegalStateException(
                                cfg.label + ": no progress for 60s at row " + count);
                    }
                    continue;
                }
                lastProgress = System.nanoTime();
                for (TableBucket tb : records.buckets()) {
                    int bucket = tb.getBucket();
                    for (ScanRecord record : records.records(tb)) {
                        if (record.logOffset() != next[bucket]) {
                            throw new IllegalStateException(
                                    cfg.label
                                            + ": bucket "
                                            + bucket
                                            + " expected offset "
                                            + next[bucket]
                                            + " but got "
                                            + record.logOffset());
                        }
                        next[bucket]++;
                        InternalRow row = record.getRow();
                        if (row.getFieldCount() != n) {
                            throw new IllegalStateException(cfg.label + ": wrong field count");
                        }
                        long id = row.getLong(0);
                        if (idsOut != null) {
                            idsOut.get(bucket).add(id);
                        }
                        if (verify) {
                            for (int i = 0; i < n; i++) {
                                verifyField(row, i, cols[i], cfg.specColumns[i], id);
                            }
                        }
                        checksum += mix(id * 31 + fieldChecksum(row, n - 1, cols[n - 1]) + bucket);
                        count++;
                    }
                }
                if (sampler != null) {
                    sampler.sample(scanner);
                }
            }
        } finally {
            readStats(scanner);
            scanner.close();
        }
        double seconds = (System.nanoTime() - start) / 1e9;
        double cpu = (threads.getCurrentThreadCpuTime() - cpu0) / 1e9;
        double proc = (os.getProcessCpuTime() - proc0) / 1e9;
        double fetches = leaders.get(0).tableMetrics().totalFetchLogRequests().getCount() - fetch0;
        if (count != cfg.rows) {
            throw new IllegalStateException(cfg.label + ": read " + count + " rows");
        }
        checksumOut[0] = checksum;
        return new double[] {
            seconds, cpu, proc, fetches, LAST_STATS[0], LAST_STATS[1], LAST_STATS[2]
        };
    }

    private static void modeMultiBucket(String specName, long rows, int perCall, int buckets)
            throws Exception {
        startCluster(1);
        Spec spec = spec(specName);
        Table cg = createBucketedTable(specName + "_mb_cg", spec.schema(true, true), buckets);
        Table b = createBucketedTable(specName + "_mb_b", spec.schema(true, false), buckets);
        load(cg, spec, 2, rows);
        load(b, spec, 1, rows);
        // which ids landed where: a base-only scan of the column-group table
        List<List<Long>> ids = new ArrayList<>();
        for (int i = 0; i < buckets; i++) {
            ids.add(new ArrayList<Long>());
        }
        int[] idOnly = {0};
        long[] ignored = new long[1];
        scanBuckets(
                new ReadConfig("CG.ids", cg, idOnly, idOnly, spec, rows, 0),
                buckets,
                false,
                ignored,
                ids,
                null);
        long tableId = cg.getTableInfo().getTableId();
        AppendWriter writer = cg.newAppend().createWriter();
        int[] groupCols = new int[0];
        for (String group : spec.groups()) {
            int[] idx = spec.groupIndices(group);
            groupCols = concat(groupCols, idx);
            for (int bucket = 0; bucket < buckets; bucket++) {
                List<Long> bucketIds = ids.get(bucket);
                TableBucket tb = new TableBucket(tableId, bucket);
                for (int from = 0; from < bucketIds.size(); from += perCall) {
                    int to = Math.min(bucketIds.size(), from + perCall);
                    List<InternalRow> call = new ArrayList<>(to - from);
                    for (int i = from; i < to; i++) {
                        call.add(groupRow(spec, idx, bucketIds.get(i)));
                    }
                    appendColumnsSync(writer, group, tb, from, call);
                }
            }
        }
        StringBuilder sizes = new StringBuilder();
        for (List<Long> bucketIds : ids) {
            sizes.append(bucketIds.size()).append(' ');
        }
        System.out.println("INFO rows per bucket: " + sizes);
        ids.clear();
        String scenario =
                specName + "/rows=" + rows + "/rowsPerCall=" + perCall + "/buckets=" + buckets;
        int[] proj = concat(fewBase(spec), groupCols);
        int[] allCols = range(spec.cols.size());
        int[] base = spec.baseIndices();
        ReadConfig[] configs = {
            new ReadConfig("B.project(allBase)", b, base, base, spec, rows, 0),
            new ReadConfig("CG.project(allBase)", cg, base, base, spec, rows, 0),
            new ReadConfig("B.project(fewBase+groups)", b, proj, proj, spec, rows, 0),
            new ReadConfig("CG.project(fewBase+groups)", cg, proj, proj, spec, rows, 0),
            new ReadConfig("B.noProjection", b, null, allCols, spec, rows, 0),
            new ReadConfig("CG.noProjection", cg, null, allCols, spec, rows, 0)
        };
        long[] checksum = new long[1];
        for (ReadConfig cfg : configs) {
            scanBuckets(cfg, buckets, true, checksum, null, null);
            cfg.checksum = checksum[0];
            System.out.println("INFO verified all values of " + cfg.label);
        }
        for (int i = 0; i < configs.length; i += 2) {
            checkSameChecksum(configs[i], configs[i + 1]);
        }
        for (int round = 0; round < WARMUP + REPS; round++) {
            for (ReadConfig cfg : configs) {
                double[] sample = scanBuckets(cfg, buckets, false, checksum, null, null);
                if (checksum[0] != cfg.checksum) {
                    throw new IllegalStateException(cfg.label + ": checksum changed between runs");
                }
                if (round >= WARMUP) {
                    cfg.samples.add(sample);
                }
            }
        }
        for (ReadConfig cfg : configs) {
            int k = cfg.samples.size();
            double[] rowsPerSec = new double[k];
            double[] pollCpuNs = new double[k];
            double[] procCpuNs = new double[k];
            double[] fetches = new double[k];
            for (int i = 0; i < k; i++) {
                double[] s = cfg.samples.get(i);
                rowsPerSec[i] = cfg.rows / s[0];
                pollCpuNs[i] = s[1] * 1e9 / cfg.rows;
                procCpuNs[i] = s[2] * 1e9 / cfg.rows;
                fetches[i] = s[3];
            }
            System.out.printf(
                    Locale.ROOT,
                    "RESULT\tmbread\t%s\t%s\trows=%d\treps=%d\trowsPerSec\t%s\t"
                            + "pollThreadCpuNsPerRow\t%s\tprocessCpuNsPerRow\t%s\t"
                            + "fetchRequestsPerScan\t%s\tchecksum=%d%n",
                    scenario,
                    cfg.label,
                    cfg.rows,
                    k,
                    stats(rowsPerSec),
                    stats(pollCpuNs),
                    stats(procCpuNs),
                    stats(fetches),
                    cfg.checksum);
            printShipped(scenario, cfg);
        }
        for (int i = 2; i < configs.length; i++) {
            HeldSampler sampler = new HeldSampler();
            double[] sample = scanBuckets(configs[i], buckets, false, checksum, null, sampler);
            sampler.report(scenario, configs[i].label, rows, sample[3]);
        }
        cg.close();
        b.close();
        stopCluster();
    }

    private static void modeGate() throws Exception {
        startCluster(1);
        Spec spec = spec("wide1");
        long rows = 200_000;
        Table cg = createTable("gate_cg", spec.schema(true, true));
        Table a = createTable("gate_a", spec.schema(false, false));
        load(cg, spec, 2, rows);
        load(a, spec, 0, rows);
        enrich(cg, spec, "g1", 0, rows / 2, 1000);
        int[] few = fewBase(spec);
        int[] proj = concat(few, spec.groupIndices("g1"));
        // nothing is being written during any window
        fetchRate("plain table, base reader caught up to HW", a, few, rows);
        final AppendWriter plainWriter = a.newAppend().createWriter();
        final long[] plainNext = {rows};
        final Spec specF = spec;
        wakeLatency(
                "plain table, base reader at HW, woken by a 100-row base append",
                a,
                few,
                rows,
                100,
                () -> {
                    for (int i = 0; i < 100; i++) {
                        plainWriter.append(baseRow(specF, plainNext[0]++));
                    }
                    plainWriter.flush();
                    return null;
                });
        fetchRate("CG table, base-only reader caught up to HW", cg, few, rows);
        fetchRate(
                "CG table, group reader at CEW, base has 100000 committed rows beyond it",
                cg,
                proj,
                rows / 2);
        final AppendWriter groupWriter = cg.newAppend().createWriter();
        final TableBucket cgBucket = bucket(cg);
        final int[] g1 = spec.groupIndices("g1");
        final long[] groupNext = {rows / 2};
        final Table cgF = cg;
        wakeLatency(
                "CG table, group reader at CEW, woken by a 100-row appendColumns",
                cg,
                proj,
                rows / 2,
                100,
                () -> {
                    List<InternalRow> batch = new ArrayList<>();
                    for (int i = 0; i < 100; i++) {
                        batch.add(groupRow(specF, g1, groupNext[0] + i));
                    }
                    appendColumnsSync(groupWriter, "g1", cgBucket, groupNext[0], batch);
                    groupNext[0] += 100;
                    return null;
                });
        enrich(cgF, spec, "g1", groupNext[0], rows, 1000);
        fetchRate("CG table, group reader at CEW == HW (nothing beyond)", cg, proj, rows);
        cg.close();
        a.close();
        stopCluster();
    }

    // ------------------------------------------------------------------------------------------
    // mode: groups (item 7)
    // ------------------------------------------------------------------------------------------

    private static void modeGroups(int rf, int numGroups, long chunk) throws Exception {
        startCluster(rf);
        com.sun.management.UnixOperatingSystemMXBean os =
                (com.sun.management.UnixOperatingSystemMXBean)
                        ManagementFactory.getOperatingSystemMXBean();
        Spec spec = spec("idle" + numGroups);
        String scenario =
                "idleGroups="
                        + numGroups
                        + (Boolean.parseBoolean(System.getProperty("bench.touchGroups"))
                                ? "(each written once)"
                                : "(never written)")
                        + "/rf="
                        + rf;
        Thread.sleep(3000);
        long fd0 = os.getOpenFileDescriptorCount();
        Table t = createTable("idle_" + numGroups, spec.schema(true, numGroups > 0));
        Thread.sleep(3000);
        long fd1 = os.getOpenFileDescriptorCount();
        System.out.printf(
                Locale.ROOT,
                "RESULT\tgroups\t%s\topenFdDeltaOnCreate(all %d replicas + client)=%d%n",
                scenario,
                rf,
                fd1 - fd0);

        int reps = REPS;
        int warm = 2;
        double[] secs = new double[reps];
        for (int r = 0; r < warm + reps; r++) {
            double s = appendRows(t, spec, 2, r * chunk, (r + 1) * chunk);
            if (r >= warm) {
                secs[r - warm] = s;
            }
            if (r == 0 && Boolean.parseBoolean(System.getProperty("bench.touchGroups"))) {
                // shadow logs are created on the first appendColumns: write 1000 rows to every
                // group once, so each exists on every replica and is idle from here on
                for (String group : spec.groups()) {
                    enrich(t, spec, group, 0, 1000, 1000);
                }
                Thread.sleep(2000);
                System.out.printf(
                        Locale.ROOT,
                        "RESULT\tgroups\t%s\topenFdDeltaAfterTouchingGroups"
                                + "(all %d replicas + client)=%d%n",
                        scenario,
                        rf,
                        os.getOpenFileDescriptorCount() - fd0);
            }
        }
        printWrite(scenario, "base append (acks=all)", chunk, secs);
        long rows = chunk * (warm + reps);
        Map<String, DiskStats> disk = reportDisk(scenario, t, rows);
        long fd2 = os.getOpenFileDescriptorCount();
        System.out.printf(
                Locale.ROOT,
                "RESULT\tgroups\t%s\topenFdDeltaAfterLoad(all %d replicas + client)=%d%n",
                scenario,
                rf,
                fd2 - fd0);

        // idle: nothing is written or read; followers keep fetching
        Replica leader = cluster.waitAndGetLeaderReplica(bucket(t));
        int windows = 5;
        double[] fetchPerSec = new double[windows];
        double[] cpuPct = new double[windows];
        for (int w = 0; w < windows; w++) {
            long c0 = leader.tableMetrics().totalFetchLogRequests().getCount();
            long p0 = os.getProcessCpuTime();
            long t0 = System.nanoTime();
            Thread.sleep(5000);
            double s = (System.nanoTime() - t0) / 1e9;
            fetchPerSec[w] = (leader.tableMetrics().totalFetchLogRequests().getCount() - c0) / s;
            cpuPct[w] = (os.getProcessCpuTime() - p0) / 1e9 / s * 100;
        }
        System.out.printf(
                Locale.ROOT,
                "RESULT\tgroups\t%s\tidle 5 x 5s\tfollowerFetchPerSec\t%s\t"
                        + "processCpuPercentOfOneCore x100\t%s%n",
                scenario,
                stats(fetchPerSec),
                stats(scale(cpuPct, 100)));

        List<ReadConfig> configs = new ArrayList<>();
        int[] allBase = spec.baseIndices();
        configs.add(
                new ReadConfig(
                        "project(allBase)",
                        t,
                        allBase,
                        allBase,
                        spec,
                        rows,
                        disk.get("base").logBytes));
        runReads(scenario, configs);
        t.close();
        stopCluster();
    }

    // ------------------------------------------------------------------------------------------
    // mode: latency (diagnostic for the acks=all round trip of base appends and appendColumns)
    // ------------------------------------------------------------------------------------------

    private static void modeLatency(int rf) throws Exception {
        startCluster(rf);
        Spec spec = spec("narrowsmall");
        Table a = createTable("lat_a", spec.schema(false, false));
        Table cg = createTable("lat_cg", spec.schema(true, true));
        String scenario = "rf=" + rf;
        int[] rowsPerFlush = {1, 100, 10_000, 100_000};
        long next = 0;
        for (int rows : rowsPerFlush) {
            for (int t = 0; t < 2; t++) {
                Table table = t == 0 ? a : cg;
                AppendWriter writer = table.newAppend().createWriter();
                int n = 60;
                double[] millis = new double[n - 10];
                long offset = next;
                for (int i = 0; i < n; i++) {
                    List<GenericRow> batch = new ArrayList<>();
                    for (int r = 0; r < rows; r++) {
                        batch.add(t == 0 ? baseRow(spec, offset) : fullRow(spec, offset, false));
                        offset++;
                    }
                    long start = System.nanoTime();
                    for (GenericRow row : batch) {
                        writer.append(row);
                    }
                    writer.flush();
                    if (i >= 10) {
                        millis[i - 10] = (System.nanoTime() - start) / 1e3;
                    }
                }
                if (t == 1) {
                    next = offset;
                }
                System.out.printf(
                        Locale.ROOT,
                        "RESULT\tlatency\t%s\t%s append+flush of %d rows\tmicros\t%s%n",
                        scenario,
                        t == 0 ? "plain A" : "column-group table (base part)",
                        rows,
                        stats(millis));
            }
        }
        // appendColumns on the rows written above, one synchronous call at a time
        AppendWriter writer = cg.newAppend().createWriter();
        TableBucket tb = bucket(cg);
        int[] idx = spec.groupIndices("g1");
        long offset = 0;
        for (int rows : new int[] {1, 100, 10_000}) {
            int n = 60;
            double[] micros = new double[n - 10];
            for (int i = 0; i < n; i++) {
                List<InternalRow> batch = new ArrayList<>();
                for (int r = 0; r < rows; r++) {
                    batch.add(groupRow(spec, idx, offset + r));
                }
                long start = System.nanoTime();
                appendColumnsSync(writer, "g1", tb, offset, batch);
                if (i >= 10) {
                    micros[i - 10] = (System.nanoTime() - start) / 1e3;
                }
                offset += rows;
            }
            System.out.printf(
                    Locale.ROOT,
                    "RESULT\tlatency\t%s\tappendColumns of %d rows\tmicros\t%s%n",
                    scenario,
                    rows,
                    stats(micros));
        }
        a.close();
        cg.close();
        stopCluster();
    }

    private static double[] scale(double[] v, double f) {
        double[] r = new double[v.length];
        for (int i = 0; i < v.length; i++) {
            r[i] = v[i] * f;
        }
        return r;
    }

    // ------------------------------------------------------------------------------------------

    public static void main(String[] args) throws Exception {
        System.out.println(
                "INFO jvm="
                        + System.getProperty("java.vm.name")
                        + " "
                        + System.getProperty("java.version")
                        + " flags="
                        + ManagementFactory.getRuntimeMXBean().getInputArguments()
                        + " cpus="
                        + Runtime.getRuntime().availableProcessors()
                        + " tmp="
                        + System.getProperty("java.io.tmpdir"));
        String mode = args[0];
        try {
            if ("read".equals(mode)) {
                modeRead(args[1], Long.parseLong(args[2]), Integer.parseInt(args[3]));
            } else if ("batch".equals(mode)) {
                int[] perCalls = {1, 10, 100, 1000};
                if (args.length > 3) {
                    String[] parts = args[3].split(",");
                    perCalls = new int[parts.length];
                    for (int i = 0; i < parts.length; i++) {
                        perCalls[i] = Integer.parseInt(parts[i]);
                    }
                }
                modeBatch(args[1], Long.parseLong(args[2]), perCalls);
            } else if ("write".equals(mode)) {
                modeWrite(Integer.parseInt(args[1]), args[2], Long.parseLong(args[3]));
            } else if ("mem".equals(mode)) {
                modeMem(args[1], Long.parseLong(args[2]), Integer.parseInt(args[3]), args[4]);
            } else if ("buffers".equals(mode)) {
                modeBuffers(args[1], Long.parseLong(args[2]), Integer.parseInt(args[3]));
            } else if ("mbread".equals(mode)) {
                modeMultiBucket(
                        args[1],
                        Long.parseLong(args[2]),
                        Integer.parseInt(args[3]),
                        Integer.parseInt(args[4]));
            } else if ("wire".equals(mode)) {
                modeWire(args[1], Long.parseLong(args[2]), Integer.parseInt(args[3]));
            } else if ("filter".equals(mode)) {
                modeFilter(args[1], Long.parseLong(args[2]), Integer.parseInt(args[3]));
            } else if ("latency".equals(mode)) {
                modeLatency(Integer.parseInt(args[1]));
            } else if ("gate".equals(mode)) {
                modeGate();
            } else if ("groups".equals(mode)) {
                modeGroups(
                        Integer.parseInt(args[1]),
                        Integer.parseInt(args[2]),
                        Long.parseLong(args[3]));
            } else {
                throw new IllegalArgumentException("unknown mode " + mode);
            }
            System.out.println("INFO done");
            System.exit(0);
        } catch (Throwable t) {
            System.out.println("RESULT\tFAILED\t" + mode + "\t" + t);
            t.printStackTrace(System.out);
            System.exit(1);
        }
    }
}
