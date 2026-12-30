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

package org.apache.fluss.client.table.scanner.log;

import org.apache.fluss.client.Connection;
import org.apache.fluss.client.ConnectionFactory;
import org.apache.fluss.client.admin.ClientToServerITCaseBase;
import org.apache.fluss.client.table.Table;
import org.apache.fluss.client.table.scanner.Scan;
import org.apache.fluss.client.table.scanner.ScanProjection;
import org.apache.fluss.client.table.scanner.ScanRecord;
import org.apache.fluss.client.table.writer.AppendWriter;
import org.apache.fluss.config.ConfigOptions;
import org.apache.fluss.config.Configuration;
import org.apache.fluss.metadata.LogFormat;
import org.apache.fluss.metadata.Schema;
import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.metadata.TableDescriptor;
import org.apache.fluss.metadata.TablePath;
import org.apache.fluss.record.ArrowBatchData;
import org.apache.fluss.row.GenericRow;
import org.apache.fluss.row.InternalRow;
import org.apache.fluss.testutils.TestTableNames;
import org.apache.fluss.types.DataTypes;
import org.apache.fluss.types.variant.Variant;

import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;

import static org.apache.fluss.row.BinaryString.fromString;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * VARIANT columns on a table with column groups (FIP-45): one in the default group, which is stored
 * in the base log and may be written shredded, and one in a column group, whose rows are appended
 * later and are never shredded. The table row and the base row number their columns differently on
 * purpose: a column of a column group comes first.
 */
class ColumnGroupVariantITCase extends ClientToServerITCaseBase {

    private static final String GEO_GROUP = "geo_group";
    private static final String META_GROUP = "meta_group";

    // table row: geo(0, group), id(1), payload(2), label(3), meta(4, group)
    // base row:  id(0), payload(1), label(2)
    private static final Schema SCHEMA =
            Schema.newBuilder()
                    .column("geo", DataTypes.STRING())
                    .columnGroup(GEO_GROUP)
                    .column("id", DataTypes.INT())
                    .column("payload", DataTypes.VARIANT())
                    .column("label", DataTypes.STRING())
                    .column("meta", DataTypes.VARIANT())
                    .columnGroup(META_GROUP)
                    .build();

    private static final Variant TEXT =
            Variant.fromJson("{\"action\":\"click\",\"extra\":[1,null]}");
    private static final Variant ODD = Variant.fromJson("{\"action\":[null,{}]}");

    private final TestTableNames tableNames = new TestTableNames();
    private final List<GenericRow> expectedRows = new ArrayList<>();

    @Test
    void testVariantInDefaultGroupAndInColumnGroup() throws Exception {
        TablePath path = tableNames.tablePath("cg_variant_db", "unshredded");
        createVariantTable(path);
        try (Table table = conn.getTable(path)) {
            AppendWriter writer = table.newAppend().createWriter();
            for (int batch = 0; batch < 3; batch++) {
                for (int i = 0; i < 4; i++) {
                    appendBase(writer, payload(expectedRows.size()));
                }
                writer.flush();
            }
            // nothing is shredded without the writer option
            assertPhysicalLayouts(table, expectedRows.size());

            enrich(table, writer);
            assertStitchedReads(table);
        }
    }

    @Test
    void testShreddedVariantInDefaultGroupIsStitchedWithColumnGroups() throws Exception {
        TablePath path = tableNames.tablePath("cg_variant_db", "shredded");
        createVariantTable(path);
        Configuration conf = new Configuration(clientConf);
        conf.set(ConfigOptions.CLIENT_WRITER_VARIANT_SHREDDING_ENABLED, true);
        conf.set(ConfigOptions.CLIENT_WRITER_VARIANT_SHREDDING_MIN_SAMPLE_SIZE, 4);
        try (Connection writerConnection = ConnectionFactory.createConnection(conf);
                Table table = writerConnection.getTable(path)) {
            AppendWriter writer = table.newAppend().createWriter();
            // the first batch is the sample; the batches after it are written with the layout
            // inferred from it
            for (int batch = 0; batch < 3; batch++) {
                for (int i = 0; i < 4; i++) {
                    appendBase(writer, TEXT);
                }
                writer.flush();
            }
            // values that do not fit the layout, and no value at all, in a shredded batch
            appendBase(writer, TEXT);
            appendBase(writer, ODD);
            appendBase(writer, null);
            writer.flush();

            // the base VARIANT column, second in the base row and third in the table row, is
            // physically shredded from the second batch on
            assertPhysicalLayouts(table, 4);

            enrich(table, writer);
            assertStitchedReads(table);
        }
        // and a reader that knows nothing of the writer's options reads the same
        try (Table table = conn.getTable(path)) {
            assertStitchedReads(table);
        }
    }

    private void createVariantTable(TablePath path) throws Exception {
        createTable(
                path,
                TableDescriptor.builder()
                        .schema(SCHEMA)
                        .distributedBy(1)
                        .logFormat(LogFormat.ARROW)
                        .build(),
                false);
    }

    private static Variant payload(int id) {
        switch (id % 3) {
            case 0:
                return TEXT;
            case 1:
                return ODD;
            default:
                return null;
        }
    }

    private static Variant meta(int id) {
        switch (id % 4) {
            case 0:
            case 1:
                return Variant.fromJson("{\"rank\":" + id + ",\"tag\":\"t" + id + "\"}");
            case 2:
                // a value that is not an object
                return Variant.fromJson("7");
            default:
                return null;
        }
    }

    /** Appends a base row: the writer takes the table row, the columns of the groups are unset. */
    private void appendBase(AppendWriter writer, Variant payload) {
        int id = expectedRows.size();
        writer.append(GenericRow.of(null, id, payload, fromString("row-" + id), null));
        expectedRows.add(
                GenericRow.of(
                        fromString("geo-" + id), id, payload, fromString("row-" + id), meta(id)));
    }

    /** Appends the rows of both column groups for every base row, the VARIANT one in two calls. */
    private void enrich(Table table, AppendWriter writer) throws Exception {
        TableBucket bucket = new TableBucket(table.getTableInfo().getTableId(), 0);
        int total = expectedRows.size();
        int half = total / 2;
        List<InternalRow> geo = new ArrayList<>();
        List<InternalRow> firstMeta = new ArrayList<>();
        List<InternalRow> secondMeta = new ArrayList<>();
        for (int id = 0; id < total; id++) {
            geo.add(GenericRow.of(fromString("geo-" + id)));
            (id < half ? firstMeta : secondMeta).add(GenericRow.of(meta(id)));
        }
        assertThat(
                        writer.appendColumns(GEO_GROUP, bucket, 0L, geo)
                                .get(30, TimeUnit.SECONDS)
                                .getLogEndOffset())
                .isEqualTo(total);
        assertThat(
                        writer.appendColumns(META_GROUP, bucket, 0L, firstMeta)
                                .get(30, TimeUnit.SECONDS)
                                .getLogEndOffset())
                .isEqualTo(half);
        assertThat(
                        writer.appendColumns(META_GROUP, bucket, half, secondMeta)
                                .get(30, TimeUnit.SECONDS)
                                .getLogEndOffset())
                .isEqualTo(total);
    }

    private void assertStitchedReads(Table table) throws Exception {
        // every column; the two VARIANT columns with and without the other one
        assertRows(table, new int[] {0, 1, 2, 3, 4});
        assertRows(table, new int[] {4, 2, 1});
        assertRows(table, new int[] {2, 1});
        assertRows(table, new int[] {1, 2, 0});
        assertRows(table, new int[] {4, 3});
        assertRows(table, new int[] {4});
        assertFieldProjections(table, false);
        assertFieldProjections(table, true);
    }

    private void assertRows(Table table, int[] fields) throws Exception {
        InternalRow.FieldGetter[] getters =
                InternalRow.createFieldGetters(SCHEMA.getRowType().project(fields));
        try (LogScanner scanner = table.newScan().project(fields).createLogScanner()) {
            scanner.subscribeFromBeginning(0);
            int count = 0;
            long deadline = System.nanoTime() + Duration.ofSeconds(30).toNanos();
            while (count < expectedRows.size()) {
                assertThat(System.nanoTime())
                        .as("Timed out reading rows of columns %s", Arrays.toString(fields))
                        .isLessThan(deadline);
                for (ScanRecord record : scanner.poll(Duration.ofSeconds(1))) {
                    assertThat(count).isLessThan(expectedRows.size());
                    assertThat(record.logOffset()).isEqualTo(count);
                    GenericRow expected = expectedRows.get(count++);
                    for (int i = 0; i < fields.length; i++) {
                        assertThat(getters[i].getFieldOrNull(record.getRow()))
                                .as("column %s of row %s", fields[i], count - 1)
                                .isEqualTo(expected.getField(fields[i]));
                    }
                }
            }
        }
    }

    /**
     * Reads top-level fields of both VARIANT columns, in one scan with plain columns of the base
     * log and of a column group. Without the whole columns the reader sends field hints for both
     * VARIANT columns: the server applies the one for the base column to the base log and has
     * nothing to apply the other one to; the reader extracts the fields either way.
     */
    private void assertFieldProjections(Table table, boolean includeWholeColumns) throws Exception {
        Scan scan;
        if (includeWholeColumns) {
            scan =
                    table.newScan()
                            .projectFields(
                                    ScanProjection.variantField("meta", "rank", DataTypes.BIGINT()),
                                    ScanProjection.column("label"),
                                    ScanProjection.variantField("payload", "action"),
                                    ScanProjection.column("id"),
                                    ScanProjection.variantField(
                                            "payload", "action", DataTypes.STRING()),
                                    ScanProjection.variantField("meta", "tag"),
                                    ScanProjection.variantField("payload", "missing"),
                                    ScanProjection.column("geo"),
                                    ScanProjection.column("payload"),
                                    ScanProjection.column("meta"));
        } else {
            scan =
                    table.newScan()
                            .project(
                                    Arrays.asList(
                                            "meta:rank::BIGINT",
                                            "label",
                                            "payload:action",
                                            "id",
                                            "payload:action::STRING",
                                            "meta:tag",
                                            "payload:missing",
                                            "geo"));
        }
        List<ScanRecord> retained = new ArrayList<>();
        try (LogScanner scanner = scan.createLogScanner()) {
            scanner.subscribeFromBeginning(0);
            long deadline = System.nanoTime() + Duration.ofSeconds(30).toNanos();
            while (retained.size() < expectedRows.size()) {
                assertThat(System.nanoTime())
                        .as("Timed out reading Variant fields")
                        .isLessThan(deadline);
                scanner.poll(Duration.ofSeconds(1)).forEach(retained::add);
            }
        }
        // the values must outlive later polls and the scanner
        assertThat(retained).hasSize(expectedRows.size());
        for (int id = 0; id < retained.size(); id++) {
            InternalRow actual = retained.get(id).getRow();
            GenericRow expected = expectedRows.get(id);
            Variant payload = expected.isNullAt(2) ? null : expected.getVariant(2);
            Variant meta = expected.isNullAt(4) ? null : expected.getVariant(4);
            boolean ranked = meta != null && meta.isObject();
            assertThat(actual.isNullAt(0)).as("rank of row %s", id).isEqualTo(!ranked);
            if (ranked) {
                assertThat(actual.getLong(0)).isEqualTo(id);
            }
            assertThat(actual.getString(1)).isEqualTo(expected.getString(3));
            assertThat(variantOrNull(actual, 2)).isEqualTo(field(payload, "action"));
            assertThat(actual.getInt(3)).isEqualTo(id);
            assertThat(actual.isNullAt(4)).isEqualTo(!TEXT.equals(payload));
            if (TEXT.equals(payload)) {
                assertThat(actual.getString(4).toString()).isEqualTo("click");
            }
            assertThat(variantOrNull(actual, 5)).isEqualTo(field(meta, "tag"));
            assertThat(actual.isNullAt(6)).isTrue();
            assertThat(actual.getString(7)).isEqualTo(expected.getString(0));
            if (includeWholeColumns) {
                assertThat(variantOrNull(actual, 8)).isEqualTo(payload);
                assertThat(variantOrNull(actual, 9)).isEqualTo(meta);
            }
        }
    }

    private static Variant variantOrNull(InternalRow row, int position) {
        return row.isNullAt(position) ? null : row.getVariant(position);
    }

    private static Variant field(Variant parent, String name) {
        return parent != null && parent.isObject() ? parent.getFieldByName(name) : null;
    }

    /**
     * Checks how the base VARIANT column is physically stored, on the batches of a read that
     * touches no column group: rows from {@code firstShredded} on have the field {@code action} as
     * a typed child, the rows before them have none.
     */
    private void assertPhysicalLayouts(Table table, int firstShredded) throws Exception {
        try (LogScannerImpl scanner =
                (LogScannerImpl) table.newScan().project(new int[] {1, 2}).createLogScanner()) {
            scanner.subscribeFromBeginning(0);
            int count = 0;
            long deadline = System.nanoTime() + Duration.ofSeconds(30).toNanos();
            while (count < expectedRows.size()) {
                assertThat(System.nanoTime())
                        .as("Timed out reading physical batches")
                        .isLessThan(deadline);
                try (ArrowScanRecords records = scanner.pollRecordBatch(Duration.ofSeconds(1))) {
                    for (ArrowBatchData batch : records) {
                        List<String> typedFields =
                                batch
                                        .getVectorSchemaRoot()
                                        .getVector("payload")
                                        .getField()
                                        .getChildren()
                                        .stream()
                                        .filter(field -> field.getName().equals("typed_value"))
                                        .flatMap(field -> field.getChildren().stream())
                                        .map(org.apache.arrow.vector.types.pojo.Field::getName)
                                        .collect(Collectors.toList());
                        for (int i = 0; i < batch.getRecordCount(); i++) {
                            int id =
                                    (Integer)
                                            batch.getVectorSchemaRoot()
                                                    .getVector("id")
                                                    .getObject(i);
                            assertThat(id).isEqualTo(count++);
                            assertThat(typedFields)
                                    .as("typed fields of the batch of row %s", id)
                                    .containsExactlyElementsOf(
                                            id < firstShredded
                                                    ? Collections.<String>emptyList()
                                                    : Collections.singletonList("action"));
                        }
                    }
                }
            }
        }
    }
}
