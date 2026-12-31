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

package org.apache.fluss.server.log;

import org.apache.fluss.memory.MemorySegment;
import org.apache.fluss.metadata.LogFormat;
import org.apache.fluss.record.MemoryLogRecords;
import org.apache.fluss.types.DataTypes;
import org.apache.fluss.types.RowType;
import org.apache.fluss.utils.crc.Crc32C;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;

import static org.apache.fluss.record.LogRecordBatch.CURRENT_LOG_MAGIC_VALUE;
import static org.apache.fluss.record.LogRecordBatchFormat.LENGTH_OFFSET;
import static org.apache.fluss.record.LogRecordBatchFormat.LOG_OVERHEAD;
import static org.apache.fluss.record.LogRecordBatchFormat.MAGIC_OFFSET;
import static org.apache.fluss.record.LogRecordBatchFormat.crcOffset;
import static org.apache.fluss.record.LogRecordBatchFormat.recordBatchHeaderSize;
import static org.apache.fluss.record.LogRecordBatchFormat.recordsCountOffset;
import static org.apache.fluss.record.LogRecordBatchFormat.schemaIdOffset;
import static org.apache.fluss.record.TestData.DEFAULT_SCHEMA_ID;
import static org.apache.fluss.testutils.DataTestUtils.createRecordsWithoutBaseLogOffset;

/** Record batches of column groups, valid and deliberately broken, for the FIP-45 tests. */
public final class ColumnGroupTestRecords {

    /** The row type of a column group that holds one STRING column. */
    public static final RowType STRING_GROUP_ROW_TYPE = RowType.of(DataTypes.STRING());

    private ColumnGroupTestRecords() {}

    /**
     * One batch of rows of a one-STRING-column group, as an {@code appendColumns} writer encodes
     * them: of {@code (int, string)} rows, the string is the value of the group column.
     */
    public static MemoryLogRecords stringGroupRecords(List<Object[]> rows) throws Exception {
        return stringGroupRecords(DEFAULT_SCHEMA_ID, rows);
    }

    /** As {@link #stringGroupRecords(List)}, with the schema id of the batch. */
    public static MemoryLogRecords stringGroupRecords(int schemaId, List<Object[]> rows)
            throws Exception {
        List<Object[]> values = new ArrayList<>();
        for (Object[] row : rows) {
            values.add(new Object[] {row[row.length - 1]});
        }
        return groupRecords(STRING_GROUP_ROW_TYPE, schemaId, values);
    }

    /** One append-only batch of {@code rows} of {@code rowType}, written under a schema id. */
    public static MemoryLogRecords groupRecords(RowType rowType, int schemaId, List<Object[]> rows)
            throws Exception {
        return createRecordsWithoutBaseLogOffset(
                rowType,
                schemaId,
                0L,
                System.currentTimeMillis(),
                CURRENT_LOG_MAGIC_VALUE,
                rows,
                LogFormat.ARROW,
                true);
    }

    /** A copy of the bytes of {@code records}. */
    public static byte[] bytesOf(MemoryLogRecords records) {
        byte[] bytes = new byte[records.sizeInBytes()];
        records.getMemorySegment().get(records.getPosition(), bytes);
        return bytes;
    }

    /** The batches of all {@code records} one after the other, as one request carries them. */
    public static MemoryLogRecords concat(MemoryLogRecords... records) {
        int size = 0;
        for (MemoryLogRecords each : records) {
            size += each.sizeInBytes();
        }
        byte[] bytes = new byte[size];
        int position = 0;
        for (MemoryLogRecords each : records) {
            byte[] part = bytesOf(each);
            System.arraycopy(part, 0, bytes, position, part.length);
            position += part.length;
        }
        return MemoryLogRecords.pointToBytes(bytes);
    }

    /** A copy of the single batch {@code records} with one byte of its body flipped. */
    public static MemoryLogRecords withFlippedBodyByte(MemoryLogRecords records) {
        byte[] bytes = bytesOf(records);
        bytes[bytes.length - 1] ^= 0x55;
        return MemoryLogRecords.pointToBytes(bytes);
    }

    /**
     * A copy of the single batch {@code records} whose header declares {@code recordCount} records,
     * with a CRC that is correct for the changed batch.
     */
    public static MemoryLogRecords withRecordCount(MemoryLogRecords records, int recordCount) {
        byte[] bytes = bytesOf(records);
        MemorySegment segment = MemorySegment.wrap(bytes);
        byte magic = segment.get(MAGIC_OFFSET);
        segment.putInt(recordsCountOffset(magic), recordCount);
        return MemoryLogRecords.pointToBytes(withCrc(bytes, magic));
    }

    /**
     * A copy of the single batch {@code records} cut down to its header, declaring no record, with
     * a CRC that is correct for it.
     */
    public static MemoryLogRecords emptyBatchOf(MemoryLogRecords records) {
        byte[] all = bytesOf(records);
        byte magic = all[MAGIC_OFFSET];
        byte[] bytes = Arrays.copyOf(all, recordBatchHeaderSize(magic));
        MemorySegment segment = MemorySegment.wrap(bytes);
        segment.putInt(LENGTH_OFFSET, bytes.length - LOG_OVERHEAD);
        segment.putInt(recordsCountOffset(magic), 0);
        return MemoryLogRecords.pointToBytes(withCrc(bytes, magic));
    }

    /** A copy of the single batch {@code records} with another magic value in its header. */
    public static MemoryLogRecords withMagic(MemoryLogRecords records, byte magic) {
        byte[] bytes = bytesOf(records);
        bytes[MAGIC_OFFSET] = magic;
        return MemoryLogRecords.pointToBytes(bytes);
    }

    private static byte[] withCrc(byte[] bytes, byte magic) {
        int from = schemaIdOffset(magic);
        long crc = Crc32C.compute(bytes, from, bytes.length - from);
        MemorySegment.wrap(bytes).putInt(crcOffset(magic), (int) crc);
        return bytes;
    }
}
