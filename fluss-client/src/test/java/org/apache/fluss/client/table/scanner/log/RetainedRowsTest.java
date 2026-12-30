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

import org.apache.fluss.client.table.scanner.ScanRecord;
import org.apache.fluss.compression.ArrowCompressionInfo;
import org.apache.fluss.exception.FetchException;
import org.apache.fluss.metadata.LogFormat;
import org.apache.fluss.metadata.Schema;
import org.apache.fluss.metadata.SchemaInfo;
import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.metadata.TableDescriptor;
import org.apache.fluss.metadata.TableInfo;
import org.apache.fluss.metadata.TablePath;
import org.apache.fluss.record.ChangeType;
import org.apache.fluss.record.LogRecord;
import org.apache.fluss.record.LogRecordBatch;
import org.apache.fluss.record.LogRecordReadContext;
import org.apache.fluss.record.LogRecords;
import org.apache.fluss.record.MemoryLogRecords;
import org.apache.fluss.record.TestingSchemaGetter;
import org.apache.fluss.rpc.entity.ColumnGroupFetchResult;
import org.apache.fluss.rpc.entity.FetchLogResultForBucket;
import org.apache.fluss.shaded.arrow.org.apache.arrow.memory.ChunkedAllocationManager;
import org.apache.fluss.shaded.netty4.io.netty.buffer.ByteBuf;
import org.apache.fluss.shaded.netty4.io.netty.buffer.Unpooled;
import org.apache.fluss.types.DataTypes;
import org.apache.fluss.types.RowType;
import org.apache.fluss.utils.CloseableIterator;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Random;

import static org.apache.fluss.record.LogRecordBatchFormat.LOG_MAGIC_VALUE_V1;
import static org.apache.fluss.record.LogRecordBatchFormat.NO_BATCH_SEQUENCE;
import static org.apache.fluss.record.LogRecordBatchFormat.NO_WRITER_ID;
import static org.apache.fluss.record.TestData.DEFAULT_REMOTE_DATA_DIR;
import static org.apache.fluss.testutils.DataTestUtils.createBasicMemoryLogRecords;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Tests of the base rows a reader of column groups keeps between fetches (FIP-45): {@link
 * RetainedBaseRows}, {@link HeldBaseBatches} and the fetch that resumes them.
 */
class RetainedRowsTest {

    private static final String GROUP = "geo";
    private static final long TABLE_ID = 4711L;
    private static final TablePath TABLE_PATH = TablePath.of("test_db", "retained_rows");
    private static final Schema SCHEMA =
            Schema.newBuilder()
                    .column("a", DataTypes.INT())
                    .column("b", DataTypes.STRING())
                    .column("geo", DataTypes.STRING())
                    .columnGroup(GROUP)
                    .build();
    private static final TableInfo TABLE_INFO =
            TableInfo.of(
                    TABLE_PATH,
                    TABLE_ID,
                    1,
                    TableDescriptor.builder().schema(SCHEMA).distributedBy(1).build(),
                    DEFAULT_REMOTE_DATA_DIR,
                    System.currentTimeMillis(),
                    System.currentTimeMillis());

    /**
     * The kinds of batches a reader may hold. Records of an append-only Arrow batch are decoded
     * into memory of the read context when the batch is opened, so an open batch is kept as it is;
     * a batch with change types keeps reading the batch memory and is copied and opened again.
     * Without compression the decoded vectors must not be views of the response either.
     */
    private enum Flavor {
        APPEND_ONLY_COMPRESSED(true, ArrowCompressionInfo.DEFAULT_COMPRESSION),
        APPEND_ONLY_UNCOMPRESSED(true, ArrowCompressionInfo.NO_COMPRESSION),
        CHANGE_TYPES_COMPRESSED(false, ArrowCompressionInfo.DEFAULT_COMPRESSION),
        CHANGE_TYPES_UNCOMPRESSED(false, ArrowCompressionInfo.NO_COMPRESSION);

        private final boolean appendOnly;
        private final ArrowCompressionInfo compression;

        Flavor(boolean appendOnly, ArrowCompressionInfo compression) {
            this.appendOnly = appendOnly;
            this.compression = compression;
        }

        /** The wire bytes kept of an open batch of {@code batchBytes} bytes that is held. */
        private long heldBytesOfOpenBatch(long batchBytes) {
            return appendOnly ? 0L : batchBytes;
        }
    }

    private final TableBucket tb = new TableBucket(TABLE_ID, 0);
    private Flavor flavor;
    private final List<ByteBuf> responseBuffers = new ArrayList<>();
    private LogScannerStatus status;
    private ColumnGroupReadPlan plan;
    private LogRecordReadContext baseContext;
    private Map<String, LogRecordReadContext> groupContexts;

    @BeforeEach
    void setup() {
        status = new LogScannerStatus();
        status.assignScanBuckets(Collections.singletonMap(tb, 0L));
        TestingSchemaGetter schemaGetter = new TestingSchemaGetter(new SchemaInfo(SCHEMA, 1));
        ChunkedAllocationManager.ChunkedFactory allocation =
                new ChunkedAllocationManager.ChunkedFactory();
        plan = ColumnGroupReadPlan.of(SCHEMA, null);
        baseContext =
                plan.createBaseContext(
                        TABLE_INFO,
                        false,
                        LogRecordReadContext.SchemaResolution.DYNAMIC,
                        schemaGetter,
                        allocation);
        groupContexts = plan.createGroupContexts(TABLE_INFO, schemaGetter, allocation);
    }

    @AfterEach
    void close() {
        status.dropRetainedRows(bucket -> true);
        baseContext.close();
        groupContexts.values().forEach(LogRecordReadContext::close);
        // whatever the test did, no response buffer may be left referenced or released twice
        for (ByteBuf buffer : responseBuffers) {
            assertThat(buffer.refCnt()).isEqualTo(0);
        }
    }

    @ParameterizedTest
    @EnumSource(Flavor.class)
    void testHeldBaseBatchIsCopiedOnceAndNoResponseIsKept(Flavor flavor) throws Exception {
        this.flavor = flavor;
        // one base batch of 3000 narrow rows; every fetch brings group rows for one more of them
        int total = 3000;
        MemoryLogRecords baseBatch = baseRows(0, total);
        int baseBatchBytes = baseBatch.sizeInBytes();
        ByteBuf first = newResponseBuffer();
        DefaultCompletedFetch fetch = fetch(0L, baseBatch, groupRows(0, 1), first, null);
        assertRows(fetch.fetchRecords(100), 0, 1);
        // the response is let go as soon as its fetch is read; to prove that nothing held
        // points into it, its bytes are overwritten
        assertThat(first.refCnt()).isEqualTo(0);
        scribble(baseBatch);
        RetainedRows retained = status.retainedRows(tb);
        assertThat(retained.nextOffset()).isEqualTo(1L);
        assertThat(retained.baseHeldEndOffset()).isEqualTo(total);
        assertThat(retained.groupHeldEndOffsets()).isEmpty();
        HeldBatches batches = retained.baseBatches();

        for (int offset = 1; offset < total - 1; offset++) {
            ByteBuf groupOnly = newResponseBuffer();
            MemoryLogRecords group = groupRows(offset, offset + 1);
            fetch = resume(retained, MemoryLogRecords.EMPTY, group, groupOnly);
            assertRows(fetch.fetchRecords(100), offset, offset + 1);
            assertThat(fetch.isConsumed()).isTrue();
            assertThat(fetch.nextFetchOffset()).isEqualTo(offset + 1);
            assertThat(groupOnly.refCnt()).isEqualTo(0);
            scribble(group);

            retained = status.retainedRows(tb);
            assertThat(retained.nextOffset()).isEqualTo(offset + 1);
            assertThat(retained.baseHeldEndOffset()).isEqualTo(total);
            assertThat(retained.groupHeldEndOffsets()).isEmpty();
            // What is held is the one base batch, in memory of its own, however many fetches
            // it takes; it was copied once and is handed on as it is.
            assertThat(retained.readsFromResponse()).isFalse();
            assertThat(retained.ownedBytes())
                    .isEqualTo(flavor.heldBytesOfOpenBatch(baseBatchBytes));
            assertThat(retained.baseBatches()).isSameAs(batches);
            assertThat(batches.bytesCopied())
                    .isEqualTo(flavor.heldBytesOfOpenBatch(baseBatchBytes));
            assertThat(retained.heldRows()).isEqualTo(total - offset - 1);
        }

        // the last group row: everything is emitted, nothing is held any more
        ByteBuf last = newResponseBuffer();
        fetch = resume(retained, MemoryLogRecords.EMPTY, groupRows(total - 1, total), last);
        assertRows(fetch.fetchRecords(100), total - 1, total);
        assertThat(fetch.fetchRecords(100)).isEmpty();
        assertThat(fetch.isConsumed()).isTrue();
        assertThat(fetch.nextFetchOffset()).isEqualTo(total);
        assertThat(status.retainedRows(tb)).isNull();
        assertThat(status.retainedBytes()).isEqualTo(0);
        assertThat(status.maxRetainedBytes())
                .isEqualTo(flavor.heldBytesOfOpenBatch(baseBatchBytes));
        assertThat(status.maxRetainedRows()).isEqualTo(total - 1);
    }

    @ParameterizedTest
    @EnumSource(Flavor.class)
    void testHeldGroupBatchIsCopiedOnceAndNoResponseIsKept(Flavor flavor) throws Exception {
        this.flavor = flavor;
        // the mirror image: one group batch of 3000 rows, and base rows that arrive in batches
        // of 7
        int total = 3003;
        MemoryLogRecords groupBatch = groupRows(0, total);
        int groupBatchBytes = groupBatch.sizeInBytes();
        ByteBuf first = newResponseBuffer();
        DefaultCompletedFetch fetch = fetch(0L, baseRows(0, 7), groupBatch, first, null);
        assertRows(fetch.fetchRecords(100), 0, 7);
        assertThat(fetch.fetchRecords(100)).isEmpty();
        assertThat(fetch.isConsumed()).isTrue();
        assertThat(first.refCnt()).isEqualTo(0);
        scribble(groupBatch);
        RetainedRows retained = status.retainedRows(tb);
        ColumnGroupStitcher stitcher = retained.stitcher();

        for (int offset = 7; offset < total - 7; offset += 7) {
            assertThat(retained.nextOffset()).isEqualTo(offset);
            // no base rows are held, the group is held to its end
            assertThat(retained.baseHeldEndOffset()).isEqualTo(-1L);
            assertThat(retained.pendingRecord()).isNull();
            assertThat(retained.groupHeldEndOffsets())
                    .isEqualTo(Collections.singletonMap(GROUP, (long) total));
            assertThat(retained.readsFromResponse()).isFalse();
            assertThat(retained.ownedBytes())
                    .isEqualTo(flavor.heldBytesOfOpenBatch(groupBatchBytes));
            assertThat(stitcher.bytesCopied())
                    .isEqualTo(flavor.heldBytesOfOpenBatch(groupBatchBytes));
            assertThat(retained.heldRows()).isEqualTo(total - offset);

            ByteBuf baseOnly = newResponseBuffer();
            MemoryLogRecords base = baseRows(offset, offset + 7);
            fetch = resume(retained, base, MemoryLogRecords.EMPTY, baseOnly);
            // read in two steps, so that the held batch is also resumed within a fetch
            assertRows(fetch.fetchRecords(3), offset, offset + 3);
            assertRows(fetch.fetchRecords(100), offset + 3, offset + 7);
            assertThat(fetch.fetchRecords(100)).isEmpty();
            assertThat(baseOnly.refCnt()).isEqualTo(0);
            scribble(base);
            retained = status.retainedRows(tb);
            assertThat(retained.stitcher()).isSameAs(stitcher);
        }

        ByteBuf last = newResponseBuffer();
        fetch = resume(retained, baseRows(total - 7, total), MemoryLogRecords.EMPTY, last);
        assertRows(fetch.fetchRecords(100), total - 7, total);
        assertThat(fetch.fetchRecords(100)).isEmpty();
        assertThat(fetch.nextFetchOffset()).isEqualTo(total);
        assertThat(status.retainedRows(tb)).isNull();
        // the group batch was received once
        assertThat(stitcher.batchesAdded()).isEqualTo(1);
        assertThat(status.maxRetainedBytes())
                .isEqualTo(flavor.heldBytesOfOpenBatch(groupBatchBytes));
    }

    @ParameterizedTest
    @EnumSource(Flavor.class)
    void testBatchesOfEitherStreamOutlastFetchesWithRandomBoundaries(Flavor flavor)
            throws Exception {
        this.flavor = flavor;
        // Base and group batches of random sizes that never line up, shipped by a stand-in for
        // the server that follows the rule of the fetch protocol: every stream is sent from
        // where the reader's rows of it end, and group batches only as far as base rows go.
        Random random = new Random(45);
        int total = 5000;
        List<int[]> baseBatches = randomBatches(random, total, 60);
        List<int[]> groupBatches = randomBatches(random, total, 400);
        // what one decoded batch of each stream takes in its read context, at most
        long largestDecodedBase = 0;
        for (int[] batch : baseBatches) {
            largestDecodedBase =
                    Math.max(
                            largestDecodedBase,
                            decodedBytes(baseRows(batch[0], batch[1]), baseContext));
        }
        long largestDecodedGroup = 0;
        for (int[] batch : groupBatches) {
            largestDecodedGroup =
                    Math.max(
                            largestDecodedGroup,
                            decodedBytes(groupRows(batch[0], batch[1]), groupContexts.get(GROUP)));
        }
        assertThat(largestDecodedBase).isPositive();
        assertThat(largestDecodedGroup).isPositive();
        long maxAllocated = 0;
        int largestBase = 0;
        int largestGroup = 0;
        int nextBase = 0;
        int nextGroup = 0;
        long position = 0;
        long baseRowsShipped = 0;
        long groupRowsShipped = 0;
        RetainedRows retained = null;
        int fetches = 0;
        while (position < total) {
            fetches++;
            long baseHeld = retained == null ? -1L : retained.baseHeldEndOffset();
            Long groupHeld = retained == null ? null : retained.groupHeldEndOffsets().get(GROUP);
            // what is announced is exactly what was shipped and not emitted
            assertThat(baseHeld)
                    .isIn(-1L, nextBase == 0 ? -1L : (long) baseBatches.get(nextBase - 1)[1]);
            if (groupHeld != null) {
                assertThat(groupHeld).isEqualTo((long) groupBatches.get(nextGroup - 1)[1]);
            }
            // never rows of both streams (the reader emits until one runs out)
            assertThat(baseHeld >= 0 && groupHeld != null).isFalse();

            // group: up to 2 batches from where the reader's rows end
            List<MemoryLogRecords> group = new ArrayList<>();
            long groupEnd = groupHeld == null ? position : groupHeld;
            int plannedGroup = nextGroup;
            for (int i = 0; i < 1 + random.nextInt(2) && plannedGroup < groupBatches.size(); i++) {
                groupEnd = groupBatches.get(plannedGroup++)[1];
            }
            // base: up to 3 batches from where the reader's rows end, below the group's end
            List<MemoryLogRecords> base = new ArrayList<>();
            long baseEnd = baseHeld < 0 ? position : baseHeld;
            for (int i = 0;
                    i < 1 + random.nextInt(3)
                            && nextBase < baseBatches.size()
                            && baseBatches.get(nextBase)[0] < groupEnd;
                    i++) {
                int[] batch = baseBatches.get(nextBase++);
                MemoryLogRecords records = baseRows(batch[0], batch[1]);
                largestBase = Math.max(largestBase, records.sizeInBytes());
                base.add(records);
                baseEnd = batch[1];
                baseRowsShipped += batch[1] - batch[0];
            }
            long lastOffset = Math.min(baseEnd, groupEnd) - 1;
            while (nextGroup < plannedGroup && groupBatches.get(nextGroup)[0] <= lastOffset) {
                int[] batch = groupBatches.get(nextGroup++);
                MemoryLogRecords records = groupRows(batch[0], batch[1]);
                largestGroup = Math.max(largestGroup, records.sizeInBytes());
                group.add(records);
                groupRowsShipped += batch[1] - batch[0];
            }
            assertThat(base.isEmpty() && group.isEmpty()).isFalse();

            ByteBuf buffer = newResponseBuffer();
            MemoryLogRecords baseRecords = concat(base);
            MemoryLogRecords groupRecords = concat(group);
            DefaultCompletedFetch fetch =
                    retained == null
                            ? fetch(position, baseRecords, groupRecords, buffer, null)
                            : resume(retained, baseRecords, groupRecords, buffer);
            int expectedEnd = (int) lastOffset + 1;
            // read in steps of random size
            while (position < expectedEnd) {
                int step = 1 + random.nextInt(97);
                List<ScanRecord> records = fetch.fetchRecords(step);
                int count = (int) Math.min(step, expectedEnd - position);
                assertRows(records, (int) position, (int) position + count);
                position += count;
            }
            assertThat(fetch.fetchRecords(10)).isEmpty();
            assertThat(fetch.isConsumed()).isTrue();
            assertThat(fetch.nextFetchOffset()).isEqualTo(position);
            assertThat(buffer.refCnt()).isEqualTo(0);
            scribble(baseRecords);
            scribble(groupRecords);

            retained = status.retainedRows(tb);
            if (retained != null) {
                assertThat(retained.nextOffset()).isEqualTo(position);
                assertThat(retained.readsFromResponse()).isFalse();
                // the bound: at most the one batch of each stream that reaches beyond the
                // position
                assertThat(retained.ownedBytes()).isLessThanOrEqualTo(largestBase + largestGroup);
            }
            // What is really held between fetches are decoded batches: at most one of each
            // stream, in the read context of that stream, however many fetches went by.
            long baseAllocated = baseContext.getBufferAllocator().getAllocatedMemory();
            long groupAllocated =
                    groupContexts.get(GROUP).getBufferAllocator().getAllocatedMemory();
            assertThat(baseAllocated).isLessThanOrEqualTo(largestDecodedBase);
            assertThat(groupAllocated).isLessThanOrEqualTo(largestDecodedGroup);
            if (retained == null) {
                assertThat(baseAllocated + groupAllocated).isEqualTo(0);
            }
            maxAllocated = Math.max(maxAllocated, baseAllocated + groupAllocated);
        }
        assertThat(maxAllocated).isPositive();
        assertThat(baseContext.getBufferAllocator().getAllocatedMemory()).isEqualTo(0);
        assertThat(groupContexts.get(GROUP).getBufferAllocator().getAllocatedMemory()).isEqualTo(0);
        assertThat(status.retainedRows(tb)).isNull();
        // every batch of either stream was shipped once
        assertThat(baseRowsShipped).isEqualTo(total);
        assertThat(groupRowsShipped).isEqualTo(total);
        assertThat(status.maxRetainedBytes()).isLessThanOrEqualTo(largestBase + largestGroup);
        if (!flavor.appendOnly) {
            // an open batch with change types is kept as wire bytes; an open append-only batch
            // stays decoded and none of its bytes are kept
            assertThat(status.maxRetainedBytes()).isPositive();
        }
        assertThat(status.maxRetainedRows()).isPositive();
        assertThat(fetches).isGreaterThan(20);
    }

    @ParameterizedTest
    @EnumSource(Flavor.class)
    void testEveryDropForgetsTheRowsOnce(Flavor flavor) throws Exception {
        this.flavor = flavor;
        // seek: the bucket is assigned a new position
        RetainedRows retained = retain();
        status.assignScanBuckets(Collections.singletonMap(tb, 7L));
        assertDropped(retained);

        // unsubscribe
        retained = retain();
        status.unassignScanBuckets(Collections.singletonList(tb));
        assertDropped(retained);
        status.assignScanBuckets(Collections.singletonMap(tb, 0L));

        // What the fetcher does for a different leader at request time, an error in the
        // response, a failed request and a response answered from remote storage: it drops
        // the rows it announced, if they are still the ones held.
        retained = retain();
        status.dropRetainedRows(tb, retained);
        assertDropped(retained);
        // a second response for the same announcement changes nothing
        status.dropRetainedRows(tb, retained);
        assertThat(status.takeRetainedRows(tb, retained)).isFalse();

        // a stale announcement does not drop what is held now
        RetainedRows current = retain();
        status.dropRetainedRows(tb, retained);
        assertThat(status.retainedRows(tb)).isSameAs(current);
        assertThat(current.heldRows()).isPositive();

        // close and unregister: everything matching goes
        status.dropRetainedRows(bucket -> bucket.getTableId() == TABLE_ID);
        assertDropped(current);

        // replaced by newer rows for the bucket
        retained = retain();
        RetainedRows replacement = retain();
        assertThat(replacement).isNotSameAs(retained);
        assertThat(retained.isReleased()).isTrue();
        assertThat(retained.ownedBytes()).isEqualTo(0);
        status.dropRetainedRows(tb);
        assertDropped(replacement);

        // the same for held group rows
        retained = retainGroupRows();
        assertThat(retained.groupHeldEndOffsets()).isEqualTo(Collections.singletonMap(GROUP, 10L));
        status.assignScanBuckets(Collections.singletonMap(tb, 2L));
        assertDropped(retained);
    }

    @ParameterizedTest
    @EnumSource(Flavor.class)
    void testFetchThatResumedHeldRowsForgetsThemWhenDrained(Flavor flavor) throws Exception {
        this.flavor = flavor;
        // a fetch that took the held rows over and is thrown away unread (the buffered fetches
        // are drained on seek, unsubscribe and close)
        RetainedRows retained = retain();
        ByteBuf second = newResponseBuffer();
        DefaultCompletedFetch fetch =
                resume(retained, MemoryLogRecords.EMPTY, groupRows(4, 8), second);
        HeldBatches baseBatches = retained.baseBatches();
        ColumnGroupStitcher stitcher = retained.stitcher();
        fetch.drain();
        fetch.drain();
        assertThat(second.refCnt()).isEqualTo(0);
        assertThat(status.retainedRows(tb)).isNull();
        assertThat(baseBatches.ownedBytes()).isEqualTo(0);
        assertThat(baseBatches.hasNext()).isFalse();
        assertThat(stitcher.ownedBytes()).isEqualTo(0);
        // the handed-over state no longer owns anything
        retained.release();

        // the same with held group rows
        retained = retainGroupRows();
        stitcher = retained.stitcher();
        fetch = resume(retained, baseRows(4, 8), MemoryLogRecords.EMPTY, newResponseBuffer());
        fetch.drain();
        assertThat(status.retainedRows(tb)).isNull();
        assertThat(stitcher.ownedBytes()).isEqualTo(0);

        // a fetch that is partly read, with rows left in the open batch
        ByteBuf first = newResponseBuffer();
        fetch = fetch(0L, baseRows(0, 10), groupRows(0, 10), first, null);
        assertRows(fetch.fetchRecords(3), 0, 3);
        assertThat(first.refCnt()).isEqualTo(1);
        fetch.drain();
        assertThat(first.refCnt()).isEqualTo(0);
        assertThat(status.retainedRows(tb)).isNull();
    }

    @ParameterizedTest
    @EnumSource(Flavor.class)
    void testGroupRowsThatDoNotStartAtThePositionAreNotAnnounced(Flavor flavor) throws Exception {
        this.flavor = flavor;
        // the group rows of the response start beyond the position (they never do for a
        // response of the server; what is announced must still be true)
        DefaultCompletedFetch fetch =
                fetch(0L, baseRows(0, 4), groupRows(2, 10), newResponseBuffer(), null);
        assertThat(fetch.fetchRecords(100)).isEmpty();
        assertThat(fetch.nextFetchOffset()).isEqualTo(0L);
        RetainedRows retained = status.retainedRows(tb);
        // the base rows are held from the position on; the group rows are not held "from 0"
        assertThat(retained.nextOffset()).isEqualTo(0L);
        assertThat(retained.baseHeldEndOffset()).isEqualTo(4L);
        assertThat(retained.groupHeldEndOffsets()).isEmpty();
        assertThat(retained.stitcher().ownedBytes()).isEqualTo(0);

        // with the missing rows the fetch goes on
        fetch = resume(retained, MemoryLogRecords.EMPTY, groupRows(0, 4), newResponseBuffer());
        assertRows(fetch.fetchRecords(100), 0, 4);
        assertThat(fetch.fetchRecords(100)).isEmpty();
        assertThat(status.retainedRows(tb)).isNull();
    }

    @ParameterizedTest
    @EnumSource(Flavor.class)
    void testFilteredRunWhileGroupRowsAreHeld(Flavor flavor) throws Exception {
        this.flavor = flavor;
        // base rows [0, 4) and the group batch [0, 10): the group rows from 4 on are held
        RetainedRows retained = retainGroupRows();

        // The filter of the reader drops every base batch from 4 to 7: the response has no
        // records, only the offset to go on from. The position moves there, and the group rows
        // from there on are still held.
        ByteBuf buffer = newResponseBuffer();
        assertThat(status.takeRetainedRows(tb, retained)).isTrue();
        DefaultCompletedFetch fetch =
                fetch(4L, MemoryLogRecords.EMPTY, MemoryLogRecords.EMPTY, buffer, retained, 7L);
        assertThat(fetch.fetchRecords(100)).isEmpty();
        assertThat(fetch.isConsumed()).isTrue();
        assertThat(fetch.nextFetchOffset()).isEqualTo(7L);
        assertThat(buffer.refCnt()).isEqualTo(0);
        retained = status.retainedRows(tb);
        assertThat(retained.nextOffset()).isEqualTo(7L);
        assertThat(retained.baseHeldEndOffset()).isEqualTo(-1L);
        assertThat(retained.groupHeldEndOffsets()).isEqualTo(Collections.singletonMap(GROUP, 10L));
        assertThat(retained.readsFromResponse()).isFalse();

        // base rows [7, 9) match again, and the filter drops what follows up to 12, beyond the
        // group rows held: they are stitched to the right rows, and then nothing is held
        fetch =
                fetch(
                        7L,
                        baseRows(7, 9),
                        MemoryLogRecords.EMPTY,
                        newResponseBuffer(),
                        take(retained),
                        12L);
        assertRows(fetch.fetchRecords(100), 7, 9);
        assertThat(fetch.fetchRecords(100)).isEmpty();
        assertThat(fetch.nextFetchOffset()).isEqualTo(12L);
        assertThat(status.retainedRows(tb)).isNull();
    }

    @ParameterizedTest
    @EnumSource(Flavor.class)
    void testFilteredRunWhileBaseRowsAreHeld(Flavor flavor) throws Exception {
        this.flavor = flavor;
        // base rows [0, 10) with group rows [0, 4): the base rows from 4 on are held
        RetainedRows retained = retain();

        // The group rows for them arrive; no base batch after them passes the filter up to 25.
        DefaultCompletedFetch fetch =
                fetch(
                        4L,
                        MemoryLogRecords.EMPTY,
                        groupRows(4, 30),
                        newResponseBuffer(),
                        take(retained),
                        25L);
        assertRows(fetch.fetchRecords(100), 4, 10);
        assertThat(fetch.fetchRecords(100)).isEmpty();
        assertThat(fetch.nextFetchOffset()).isEqualTo(25L);
        // the group rows from 25 on are held
        retained = status.retainedRows(tb);
        assertThat(retained.nextOffset()).isEqualTo(25L);
        assertThat(retained.baseHeldEndOffset()).isEqualTo(-1L);
        assertThat(retained.groupHeldEndOffsets()).isEqualTo(Collections.singletonMap(GROUP, 30L));

        // base batches with a gap between them (the filter dropped [27, 28)), and a filtered
        // end beyond everything
        List<MemoryLogRecords> base = new ArrayList<>();
        base.add(baseRows(25, 27));
        base.add(baseRows(28, 30));
        fetch =
                fetch(
                        25L,
                        concat(base),
                        MemoryLogRecords.EMPTY,
                        newResponseBuffer(),
                        take(retained),
                        40L);
        List<ScanRecord> records = fetch.fetchRecords(100);
        assertRows(records.subList(0, 2), 25, 27);
        assertRows(records.subList(2, 4), 28, 30);
        assertThat(records).hasSize(4);
        assertThat(fetch.fetchRecords(100)).isEmpty();
        assertThat(fetch.nextFetchOffset()).isEqualTo(40L);
        assertThat(status.retainedRows(tb)).isNull();
    }

    @ParameterizedTest
    @EnumSource(Flavor.class)
    void testBaseRowsBehindAGapAtTheWatermarkAreRefused(Flavor flavor) throws Exception {
        this.flavor = flavor;
        // The group is at 4. A response for [0, 4) whose base rows were all dropped by a
        // filter must not carry base rows from beyond: the rows in [4, 20) were not looked at.
        DefaultCompletedFetch fetch =
                fetch(0L, baseRows(20, 24), groupRows(0, 4), newResponseBuffer(), null, -1L, 4L);
        DefaultCompletedFetch refused = fetch;
        assertThatThrownBy(() -> refused.fetchRecords(100))
                .isInstanceOf(FetchException.class)
                .hasRootCauseInstanceOf(IllegalStateException.class)
                .rootCause()
                .hasMessageContaining("behind a gap");
        // the position did not move, and nothing is held
        assertThat(fetch.nextFetchOffset()).isEqualTo(0L);
        assertThat(status.retainedRows(tb)).isNull();
        fetch.drain();

        // below the watermark a gap is what a filter leaves: the reader moves over it
        fetch = fetch(0L, baseRows(20, 24), groupRows(0, 4), newResponseBuffer(), null, -1L, 30L);
        assertThat(fetch.fetchRecords(100)).isEmpty();
        assertThat(fetch.nextFetchOffset()).isEqualTo(20L);
        assertThat(status.retainedRows(tb).baseHeldEndOffset()).isEqualTo(24L);
    }

    /** The bytes the read context allocates for the one batch of {@code records} when open. */
    private static long decodedBytes(MemoryLogRecords records, LogRecordReadContext context) {
        long before = context.getBufferAllocator().getAllocatedMemory();
        LogRecordBatch batch = records.batches().iterator().next();
        try (CloseableIterator<LogRecord> rows = batch.records(context)) {
            assertThat(rows.hasNext()).isTrue();
            return context.getBufferAllocator().getAllocatedMemory() - before;
        } finally {
            assertThat(context.getBufferAllocator().getAllocatedMemory()).isEqualTo(before);
        }
    }

    @ParameterizedTest
    @EnumSource(Flavor.class)
    void testGroupStreamWithGapsBetweenTheRowsThatPassAFilter(Flavor flavor) throws Exception {
        this.flavor = flavor;
        // Base batches that passed a filter, with rows dropped in between, and of the group
        // only the batches that hold a row of them: [8, 16) for [10, 14), [28, 36) for
        // [30, 34), nothing for the gap.
        List<MemoryLogRecords> base = new ArrayList<>();
        base.add(baseRows(10, 14));
        base.add(baseRows(30, 34));
        List<MemoryLogRecords> group = new ArrayList<>();
        group.add(groupRows(8, 16));
        group.add(groupRows(28, 36));
        ByteBuf buffer = newResponseBuffer();
        MemoryLogRecords baseRecords = concat(base);
        MemoryLogRecords groupRecords = concat(group);
        DefaultCompletedFetch fetch = fetch(0L, baseRecords, groupRecords, buffer, null, 40L);
        List<ScanRecord> records = fetch.fetchRecords(100);
        assertRows(records.subList(0, 4), 10, 14);
        assertRows(records.subList(4, 8), 30, 34);
        assertThat(records).hasSize(8);
        assertThat(fetch.fetchRecords(100)).isEmpty();
        // everything up to 40 is done; the group rows [34, 36) lie below and are dropped
        assertThat(fetch.nextFetchOffset()).isEqualTo(40L);
        assertThat(status.retainedRows(tb)).isNull();
        assertThat(buffer.refCnt()).isEqualTo(0);

        // without a filtered end offset the reader goes on behind the last base row and holds
        // the group rows from there: they follow one another up to 36
        buffer = newResponseBuffer();
        fetch = fetch(0L, concat(base), concat(group), buffer, null);
        assertThat(fetch.fetchRecords(100)).hasSize(8);
        assertThat(fetch.fetchRecords(100)).isEmpty();
        assertThat(fetch.nextFetchOffset()).isEqualTo(34L);
        RetainedRows retained = status.retainedRows(tb);
        assertThat(retained.nextOffset()).isEqualTo(34L);
        assertThat(retained.groupHeldEndOffsets()).isEqualTo(Collections.singletonMap(GROUP, 36L));
        fetch = resume(retained, baseRows(34, 38), groupRows(36, 38), newResponseBuffer());
        assertRows(fetch.fetchRecords(100), 34, 38);
    }

    @ParameterizedTest
    @EnumSource(Flavor.class)
    void testRowsBehindAGapAreNotAnnouncedAsHeld(Flavor flavor) throws Exception {
        this.flavor = flavor;
        // The group runs out at 2 and has more rows behind a gap: "every row of the group from
        // 2 to 20" would be wrong, so nothing of the group is held. The base rows are.
        List<MemoryLogRecords> group = new ArrayList<>();
        group.add(groupRows(0, 2));
        group.add(groupRows(10, 20));
        DefaultCompletedFetch fetch =
                fetch(0L, baseRows(0, 4), concat(group), newResponseBuffer(), null);
        assertRows(fetch.fetchRecords(100), 0, 2);
        assertThat(fetch.fetchRecords(100)).isEmpty();
        RetainedRows retained = status.retainedRows(tb);
        assertThat(retained.nextOffset()).isEqualTo(2L);
        assertThat(retained.baseHeldEndOffset()).isEqualTo(4L);
        assertThat(retained.groupHeldEndOffsets()).isEmpty();
        fetch = resume(retained, MemoryLogRecords.EMPTY, groupRows(2, 4), newResponseBuffer());
        assertRows(fetch.fetchRecords(100), 2, 4);
        assertThat(fetch.fetchRecords(100)).isEmpty();
        assertThat(status.retainedRows(tb)).isNull();

        // The same for the base log: with base batches behind a gap left over, "every base row
        // from 2 to 14" would be wrong. Nothing is held, the reader fetches again from 2.
        status.assignScanBuckets(Collections.singletonMap(tb, 0L));
        List<MemoryLogRecords> base = new ArrayList<>();
        base.add(baseRows(0, 4));
        base.add(baseRows(10, 14));
        fetch = fetch(0L, concat(base), groupRows(0, 2), newResponseBuffer(), null);
        assertRows(fetch.fetchRecords(100), 0, 2);
        assertThat(fetch.fetchRecords(100)).isEmpty();
        assertThat(fetch.isConsumed()).isTrue();
        assertThat(fetch.nextFetchOffset()).isEqualTo(2L);
        assertThat(status.retainedRows(tb)).isNull();
    }

    private RetainedRows take(RetainedRows retained) {
        assertThat(status.takeRetainedRows(tb, retained)).isTrue();
        return retained;
    }

    // ------------------------------------------------------------------------------------------

    /** Base rows [0, 10) with group rows [0, 4): the base rows from 4 on are retained. */
    private RetainedRows retain() throws Exception {
        ByteBuf buffer = newResponseBuffer();
        DefaultCompletedFetch fetch = fetch(0L, baseRows(0, 10), groupRows(0, 4), buffer, null);
        assertRows(fetch.fetchRecords(100), 0, 4);
        RetainedRows retained = status.retainedRows(tb);
        assertThat(retained.nextOffset()).isEqualTo(4L);
        assertThat(retained.baseHeldEndOffset()).isEqualTo(10L);
        assertThat(retained.heldRows()).isPositive();
        assertThat(buffer.refCnt()).isEqualTo(0);
        return retained;
    }

    /** Base rows [0, 4) with group rows [0, 10): the group rows from 4 on are retained. */
    private RetainedRows retainGroupRows() throws Exception {
        ByteBuf buffer = newResponseBuffer();
        DefaultCompletedFetch fetch = fetch(0L, baseRows(0, 4), groupRows(0, 10), buffer, null);
        assertRows(fetch.fetchRecords(100), 0, 4);
        assertThat(fetch.fetchRecords(100)).isEmpty();
        RetainedRows retained = status.retainedRows(tb);
        assertThat(retained.nextOffset()).isEqualTo(4L);
        assertThat(retained.baseHeldEndOffset()).isEqualTo(-1L);
        assertThat(retained.heldRows()).isPositive();
        assertThat(buffer.refCnt()).isEqualTo(0);
        return retained;
    }

    private void assertDropped(RetainedRows retained) {
        assertThat(status.retainedRows(tb)).isNull();
        assertThat(retained.isReleased()).isTrue();
        assertThat(retained.ownedBytes()).isEqualTo(0);
        assertThat(retained.stitcher().ownedBytes()).isEqualTo(0);
        assertThat(status.retainedBytes()).isEqualTo(0);
        // releasing again changes nothing
        retained.release();
    }

    private DefaultCompletedFetch resume(
            RetainedRows retained, LogRecords base, LogRecords group, ByteBuf buffer) {
        assertThat(status.takeRetainedRows(tb, retained)).isTrue();
        return fetch(retained.nextOffset(), base, group, buffer, retained);
    }

    /** A completed fetch as the fetcher creates it; it takes over the reference to the buffer. */
    private DefaultCompletedFetch fetch(
            long fetchOffset,
            LogRecords base,
            LogRecords group,
            ByteBuf buffer,
            RetainedRows carriedOver) {
        return fetch(fetchOffset, base, group, buffer, carriedOver, -1L);
    }

    /** The same for a response with a filtered end offset (-1 for none). */
    private DefaultCompletedFetch fetch(
            long fetchOffset,
            LogRecords base,
            LogRecords group,
            ByteBuf buffer,
            RetainedRows carriedOver,
            long filteredEndOffset) {
        return fetch(fetchOffset, base, group, buffer, carriedOver, filteredEndOffset, 1_000_000L);
    }

    /** The same for a response that reports the given watermark of the column group. */
    private DefaultCompletedFetch fetch(
            long fetchOffset,
            LogRecords base,
            LogRecords group,
            ByteBuf buffer,
            RetainedRows carriedOver,
            long filteredEndOffset,
            long groupHighWatermark) {
        FetchLogResultForBucket result =
                FetchLogResultForBucket.records(
                                tb,
                                base,
                                1_000_000L,
                                filteredEndOffset < 0 ? -1L : filteredEndOffset,
                                -1L)
                        .withColumnGroups(
                                Collections.singletonMap(
                                        GROUP,
                                        new ColumnGroupFetchResult(
                                                GROUP, groupHighWatermark, group)));
        ColumnGroupStitcher stitcher =
                carriedOver != null
                        ? carriedOver.stitcher()
                        : new ColumnGroupStitcher(plan, groupContexts, true);
        stitcher.add(result.columnGroups());
        return new DefaultCompletedFetch(
                tb,
                TABLE_PATH,
                result,
                baseContext,
                status,
                true,
                fetchOffset,
                buffer,
                stitcher,
                carriedOver);
    }

    /**
     * A buffer standing for a fetch response, to be used for one fetch. Its initial reference is
     * the one the fetcher takes for the completed fetch.
     */
    private ByteBuf newResponseBuffer() {
        ByteBuf buffer = Unpooled.buffer(8);
        responseBuffers.add(buffer);
        return buffer;
    }

    /** Overwrites the bytes of records, as happens to a response buffer that was released. */
    private static void scribble(MemoryLogRecords records) {
        for (int i = 0; i < records.sizeInBytes(); i++) {
            records.getMemorySegment().put(records.getPosition() + i, (byte) 0x5a);
        }
    }

    private static MemoryLogRecords concat(List<MemoryLogRecords> batches) {
        int size = 0;
        for (MemoryLogRecords records : batches) {
            size += records.sizeInBytes();
        }
        if (size == 0) {
            return MemoryLogRecords.EMPTY;
        }
        byte[] bytes = new byte[size];
        int position = 0;
        for (MemoryLogRecords records : batches) {
            records.getMemorySegment()
                    .get(records.getPosition(), bytes, position, records.sizeInBytes());
            position += records.sizeInBytes();
        }
        return MemoryLogRecords.pointToBytes(bytes);
    }

    /** Consecutive [from, to) ranges covering [0, total), each of 1 to maxRows rows. */
    private static List<int[]> randomBatches(Random random, int total, int maxRows) {
        List<int[]> batches = new ArrayList<>();
        int from = 0;
        while (from < total) {
            int to = Math.min(total, from + 1 + random.nextInt(maxRows));
            batches.add(new int[] {from, to});
            from = to;
        }
        return batches;
    }

    private MemoryLogRecords baseRows(int from, int toExclusive) throws Exception {
        List<Object[]> rows = new ArrayList<>();
        for (int i = from; i < toExclusive; i++) {
            rows.add(new Object[] {i, "b" + i});
        }
        return records(SCHEMA.getBaseRowType(), from, rows);
    }

    private MemoryLogRecords groupRows(int from, int toExclusive) throws Exception {
        List<Object[]> rows = new ArrayList<>();
        for (int i = from; i < toExclusive; i++) {
            rows.add(new Object[] {"geo" + i});
        }
        return records(plan.groupRowType(GROUP), from, rows);
    }

    /** One batch of the flavor under test. */
    private MemoryLogRecords records(RowType rowType, int from, List<Object[]> rows)
            throws Exception {
        List<ChangeType> changeTypes = new ArrayList<>();
        for (int i = 0; i < rows.size(); i++) {
            changeTypes.add(ChangeType.APPEND_ONLY);
        }
        return createBasicMemoryLogRecords(
                rowType,
                1,
                from,
                1000L,
                LOG_MAGIC_VALUE_V1,
                NO_WRITER_ID,
                NO_BATCH_SEQUENCE,
                changeTypes,
                rows,
                LogFormat.ARROW,
                flavor.compression,
                flavor.appendOnly);
    }

    private static void assertRows(List<ScanRecord> records, int from, int toExclusive) {
        assertThat(records).hasSize(toExclusive - from);
        for (int i = from; i < toExclusive; i++) {
            ScanRecord record = records.get(i - from);
            assertThat(record.logOffset()).isEqualTo(i);
            assertThat(record.getRow().getInt(0)).isEqualTo(i);
            assertThat(record.getRow().getString(1).toString()).isEqualTo("b" + i);
            assertThat(record.getRow().getString(2).toString()).isEqualTo("geo" + i);
        }
    }
}
