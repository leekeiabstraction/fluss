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

package org.apache.fluss.client.write;

import org.apache.fluss.client.metadata.TestingMetadataUpdater;
import org.apache.fluss.client.table.writer.AppendColumnsResult;
import org.apache.fluss.config.ConfigOptions;
import org.apache.fluss.config.Configuration;
import org.apache.fluss.config.MemorySize;
import org.apache.fluss.exception.BufferExhaustedException;
import org.apache.fluss.exception.ColumnGroupSourceNotCommittedException;
import org.apache.fluss.exception.FlussRuntimeException;
import org.apache.fluss.exception.InvalidColumnGroupOffsetException;
import org.apache.fluss.exception.InvalidTableException;
import org.apache.fluss.exception.NetworkException;
import org.apache.fluss.metadata.Schema;
import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.metadata.TableDescriptor;
import org.apache.fluss.metadata.TableInfo;
import org.apache.fluss.metadata.TablePath;
import org.apache.fluss.record.LogRecord;
import org.apache.fluss.record.LogRecordBatch;
import org.apache.fluss.record.LogRecordReadContext;
import org.apache.fluss.record.MemoryLogRecords;
import org.apache.fluss.record.TestingSchemaGetter;
import org.apache.fluss.row.InternalRow;
import org.apache.fluss.rpc.gateway.TabletServerGateway;
import org.apache.fluss.rpc.messages.PbProduceLogColumnsReqForBucket;
import org.apache.fluss.rpc.messages.PbProduceLogColumnsRespForBucket;
import org.apache.fluss.rpc.messages.ProduceLogColumnsRequest;
import org.apache.fluss.rpc.messages.ProduceLogColumnsResponse;
import org.apache.fluss.rpc.protocol.Errors;
import org.apache.fluss.server.tablet.TestTabletServerGateway;
import org.apache.fluss.types.DataTypes;
import org.apache.fluss.types.RowType;
import org.apache.fluss.utils.CloseableIterator;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

import javax.annotation.Nullable;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.apache.fluss.testutils.DataTestUtils.row;
import static org.apache.fluss.testutils.common.CommonTestUtils.waitUntil;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Tests the batching of {@link ColumnGroupWriter} (FIP-45) against a leader that is simulated by
 * {@link TestingColumnsGateway}: what is sealed and when, the order of the requests, and what the
 * writer does with each outcome of a request.
 */
class ColumnGroupWriterTest {

    private static final String GROUP = "geo_group";
    private static final Schema SCHEMA =
            Schema.newBuilder()
                    .column("id", DataTypes.INT())
                    .column("name", DataTypes.STRING())
                    .column("geo", DataTypes.STRING())
                    .columnGroup(GROUP)
                    .build();
    private static final RowType GROUP_ROW_TYPE = SCHEMA.getColumnGroupRowType(GROUP);
    private static final TablePath TABLE_PATH = TablePath.of("db", "cg_writer");
    private static final long TABLE_ID = 7L;
    private static final int SCHEMA_ID = 1;
    private static final TableInfo TABLE_INFO =
            TableInfo.of(
                    TABLE_PATH,
                    TABLE_ID,
                    SCHEMA_ID,
                    TableDescriptor.builder().schema(SCHEMA).distributedBy(3).build(),
                    "",
                    0,
                    0);
    // bucket 0 is led by tablet server 1 in TestingMetadataUpdater
    private static final TableBucket BUCKET = new TableBucket(TABLE_ID, 0);
    private static final Duration WAIT = Duration.ofSeconds(30);
    private static final Duration NEVER = Duration.ofHours(1);

    private final TestingColumnsGateway gateway = new TestingColumnsGateway();
    private final TestingColumnsGateway otherGateway = new TestingColumnsGateway();
    private LeaderMovingMetadataUpdater metadataUpdater;
    private ColumnGroupWriter writer;

    @AfterEach
    void tearDown() {
        if (writer != null) {
            writer.close(Duration.ZERO);
        }
    }

    // ------------------------------------------------------------------------------------------
    //  Sealing
    // ------------------------------------------------------------------------------------------

    @Test
    void testBatchIsSealedBySize() throws Exception {
        // one row per call: only the size can seal a batch
        writer = createWriter(conf(NEVER, MemorySize.parse("4kb")));
        int total = 3_000;
        List<CompletableFuture<AppendColumnsResult>> calls = new ArrayList<>();
        for (int i = 0; i < total; i++) {
            calls.add(writer.appendColumns(GROUP, BUCKET, i, geoRows(i, i + 1)));
        }
        writer.awaitSenderIdle();
        // sent without a flush, and each batch holds many calls
        assertThat(gateway.sent).isNotEmpty();
        int sentWithoutFlush = gateway.log(BUCKET).size();
        assertThat(sentWithoutFlush).isGreaterThan(0).isLessThan(total);
        assertThat(gateway.sent.size()).isLessThan(total / 20);

        writer.flush();
        assertThat(gateway.log(BUCKET)).isEqualTo(geoValues(0, total));
        for (int i = 0; i < total; i++) {
            assertThat(calls.get(i)).isCompletedWithValueMatching(r -> r.getLogEndOffset() > 0);
        }
        // every request continues the one before
        long next = 0;
        for (Sent sent : gateway.sent) {
            assertThat(sent.firstOffset()).isEqualTo(next);
            assertThat(sent.request.getAcks()).isEqualTo(-1);
            next += sent.rowCount();
        }
        assertThat(next).isEqualTo(total);
        assertThat(writer.pendingBytes()).isZero();
    }

    @Test
    void testBatchIsSealedByTimeout() throws Exception {
        writer = createWriter(conf(Duration.ofMillis(50), MemorySize.parse("2mb")));
        CompletableFuture<AppendColumnsResult> first =
                writer.appendColumns(GROUP, BUCKET, 0, geoRows(0, 3));
        CompletableFuture<AppendColumnsResult> second =
                writer.appendColumns(GROUP, BUCKET, 3, geoRows(3, 5));
        // nothing but the timeout sends them
        AppendColumnsResult result = second.get(WAIT.getSeconds(), TimeUnit.SECONDS);
        assertThat(result.getLogEndOffset()).isEqualTo(5);
        assertThat(result.getHighWatermark()).isEqualTo(5);
        assertThat(first).isCompletedWithValue(result);
        assertThat(gateway.log(BUCKET)).isEqualTo(geoValues(0, 5));
    }

    @Test
    void testRowsWaitForFlushWithoutTimeout() throws Exception {
        writer = createWriter(conf(NEVER, MemorySize.parse("2mb")));
        CompletableFuture<AppendColumnsResult> first =
                writer.appendColumns(GROUP, BUCKET, 0, geoRows(0, 3));
        CompletableFuture<AppendColumnsResult> second =
                writer.appendColumns(GROUP, BUCKET, 3, geoRows(3, 5));
        writer.awaitSenderIdle();
        assertThat(gateway.sent).isEmpty();
        assertThat(first).isNotDone();
        assertThat(writer.pendingBytes()).isGreaterThan(0);

        writer.flush();
        // one batch for both calls, and flush returned after its acknowledgement
        assertThat(gateway.sent).hasSize(1);
        assertThat(gateway.sent.get(0).rowCount()).isEqualTo(5);
        assertThat(first).isCompleted();
        assertThat(second).isCompletedWithValueMatching(r -> r.getLogEndOffset() == 5);
        assertThat(writer.pendingBytes()).isZero();
    }

    @Test
    void testStreamsOfBucketsAndGroupsAreIndependent() throws Exception {
        writer = createWriter(conf(NEVER, MemorySize.parse("2mb")));
        // bucket 1 is led by tablet server 2
        TableBucket other = new TableBucket(TABLE_ID, 1);
        CompletableFuture<AppendColumnsResult> a =
                writer.appendColumns(GROUP, BUCKET, 0, geoRows(0, 4));
        CompletableFuture<AppendColumnsResult> b =
                writer.appendColumns(GROUP, other, 0, geoRows(100, 102));
        writer.flush();
        assertThat(a).isCompletedWithValueMatching(r -> r.getLogEndOffset() == 4);
        assertThat(b).isCompletedWithValueMatching(r -> r.getLogEndOffset() == 2);
        assertThat(gateway.log(BUCKET)).isEqualTo(geoValues(0, 4));
        assertThat(otherGateway.log(other)).isEqualTo(geoValues(100, 102));
    }

    // ------------------------------------------------------------------------------------------
    //  Order
    // ------------------------------------------------------------------------------------------

    @Test
    void testCallSpanningBatchesCompletesWithItsLastBatch() throws Exception {
        writer = createWriter(conf(NEVER, MemorySize.parse("4kb")));
        gateway.hold = true;
        int total = 2_000;
        CompletableFuture<AppendColumnsResult> call =
                writer.appendColumns(GROUP, BUCKET, 0, geoRows(0, total));
        CompletableFuture<Void> flushed = writer.beginFlush();

        int acknowledged = 0;
        long next = 0;
        AppendColumnsResult last = null;
        while (next < total) {
            // strictly one request in flight, in offset order
            writer.awaitSenderIdle();
            assertThat(gateway.sent).hasSize(acknowledged + 1);
            assertThat(call).isNotDone();
            assertThat(flushed).isNotDone();
            Sent sent = gateway.sent.get(acknowledged);
            assertThat(sent.firstOffset()).isEqualTo(next);
            next += sent.rowCount();
            last = new AppendColumnsResult(next, next);
            gateway.apply(sent);
            sent.acknowledge(next, next);
            acknowledged++;
        }
        assertThat(acknowledged).isGreaterThan(1);
        AppendColumnsResult result = call.get(WAIT.getSeconds(), TimeUnit.SECONDS);
        assertThat(result.getLogEndOffset()).isEqualTo(last.getLogEndOffset());
        flushed.get(WAIT.getSeconds(), TimeUnit.SECONDS);
        assertThat(gateway.log(BUCKET)).isEqualTo(geoValues(0, total));
    }

    @Test
    void testSecondBatchWaitsForTheResponseOfTheFirst() throws Exception {
        // without a timeout every call is a batch of its own
        writer = createWriter(conf(Duration.ZERO, MemorySize.parse("2mb")));
        gateway.hold = true;
        CompletableFuture<AppendColumnsResult> first =
                writer.appendColumns(GROUP, BUCKET, 0, geoRows(0, 3));
        CompletableFuture<AppendColumnsResult> second =
                writer.appendColumns(GROUP, BUCKET, 3, geoRows(3, 5));
        writer.awaitSenderIdle();
        assertThat(gateway.sent).hasSize(1);
        assertThat(gateway.sent.get(0).firstOffset()).isZero();

        gateway.apply(gateway.sent.get(0));
        gateway.sent.get(0).acknowledge(3, 2);
        waitUntil(() -> gateway.sent.size() == 2, WAIT, "second batch not sent");
        assertThat(first.get(WAIT.getSeconds(), TimeUnit.SECONDS).getHighWatermark()).isEqualTo(2);
        assertThat(second).isNotDone();
        assertThat(gateway.sent.get(1).firstOffset()).isEqualTo(3);
        assertThat(gateway.sent.get(1).values()).isEqualTo(geoValues(3, 5));

        gateway.apply(gateway.sent.get(1));
        gateway.sent.get(1).acknowledge(5, 5);
        assertThat(second.get(WAIT.getSeconds(), TimeUnit.SECONDS).getLogEndOffset()).isEqualTo(5);
    }

    // ------------------------------------------------------------------------------------------
    //  Contiguity
    // ------------------------------------------------------------------------------------------

    @Test
    void testNonContiguousCallWithPendingRowsFailsAlone() throws Exception {
        writer = createWriter(conf(NEVER, MemorySize.parse("2mb")));
        CompletableFuture<AppendColumnsResult> first =
                writer.appendColumns(GROUP, BUCKET, 0, geoRows(0, 3));
        CompletableFuture<AppendColumnsResult> gap =
                writer.appendColumns(GROUP, BUCKET, 10, geoRows(10, 12));
        assertThat(gap).isCompletedExceptionally();
        assertThatThrownBy(gap::get)
                .hasCauseInstanceOf(InvalidColumnGroupOffsetException.class)
                .satisfies(e -> assertThat(expectedOffset(e)).isEqualTo(3));
        // a replay of buffered rows is refused in the same way
        assertThatThrownBy(() -> writer.appendColumns(GROUP, BUCKET, 0, geoRows(0, 3)).get())
                .hasCauseInstanceOf(InvalidColumnGroupOffsetException.class);

        // the buffered rows are not disturbed and the stream goes on where it was
        CompletableFuture<AppendColumnsResult> next =
                writer.appendColumns(GROUP, BUCKET, 3, geoRows(3, 5));
        writer.flush();
        assertThat(first).isCompleted();
        assertThat(next).isCompletedWithValueMatching(r -> r.getLogEndOffset() == 5);
        assertThat(gateway.sent).hasSize(1);
        assertThat(gateway.log(BUCKET)).isEqualTo(geoValues(0, 5));
    }

    @Test
    void testNonContiguousCallWithNothingPendingStartsNewSequence() throws Exception {
        writer = createWriter(conf(NEVER, MemorySize.parse("2mb")));
        writer.appendColumns(GROUP, BUCKET, 0, geoRows(0, 3));
        writer.flush();

        // sent as it is; the leader, whose log ends at 3, refuses the gap
        CompletableFuture<AppendColumnsResult> gap =
                writer.appendColumns(GROUP, BUCKET, 10, geoRows(10, 12));
        writer.flush();
        assertThat(gateway.sent).hasSize(2);
        assertThat(gateway.sent.get(1).firstOffset()).isEqualTo(10);
        assertThatThrownBy(gap::get)
                .hasCauseInstanceOf(InvalidColumnGroupOffsetException.class)
                .satisfies(e -> assertThat(expectedOffset(e)).isEqualTo(3));

        // a whole replay is a new sequence too, which the leader acknowledges without writing
        CompletableFuture<AppendColumnsResult> replay =
                writer.appendColumns(GROUP, BUCKET, 0, geoRows(0, 3));
        writer.flush();
        assertThat(replay).isCompletedWithValueMatching(r -> r.getLogEndOffset() == 3);
        assertThat(gateway.log(BUCKET)).isEqualTo(geoValues(0, 3));
    }

    // ------------------------------------------------------------------------------------------
    //  Outcomes of a request
    // ------------------------------------------------------------------------------------------

    @Test
    void testRowsTheLeaderAlreadyHoldsAreDropped() throws Exception {
        writer = createWriter(conf(NEVER, MemorySize.parse("2mb")));
        // the leader holds [0, 4), e.g. from this writer's rows before a restart
        gateway.fill(BUCKET, geoValues(0, 4));
        CompletableFuture<AppendColumnsResult> covered =
                writer.appendColumns(GROUP, BUCKET, 2, geoRows(2, 4));
        CompletableFuture<AppendColumnsResult> straddling =
                writer.appendColumns(GROUP, BUCKET, 4, geoRows(4, 6));
        CompletableFuture<AppendColumnsResult> beyond =
                writer.appendColumns(GROUP, BUCKET, 6, geoRows(6, 8));
        writer.flush();

        // [2, 8) was refused with the offset the leader expects, and [4, 8) sent instead
        assertThat(gateway.sent).hasSize(2);
        assertThat(gateway.sent.get(0).firstOffset()).isEqualTo(2);
        assertThat(gateway.sent.get(0).rowCount()).isEqualTo(6);
        assertThat(gateway.sent.get(1).firstOffset()).isEqualTo(4);
        assertThat(gateway.sent.get(1).values()).isEqualTo(geoValues(4, 8));
        assertThat(gateway.log(BUCKET)).isEqualTo(geoValues(0, 8));
        for (CompletableFuture<AppendColumnsResult> call :
                Arrays.asList(covered, straddling, beyond)) {
            assertThat(call).isCompletedWithValueMatching(r -> r.getLogEndOffset() == 8);
        }
        assertThat(writer.pendingBytes()).isZero();
    }

    @Test
    void testLostAcknowledgementIsResent() throws Exception {
        writer = createWriter(conf(Duration.ZERO, MemorySize.parse("2mb")));
        gateway.hold = true;
        CompletableFuture<AppendColumnsResult> first =
                writer.appendColumns(GROUP, BUCKET, 0, geoRows(0, 3));
        CompletableFuture<AppendColumnsResult> second =
                writer.appendColumns(GROUP, BUCKET, 3, geoRows(3, 5));
        waitUntil(() -> gateway.sent.size() == 1, WAIT, "first batch not sent");
        // the leader appends the rows, the connection breaks before the response
        gateway.apply(gateway.sent.get(0));
        gateway.hold = false;
        gateway.sent.get(0).response.completeExceptionally(new NetworkException("disconnected"));

        assertThat(second.get(WAIT.getSeconds(), TimeUnit.SECONDS).getLogEndOffset()).isEqualTo(5);
        assertThat(first).isCompletedWithValueMatching(r -> r.getLogEndOffset() == 3);
        // the same batch again, acknowledged as a duplicate, then the next one
        assertThat(gateway.sent).hasSize(3);
        assertThat(gateway.sent.get(1).firstOffset()).isZero();
        assertThat(gateway.sent.get(1).rowCount()).isEqualTo(3);
        assertThat(gateway.sent.get(2).firstOffset()).isEqualTo(3);
        assertThat(gateway.log(BUCKET)).isEqualTo(geoValues(0, 5));
        assertThat(metadataUpdater.refreshes.get()).isGreaterThan(0);
    }

    @Test
    void testGapFailsTheBatchAndEverythingBehindIt() throws Exception {
        writer = createWriter(conf(Duration.ZERO, MemorySize.parse("2mb")));
        gateway.hold = true;
        gateway.fill(BUCKET, geoValues(0, 7));
        CompletableFuture<AppendColumnsResult> first =
                writer.appendColumns(GROUP, BUCKET, 10, geoRows(10, 12));
        CompletableFuture<AppendColumnsResult> second =
                writer.appendColumns(GROUP, BUCKET, 12, geoRows(12, 14));
        CompletableFuture<AppendColumnsResult> third =
                writer.appendColumns(GROUP, BUCKET, 14, geoRows(14, 16));
        waitUntil(() -> gateway.sent.size() == 1, WAIT, "first batch not sent");
        gateway.respond(gateway.sent.get(0));

        for (CompletableFuture<AppendColumnsResult> call : Arrays.asList(first, second, third)) {
            assertThatThrownBy(() -> call.get(WAIT.getSeconds(), TimeUnit.SECONDS))
                    .hasCauseInstanceOf(InvalidColumnGroupOffsetException.class)
                    .satisfies(e -> assertThat(expectedOffset(e)).isEqualTo(7));
        }
        // nothing behind the gap was sent
        writer.awaitSenderIdle();
        assertThat(gateway.sent).hasSize(1);
        assertThat(writer.pendingBytes()).isZero();

        // the stream was reset: the caller goes on at the offset the leader expects
        gateway.hold = false;
        CompletableFuture<AppendColumnsResult> resumed =
                writer.appendColumns(GROUP, BUCKET, 7, geoRows(7, 9));
        assertThat(resumed.get(WAIT.getSeconds(), TimeUnit.SECONDS).getLogEndOffset()).isEqualTo(9);
        assertThat(gateway.log(BUCKET)).isEqualTo(geoValues(0, 9));
    }

    @Test
    void testBatchFollowsTheLeader() throws Exception {
        writer = createWriter(conf(Duration.ZERO, MemorySize.parse("2mb")));
        gateway.hold = true;
        CompletableFuture<AppendColumnsResult> first =
                writer.appendColumns(GROUP, BUCKET, 0, geoRows(0, 3));
        CompletableFuture<AppendColumnsResult> second =
                writer.appendColumns(GROUP, BUCKET, 3, geoRows(3, 5));
        waitUntil(() -> gateway.sent.size() == 1, WAIT, "first batch not sent");

        // tablet server 2 took over; the client learns it from the next metadata refresh
        int refreshesBefore = metadataUpdater.refreshes.get();
        metadataUpdater.leaderAfterRefresh = 2;
        gateway.sent.get(0).fail(Errors.NOT_LEADER_OR_FOLLOWER, "moved", null);

        assertThat(second.get(WAIT.getSeconds(), TimeUnit.SECONDS).getLogEndOffset()).isEqualTo(5);
        assertThat(first).isCompletedWithValueMatching(r -> r.getLogEndOffset() == 3);
        assertThat(metadataUpdater.refreshes.get()).isGreaterThan(refreshesBefore);
        assertThat(gateway.sent).hasSize(1);
        assertThat(otherGateway.sent).hasSize(2);
        assertThat(otherGateway.sent.get(0).firstOffset()).isZero();
        assertThat(otherGateway.log(BUCKET)).isEqualTo(geoValues(0, 5));
        // the refresh blocks, so it must not run on the thread that completed the response
        assertThat(metadataUpdater.refreshThreads)
                .allMatch(name -> name.startsWith("fluss-column-group-writer"));
    }

    @Test
    void testRetriesAreBoundedByTheRequestTimeout() throws Exception {
        Configuration conf = conf(Duration.ZERO, MemorySize.parse("2mb"));
        conf.set(ConfigOptions.CLIENT_REQUEST_TIMEOUT, Duration.ofMillis(300));
        writer = createWriter(conf);
        gateway.alwaysFail = Errors.COLUMN_GROUP_SOURCE_NOT_COMMITTED;
        CompletableFuture<AppendColumnsResult> first =
                writer.appendColumns(GROUP, BUCKET, 0, geoRows(0, 3));
        CompletableFuture<AppendColumnsResult> second =
                writer.appendColumns(GROUP, BUCKET, 3, geoRows(3, 5));
        assertThatThrownBy(() -> first.get(WAIT.getSeconds(), TimeUnit.SECONDS))
                .hasCauseInstanceOf(ColumnGroupSourceNotCommittedException.class);
        assertThatThrownBy(() -> second.get(WAIT.getSeconds(), TimeUnit.SECONDS))
                .hasCauseInstanceOf(ColumnGroupSourceNotCommittedException.class);
        // sent again and again, but only the first batch
        assertThat(gateway.sent.size()).isGreaterThan(1);
        assertThat(gateway.sent).allMatch(sent -> sent.firstOffset() == 0);
    }

    @Test
    void testOtherErrorFailsTheQueueAndResetsTheStream() throws Exception {
        writer = createWriter(conf(Duration.ZERO, MemorySize.parse("2mb")));
        gateway.hold = true;
        CompletableFuture<AppendColumnsResult> first =
                writer.appendColumns(GROUP, BUCKET, 0, geoRows(0, 3));
        CompletableFuture<AppendColumnsResult> second =
                writer.appendColumns(GROUP, BUCKET, 3, geoRows(3, 5));
        waitUntil(() -> gateway.sent.size() == 1, WAIT, "first batch not sent");
        gateway.sent.get(0).fail(Errors.INVALID_TABLE_EXCEPTION, "no", null);

        for (CompletableFuture<AppendColumnsResult> call : Arrays.asList(first, second)) {
            assertThatThrownBy(() -> call.get(WAIT.getSeconds(), TimeUnit.SECONDS))
                    .hasCauseInstanceOf(InvalidTableException.class);
        }
        writer.awaitSenderIdle();
        assertThat(gateway.sent).hasSize(1);
        assertThat(writer.pendingBytes()).isZero();

        // a later call starts a new sequence wherever it says
        gateway.hold = false;
        CompletableFuture<AppendColumnsResult> again =
                writer.appendColumns(GROUP, BUCKET, 0, geoRows(0, 2));
        assertThat(again.get(WAIT.getSeconds(), TimeUnit.SECONDS).getLogEndOffset()).isEqualTo(2);
    }

    // ------------------------------------------------------------------------------------------
    //  Close, memory, acks
    // ------------------------------------------------------------------------------------------

    @Test
    void testCloseSendsPendingRows() throws Exception {
        writer = createWriter(conf(NEVER, MemorySize.parse("2mb")));
        CompletableFuture<AppendColumnsResult> first =
                writer.appendColumns(GROUP, BUCKET, 0, geoRows(0, 3));
        CompletableFuture<AppendColumnsResult> second =
                writer.appendColumns(GROUP, BUCKET, 3, geoRows(3, 5));
        writer.close();
        assertThat(first).isCompleted();
        assertThat(second).isCompletedWithValueMatching(r -> r.getLogEndOffset() == 5);
        assertThat(gateway.log(BUCKET)).isEqualTo(geoValues(0, 5));
        assertThatThrownBy(() -> writer.appendColumns(GROUP, BUCKET, 5, geoRows(5, 6)))
                .isInstanceOf(IllegalStateException.class);
    }

    @Test
    void testCloseWithoutWaitingFailsPendingRows() throws Exception {
        writer = createWriter(conf(Duration.ZERO, MemorySize.parse("2mb")));
        gateway.hold = true;
        CompletableFuture<AppendColumnsResult> inFlight =
                writer.appendColumns(GROUP, BUCKET, 0, geoRows(0, 3));
        CompletableFuture<AppendColumnsResult> queued =
                writer.appendColumns(GROUP, BUCKET, 3, geoRows(3, 5));
        waitUntil(() -> gateway.sent.size() == 1, WAIT, "first batch not sent");
        writer.close(Duration.ZERO);
        for (CompletableFuture<AppendColumnsResult> call : Arrays.asList(inFlight, queued)) {
            assertThatThrownBy(call::get)
                    .hasCauseInstanceOf(FlussRuntimeException.class)
                    .hasMessageContaining("closed before the rows were acknowledged");
        }
        // a response that arrives afterwards changes nothing
        gateway.sent.get(0).acknowledge(3, 3);
        assertThat(inFlight).isCompletedExceptionally();
    }

    @Test
    void testAppendBlocksWhileTheBufferIsFull() throws Exception {
        Configuration conf = conf(Duration.ZERO, MemorySize.parse("2mb"));
        conf.set(ConfigOptions.CLIENT_WRITER_BUFFER_MEMORY_SIZE, MemorySize.parse("1kb"));
        writer = createWriter(conf);
        gateway.hold = true;
        // admitted because nothing was pending, and by itself over the bound
        CompletableFuture<AppendColumnsResult> first =
                writer.appendColumns(GROUP, BUCKET, 0, geoRows(0, 500));
        assertThat(writer.pendingBytes()).isGreaterThan(1024);

        AtomicReference<CompletableFuture<AppendColumnsResult>> second = new AtomicReference<>();
        Thread caller =
                new Thread(
                        () ->
                                second.set(
                                        writer.appendColumns(
                                                GROUP, BUCKET, 500, geoRows(500, 501))),
                        "blocked-caller");
        caller.start();
        waitUntil(
                () -> caller.getState() == Thread.State.TIMED_WAITING,
                WAIT,
                "second call does not wait for memory");
        assertThat(second.get()).isNull();

        // the acknowledgement of the first batch frees the buffer
        waitUntil(() -> gateway.sent.size() == 1, WAIT, "first batch not sent");
        gateway.hold = false;
        gateway.respond(gateway.sent.get(0));
        caller.join(WAIT.toMillis());
        assertThat(caller.isAlive()).isFalse();
        assertThat(first).isCompleted();
        assertThat(second.get().get(WAIT.getSeconds(), TimeUnit.SECONDS).getLogEndOffset())
                .isEqualTo(501);
    }

    @Test
    void testAppendFailsWhenTheBufferStaysFull() throws Exception {
        Configuration conf = conf(Duration.ZERO, MemorySize.parse("2mb"));
        conf.set(ConfigOptions.CLIENT_WRITER_BUFFER_MEMORY_SIZE, MemorySize.parse("1kb"));
        conf.set(ConfigOptions.CLIENT_WRITER_BUFFER_WAIT_TIMEOUT, Duration.ofMillis(100));
        writer = createWriter(conf);
        gateway.hold = true;
        CompletableFuture<AppendColumnsResult> first =
                writer.appendColumns(GROUP, BUCKET, 0, geoRows(0, 500));
        assertThatThrownBy(() -> writer.appendColumns(GROUP, BUCKET, 500, geoRows(500, 501)))
                .isInstanceOf(BufferExhaustedException.class);
        // the rows that were buffered are still sent
        gateway.hold = false;
        waitUntil(() -> gateway.sent.size() == 1, WAIT, "first batch not sent");
        gateway.respond(gateway.sent.get(0));
        assertThat(first.get(WAIT.getSeconds(), TimeUnit.SECONDS).getLogEndOffset()).isEqualTo(500);
    }

    @Test
    void testRequestsUseAcksAllWhateverTheWriterAcks() throws Exception {
        Configuration conf = conf(Duration.ZERO, MemorySize.parse("2mb"));
        conf.set(ConfigOptions.CLIENT_WRITER_ENABLE_IDEMPOTENCE, false);
        conf.set(ConfigOptions.CLIENT_WRITER_ACKS, "0");
        writer = createWriter(conf);
        writer.appendColumns(GROUP, BUCKET, 0, geoRows(0, 3))
                .get(WAIT.getSeconds(), TimeUnit.SECONDS);
        assertThat(gateway.sent).hasSize(1);
        assertThat(gateway.sent.get(0).request.getAcks()).isEqualTo(-1);
    }

    // ------------------------------------------------------------------------------------------

    private ColumnGroupWriter createWriter(Configuration conf) {
        Map<Integer, TestTabletServerGateway> gateways = new HashMap<>();
        gateways.put(1, gateway);
        gateways.put(2, otherGateway);
        gateways.put(3, new TestingColumnsGateway());
        metadataUpdater = new LeaderMovingMetadataUpdater(gateways);
        return new ColumnGroupWriter(TABLE_PATH, TABLE_INFO, metadataUpdater, conf);
    }

    private static Configuration conf(Duration batchTimeout, MemorySize batchSize) {
        Configuration conf = new Configuration();
        conf.set(ConfigOptions.CLIENT_WRITER_BATCH_TIMEOUT, batchTimeout);
        conf.set(ConfigOptions.CLIENT_WRITER_BATCH_SIZE, batchSize);
        conf.set(ConfigOptions.CLIENT_WRITER_RETRY_BACKOFF, Duration.ofMillis(5));
        conf.set(ConfigOptions.CLIENT_WRITER_RETRY_BACKOFF_MAX, Duration.ofMillis(20));
        return conf;
    }

    private static List<InternalRow> geoRows(int from, int toExclusive) {
        List<InternalRow> rows = new ArrayList<>();
        for (int i = from; i < toExclusive; i++) {
            rows.add(row("geo" + i));
        }
        return rows;
    }

    private static List<String> geoValues(int from, int toExclusive) {
        List<String> values = new ArrayList<>();
        for (int i = from; i < toExclusive; i++) {
            values.add("geo" + i);
        }
        return values;
    }

    private static long expectedOffset(Throwable executionException) {
        return ((InvalidColumnGroupOffsetException) executionException.getCause())
                .getExpectedSourceOffset();
    }

    /** One request as a gateway received it. */
    private static final class Sent {
        private final ProduceLogColumnsRequest request;
        private final PbProduceLogColumnsReqForBucket bucketRequest;
        private final CompletableFuture<ProduceLogColumnsResponse> response =
                new CompletableFuture<>();
        private final List<String> values = new ArrayList<>();

        private Sent(ProduceLogColumnsRequest request) {
            this.request = request;
            this.bucketRequest = request.getBucketsReqAt(0);
            MemoryLogRecords records = MemoryLogRecords.pointToBytes(bucketRequest.getRecords());
            try (LogRecordReadContext context =
                    LogRecordReadContext.createArrowReadContext(
                            GROUP_ROW_TYPE,
                            SCHEMA_ID,
                            new TestingSchemaGetter(SCHEMA_ID, GROUP_ROW_TYPE))) {
                for (LogRecordBatch batch : records.batches()) {
                    try (CloseableIterator<LogRecord> iterator = batch.records(context)) {
                        while (iterator.hasNext()) {
                            values.add(iterator.next().getRow().getString(0).toString());
                        }
                    }
                }
            }
        }

        private TableBucket bucket() {
            return new TableBucket(request.getTableId(), bucketRequest.getBucketId());
        }

        private long firstOffset() {
            return bucketRequest.getFirstSourceOffset();
        }

        private int rowCount() {
            return values.size();
        }

        private List<String> values() {
            return values;
        }

        private void acknowledge(long logEndOffset, long highWatermark) {
            ProduceLogColumnsResponse resp = new ProduceLogColumnsResponse();
            resp.addBucketsResp()
                    .setBucketId(bucketRequest.getBucketId())
                    .setLogEndOffset(logEndOffset)
                    .setHighWatermark(highWatermark);
            response.complete(resp);
        }

        private void fail(Errors error, String message, @Nullable Long expectedSourceOffset) {
            ProduceLogColumnsResponse resp = new ProduceLogColumnsResponse();
            PbProduceLogColumnsRespForBucket bucketResp =
                    resp.addBucketsResp()
                            .setBucketId(bucketRequest.getBucketId())
                            .setErrorCode(error.code())
                            .setErrorMessage(message);
            if (expectedSourceOffset != null) {
                bucketResp.setExpectedSourceOffset(expectedSourceOffset);
            }
            response.complete(resp);
        }
    }

    /**
     * A leader of column-group logs, as far as the writer can tell: it applies the rules of {@code
     * ProduceLogColumns} to a list of values per bucket. With {@link #hold} set it only records the
     * requests, and the test answers them.
     */
    private static final class TestingColumnsGateway extends TestTabletServerGateway {
        private final List<Sent> sent = new CopyOnWriteArrayList<>();
        private final Map<TableBucket, List<String>> logs = new HashMap<>();
        private volatile boolean hold;
        @Nullable private volatile Errors alwaysFail;

        private TestingColumnsGateway() {
            super(false, Collections.emptySet());
        }

        @Override
        public CompletableFuture<ProduceLogColumnsResponse> produceLogColumns(
                ProduceLogColumnsRequest request) {
            Sent received = new Sent(request);
            sent.add(received);
            Errors failure = alwaysFail;
            if (failure != null) {
                received.fail(failure, "always", null);
            } else if (!hold) {
                respond(received);
            }
            return received.response;
        }

        private synchronized List<String> log(TableBucket bucket) {
            return new ArrayList<>(logs.computeIfAbsent(bucket, b -> new ArrayList<>()));
        }

        private synchronized void fill(TableBucket bucket, List<String> values) {
            logs.computeIfAbsent(bucket, b -> new ArrayList<>()).addAll(values);
        }

        /** Appends the rows of the request if the leader would; true if it accepts the request. */
        private synchronized boolean apply(Sent request) {
            List<String> log = logs.computeIfAbsent(request.bucket(), b -> new ArrayList<>());
            long last = request.firstOffset() + request.rowCount() - 1;
            if (last < log.size()) {
                // a duplicate: acknowledged, nothing written
                return true;
            }
            if (request.firstOffset() != log.size()) {
                return false;
            }
            log.addAll(request.values());
            return true;
        }

        /** Applies the request and answers it as the leader would. */
        private synchronized void respond(Sent request) {
            boolean accepted = apply(request);
            long logEndOffset = logs.get(request.bucket()).size();
            if (accepted) {
                request.acknowledge(logEndOffset, logEndOffset);
            } else {
                request.fail(Errors.INVALID_COLUMN_GROUP_OFFSET, "not the end", logEndOffset);
            }
        }
    }

    /**
     * Metadata in which the leader of {@link #BUCKET} moves to {@link #leaderAfterRefresh} when the
     * client refreshes it.
     */
    private static final class LeaderMovingMetadataUpdater extends TestingMetadataUpdater {
        private final AtomicInteger refreshes = new AtomicInteger();
        private final List<String> refreshThreads = new CopyOnWriteArrayList<>();
        private volatile int leader = 1;
        private volatile int leaderAfterRefresh = 1;

        private LeaderMovingMetadataUpdater(Map<Integer, TestTabletServerGateway> gateways) {
            super(
                    COORDINATOR,
                    Arrays.asList(NODE1, NODE2, NODE3),
                    Collections.singletonMap(TABLE_PATH, TABLE_INFO),
                    gateways,
                    new Configuration());
        }

        @Override
        public void updateTableOrPartitionMetadata(
                TablePath tablePath, @Nullable Long partitionId) {
            refreshes.incrementAndGet();
            refreshThreads.add(Thread.currentThread().getName());
            leader = leaderAfterRefresh;
        }

        @Override
        public int leaderFor(TablePath tablePath, TableBucket tableBucket) {
            return tableBucket.equals(BUCKET) ? leader : super.leaderFor(tablePath, tableBucket);
        }

        @Override
        public TabletServerGateway newTabletServerClientForNode(int serverId) {
            return super.newTabletServerClientForNode(serverId);
        }
    }
}
