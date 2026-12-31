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

import org.apache.fluss.annotation.Internal;
import org.apache.fluss.annotation.VisibleForTesting;
import org.apache.fluss.client.metadata.MetadataUpdater;
import org.apache.fluss.client.table.writer.AppendColumnsResult;
import org.apache.fluss.cluster.Cluster;
import org.apache.fluss.config.ConfigOptions;
import org.apache.fluss.config.Configuration;
import org.apache.fluss.exception.BufferExhaustedException;
import org.apache.fluss.exception.ColumnGroupSourceNotCommittedException;
import org.apache.fluss.exception.ColumnGroupSourceOffsetTruncatedException;
import org.apache.fluss.exception.FlussRuntimeException;
import org.apache.fluss.exception.InvalidColumnGroupOffsetException;
import org.apache.fluss.exception.LeaderNotAvailableException;
import org.apache.fluss.exception.RetriableException;
import org.apache.fluss.exception.TimeoutException;
import org.apache.fluss.exception.UnknownColumnGroupException;
import org.apache.fluss.memory.UnmanagedPagedOutputView;
import org.apache.fluss.metadata.ColumnGroupSchemaGetter;
import org.apache.fluss.metadata.Schema;
import org.apache.fluss.metadata.SchemaGetter;
import org.apache.fluss.metadata.SchemaInfo;
import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.metadata.TableInfo;
import org.apache.fluss.metadata.TableOrPartition;
import org.apache.fluss.metadata.TablePath;
import org.apache.fluss.record.ChangeType;
import org.apache.fluss.record.LogRecord;
import org.apache.fluss.record.LogRecordBatch;
import org.apache.fluss.record.LogRecordReadContext;
import org.apache.fluss.record.MemoryLogRecords;
import org.apache.fluss.record.MemoryLogRecordsArrowBuilder;
import org.apache.fluss.record.bytesview.BytesView;
import org.apache.fluss.row.InternalRow;
import org.apache.fluss.row.arrow.ArrowWriter;
import org.apache.fluss.row.arrow.ArrowWriterPool;
import org.apache.fluss.rpc.gateway.TabletServerGateway;
import org.apache.fluss.rpc.messages.PbProduceLogColumnsReqForBucket;
import org.apache.fluss.rpc.messages.PbProduceLogColumnsRespForBucket;
import org.apache.fluss.rpc.messages.ProduceLogColumnsRequest;
import org.apache.fluss.rpc.messages.ProduceLogColumnsResponse;
import org.apache.fluss.rpc.protocol.Errors;
import org.apache.fluss.shaded.arrow.org.apache.arrow.memory.BufferAllocator;
import org.apache.fluss.shaded.arrow.org.apache.arrow.memory.BufferAllocatorUtil;
import org.apache.fluss.types.RowType;
import org.apache.fluss.utils.CloseableIterator;
import org.apache.fluss.utils.ExceptionUtils;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.annotation.Nullable;
import javax.annotation.concurrent.GuardedBy;
import javax.annotation.concurrent.ThreadSafe;

import java.time.Duration;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.ScheduledThreadPoolExecutor;
import java.util.concurrent.TimeUnit;

/**
 * Writes column-group rows (FIP-45 log enrichment via append columns) for one table.
 *
 * <p>Rows are batched per (bucket, column group): a call appends its rows, in order, to the open
 * batch of that stream, which is a standard Arrow log record batch of the group's row type. A batch
 * is sealed when it reaches {@code client.writer.batch-size}, when {@code
 * client.writer.batch-timeout} has passed since its first row, or on {@link #flush()} and {@link
 * #close()}; a sealed batch is sent to the bucket leader in one {@link ProduceLogColumnsRequest}.
 * The server stamps the base offsets into the batch header, so the bytes written here are exactly
 * the bytes later served to readers. The future of a call completes when its last row is
 * acknowledged, which under {@code acks=all} means that the committed enrichment watermark has
 * passed it.
 *
 * <p><b>What a result means.</b> The first write of an offset wins. A successful result says that
 * the rows at the offsets of the call are committed; it does not say that they hold the values of
 * this call. Rows the leader already holds are never overwritten and never compared with what is
 * sent: a batch that lies entirely below the end of the group's log is acknowledged without being
 * written, and of a batch that straddles the end only the rows beyond it are written. A job that
 * replays from the committed watermark after a restart depends on this. A call that fails has an
 * unknown outcome: none, some or all of its rows may have been written.
 *
 * <p>A stream names the offset each row fills, so its rows are contiguous: a call has to start at
 * the offset after the last buffered row. At most one request per stream is in flight and batches
 * are sent strictly in offset order. Requests are always sent with {@code acks=all}, whatever
 * {@code client.writer.acks} says: without the response the writer could neither keep the order nor
 * resynchronise, and a row acknowledged by the leader alone can be lost and leave a gap. A request
 * that gets no response within {@code client.request-timeout} is treated as failed with a retriable
 * timeout; the RPC client itself never gives up on a request. When rows of a stream fail while a
 * request of it is on the wire, later rows of that stream are held back until the outcome of that
 * request, or its timeout, is known.
 *
 * <p>The writer owns two daemon threads. The sender thread sends the requests, handles their
 * responses and runs the timers; the futures of the calls are completed on it, so their callbacks
 * must not block. The metadata thread runs the blocking metadata refreshes: the stream that needs
 * one is parked until it returns, the other streams go on. The bytes buffered and in flight are
 * bounded by {@code client.writer.buffer.memory-size} (for this writer alone, in addition to the
 * base writer's pool): a call that finds the bound reached blocks, for at most {@code
 * client.writer.buffer.wait-timeout}, before any of its rows is buffered, so the bound can be
 * exceeded by the rows of one call.
 *
 * <p>TODO (WP7): one request carries one batch of one stream; batches of several buckets of the
 * same leader are not coalesced into one request. A failing batch is retried at most {@code
 * client.writer.retries} times and for {@code client.request-timeout} after its first failure, for
 * want of a delivery timeout. All streams of the table share one lock, and rows are encoded and
 * batches sealed by size under it on the caller's thread.
 */
@Internal
@ThreadSafe
public final class ColumnGroupWriter implements AutoCloseable {

    private static final Logger LOG = LoggerFactory.getLogger(ColumnGroupWriter.class);

    /** The acks every request is sent with, see the class comment. */
    static final int ACKS_ALL = -1;

    /** The position of a stream that has no rows buffered and none acknowledged. */
    private static final long NO_OFFSET = -1L;

    /** How long close waits for the sender thread before it leaves the Arrow buffers to it. */
    private static final long SENDER_TERMINATION_TIMEOUT_MS = 10_000L;

    private final TablePath tablePath;
    private final TableInfo tableInfo;
    private final MetadataUpdater metadataUpdater;
    private final int requestTimeoutMs;
    private final int batchSize;
    private final int pageSize;
    private final long batchTimeoutMs;
    private final long maxPendingBytes;
    private final long maxBlockMs;
    private final int retries;
    private final long retryBackoffMs;
    private final long retryBackoffMaxMs;
    private final BufferAllocator allocator;
    private final Map<String, ArrowWriterPool> writerPools = new ConcurrentHashMap<>();
    // tables and partitions for which a request was rejected with INVALID_BUCKET_ROUTING: their
    // metadata is fetched again before the request is sent once more
    private final Set<TableOrPartition> staleRouting = ConcurrentHashMap.newKeySet();

    private final ScheduledExecutorService sender;
    private volatile Thread senderThread;
    // runs the blocking metadata refreshes, so that the sender thread never waits for one
    private final ExecutorService refresher;

    private final Object lock = new Object();

    @GuardedBy("lock")
    private final Map<StreamKey, Stream> streams = new HashMap<>();

    /** Bytes of the open, sealed and in-flight batches of all streams. */
    @GuardedBy("lock")
    private long pendingBytes;

    @GuardedBy("lock")
    private long nextBatchId;

    @GuardedBy("lock")
    private boolean closed;

    @GuardedBy("lock")
    private boolean released;

    private volatile boolean buffersReleased;
    private volatile long senderTerminationTimeoutMs = SENDER_TERMINATION_TIMEOUT_MS;

    /** What {@link #initiateClose()} waits for; set once. */
    @GuardedBy("lock")
    @Nullable
    private CompletableFuture<Void> closeFlush;

    public ColumnGroupWriter(
            TablePath tablePath,
            TableInfo tableInfo,
            MetadataUpdater metadataUpdater,
            Configuration conf) {
        this.tablePath = tablePath;
        this.tableInfo = tableInfo;
        this.metadataUpdater = metadataUpdater;
        this.requestTimeoutMs = (int) conf.get(ConfigOptions.CLIENT_REQUEST_TIMEOUT).toMillis();
        this.batchSize =
                (int)
                        Math.min(
                                conf.get(ConfigOptions.CLIENT_WRITER_BATCH_SIZE).getBytes(),
                                conf.get(ConfigOptions.CLIENT_WRITER_REQUEST_MAX_SIZE).getBytes());
        this.pageSize =
                (int)
                        Math.max(
                                4096,
                                conf.get(ConfigOptions.CLIENT_WRITER_BUFFER_PAGE_SIZE).getBytes());
        this.batchTimeoutMs = conf.get(ConfigOptions.CLIENT_WRITER_BATCH_TIMEOUT).toMillis();
        this.maxPendingBytes = conf.get(ConfigOptions.CLIENT_WRITER_BUFFER_MEMORY_SIZE).getBytes();
        this.maxBlockMs = conf.get(ConfigOptions.CLIENT_WRITER_BUFFER_WAIT_TIMEOUT).toMillis();
        this.retries = conf.get(ConfigOptions.CLIENT_WRITER_RETRIES);
        this.retryBackoffMs = conf.get(ConfigOptions.CLIENT_WRITER_RETRY_BACKOFF).toMillis();
        this.retryBackoffMaxMs =
                Math.max(
                        retryBackoffMs,
                        conf.get(ConfigOptions.CLIENT_WRITER_RETRY_BACKOFF_MAX).toMillis());
        this.allocator = BufferAllocatorUtil.createBufferAllocator(null);
        ScheduledThreadPoolExecutor senderExecutor =
                new ScheduledThreadPoolExecutor(
                        1,
                        runnable -> {
                            Thread thread =
                                    new Thread(runnable, "fluss-column-group-writer-" + tablePath);
                            thread.setDaemon(true);
                            senderThread = thread;
                            return thread;
                        });
        // a cancelled request deadline must not keep its batch until it would have fired
        senderExecutor.setRemoveOnCancelPolicy(true);
        this.sender = senderExecutor;
        this.refresher =
                Executors.newSingleThreadExecutor(
                        runnable -> {
                            Thread thread =
                                    new Thread(
                                            runnable,
                                            "fluss-column-group-writer-metadata-" + tablePath);
                            thread.setDaemon(true);
                            return thread;
                        });
    }

    /** Whether this writer was created for the table and schema of {@code other}. */
    public boolean isFor(TableInfo other) {
        return tableInfo.getTableId() == other.getTableId()
                && tableInfo.getSchemaId() == other.getSchemaId();
    }

    // ------------------------------------------------------------------------------------------
    //  Appending (caller threads)
    // ------------------------------------------------------------------------------------------

    /**
     * Buffers {@code rows} of {@code columnGroup} for the base offsets starting at {@code
     * firstSourceOffset}; the future completes when the last of them is acknowledged.
     *
     * <p>The call has to continue the rows buffered for the bucket and group. If it does not while
     * rows are buffered or in flight, it fails with {@link InvalidColumnGroupOffsetException}
     * carrying the offset the writer expects, and the buffered rows are not disturbed. If nothing
     * is pending, it starts a new sequence at its offset, which the server validates.
     *
     * <p>Thrown from the call: {@link UnknownColumnGroupException}, {@link
     * IllegalArgumentException} (no rows, a negative offset, a row with the wrong number of
     * fields), {@link IllegalStateException} (the writer is closed), {@link
     * BufferExhaustedException} (the buffer stayed full). Everything else, including a call that
     * does not continue the buffered rows and a row that cannot be encoded, fails the returned
     * future. See the class comment for what a successful and a failed result mean.
     */
    public CompletableFuture<AppendColumnsResult> appendColumns(
            String columnGroup,
            TableBucket bucket,
            long firstSourceOffset,
            List<InternalRow> rows) {
        Schema schema = tableInfo.getSchema();
        if (!schema.getColumnGroups().containsKey(columnGroup)) {
            throw new UnknownColumnGroupException(
                    "Unknown column group '" + columnGroup + "' on table " + tablePath);
        }
        RowType groupRowType = schema.getColumnGroupRowType(columnGroup);
        for (InternalRow row : rows) {
            if (row.getFieldCount() != groupRowType.getFieldCount()) {
                throw new IllegalArgumentException(
                        String.format(
                                "Column group '%s' has %d columns but a row with %d fields was given.",
                                columnGroup, groupRowType.getFieldCount(), row.getFieldCount()));
            }
        }
        if (rows.isEmpty()) {
            throw new IllegalArgumentException("No rows to append for column group " + columnGroup);
        }
        if (firstSourceOffset < 0) {
            throw new IllegalArgumentException(
                    "The first source offset must not be negative: " + firstSourceOffset);
        }

        Call call = new Call(firstSourceOffset + rows.size() - 1);
        List<Runnable> after = new ArrayList<>();
        try {
            synchronized (lock) {
                awaitMemory(after);
                Stream stream =
                        streams.computeIfAbsent(
                                new StreamKey(bucket, columnGroup),
                                key -> new Stream(key, groupRowType));
                if (stream.nextOffset != firstSourceOffset) {
                    if (stream.open != null || !stream.queue.isEmpty()) {
                        call.future.completeExceptionally(
                                new InvalidColumnGroupOffsetException(
                                        String.format(
                                                "Rows of column group '%s' for bucket %s start at "
                                                        + "offset %d, but the rows buffered by the "
                                                        + "writer end before offset %d.",
                                                columnGroup,
                                                bucket,
                                                firstSourceOffset,
                                                stream.nextOffset),
                                        stream.nextOffset));
                        return call.future;
                    }
                    stream.nextOffset = firstSourceOffset;
                }
                try {
                    for (InternalRow row : rows) {
                        if (stream.open != null && stream.open.builder.isFull()) {
                            seal(stream);
                        }
                        if (stream.open == null) {
                            open(stream);
                        }
                        Batch batch = stream.open;
                        if (batch.calls.isEmpty()
                                || batch.calls.get(batch.calls.size() - 1) != call) {
                            batch.calls.add(call);
                        }
                        batch.builder.append(ChangeType.APPEND_ONLY, row);
                        batch.rowCount++;
                        stream.nextOffset++;
                    }
                    if (stream.open != null) {
                        if (batchTimeoutMs <= 0 || stream.open.builder.isFull()) {
                            seal(stream);
                        } else {
                            account(stream.open, stream.open.builder.estimatedSizeInBytes());
                        }
                    }
                } catch (Throwable t) {
                    // The open batch may hold part of a row, and rows of this call may already be
                    // in sealed batches: nothing of the stream can be sent in order any more.
                    failStream(
                            stream,
                            new FlussRuntimeException("Failed to encode column group rows.", t),
                            after);
                    // also when this call had not reached a batch yet
                    after.add(
                            () ->
                                    call.future.completeExceptionally(
                                            new FlussRuntimeException(
                                                    "Failed to encode column group rows.", t)));
                }
                if (!stream.queue.isEmpty()) {
                    after.add(() -> runOnSender(stream, () -> drain(stream)));
                }
                removeIfIdle(stream);
            }
        } finally {
            runAll(after);
        }
        return call.future;
    }

    /**
     * Waits until less than the bound is buffered. Nothing is freed while batches sit open, so they
     * are sealed and sent first.
     */
    @GuardedBy("lock")
    private void awaitMemory(List<Runnable> after) {
        checkNotClosed();
        if (pendingBytes < maxPendingBytes) {
            return;
        }
        if (Thread.currentThread() == senderThread) {
            // only this thread frees memory
            throw new BufferExhaustedException(
                    "The column group writer's buffer is full and appendColumns was called from "
                            + "the callback of a column group write, which cannot wait for it.");
        }
        long start = System.nanoTime();
        while (pendingBytes >= maxPendingBytes) {
            for (Stream stream : streams.values()) {
                if (stream.open != null) {
                    sealOrFail(stream, after);
                }
                if (!stream.queue.isEmpty()) {
                    runOnSender(stream, () -> drain(stream));
                }
            }
            removeIdle();
            long waitedMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - start);
            if (waitedMs >= maxBlockMs) {
                throw new BufferExhaustedException(
                        String.format(
                                "Failed to buffer column group rows within the configured max "
                                        + "blocking time %d ms (%s): %d bytes are pending, the "
                                        + "limit is %d bytes (%s).",
                                maxBlockMs,
                                ConfigOptions.CLIENT_WRITER_BUFFER_WAIT_TIMEOUT.key(),
                                pendingBytes,
                                maxPendingBytes,
                                ConfigOptions.CLIENT_WRITER_BUFFER_MEMORY_SIZE.key()));
            }
            try {
                lock.wait(maxBlockMs - waitedMs);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new FlussRuntimeException(
                        "Interrupted while waiting for the column group writer's buffer.", e);
            }
            checkNotClosed();
        }
    }

    @GuardedBy("lock")
    private void checkNotClosed() {
        if (closed) {
            throw new IllegalStateException(
                    "Cannot append column group rows after the writer has been closed.");
        }
    }

    @GuardedBy("lock")
    private void open(Stream stream) {
        String group = stream.key.columnGroup;
        ArrowWriterPool pool =
                writerPools.computeIfAbsent(group, g -> new ArrowWriterPool(allocator));
        ArrowWriter arrowWriter =
                pool.getOrCreateWriter(
                        tableInfo.getTableId(),
                        tableInfo.getSchemaId(),
                        batchSize,
                        stream.rowType,
                        tableInfo.getTableConfig().getArrowCompressionInfo());
        Batch batch = new Batch(nextBatchId++, stream.nextOffset);
        batch.builder =
                MemoryLogRecordsArrowBuilder.builder(
                        tableInfo.getSchemaId(),
                        arrowWriter,
                        new UnmanagedPagedOutputView(pageSize),
                        true,
                        null);
        stream.open = batch;
        if (batchTimeoutMs > 0) {
            long id = batch.id;
            try {
                sender.schedule(
                        guarded(stream, () -> sealOnTimeout(stream, id)),
                        batchTimeoutMs,
                        TimeUnit.MILLISECONDS);
            } catch (RejectedExecutionException e) {
                // closing: close() seals or fails what is open
            }
        }
    }

    /** Turns the open batch of {@code stream} into the last of its sealed batches. */
    @GuardedBy("lock")
    private void seal(Stream stream) throws Exception {
        Batch batch = stream.open;
        MemoryLogRecordsArrowBuilder builder = batch.builder;
        builder.close();
        batch.records = builder.build();
        builder.recycleArrowWriter();
        batch.builder = null;
        stream.open = null;
        account(batch, batch.records.getBytesLength());
        stream.queue.add(batch);
    }

    /** Seals the open batch of {@code stream}; if that fails, fails the stream. */
    @GuardedBy("lock")
    private void sealOrFail(Stream stream, List<Runnable> after) {
        try {
            seal(stream);
        } catch (Throwable t) {
            failStream(
                    stream,
                    new FlussRuntimeException("Failed to encode column group rows.", t),
                    after);
        }
    }

    @GuardedBy("lock")
    private void account(Batch batch, int bytes) {
        pendingBytes += bytes - batch.bytes;
        batch.bytes = bytes;
    }

    /**
     * Fails everything buffered and in flight for {@code stream} and forgets its position, so that
     * the next call starts a new sequence.
     *
     * <p>If a request of the stream is on the wire, it stays so ({@link Stream#wire}): nobody knows
     * yet whether the leader applied it. The rows of a new sequence are buffered behind it and
     * nothing is sent before its response, its failure or its deadline has arrived. Only then is
     * the first batch of the new sequence cut against what the leader holds: acknowledged as a
     * whole, re-sliced or appended by the usual rules, instead of racing with the old request.
     */
    @GuardedBy("lock")
    private void failStream(Stream stream, Throwable cause, List<Runnable> after) {
        List<Batch> failed = new ArrayList<>(stream.queue);
        stream.queue.clear();
        if (stream.open != null) {
            Batch open = stream.open;
            stream.open = null;
            if (open.builder != null) {
                open.builder.recycleArrowWriter();
                open.builder = null;
            }
            failed.add(open);
        }
        for (Batch batch : failed) {
            pendingBytes -= batch.bytes;
        }
        stream.sending = false;
        stream.nextOffset = NO_OFFSET;
        lock.notifyAll();
        after.add(
                () -> {
                    for (Batch batch : failed) {
                        for (Call call : batch.calls) {
                            call.future.completeExceptionally(cause);
                        }
                        batch.done.complete(null);
                    }
                });
    }

    /** A stream with nothing open, queued or on the wire holds no state worth keeping. */
    @GuardedBy("lock")
    private static boolean isIdle(Stream stream) {
        return stream.open == null && stream.queue.isEmpty() && stream.wire == null;
    }

    /**
     * Forgets {@code stream} if it is idle. A call for its bucket and group then creates a new one,
     * which starts a new sequence exactly as the idle one would have. Tasks of the sender thread
     * that still refer to the old object find nothing to do.
     */
    @GuardedBy("lock")
    private void removeIfIdle(Stream stream) {
        if (isIdle(stream)) {
            streams.remove(stream.key, stream);
        }
    }

    @GuardedBy("lock")
    private void removeIdle() {
        streams.values().removeIf(ColumnGroupWriter::isIdle);
    }

    /** Whether this writer was created for a later table or schema than {@code other}. */
    public boolean isNewerThan(TableInfo other) {
        return tableInfo.getTableId() > other.getTableId()
                || (tableInfo.getTableId() == other.getTableId()
                        && tableInfo.getSchemaId() > other.getSchemaId());
    }

    // ------------------------------------------------------------------------------------------
    //  Flush and close
    // ------------------------------------------------------------------------------------------

    /**
     * Seals the open batch of every stream and returns a future that completes when every batch
     * buffered so far is acknowledged or failed; it never completes exceptionally.
     */
    public CompletableFuture<Void> beginFlush() {
        if (Thread.currentThread() == senderThread) {
            // the acknowledgements a caller would wait for are handled by this thread
            throw new IllegalStateException(
                    "Column group rows cannot be flushed from the callback of a column group write.");
        }
        List<Runnable> after = new ArrayList<>();
        List<CompletableFuture<Void>> pending = new ArrayList<>();
        synchronized (lock) {
            for (Stream stream : streams.values()) {
                if (stream.open != null) {
                    sealOrFail(stream, after);
                }
                for (Batch batch : stream.queue) {
                    pending.add(batch.done);
                }
                if (!stream.queue.isEmpty()) {
                    after.add(() -> runOnSender(stream, () -> drain(stream)));
                }
            }
            removeIdle();
        }
        runAll(after);
        return CompletableFuture.allOf(pending.toArray(new CompletableFuture<?>[0]));
    }

    /**
     * Sends everything buffered and waits until it is acknowledged or failed. Rows appended while
     * this waits are not covered.
     */
    public void flush() {
        try {
            beginFlush().get();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new FlussRuntimeException(
                    "Interrupted while flushing column group rows of table " + tablePath, e);
        } catch (ExecutionException e) {
            throw new FlussRuntimeException(e.getCause());
        }
    }

    @Override
    public void close() {
        close(Duration.ofMillis(Long.MAX_VALUE));
    }

    /**
     * Sends what is buffered, waits up to {@code timeout} for the acknowledgements, fails what is
     * left and stops the writer's threads. Called from the callback of a column group write it does
     * not wait.
     */
    public void close(Duration timeout) {
        CompletableFuture<Void> flushed = initiateClose();
        if (timeout.toMillis() > 0) {
            try {
                flushed.get(timeout.toMillis(), TimeUnit.MILLISECONDS);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            } catch (Exception e) {
                LOG.warn(
                        "Column group rows of table {} were not acknowledged within {} ms.",
                        tablePath,
                        timeout.toMillis());
            }
        }
        finishClose();
    }

    /**
     * First half of {@link #close(Duration)}: refuses further calls, wakes the callers waiting for
     * the buffer (they fail) and sends what is buffered. The returned future completes when that is
     * acknowledged or failed; it is already complete when called from the callback of a column
     * group write, which could not wait for it. {@link #finishClose()} has to follow.
     */
    public CompletableFuture<Void> initiateClose() {
        CompletableFuture<Void> result;
        synchronized (lock) {
            if (closeFlush != null) {
                return closeFlush;
            }
            closed = true;
            lock.notifyAll();
            // set before the flush below is started, for a second caller
            result = new CompletableFuture<>();
            closeFlush = result;
        }
        if (Thread.currentThread() == senderThread) {
            result.complete(null);
        } else {
            beginFlush().whenComplete((ignored, failure) -> result.complete(null));
        }
        return result;
    }

    /**
     * Second half of {@link #close(Duration)}: fails what is still pending, stops the threads and
     * releases the Arrow resources.
     */
    public void finishClose() {
        initiateClose();
        List<Runnable> after = new ArrayList<>();
        synchronized (lock) {
            if (released) {
                return;
            }
            released = true;
            for (Stream stream : streams.values()) {
                failStream(
                        stream,
                        new FlussRuntimeException(
                                "The column group writer of table "
                                        + tablePath
                                        + " was closed before the rows were acknowledged."),
                        after);
            }
            streams.clear();
        }
        runAll(after);
        refresher.shutdownNow();
        sender.shutdownNow();
        // Only the sender thread uses the Arrow resources outside the lock (when it encodes the
        // rest of a batch again). On that thread itself nothing of the kind is running.
        boolean senderStopped = Thread.currentThread() == senderThread;
        if (!senderStopped) {
            try {
                senderStopped =
                        sender.awaitTermination(senderTerminationTimeoutMs, TimeUnit.MILLISECONDS);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }
        if (!senderStopped) {
            // freeing the buffers under a running task would corrupt memory: leak them instead
            LOG.warn(
                    "The sender thread of the column group writer of {} did not stop within {} ms; "
                            + "its Arrow buffers are not released.",
                    tablePath,
                    senderTerminationTimeoutMs);
            return;
        }
        try {
            for (ArrowWriterPool pool : writerPools.values()) {
                pool.close();
            }
            writerPools.clear();
            allocator.close();
            buffersReleased = true;
        } catch (Throwable t) {
            LOG.warn("Failed to release the Arrow buffers of the column group writer.", t);
        }
    }

    // ------------------------------------------------------------------------------------------
    //  Sending (sender thread)
    // ------------------------------------------------------------------------------------------

    private void sealOnTimeout(Stream stream, long batchId) {
        List<Runnable> after = new ArrayList<>();
        synchronized (lock) {
            if (stream.open != null && stream.open.id == batchId) {
                sealOrFail(stream, after);
            }
        }
        runAll(after);
        drain(stream);
    }

    /**
     * Sends the first sealed batch of {@code stream} unless one is in flight or a request of an
     * earlier, failed sequence is still on the wire.
     */
    private void drain(Stream stream) {
        Batch head;
        synchronized (lock) {
            if (stream.sending || stream.wire != null || stream.queue.isEmpty()) {
                return;
            }
            head = stream.queue.peek();
            stream.sending = true;
        }
        send(stream, head);
    }

    private boolean isHead(Stream stream, Batch batch) {
        synchronized (lock) {
            return stream.queue.peek() == batch;
        }
    }

    /**
     * Sends {@code batch}, the head of its stream. Only the cached metadata is read here: if it
     * lacks the leader or the bucket count, or the count was rejected, the batch is handed to the
     * metadata thread first and comes back when the refresh has returned.
     */
    private void send(Stream stream, Batch batch) {
        if (!isHead(stream, batch)) {
            // failed meanwhile, e.g. by close()
            return;
        }
        TableBucket bucket = stream.key.bucket;
        TableOrPartition tableOrPartition =
                TableOrPartition.of(bucket.getTableId(), bucket.getPartitionId());
        Cluster cluster = metadataUpdater.getCluster();
        Integer leader = cluster.leaderFor(bucket);
        // The count of the bucket layout the caller's bucket id belongs to, as for a base append,
        // which the server checks against its own (INVALID_BUCKET_ROUTING). A count of an existing
        // table or partition never changes, so a rejected one was missing or belongs to something
        // that was replaced: the metadata is fetched again, once. If it has no count even then,
        // the request goes without; the server accepts that for a table that was never rescaled.
        Optional<Integer> routingBucketCount = cluster.getBucketCount(tableOrPartition);
        boolean refresh =
                leader == null
                        || !routingBucketCount.isPresent()
                        || staleRouting.contains(tableOrPartition);
        if (refresh && !batch.refreshed) {
            refreshThenSend(stream, batch, 0);
            return;
        }
        batch.refreshed = false;
        batch.attempts++;

        Request request = new Request();
        CompletableFuture<ProduceLogColumnsResponse> response;
        try {
            TabletServerGateway gateway =
                    leader == null ? null : metadataUpdater.newTabletServerClientForNode(leader);
            if (gateway == null) {
                throw new LeaderNotAvailableException(
                        "No tablet server gateway for leader " + leader + " of bucket " + bucket);
            }
            ProduceLogColumnsRequest produceRequest =
                    new ProduceLogColumnsRequest()
                            .setAcks(ACKS_ALL)
                            .setTableId(tableInfo.getTableId())
                            .setTimeoutMs(requestTimeoutMs)
                            .setColumnGroup(stream.key.columnGroup);
            PbProduceLogColumnsReqForBucket bucketReq =
                    produceRequest
                            .addBucketsReq()
                            .setBucketId(bucket.getBucket())
                            .setFirstSourceOffset(batch.firstOffset);
            if (bucket.getPartitionId() != null) {
                bucketReq.setPartitionId(bucket.getPartitionId());
            }
            // The bucket is part of the position of the rows and is never recomputed here.
            routingBucketCount.ifPresent(bucketReq::setRoutingBucketCount);
            bucketReq.setRecordsBytesView(batch.records);
            synchronized (lock) {
                if (stream.queue.peek() != batch) {
                    return;
                }
                stream.wire = request;
            }
            response = gateway.produceLogColumns(produceRequest);
        } catch (Throwable t) {
            arrived(stream, request);
            onFailure(stream, batch, t);
            return;
        }
        // The RPC client never fails a request for want of a response (it does when the connection
        // closes), so the request gets a deadline here. A response after it is ignored.
        try {
            request.deadline =
                    sender.schedule(
                            guarded(
                                    stream,
                                    () ->
                                            onOutcome(
                                                    stream,
                                                    batch,
                                                    request,
                                                    null,
                                                    new TimeoutException(
                                                            "No response to the column group "
                                                                    + "write for "
                                                                    + stream.key
                                                                    + " within "
                                                                    + requestTimeoutMs
                                                                    + " ms."))),
                            requestTimeoutMs,
                            TimeUnit.MILLISECONDS);
        } catch (RejectedExecutionException e) {
            // closing: close() fails the batch
        }
        // The response is completed on a network thread; it is handled on the sender thread.
        response.whenComplete(
                (resp, failure) ->
                        runOnSender(
                                stream, () -> onOutcome(stream, batch, request, resp, failure)));
    }

    /** Takes {@code request} off the wire; false if it is not on it any more (it expired). */
    private boolean arrived(Stream stream, Request request) {
        synchronized (lock) {
            if (stream.wire != request) {
                return false;
            }
            stream.wire = null;
        }
        // on the sender thread, as the assignment: the deadline task holds the batch until it is
        // removed from the timer queue
        if (request.deadline != null) {
            request.deadline.cancel(false);
        }
        return true;
    }

    /** The response, failure or expiry of {@code request}, which carried {@code batch}. */
    private void onOutcome(
            Stream stream,
            Batch batch,
            Request request,
            @Nullable ProduceLogColumnsResponse response,
            @Nullable Throwable failure) {
        if (!arrived(stream, request)) {
            return;
        }
        if (!isHead(stream, batch)) {
            // The stream failed while the request was on the wire, and its outcome is of no use
            // to anybody now, except that it is known: a new sequence may start.
            synchronized (lock) {
                removeIfIdle(stream);
            }
            drain(stream);
        } else if (failure != null) {
            onFailure(stream, batch, failure);
        } else {
            onResponse(stream, batch, response);
        }
    }

    private void onResponse(Stream stream, Batch batch, ProduceLogColumnsResponse response) {
        TableBucket bucket = stream.key.bucket;
        if (response.getBucketsRespsCount() == 0) {
            onFailure(
                    stream,
                    batch,
                    new FlussRuntimeException(
                            "Empty produceLogColumns response for bucket " + bucket));
            return;
        }
        PbProduceLogColumnsRespForBucket resp = response.getBucketsRespAt(0);
        if (!resp.hasErrorCode() || resp.getErrorCode() == Errors.NONE.code()) {
            complete(
                    stream,
                    batch,
                    new AppendColumnsResult(resp.getLogEndOffset(), resp.getHighWatermark()));
            return;
        }

        Errors error = Errors.forCode(resp.getErrorCode());
        String message =
                "Column group write for bucket " + bucket + " failed: " + resp.getErrorMessage();
        long expected = resp.hasExpectedSourceOffset() ? resp.getExpectedSourceOffset() : -1L;
        if (error == Errors.INVALID_COLUMN_GROUP_OFFSET) {
            onOffsetRejected(
                    stream, batch, new InvalidColumnGroupOffsetException(message, expected));
        } else if (error == Errors.COLUMN_GROUP_SOURCE_OFFSET_TRUNCATED) {
            fail(stream, batch, new ColumnGroupSourceOffsetTruncatedException(message, expected));
        } else if (error == Errors.INVALID_BUCKET_ROUTING) {
            // The leader has another bucket count for this table or partition than the request
            // carried, and applied nothing. A base append that is rejected recomputes the bucket
            // of its rows; here the bucket is part of the position the caller read the rows at,
            // so the same batch is sent once more with the count from refreshed metadata (see
            // send), and a second rejection goes to the caller.
            staleRouting.add(TableOrPartition.of(bucket.getTableId(), bucket.getPartitionId()));
            if (batch.routingResent) {
                fail(stream, batch, error.exception(message));
            } else {
                batch.routingResent = true;
                send(stream, batch);
            }
        } else {
            onFailure(stream, batch, error.exception(message));
        }
    }

    /**
     * The leader's log of the group does not end at the first offset of {@code batch}.
     *
     * <p>If it ends beyond it, the leader already holds the first rows of the batch: it was sent
     * before with other boundaries, or another writer filled them. Those rows are dropped and the
     * rest is sent; the calls they belong to complete with the acknowledgement of the rest, which
     * is what tells that they are committed too. (A batch the leader holds entirely is not rejected
     * but acknowledged, so a resend after a lost acknowledgement needs nothing here.)
     *
     * <p>If it ends before it, there is a gap the writer cannot fill: the batch and everything
     * behind it fail.
     */
    private void onOffsetRejected(
            Stream stream, Batch batch, InvalidColumnGroupOffsetException rejection) {
        long expected = rejection.getExpectedSourceOffset();
        if (expected <= batch.firstOffset) {
            fail(stream, batch, rejection);
            return;
        }
        if (expected > batch.lastOffset()) {
            // not what a leader answers; sent again it is acknowledged as a duplicate
            if (canRetry(batch)) {
                retryLater(stream, batch);
            } else {
                fail(stream, batch, rejection);
            }
            return;
        }
        BytesView rest;
        try {
            rest = encodeFrom(stream, batch, expected);
        } catch (Throwable t) {
            fail(
                    stream,
                    batch,
                    new FlussRuntimeException("Failed to encode column group rows.", t));
            return;
        }
        synchronized (lock) {
            if (stream.queue.peek() != batch) {
                return;
            }
            batch.rowCount -= (int) (expected - batch.firstOffset);
            batch.firstOffset = expected;
            batch.records = rest;
            account(batch, rest.getBytesLength());
        }
        send(stream, batch);
    }

    /**
     * Handles a failure of the request of {@code batch}. A retriable one (the leader moved or is
     * not known, the connection broke, the request timed out, the base rows are not committed on a
     * new leader yet) sends the same batch again after a backoff.
     *
     * <p>Sending again is safe although the first request may have been applied: the leader accepts
     * a batch only at the end of the group's log and acknowledges, without writing, one that lies
     * entirely below it. The offsets in the request make it idempotent; no writer id or batch
     * sequence is involved.
     */
    private void onFailure(Stream stream, Batch batch, Throwable failure) {
        Throwable cause = ExceptionUtils.stripCompletionException(failure);
        if (!(cause instanceof RetriableException) || !canRetry(batch)) {
            fail(stream, batch, cause);
            return;
        }
        LOG.debug(
                "Retrying column group batch [{}, {}] of {} (attempt {})",
                batch.firstOffset,
                batch.lastOffset(),
                stream.key,
                batch.attempts,
                cause);
        if (cause instanceof ColumnGroupSourceNotCommittedException) {
            // the leader is the right one
            retryLater(stream, batch);
        } else {
            refreshThenSend(stream, batch, backoffMs(batch));
        }
    }

    /**
     * Parks {@code batch}, and with it its stream, until the metadata of its table or partition was
     * fetched again, then sends it after {@code delayMs}. The refresh blocks, so it runs on the
     * metadata thread: the sender thread goes on with the other streams.
     */
    private void refreshThenSend(Stream stream, Batch batch, long delayMs) {
        batch.refreshed = true;
        TableBucket bucket = stream.key.bucket;
        try {
            refresher.execute(
                    () -> {
                        try {
                            staleRouting.remove(
                                    TableOrPartition.of(
                                            bucket.getTableId(), bucket.getPartitionId()));
                            metadataUpdater.updateTableOrPartitionMetadata(
                                    tablePath, bucket.getPartitionId());
                        } catch (Throwable t) {
                            LOG.debug("Failed to refresh the metadata of {}", tablePath, t);
                        }
                        sendLater(stream, batch, delayMs);
                    });
        } catch (RejectedExecutionException e) {
            // closing: close() fails the batch
        }
    }

    /**
     * Whether a batch that failed may be sent again: at most {@code client.writer.retries} times,
     * and only until {@code client.request-timeout} has passed since its first failure. The client
     * has no delivery timeout; without the second bound a batch that can never succeed (rows beyond
     * the base high watermark, a dropped table) would be retried for ever with the default number
     * of retries.
     */
    private boolean canRetry(Batch batch) {
        long now = System.nanoTime();
        if (batch.retryDeadlineNanos == null) {
            batch.retryDeadlineNanos = now + TimeUnit.MILLISECONDS.toNanos(requestTimeoutMs);
        }
        return batch.attempts <= retries && now - batch.retryDeadlineNanos < 0;
    }

    private long backoffMs(Batch batch) {
        return Math.min(
                retryBackoffMaxMs, retryBackoffMs << Math.min(20, Math.max(0, batch.attempts - 1)));
    }

    private void retryLater(Stream stream, Batch batch) {
        sendLater(stream, batch, backoffMs(batch));
    }

    private void sendLater(Stream stream, Batch batch, long delayMs) {
        try {
            sender.schedule(
                    guarded(stream, () -> send(stream, batch)), delayMs, TimeUnit.MILLISECONDS);
        } catch (RejectedExecutionException e) {
            // closing: close() fails the batch
        }
    }

    /** Acknowledges the batch in flight and sends the next one. */
    private void complete(Stream stream, Batch batch, AppendColumnsResult result) {
        synchronized (lock) {
            if (stream.queue.peek() != batch) {
                return;
            }
            stream.queue.poll();
            stream.sending = false;
            pendingBytes -= batch.bytes;
            lock.notifyAll();
            removeIfIdle(stream);
        }
        long lastOffset = batch.lastOffset();
        for (Call call : batch.calls) {
            // a call that continues in the next batch completes with that one
            if (call.lastOffset <= lastOffset) {
                call.future.complete(result);
            }
        }
        batch.done.complete(null);
        drain(stream);
    }

    /** Fails the batch in flight and everything of its stream behind it. */
    private void fail(Stream stream, Batch batch, Throwable cause) {
        List<Runnable> after = new ArrayList<>();
        synchronized (lock) {
            if (stream.queue.peek() != batch) {
                return;
            }
            failStream(stream, cause, after);
            removeIfIdle(stream);
        }
        runAll(after);
    }

    /** Encodes again the rows of {@code batch} from offset {@code from} on. */
    private BytesView encodeFrom(Stream stream, Batch batch, long from) throws Exception {
        int skip = (int) (from - batch.firstOffset);
        String group = stream.key.columnGroup;
        ArrowWriter arrowWriter =
                writerPools
                        .computeIfAbsent(group, g -> new ArrowWriterPool(allocator))
                        .getOrCreateWriter(
                                tableInfo.getTableId(),
                                tableInfo.getSchemaId(),
                                Integer.MAX_VALUE / 2,
                                stream.rowType,
                                tableInfo.getTableConfig().getArrowCompressionInfo());
        MemoryLogRecordsArrowBuilder builder =
                MemoryLogRecordsArrowBuilder.builder(
                        tableInfo.getSchemaId(),
                        arrowWriter,
                        new UnmanagedPagedOutputView(pageSize),
                        true,
                        null);
        try (LogRecordReadContext readContext =
                LogRecordReadContext.createArrowReadContext(
                        stream.rowType,
                        tableInfo.getSchemaId(),
                        new FixedSchemaGetter(
                                ColumnGroupSchemaGetter.toGroupSchema(tableInfo.getSchema(), group),
                                tableInfo.getSchemaId()))) {
            int index = 0;
            for (LogRecordBatch encoded :
                    MemoryLogRecords.pointToBytesView(batch.records).batches()) {
                try (CloseableIterator<LogRecord> records = encoded.records(readContext)) {
                    while (records.hasNext()) {
                        InternalRow row = records.next().getRow();
                        if (index++ >= skip) {
                            builder.append(ChangeType.APPEND_ONLY, row);
                        }
                    }
                }
            }
            builder.close();
            return builder.build();
        } finally {
            builder.recycleArrowWriter();
        }
    }

    // ------------------------------------------------------------------------------------------
    //  Helpers
    // ------------------------------------------------------------------------------------------

    private void runOnSender(Stream stream, Runnable task) {
        try {
            sender.execute(guarded(stream, task));
        } catch (RejectedExecutionException e) {
            // closed: close() has failed whatever the task was about
        }
    }

    /** A sender task that fails the stream it works on, and not silently, if it throws. */
    private Runnable guarded(Stream stream, Runnable task) {
        return () -> {
            try {
                task.run();
            } catch (Throwable t) {
                LOG.error("Unexpected failure in the column group writer of {}", tablePath, t);
                List<Runnable> after = new ArrayList<>();
                synchronized (lock) {
                    failStream(stream, t, after);
                    removeIfIdle(stream);
                }
                runAll(after);
            }
        };
    }

    private static void runAll(List<Runnable> tasks) {
        for (Runnable task : tasks) {
            task.run();
        }
    }

    /** Waits until the sender thread has run everything that was due when this was called. */
    @VisibleForTesting
    void awaitSenderIdle() throws Exception {
        sender.submit(() -> {}).get();
    }

    @VisibleForTesting
    void setSenderTerminationTimeoutMs(long timeoutMs) {
        this.senderTerminationTimeoutMs = timeoutMs;
    }

    @VisibleForTesting
    boolean buffersReleased() {
        return buffersReleased;
    }

    @VisibleForTesting
    int streamCount() {
        synchronized (lock) {
            return streams.size();
        }
    }

    @VisibleForTesting
    long pendingBytes() {
        synchronized (lock) {
            return pendingBytes;
        }
    }

    /** One request on the wire, with the timer of its deadline. */
    private static final class Request {
        @Nullable private ScheduledFuture<?> deadline;
    }

    /** One appendColumns call. */
    private static final class Call {
        private final CompletableFuture<AppendColumnsResult> future = new CompletableFuture<>();
        private final long lastOffset;

        private Call(long lastOffset) {
            this.lastOffset = lastOffset;
        }
    }

    /**
     * A batch of consecutive rows of one stream: open while rows are appended to it, then sealed.
     * Changed under the writer's lock, and once sealed only by the sender thread.
     */
    private static final class Batch {
        private final long id;
        private final CompletableFuture<Void> done = new CompletableFuture<>();
        // every call with a row in this batch, in offset order
        private final List<Call> calls = new ArrayList<>();
        private long firstOffset;
        private int rowCount;
        // bytes accounted in pendingBytes
        private int bytes;
        @Nullable private MemoryLogRecordsArrowBuilder builder;
        @Nullable private BytesView records;
        private int attempts;
        // whether the metadata was fetched again for the next send
        private boolean refreshed;
        @Nullable private Long retryDeadlineNanos;
        private boolean routingResent;

        private Batch(long id, long firstOffset) {
            this.id = id;
            this.firstOffset = firstOffset;
        }

        private long lastOffset() {
            return firstOffset + rowCount - 1;
        }
    }

    /** The rows of one column group for one bucket. */
    private static final class Stream {
        private final StreamKey key;
        private final RowType rowType;
        private final ArrayDeque<Batch> queue = new ArrayDeque<>();
        @Nullable private Batch open;
        // whether the first sealed batch is in flight or waits to be sent again
        private boolean sending;
        // the request that is on the wire, also after the batch it carried was failed
        @Nullable private Request wire;
        // the offset after the last buffered row, NO_OFFSET before the first call and after a
        // failure
        private long nextOffset = NO_OFFSET;

        private Stream(StreamKey key, RowType rowType) {
            this.key = key;
            this.rowType = rowType;
        }
    }

    private static final class StreamKey {
        private final TableBucket bucket;
        private final String columnGroup;

        private StreamKey(TableBucket bucket, String columnGroup) {
            this.bucket = bucket;
            this.columnGroup = columnGroup;
        }

        @Override
        public boolean equals(Object o) {
            if (this == o) {
                return true;
            }
            if (!(o instanceof StreamKey)) {
                return false;
            }
            StreamKey that = (StreamKey) o;
            return bucket.equals(that.bucket) && columnGroup.equals(that.columnGroup);
        }

        @Override
        public int hashCode() {
            return Objects.hash(bucket, columnGroup);
        }

        @Override
        public String toString() {
            return "column group '" + columnGroup + "' of " + bucket;
        }
    }

    /** Answers the physical schema of one column group, to read back a batch written here. */
    private static final class FixedSchemaGetter implements SchemaGetter {
        private final SchemaInfo schemaInfo;

        private FixedSchemaGetter(Schema schema, int schemaId) {
            this.schemaInfo = new SchemaInfo(schema, schemaId);
        }

        @Override
        public Schema getSchema(int schemaId) {
            return schemaInfo.getSchema();
        }

        @Override
        public CompletableFuture<SchemaInfo> getSchemaInfoAsync(int schemaId) {
            return CompletableFuture.completedFuture(schemaInfo);
        }

        @Override
        public SchemaInfo getLatestSchemaInfo() {
            return schemaInfo;
        }

        @Override
        public SchemaInfo refreshLatestSchemaInfo() {
            return schemaInfo;
        }

        @Override
        public void release() {}
    }
}
