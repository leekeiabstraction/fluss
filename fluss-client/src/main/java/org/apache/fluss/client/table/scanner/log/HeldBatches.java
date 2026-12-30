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

import org.apache.fluss.annotation.Internal;
import org.apache.fluss.memory.MemorySegment;
import org.apache.fluss.record.DefaultLogRecordBatch;
import org.apache.fluss.record.LogRecordBatch;
import org.apache.fluss.record.LogRecordBatchFormat;
import org.apache.fluss.record.LogRecords;
import org.apache.fluss.record.MemoryLogRecords;

import javax.annotation.Nullable;

import java.util.ArrayDeque;
import java.util.Iterator;
import java.util.NoSuchElementException;

import static org.apache.fluss.utils.Preconditions.checkState;

/**
 * The batches of one stream of a bucket (the base log or one column group) that a reader of column
 * groups reads across fetches (FIP-45, see {@link RetainedRows}): the records of one or more fetch
 * responses, in order.
 *
 * <p>While a fetch is being read, its records are read in place from the response buffer, which the
 * fetch keeps alive. What is left when the fetch ends, because another stream ran out first, is
 * {@link #detach detached} from the response:
 *
 * <ul>
 *   <li>The batch that is being read stays as it is when its records were decoded into memory of
 *       the read context (see {@link org.apache.fluss.record.BufferIndependentRecords}): nothing of
 *       it is copied or decoded again, only its header is kept. Otherwise it is copied and has to
 *       be opened again.
 *   <li>Batches that were not opened yet are copied into memory of their own.
 * </ul>
 *
 * <p>So what is held between fetches never keeps a response buffer alive (a response carries the
 * records of many buckets). A batch is copied at most once.
 */
@Internal
final class HeldBatches implements Iterator<LogRecordBatch> {
    private final ArrayDeque<Part> parts = new ArrayDeque<>();
    // the part the batch returned last came from; it is the head of the queue
    @Nullable private Part current;
    @Nullable private LogRecordBatch currentBatch;
    private long endOffset = -1L;
    private long lastRunStart = -1L;
    private long batchesAdded;
    private long bytesCopied;

    /** Appends the records of a response. */
    void add(LogRecords records) {
        if (records.sizeInBytes() == 0) {
            return;
        }
        // batch headers only; nothing is decoded
        for (LogRecordBatch batch : records.batches()) {
            if (batch.baseLogOffset() > endOffset) {
                // the first batch, or one behind a gap (rows a record batch filter dropped,
                // or that are not needed for the rows it let through)
                lastRunStart = batch.baseLogOffset();
            }
            endOffset = Math.max(endOffset, batch.nextLogOffset());
            batchesAdded++;
        }
        parts.add(new Part(records, false));
    }

    @Override
    public boolean hasNext() {
        for (Part part : parts) {
            if (part.batches.hasNext()) {
                return true;
            }
        }
        return false;
    }

    @Override
    public LogRecordBatch next() {
        Part head;
        while ((head = parts.peek()) != null && !head.batches.hasNext()) {
            parts.poll();
        }
        if (head == null) {
            throw new NoSuchElementException();
        }
        LogRecordBatch batch = head.batches.next();
        head.currentStart = head.nextStart;
        head.nextStart += batch.sizeInBytes();
        current = head;
        currentBatch = batch;
        return batch;
    }

    /** The exclusive end offset of the batches added so far, -1 when there were none. */
    long endOffset() {
        return endOffset;
    }

    /**
     * The first offset of the last run of batches that follow one another without a gap: from an
     * offset at or beyond it, every row up to {@link #endOffset()} is there.
     */
    long lastRunStart() {
        return lastRunStart;
    }

    /** The number of batches added so far. */
    long batchesAdded() {
        return batchesAdded;
    }

    /** The bytes copied out of responses by {@link #detach} so far. */
    long bytesCopied() {
        return bytesCopied;
    }

    /**
     * The bytes of the batches held that were copied out of their response: the memory this object
     * owns.
     */
    long ownedBytes() {
        long bytes = 0;
        for (Part part : parts) {
            if (part.owned) {
                bytes += part.records.sizeInBytes();
            }
        }
        return bytes;
    }

    /** Whether some batch is still read in place from a response buffer. */
    boolean readsFromResponse() {
        for (Part part : parts) {
            if (!part.owned && (part == current || part.batches.hasNext())) {
                return true;
            }
        }
        return false;
    }

    /**
     * Makes everything that is left independent of the responses it came in. To be called when the
     * fetch that read the batches ends, before its response buffer is released.
     *
     * @param currentInUse whether the batch returned last is still being read (it has rows the
     *     reader has not emitted)
     * @param currentIndependent whether the open records of that batch do not read the batch memory
     *     any more
     * @return when the batch returned last is still being read and lay in a response: what replaces
     *     it. Null when that batch needs no replacement (or is not in use).
     */
    @Nullable
    Detached detach(boolean currentInUse, boolean currentIndependent) {
        Detached replacement = null;
        ArrayDeque<Part> detached = new ArrayDeque<>();
        Part newCurrent = null;
        for (Part part : parts) {
            boolean isCurrent = part == current && currentInUse;
            boolean keepsCurrentBytes = isCurrent;
            if (isCurrent && !part.owned && currentIndependent) {
                LogRecordBatch header = headerOf(part, currentBatch);
                if (header != null) {
                    // the open records go on as they are; of the batch only the header is kept
                    replacement = new Detached(header, false);
                    keepsCurrentBytes = false;
                }
            }
            int from = keepsCurrentBytes ? part.currentStart : part.nextStart;
            int length = part.records.sizeInBytes() - from;
            if (length <= 0) {
                continue;
            }
            if (part.owned) {
                detached.add(part);
                if (isCurrent) {
                    newCurrent = part;
                }
                continue;
            }
            checkState(
                    part.records instanceof MemoryLogRecords,
                    "Cannot hold records of type %s.",
                    part.records.getClass().getSimpleName());
            byte[] bytes = new byte[length];
            copy((MemoryLogRecords) part.records, from, bytes);
            bytesCopied += length;
            Part copy = new Part(MemoryLogRecords.pointToBytes(bytes), true);
            if (keepsCurrentBytes) {
                LogRecordBatch reopened = copy.batches.next();
                copy.nextStart = reopened.sizeInBytes();
                newCurrent = copy;
                replacement = new Detached(reopened, true);
            }
            detached.add(copy);
        }
        parts.clear();
        parts.addAll(detached);
        current = newCurrent;
        if (replacement != null) {
            currentBatch = replacement.batch;
        } else if (!currentInUse) {
            currentBatch = null;
        }
        return replacement;
    }

    /**
     * A batch that only has the header of {@code batch}, in memory of its own: enough to ask for
     * its offsets, size and record count, not to read its records. Null when that is not possible
     * for this kind of batch.
     */
    @Nullable
    private static LogRecordBatch headerOf(Part part, @Nullable LogRecordBatch batch) {
        if (!(batch instanceof DefaultLogRecordBatch)
                || !(part.records instanceof MemoryLogRecords)) {
            return null;
        }
        int headerSize =
                Math.min(
                        LogRecordBatchFormat.recordBatchHeaderSize(batch.magic()),
                        part.records.sizeInBytes() - part.currentStart);
        byte[] bytes = new byte[headerSize];
        copy((MemoryLogRecords) part.records, part.currentStart, bytes);
        DefaultLogRecordBatch header = new DefaultLogRecordBatch();
        header.pointTo(MemorySegment.wrap(bytes), 0);
        return header;
    }

    private static void copy(MemoryLogRecords records, int from, byte[] target) {
        records.getMemorySegment().get(records.getPosition() + from, target, 0, target.length);
    }

    /** What replaces the batch that is being read after {@link #detach}. */
    static final class Detached {
        /** The batch, in memory of its own. */
        final LogRecordBatch batch;

        /**
         * Whether the records have to be opened again from {@link #batch} (and skipped to where the
         * reader was). When false the open records go on, and {@link #batch} only has the header.
         */
        final boolean reopen;

        private Detached(LogRecordBatch batch, boolean reopen) {
            this.batch = batch;
            this.reopen = reopen;
        }
    }

    /** Forgets every batch. */
    void clear() {
        parts.clear();
        current = null;
        currentBatch = null;
        endOffset = -1L;
        lastRunStart = -1L;
    }

    private static final class Part {
        private final LogRecords records;
        private final Iterator<LogRecordBatch> batches;
        // whether the records are a copy owned by this object, not a view of a response buffer
        private final boolean owned;
        // the byte position, within the records, of the batch returned last and of the next one
        private int currentStart;
        private int nextStart;

        private Part(LogRecords records, boolean owned) {
            this.records = records;
            this.batches = records.batches().iterator();
            this.owned = owned;
        }
    }
}
