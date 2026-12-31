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

package org.apache.fluss.client.table.writer;

import org.apache.fluss.annotation.PublicEvolving;
import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.row.InternalRow;

import java.util.List;
import java.util.concurrent.CompletableFuture;

/**
 * The writer to write data to the log table.
 *
 * @since 0.2
 */
@PublicEvolving
public interface AppendWriter extends TableWriter {

    /**
     * Append a record into a Log Table.
     *
     * @param record the record to append.
     * @return A {@link CompletableFuture} that always returns append result when complete normally.
     */
    CompletableFuture<AppendResult> append(InternalRow record);

    /**
     * Appends the columns of one column group for rows that already exist in the log (FIP-45 log
     * enrichment via append columns).
     *
     * <p>{@code rows} carry only the group's columns, in schema order, and fill the contiguous
     * base-log offsets {@code [firstSourceOffset, firstSourceOffset + rows.size())} of {@code
     * bucket}. The first offset must not lie beyond the group's current log end offset (its
     * enrichment watermark) on the bucket: a gap fails with {@link
     * org.apache.fluss.exception.InvalidColumnGroupOffsetException} and rows that stay beyond the
     * base high watermark fail with {@link
     * org.apache.fluss.exception.ColumnGroupSourceNotCommittedException}.
     *
     * <p><b>The first write of an offset wins.</b> A successful result means that the rows at the
     * offsets of the call are committed. It does not mean that they hold the values of this call:
     * rows the group already holds are never overwritten and never compared with the ones given.
     * Rows entirely below the group's log end offset are acknowledged without effect, and of rows
     * that straddle it only those beyond it are written. That makes replaying from the committed
     * watermark after a restart safe, and it means that a second writer of the same bucket and
     * group is not told that its rows were not the ones stored. A call that fails has an unknown
     * outcome: none, some or all of its rows may have been written. A call whose rows span several
     * batches fails as a whole when a later batch fails, although the rows of its earlier batches
     * may be committed.
     *
     * <p>The rows are buffered and sent in batches per bucket and column group, in offset order and
     * with one request in flight, when a batch reaches {@code client.writer.batch-size}, after
     * {@code client.writer.batch-timeout}, or on {@link #flush()}. Consecutive calls for a bucket
     * and group therefore have to continue each other: a call that does not, while earlier rows are
     * still pending, fails with {@code InvalidColumnGroupOffsetException} carrying the offset the
     * writer expects. If a batch fails, so do all rows buffered behind it for that bucket and
     * group. The writes are acknowledged by all in-sync replicas whatever {@code
     * client.writer.acks} is. The returned future is completed on the writer's sender thread; its
     * callbacks must not block.
     *
     * <p><b>Errors.</b> Thrown from the call itself: {@link
     * org.apache.fluss.exception.UnknownColumnGroupException} (the table has no such group), {@link
     * IllegalArgumentException} (no rows, a negative offset, a row with the wrong number of
     * fields), {@link IllegalStateException} (the writer is closed, or the table was created again
     * or its schema changed since this writer's table was opened), and {@link
     * org.apache.fluss.exception.BufferExhaustedException} (the buffer stayed full for {@code
     * client.writer.buffer.wait-timeout}). Everything else fails the returned future: a call that
     * does not continue the pending rows, a row that cannot be encoded, every error of the server,
     * and a request that was retried in vain.
     *
     * @param columnGroup the column group to fill
     * @param bucket the bucket whose rows are enriched
     * @param firstSourceOffset the base-log offset filled by the first row
     * @param rows the group rows, one per consecutive offset
     * @return the column group's watermarks on the bucket after the batch holding the last of the
     *     rows was appended
     */
    CompletableFuture<AppendColumnsResult> appendColumns(
            String columnGroup, TableBucket bucket, long firstSourceOffset, List<InternalRow> rows);
}
