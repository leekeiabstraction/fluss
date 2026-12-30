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

/**
 * Counters of a log scanner that reads column groups (FIP-45), for tests and measurements: what the
 * tablet servers sent, and what the scanner keeps between fetches.
 */
@Internal
public final class ColumnGroupReadStats {
    private final long baseRowsReceived;
    private final long columnGroupRowsReceived;
    private final long retainedBytes;
    private final long maxRetainedBytesPerBucket;
    private final long retainedRows;
    private final long maxRetainedRowsPerBucket;
    private final int openBucketContexts;
    private final long bucketContextAllocatedBytes;
    private final long bucketResponses;

    ColumnGroupReadStats(
            long baseRowsReceived,
            long columnGroupRowsReceived,
            long retainedBytes,
            long maxRetainedBytesPerBucket,
            long retainedRows,
            long maxRetainedRowsPerBucket,
            int openBucketContexts,
            long bucketContextAllocatedBytes,
            long bucketResponses) {
        this.bucketResponses = bucketResponses;
        this.retainedRows = retainedRows;
        this.maxRetainedRowsPerBucket = maxRetainedRowsPerBucket;
        this.bucketContextAllocatedBytes = bucketContextAllocatedBytes;
        this.baseRowsReceived = baseRowsReceived;
        this.columnGroupRowsReceived = columnGroupRowsReceived;
        this.retainedBytes = retainedBytes;
        this.maxRetainedBytesPerBucket = maxRetainedBytesPerBucket;
        this.openBucketContexts = openBucketContexts;
    }

    /**
     * The base rows the tablet servers sent, counted from the batch headers of the responses. Base
     * rows read from segments in remote storage are not counted: they are downloaded, and a segment
     * is read from where the reader is, not sent row by row.
     */
    public long baseRowsReceived() {
        return baseRowsReceived;
    }

    /** The column-group rows the tablet servers sent, over all groups. */
    public long columnGroupRowsReceived() {
        return columnGroupRowsReceived;
    }

    /**
     * The responses for a bucket the scanner received for projections that touch a column group,
     * with or without records.
     */
    public long bucketResponses() {
        return bucketResponses;
    }

    /**
     * The rows the scanner holds now between fetches, over all buckets and streams (the offsets
     * from the position to the end of what is held of each stream).
     */
    public long retainedRows() {
        return retainedRows;
    }

    /** The most rows the scanner ever held between fetches for one bucket, over its streams. */
    public long maxRetainedRowsPerBucket() {
        return maxRetainedRowsPerBucket;
    }

    /**
     * The bytes the Arrow allocators of the per-bucket read contexts hold now: the decoded batches
     * that are open, of all streams.
     */
    public long bucketContextAllocatedBytes() {
        return bucketContextAllocatedBytes;
    }

    /**
     * The wire bytes of batches the scanner holds now between fetches in memory of its own, over
     * all buckets: batches that were not opened yet, and open ones that could not stay decoded.
     */
    public long retainedBytes() {
        return retainedBytes;
    }

    /** The most wire bytes of batches the scanner ever held between fetches for one bucket. */
    public long maxRetainedBytesPerBucket() {
        return maxRetainedBytesPerBucket;
    }

    /** The number of buckets the scanner has open read contexts for. */
    public int openBucketContexts() {
        return openBucketContexts;
    }
}
