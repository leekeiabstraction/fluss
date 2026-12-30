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
import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.utils.log.FairBucketStatusMap;

import javax.annotation.Nullable;
import javax.annotation.concurrent.ThreadSafe;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.function.Predicate;

import static org.apache.fluss.utils.Preconditions.checkState;

/** The status of a {@link LogScanner}. */
@ThreadSafe
@Internal
public class LogScannerStatus {
    private final FairBucketStatusMap<BucketScanStatus> bucketStatusMap;
    // FIP-45: rows received but not emitted yet, per bucket; see RetainedRows
    private final Map<TableBucket, RetainedRows> retainedRows = new HashMap<>();
    private long maxRetainedBytes;
    private long maxRetainedRows;

    public LogScannerStatus() {
        this.bucketStatusMap = new FairBucketStatusMap<>();
    }

    synchronized boolean prepareToPoll() {
        return bucketStatusMap.size() > 0;
    }

    synchronized void moveBucketToEnd(TableBucket tableBucket) {
        bucketStatusMap.moveToEnd(tableBucket);
    }

    /** Return the offset of the bucket, if the bucket have been unsubscribed, return null. */
    synchronized @Nullable Long getBucketOffset(TableBucket tableBucket) {
        BucketScanStatus bucketScanStatus = bucketStatus(tableBucket);
        if (bucketScanStatus == null) {
            return null;
        } else {
            return bucketScanStatus.getOffset();
        }
    }

    synchronized void updateHighWatermark(TableBucket tableBucket, long highWatermark) {
        bucketStatus(tableBucket).setHighWatermark(highWatermark);
    }

    synchronized void updateOffset(TableBucket tableBucket, long offset) {
        bucketStatus(tableBucket).setOffset(offset);
    }

    synchronized void assignScanBuckets(Map<TableBucket, Long> scanBucketAndOffsets) {
        for (Map.Entry<TableBucket, Long> entry : scanBucketAndOffsets.entrySet()) {
            TableBucket scanBucket = entry.getKey();
            long offset = entry.getValue();
            // a (re)subscription or seek: what was held for the old position is void
            dropRetainedRows(scanBucket);
            BucketScanStatus bucketScanStatus = bucketStatusMap.statusValue(scanBucket);
            if (bucketScanStatus == null) {
                bucketScanStatus = new BucketScanStatus(offset);
            } else {
                bucketScanStatus.setOffset(offset);
            }
            bucketStatusMap.update(scanBucket, bucketScanStatus);
        }
    }

    synchronized void unassignScanBuckets(List<TableBucket> buckets) {
        for (TableBucket bucket : buckets) {
            bucketStatusMap.remove(bucket);
            dropRetainedRows(bucket);
        }
    }

    /**
     * Keeps rows of a bucket that could not be emitted yet, replacing any held before. What is kept
     * must own its memory: nothing held between fetches may keep a response buffer alive.
     */
    synchronized void retainRows(TableBucket tableBucket, RetainedRows retained) {
        checkState(
                !retained.readsFromResponse(),
                "Rows held for bucket %s still live in a fetch response.",
                tableBucket);
        maxRetainedBytes = Math.max(maxRetainedBytes, retained.ownedBytes());
        maxRetainedRows = Math.max(maxRetainedRows, retained.heldRows());
        RetainedRows previous = retainedRows.put(tableBucket, retained);
        if (previous != null && previous != retained) {
            previous.release();
        }
    }

    /** The bytes of batches held for all buckets now, in memory of their own. */
    synchronized long retainedBytes() {
        long bytes = 0;
        for (RetainedRows retained : retainedRows.values()) {
            bytes += retained.ownedBytes();
        }
        return bytes;
    }

    /** The rows held for all buckets now, over their streams. */
    synchronized long retainedRows() {
        long rows = 0;
        for (RetainedRows retained : retainedRows.values()) {
            rows += retained.heldRows();
        }
        return rows;
    }

    /** The most rows ever held for a single bucket, over its streams. */
    synchronized long maxRetainedRows() {
        return maxRetainedRows;
    }

    /** The most bytes of batches ever held for a single bucket. */
    synchronized long maxRetainedBytes() {
        return maxRetainedBytes;
    }

    /** The rows held for a bucket, or null. */
    synchronized @Nullable RetainedRows retainedRows(TableBucket tableBucket) {
        return retainedRows.get(tableBucket);
    }

    /**
     * Takes {@code retained} out of the status if it is still what is held for the bucket. The
     * caller then owns it.
     */
    synchronized boolean takeRetainedRows(TableBucket tableBucket, RetainedRows retained) {
        if (retainedRows.get(tableBucket) == retained) {
            retainedRows.remove(tableBucket);
            return true;
        }
        return false;
    }

    /** Releases the rows held for a bucket, if any. */
    synchronized void dropRetainedRows(TableBucket tableBucket) {
        RetainedRows retained = retainedRows.remove(tableBucket);
        if (retained != null) {
            retained.release();
        }
    }

    /** Releases {@code retained} if it is still what is held for the bucket. */
    synchronized void dropRetainedRows(TableBucket tableBucket, RetainedRows retained) {
        if (retainedRows.get(tableBucket) == retained) {
            retainedRows.remove(tableBucket);
            retained.release();
        }
    }

    /** Releases the rows held for the buckets matching {@code filter}. */
    synchronized void dropRetainedRows(Predicate<TableBucket> filter) {
        Iterator<Map.Entry<TableBucket, RetainedRows>> iterator =
                retainedRows.entrySet().iterator();
        while (iterator.hasNext()) {
            Map.Entry<TableBucket, RetainedRows> entry = iterator.next();
            if (filter.test(entry.getKey())) {
                entry.getValue().release();
                iterator.remove();
            }
        }
    }

    synchronized List<TableBucket> fetchableBuckets(Predicate<TableBucket> isAvailable) {
        // Since this is in the hot-path for fetching, we do this instead of using java.util.stream
        // API
        List<TableBucket> result = new ArrayList<>();
        bucketStatusMap.forEach(
                ((tableBucket, bucketScanStatus) -> {
                    if (isAvailable.test(tableBucket)) {
                        result.add(tableBucket);
                    }
                }));
        return result;
    }

    private BucketScanStatus bucketStatus(TableBucket tableBucket) {
        return bucketStatusMap.statusValue(tableBucket);
    }
}
