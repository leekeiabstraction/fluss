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

package org.apache.fluss.server.replica.delay;

/* This file is based on source code of Apache Kafka Project (https://kafka.apache.org/), licensed by the Apache
 * Software Foundation (ASF) under the Apache License, Version 2.0. See the NOTICE file distributed with this work for
 * additional information regarding copyright ownership. */

import org.apache.fluss.exception.NotLeaderOrFollowerException;
import org.apache.fluss.exception.UnknownTableOrBucketException;
import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.rpc.entity.ColumnGroupFetchResult;
import org.apache.fluss.rpc.entity.FetchLogResultForBucket;
import org.apache.fluss.rpc.messages.FetchLogRequest;
import org.apache.fluss.server.entity.FetchReqInfo;
import org.apache.fluss.server.entity.UserContext;
import org.apache.fluss.server.log.FetchIsolation;
import org.apache.fluss.server.log.FetchParams;
import org.apache.fluss.server.log.LogOffsetMetadata;
import org.apache.fluss.server.log.LogOffsetSnapshot;
import org.apache.fluss.server.metrics.group.TabletServerMetricGroup;
import org.apache.fluss.server.replica.Replica;
import org.apache.fluss.server.replica.ReplicaManager;
import org.apache.fluss.server.replica.ReplicaManager.LogReadResult;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.annotation.Nullable;

import java.io.IOException;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.function.Consumer;

/**
 * A delayed fetch log operation that can be created by the {@link ReplicaManager} and watched in
 * the delayed fetch log operation manager. delayed fetch log operation can be sent by {@link
 * FetchLogRequest}.
 */
public class DelayedFetchLog extends DelayedOperation {

    private static final Logger LOG = LoggerFactory.getLogger(DelayedFetchLog.class);

    private final FetchParams params;
    private final ReplicaManager replicaManager;
    private final Map<TableBucket, FetchBucketStatus> fetchBucketStatusMap;
    private final Consumer<Map<TableBucket, FetchLogResultForBucket>> responseCallback;
    private final TabletServerMetricGroup serverMetricGroup;
    @Nullable private final UserContext userContext;

    public DelayedFetchLog(
            FetchParams params,
            ReplicaManager replicaManager,
            Map<TableBucket, FetchBucketStatus> fetchBucketStatusMap,
            Consumer<Map<TableBucket, FetchLogResultForBucket>> responseCallback,
            TabletServerMetricGroup serverMetricGroup,
            @Nullable UserContext userContext) {
        super(params.maxWaitMs());
        this.params = params;
        this.replicaManager = replicaManager;
        this.fetchBucketStatusMap = fetchBucketStatusMap;
        this.responseCallback = responseCallback;
        this.serverMetricGroup = serverMetricGroup;
        this.userContext = userContext;
    }

    /** Upon completion, read whatever data is available and pass to the complete callback. */
    @Override
    public void onComplete() {
        Map<TableBucket, FetchLogResultForBucket> result = new HashMap<>();

        Map<TableBucket, FetchReqInfo> reFetchBuckets = new LinkedHashMap<>();
        for (Map.Entry<TableBucket, FetchBucketStatus> fetchBucketStatusEntry :
                fetchBucketStatusMap.entrySet()) {
            FetchBucketStatus fetchBucketStatus = fetchBucketStatusEntry.getValue();
            TableBucket tb = fetchBucketStatusEntry.getKey();
            if (fetchBucketStatus.previousFetchLogResultForBucket.fetchFromRemote()) {
                result.put(tb, fetchBucketStatus.previousFetchLogResultForBucket);
            } else {
                reFetchBuckets.put(tb, fetchBucketStatus.fetchReqInfo);
            }
        }

        // re-fetch data.
        Map<TableBucket, LogReadResult> reReadResult =
                replicaManager.readFromLog(params, reFetchBuckets, userContext);
        reReadResult.forEach((key, value) -> result.put(key, value.getFetchLogResultForBucket()));
        responseCallback.accept(result);
    }

    /**
     * The delayed fetch operation can be completed if:
     *
     * <ul>
     *   <li>Case A: The server is no longer the leader for some buckets it tries to fetch
     *   <li>Case B: The replica is no longer available on this server
     *   <li>Case C: This server doesn't know of some buckets it tries to fetch
     *   <li>Case D: The fetch offset locates not on the last segment of the log
     *   <li>Case E: The accumulated bytes from all the fetching buckets exceeds the minimum bytes
     * </ul>
     *
     * <p>Upon completion, should return whatever data is available for each valid bucket.
     */
    @Override
    public boolean tryComplete() {
        int accumulatedSize = 0;

        for (Map.Entry<TableBucket, FetchBucketStatus> entry : fetchBucketStatusMap.entrySet()) {
            TableBucket tb = entry.getKey();
            FetchBucketStatus fetchBucketStatus = entry.getValue();
            LogOffsetMetadata fetchOffset = fetchBucketStatus.startOffsetMetadata;
            try {
                // FIP-45: a reader whose projection touches column groups cannot be served
                // beyond the smallest committed enrichment watermark of those groups. While
                // it is at that ceiling, this bucket has nothing for it, whatever the base
                // log holds: it waits here. Once the ceiling has moved past it (every advance
                // of a column-group high watermark or of the log storage start checks this
                // purgatory) a fetch that came back empty can be answered. This is decided
                // from the request alone, so it also holds when the base rows are in remote
                // storage or already held by the reader (no local base position to compare).
                List<String> touchedGroups =
                        fetchBucketStatus.fetchReqInfo.getTouchedColumnGroups();
                long groupFetchOffset = fetchBucketStatus.fetchReqInfo.getFetchOffset();
                if (!params.isFromFollower()
                        && touchedGroups != null
                        && !touchedGroups.isEmpty()
                        && groupFetchOffset >= 0) {
                    Replica replica = replicaManager.getReplicaOrException(tb);
                    if (!replica.isLeader()) {
                        // Case A, before anything else: only the leader knows the watermarks
                        return forceComplete();
                    }
                    if (groupFetchOffset < replica.getLogTablet().logStartOffsetExcludingLake()) {
                        if (replica.getLogTablet().canFetchFromLakeLog(groupFetchOffset)) {
                            // The offset only lives in the lake. Such a fetch is answered
                            // empty (there is no out-of-range answer for it), so completing
                            // it here would have the reader fetch again at once, in a loop.
                            // It waits out its max wait like a reader of a plain table.
                            continue;
                        }
                        // retention passed the reader while it waited: answer (out of range)
                        return forceComplete();
                    }
                    if (groupFetchOffset >= replica.columnGroupFetchCeiling(touchedGroups)) {
                        continue;
                    }
                    if (fetchBucketStatus.onlyMovesPastFilteredRows()) {
                        // No rows, but the reader learns that the base rows from its
                        // position up to the filtered end offset do not match its filter:
                        // it goes on from there. That is an answer, not "nothing".
                        return forceComplete();
                    }
                    if (fetchBucketStatus.returnedNothing()) {
                        // Below the ceiling, but that alone does not mean there is something
                        // to send (a group batch straddling its watermark is not sent): only
                        // complete when a read would return rows, otherwise wait like at the
                        // ceiling instead of answering empty over and over.
                        if (replica.hasRowsForColumnGroupReader(
                                touchedGroups,
                                groupFetchOffset,
                                fetchBucketStatus.fetchReqInfo.getBaseHeldEndOffset(),
                                fetchBucketStatus.fetchReqInfo.getColumnGroupHeldEndOffsets())) {
                            return forceComplete();
                        }
                        continue;
                    }
                }
                if (!fetchBucketStatus.previousFetchLogResultForBucket.fetchFromRemote()) {
                    Replica replica = replicaManager.getReplicaOrException(tb);
                    if (fetchOffset == LogOffsetMetadata.UNKNOWN_OFFSET_METADATA) {
                        // A remote-only range has no local position for the byte calculation.
                        long reqOffset = fetchBucketStatus.fetchReqInfo.getFetchOffset();
                        if (reqOffset == FetchParams.FETCH_FROM_EARLIEST_OFFSET) {
                            reqOffset = replica.getLogStartOffset();
                        }
                        if (params.isolation() == FetchIsolation.SYNC_INDEX_WATERMARK
                                && replica.fetchVisibleEndOffset(
                                                params, replica.getLogHighWatermark())
                                        > reqOffset) {
                            return forceComplete();
                        }
                        continue;
                    }
                    // FIP-45: a follower fetch is also satisfied by new column-group rows or
                    // by an advanced column-group high watermark.
                    Map<String, Long> groupCursors =
                            fetchBucketStatus.fetchReqInfo.getColumnGroupFetchOffsets();
                    if (params.isFromFollower()
                            && !groupCursors.isEmpty()
                            && replica.hasColumnGroupUpdateForFollower(
                                    groupCursors,
                                    fetchBucketStatus.previousFetchLogResultForBucket
                                            .columnGroups())) {
                        return forceComplete();
                    }
                    LogOffsetSnapshot snapshot = replica.fetchOffsetSnapshot(params);
                    LogOffsetMetadata endOffset =
                            params.isolation() == FetchIsolation.LOG_END
                                    ? snapshot.logEndOffset
                                    : snapshot.highWatermark;
                    if (params.isolation() == FetchIsolation.SYNC_INDEX_WATERMARK
                            && endOffset.getMessageOffset() <= fetchOffset.getMessageOffset()) {
                        continue;
                    }

                    // Go directly to the check for Case E if the log offsets are the same. If
                    // the log segment has just rolled, then the high watermark offset will remain
                    // the same but be on the old segment, which would incorrectly be seen as an
                    // instance of Case D.
                    if (endOffset.getMessageOffset() != fetchOffset.getMessageOffset()) {
                        if (endOffset.onOlderSegment(fetchOffset)) {
                            // Case D, this can happen when the new fetch log operation is on a
                            // truncated leader.
                            LOG.debug(
                                    "Satisfying delayed fetch log since it is fetching later segments of bucket {}.",
                                    tb);
                            return forceComplete();
                        } else if (fetchOffset.onOlderSegment(endOffset)) {
                            // Case D, this can happen when the fetch operation is falling behind
                            // the current segment or the bucket has just rolled a new segment.
                            LOG.debug(
                                    "Satisfying delayed fetch log since it is fetching older segments of bucket {}.",
                                    tb);
                            return forceComplete();
                        } else if (fetchOffset.getMessageOffset() < endOffset.getMessageOffset()) {
                            // We take the bucket fetch size as upper bound when accumulating the
                            // bytes.
                            int bytesAvailable =
                                    Math.min(
                                            endOffset.positionDiff(fetchOffset),
                                            fetchBucketStatus.fetchReqInfo.getMaxBytes());
                            accumulatedSize += bytesAvailable;
                        }
                    }
                }
            } catch (NotLeaderOrFollowerException e) {
                // case A and B.
                LOG.debug(
                        "TabletServer is no longer the leader or follower of table-bucket {}, satisfy delayFetchLog immediately.",
                        tb);
                return forceComplete();
            } catch (UnknownTableOrBucketException e) {
                // case C
                LOG.debug(
                        "TabletServer os mp longer knows of table-bucket {}, satisfy delayFetchLog immediately.",
                        tb);
                return forceComplete();
            } catch (IOException e) {
                LOG.debug(
                        "There is an storage exception append for table-bucket {}, satisfy delayFetchLog immediately.",
                        tb,
                        e);
                return forceComplete();
            }
        }

        // Case F.
        if (accumulatedSize >= params.minFetchBytes()) {
            return forceComplete();
        } else {
            return false;
        }
    }

    @Override
    public void onExpiration() {
        if (params.isFromFollower()) {
            serverMetricGroup.delayedFetchFromFollowerExpireCount().inc();
        } else {
            serverMetricGroup.delayedFetchFromClientExpireCount().inc();
        }
    }

    @Override
    public String toString() {
        return "DelayedFetchLog{"
                + "params="
                + params
                + ", numBuckets="
                + fetchBucketStatusMap.size()
                + '}';
    }

    /** The status of a bucket in a delayed log fetch operation. */
    public static final class FetchBucketStatus {
        private final FetchReqInfo fetchReqInfo;
        private final LogOffsetMetadata startOffsetMetadata;
        private final FetchLogResultForBucket previousFetchLogResultForBucket;

        public FetchBucketStatus(
                FetchReqInfo fetchReqInfo,
                LogOffsetMetadata startOffsetMetadata,
                FetchLogResultForBucket previousFetchLogResultForBucket) {
            this.fetchReqInfo = fetchReqInfo;
            this.startOffsetMetadata = startOffsetMetadata;
            this.previousFetchLogResultForBucket = previousFetchLogResultForBucket;
        }

        /**
         * Whether the fetch this status was created from returned no rows for the bucket but a
         * filtered end offset beyond the fetch offset: every base batch it scanned was dropped by
         * the filter.
         */
        private boolean onlyMovesPastFilteredRows() {
            return previousFetchLogResultForBucket.hasFilteredEndOffset()
                    && previousFetchLogResultForBucket.getFilteredEndOffset()
                            > fetchReqInfo.getFetchOffset()
                    && previousFetchLogResultForBucket.recordsOrEmpty().sizeInBytes() == 0;
        }

        /**
         * Whether the fetch this status was created from returned nothing for the bucket: no rows
         * and no filtered end offset.
         */
        private boolean returnedNothing() {
            if (previousFetchLogResultForBucket.fetchFromRemote()
                    || previousFetchLogResultForBucket.hasFilteredEndOffset()
                    || previousFetchLogResultForBucket.recordsOrEmpty().sizeInBytes() > 0) {
                return false;
            }
            for (ColumnGroupFetchResult groupResult :
                    previousFetchLogResultForBucket.columnGroups().values()) {
                if (groupResult.getRecords().sizeInBytes() > 0) {
                    return false;
                }
            }
            return true;
        }

        @Override
        public String toString() {
            return "FetchBucketStatus{"
                    + "fetchData="
                    + fetchReqInfo
                    + ", startOffsetMetadata="
                    + startOffsetMetadata
                    + ", previousFetchLogResultForBucket="
                    + previousFetchLogResultForBucket
                    + '}';
        }
    }
}
