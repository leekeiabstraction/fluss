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

package org.apache.fluss.server.replica;

import org.apache.fluss.exception.ColumnGroupSourceOffsetTruncatedException;
import org.apache.fluss.exception.InvalidColumnGroupOffsetException;
import org.apache.fluss.exception.LogStorageException;
import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.record.MemoryLogRecords;
import org.apache.fluss.rpc.entity.ColumnGroupFetchResult;
import org.apache.fluss.rpc.entity.FetchLogResultForBucket;
import org.apache.fluss.rpc.entity.ProduceLogColumnsResultForBucket;
import org.apache.fluss.rpc.protocol.ApiError;
import org.apache.fluss.server.entity.ColumnGroupWriteData;
import org.apache.fluss.server.entity.FetchReqInfo;
import org.apache.fluss.server.log.ColumnGroupFetchPlan;
import org.apache.fluss.server.log.ColumnGroupLog;
import org.apache.fluss.server.log.ColumnGroupReads;
import org.apache.fluss.server.log.FetchParams;
import org.apache.fluss.server.log.LogTablet;
import org.apache.fluss.server.log.checkpoint.ColumnGroupOffsetCheckpointFile;
import org.apache.fluss.server.replica.delay.DelayedWrite;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.File;
import java.io.IOException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.function.Predicate;

/**
 * The column-group (FIP-45) parts of {@link ReplicaManager}: the checkpoint of the column-group
 * high watermarks, the per-bucket part of a column append, and what a fetch that touches column
 * groups needs around the base read. Kept apart from {@link ReplicaManager}, which is at the file
 * length limit.
 */
public final class ColumnGroupReplicaSupport {
    private static final Logger LOG = LoggerFactory.getLogger(ColumnGroupReplicaSupport.class);

    /** Checkpoint of the column-group high watermarks, one file per data directory. */
    public static final String COLUMN_GROUP_HIGH_WATERMARK_CHECKPOINT_FILE_NAME =
            "column-group-high-watermark-checkpoint";

    private final Map<File, ColumnGroupOffsetCheckpointFile> highWatermarkCheckpoints =
            new HashMap<>();

    ColumnGroupReplicaSupport(List<File> dataDirs) throws IOException {
        for (File dataDir : dataDirs) {
            highWatermarkCheckpoints.put(
                    dataDir,
                    new ColumnGroupOffsetCheckpointFile(
                            new File(dataDir, COLUMN_GROUP_HIGH_WATERMARK_CHECKPOINT_FILE_NAME)));
        }
    }

    // ------------------------------------------------------------------------------------------
    //  High watermarks
    // ------------------------------------------------------------------------------------------

    /**
     * Seeds the column-group high watermarks of a new replica from their checkpoint, like the base
     * high watermark; never from the local column-group log end offsets.
     */
    void seedHighWatermarks(Replica replica, File dataDir) {
        if (!replica.getLogTablet().getColumnGroupLogs().isEmpty()) {
            replica.seedColumnGroupHighWatermarks(
                    highWatermarkCheckpoints.get(dataDir).fetch(replica.getTableBucket()));
        }
    }

    /**
     * Checkpoints the column-group high watermarks of the given replicas. Every data directory is
     * visited so that a dropped column group does not leave a stale entry behind; the file itself
     * skips the write when it has nothing to write and nothing to clear. A failure is logged and
     * never thrown: it must not be in the way of the base checkpoint.
     */
    void checkpointHighWatermarks(List<Replica> onlineReplicas) {
        Map<File, Map<TableBucket, Map<String, Long>>> highWatermarksByDir = new HashMap<>();
        for (Replica replica : onlineReplicas) {
            LogTablet logTablet = replica.getLogTablet();
            Map<String, ColumnGroupLog> columnGroupLogs = logTablet.getColumnGroupLogs();
            if (!columnGroupLogs.isEmpty()) {
                Map<String, Long> groupHighWatermarks = new HashMap<>();
                for (ColumnGroupLog columnGroupLog : columnGroupLogs.values()) {
                    groupHighWatermarks.put(
                            columnGroupLog.getGroupName(), columnGroupLog.highWatermark());
                }
                highWatermarksByDir
                        .computeIfAbsent(logTablet.getDataDir(), ignored -> new HashMap<>())
                        .put(logTablet.getTableBucket(), groupHighWatermarks);
            }
        }
        for (Map.Entry<File, ColumnGroupOffsetCheckpointFile> entry :
                highWatermarkCheckpoints.entrySet()) {
            Map<TableBucket, Map<String, Long>> groupHighWatermarks =
                    highWatermarksByDir.get(entry.getKey());
            try {
                entry.getValue()
                        .write(
                                groupHighWatermarks == null
                                        ? Collections.emptyMap()
                                        : groupHighWatermarks);
            } catch (Exception e) {
                LOG.error(
                        "Error while writing the column group high watermark file of {}",
                        entry.getKey(),
                        e);
            }
        }
    }

    /**
     * Cuts each column-group log of a replica that becomes a follower back to its own high
     * watermark. The base truncation alone only cuts group rows past the base log end, which would
     * leave an uncommitted group tail that can diverge from the new leader's rows.
     */
    static void truncateToHighWatermark(Replica replica) {
        try {
            replica.getLogTablet().truncateColumnGroupsToHighWatermark();
        } catch (IOException e) {
            throw new LogStorageException(
                    "Error while truncating column groups of " + replica.getTableBucket(), e);
        }
    }

    // ------------------------------------------------------------------------------------------
    //  Column appends
    // ------------------------------------------------------------------------------------------

    /**
     * Appends the rows of one column group to the leader replicas of the given buckets and returns
     * the result per bucket.
     *
     * <p>With {@code acks=all} (-1) the caller holds the response, through the same delayed-write
     * machinery as a base log append, until the column group's high watermark (the committed
     * enrichment watermark) has passed the last row of the request, or the request times out. With
     * {@code acks=1} the response is sent after the local append.
     *
     * @param replicaOf looks up the replica of a bucket, or throws
     * @param onAppended called for a bucket after its rows were appended: new column-group rows
     *     wake the follower fetches parked on the bucket
     * @param isUnexpected whether a failure is worth an error log
     */
    static Map<TableBucket, ProduceLogColumnsResultForBucket> appendToLeaders(
            String columnGroup,
            Map<TableBucket, ColumnGroupWriteData> entriesPerBucket,
            int requiredAcks,
            Function<TableBucket, Replica> replicaOf,
            Consumer<TableBucket> onAppended,
            Predicate<Exception> isUnexpected) {
        Map<TableBucket, ProduceLogColumnsResultForBucket> results = new HashMap<>();
        for (Map.Entry<TableBucket, ColumnGroupWriteData> entry : entriesPerBucket.entrySet()) {
            TableBucket tb = entry.getKey();
            ColumnGroupWriteData writeData = entry.getValue();
            try {
                Replica replica = replicaOf.apply(tb);
                results.put(
                        tb,
                        replica.appendColumnsAsLeader(
                                columnGroup,
                                writeData.getRecords(),
                                writeData.getFirstSourceOffset(),
                                requiredAcks));
                onAppended.accept(tb);
            } catch (InvalidColumnGroupOffsetException e) {
                results.put(
                        tb,
                        new ProduceLogColumnsResultForBucket(
                                tb, ApiError.fromThrowable(e), e.getExpectedSourceOffset()));
            } catch (ColumnGroupSourceOffsetTruncatedException e) {
                results.put(
                        tb,
                        new ProduceLogColumnsResultForBucket(
                                tb, ApiError.fromThrowable(e), e.getExpectedSourceOffset()));
            } catch (Exception e) {
                if (isUnexpected.test(e)) {
                    LOG.error(
                            "Error appending column group '{}' on replica {}", columnGroup, tb, e);
                }
                results.put(
                        tb, new ProduceLogColumnsResultForBucket(tb, ApiError.fromThrowable(e)));
            }
        }
        return results;
    }

    /** What a delayed column append waits for per bucket: the end of the rows it appended. */
    static Map<TableBucket, DelayedWrite.DelayedBucketStatus<ProduceLogColumnsResultForBucket>>
            pendingAcks(Map<TableBucket, ProduceLogColumnsResultForBucket> results) {
        Map<TableBucket, DelayedWrite.DelayedBucketStatus<ProduceLogColumnsResultForBucket>>
                bucketStatusMap = new HashMap<>();
        results.forEach(
                (tb, result) ->
                        bucketStatusMap.put(
                                tb,
                                new DelayedWrite.DelayedBucketStatus<>(
                                        result.getWriteLogEndOffset(), result)));
        return bucketStatusMap;
    }

    /** Refreshes the group high watermark reported by the successful results of a delayed write. */
    static List<ProduceLogColumnsResultForBucket> withCurrentHighWatermarks(
            String columnGroup,
            List<ProduceLogColumnsResultForBucket> results,
            Function<TableBucket, Replica> replicaOf) {
        List<ProduceLogColumnsResultForBucket> refreshed = new ArrayList<>(results.size());
        for (ProduceLogColumnsResultForBucket result : results) {
            ProduceLogColumnsResultForBucket current = result;
            if (result.succeeded()) {
                try {
                    current =
                            result.withHighWatermark(
                                    replicaOf
                                            .apply(result.getTableBucket())
                                            .getLogTablet()
                                            .getColumnGroupHighWatermark(columnGroup));
                } catch (Exception e) {
                    // the replica moved away meanwhile: keep the value known at append time
                }
            }
            refreshed.add(current);
        }
        return refreshed;
    }

    // ------------------------------------------------------------------------------------------
    //  Fetches
    // ------------------------------------------------------------------------------------------

    /**
     * The Variant field hints to read the base log of a fetch with. They are keyed by the position
     * of a column in the table row, which for a table with column groups is not its position in the
     * base row the log is read as: there the hints, which are optional, are left out.
     */
    static Map<Integer, List<String>> variantFields(
            ColumnGroupFetchPlan plan, FetchReqInfo fetchReqInfo) {
        return plan.hasColumnGroups() ? Collections.emptyMap() : fetchReqInfo.getVariantFields();
    }

    /**
     * Hands the column-group side of a bucket's fetch to the read: the touched groups, and the
     * cursors of the sender, each only from its kind of sender.
     */
    static void setCurrentFetch(
            FetchParams fetchParams,
            FetchReqInfo fetchReqInfo,
            ColumnGroupFetchPlan plan,
            boolean isFromFollower) {
        fetchParams.setCurrentColumnGroups(plan.touchedGroups());
        fetchReqInfo.setTouchedColumnGroups(plan.touchedGroups());
        fetchParams.setCurrentBaseHeldEndOffset(
                isFromFollower ? -1L : fetchReqInfo.getBaseHeldEndOffset());
        fetchParams.setCurrentColumnGroupHeldEndOffsets(
                isFromFollower
                        ? Collections.emptyMap()
                        : fetchReqInfo.getColumnGroupHeldEndOffsets());
        fetchParams.setCurrentColumnGroupFetchOffsets(
                isFromFollower
                        ? fetchReqInfo.getColumnGroupFetchOffsets()
                        : Collections.emptyMap());
    }

    /** The bytes of the column-group records that go out with a bucket's base records. */
    static long sizeInBytes(Map<String, ColumnGroupFetchResult> columnGroups) {
        long bytes = 0;
        for (ColumnGroupFetchResult group : columnGroups.values()) {
            bytes += group.getRecords().sizeInBytes();
        }
        return bytes;
    }

    /**
     * FIP-45, mixed sourcing: a client fetch that touches column groups and whose base range is in
     * remote storage. The base rows are read by the client from the remote segment, the rows of the
     * touched groups (which are only held locally) ride inline in the response, for the offsets
     * from {@code fetchOffset} up to the smallest committed enrichment watermark and within the
     * fetch size. The client stitches them and stops where the inline group rows end. At or beyond
     * the watermark the fetch is gated: an empty response, no remote segment.
     */
    static FetchLogResultForBucket withColumnGroupsForRemoteFetch(
            Replica replica,
            FetchParams fetchParams,
            long fetchOffset,
            FetchLogResultForBucket remoteResult)
            throws IOException {
        List<String> touchedGroups = fetchParams.currentColumnGroups();
        if (touchedGroups.isEmpty() || fetchParams.isFromFollower()) {
            return remoteResult;
        }
        LogTablet logTablet = replica.getLogTablet();
        // one common offset range for the touched groups, like for a local base read
        Map<String, ColumnGroupFetchResult> groupResults =
                ColumnGroupReads.readForRemoteBase(
                        logTablet, touchedGroups, fetchOffset, fetchParams.maxFetchBytes());
        boolean gated = false;
        for (ColumnGroupFetchResult groupResult : groupResults.values()) {
            gated |= groupResult.getRecords().sizeInBytes() == 0;
        }
        FetchLogResultForBucket result =
                gated
                        ? FetchLogResultForBucket.records(
                                replica.getTableBucket(),
                                MemoryLogRecords.EMPTY,
                                remoteResult.getHighWatermark(),
                                -1L,
                                -1L)
                        : remoteResult;
        return result.withColumnGroups(groupResults);
    }
}
