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

package org.apache.fluss.server.utils;

import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.record.BytesViewLogRecords;
import org.apache.fluss.record.FileChannelChunk;
import org.apache.fluss.record.FileLogRecords;
import org.apache.fluss.record.LogRecords;
import org.apache.fluss.record.MemoryLogRecords;
import org.apache.fluss.rpc.entity.ColumnGroupFetchResult;
import org.apache.fluss.rpc.entity.FetchLogResultForBucket;
import org.apache.fluss.rpc.entity.ProduceLogColumnsResultForBucket;
import org.apache.fluss.rpc.messages.PbColumnGroupFetch;
import org.apache.fluss.rpc.messages.PbColumnGroupHeld;
import org.apache.fluss.rpc.messages.PbColumnGroupRecords;
import org.apache.fluss.rpc.messages.PbFetchLogReqForBucket;
import org.apache.fluss.rpc.messages.PbFetchLogRespForBucket;
import org.apache.fluss.rpc.messages.PbProduceLogColumnsReqForBucket;
import org.apache.fluss.rpc.messages.PbProduceLogColumnsRespForBucket;
import org.apache.fluss.rpc.messages.ProduceLogColumnsRequest;
import org.apache.fluss.rpc.messages.ProduceLogColumnsResponse;
import org.apache.fluss.server.entity.ColumnGroupWriteData;
import org.apache.fluss.server.entity.FetchReqInfo;

import javax.annotation.Nullable;

import java.nio.ByteBuffer;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.apache.fluss.rpc.util.CommonRpcMessageUtils.toByteBuffer;

/**
 * Conversions between the column-group parts of the RPC messages and the server entities (FIP-45).
 * Kept apart from {@link ServerRpcMessageUtils}, which is at the file length limit.
 */
public final class ColumnGroupRpcMessageUtils {

    private ColumnGroupRpcMessageUtils() {}

    /** Decodes a produce-log-columns request into per-bucket column-group rows (FIP-45). */
    public static Map<TableBucket, ColumnGroupWriteData> getProduceLogColumnsData(
            ProduceLogColumnsRequest request) {
        long tableId = request.getTableId();
        Map<TableBucket, ColumnGroupWriteData> data = new HashMap<>();
        for (PbProduceLogColumnsReqForBucket bucketReq : request.getBucketsReqsList()) {
            ByteBuffer recordBuffer = toByteBuffer(bucketReq.getRecordsSlice());
            MemoryLogRecords logRecords = MemoryLogRecords.pointToByteBuffer(recordBuffer);
            TableBucket tb =
                    new TableBucket(
                            tableId,
                            bucketReq.hasPartitionId() ? bucketReq.getPartitionId() : null,
                            bucketReq.getBucketId());
            data.put(tb, new ColumnGroupWriteData(bucketReq.getFirstSourceOffset(), logRecords));
        }
        return data;
    }

    /** Encodes the per-bucket results of a produce-log-columns request. */
    public static ProduceLogColumnsResponse makeProduceLogColumnsResponse(
            Collection<ProduceLogColumnsResultForBucket> results) {
        ProduceLogColumnsResponse response = new ProduceLogColumnsResponse();
        for (ProduceLogColumnsResultForBucket result : results) {
            PbProduceLogColumnsRespForBucket bucketResp =
                    response.addBucketsResp().setBucketId(result.getBucketId());
            TableBucket tableBucket = result.getTableBucket();
            if (tableBucket.getPartitionId() != null) {
                bucketResp.setPartitionId(tableBucket.getPartitionId());
            }
            if (result.failed()) {
                bucketResp.setError(result.getErrorCode(), result.getErrorMessage());
                if (result.getExpectedSourceOffset() >= 0) {
                    bucketResp.setExpectedSourceOffset(result.getExpectedSourceOffset());
                }
            } else {
                bucketResp
                        .setLogEndOffset(result.getLogEndOffset())
                        .setHighWatermark(result.getHighWatermark());
            }
        }
        return response;
    }

    /**
     * The fetch data of one bucket of a fetch request. A follower's cursors and a reader's held
     * rows are different fields and each is only read from its kind of sender; the other one is
     * ignored if it is present (also when both are), so that a reader's hint can never be taken for
     * a follower's log end offset.
     */
    public static FetchReqInfo toFetchReqInfo(
            long tableId,
            PbFetchLogReqForBucket bucketReq,
            @Nullable int[] projectionFields,
            Map<Integer, List<String>> variantFields,
            boolean fromFollower) {
        return new FetchReqInfo(
                tableId,
                bucketReq.getFetchOffset(),
                bucketReq.getMaxFetchBytes(),
                projectionFields,
                variantFields,
                followerCursors(bucketReq, fromFollower),
                !fromFollower && bucketReq.hasBaseHeldEndOffset()
                        ? bucketReq.getBaseHeldEndOffset()
                        : -1L,
                readerHeldEndOffsets(bucketReq, fromFollower));
    }

    /**
     * The log end offset per column group a follower advertises in its fetch; empty for a client
     * fetch, whatever the request carries.
     */
    public static Map<String, Long> followerCursors(
            PbFetchLogReqForBucket bucketReq, boolean fromFollower) {
        if (!fromFollower || bucketReq.getColumnGroupFetchesCount() == 0) {
            return Collections.emptyMap();
        }
        Map<String, Long> cursors = new HashMap<>();
        for (PbColumnGroupFetch groupFetch : bucketReq.getColumnGroupFetchesList()) {
            cursors.put(groupFetch.getGroupName(), groupFetch.getFetchOffset());
        }
        return cursors;
    }

    /**
     * Per column group a reader holds rows of, the end of those rows; empty for a follower fetch,
     * whatever the request carries.
     */
    public static Map<String, Long> readerHeldEndOffsets(
            PbFetchLogReqForBucket bucketReq, boolean fromFollower) {
        if (fromFollower || bucketReq.getColumnGroupsHeldsCount() == 0) {
            return Collections.emptyMap();
        }
        Map<String, Long> heldEndOffsets = new HashMap<>();
        for (PbColumnGroupHeld held : bucketReq.getColumnGroupsHeldsList()) {
            heldEndOffsets.put(held.getGroupName(), held.getHeldEndOffset());
        }
        return heldEndOffsets;
    }

    /** Adds the column-group records of a successful bucket result to its response. */
    public static void addColumnGroups(
            PbFetchLogRespForBucket bucketResp, FetchLogResultForBucket bucketResult) {
        for (ColumnGroupFetchResult groupResult : bucketResult.columnGroups().values()) {
            PbColumnGroupRecords pbGroup =
                    bucketResp
                            .addColumnGroup()
                            .setGroupName(groupResult.getGroupName())
                            .setHighWatermark(groupResult.getHighWatermark());
            if (groupResult.getLogStartOffset() >= 0) {
                pbGroup.setLogStartOffset(groupResult.getLogStartOffset());
            }
            if (groupResult.getLogEndOffset() >= 0) {
                pbGroup.setLogEndOffset(groupResult.getLogEndOffset());
            }
            setRecords(pbGroup, groupResult.getRecords());
        }
    }

    private static void setRecords(PbColumnGroupRecords pbGroup, LogRecords records) {
        if (records instanceof FileLogRecords) {
            FileChannelChunk chunk = ((FileLogRecords) records).toChunk();
            pbGroup.setRecords(chunk.getFileChannel(), chunk.getPosition(), chunk.getSize());
        } else if (records instanceof BytesViewLogRecords) {
            pbGroup.setRecordsBytesView(((BytesViewLogRecords) records).getBytesView());
        } else if (records instanceof MemoryLogRecords) {
            if (records == MemoryLogRecords.EMPTY) {
                pbGroup.setRecords(new byte[0]);
            } else {
                MemoryLogRecords logRecords = (MemoryLogRecords) records;
                pbGroup.setRecords(
                        logRecords.getMemorySegment(),
                        logRecords.getPosition(),
                        logRecords.sizeInBytes());
            }
        } else {
            throw new UnsupportedOperationException(
                    "Not supported log records type: " + records.getClass().getName());
        }
    }
}
