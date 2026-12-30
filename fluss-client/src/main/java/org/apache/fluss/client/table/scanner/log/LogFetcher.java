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
import org.apache.fluss.annotation.VisibleForTesting;
import org.apache.fluss.client.metadata.MetadataUpdater;
import org.apache.fluss.client.metrics.ScannerMetricGroup;
import org.apache.fluss.client.table.scanner.RemoteFileDownloader;
import org.apache.fluss.cluster.BucketLocation;
import org.apache.fluss.config.ConfigOptions;
import org.apache.fluss.config.Configuration;
import org.apache.fluss.exception.ApiException;
import org.apache.fluss.exception.InvalidBucketRoutingException;
import org.apache.fluss.exception.InvalidMetadataException;
import org.apache.fluss.exception.LeaderNotAvailableException;
import org.apache.fluss.exception.PartitionNotExistException;
import org.apache.fluss.exception.UnsupportedVersionException;
import org.apache.fluss.fs.FsPath;
import org.apache.fluss.metadata.LogFormat;
import org.apache.fluss.metadata.PhysicalTablePath;
import org.apache.fluss.metadata.SchemaGetter;
import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.metadata.TableInfo;
import org.apache.fluss.metadata.TableOrPartition;
import org.apache.fluss.metadata.TablePartition;
import org.apache.fluss.metadata.TablePath;
import org.apache.fluss.predicate.Predicate;
import org.apache.fluss.record.LogRecord;
import org.apache.fluss.record.LogRecordBatch;
import org.apache.fluss.record.LogRecordReadContext;
import org.apache.fluss.record.LogRecords;
import org.apache.fluss.record.MemoryLogRecords;
import org.apache.fluss.remote.RemoteLogFetchInfo;
import org.apache.fluss.remote.RemoteLogSegment;
import org.apache.fluss.rpc.entity.ColumnGroupFetchResult;
import org.apache.fluss.rpc.entity.FetchLogResultForBucket;
import org.apache.fluss.rpc.gateway.TabletServerGateway;
import org.apache.fluss.rpc.messages.FetchLogRequest;
import org.apache.fluss.rpc.messages.FetchLogResponse;
import org.apache.fluss.rpc.messages.PbFetchLogReqForBucket;
import org.apache.fluss.rpc.messages.PbFetchLogReqForTable;
import org.apache.fluss.rpc.messages.PbFetchLogRespForBucket;
import org.apache.fluss.rpc.messages.PbFetchLogRespForTable;
import org.apache.fluss.rpc.protocol.ApiError;
import org.apache.fluss.rpc.protocol.Errors;
import org.apache.fluss.rpc.protocol.FetchLogReadPreference;
import org.apache.fluss.rpc.protocol.ReadMode;
import org.apache.fluss.rpc.util.PredicateMessageUtils;
import org.apache.fluss.shaded.arrow.org.apache.arrow.memory.ChunkedAllocationManager;
import org.apache.fluss.shaded.netty4.io.netty.buffer.ByteBuf;
import org.apache.fluss.utils.ExceptionUtils;
import org.apache.fluss.utils.IOUtils;
import org.apache.fluss.utils.Projection;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.annotation.Nullable;
import javax.annotation.concurrent.GuardedBy;

import java.io.Closeable;
import java.io.IOException;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.BiPredicate;
import java.util.function.Supplier;

import static org.apache.fluss.rpc.util.CommonRpcMessageUtils.getFetchLogResultForBucket;
import static org.apache.fluss.utils.Preconditions.checkArgument;
import static org.apache.fluss.utils.Preconditions.checkNotNull;

/* This file is based on source code of Apache Kafka Project (https://kafka.apache.org/), licensed by the Apache
 * Software Foundation (ASF) under the Apache License, Version 2.0. See the NOTICE file distributed with this work for
 * additional information regarding copyright ownership. */

/** fetcher to fetch log. */
@Internal
public class LogFetcher implements Closeable {
    private static final Logger LOG = LoggerFactory.getLogger(LogFetcher.class);

    /** Per-table read contexts keyed by tableId. */
    @GuardedBy("this")
    private final Map<Long, TableReadContext> tableReadContexts;

    private final ChunkedAllocationManager.ChunkedFactory chunkedFactory;
    private final int maxFetchBytes;
    private final int maxBucketFetchBytes;
    private final int minFetchBytes;
    private final int maxFetchWaitMs;
    private final boolean isCheckCrcs;
    private final LogScannerStatus logScannerStatus;
    private final LogFetchBuffer logFetchBuffer;
    // FIP-45: rows received for projections touching column groups, from the batch headers
    private final AtomicLong baseRowsReceived = new AtomicLong();
    private final AtomicLong columnGroupRowsReceived = new AtomicLong();
    private final AtomicLong columnGroupBucketResponses = new AtomicLong();
    private final OffsetFetcher offsetFetcher;
    private final LogFetchCollector logFetchCollector;
    private final ArrowLogFetchCollector arrowLogFetchCollector;
    private final RemoteLogDownloader remoteLogDownloader;
    private final FetchLogReadPreference readPreference;
    private final ReadMode readMode;

    @GuardedBy("this")
    private final Set<Integer> nodesWithPendingFetchRequests;

    @GuardedBy("this")
    private boolean isClosed = false;

    private final MetadataUpdater metadataUpdater;
    private final ScannerMetricGroup scannerMetricGroup;
    private final LogRecordReadContext.SchemaResolution schemaResolution;

    /** Create a multi-table LogFetcher without an initial table. */
    public LogFetcher(
            String scannerName,
            LogScannerStatus logScannerStatus,
            Configuration conf,
            MetadataUpdater metadataUpdater,
            ScannerMetricGroup scannerMetricGroup,
            RemoteFileDownloader remoteFileDownloader,
            LogRecordReadContext.SchemaResolution schemaResolution) {
        this(
                scannerName,
                logScannerStatus,
                conf,
                metadataUpdater,
                scannerMetricGroup,
                remoteFileDownloader,
                schemaResolution,
                ReadMode.HIGH_WATERMARK);
    }

    LogFetcher(
            String scannerName,
            LogScannerStatus logScannerStatus,
            Configuration conf,
            MetadataUpdater metadataUpdater,
            ScannerMetricGroup scannerMetricGroup,
            RemoteFileDownloader remoteFileDownloader,
            LogRecordReadContext.SchemaResolution schemaResolution,
            ReadMode readMode) {
        this.readMode = checkNotNull(readMode);
        this.tableReadContexts = new HashMap<>();
        this.chunkedFactory =
                new ChunkedAllocationManager.ChunkedFactory(
                        conf.get(ConfigOptions.CLIENT_ARROW_USE_DIRECT_MEMORY));
        this.logScannerStatus = logScannerStatus;
        this.maxFetchBytes =
                (int) conf.get(ConfigOptions.CLIENT_SCANNER_LOG_FETCH_MAX_BYTES).getBytes();
        this.maxBucketFetchBytes =
                (int)
                        conf.get(ConfigOptions.CLIENT_SCANNER_LOG_FETCH_MAX_BYTES_FOR_BUCKET)
                                .getBytes();
        this.minFetchBytes =
                (int) conf.get(ConfigOptions.CLIENT_SCANNER_LOG_FETCH_MIN_BYTES).getBytes();
        this.maxFetchWaitMs =
                (int) conf.get(ConfigOptions.CLIENT_SCANNER_LOG_FETCH_WAIT_MAX_TIME).toMillis();

        this.isCheckCrcs = conf.getBoolean(ConfigOptions.CLIENT_SCANNER_LOG_CHECK_CRC);
        this.logFetchBuffer = new LogFetchBuffer();
        this.offsetFetcher =
                new OffsetFetcher(
                        logScannerStatus,
                        metadataUpdater,
                        this::checkAndUpdateMetadata,
                        logFetchBuffer);
        this.nodesWithPendingFetchRequests = new HashSet<>();
        this.metadataUpdater = metadataUpdater;
        this.logFetchCollector = new LogFetchCollector(logScannerStatus, conf, metadataUpdater);
        this.arrowLogFetchCollector =
                new ArrowLogFetchCollector(logScannerStatus, conf, metadataUpdater);
        this.scannerMetricGroup = scannerMetricGroup;
        this.readPreference = conf.get(ConfigOptions.CLIENT_SCANNER_LOG_READ_PREFERENCE);
        this.remoteLogDownloader =
                new RemoteLogDownloader(
                        scannerName, conf, remoteFileDownloader, scannerMetricGroup);
        remoteLogDownloader.start();
        this.schemaResolution = schemaResolution;
    }

    /**
     * Register a new table for multi-table fetching. If the table is already registered, this is a
     * no-op.
     *
     * <p>The fetcher monitor protects registration against asynchronous fetch response callbacks.
     */
    public synchronized void registerTable(TableScanSpec spec, SchemaGetter schemaGetter) {
        TableInfo tableInfo = spec.getTableInfo();
        long tableId = tableInfo.getTableId();
        if (!tableReadContexts.containsKey(tableId)) {
            TableReadContext tableReadContext =
                    new TableReadContext(
                            tableInfo,
                            schemaResolution,
                            spec.getProjection(),
                            spec.getFilter(),
                            spec.getVariantFields(),
                            schemaGetter,
                            chunkedFactory);
            tableReadContexts.put(tableId, tableReadContext);
        }
    }

    synchronized void unregisterTable(long tableId) {
        TableReadContext tableReadContext = tableReadContexts.remove(tableId);
        if (tableReadContext == null) {
            return;
        }
        Set<TableBucket> retainedBuckets =
                new HashSet<>(logScannerStatus.fetchableBuckets(ignored -> true));
        logFetchBuffer.retainAll(retainedBuckets);
        logScannerStatus.dropRetainedRows(tb -> tb.getTableId() == tableId);
        tableReadContext.close();
    }

    /**
     * Return whether we have any completed fetches that are fetch-able. This method is thread-safe.
     *
     * @return true if there are completed fetches that can be returned, false otherwise
     */
    public boolean hasAvailableFetches() {
        return !logFetchBuffer.isEmpty();
    }

    public ScanRecords collectFetch() {
        return logFetchCollector.collectFetch(logFetchBuffer);
    }

    void setRecordFilter(@Nullable BiPredicate<TableBucket, LogRecord> recordFilter) {
        logFetchCollector.setRecordFilter(recordFilter);
    }

    public ArrowScanRecords collectArrowFetch() {
        return arrowLogFetchCollector.collectFetch(logFetchBuffer);
    }

    /**
     * Set up a fetch request for any node that we have assigned buckets for which doesn't already
     * have an in-flight fetch or pending fetch data.
     */
    public void sendFetches() {
        checkAndUpdateMetadata(fetchableBuckets());
        synchronized (this) {
            // Recompute after metadata update because response callbacks can populate the buffer.
            // Don't perform heavy I/O operations or synchronous waits here.
            Map<Integer, FetchLogRequest> fetchRequestMap =
                    prepareFetchLogRequests(fetchableBuckets());
            fetchRequestMap.forEach(
                    (nodeId, fetchLogRequest) -> {
                        LOG.debug("Adding pending request for node id {}", nodeId);
                        nodesWithPendingFetchRequests.add(nodeId);
                        sendFetchRequest(nodeId, fetchLogRequest);
                    });
        }
    }

    /**
     * @param deadlineNanos the deadline time to wait until
     * @return false if the waiting time detectably elapsed before return from the method, else true
     */
    public boolean awaitNotEmpty(long deadlineNanos) {
        try {
            return logFetchBuffer.awaitNotEmpty(deadlineNanos);
        } catch (InterruptedException e) {
            LOG.trace("Interrupted during fetching", e);
            // true for interrupted
            return true;
        }
    }

    public void wakeup() {
        logFetchBuffer.wakeup();
    }

    void resetPositionsIfNeeded() {
        offsetFetcher.resetPositionsIfNeeded();
    }

    private void checkAndUpdateMetadata(Collection<TableBucket> tableBuckets) {
        // Group buckets (without a leader) by tableId to support multi-table fetching.
        Map<Long, List<TableBucket>> bucketsByTable = new HashMap<>();
        for (TableBucket tb : tableBuckets) {
            if (getTableBucketLeader(tb) != null) {
                continue;
            }
            bucketsByTable.computeIfAbsent(tb.getTableId(), k -> new ArrayList<>()).add(tb);
        }

        for (Map.Entry<Long, List<TableBucket>> entry : bucketsByTable.entrySet()) {
            long tableId = entry.getKey();
            List<TableBucket> buckets = entry.getValue();
            TableReadContext tableReadContext;
            synchronized (this) {
                tableReadContext = tableReadContexts.get(tableId);
            }
            checkNotNull(tableReadContext, "Table read context for table id " + tableId);
            boolean isPartitioned = tableReadContext.isPartitioned;
            TablePath tablePath = tableReadContext.tablePath;
            try {
                if (isPartitioned) {
                    List<Long> partitionIds = new ArrayList<>();
                    for (TableBucket tb : buckets) {
                        partitionIds.add(tb.getPartitionId());
                    }
                    if (!partitionIds.isEmpty()) {
                        metadataUpdater.updateMetadata(
                                Collections.singleton(tablePath), null, partitionIds);
                    }
                } else {
                    metadataUpdater.updateTableOrPartitionMetadata(tablePath, null);
                }
            } catch (Exception e) {
                if (e instanceof PartitionNotExistException) {
                    LOG.warn(
                            "Receive PartitionNotExistException when update metadata, ignore it",
                            e);
                } else {
                    throw e;
                }
            }
        }
    }

    @VisibleForTesting
    synchronized void sendFetchRequest(int destination, FetchLogRequest fetchLogRequest) {
        FetchRequestContext fetchRequestContext = createFetchRequestContext(fetchLogRequest);
        // TODO cache the tablet server gateway.
        TabletServerGateway gateway = metadataUpdater.newTabletServerClientForNode(destination);
        if (gateway == null) {
            handleFetchLogException(
                    destination,
                    fetchRequestContext,
                    new LeaderNotAvailableException(
                            "Server " + destination + " is not found in metadata cache."));
        } else {
            final long requestStartTime = System.currentTimeMillis();
            scannerMetricGroup.fetchRequestCount().inc();

            try {
                gateway.fetchLog(fetchLogRequest)
                        .whenComplete(
                                (fetchLogResponse, e) -> {
                                    if (e != null) {
                                        handleFetchLogException(
                                                destination, fetchRequestContext, e);
                                    } else {
                                        handleFetchLogResponse(
                                                destination,
                                                requestStartTime,
                                                fetchLogResponse,
                                                fetchRequestContext);
                                    }
                                });
            } catch (Throwable t) {
                handleFetchLogException(destination, fetchRequestContext, t);
            }
        }
    }

    private FetchRequestContext createFetchRequestContext(FetchLogRequest fetchLogRequest) {
        Map<Long, TableReadContext> requestedTableContexts = new HashMap<>();
        Set<Long> tableIdsInFetchRequest = new HashSet<>();
        Set<TablePartition> tablePartitionsInFetchRequest = new HashSet<>();
        Map<TableBucket, RetainedRows> retainedRows = new HashMap<>();
        for (PbFetchLogReqForTable fetchTableRequest : fetchLogRequest.getTablesReqsList()) {
            long tableId = fetchTableRequest.getTableId();
            for (PbFetchLogReqForBucket bucketReq : fetchTableRequest.getBucketsReqsList()) {
                if (bucketReq.hasBaseHeldEndOffset() || bucketReq.getColumnGroupsHeldsCount() > 0) {
                    TableBucket tb =
                            new TableBucket(
                                    tableId,
                                    bucketReq.hasPartitionId() ? bucketReq.getPartitionId() : null,
                                    bucketReq.getBucketId());
                    RetainedRows retained = logScannerStatus.retainedRows(tb);
                    if (retained != null) {
                        retainedRows.put(tb, retained);
                    }
                }
            }
            TableReadContext tableReadContext = tableReadContexts.get(tableId);
            if (tableReadContext == null) {
                LOG.warn(
                        "Skip fetch log request for table id {} because its read context is not "
                                + "registered. The table may have already been unregistered.",
                        tableId);
                continue;
            }
            requestedTableContexts.put(tableId, tableReadContext);
            if (!tableReadContext.isPartitioned) {
                tableIdsInFetchRequest.add(tableId);
            } else {
                for (PbFetchLogReqForBucket fetchLogReqForBucket :
                        fetchTableRequest.getBucketsReqsList()) {
                    tablePartitionsInFetchRequest.add(
                            new TablePartition(tableId, fetchLogReqForBucket.getPartitionId()));
                }
            }
        }
        return new FetchRequestContext(
                logScannerStatus.assignmentVersion(),
                requestedTableContexts,
                retainedRows,
                new TableOrPartitions(
                        tableIdsInFetchRequest.isEmpty() ? null : tableIdsInFetchRequest,
                        tablePartitionsInFetchRequest.isEmpty()
                                ? null
                                : tablePartitionsInFetchRequest));
    }

    /** A helper class to hold table ids or table partitions. */
    @VisibleForTesting
    static class TableOrPartitions {
        private final @Nullable Set<Long> tableIds;
        private final @Nullable Set<TablePartition> tablePartitions;

        TableOrPartitions(
                @Nullable Set<Long> tableIds, @Nullable Set<TablePartition> tablePartitions) {
            this.tableIds = tableIds;
            this.tablePartitions = tablePartitions;
        }
    }

    @VisibleForTesting
    void invalidTableOrPartitions(TableOrPartitions tableOrPartitions) {
        Set<PhysicalTablePath> physicalTablePaths =
                metadataUpdater.getPhysicalTablePathByIds(
                        tableOrPartitions.tableIds, tableOrPartitions.tablePartitions);
        metadataUpdater.invalidPhysicalTableBucketMeta(physicalTablePaths);
    }

    private synchronized void handleFetchLogException(
            int destination, FetchRequestContext fetchRequestContext, Throwable e) {
        try {
            if (isClosed) {
                return;
            }

            Throwable failure = ExceptionUtils.stripCompletionException(e);
            if (failure instanceof UnsupportedVersionException
                    && readMode != ReadMode.HIGH_WATERMARK) {
                logFetchBuffer.recordException(failure);
                return;
            }
            LOG.error("Failed to fetch log from node {}", destination, e);
            // FIP-45: base rows held for the failed fetch are dropped, the next fetch of those
            // buckets starts from scratch
            fetchRequestContext.retainedRows.forEach(logScannerStatus::dropRetainedRows);
            // if is invalid metadata exception, we need to clear table bucket meta
            // to enable another round of log fetch to request new medata
            if (e instanceof InvalidMetadataException) {
                LOG.warn(
                        "Invalid metadata error in fetch log request. "
                                + "Going to request metadata update.",
                        e);
                invalidTableOrPartitions(fetchRequestContext.tableOrPartitions);
            }
        } finally {
            LOG.debug("Removing pending request for node: {}", destination);
            nodesWithPendingFetchRequests.remove(destination);
        }
    }

    /** Implements the core logic for a successful fetch log response. */
    private synchronized void handleFetchLogResponse(
            int destination,
            long requestStartTime,
            FetchLogResponse fetchLogResponse,
            FetchRequestContext fetchRequestContext) {
        // Capture the parsed ByteBuf for buffer lifecycle management. The response may
        // have been lazily parsed from the network buffer. Each DefaultCompletedFetch
        // that references the buffer's records data must retain it. We release the base
        // reference in the finally block.
        ByteBuf parsedByteBuf = fetchLogResponse.getParsedByteBuf();
        try {
            if (isClosed) {
                return;
            }

            // update fetch metrics only when request success
            scannerMetricGroup.updateFetchLatency(System.currentTimeMillis() - requestStartTime);
            scannerMetricGroup.bytesPerRequest().update(fetchLogResponse.totalSize());

            for (PbFetchLogRespForTable respForTable : fetchLogResponse.getTablesRespsList()) {
                long tableId = respForTable.getTableId();
                TableReadContext trc = fetchRequestContext.requestedTableContexts.get(tableId);
                if (trc == null || tableReadContexts.get(tableId) != trc) {
                    LOG.debug(
                            "Ignoring stale or unsolicited fetch log response for table id {}.",
                            tableId);
                    continue;
                }
                TablePath tablePathForResp = trc.tablePath;
                for (PbFetchLogRespForBucket respForBucket : respForTable.getBucketsRespsList()) {
                    TableBucket tb =
                            new TableBucket(
                                    tableId,
                                    respForBucket.hasPartitionId()
                                            ? respForBucket.getPartitionId()
                                            : null,
                                    respForBucket.getBucketId());
                    Long fetchOffset =
                            logScannerStatus.getBucketOffset(
                                    tb, fetchRequestContext.assignmentVersion);
                    if (fetchOffset == null) {
                        LOG.debug("Ignoring fetch response for a previous assignment of {}.", tb);
                        continue;
                    }
                    FetchLogResultForBucket fetchResultForBucket =
                            getFetchLogResultForBucket(tb, tablePathForResp, respForBucket);

                    // if error code is not NONE, it means the fetch log request failed, we need to
                    // clear table bucket meta for InvalidMetadataException.
                    if (fetchResultForBucket.getErrorCode() != Errors.NONE.code()) {
                        ApiError error = ApiError.fromErrorMessage(respForBucket);
                        handleFetchLogExceptionForBucket(tb, destination, error);
                    }

                    // FIP-45: the request may have announced rows held for this bucket;
                    // the response then carries, for each stream, only the records beyond
                    // them.
                    RetainedRows announced = fetchRequestContext.retainedRows.get(tb);
                    RetainedRows carriedOver = null;
                    if (trc.stitchesColumnGroups()) {
                        columnGroupBucketResponses.incrementAndGet();
                    }
                    if (announced != null) {
                        boolean selfContained =
                                fetchResultForBucket.getErrorCode() != Errors.NONE.code()
                                        || fetchResultForBucket.fetchFromRemote();
                        if (selfContained || fetchOffset != announced.nextOffset()) {
                            // an error, a fetch answered from remote storage, or a
                            // position that moved meanwhile: drop what was held
                            logScannerStatus.dropRetainedRows(tb, announced);
                            if (!selfContained) {
                                // the response only makes sense with the held rows
                                continue;
                            }
                        } else if (carriesNoRecords(fetchResultForBucket)
                                && !fetchResultForBucket.hasFilteredEndOffset()) {
                            // Nothing new to emit: keep holding the rows. (A response
                            // without records but with a filtered end offset is not
                            // nothing: the position moves past base rows that the filter
                            // dropped, and the rows held are looked at again from there.)
                            continue;
                        } else if (!logScannerStatus.takeRetainedRows(tb, announced)) {
                            // dropped meanwhile (seek, unsubscribe)
                            continue;
                        } else {
                            carriedOver = announced;
                        }
                    } else if (trc.stitchesColumnGroups()) {
                        // a response that was not asked for with the rows held now cannot
                        // be combined with them
                        logScannerStatus.dropRetainedRows(tb);
                    }
                    if (fetchResultForBucket.fetchFromRemote()
                            && trc.missesColumnGroupRows(fetchResultForBucket)) {
                        // FIP-45: remote base rows can only be returned together with
                        // the rows of the projected column groups, which the server sends
                        // inline. Without them nothing can be stitched: do not download
                        // the segment, fetch again.
                        LOG.debug(
                                "Ignoring remote log fetch info for bucket {} at offset {} "
                                        + "as it carries no rows of the projected column "
                                        + "groups.",
                                tb,
                                fetchOffset);
                    } else if (fetchResultForBucket.fetchFromRemote()) {
                        if (trc.stitchesColumnGroups()) {
                            // the group rows sent inline with the remote segment; the
                            // base rows of the segment are downloaded, not sent
                            countReceivedRows(fetchResultForBucket);
                        }
                        pendRemoteFetches(
                                trc,
                                fetchResultForBucket.remoteLogFetchInfo(),
                                fetchOffset,
                                fetchResultForBucket.getHighWatermark(),
                                fetchResultForBucket.getReadBoundaryOffset(),
                                trc.newColumnGroupStitcher(
                                        copyColumnGroupsToHeap(fetchResultForBucket), isCheckCrcs));
                    } else {
                        LogRecords logRecords = fetchResultForBucket.recordsOrEmpty();
                        boolean hasRecords = !MemoryLogRecords.EMPTY.equals(logRecords);
                        ColumnGroupStitcher stitcher =
                                carriedOver != null
                                        ? carriedOver.stitcher()
                                        : trc.newBucketStitcher(tb, isCheckCrcs);
                        if (stitcher != null) {
                            stitcher.add(fetchResultForBucket.columnGroups());
                            countReceivedRows(fetchResultForBucket);
                        }
                        if (hasRecords
                                || carriedOver != null
                                || fetchResultForBucket.getErrorCode() != Errors.NONE.code()
                                || fetchResultForBucket.hasFilteredEndOffset()) {
                            // Retain the parsed buffer so it stays alive while
                            // this CompletedFetch's records are being consumed. (With
                            // carried-over base rows the response may hold column-group
                            // rows only, which live in the same buffer.)
                            boolean usesBuffer =
                                    (hasRecords || stitcher != null) && parsedByteBuf != null;
                            if (usesBuffer) {
                                parsedByteBuf.retain();
                            }
                            DefaultCompletedFetch completedFetch;
                            try {
                                completedFetch =
                                        newCompletedFetch(
                                                tb,
                                                tablePathForResp,
                                                fetchResultForBucket,
                                                trc.baseContext(tb),
                                                fetchOffset,
                                                usesBuffer ? parsedByteBuf : null,
                                                stitcher,
                                                carriedOver);
                            } catch (RuntimeException e) {
                                // nothing took over the rows held or the buffer
                                if (carriedOver != null) {
                                    carriedOver.release();
                                }
                                if (stitcher != null) {
                                    stitcher.close();
                                }
                                if (usesBuffer) {
                                    parsedByteBuf.release();
                                }
                                throw e;
                            }
                            completedFetch.setSourceNode(destination);
                            logFetchBuffer.add(completedFetch);
                        } else if (stitcher != null) {
                            stitcher.close();
                        }
                    }
                }
            }
        } finally {
            // Release the base reference from the network buffer. Any CompletedFetch
            // objects created above hold their own retained references, keeping the
            // buffer alive until they are drained.
            if (parsedByteBuf != null) {
                parsedByteBuf.release();
            }
            LOG.debug("Removing pending request for node: {}", destination);
            nodesWithPendingFetchRequests.remove(destination);
        }
    }

    /** Whether a result has neither base records nor records of any column group. */
    private static boolean carriesNoRecords(FetchLogResultForBucket result) {
        if (result.recordsOrEmpty().sizeInBytes() > 0) {
            return false;
        }
        for (ColumnGroupFetchResult group : result.columnGroups().values()) {
            if (group.getRecords().sizeInBytes() > 0) {
                return false;
            }
        }
        return true;
    }

    /** FIP-45: counts, from the batch headers, the rows a response brought for a stitched read. */
    private void countReceivedRows(FetchLogResultForBucket result) {
        for (LogRecordBatch batch : result.recordsOrEmpty().batches()) {
            baseRowsReceived.addAndGet(batch.getRecordCount());
        }
        for (ColumnGroupFetchResult group : result.columnGroups().values()) {
            for (LogRecordBatch batch : group.getRecords().batches()) {
                columnGroupRowsReceived.addAndGet(batch.getRecordCount());
            }
        }
    }

    /** FIP-45: what was received for projections touching column groups, and what is held. */
    ColumnGroupReadStats columnGroupReadStats() {
        return new ColumnGroupReadStats(
                baseRowsReceived.get(),
                columnGroupRowsReceived.get(),
                logScannerStatus.retainedBytes(),
                logScannerStatus.maxRetainedBytes(),
                logScannerStatus.retainedRows(),
                logScannerStatus.maxRetainedRows(),
                openBucketContexts(),
                bucketContextAllocatedBytes(),
                columnGroupBucketResponses.get());
    }

    private synchronized long bucketContextAllocatedBytes() {
        long bytes = 0;
        for (TableReadContext trc : tableReadContexts.values()) {
            bytes += trc.bucketContextAllocatedBytes();
        }
        return bytes;
    }

    /** The number of per-bucket read contexts that are open. */
    @VisibleForTesting
    synchronized int openBucketContexts() {
        int count = 0;
        for (TableReadContext trc : tableReadContexts.values()) {
            count += trc.openBucketContexts();
        }
        return count;
    }

    /**
     * FIP-45: closes the per-bucket read contexts of buckets that are no longer subscribed and have
     * nothing buffered.
     *
     * <p>This cannot close contexts under a fetch that is being built: the response handler builds
     * a fetch from the contexts of its bucket and adds it to the buffer while it holds the monitor
     * of this fetcher, which this method needs too, so the fetch is either not started or already
     * buffered when the buckets in use are looked up here. Fetches leave the buffer on the thread
     * that polls the scanner, which is also the only one that calls this method.
     */
    private synchronized void closeContextsOfUnassignedBuckets() {
        Set<TableBucket> buffered = null;
        for (TableReadContext trc : tableReadContexts.values()) {
            if (trc.openBucketContexts() == 0) {
                continue;
            }
            if (buffered == null) {
                buffered = logFetchBuffer.bufferedBuckets();
            }
            Set<TableBucket> inUse = buffered;
            trc.closeBucketContexts(
                    tb -> logScannerStatus.getBucketOffset(tb) == null && !inUse.contains(tb));
        }
    }

    /**
     * The completed fetch of a response answered from the tablet server's local log. With column
     * groups projected (FIP-45) it resumes the base rows held from the previous fetch of the bucket
     * ({@code carriedOver}) and keeps those it cannot emit itself.
     */
    private DefaultCompletedFetch newCompletedFetch(
            TableBucket tb,
            TablePath tablePath,
            FetchLogResultForBucket fetchResultForBucket,
            LogRecordReadContext readContext,
            long fetchOffset,
            @Nullable ByteBuf parsedByteBuf,
            @Nullable ColumnGroupStitcher stitcher,
            @Nullable RetainedRows carriedOver) {
        if (stitcher != null && fetchResultForBucket.getErrorCode() == Errors.NONE.code()) {
            return new DefaultCompletedFetch(
                    tb,
                    tablePath,
                    fetchResultForBucket,
                    readContext,
                    logScannerStatus,
                    isCheckCrcs,
                    fetchOffset,
                    parsedByteBuf,
                    stitcher,
                    carriedOver);
        }
        checkArgument(carriedOver == null, "base rows are only held with column groups projected");
        return new DefaultCompletedFetch(
                tb,
                tablePath,
                fetchResultForBucket,
                readContext,
                logScannerStatus,
                // skipping CRC check if projection push downed as the data is pruned
                isCheckCrcs,
                fetchOffset,
                parsedByteBuf,
                stitcher);
    }

    private void handleFetchLogExceptionForBucket(TableBucket tb, int destination, ApiError error) {
        ApiException exception = error.error().exception();
        LOG.error("Failed to fetch log from node {} for bucket {}", destination, tb, exception);
        if (exception instanceof InvalidMetadataException
                || exception instanceof InvalidBucketRoutingException) {
            LOG.warn(
                    "Metadata or bucket routing error in fetch log request. "
                            + "Going to request metadata update.",
                    exception);
            long tableId = tb.getTableId();
            TableOrPartitions tableOrPartitions;
            if (tb.getPartitionId() == null) {
                tableOrPartitions = new TableOrPartitions(Collections.singleton(tableId), null);
            } else {
                tableOrPartitions =
                        new TableOrPartitions(
                                null,
                                Collections.singleton(
                                        new TablePartition(tableId, tb.getPartitionId())));
            }
            invalidTableOrPartitions(tableOrPartitions);
        }
    }

    private void pendRemoteFetches(
            TableReadContext tableReadContext,
            RemoteLogFetchInfo remoteLogFetchInfo,
            long firstFetchOffset,
            long highWatermark,
            long readBoundary,
            @Nullable ColumnGroupStitcher columnGroupStitcher) {
        checkNotNull(remoteLogFetchInfo);
        FsPath remoteLogTabletDir = new FsPath(remoteLogFetchInfo.remoteLogTabletDir());
        List<RemoteLogSegment> remoteLogSegments = remoteLogFetchInfo.remoteLogSegmentList();
        // FIP-45: when column groups are projected, their rows came inline for a range starting
        // at the fetch offset. Only the first segment can be stitched with them; the reader
        // fetches again from where the group rows (or the segment) end.
        int segmentCount =
                columnGroupStitcher == null
                        ? remoteLogSegments.size()
                        : Math.min(1, remoteLogSegments.size());
        boolean stitcherHandedOver = false;
        for (int i = 0; i < segmentCount; i++) {
            RemoteLogSegment segment = remoteLogSegments.get(i);
            // The sparse index points to a batch boundary that may precede the requested offset.
            int startPosition = i == 0 ? remoteLogFetchInfo.firstStartPos() : 0;
            long fetchOffset = i == 0 ? firstFetchOffset : segment.remoteLogStartOffset();
            if (readMode == ReadMode.SYNC_INDEX_WATERMARK && fetchOffset >= readBoundary) {
                break;
            }
            RemoteLogDownloadFuture downloadFuture =
                    remoteLogDownloader.requestRemoteLog(
                            remoteLogTabletDir, segment, startPosition);
            RemotePendingFetch pendingFetch =
                    new RemotePendingFetch(
                            segment,
                            downloadFuture,
                            tableReadContext.tablePath,
                            fetchOffset,
                            highWatermark,
                            readMode == ReadMode.SYNC_INDEX_WATERMARK
                                            && segment.remoteLogEndOffset() > readBoundary
                                    ? readBoundary
                                    : null,
                            tableReadContext.remoteReadContext,
                            logScannerStatus,
                            isCheckCrcs,
                            columnGroupStitcher);
            stitcherHandedOver = true;
            logFetchBuffer.pend(pendingFetch);
            downloadFuture.whenComplete(
                    (throwable) -> logFetchBuffer.tryComplete(segment.tableBucket(), throwable));
        }
        if (columnGroupStitcher != null && !stitcherHandedOver) {
            // no segment to stitch onto: nothing takes ownership of the stitcher
            columnGroupStitcher.close();
        }
    }

    /**
     * Copies the column-group records of a fetch result out of the network buffer: a remote fetch
     * is completed asynchronously, after the response buffer has been released.
     */
    private static FetchLogResultForBucket copyColumnGroupsToHeap(FetchLogResultForBucket result) {
        if (result.columnGroups().isEmpty()) {
            return result;
        }
        Map<String, ColumnGroupFetchResult> copies = new HashMap<>();
        for (ColumnGroupFetchResult group : result.columnGroups().values()) {
            LogRecords records = group.getRecords();
            LogRecords copy = MemoryLogRecords.EMPTY;
            if (records instanceof MemoryLogRecords && records.sizeInBytes() > 0) {
                MemoryLogRecords memoryRecords = (MemoryLogRecords) records;
                byte[] bytes = new byte[memoryRecords.sizeInBytes()];
                memoryRecords
                        .getMemorySegment()
                        .get(memoryRecords.getPosition(), bytes, 0, bytes.length);
                copy = MemoryLogRecords.pointToBytes(bytes);
            }
            copies.put(
                    group.getGroupName(),
                    new ColumnGroupFetchResult(
                            group.getGroupName(), group.getHighWatermark(), copy));
        }
        return result.withColumnGroups(copies);
    }

    @VisibleForTesting
    Map<Integer, FetchLogRequest> prepareFetchLogRequests(List<TableBucket> fetchableBuckets) {
        Map<Integer, List<PbFetchLogReqForTable>> fetchReqsByLeader = new HashMap<>();
        closeContextsOfUnassignedBuckets();
        for (TableBucket tb : fetchableBuckets) {
            Long offset = logScannerStatus.getBucketOffset(tb);
            if (offset == null) {
                LOG.debug(
                        "Skipping fetch request for bucket {} because the bucket has been "
                                + "unsubscribed.",
                        tb);
                continue;
            }

            // TODO add select preferred read replica, currently we can only read from leader.

            Integer leader = getTableBucketLeader(tb);
            if (leader == null) {
                LOG.trace(
                        "Skipping fetch request for bucket {} because leader is not available.",
                        tb);
            } else if (nodesWithPendingFetchRequests.contains(leader)) {
                LOG.trace(
                        "Skipping fetch request for bucket {} because previous request "
                                + "to server {} has not been processed.",
                        tb,
                        leader);
            } else {
                long tableId = tb.getTableId();
                TableReadContext trc = tableReadContexts.get(tableId);
                if (trc == null) {
                    LOG.warn(
                            "Skip fetch log request for table id {} because its read context "
                                    + "is not registered. The table may have already been "
                                    + "unregistered.",
                            tableId);
                    continue;
                }

                List<PbFetchLogReqForTable> tablesReqs =
                        fetchReqsByLeader.computeIfAbsent(leader, k -> new ArrayList<>());
                PbFetchLogReqForTable reqForTable =
                        tablesReqs.isEmpty() ? null : tablesReqs.get(tablesReqs.size() - 1);
                // Only group consecutive buckets of the same table to preserve the fetch rotation.
                if (reqForTable == null || reqForTable.getTableId() != tableId) {
                    reqForTable = new PbFetchLogReqForTable().setTableId(tableId);
                    if (trc.projectionPushDowned) {
                        assert trc.projection != null;
                        reqForTable
                                .setProjectionPushdownEnabled(true)
                                .setProjectedFields(trc.projection.getProjectionInOrder());
                        for (Map.Entry<Integer, List<String>> hint : trc.variantFields.entrySet()) {
                            reqForTable
                                    .addVariantFieldProjection()
                                    .setColumnIndex(hint.getKey())
                                    .addAllFieldNames(hint.getValue());
                        }
                    } else {
                        reqForTable.setProjectionPushdownEnabled(false);
                    }
                    if (trc.cachedPbPredicate != null) {
                        reqForTable.setFilterPredicate(trc.cachedPbPredicate);
                        reqForTable.setFilterSchemaId(trc.filterSchemaId);
                    }
                    tablesReqs.add(reqForTable);
                }

                PbFetchLogReqForBucket fetchLogReqForBucket =
                        reqForTable
                                .addBucketsReq()
                                .setBucketId(tb.getBucket())
                                .setFetchOffset(offset)
                                .setMaxFetchBytes(maxBucketFetchBytes);
                if (tb.getPartitionId() != null) {
                    fetchLogReqForBucket.setPartitionId(tb.getPartitionId());
                }
                metadataUpdater
                        .getCluster()
                        .getBucketCount(TableOrPartition.of(tb.getTableId(), tb.getPartitionId()))
                        .ifPresent(fetchLogReqForBucket::setRoutingBucketCount);
                // FIP-45: tell the server which rows of the base log and of each column group
                // are already held for this position, so that it only sends what is missing
                RetainedRows retained = logScannerStatus.retainedRows(tb);
                if (retained != null) {
                    if (retained.nextOffset() == offset && retained.sourceNode() == leader) {
                        if (retained.baseHeldEndOffset() > offset) {
                            fetchLogReqForBucket.setBaseHeldEndOffset(retained.baseHeldEndOffset());
                        }
                        for (Map.Entry<String, Long> held :
                                retained.groupHeldEndOffsets().entrySet()) {
                            fetchLogReqForBucket
                                    .addColumnGroupsHeld()
                                    .setGroupName(held.getKey())
                                    .setHeldEndOffset(held.getValue());
                        }
                    } else {
                        // the position moved (seek) or the leader changed: fetch from scratch
                        logScannerStatus.dropRetainedRows(tb, retained);
                    }
                }
            }
        }

        Map<Integer, FetchLogRequest> fetchLogRequests = new HashMap<>();
        fetchReqsByLeader.forEach(
                (leader, tablesReqs) -> {
                    FetchLogRequest request =
                            new FetchLogRequest()
                                    .setFollowerServerId(-1)
                                    .setMaxBytes(maxFetchBytes)
                                    .setMinBytes(minFetchBytes)
                                    .setMaxWaitMs(maxFetchWaitMs)
                                    .setReadPreference(readPreference.value());
                    if (readMode != ReadMode.HIGH_WATERMARK) {
                        request.setReadMode(readMode.value());
                    }
                    request.addAllTablesReqs(tablesReqs);
                    fetchLogRequests.put(leader, request);
                });
        return fetchLogRequests;
    }

    private List<TableBucket> fetchableBuckets() {
        // This is the set of buckets we have in our buffer
        Set<TableBucket> exclude = logFetchBuffer.bufferedBuckets();

        if (exclude == null) {
            return Collections.emptyList();
        }

        return logScannerStatus.fetchableBuckets(tableBucket -> !exclude.contains(tableBucket));
    }

    private Integer getTableBucketLeader(TableBucket tableBucket) {
        Optional<BucketLocation> bucketLocationOpt = metadataUpdater.getBucketLocation(tableBucket);
        if (bucketLocationOpt.isPresent()) {
            BucketLocation bucketLocation = bucketLocationOpt.get();
            if (bucketLocation.getLeader() != null) {
                return bucketLocation.getLeader();
            }
        }

        return null;
    }

    @Override
    public synchronized void close() throws IOException {
        if (!isClosed) {
            isClosed = true;
            offsetFetcher.close();
            IOUtils.closeQuietly(logFetchBuffer, "logFetchBuffer");
            IOUtils.closeQuietly(remoteLogDownloader, "remoteLogDownloader");
            logScannerStatus.dropRetainedRows(tb -> true);
            for (TableReadContext tableReadContext : tableReadContexts.values()) {
                tableReadContext.close();
            }
            chunkedFactory.close();
            LOG.info("LogFetcher is closed.");
        }
    }

    @VisibleForTesting
    LogScannerStatus getLogScannerStatus() {
        return logScannerStatus;
    }

    @VisibleForTesting
    int getCompletedFetchesSize() {
        return logFetchBuffer.bufferedBuckets().size();
    }

    @VisibleForTesting
    synchronized int getRegisteredTableCount() {
        return tableReadContexts.size();
    }

    /** Request-scoped context snapshot. */
    private static class FetchRequestContext {
        private final long assignmentVersion;
        private final Map<Long, TableReadContext> requestedTableContexts;
        // FIP-45: the base rows held for a bucket that the request announced to the server
        private final Map<TableBucket, RetainedRows> retainedRows;
        private final TableOrPartitions tableOrPartitions;

        private FetchRequestContext(
                long assignmentVersion,
                Map<Long, TableReadContext> requestedTableContexts,
                Map<TableBucket, RetainedRows> retainedRows,
                TableOrPartitions tableOrPartitions) {
            this.retainedRows = retainedRows;
            this.assignmentVersion = assignmentVersion;
            this.requestedTableContexts = requestedTableContexts;
            this.tableOrPartitions = tableOrPartitions;
        }
    }

    /** Per-table context holding read contexts, projection, and predicate info. */
    @VisibleForTesting
    static class TableReadContext {
        final TablePath tablePath;
        final boolean isPartitioned;
        // the context for records sent by a tablet server; null when column groups are
        // projected, each bucket then has contexts of its own
        @Nullable final LogRecordReadContext readContext;
        final boolean projectionPushDowned;
        final LogRecordReadContext remoteReadContext;
        @Nullable final Projection projection;
        @Nullable final org.apache.fluss.rpc.messages.PbPredicate cachedPbPredicate;
        final int filterSchemaId;
        // FIP-45: how the projection maps onto the base log and the column groups
        @Nullable final ColumnGroupReadPlan columnGroupPlan;
        // the group contexts for the rows that go with a remote base segment
        final Map<String, LogRecordReadContext> groupReadContexts;
        // FIP-45: with column groups projected, read contexts per bucket for the fetches answered
        // from the tablet server's log: one for the base log and one per touched group. A read
        // context decodes every Arrow batch into the one vector root it owns, so batches that
        // are kept open between fetches (see RetainedRows) must not share their context with
        // the batches of other buckets.
        @Nullable private final Supplier<BucketContexts> bucketContextsFactory;
        private final Map<TableBucket, BucketContexts> bucketContexts = new HashMap<>();
        final Map<Integer, List<String>> variantFields;

        TableReadContext(
                TableInfo tableInfo,
                LogRecordReadContext.SchemaResolution schemaResolution,
                @Nullable Projection projection,
                @Nullable Predicate recordBatchFilter,
                Map<Integer, List<String>> variantFields,
                SchemaGetter schemaGetter,
                ChunkedAllocationManager.ChunkedFactory chunkedFactory) {
            this.tablePath = tableInfo.getTablePath();
            this.isPartitioned = tableInfo.isPartitioned();
            this.columnGroupPlan = ColumnGroupReadPlan.of(tableInfo.getSchema(), projection);
            // Share the LogFetcher-owned chunked factory so all tables reuse one chunk
            // pool and LogFetcher.close() releases the chunks after contexts are closed.
            if (columnGroupPlan != null && columnGroupPlan.touchedGroups().isEmpty()) {
                // A table with column groups read without any of them: the base log holds
                // only the default-group columns, which is all that differs from a table
                // without groups. Nothing is stitched or held, so the contexts are shared by
                // the buckets as for any other table.
                this.bucketContextsFactory = null;
                this.readContext =
                        columnGroupPlan.createBaseContext(
                                tableInfo, false, schemaResolution, schemaGetter, chunkedFactory);
                this.projectionPushDowned = readContext.isProjectionPushDowned();
                this.remoteReadContext =
                        columnGroupPlan.createBaseContext(
                                tableInfo, true, schemaResolution, schemaGetter, chunkedFactory);
                this.groupReadContexts = Collections.emptyMap();
            } else if (columnGroupPlan != null) {
                // the base log holds only the default-group columns; group columns are stitched
                this.bucketContextsFactory =
                        () ->
                                new BucketContexts(
                                        columnGroupPlan.createBaseContext(
                                                tableInfo,
                                                false,
                                                schemaResolution,
                                                schemaGetter,
                                                chunkedFactory),
                                        columnGroupPlan.createGroupContexts(
                                                tableInfo, schemaGetter, chunkedFactory));
                this.readContext = null;
                this.remoteReadContext =
                        columnGroupPlan.createBaseContext(
                                tableInfo, true, schemaResolution, schemaGetter, chunkedFactory);
                // whether the tablet server projects the base records is a property of the
                // contexts for its records, which are created per bucket: ask one
                try (LogRecordReadContext probe =
                        columnGroupPlan.createBaseContext(
                                tableInfo, false, schemaResolution, schemaGetter, chunkedFactory)) {
                    this.projectionPushDowned = probe.isProjectionPushDowned();
                }
                this.groupReadContexts =
                        columnGroupPlan.createGroupContexts(
                                tableInfo, schemaGetter, chunkedFactory);
            } else {
                this.bucketContextsFactory = null;
                this.readContext =
                        LogRecordReadContext.createReadContext(
                                tableInfo,
                                false,
                                schemaResolution,
                                projection,
                                schemaGetter,
                                chunkedFactory);
                this.projectionPushDowned = readContext.isProjectionPushDowned();
                this.remoteReadContext =
                        LogRecordReadContext.createReadContext(
                                tableInfo,
                                true,
                                schemaResolution,
                                projection,
                                schemaGetter,
                                chunkedFactory);
                this.groupReadContexts = Collections.emptyMap();
            }
            this.projection = projection;
            this.cachedPbPredicate =
                    recordBatchFilter != null
                            ? PredicateMessageUtils.toPbPredicate(
                                    recordBatchFilter, tableInfo.getRowType())
                            : null;
            this.filterSchemaId = tableInfo.getSchemaId();
            this.variantFields = variantFields;
        }

        /** Whether the projection touches a column group, whose rows are stitched on. */
        boolean stitchesColumnGroups() {
            return bucketContextsFactory != null;
        }

        /** The bytes the Arrow allocators of the per-bucket read contexts hold now. */
        synchronized long bucketContextAllocatedBytes() {
            long bytes = 0;
            for (BucketContexts contexts : bucketContexts.values()) {
                bytes += contexts.allocatedBytes();
            }
            return bytes;
        }

        /**
         * Whether column groups are projected and {@code fetchResult} lacks rows for one of them.
         */
        boolean missesColumnGroupRows(FetchLogResultForBucket fetchResult) {
            if (columnGroupPlan == null) {
                return false;
            }
            for (String group : columnGroupPlan.touchedGroups()) {
                ColumnGroupFetchResult groupResult = fetchResult.columnGroups().get(group);
                if (groupResult == null || groupResult.getRecords().sizeInBytes() == 0) {
                    return true;
                }
            }
            return false;
        }

        /** A stitcher for one fetch result, or null when no column group is projected. */
        @Nullable
        ColumnGroupStitcher newColumnGroupStitcher(
                FetchLogResultForBucket fetchResult, boolean checkCrcs) {
            if (columnGroupPlan == null || columnGroupPlan.touchedGroups().isEmpty()) {
                return null;
            }
            return new ColumnGroupStitcher(
                    columnGroupPlan, groupReadContexts, fetchResult.columnGroups(), checkCrcs);
        }

        /**
         * A stitcher for the fetches of {@code tb} answered from the tablet server's log, without
         * rows yet; null when no column group is projected.
         */
        @Nullable
        synchronized ColumnGroupStitcher newBucketStitcher(TableBucket tb, boolean checkCrcs) {
            if (columnGroupPlan == null || columnGroupPlan.touchedGroups().isEmpty()) {
                return null;
            }
            return new ColumnGroupStitcher(columnGroupPlan, contextsOf(tb).groups, checkCrcs);
        }

        /** The context that decodes the base records a tablet server sends for {@code tb}. */
        synchronized LogRecordReadContext baseContext(TableBucket tb) {
            if (bucketContextsFactory == null) {
                return readContext;
            }
            return contextsOf(tb).base;
        }

        private BucketContexts contextsOf(TableBucket tb) {
            return bucketContexts.computeIfAbsent(tb, k -> bucketContextsFactory.get());
        }

        synchronized int openBucketContexts() {
            return bucketContexts.size();
        }

        /** Closes the contexts of the buckets that match. */
        synchronized void closeBucketContexts(java.util.function.Predicate<TableBucket> filter) {
            Iterator<Map.Entry<TableBucket, BucketContexts>> iterator =
                    bucketContexts.entrySet().iterator();
            while (iterator.hasNext()) {
                Map.Entry<TableBucket, BucketContexts> entry = iterator.next();
                if (filter.test(entry.getKey())) {
                    entry.getValue().close();
                    iterator.remove();
                }
            }
        }

        synchronized void close() {
            closeBucketContexts(tb -> true);
            if (readContext != null) {
                readContext.close();
            }
            remoteReadContext.close();
            for (LogRecordReadContext groupReadContext : groupReadContexts.values()) {
                groupReadContext.close();
            }
        }
    }

    /** The read contexts of one bucket of a table read with column groups projected. */
    private static final class BucketContexts {
        private final LogRecordReadContext base;
        private final Map<String, LogRecordReadContext> groups;

        private BucketContexts(
                LogRecordReadContext base, Map<String, LogRecordReadContext> groups) {
            this.base = base;
            this.groups = groups;
        }

        private long allocatedBytes() {
            long bytes = allocated(base);
            for (LogRecordReadContext group : groups.values()) {
                bytes += allocated(group);
            }
            return bytes;
        }

        private static long allocated(LogRecordReadContext context) {
            return context.getLogFormat() == LogFormat.ARROW
                    ? context.getBufferAllocator().getAllocatedMemory()
                    : 0L;
        }

        private void close() {
            base.close();
            for (LogRecordReadContext group : groups.values()) {
                group.close();
            }
        }
    }
}
