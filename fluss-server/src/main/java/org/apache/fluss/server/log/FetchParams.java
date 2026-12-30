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

package org.apache.fluss.server.log;

import org.apache.fluss.annotation.VisibleForTesting;
import org.apache.fluss.compression.ArrowCompressionInfo;
import org.apache.fluss.metadata.SchemaGetter;
import org.apache.fluss.record.FileLogProjection;
import org.apache.fluss.record.ProjectionPushdownCache;
import org.apache.fluss.rpc.messages.FetchLogRequest;
import org.apache.fluss.rpc.protocol.FetchLogReadPreference;

import javax.annotation.Nullable;

import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Objects;

/** Fetch data params. */
public final class FetchParams {
    /** Value -2L means we will fetch from log start offset. */
    public static final long FETCH_FROM_EARLIEST_OFFSET = -2L;

    /**
     * Default min fetch bytes, which means the fetch request will be satisfied even if no bytes
     * fetched.
     */
    public static final int DEFAULT_MIN_FETCH_BYTES = -1;

    /** Default max wait ms, which means the fetch request will be satisfied immediately. */
    public static final long DEFAULT_MAX_WAIT_MS = -1L;

    /**
     * Default max wait ms when log fetch minBytes set in {@link FetchLogRequest} but maxWaitMs not
     * set.
     */
    public static final long DEFAULT_MAX_WAIT_MS_WHEN_MIN_BYTES_ENABLE = 100L;

    private final int replicaId;
    // Currently, FetchOnlyLeader can be set to false only for test,
    // which indicate that the client can read log data from follower.
    private final boolean fetchOnlyLeader;
    private final FetchIsolation fetchIsolation;

    // need to read at least one message
    private boolean minOneMessage;
    // max bytes to fetch
    private int maxFetchBytes;
    // the offset to start fetching from
    private long fetchOffset;
    // whether column projection is enabled
    private boolean projectionEnabled = false;
    // filter info per table (predicate + schema ID), null if no filters
    @Nullable private final Map<Long, FilterInfo> tableFilterInfoMap;
    // the lazily initialized projection util to read and project file logs
    @Nullable private FileLogProjection fileLogProjection;
    // FIP-45: the column groups touched by the current fetch, empty for base-only fetches
    private List<String> currentColumnGroups = Collections.emptyList();
    // FIP-45: the per column-group cursors of the current follower fetch, empty for client fetches
    private Map<String, Long> currentColumnGroupFetchOffsets = Collections.emptyMap();
    private long currentBaseHeldEndOffset = -1L;
    private Map<String, Long> currentColumnGroupHeldEndOffsets = Collections.emptyMap();
    private final int minFetchBytes;
    private final long maxWaitMs;
    private final FetchLogReadPreference readPreference;
    // TODO: add more params like epoch etc.

    public FetchParams(int replicaId, int maxFetchBytes) {
        this(
                replicaId,
                true,
                maxFetchBytes,
                DEFAULT_MIN_FETCH_BYTES,
                DEFAULT_MAX_WAIT_MS,
                null,
                FetchLogReadPreference.LOCAL_FIRST);
    }

    public FetchParams(int replicaId, int maxFetchBytes, int minFetchBytes, long maxWaitMs) {
        this(
                replicaId,
                true,
                maxFetchBytes,
                minFetchBytes,
                maxWaitMs,
                null,
                FetchLogReadPreference.LOCAL_FIRST);
    }

    @VisibleForTesting
    public FetchParams(
            int replicaId,
            boolean fetchOnlyLeader,
            int maxFetchBytes,
            int minFetchBytes,
            long maxWaitMs,
            @Nullable Map<Long, FilterInfo> tableFilterInfoMap,
            FetchLogReadPreference readPreference) {
        this.replicaId = replicaId;
        this.fetchOnlyLeader = fetchOnlyLeader;
        this.maxFetchBytes = maxFetchBytes;
        this.fetchIsolation = FetchIsolation.of(replicaId >= 0);
        this.minOneMessage = true;
        this.fetchOffset = -1;
        this.minFetchBytes = minFetchBytes;
        this.maxWaitMs = maxWaitMs;
        this.tableFilterInfoMap = tableFilterInfoMap;
        this.readPreference = readPreference;
    }

    @VisibleForTesting
    public FetchParams(
            int replicaId,
            boolean fetchOnlyLeader,
            int maxFetchBytes,
            int minFetchBytes,
            long maxWaitMs,
            @Nullable Map<Long, FilterInfo> tableFilterInfoMap) {
        this(
                replicaId,
                fetchOnlyLeader,
                maxFetchBytes,
                minFetchBytes,
                maxWaitMs,
                tableFilterInfoMap,
                FetchLogReadPreference.LOCAL_FIRST);
    }

    public void setCurrentFetch(
            long tableId,
            long fetchOffset,
            int maxFetchBytes,
            SchemaGetter schemaGetter,
            ArrowCompressionInfo compressionInfo,
            @Nullable int[] projectedFields,
            ProjectionPushdownCache projectionCache) {
        this.fetchOffset = fetchOffset;
        this.maxFetchBytes = maxFetchBytes;
        if (projectedFields != null) {
            projectionEnabled = true;
            if (fileLogProjection == null) {
                fileLogProjection = new FileLogProjection(projectionCache);
            }

            fileLogProjection.setCurrentProjection(
                    tableId, schemaGetter, compressionInfo, projectedFields);
        } else {
            projectionEnabled = false;
        }
    }

    /**
     * Returns the projection util to read and project file logs. Returns null if there is no
     * projection registered for the current fetch.
     */
    @Nullable
    public FileLogProjection projection() {
        if (projectionEnabled) {
            return fileLogProjection;
        } else {
            return null;
        }
    }

    /** Sets the column groups touched by the current fetch (FIP-45). */
    public void setCurrentColumnGroups(List<String> columnGroups) {
        this.currentColumnGroups = columnGroups;
    }

    /** The column groups touched by the current fetch; empty when none. */
    public List<String> currentColumnGroups() {
        return currentColumnGroups;
    }

    /**
     * Sets how far the reader of the current bucket already holds base rows (FIP-45), -1 when it
     * holds none.
     */
    public void setCurrentBaseHeldEndOffset(long baseHeldEndOffset) {
        this.currentBaseHeldEndOffset = baseHeldEndOffset;
    }

    /**
     * The exclusive end of the base rows the reader of the current bucket already holds from the
     * fetch offset on, or -1 when it holds none.
     */
    public long currentBaseHeldEndOffset() {
        return currentBaseHeldEndOffset;
    }

    /** Sets the column-group cursors a follower sent for the current bucket (FIP-45). */
    /**
     * FIP-45: for a client fetch, per touched column group the offset up to which (exclusive) the
     * reader already holds the group's rows from the fetch offset on.
     */
    public void setCurrentColumnGroupHeldEndOffsets(Map<String, Long> heldEndOffsets) {
        this.currentColumnGroupHeldEndOffsets = heldEndOffsets;
    }

    /** See {@link #setCurrentColumnGroupHeldEndOffsets}; empty when the reader holds none. */
    public Map<String, Long> currentColumnGroupHeldEndOffsets() {
        return currentColumnGroupHeldEndOffsets;
    }

    public void setCurrentColumnGroupFetchOffsets(Map<String, Long> columnGroupFetchOffsets) {
        this.currentColumnGroupFetchOffsets = columnGroupFetchOffsets;
    }

    /** The column-group cursors of the current follower fetch; empty for client fetches. */
    public Map<String, Long> currentColumnGroupFetchOffsets() {
        return currentColumnGroupFetchOffsets;
    }

    /** Returns the filter info for the given table, or null if no filter is registered. */
    @Nullable
    public FilterInfo getFilterInfo(long tableId) {
        if (tableFilterInfoMap == null) {
            return null;
        }
        return tableFilterInfoMap.get(tableId);
    }

    /**
     * Marks that at least one message has been read. This turns off the {@link #minOneMessage}
     * flag.
     */
    public void markReadOneMessage() {
        this.minOneMessage = false;
    }

    /**
     * Returns true if at least one message should be read. This is used to determine if the fetcher
     * should read at least one message even if the message size exceeds the {@link #maxFetchBytes}.
     */
    public boolean minOneMessage() {
        return minOneMessage;
    }

    public FetchIsolation isolation() {
        return fetchIsolation;
    }

    public int maxFetchBytes() {
        return maxFetchBytes;
    }

    public int minFetchBytes() {
        return minFetchBytes;
    }

    public long maxWaitMs() {
        return maxWaitMs;
    }

    public int replicaId() {
        return replicaId;
    }

    public boolean isFromFollower() {
        return replicaId >= 0;
    }

    public FetchLogReadPreference readPreference() {
        return readPreference;
    }

    public boolean isRemoteFirstClientFetch() {
        return !isFromFollower() && readPreference == FetchLogReadPreference.REMOTE_FIRST;
    }

    public boolean fetchOnlyLeader() {
        return isFromFollower() || fetchOnlyLeader;
    }

    public long fetchOffset() {
        return fetchOffset;
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) {
            return true;
        }
        if (o == null || getClass() != o.getClass()) {
            return false;
        }
        FetchParams that = (FetchParams) o;
        return replicaId == that.replicaId
                && maxFetchBytes == that.maxFetchBytes
                && minFetchBytes == that.minFetchBytes
                && maxWaitMs == that.maxWaitMs
                && readPreference == that.readPreference
                && Objects.equals(tableFilterInfoMap, that.tableFilterInfoMap);
    }

    @Override
    public int hashCode() {
        return Objects.hash(
                replicaId,
                maxFetchBytes,
                minFetchBytes,
                maxWaitMs,
                tableFilterInfoMap,
                readPreference);
    }

    @Override
    public String toString() {
        return "FetchParams("
                + "replicaId="
                + replicaId
                + ", maxFetchBytes="
                + maxFetchBytes
                + ", minFetchBytes="
                + minFetchBytes
                + ", maxWaitMs="
                + maxWaitMs
                + ", tableFilterInfoMap="
                + tableFilterInfoMap
                + ", readPreference="
                + readPreference
                + ')';
    }
}
