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

package org.apache.fluss.server.entity;

import org.apache.fluss.annotation.Internal;

import javax.annotation.Nullable;

import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Objects;

/** The structure of fetch data. */
@Internal
public final class FetchReqInfo {
    private final long tableId;
    private final long fetchOffset;
    @Nullable private final int[] projectFields;
    private final Map<Integer, List<String>> variantFields;
    // FIP-45: a follower's log end offset per column group; empty for client fetches
    private final Map<String, Long> columnGroupFetchOffsets;
    // FIP-45: per column group a reader holds rows of, the end of those rows; empty for follower
    // fetches. Kept apart from the follower cursors, which feed the column-group high watermark
    private final Map<String, Long> columnGroupHeldEndOffsets;
    // FIP-45: a reader holds the base rows [fetchOffset, baseHeldEndOffset); -1 when it holds none
    private final long baseHeldEndOffset;
    // FIP-45: the column groups the projection touches, resolved once when the fetch is read
    @Nullable private volatile List<String> touchedColumnGroups;

    private int maxBytes;

    public FetchReqInfo(long tableId, long fetchOffset, int maxBytes) {
        this(tableId, fetchOffset, maxBytes, null, Collections.emptyMap());
    }

    public FetchReqInfo(
            long tableId,
            long fetchOffset,
            int maxBytes,
            @Nullable int[] projectFields,
            Map<Integer, List<String>> variantFields) {
        this(
                tableId,
                fetchOffset,
                maxBytes,
                projectFields,
                variantFields,
                Collections.emptyMap(),
                -1L,
                Collections.emptyMap());
    }

    /**
     * Creates the fetch data of one bucket with the column-group cursors of FIP-45.
     *
     * @param columnGroupFetchOffsets a follower's log end offset per column group; empty for a
     *     client fetch
     * @param baseHeldEndOffset the exclusive end of the base rows a reader already holds from the
     *     fetch offset on, or -1
     * @param columnGroupHeldEndOffsets per column group a reader already holds rows of, the
     *     exclusive end of those rows; empty for a follower fetch
     */
    public FetchReqInfo(
            long tableId,
            long fetchOffset,
            int maxBytes,
            @Nullable int[] projectFields,
            Map<Integer, List<String>> variantFields,
            Map<String, Long> columnGroupFetchOffsets,
            long baseHeldEndOffset,
            Map<String, Long> columnGroupHeldEndOffsets) {
        this.columnGroupFetchOffsets = columnGroupFetchOffsets;
        this.columnGroupHeldEndOffsets = columnGroupHeldEndOffsets;
        this.baseHeldEndOffset = baseHeldEndOffset;
        this.tableId = tableId;
        this.fetchOffset = fetchOffset;
        this.maxBytes = maxBytes;
        this.projectFields = projectFields;
        this.variantFields = variantFields;
    }

    /** The follower's log end offset per column group (FIP-45); empty for client fetches. */
    public Map<String, Long> getColumnGroupFetchOffsets() {
        return columnGroupFetchOffsets;
    }

    /**
     * Per column group a reader already holds rows of from {@link #getFetchOffset()} on (FIP-45):
     * the exclusive end of those rows. Empty for follower fetches.
     */
    public Map<String, Long> getColumnGroupHeldEndOffsets() {
        return columnGroupHeldEndOffsets;
    }

    /**
     * The exclusive end of the base rows a reader already holds from {@link #getFetchOffset()} on
     * (FIP-45), or -1 when it holds none.
     */
    public long getBaseHeldEndOffset() {
        return baseHeldEndOffset;
    }

    /**
     * The column groups the projection of this fetch touches (FIP-45), or null when that has not
     * been resolved yet.
     */
    @Nullable
    public List<String> getTouchedColumnGroups() {
        return touchedColumnGroups;
    }

    /** Remembers the column groups the projection of this fetch touches. */
    public void setTouchedColumnGroups(List<String> touchedColumnGroups) {
        this.touchedColumnGroups = touchedColumnGroups;
    }

    public long getTableId() {
        return tableId;
    }

    public long getFetchOffset() {
        return fetchOffset;
    }

    public void setFetchMaxBytes(int maxBytes) {
        this.maxBytes = maxBytes;
    }

    public int getMaxBytes() {
        return maxBytes;
    }

    @Nullable
    public int[] getProjectFields() {
        return projectFields;
    }

    /** Returns optional Variant field hints indexed by table column. */
    public Map<Integer, List<String>> getVariantFields() {
        return variantFields;
    }

    @Override
    public String toString() {
        return "FetchData{"
                + "tableId="
                + tableId
                + ", fetchOffset="
                + fetchOffset
                + ", maxBytes ="
                + maxBytes
                + ", projectionFields="
                + Arrays.toString(projectFields)
                + ", variantFields="
                + variantFields
                + '}';
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) {
            return true;
        }
        if (o == null || getClass() != o.getClass()) {
            return false;
        }
        FetchReqInfo fetchReqInfo = (FetchReqInfo) o;
        if (tableId != fetchReqInfo.tableId) {
            return false;
        }

        if (!Arrays.equals(projectFields, fetchReqInfo.projectFields)) {
            return false;
        }

        return fetchOffset == fetchReqInfo.fetchOffset
                && maxBytes == fetchReqInfo.maxBytes
                && variantFields.equals(fetchReqInfo.variantFields)
                && columnGroupFetchOffsets.equals(fetchReqInfo.columnGroupFetchOffsets);
    }

    @Override
    public int hashCode() {
        return Objects.hash(
                tableId,
                fetchOffset,
                maxBytes,
                Arrays.hashCode(projectFields),
                variantFields,
                columnGroupFetchOffsets);
    }
}
