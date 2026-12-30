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

import org.apache.fluss.server.log.ColumnGroupLog;

import javax.annotation.concurrent.ThreadSafe;

import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

/**
 * What the leader of a bucket knows, within one leader epoch, about how much of each column group
 * (FIP-45) its followers hold: the group log end offsets they report in their fetch requests, and
 * when each of them was last caught up with the leader's group logs.
 */
@ThreadSafe
final class FollowerColumnGroupState {

    /** Follower log end offsets per column group, keyed by follower id then group name. */
    private final Map<Integer, Map<String, Long>> endOffsets = new ConcurrentHashMap<>();

    /**
     * The last time each follower held every column group up to the leader's group log end offset.
     * Set to "now" at the start of a leader epoch (a grace period, like the base log's last
     * caught-up time).
     */
    private final Map<Integer, Long> lastCaughtUpTimeMs = new ConcurrentHashMap<>();

    /** The leader's column-group log end offsets at each follower's last fetch. */
    private final Map<Integer, LeaderSnapshot> lastFetch = new ConcurrentHashMap<>();

    /**
     * How many fetches in a row each follower reported, for some column group, less than that
     * group's high watermark. See {@link #isOutOfSync}.
     */
    private final Map<Integer, Integer> fetchesBelowHighWatermark = new ConcurrentHashMap<>();

    /** Forgets everything: a new leader epoch starts, or this replica is no longer leader. */
    void clear() {
        endOffsets.clear();
        lastCaughtUpTimeMs.clear();
        lastFetch.clear();
        fetchesBelowHighWatermark.clear();
    }

    /** Starts the lag grace period of a follower at the beginning of a leader epoch. */
    void startLagPeriod(int followerId, long nowMs) {
        lastCaughtUpTimeMs.put(followerId, nowMs);
    }

    /** The group log end offset last reported by a follower in this leader epoch, 0 if none. */
    long endOffset(int followerId, String groupName) {
        Map<String, Long> cursors = endOffsets.get(followerId);
        Long endOffset = cursors == null ? null : cursors.get(groupName);
        return endOffset == null ? 0L : endOffset;
    }

    /**
     * Records the column-group log end offsets a follower reported in a fetch, and when it was last
     * caught up, with the same rule as the base log: it is caught up now if it holds everything the
     * leader holds now, and it was caught up at its previous fetch if it now holds everything the
     * leader held then (so a healthy follower of a continuously enriched group is never considered
     * lagging).
     */
    void recordFetch(
            int followerId,
            Map<String, Long> reportedEndOffsets,
            Collection<ColumnGroupLog> leaderGroupLogs,
            long nowMs) {
        endOffsets.put(followerId, new HashMap<>(reportedEndOffsets));
        if (holdsUpToHighWatermarks(followerId, leaderGroupLogs)) {
            fetchesBelowHighWatermark.remove(followerId);
        } else {
            fetchesBelowHighWatermark.merge(followerId, 1, Integer::sum);
        }
        Map<String, Long> leaderEndOffsets = new HashMap<>();
        for (ColumnGroupLog columnGroupLog : leaderGroupLogs) {
            leaderEndOffsets.put(columnGroupLog.getGroupName(), columnGroupLog.logEndOffset());
        }
        LeaderSnapshot previous =
                lastFetch.put(followerId, new LeaderSnapshot(nowMs, leaderEndOffsets));
        if (holdsUpTo(followerId, leaderEndOffsets)) {
            lastCaughtUpTimeMs.put(followerId, nowMs);
        } else if (previous != null && holdsUpTo(followerId, previous.leaderEndOffsets)) {
            lastCaughtUpTimeMs.merge(followerId, previous.fetchTimeMs, Math::max);
        }
    }

    /**
     * Whether a follower holds every column group up to that group's high watermark: the
     * column-group half of the rule that admits a replica to the ISR. Without it a replica could
     * join the ISR, and later be elected leader, while missing group rows that readers were already
     * served.
     */
    boolean holdsUpToHighWatermarks(int followerId, Collection<ColumnGroupLog> leaderGroupLogs) {
        for (ColumnGroupLog columnGroupLog : leaderGroupLogs) {
            if (endOffset(followerId, columnGroupLog.getGroupName())
                    < columnGroupLog.highWatermark()) {
                return false;
            }
        }
        return true;
    }

    /**
     * Whether a follower's replication of the column groups is stuck or too slow: it does not hold
     * every group up to the leader's group log end, and has not done so within {@code maxLagTime}.
     * The same time-based rule as for the base log, so that a replica whose group replication is
     * broken leaves the ISR instead of pinning a group's high watermark forever. A follower that
     * twice in a row reported less than a group's high watermark is out of sync at once. This is
     * about replication lag between replicas, not about how far an enrichment job is behind the
     * base log, which never affects the ISR.
     */
    boolean isOutOfSync(
            int followerId,
            Collection<ColumnGroupLog> leaderGroupLogs,
            long currentTimeMs,
            long maxLagTime) {
        // A replica that holds less than a committed enrichment watermark does not hold rows
        // that readers were served (it dropped part of a group log, or was never caught up):
        // it does not belong in the ISR, without waiting for the lag time. One fetch below the
        // watermark is normal right after a leader change (the follower's own watermark trails
        // the leader's by a fetch and it truncated to it), so it takes two in a row.
        Integer below = fetchesBelowHighWatermark.get(followerId);
        if (below != null && below >= 2) {
            return true;
        }
        boolean caughtUp = true;
        for (ColumnGroupLog columnGroupLog : leaderGroupLogs) {
            if (endOffset(followerId, columnGroupLog.getGroupName())
                    < columnGroupLog.logEndOffset()) {
                caughtUp = false;
                break;
            }
        }
        if (caughtUp) {
            return false;
        }
        // a follower first seen behind starts its lag period now
        long lastCaughtUp = lastCaughtUpTimeMs.computeIfAbsent(followerId, id -> currentTimeMs);
        return currentTimeMs - lastCaughtUp > maxLagTime;
    }

    /** The column-group log end offsets followers reported in this leader epoch. */
    Map<Integer, Map<String, Long>> reportedEndOffsets() {
        return Collections.unmodifiableMap(endOffsets);
    }

    private boolean holdsUpTo(int followerId, Map<String, Long> groupEndOffsets) {
        for (Map.Entry<String, Long> entry : groupEndOffsets.entrySet()) {
            if (endOffset(followerId, entry.getKey()) < entry.getValue()) {
                return false;
            }
        }
        return true;
    }

    /** What the leader held of each column group when a follower fetched. */
    private static final class LeaderSnapshot {
        private final long fetchTimeMs;
        private final Map<String, Long> leaderEndOffsets;

        private LeaderSnapshot(long fetchTimeMs, Map<String, Long> leaderEndOffsets) {
            this.fetchTimeMs = fetchTimeMs;
            this.leaderEndOffsets = leaderEndOffsets;
        }
    }
}
