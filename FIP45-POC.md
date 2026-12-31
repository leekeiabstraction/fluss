# FIP-45 proof of concept: column groups as shadow logs

Branch `fip45-v2-shadow-log`. Written on `apache/fluss` main at `da69aee23` and merged with main at
`438f3679b` (version 1.1-SNAPSHOT); see "Merge with upstream main" at the end for what the merge
changed.

This branch implements the revised FIP-45 design that answers the dev@ review of the first
proposal (see `FIP45-PLAN.md`). It covers work packages
WP1 (storage), WP2 (follower replication and the durable committed enrichment watermark) and
WP3 (read path and `listOffsets`) of that plan end to end, the part of WP4 that proves base
tiering is decoupled from enrichment (late enrichment of tiered offsets, reads that stitch remote
base rows with local group rows), plus the client writer of WP7 (batching, ordering, retries
and resynchronisation per bucket and group; not the coalescing of buckets into one request). Unit and integration tests prove the contract.

## What changed, in one paragraph

A column group is a **shadow log**: a chain of ordinary `LogSegment`s stored under
`{tabletDir}/col-{group}/`, whose batches hold only the group's columns and whose batch base
offsets are the base-log offsets they fill. The group's log end offset is the enrichment
watermark and its high watermark is the committed enrichment watermark, so the base log's index,
recovery, truncation and zero-copy read code apply unchanged. The base log of a column-group
table physically stores only the default-group columns. On a fetch, the server derives the touched
groups from the projection, clamps the read at `min(HW, CEW_g)`, serves the base batches as file
slices exactly as today (unprojected or through `FileLogProjection`), and ships each touched
group's batches for the same offset range as additional zero-copy payload. The client
merge-joins base and group rows by offset when it materialises `ScanRecord`s, so batch metadata
(`commitTimestamp`, `baseLogOffset`, `writerId`, statistics) is never rewritten.

## Files

| Area | Files |
|---|---|
| Schema | `Schema` (column groups, base/group row types, name validation), `ColumnJsonSerde`, `TableDescriptor`, `TablePath`, `ColumnGroupSchemaGetter` |
| Protocol | `FlussApi.proto`: `ProduceLogColumns*`, `PbColumnGroupRecords` on fetch responses (records, group high watermark, and for followers the leader's group `log_start_offset` and `log_end_offset`), `PbColumnGroupFetch` on fetch requests (`column_group_fetches = 6`: a follower's cursor per group, followers only), `base_held_end_offset = 7` and `PbColumnGroupHeld` (`column_groups_held = 8`: the end of the rows of a group a reader holds) on a client's per-bucket fetch request (per-stream cursor, see Reads), `column_group = 8` on `ListOffsetsRequest`, `column_groups = 13` on `PbFetchLogRespForBucket`; `ApiKeys.PRODUCE_LOG_COLUMNS` (1086); `Errors` 93 to 97 (97 = retriable `COLUMN_GROUP_SOURCE_NOT_COMMITTED`); `TabletServerGateway.produceLogColumns`; `ColumnGroupFetchResult`, `ProduceLogColumnsResultForBucket`, `CommonRpcMessageUtils` |
| Server storage | `ColumnGroupLog` (leader and follower append, truncation, watermark seeding), `ColumnGroupAppendInfo`, `ColumnGroupBatchValidator` (what a leader checks of the batches of an append before it writes), `ColumnGroupReads` (the common offset range of a reader's response, group payload for readers and followers), `LogTablet` (load, append validation, follower append, ranged read, truncation rules, `readWithUpperBound`, flush and drop of group logs; the log storage start offset is upstream's `logStartOffsetExcludingLake`), `LocalLog.convertToBatchEndOffsetMetadata`, `FlussPaths.columnGroupLogDir`, `ColumnGroupOffsetCheckpointFile` |
| Server replication | `Replica` (group high watermark over the ISR, follower cursors, group-aware ISR expand and shrink, promotion rules, `acks=all` check), `FollowerColumnGroupState`, `ReplicaManager` with `ColumnGroupReplicaSupport` (group watermark checkpoint and seeding, delayed `ProduceLogColumns`, truncation on becoming follower, mixed-sourcing fetch), `DelayedWrite`, `DelayedFetchLog`, `LeaderEndpoint`, `RemoteLeaderEndpoint`, `ReplicaFetcherThread`, `FetchReqInfo`, `FetchParams`, `ColumnGroupRpcMessageUtils` (called from `ServerRpcMessageUtils`) |
| Server read/write | `Replica` (gate, group payload, group high watermark, `appendColumnsAsLeader`, group `listOffsets`), `ReplicaManager.appendColumnsToLog`, `ColumnGroupFetchPlan`, `FetchParams`, `LogReadInfo`, `ColumnGroupRpcMessageUtils`, `TabletService.produceLogColumns`, `FileLogProjection.lastProjectedOffset` |
| Client write | `AppendWriter.appendColumns`, `AppendWriterImpl` (base-only physical row), `ColumnGroupWriter` (batching per bucket and group, own sender thread), `WriterClient` (creates, flushes and closes the column-group writers), `RecordAccumulator` (base row type) |
| Client read | `RetainedRows`, `HeldBatches` and `LogScannerStatus` (rows of the base log and of column groups kept between fetches), `ColumnGroupReadStats` (counters for tests and measurements), `ColumnGroupReadPlan`, `ColumnGroupStitcher`, `CompletedFetch`, `DefaultCompletedFetch`, `RemoteCompletedFetch` and `RemotePendingFetch` (stitching onto remote base segments), `LogFetcher`, `LogRecordReadContext` (physical row type factory) |
| Tests | Server: `ColumnGroupLogTest` (storage, validation, follower append, truncation, unclean recovery, index-based ranged read, lake start offset, reset rule, drop), `ColumnGroupOffsetCheckpointFileTest`, `ColumnGroupReplicaTest` (leader side: watermark over the ISR and under concurrency, ISR rules, `acks`, checkpoint, common-range responses, base and group batches shipped once to a reader that holds them, base-only, group-only and mixed responses, the plausibility rule for held rows, parked readers, a table without groups), `ColumnGroupRemoteFetchTest` (gated reader on the remote path wakes, one common range across groups, retention passing a parked reader that holds base rows or group rows, a reader below the log storage start of a lake table), `ColumnGroupReplicationTest` (three replicas with real fetcher threads: propagation, failover, failover with a trailing follower watermark, reset through the fetcher, bootstrap; its `TestingReplicaManager` re-implements `becomeLeaderOrFollower`, see the note on the class). `ColumnGroupFilterSegmentsTest` (a simulated reader over eleven combinations of group batch and fetch size gets exactly the matching rows, every batch once, no group batch that is not needed, and holds only base rows that follow one another; several segments with a lagging group: a filtered read stops at the end of the range, the filtered end offset stays in it, a reader moved beyond the watermark by a filtered batch waits and is woken), `ColumnGroupFilterFetchTest` (a record batch filter is decided on the base row, a response that only moves past filtered rows is answered at once, the request fields of readers and followers are kept apart). Client: `RetainedRowsTest` (run for append-only batches and batches with change types, compressed and not: nothing held reads a released response buffer, an open batch is not copied or decoded again when its records are decoded, random batch boundaries against a stand-in server, every drop forgets the rows once, group rows that do not start at the position are not announced, filtered runs with rows of either stream held), `ColumnGroupFilterSegmentsITCase` (own cluster with small segments and no remote log storage: no matching row is skipped while the group lags by segments, sparse matches across segments), `ColumnGroupFilterITCase` (filter with group projections by value, a run of base batches dropped while group rows or base rows are held, base-only projection on the unchanged path), `ColumnGroupITCase` (contract, two groups, partitioned table, a wide group read across many fetches with seeks and a mid-batch start), `ColumnGroupHeldRowsITCase` (50,000-row shadow batches against 64 KB base fetches with every row checked and every batch shipped once, seeks, a wide and a narrow group together, three buckets of a partitioned table with per-bucket contexts and their closing), `ColumnGroupReplicationITCase` (replication factor 3, leader failover, a reader holding group rows across a leader change), `ColumnGroupRemoteLogITCase` (tiering, late enrichment, mixed sourcing), `ColumnGroupRescaleITCase` (a partitioned table whose bucket count was changed between two partitions: appends and stitched reads on every bucket of either layout, wrong and missing routing bucket counts rejected for `ProduceLogColumns` and for `listOffsets` with a group), `ColumnGroupVariantITCase` (a VARIANT column in the default group and one in a column group, unshredded and with the base one shredded: physical layout of the base batches, stitched reads with column projections and with Variant field projections of both), `ColumnGroupFetchPlanTest` (server: field hints moved to base-row positions), a case in `VariantShreddingManagerTest`, `ColumnGroupWriterTest` (the writer against a simulated leader: sealing by size, timeout and flush, a call spanning batches, one request in flight and offset order, calls that do not continue the buffered rows, rows the leader already holds, a lost acknowledgement, a gap, a leader change, the bound on retries, a fatal error, close, back-pressure, acks; a request on the wire when its stream fails, a request that is never answered, a metadata refresh that hangs, two writers of one stream, a replay from the committed watermark, a batch cut twice, idle streams, append and close from a completion callback, close with a blocked caller or a sender that does not stop, replacement of a writer in `WriterClient` and its one close deadline), `ColumnGroupBatchingITCase` (replication factor 3: 4,000 rows handed over one per call are stored in few batches and read back stitched, writes that continue while the leader's tablet server is stopped, `acks=0` refused by the RPC and never sent by the writer, a table dropped and created again under its path). Plus the schema tests from the first POC |

## Contract implemented

Notation: for a column group g, EWM_g is the group log end offset on a replica (enrichment
watermark) and CEW_g is the group high watermark (committed enrichment watermark).

### Writes

- `appendColumns(group, bucket, firstSourceOffset, rows)` is validated on the leader in this
  order: (1) a batch entirely below EWM_g is a duplicate and is acknowledged; (2) a batch starting
  below the log storage start offset fails with `ColumnGroupSourceOffsetTruncatedException`; (3) a
  batch that straddles EWM_g or leaves a gap fails with `InvalidColumnGroupOffsetException`;
  (4) a batch that starts at EWM_g but whose last row is at or beyond the base high watermark
  fails with the retriable `ColumnGroupSourceNotCommittedException` (error 97). Errors (2) and (3)
  carry the offset the group expects next.
- Before that, and before anything is written, the leader checks every batch of the request
  (`ColumnGroupBatchValidator`, called from `Replica.appendColumnsAsLeader`): the size and the
  CRC, as a base append is checked; a magic value the log format knows; a schema id that is a
  schema of the table and has the group; at least one record; a first source offset plus row
  count that does not overflow; no bytes after the last whole batch; and the Arrow body is one
  record batch that ends where the batch ends, has the number of field nodes and buffers of the
  group's row type under that schema id, keeps every buffer inside the body, and holds as many
  rows as the header declares (the header count is what decides which base offsets are filled).
  Only the batch header and the Arrow record batch metadata are read, plus the CRC pass: no
  column is decoded. A request that fails any of it is answered with the non-retriable
  `INVALID_COLUMN_GROUP_RECORDS` (error 98, `InvalidColumnGroupRecordsException`) naming the
  batch and the reason; nothing of the request is written for that bucket and EWM_g does not
  move. The writer fails the call and what is buffered behind it, without sending it again.
  Not detected: a batch whose columns have the same Arrow layout as the group's but other types
  (an Arrow record batch does not carry types: a one-STRING group accepts a one-BYTES batch),
  and buffers that are intact but hold invalid values. Measured cost per batch on the append
  path: about 0.3 microseconds plus the CRC pass, about 85 nanoseconds per KiB (18 microseconds
  for a 212 KB batch, 70 for 843 KB), on the request thread before the tablet lock is taken.
- A follower checks the size and the CRC of every group batch it is about to append, as it does
  for base batches (`LogTablet.appendColumnsAsFollower`): a corrupt batch throws
  `CorruptRecordException`, nothing of that group's part of the response is appended, the
  fetcher logs it and fetches from the same cursor again; the base rows of the response are
  kept. A follower does not repeat the leader's schema and shape checks.
- The "log storage start offset" is the minimum of the local and the remote log start offsets
  (upstream's `LogTablet.logStartOffsetExcludingLake()`, which answers the remote start when
  the local log is empty). The lake start offset is not part of it: a lake-enabled
  table reports a `logStartOffset()` that may be far below what the log still holds, and those
  rows cannot be enriched. Offsets below the log storage start are trivially complete and the
  leader, and only the leader, advances the group log to it. Base rows that are tiered and
  deleted locally are still above it, so late enrichment of tiered offsets is accepted.
- That advance is lazy: it happens inside `appendColumns` only. Between appends the group log
  keeps rows below the log storage start (nothing reads them: readers and `listOffsets` use
  max(CEW_g, log storage start)).
- `acks=0` is rejected by the RPC with `InvalidRequiredAcksException`. `ColumnGroupWriter` sends
  every request with `acks=all` and does not read `client.writer.acks`, which governs base
  appends only: without the response it could neither keep the order nor resynchronise, and a
  row acknowledged by the leader alone can be lost on failover and leave a gap.
- Bucket rescaling. `ALTER TABLE ... SET ('bucket.num')` applies to partitions created later; an
  existing partition keeps its count, so the bucket of an `appendColumns` call always belongs
  to one fixed layout. `PbProduceLogColumnsReqForBucket` carries `routing_bucket_count = 5`, the
  count of that layout as the client's metadata has it, and `TabletService.produceLogColumns`
  checks it per bucket where a base append is checked (`ReplicaManager.validateRoutingBucketCount`):
  a wrong count, or none once the table's bucket count was changed, is answered with
  `INVALID_BUCKET_ROUTING` for that bucket and the other buckets of the request are applied.
  `ColumnGroupWriter` fills the count from the cluster metadata and fetches the metadata first
  when it has no count for the table or partition. A rejected request applied nothing and is sent once more: a base
  append that is rejected recomputes the bucket of its rows, but here the caller named the
  bucket as part of the position of the rows, so the writer fetches the metadata again and
  sends the same batch with the refreshed count. A second rejection fails the batch and what is
  buffered behind it (`InvalidBucketRoutingException`). The refresh blocks and runs on the
  writer's sender thread. `listOffsets` with a column group is checked by the
  request-level count of a plain `listOffsets` (the check runs before the group is looked at;
  there is no client API for it yet), and a reader's fetch carries the count per bucket as for
  any table.
- `acks=1` answers after the leader's append. `acks=all` answers once CEW_g has passed the last
  row of the batch (a `DelayedWrite` on the existing purgatory, timing out with
  `REQUEST_TIME_OUT`); this also holds for a duplicate of rows that are appended but not yet
  committed. `appendColumns` checks min-ISR like a base append.

### Client writer

`ColumnGroupWriter` (one per table and `WriterClient`) batches rows per (bucket, column group),
called a stream below.

- **What a result means: the first write of an offset wins.** A successful result says that
  the rows at the offsets of the call are committed, not that they hold the values of the call.
  Rows the leader already holds are never overwritten and never compared with what is sent: a
  batch wholly below the group log end is acknowledged unwritten, and a straddling batch is cut
  by the writer whoever wrote the rows below the end. Replay after a restart depends on both (a
  restored job resends from the committed watermark, which is below the leader's log end), so a
  second writer of the same bucket and group is not told that its rows were not the ones
  stored. A failed call has an unknown outcome: none, some or all of its rows may be written.
- **Batches.** A call appends its rows, in order, to the open batch of its stream: an Arrow log
  record batch of the group's row type, encoded as the rows arrive (the caller may reuse its row
  objects). A batch is sealed when the Arrow writer reports `client.writer.batch-size` reached
  (capped at `client.writer.request-max-size`), when `client.writer.batch-timeout` has passed
  since its first row, or on `flush()` and `close()`. With a batch timeout of 0 every call is
  sealed when it returns. A call larger than the batch size is split into several batches
  (before the writer batched, a call was one batch of up to the request size). A call may span batches; its future completes with the result of the
  batch that holds its last row, on the sender thread.
- **Contiguity.** A call has to start at the offset after the last row buffered for its stream.
  If it does not while rows are open, queued or in flight, the call alone fails with
  `InvalidColumnGroupOffsetException` carrying the offset the writer expects. If nothing is
  pending, it starts a new sequence at its offset and the leader validates it, so a replay of
  acknowledged rows is still acknowledged by the leader as a duplicate.
- **Order.** One request per stream is in flight; the next batch is sent when the response of
  the one before was handled. One request carries one batch of one stream.
- **A request on the wire when its stream fails.** When a stream fails for another reason than
  the response of its request (a row that cannot be encoded, a sender task that throws), the
  request stays on the wire and nobody knows whether the leader applied it. Calls that arrive
  afterwards are accepted and buffered as a new sequence, in order, but nothing of the stream
  is sent until the response, the failure or the deadline of that request has arrived. The
  first batch of the new sequence is then judged by the leader against what it holds:
  acknowledged, cut or appended by the normal rules.
- **Request deadline.** The RPC client does not fail a request that gets no response
  (`ServerConnection` keeps it in `inflightRequests` without a timer and fails it only when
  the connection closes, which an idle connection does after `netty.connection.max-idle-time`,
  10 minutes by default), so each request gets a deadline of `client.request-timeout` on the sender's timer.
  Expiry is a retriable `TimeoutException`: metadata refresh, backoff, resend, within the bound
  of retries. A response that arrives after the deadline is ignored. The server is given the
  same value as the `acks=all` wait, so the two can fire together; both are retriable.
- **Outcomes.**
  - `INVALID_COLUMN_GROUP_OFFSET` with an expected offset inside the batch: the leader already
    holds the first rows. The writer reads back its own batch, encodes the rows from the
    expected offset on and sends them. The calls of the dropped rows complete with the
    acknowledgement of the rest, not before: under `acks=all` that is what says they are
    committed. (A batch the leader holds entirely is not rejected by the leader but
    acknowledged, which is what a resend after a lost acknowledgement gets.)
  - `INVALID_COLUMN_GROUP_OFFSET` with an expected offset before the batch: a gap. The batch,
    everything queued behind it and the open batch of the stream fail with the exception, and
    the stream forgets its position.
  - Retriable errors (`NotLeaderOrFollower`, no leader, network failure, request timeout, not
    enough replicas, `COLUMN_GROUP_SOURCE_NOT_COMMITTED`, also a failure to find the leader's
    gateway): the metadata of the table or partition is fetched again (not for "not committed")
    and the same batch is sent after a backoff that doubles from `client.writer.retry-backoff`
    to `client.writer.retry-backoff-max`. The resend is safe without a writer id or batch
    sequence because the request names its offsets. A batch is retried at most
    `client.writer.retries` times and only until `client.request-timeout` has passed since its
    first failure: the client has no delivery timeout, and with the default number of retries a
    batch that cannot succeed (rows beyond the base high watermark) would be retried for ever.
  - `INVALID_BUCKET_ROUTING`: see Writes; sent once more, then failed.
  - Anything else, including `COLUMN_GROUP_SOURCE_OFFSET_TRUNCATED` and a failure to encode:
    the batch and everything behind it in the stream fail, and the next call starts a new
    sequence.
- **Threads.** Two daemon threads per `ColumnGroupWriter`. The sender thread sends the
  batches, handles the responses (handed over from the network thread) and runs the timers; it
  reads only cached metadata. The metadata thread runs the blocking metadata refreshes: the
  batch that needs one (no leader or no bucket count in the cache, a retriable failure, a
  rejected bucket count) is parked with its stream until the refresh returns, while the other
  streams go on sending, sealing and completing. Refreshes of one writer run one after another,
  so a second stream that needs one waits behind a refresh that hangs. Known limit: encoding
  and sealing by size happen on the caller's thread under the writer's one, table-wide lock.
- **Streams.** The entry of a stream is removed when nothing of it is open, queued or on the
  wire; the next call for it starts a new sequence, as it would have on the idle entry.
- **Flush and close.** `TableWriter.flush()` reaches `WriterClient.flush()`, which seals and
  sends the column-group batches of all its tables, flushes the base accumulator and then waits
  for both. `WriterClient.close(timeout)` has one deadline for everything: all column-group
  writers and the base sender start sending what they hold, the column-group writers are
  waited for together, the base sender gets what is left of the timeout. Then the writers fail
  what is still pending and stop their threads. After close has taken the writers none is
  created or handed out. A writer releases its Arrow pools and allocator only when its sender
  thread has stopped; if that takes more than 10 s it logs and leaks them instead of freeing
  them under a running task. Callers blocked for buffer memory fail with
  `IllegalStateException` when the writer closes.
- **Table created again, schema changed.** A writer is bound to the table id and schema id it
  was created with. `WriterClient.getOrCreateColumnGroupWriter` replaces the writer of a path
  when the `TableInfo` passed in has a newer table id or schema id: the old writer is flushed
  (bounded by `client.request-timeout`) and closed, a new one is created. An `AppendWriter`
  that still holds the old writer gets `IllegalStateException` from `appendColumns`; one opened
  from an older table handle after the replacement is refused with `IllegalStateException`, so
  that two handles cannot replace each other's writer in turn. So any schema change of the
  table (not only one that touches a column group) closes the column-group writer of running
  `AppendWriter`s as soon as a writer of a newly opened handle appends columns; they have to
  be created again from a newly opened table. Without a new handle nothing changes: the old
  writer goes on with the schema id it has.
- **Errors of `appendColumns`.** Thrown from the call: `UnknownColumnGroupException`,
  `IllegalArgumentException` (no rows, negative offset, wrong number of fields),
  `IllegalStateException` (closed, or outdated table handle), `BufferExhaustedException`.
  Through the future: everything else, including a call that does not continue the pending
  rows, a row that cannot be encoded and every server error. A call that spans batches fails
  as a whole when a later batch fails, although rows of its earlier batches may be committed.
- **Memory.** The bytes of open, queued and in-flight batches of one `ColumnGroupWriter` are
  bounded by `client.writer.buffer.memory-size` (a separate budget of that size per table, not
  the base writer's pool). A call that finds the bound reached seals and sends the open batches
  and blocks, for at most `client.writer.buffer.wait-timeout` (then `BufferExhaustedException`).
  The check is made once per call, before any of its rows is buffered, so the bound can be
  exceeded by the rows of one call. The Arrow vectors of open batches are accounted by their
  estimated serialized size.

### Replication

- A follower sends, with every bucket it fetches, its EWM_g for each column group of the table.
  The leader answers with the group batches from that cursor up to its own EWM_g (not gated by any
  reader rule, bounded by the per-bucket fetch size per group), its CEW_g, and its group log start
  and end offsets.
- The follower appends the batches as they are (no offset assignment, contiguity checked), never
  beyond its own base log end, and sets its local CEW_g to min(leader CEW_g, local EWM_g). If its
  group log ends beyond the leader's it truncates down to the leader's end. Its group log start
  only moves to the start the leader reports; a follower never applies the retention rule from
  its own view of the log start offset. A batch that does not line up first drops the rows
  above the follower's own CEW_g; if there are none (or the watermark is at the group start)
  the whole group log is dropped and replicates again from the leader's start.
- CEW_g on the leader is the minimum of EWM_g over the leader and the maximal ISR. A follower
  that has not reported in the current leader epoch counts as 0. CEW_g never moves backwards.
- ISR: how far enrichment is behind the base log never affects the ISR. Replication lag of a
  group between replicas does, like base replication lag: a follower that has not held every
  group up to the leader's EWM_g for longer than `log.replica.max-lag-time` is removed, and a
  replica is only (re)admitted when it holds every group up to CEW_g, in addition to the base
  rule. A follower that reports less than CEW_g for some group in two fetches in a row is
  removed at the next ISR check without waiting for the lag time (one such fetch is normal
  right after a leader change).
- CEW_g is checkpointed with the base high watermark, in `column-group-high-watermark-checkpoint`
  per data directory, and seeded from it (default 0, capped at the local EWM_g) when the replica
  is created. A new leader seeds nothing from its local EWM_g: it keeps its last known CEW_g
  until the in-sync followers have reported. The base checkpoint is written first; a failure of
  the group checkpoint is logged and does not fail it. The file is only created once a column
  group exists, and an unreadable file is treated as empty (watermarks restart from 0 and are
  re-established by the followers' fetches).
- Durability of group segments follows the base log: when a group segment rolls, its flush is
  scheduled on the log scheduler (as for a rolled base segment), and the active one is flushed
  whenever the base log is flushed (base segment roll, clean shutdown). No fsync runs under the
  tablet lock. A group that fails to flush is logged and does not stop the base flush. The base log has no periodic flush and does not flush when the recovery point is
  checkpointed, so neither do group logs. There is no recovery point for group logs: after an
  unclean shutdown every group segment is recovered (torn tail cut, indexes rebuilt), a segment
  that lost rows ends the group log (later segments are deleted, the rows replicate again or
  are appended again), and every group log is truncated to the recovered base log end.
- Truncation: when the base log truncates, group logs truncate with it. On becoming follower each
  group log is truncated to its own CEW_g. On becoming leader each group log is truncated to
  min(EWM_g, base log end). When a follower's base log restarts at the leader's local start
  offset, its group logs are not moved forward.

### Reads

- Reads whose projection touches no group read to HW, byte for byte as before. Reads touching
  groups are clamped at the smallest CEW_g among them, where the CEW_g exposed to readers and to
  `listOffsets` is max(CEW_g, log storage start offset), computed on the leader.
- A response for a bucket covers one common offset range (`ColumnGroupReads`). Its end E is the
  smallest offset any touched stream reaches within the per-bucket byte budget and the ceiling.
  The base read ships no batch that lies wholly at or beyond E and the groups ship no batch that
  lies wholly beyond the last base row shipped (whole batches only, at least one base batch).
  The client stops where the shortest stream ends and fetches again from there.
- Per-stream cursor: every batch of every stream (the base log and each touched group) is
  shipped and decoded once, whichever stream is the wide one. Batches are never split and the
  batches of the streams do not line up, so a response usually leaves the reader with the rest
  of one batch of every stream but the shortest. The reader keeps those rows (`RetainedRows`)
  and its next fetch of the bucket says, per stream, where its rows end: `fetch_offset` p is the
  next row to emit, `base_held_end_offset` = X means "I hold every base row in [p, X)", and an
  entry (group g, Y) in `column_groups_held` means "I hold every row of g in [p, Y)". The
  leader reads each stream from where the reader's rows of it end (from p for a stream without
  an entry), so a response is base-only, group-only or mixed. Its range ends at the smallest
  offset that any stream reaches with what the reader holds plus what the response carries; a
  stream ships no batch that starts beyond that range.
- A reader's held rows and a follower's group cursors are separate request fields, because
  they are not the same kind of statement: a follower's entry (`column_group_fetches = 6`)
  feeds CEW_g and the group's replication state, a reader's (`column_groups_held = 8`, and
  `base_held_end_offset = 7`) is a hint that can at worst cause rows to be sent again. The
  server reads each only from its sender (`ColumnGroupRpcMessageUtils.toFetchReqInfo`): fields 7
  and 8 are ignored on a follower fetch and field 6 on a client fetch, also when a request
  carries both.
- What a reader says it holds is believed only when plausible, per stream: log storage start
  <= p < held end, held end <= what is committed for that stream (the high watermark for the
  base log, CEW_g for a group), the fetch is answered from the local log, and the projection
  touches the group. A claim that fails is ignored for that stream, which is then read from p.
  If every stream is claimed, nothing is believed (a reader emits rows until one stream runs
  out, so it never holds rows of all of them). A wrong claim can therefore only cause rows to
  be sent again; the stitch is by offset, so it cannot produce a wrong row. Below the log
  storage start the fetch gets the usual out-of-range answer whatever is claimed.
- The client drops retained rows on: a position change (seek, re-subscribe, an assignment from
  a committed offset or a completed offset reset), unsubscribe, a
  different leader for the bucket, an error or a failed request for the bucket, a response
  answered from remote storage, a response for a request that did not announce them, close.
  It keeps them when a response brings no records at all and no filtered end offset (reader at
  the watermark). The reader announces a group as held only if its rows start exactly at the
  position (`ColumnGroupStitcher.retain`).
- Record batch filter. The filter of a reader is decided on base batches, whose statistics
  only cover default-group columns: the server moves the predicate onto the base row
  (`ColumnGroupReads.toBasePredicate`), and a predicate that uses a column of a column group
  is not pushed down at all (nothing is filtered; filtering by row is the reader's job as for
  any record batch filter). The writer collects statistics for the configured default-group
  columns, keyed by position in the base row. A response that carries no records but a
  filtered end offset F moves the reader to F: held rows below F are dropped, held group rows
  from F on stay. The server answers such a fetch at once and does not count it as "returned
  nothing" (`DelayedFetchLog`).
- A filtered read never goes beyond the end of the range a response covers. Upstream main
  now bounds the scan in `LocalLog.read` itself (it stops before a segment that starts at or
  beyond the max offset of the read and answers a filtered end offset at most there); the bound
  this proof of concept had added to that loop was dropped in the merge in favour of it. The
  max offset of a column-group read is the end of the batch that holds the last offset of the
  range (`LogTablet.readWithUpperBound`), so F can exceed CEW_g by less than one base batch (a
  batch is evaluated as a whole); a reader moved there waits and is woken when CEW_g passes its
  position. As a second line the client refuses a response whose base records go on behind a
  gap at or beyond the smallest group watermark the same response reports (`CompletedFetch`, a
  `FetchException`, the position does not move); a filtered end offset that is too large
  cannot be detected by the client.
- With a filter the base log is read first (`ColumnGroupReads.readFiltered`), up to the
  smallest CEW_g, and the filtered read reports the offset ranges of the batches that passed
  (`FetchDataInfo.getIncludedOffsetRanges`). Of each touched group only the batches are sent
  that hold a row of one of those ranges or of the base rows the reader holds
  (`readNeeded`), from where the reader's rows of the group end; nothing of a group is read
  for the offsets the filter dropped, and a run of dropped batches is crossed by the filtered
  scan of the base log alone, as for a table without groups. (Before, the range of a response
  was set by a group read from the reader's position within the fetch size, made before the
  base read: the group was sent for everything in that range, and a filtered run was crossed
  in steps of what a fetch can carry of the group.) If a group cannot supply, within its byte
  budget, the rows for everything the base read returned, the base log is read a second time
  up to the first offset that lacks a group row, so that what the reader is left holding of
  the base log is the rest of one batch, as without a filter. A group stream therefore has
  gaps; the reader announces rows as held only from an offset behind the last gap
  (`HeldBatches.lastRunStart`), for the group streams and for the base log alike, and drops
  them otherwise. Reads without a filter take the unchanged path.
- The bytes-out metrics of a fetch (table and user bytes out for readers, replication bytes
  out for followers) include the column-group records sent with the base records.
- Memory. While a fetch is being read its batches are read in place from the response buffer,
  as for a plain reader. What is left when the fetch ends is detached from the response
  (`HeldBatches.detach`), so nothing held between fetches keeps a response buffer alive
  (`LogScannerStatus.retainRows` rejects state that still reads from a response): the batch
  that is being read stays open as it is when its records were decoded into memory of the
  read context (`BufferIndependentRecords`: append-only Arrow batches, compressed or not; the
  Arrow body is read into allocator memory when the batch is opened), and only its header is
  kept; batches that were not opened yet, and an open batch that still reads the response
  (change types, other formats), are copied to the heap once, the latter is opened again. The
  bound between fetches is, per bucket, the decoded vectors of one batch per stream in the
  bucket's read contexts plus the wire bytes of batches not opened yet, of which there are at
  most one per stream: every stream ships only batches that start within the range the reader
  can emit, so only the last batch of a stream can reach beyond it. Measured in
  `ColumnGroupHeldRowsITCase`: reading 100,000 wide-base rows against two 50,000-row shadow
  batches (168,192 bytes on the wire each), no wire bytes are held, both streams are received
  exactly once (100,000 rows each), and the read contexts of the bucket hold 864,384 bytes of
  decoded vectors at most (sampled after every poll and asserted against the bytes of one
  decoded batch of each stream, which is the same number; `RetainedRowsTest` asserts the same
  bound per stream after every fetch and that nothing stays allocated at the end). `ColumnGroupReadStats` reports held rows,
  held wire bytes and the bytes allocated by the per-bucket read contexts.
- Batches stay decoded between fetches, and a `LogRecordReadContext` decodes every Arrow batch
  into the one vector root it owns. With column groups projected the client therefore uses,
  for fetches answered from the server's log, read contexts per bucket: one for the base log
  and one per touched group (`LogFetcher.BucketContexts`). A projection that touches no group
  does not: it uses one table-level context over the base row, as a table without groups. They are closed when the bucket is
  no longer subscribed and has nothing buffered (checked when the next fetch is prepared, so
  that a fetch still being read is not cut off), and on unregister and close. There is no
  table-level context for server-sent records of such a table any more; the table-level ones
  that remain serve remote segments.
- The server never sends a reader a group batch with a row at or beyond that group's CEW_g
  (`ColumnGroupReads.readBelow`); the watermark falls on batch boundaries, and if it ever does
  not the read stops before the batch and logs it, once per watermark value. The client does
  not clamp.
- A reader that is at its ceiling while the base log has rows beyond it waits in the fetch
  purgatory (`DelayedFetchLog`) up to its max wait, and is completed when a CEW_g advances and
  a read would then return rows of every touched group (being below the ceiling is not enough),
  at once when the replica stops being leader, and with the out-of-range answer when the log
  storage start offset passes it (unless the offset is in the lake: such a fetch is answered
  empty, and it waits out its max wait like a reader of a plain table in that state); this
  includes a reader whose base range is in remote storage. The touched groups of a parked fetch
  are planned once and cached with it.
- When the base range of such a read is only in remote storage, the response carries the remote
  segment descriptor and, inline, the touched groups' rows for one common range from the fetch
  offset (bounded by the smallest watermark and the fetch size). The client stitches them onto
  the downloaded base segment, stops where the inline group rows end and fetches again from
  there. At or beyond the watermark the response is empty, with no remote segment. Nothing is
  held on this path (nothing is retained from a remote segment, and what a request announces
  is ignored).
- A projection with only group columns carries the first base column so the fetch advances.
- `listOffsets(LATEST)` returns the base high watermark for every caller. With `column_group` set
  it returns CEW_g (leader only); `LEADER_END_OFFSET_SNAPSHOT` returns EWM_g.

### VARIANT columns

- A VARIANT column works in the default group and in a column group; the rows are stitched by
  the same getters as any other type and the values are copied out of the batch.
- Top-level field projection (`ScanProjection.variantField`, `column:field[::TYPE]`) is done by
  the reader on the stitched row, for a column of either kind. The field hints the reader sends
  with a fetch only let the server leave out shredded fields nobody asked for; they name
  columns by their position in the table row. For a table with column groups the server moves
  the hints for default-group columns to positions in the base row
  (`ColumnGroupFetchPlan.baseVariantFields`), like the projection and the filter predicate, and
  leaves out the hints for columns of a column group. A hint for a column the table does not
  have is rejected as before.
- Shredding (`client.writer.variant.shredding.enabled`) applies to the VARIANT columns of the
  default group: the writer tracks them by their position in the base row
  (`VariantShreddingManager.forTable(tableInfo, physicalRowType)`) and writes base batches with
  the inferred layout. Rows of a column group are never shredded: `ColumnGroupWriter` writes
  plain Arrow batches, and no layout is inferred for a VARIANT column of a column group.

### Tiering

- Remote tiering and local deletion of base segments do not look at any column group state.
- Group segments are not tiered and are not deleted locally; the only removal is the leader
  advancing a group log to the log storage start offset (lazily, see Writes).

## Running the tests

```bash
./mvnw -o install -DskipTests -pl fluss-common,fluss-rpc,fluss-server,fluss-client
./mvnw -o test -pl fluss-server -Dtest='ColumnGroup*Test'
./mvnw -o test -pl fluss-client -Dtest='ColumnGroup*ITCase,ColumnGroup*Test,RetainedRowsTest' \
    -DfailIfNoTests=false
```

The first build of a module set after the merge needs its dependencies built too (version
1.1-SNAPSHOT): drop `-o` and add `-am` once. The test commands run 93 (server) and 114 (client)
tests. When a dependency changed but a module's own tests did not, delete that module's
`target/test-classes` first: the incremental compiler does not notice, and stale test classes
fail at run time with `NoSuchMethodError`.

The column-group tests set `server.data-disk.write-limit-ratio` to 1.0 themselves, so they do
not fail with `DiskWriteLockedException` on a disk that is more than 85% full.

## Not in this proof of concept

- **Remote tiering of group segments (rest of WP4).** Group rows exist only on the replicas'
  local disks. Mixed-sourcing reads re-download the remote base segment each time the inline
  group rows of one response are used up, and only the first remote segment of a response is
  used when groups are projected.
- **Leader epochs on group logs.** As for the base log, a diverging group tail is only detected
  when batches do not line up. A follower's CEW_g trails the leader's by one fetch. What holds
  on a clean failover to an ISR member: the new leader keeps its group log, so no row below the
  old CEW_g is lost and no row above it is visible; but the visible CEW_g restarts from the new
  leader's own (possibly lower) watermark and readers beyond it wait until one fetch round of
  the ISR restores it. What does not hold: a follower that truncated to its trailing CEW_g and
  is elected before it re-fetched (a second failover inside that window) can hold less than
  the CEW_g readers were served (`testFailoverWhileFollowerHighWatermarkTrails`).
- **Group segment retention**, group log size in quotas and metrics.
- Lake tiering changes (WP5) and the Flink connector (WP6).
- **Rest of the client writer (WP7).** Batches of several buckets of one leader are not
  coalesced into one request: one request carries one batch of one bucket and group. There is
  one lock per table, and rows are encoded under it on the caller's thread (known limit); one
  sender thread and one metadata thread per table. The timers run on the wall clock (no
  injectable clock). No delivery timeout (see Client writer for the bound
  used instead) and no metrics. A stream whose batch failed is reset; the writer does not
  re-read anything, the caller (in Flink: the job, by restarting) has to supply the rows again.
  A call whose rows were partly acknowledged before a later batch of it failed is reported as
  failed as a whole.
- Fetch responses are not bounded as a whole: each touched group may add up to the per-bucket
  fetch size on top of the base records, for readers and for followers.
- A parked group reader is woken when the log storage start offset moves through a
  `notifyRemoteLogOffsets` request, but not when the leader's own tiering task moves it
  (`LogTieringTask`); there it runs into its max wait. Not covered by a test.
- No recovery point for group logs: unclean recovery reads every group segment.
- Rows are not held when the base rows come from remote storage: the remote segment is
  downloaded again each time the inline group rows of one response are used up, and a group
  batch that reaches beyond a response is sent again.
- What is held of an open batch are its decoded Arrow vectors, in the allocator of the bucket's
  read context, until the batch is used up; they are several times the wire size of the batch
  and are not bounded by a budget.
- Statistics for columns of column groups are not collected, so a filter on such a column
  drops nothing.
- With a filter and the base range in remote storage, the group rows are still sent for one
  common range from the fetch offset (the remote path is unchanged), and the reader's count of
  base rows received does not include rows read from remote segments.
- Shredding of VARIANT columns that live in a column group, and pruning of anything in a group
  batch by Variant field hints.
- `listOffsets` with a column group has no client API.
- Projection of a subset of a group's columns on the server (all group columns are shipped; the
  client selects) and Arrow-batch polling on projections touching groups.

## Merge with upstream main

The branch was merged with `apache/fluss` main at `438f3679b` (625 commits, 25 files with
conflicts). What the merge changed in the proof of concept:

- **Numbers.** Upstream took the numbers the proof of concept used, so its own moved (never
  upstream's): `ApiKeys.PRODUCE_LOG_COLUMNS` 1065 to 1086; `Errors`
  `INVALID_COLUMN_GROUP_OFFSET` 74 to 93, `COLUMN_GROUP_SOURCE_OFFSET_TRUNCATED` 75 to 94,
  `UNKNOWN_COLUMN_GROUP` 76 to 95, `INVALID_COLUMN_GROUP_CONFIG` 77 to 96,
  `COLUMN_GROUP_SOURCE_NOT_COMMITTED` 78 to 97; `ListOffsetsRequest.column_group` 7 to 8;
  `PbFetchLogReqForBucket.column_group_fetches` 5 to 6, `base_held_end_offset` 6 to 7,
  `column_groups_held` 7 to 8; `PbFetchLogRespForBucket.column_groups` 10 to 13.
- **Upstream's in place of the proof of concept's.** The bound on the filtered scan in
  `LocalLog.read` (upstream added one; `higherSegmentBelow` is gone) and
  `LogTablet.logStartOffsetExcludingLake()` in place of `logStorageStartOffset()`.
- **Renamed.** Upstream added `LogTablet.read(..., long endOffset)`, which bounds a read at an
  exact offset and has the signature of the proof of concept's bounded read, which rounds the
  bound up to the end of the batch. The latter is now `LogTablet.readWithUpperBound`; reads
  touching column groups, with or without a filter, use it.
- **Moved.** `ReplicaManager` and `ServerRpcMessageUtils` are at the 3000-line limit upstream
  (2995 and 2992 lines), so the column-group code they held is in `ColumnGroupReplicaSupport`
  and `ColumnGroupRpcMessageUtils`. `ReplicaManager` still exceeds the limit with the calls
  alone (3082 lines) and has a `FileLength` suppression in `tools/maven/suppressions.xml`.
- **New upstream features and column groups.**
  - Variant shredding and bucket rescaling: see "VARIANT columns" and "Bucket rescaling" under
    the contract.
  - Sync index watermark reads apply to primary key tables only and do not meet column groups.
  - Consumer groups and offset resets: the client drops retained rows when a bucket is
    assigned from a committed offset and when an offset reset completes.
  - The client classifies a failure while stitching like any other failure to read a batch
    (upstream's `LogDecodeException` handling).
  - The test base classes now create a `TabletServerMetricGroup` per test; tests read counters
    from `replicaManager.getServerMetricGroup()`.
