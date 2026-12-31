# FIP-45: Log Enrichment via Append Columns (revision 2, draft)

| Field | Value |
|---|---|
| Status | Under discussion (revised after dev@ review) |
| Author | Keith Lee |
| Discussion thread | https://lists.apache.org/thread/ngl30v1zwvl4w44cmwkoydnysl7r1ypq |
| Previous revision | Wiki page 430407825, version 13 (2026-06-15) |
| POC | https://github.com/leekeiabstraction/fluss/tree/fip45-v2-shadow-log; replaces the revision 1 branch `option02-lateMaterialized` |

## Changes since revision 1

Revision 1 was reviewed on dev@ by Zhe Wang, Giannis Polyzos, Anton Borisov and Lorenzo
Affetti. The consumer contract is unchanged: a reader that projects a column of group `g`
never sees a row before that group's value for the row is durable. Everything underneath
that contract changed.

| Reviewer point | Revision 1 | Revision 2 |
|---|---|---|
| Server merge-on-read re-encodes every batch; zero-copy lost (Giannis, Anton) | `EnrichmentMerger` rebuilt each base batch row by row | The server never re-encodes. Base bytes and group bytes are both served as file slices; the client joins rows by offset. |
| Re-encode drops batch metadata such as `commitTimestamp` (Giannis, Anton) | Merged batches carried a new header | The base batch reaches the client untouched, so every header field survives by construction. |
| Per-row `OffsetIndex` slots: 2^31 overflow, quadratic walk (Giannis) | `EnrichmentSegment` with a custom index | A column group has its own log (the *column group log*): ordinary log segments whose batch base offset is the base-log offset they fill. Standard sparse index, standard rolling. |
| Watermark convention unclear at offset 0 (Giannis, Anton) | EWM documented as "starts at -1", checked as `EWM + 1` | There is no separate watermark. The position is the column group log's end offset, written `LEO_g` here: exclusive, starts at 0, as for any log. (Revision 1's EWM.) |
| New leader seeds CEW from its own local EWM: over-claim and regression (Anton) | In-memory CEW, seeded on promotion | The committed position is the column group log's high watermark, written `HW_g` here (revision 1's CEW): min over ISR, propagated to followers, checkpointed, never seeded from a local end offset. ISR re-admission and follower truncation are made group-aware so the HW argument actually holds. |
| A stalled enrichment job pins base segments on local disk; relief mechanisms delete the base that late enrichment needs (Giannis, Anton) | Base tiering gated on all groups | Base tiering is not gated on enrichment at all. `appendColumns` does not need the base rows on local disk. What a stalled group still holds back is stated under *Limits of failure isolation*. |
| `listOffsets(LATEST)` returned CEW to every caller (Anton) | CEW | HW, as for any log table. A caller that wants a column group's high watermark asks for it by name. |
| Proxy sink table with `enrichment.target` is awkward; could the connector handle `_bucket`/`_offset` itself? (Lorenzo) | A write-only table the user creates per job | Partly. No DDL per job: the catalog provides a source view (`$pending`) and a sink view (`$enrich`) per group. The DataStream API hides the position completely. Streaming SQL cannot, and carries it as one opaque column; inserting into the base table with an option was tried and does not work in Flink, for reasons listed under *Flink integration*. Hiding it in SQL through `UPDATE` needs changes in Flink and is out of scope. |
| Who enforces one writer per (bucket, group)? (Lorenzo) | Unspecified | Nothing enforces it, and nothing needs to for correctness: the server accepts only the next offset, so writers cannot corrupt a group; the client writer owns ordering and the connector owns routing. One logical writer per group is a documented requirement. See *Writer model*. |
| Compare with primary-key partial update; scope to log tables (Lorenzo, Anton) | Not discussed | New section *Relationship to primary-key partial update*: what each is for. This FIP covers log tables only. |
| Literal-only enrichment SELECT emits zero rows (Zhe) | Documented caveat | Cannot happen: the enrichment source never projects the group it feeds and always reads a base column. |
| Column group name format (Zhe) | Unspecified | Same rules as table names, at most 64 characters. See *Column group names*. |
| Motivation should lead with pipeline coupling (Lorenzo) | Led with storage cost | Reordered. |

## Motivation

A common enrichment pipeline on Fluss today:

```
producer ──▶ log table A ──▶ Flink job (enrichment) ──▶ log table B ──▶ consumers
```

Table B holds every column of A plus the enrichment columns. This has two costs.

**Pipeline coupling.** Every consumer of B waits for the enrichment job, including consumers
that only need A's columns but read B because that is where the complete row lives. A slow
GeoIP lookup or a stalled embedding job delays all of them. Adding a second enrichment (risk
scoring, say) means either a third table or a wider job whose slowest stage sets the pace for
everything. Consumers cannot choose to wait only for the enrichment they use.

**Duplication.** If A has 50 columns and enrichment adds 3, the 50 base columns are stored,
replicated, tiered and fetched twice.

Existing workarounds move the problem. An overlay table keyed by offset avoids duplication
but gives the system no notion of "is the overlay caught up?", so each consumer handles
missing rows. Lookup joins at read time push the same question to every consumer and add a
per-row dependency. A materialized table is table B again with a SQL definition.

This FIP lets the enrichment job write its columns back to table A at the offsets it read:

```
producer ──▶ log table A ──▶ consumers
               │     ▲
     scan base │     │ appendColumns(group, offset, values)
               ▼     │
             enrichment job
```

Base columns are stored once. Each consumer's projection decides what it waits for: a
projection of base columns reads to the high watermark exactly as today and is unaffected by
any enrichment job; a projection that includes a column of group `g` reads only as far as `g`
has been durably filled. The system, not the consumer, answers "is enrichment caught up?".

Lakehouse formats are converging on the same primitive for batch data (Iceberg column
updates, Paimon data evolution, Hudi RFC-80 column families, Lance fragment column files).
This FIP is the streaming-log counterpart.

### Goals

1. **No duplication.** Base and enrichment columns share offsets; each is stored once.
2. **Strict read consistency.** A reader that projects a column of group `g` never observes a
   row whose `g` values have not been durably written. A null in such a column means the
   enrichment job wrote null.
3. **Failure isolation in the log.** A stalled enrichment job delays only log readers of its
   group. It does not delay base readers or other groups, does not affect base replication or
   base tiering, and does not pin base data on local disk. The cases that are not isolated
   are listed under *Limits of failure isolation*.
4. **Composability.** Independent jobs fill different groups at different cadences.
5. **Unchanged cost for unchanged workloads.** A table without column groups, and a base-only
   read of a table with them, take today's code path byte for byte.

### Non-goals

- Primary-key tables. See *Relationship to primary-key partial update*.
- Reads that expose partial rows (best effort, null until filled, timeout to null).
- In-place correction of committed enrichment. A group is append-only like the log it
  extends.
- Adding a group to an existing table, and adding a column to an existing group. Groups are
  declared at `CREATE TABLE` in this FIP. See *Schema evolution* for why and for the two
  candidate semantics of a later addition.
- Reads and writes of tables with column groups from clients other than the Java client in
  the first release. See *Compatibility*.

### Relationship to primary-key partial update

Fluss already lets several writers fill different columns of one row on a primary-key table
through partial update. A column group does the same job for a log table. The two are
addressed differently and suit different data, and this FIP adds the second without
replacing the first.

**Partial update on a primary-key table** addresses a row by its key. A write names a subset
of columns, the server merges it into the current row and emits a changelog record. That
gives it properties a column group does not have:

- A writer can fill its columns at any time and in any order; nothing has to be written for
  every row, and no writer waits for another.
- A value can be corrected or overwritten later, and sequence groups resolve writes that
  arrive out of order.
- The latest state of a row is available by point lookup, and downstream consumers receive
  the changes as a changelog.
- Any number of independent writers work without coordination.

It is the right tool for an entity whose state is assembled from several sources over time:
a customer profile, an order with its payment and shipment, a device with its latest status.

**A column group on a log table** addresses a row by its offset. A write appends the group's
values for the next rows of a bucket. That gives it a different set of properties:

- The table stays an append-only log. Each row has one offset, appears to a consumer once,
  complete, and in its original order; there is no second record and no changelog to
  interpret.
- No key is needed, so it applies to event data that has no natural key.
- Reads stay log reads: file slices from the server, no state store and no lookup on the
  write path, and readers of the base columns are not affected by enrichment at all.

It is the right tool for an immutable stream of events to which derived columns are added
once: a geo lookup on an access log, a model score on a transaction event, a classification
on a message.

The same properties are also its limits, and they are exactly what partial update does
better: a group's value cannot be corrected once written, every row must be given a value
(see *Completeness contract*), and a group has one logical writer.

| | Primary-key table with partial update | Log table with column groups |
|---|---|---|
| Row address | Key | Offset |
| Write | Merge into the current row | Append to the group's log |
| Values can change later | Yes | No |
| Rows a writer may skip | Any | None |
| Independent writers per column set | Any number | One per group |
| What a consumer sees | A changelog of the row | The row once, complete |
| Typical data | Entity state | Events |

## Concepts

A **column group** is a named, non-empty subset of a log table's columns that is written
separately from the base row. Columns in no group form the **default group** and are written
by ordinary appends. A column belongs to at most one group, and its membership never changes.

For each bucket and each group `g` the server keeps a **column group log**: a log with the same
segment, index and recovery code as the base log, holding only `g`'s columns. A batch in the
column group log has base offset `o` and `n` rows when it holds `g`'s values for base offsets
`o .. o+n-1`. The column group log is contiguous: it has no gaps and is only appended at its end.

Two offsets describe a group's progress on a bucket. Both are exclusive, like LEO and HW:

| Name | Definition | Analogue |
|---|---|---|
| Group end offset, `LEO_g` | End offset of the replica's local column group log | LEO |
| Group high watermark, `HW_g` | The column group log's high watermark, which is the minimum `LEO_g` over the in-sync replicas, and never less than the log storage start offset: `max(that minimum, log storage start offset)` | HW |

The *log storage start offset* is the lowest offset still readable from Fluss log storage,
local or remote. It differs from the server's existing log start offset, which also counts
data that exists only in the lake. Only the leader knows it reliably, because only the
leader loads the remote log manifest; every rule below that uses it is evaluated on the
leader, and a newly elected leader accepts no group write and serves no group read until it
has loaded the manifest.

Steady-state ordering on the leader, per bucket:

```
log storage start offset ≤ HW_g ≤ LEO_g ≤ HW ≤ LEO
```

On every replica, `LEO_g ≤` that replica's base LEO.

`LEO_g ≤ HW` because enrichment may only be written for replicated base rows. It can be
violated briefly on a newly elected leader, whose HW is re-established one fetch round after
election; no write is accepted and no read is served past HW in that window. Readers are
gated at `HW_g`, never at `LEO_g`.

## Public interfaces

### Java client

`Schema.Builder` declares groups; `Schema` exposes them.

```java
Schema schema = Schema.newBuilder()
        .column("device_id", DataTypes.STRING())
        .column("ip", DataTypes.STRING())
        .column("payload", DataTypes.STRING())
        .columnGroup("enriched_geo", g -> g.column("geo_region", DataTypes.STRING()))
        .build();

public final class Schema {
    public boolean hasColumnGroups();
    public Map<String, List<Integer>> getColumnGroups();   // group -> column indices
    public Set<String> getColumnGroupNames();
    public int[] getDefaultGroupColumnIndices();
    public RowType getColumnGroupRowType(String groupName);
}
```

`AppendWriter` gains one method. It takes a contiguous run of rows rather than one row,
because the storage unit is a batch that starts at an offset.

```java
@PublicEvolving
public interface AppendWriter extends TableWriter {

    CompletableFuture<AppendResult> append(InternalRow row);

    /**
     * Writes the values of {@code columnGroup} for the base offsets
     * {@code firstSourceOffset .. firstSourceOffset + rows.size() - 1} of {@code bucket}.
     * Each row has the group's row type.
     */
    CompletableFuture<AppendColumnsResult> appendColumns(
            String columnGroup, TableBucket bucket, long firstSourceOffset, List<InternalRow> rows);
}

@PublicEvolving
public final class AppendColumnsResult {
    public long getLogEndOffset();     // LEO_g on the leader after the write
    public long getHighWatermark();    // HW_g known to the leader at response time
}
```

`append(row)` on a table with column groups takes a row of the full table type and writes
only the default-group columns. Group columns must be null in the row; a non-null value is
rejected rather than silently discarded. The full-row form is kept so that producer code
does not depend on which columns are grouped.

Reads use `Table.newScan()` and `LogScanner` unchanged. The projection decides the gate.

`Admin.listOffsets` is unchanged for existing callers. A new overload takes a group name,
`listOffsets(TablePath, Collection<Integer> buckets, OffsetSpec, String columnGroup)`:

| Offset spec | Without group | With group `g` |
|---|---|---|
| `LATEST` | HW | `HW_g` |
| `EARLIEST` | as today | the larger of the log storage start offset and the column group log's start |
| `TIMESTAMP` | as today | rejected: a group has no timestamps of its own |

A bounded read (batch scan, Spark batch, lake tiering split) whose projection touches groups
must take its stopping offset as the minimum `HW_g` over those groups, not `LATEST` without
a group, or it would wait for enrichment that has not happened. Each bounded reader (the
Flink and Spark batch sources and the lake tiering split generator) is changed to compute its
stopping offset this way from its projection.

### Column group names

A group name is 1 to 64 characters of ASCII letters, digits, `_` and `-`, and must not start
with `__`. These are the rules for table names, applied in `Schema.Builder`, in DDL parsing
and again on the server for every RPC that carries a group name. Names on one table must be
unique ignoring case, because a group name becomes a directory name.

### Declaring groups in Flink SQL

```sql
CREATE TABLE device_logs (
  dt          STRING,
  device_id   STRING,
  ip          STRING,
  payload     STRING,
  geo_region           STRING,
  risk_score           DOUBLE,
  risk_classification  STRING
) PARTITIONED BY (dt) WITH (
  'bucket.num' = '16',
  'bucket.key' = 'device_id',
  'column-groups.enriched_geo'  = 'geo_region',
  'column-groups.enriched_risk' = 'risk_score, risk_classification'
);
```

The `column-groups.*` options are a DDL rendering only. The catalog translates them into the
per-column group tag of the Fluss schema, which is the single source of truth, and
`SHOW CREATE TABLE` renders them back. They are not stored as table properties and cannot be
changed with `ALTER TABLE ... SET`.

Rules checked at `CREATE TABLE` (`INVALID_COLUMN_GROUP_CONFIG` on violation): the table has
no primary key; every listed column exists; a column is in at most one group; partition-key
and bucket-key columns stay in the default group; at least one column stays in the default
group.

An ordinary insert writes the default-group columns. Both
`INSERT INTO device_logs (dt, device_id, ip, payload) VALUES (...)` and a positional insert
with nulls in the group positions work; a non-null value for a group column fails the job
rather than being silently discarded.

How enrichment jobs are written in SQL, the Table API and the DataStream API is in *Flink
integration*.

### RPC

New API `ProduceLogColumns`:

```proto
message ProduceLogColumnsRequest {
  required int32 acks = 1;
  required int64 table_id = 2;
  required int32 timeout_ms = 3;
  required string column_group = 4;
  repeated PbProduceLogColumnsReqForBucket buckets_req = 5;
}

message PbProduceLogColumnsReqForBucket {
  optional int64 partition_id = 1;
  required int32 bucket_id = 2;
  required int64 first_source_offset = 3;
  // Log record batches whose row type is the group's row type.
  required bytes records = 4;
}

message PbProduceLogColumnsRespForBucket {
  optional int64 partition_id = 1;
  required int32 bucket_id = 2;
  optional int32 error_code = 3;
  optional string error_message = 4;
  optional int64 log_end_offset = 5;          // LEO_g on the leader
  optional int64 high_watermark = 6;          // HW_g
  optional int64 expected_source_offset = 7;  // set on offset errors
}
```

Revision 1 carried a `source_offsets` array. It is gone: rows in a request are contiguous
from `first_source_offset`.

Additive changes to existing messages:

```proto
message PbColumnGroupFetch {          // follower -> leader, per bucket in FetchLogRequest
  required string group_name = 1;
  required int64 fetch_offset = 2;    // follower's LEO_g
}

message PbColumnGroupRecords {        // per bucket in FetchLogResponse
  required string group_name = 1;
  required int64 high_watermark = 2;  // HW_g
  optional bytes records = 3;
  optional int64 log_start_offset = 4; // start of the leader's column group log (follower reset)
  optional int64 log_end_offset = 5;   // leader's LEO_g (a follower above it truncates down)
}

message PbColumnGroupHeld {           // consumer -> leader, per bucket in FetchLogRequest
  required string group_name = 1;
  required int64 held_end_offset = 2; // "I hold every row of this group in
}                                     //  [fetch_offset, held_end_offset)"; see Split cursor

// PbFetchLogReqForBucket:  repeated PbColumnGroupFetch   column_group_fetches  (followers only)
//                          optional int64 base_held_end_offset   (consumer fetches only:
//                          "I hold every base row in [fetch_offset, X)"; see Split cursor)
//                          repeated PbColumnGroupHeld    column_groups_held    (consumers only)
// PbFetchLogRespForBucket: repeated PbColumnGroupRecords column_groups
// ListOffsetsRequest:      optional string column_group
```

The API versions of `ProduceLog`, `FetchLog` and `LimitScan` are raised so that an older
client is refused on a table with column groups (see *Compatibility*).

The same response shape serves consumers (group rows for the returned base range) and
followers (group rows from the follower's cursor). The request does not share a field
between them: a follower's entry is its log end offset and feeds `HW_g` and the ISR rules,
while a consumer's entry is a hint about rows it holds. They are separate fields so that a
consumer's number can never reach the watermark computation.

`ProduceLogColumns` requires the same `WRITE` permission on the table as `ProduceLog`. The
group form of `ListOffsets` requires what `ListOffsets` requires today.

### Error codes

| Name | Retriable | Raised when |
|---|---|---|
| `INVALID_COLUMN_GROUP_OFFSET` | No (client resyncs) | The batch does not start at `LEO_g` and is not wholly below it. Carries `expected_source_offset`. |
| `COLUMN_GROUP_SOURCE_NOT_COMMITTED` | Yes | The batch reaches past HW. Normal immediately after a leader change, when the new leader's HW trails; the client backs off and retries. |
| `COLUMN_GROUP_SOURCE_OFFSET_TRUNCATED` | No (client resyncs) | `first_source_offset` is below the log storage start offset: the base rows were removed by retention. Carries `expected_source_offset`. Not raised because base rows left local disk. |
| `UNKNOWN_COLUMN_GROUP` | No | An append or `listOffsets` names a group the table does not declare. |
| `INVALID_COLUMN_GROUP_CONFIG` | No | Invalid group declaration or name. |

Final numbers are assigned at merge.

### Configuration

| Key | Scope | Default | Meaning |
|---|---|---|---|
| `column-groups.<name>` | Flink `CREATE TABLE` | none | Comma-separated columns of the group. |
| `table.datalake.excluded-column-groups` | Table, alterable | empty | Groups that are not written to the lake and do not hold lake tiering back. |
| `table.column-groups.max` | Cluster | 16 | Maximum number of column groups on one table. See *Performance*. |
| `sink.enrichment.reorder-buffer-rows` | Flink enrichment sink | 10000 | Rows per bucket the sink may hold while waiting for an earlier offset; when full, the sink backpressures. |
| `sink.enrichment.gap-timeout` | Flink enrichment sink | 1 min | How long the next expected offset of a bucket may be missing while later rows wait, before the job fails. See *Flink integration*. |

Enrichment writes reuse `client.writer.batch-size` and `client.writer.batch-timeout`. They
always use `acks=all`; see *Write path*.

### Metrics

Per bucket and group: `columnGroupLogEndOffset`, `columnGroupHighWatermark`,
`columnGroupLag` (`HW − HW_g`, the number of base rows a reader of `g` cannot see yet),
`columnGroupReplicaLag` (per follower), `columnGroupLogSize`.

## Proposed changes

### Storage: a column group is a column group log

```
{dataDir}/{db}/{table}-{tableId}/log-{bucket}/
  00000000000000000000.log / .index / .timeindex          base log (default-group columns)
  col-enriched_geo/
    00000000000000000000.log / .index / .timeindex        column group log of 'enriched_geo'
  col-enriched_risk/
    ...
```

The base log of a table with column groups physically stores only the default-group columns.
Each column group log is built from the existing `LogSegment`, `OffsetIndex` and recovery code.
Batches are standard log record batches carrying the group's columns. On append the leader
stamps the batch base offset with the first source offset. The batch CRC covers the bytes
from the schema id to the end of the batch, not the base offset, so this is the same in-place
header stamp the base log performs when it assigns offsets, and the client-built bytes are
otherwise written as received.

Because the base offset of a column group batch is a real log offset, lookup is the ordinary sparse
relative-offset index lookup followed by a scan within one batch. There is no per-row index
and no ordinal arithmetic, and segments roll on size like any log.

A column group batch's commit timestamp is the time the enrichment was appended. It is never shown
to readers; row timestamps always come from the base batch. The column group time index is not
used for lookups.

Lifecycle rules:

- **Recovery.** Column group logs are loaded with the base log. `LEO_g` is recovered from the last
  segment; the column group high watermark from its checkpoint.
- **Truncation on leader change.** A replica that becomes a follower truncates the base log
  to its HW, as today, and truncates each column group log to that column group log's own high watermark.
  Column group rows above `HW_g` were never served and may be rewritten by the new leader with
  different batch boundaries or values, so they must not survive on the old replica. If the
  base truncates below a column group log's end for any other reason, the column group log is cut to the
  same point.
- **Truncation on promotion.** A replica that becomes leader truncates each column group log to
  `min(LEO_g, base LEO)`. In normal operation this is a no-op; after an unclean election it
  prevents enrichment computed for lost base rows from being attached to the new rows that
  reuse their offsets.
- **Retention (leader only).** When the log storage start offset moves past the start of a
  column group log, the leader advances the column group log's start to it, and if it moves past `LEO_g`
  the column group log restarts empty at that offset. Rows that no longer exist need no
  enrichment. Followers never apply this rule from their own state: they move a column group log's
  start only to the per-group start offset the leader returns in fetch responses.
- **Follower reset.** When a follower's base log is reset to start at the leader's local
  start offset (a new or far-behind replica), its column group logs are not moved to that offset.
  Column group rows it already holds are kept, and it continues to replicate each column group log from
  its own cursor, or from the leader's column group start offset if the leader's column group log now
  starts above the follower's cursor. A follower's `LEO_g` is therefore never above what it
  has actually replicated, and can legitimately be below its own base local start when the
  leader holds enrichment for base rows that have already been tiered. A follower whose
  cursor is above the leader's `LEO_g` truncates down to it. A follower that receives a
  column group batch that does not continue its log truncates the column group log to its own high
  watermark and resumes from there. If nothing lies above its high watermark, so that the
  mismatch is in rows it believed committed, it discards the group's log and replicates it
  again from the leader's column group start offset; the ISR rule below removes it from the ISR
  while it is behind.
- **Local deletion.** A local column group segment is deleted only when it is wholly below the
  base log's local start offset and is either tiered or below the log storage start offset.
  The column group log's local start is therefore never above the base log's local start: whenever
  base rows are served from local disk, their group rows are local too.

### Write path

`ProduceLogColumns` is routed to the bucket leader. For each bucket the leader checks, in
this order and under the lock that serialises base appends to the bucket
(`first` = first source offset, `last` = last):

| # | Condition | Result |
|---|---|---|
| 1 | `last < LEO_g` | Acknowledge as a duplicate, write nothing. The acknowledgement waits until `HW_g > last`, like any other. |
| 2 | `first <` log storage start offset | `COLUMN_GROUP_SOURCE_OFFSET_TRUNCATED`, `expected_source_offset = LEO_g` (already advanced by the retention rule) |
| 3 | `first != LEO_g` | `INVALID_COLUMN_GROUP_OFFSET`, `expected_source_offset = LEO_g` |
| 4 | `last ≥ HW` | `COLUMN_GROUP_SOURCE_NOT_COMMITTED` (retriable) |
| 5 | otherwise | Append, advance `LEO_g` |

The duplicate rule is offset-based, not content-based: the server does not compare a replayed
batch with what is stored. The first write of an offset wins. A successful `appendColumns`
therefore means that the rows at those offsets are committed, not that they hold the values
of this call. This is what makes replay after a restart safe, and it is also why a job whose
function is not deterministic keeps the value its first run wrote. A failed call has an
unknown outcome: its rows may have been written in part or in whole.

**Client writer.** `appendColumns` does not send a request per call. Rows are added to an
open batch per (bucket, group), which is sent when it reaches `client.writer.batch-size`,
when `client.writer.batch-timeout` has passed since its first row, or on `flush()` and
`close()`. A call's future completes when its last row is acknowledged. Batches of one
(bucket, group) are sent one at a time, in offset order.

- A call that does not continue the rows the writer already holds for that (bucket, group)
  fails alone with the offset the writer expected. With nothing pending, a call starts a new
  sequence and the leader validates it.
- A batch that overlaps rows the leader already has is cut to the leader's end offset and
  the rest is sent. A restored job that resends from the committed watermark relies on this.
- Retriable errors (leader moved, base rows not yet committed, no response within
  `client.request-timeout`) refresh metadata and resend the same batch with backoff, for at
  most `client.writer.retries` attempts and `client.request-timeout` after the first failure.
  The offset check makes the resend safe.
- Any other error fails the batch and everything queued behind it for that (bucket, group).
  Rows submitted afterwards are held until the outcome of a request still on the wire is
  known, so that a retry is never cut against a stale state.
- Pending rows are bounded by `client.writer.buffer.memory-size`; a caller beyond it blocks,
  as for base appends.

**Acks.** The enrichment writer always uses `acks=all`: the response is sent once `HW_g`
has passed the batch. `acks=0` is rejected for `ProduceLogColumns`, because the writer cannot
keep order or resynchronise without responses. `acks=1` is accepted by the RPC but not used
by the client or the connectors: a write acknowledged by the leader alone can be lost on
failover after the job has checkpointed past it, which would leave a permanent gap.
`ProduceLogColumns` honours the table's minimum in-sync replica setting exactly as
`ProduceLog` does.

**Bucket counts that differ between partitions.** The bucket count of a partitioned table
can be changed for partitions created afterwards; an existing partition keeps its count. An
enrichment write is addressed by the position of the base row (partition, bucket, offset)
and never by hashing a key, so nothing is remapped. `ProduceLogColumns` carries the routing
bucket count per bucket, and the leader validates it as it does for a base append. The
bucket is part of the row's position and is never recomputed, so a rejection can only mean
the writer's cached count is missing or stale. The leader applies nothing from a rejected
request; the writer refreshes its metadata and sends the same request once more, and only a
second rejection is returned to the caller. This follows the log scanner, which refreshes
and retries, and not the base append writer, which has to re-hash its rows and fails.

**Completeness contract.** Fills are contiguous. An offset that is never written holds
`HW_g`, and every reader of `g`, at that offset indefinitely. An enrichment job must
therefore write a value for every base offset, including a null or sentinel for rows it
cannot enrich. This is the price of the strict read guarantee and is the main operational
difference from a two-table pipeline, where a dropped row is simply absent.

### Writer model: who enforces one writer per (bucket, group)

Base appends are multi-writer: any number of writers append to a bucket and the server
orders them. An enrichment write is different in kind, because it names the offset it fills,
and for a given (bucket, group) only one next offset is valid. There is one cursor, so there
is effectively one writer at a time. Responsibility is split:

- **The server** owns correctness. It accepts only the batch that starts at `LEO_g`,
  acknowledges whole-batch replays, and rejects everything else with the offset it expects.
  No interleaving of writers can create a gap, a partial overwrite or a reordering.
- **The client writer** owns ordering on the wire. It keeps one queue per (bucket, group),
  batches rows as base appends do, and has at most one request in flight per (bucket,
  group). On an offset error it cuts its batch to `expected_source_offset` and sends the
  rest; if the expected offset is below the batch, rows are missing that the writer cannot
  supply, so it fails the batch and everything queued behind it, and the job restarts and
  its source rewinds (see *Flink integration*). See *Client writer* below.
- **The connector** owns routing and liveness: getting every row of a bucket to one writer,
  in order, as described in *Flink integration*.

Two independent jobs writing the same group are not an error and do not corrupt anything.
Whichever write arrives first for an offset wins and the other is acknowledged as a
duplicate. Neither job is told. If the two jobs compute different values the result is a
mix, so this is documented as unsupported: one logical writer per group. Nothing enforces
it. A fence (a writer epoch on `ProduceLogColumns`) would have to tell a restarted job,
whose replay must be accepted, from a rival; we leave that out and would add it if the
community wants a guard against a stale job.

`writerId` and `batchSequence` idempotence is not used on this path. The offset is a stronger
idempotence key than a sequence number, since it comes from the data rather than from the
writer session.

### Read path: zero-copy on the server, stitch on the client

Server, per bucket in a consumer fetch:

1. From the projection in the request, derive the set `G` of groups it touches. No projection
   on a table with groups means all columns, so `G` is every group.
2. If `G` is empty, serve the request with today's code, up to HW. Nothing else changes.
3. Otherwise set the ceiling to `min(HW, min over g in G of HW_g)` and read base batches
   below it with the existing code: an unprojected file slice, or `FileLogProjection` for the
   base columns of the projection.
4. For each `g` in `G`, read the column group log over the offset range of the returned base
   batches and attach it as a `PbColumnGroupRecords` entry. These are file regions sent with
   the same zero-copy transfer as base records. The projection algorithm is unchanged; it is
   given the physical schema of the log it reads (default-group columns for the base log, the
   group's columns for a column group log).

Steps 3 and 4 are refined by the common range and the per-stream cursor below. A *stream*
is the base log or one touched group's log.

Batches are never split. If the ceiling falls inside a base batch, that batch may be returned
whole; the group rows stop at the ceiling, and the client emits rows only below it and
fetches again from there.

**Waiting at the gate.** A reader that has caught up to `HW_g` while `HW_g < HW` is parked
in the delayed-fetch purgatory like a reader that has caught up to HW, and is completed when
the ceiling for its projection advances. Without this a gated reader would poll in a tight
loop. The ceiling includes the log storage start offset (see `HW_g`), so a parked reader
is also completed when retention moves past it.

**Size limits and the common range.** The base read is bounded by the fetch byte limits as
today. Each touched group's read is separately bounded by the per-bucket limit, so a response
for one bucket is at most `(1 + |G|)` times that limit, and group bytes count against the
request-level budget. That is the upper bound: with the common range below, the stream that
fills its budget sets the range and the others carry only the bytes for that range, so a
typical response is close to one limit. A follower fetch applies the per-bucket replica fetch limit to the base
log and to each column group log separately.

The streams of one response must cover the same offset range. A group can be much wider than
the base (an embedding column, for example), so within the same byte budget its read covers
far fewer offsets than the base read; the reverse holds for a narrow group on a wide base.
The server therefore computes the end of the response as the smallest end offset that any
touched stream reaches within its budget and the ceiling, and sends no batch of any stream
that lies wholly at or beyond that end. Batches are still never split, and at least one base
batch is always returned so that a fetch makes progress. Without this rule the client
receives base batches it cannot emit and fetches them again; the POC measured that at less
than half the throughput of a single wide table (see *Performance*).

**Split cursor.** The common range still cannot end inside a base batch, so when one base
batch covers more offsets than a group's budget, that base batch would be sent again with
every fetch until its rows are used up, and decoded again each time. To avoid that, the
client keeps a base batch whose rows it has not finished emitting, and its next fetch for
the bucket carries `base_held_end_offset = X`, meaning "I hold every base row in
`[fetch_offset, X)`". The fetch offset remains the next row to emit.

- *Server.* `X` is honoured only if `fetch_offset < X ≤ HW`, the fetch offset is not below
  the log storage start offset (a reader that retention has passed must get the usual
  out-of-range error, whatever it holds), the projection touches a group and the fetch is
  answered from the local log; otherwise it is ignored and the response is
  the ordinary self-contained one. When honoured, group rows are read from the fetch offset
  and base batches from `X`, both bounded by the common range end. If that end is at or
  below `X`, the response carries group rows only, and such a response counts as data for
  the fetch minimum.
- *Progress.* Every response that is not parked carries either group rows for held base
  rows or new base batches. A fetch for which nothing can be served below the ceiling is
  parked like one at the ceiling; it is never completed empty in a loop.
- *Client.* Held rows are dropped on a position change (seek, re-subscribe), unsubscribe, a
  different leader for the bucket, an error for the bucket, a failed request, a response
  answered from remote storage, and close. They are kept while the reader waits at `HW_g`.
  A response is matched to the held rows its request announced, so a stale response is
  discarded.
- *Memory.* The client does not keep response buffers between fetches. When a fetch ends,
  a batch that is already open stays open (its decoded columns live in the reader's own
  memory, not in the response), a batch not yet opened is copied once, and the response
  buffer is released as for a plain reader. Between fetches a bucket holds at most one
  batch per stream in decoded form. The bound is therefore set by the largest batch:
  measured, 1.8 MB for a default base batch and 6 MB for a 150,000-row column group batch. This
  FIP sets no separate budget on it; the writer's batch size is the control.
- *Decode state.* Held base rows stay decoded between fetches, so the client needs decode
  state per bucket for a projection that touches a group; a decoder shared by the buckets
  of a table, as the client has today, would overwrite them.
- *Remote reads.* Nothing is held from a remote segment in this FIP; see *Tiering*.

**The cursor is per stream.** The same problem exists in the other direction. On a wide base
with a narrow group, the common range ends where the base budget ends, which is usually
inside a column group batch; that batch is shipped whole, used in part and shipped again. With
1,000-row column group batches this is harmless, but a column group batch may hold far more rows than a
base fetch covers (a 2 MB batch of a 13-byte group is about 150,000 rows, against about
3,300 base rows per 1 MB fetch), and the POC measured that case at 0.58 of a single wide
table, with the column group log shipped 47 times over (see *Performance*). The client therefore
also keeps a group batch it has not finished, and the fetch carries a held end offset per
touched group, "I hold every row of group `g` in `[fetch_offset, Y_g)`", under the same
rules as the base one: honoured only when `fetch_offset < Y_g ≤ HW_g`, the fetch offset is
not below the log storage start offset and the fetch is answered locally; dropped by the
client on the same events; never a correctness input, since stitching is by offset. The
server reads each stream from its own held offset, and a response may carry base batches
only, group batches only, or both. Held group rows need per-bucket decode state for the
group as well. Three further rules:

- A request that claims to hold every touched stream is answered as if it claimed nothing.
  A reader stops emitting because one stream ran out, so an honest reader never holds all
  of them, and believing such a request could park it for ever.
- A client claims a group only when the first row it holds of that group is the fetch
  offset.
- A response that carries no records but reports a filtered end offset (every base batch in
  range was dropped by filter pushdown) still moves the reader's position; held rows below
  the new position are discarded.

**Whole batches at the watermark.** The client does not clamp group rows to `HW_g`; it
emits what the server sends. The read contract therefore depends on `HW_g` always falling
on a column group batch boundary of every replica, which holds because followers append the
leader's batches whole, truncation removes whole batches, and the watermark is capped at the
log end. An implementation must keep this invariant and enforce it on the server: a read
for a consumer never returns a column group batch containing a row at or beyond that group's own
`HW_g` (each group against its own watermark, not the smallest of the touched groups).

Client:

- The read context holds one sub-context per touched group (row type, projection, decoder).
- `CompletedFetch` merge-joins base rows and group rows by offset as it materialises
  `ScanRecord`s. Base and group batch boundaries need not align. A base row with no group row
  is beyond the watermark and ends the fetch; it is never emitted with nulls. Group rows with
  no base row (a base batch dropped by filter pushdown) are skipped.
- The output row is assembled from the base columnar row and the group columnar rows through
  an index map, at the point where the columnar-to-row conversion already happens.
- Offsets, timestamps and all other batch metadata come from the base batch.
- A projection containing only group columns still fetches one base column, because the base
  batch supplies the offsets and the fetch position.

**Other read paths.**

| Path | Behaviour on a table with column groups |
|---|---|
| Filter pushdown | A predicate that refers only to default-group columns is pushed down, remapped to the base log's physical schema; batch statistics are written for default-group columns only. A predicate that refers to any group column is not pushed down at all (dropping one side of an `OR` would be wrong), and the client applies it after stitching. With a filter, the server reads the base log first and sends, of each projected group, only the column group batches that hold a row of a base batch that passed the filter or of base rows the reader holds; group rows are not sent for the gaps the filter dropped, and a group stream can therefore have offset gaps. A reader announces rows as held only from behind the last gap of a stream. The filtered scan must stop at the end of the response's common range: it may not continue into a later segment, or the reader would skip rows that were never evaluated. A filtering reader's position can run ahead of `HW_g` by less than one base batch that the filter dropped; the next row that passes is still gated. As a guard, the client fails the fetch, without moving its position, if a response carries a base record that lies behind a gap and at or beyond the watermark the same response reports. |
| Limit scan | The request carries no projection, so the server returns base batches only and the client decodes them with the base physical schema. The client uses limit scan only when its projection touches no group; otherwise it uses the gated fetch path and stops at the limit. |
| Arrow batch polling | Not supported for projections that touch a group in the first release; base-only projections are unaffected. |
| Seek by offset or timestamp | Unchanged: both resolve against the base log. |
| `VARIANT` columns | Allowed in the default group and in appended groups. A `VARIANT` column of the default group is shredded on write as on a plain table, with the writer's shredding state and the reader's field hints translated to positions in the base row. A `VARIANT` column of an appended group is stored unshredded in the first release: the enrichment writer does not shred, hints for it are dropped on the server, and a field projection on it is evaluated by the client. Shredding of group columns is a follow-up; it is a per-batch physical layout and does not interact with stitching, which works on decoded rows. |

**Why client stitch rather than a server splice.** Anton's suggestion was to keep base
column buffers as zero-copy slices and have the server splice the enrichment buffers into
each batch, so the wire format would not change. We compared the two:

| | Server splice | Client stitch (chosen) |
|---|---|---|
| Wire format | Unchanged | Additive field on the fetch response |
| Server work per batch | Rewrite the batch header and Arrow metadata, one CRC pass over the batch | None beyond the existing reads |
| Batch alignment | Base and group batch boundaries must be reconciled on the server | Reconciled by the merge-join on the client |
| Remote reads | The client downloads remote segments itself, so the server cannot splice them; the client needs a stitcher anyway | Same stitcher for local and remote |
| Clients that do not know about groups | Keep reading, and see complete rows | Cannot read the table at all until they implement the stitcher (see *Compatibility*) |
| Fetch size | Within existing limits | Group bytes ride on top of the base budget |

The splice is better for client compatibility and that is a real cost of our choice. The
deciding factor is remote reads: once base segments tier independently of enrichment, a
large share of enriched reads are served from remote files that never pass through the
server, so a client-side join has to exist. A server splice would then be a second
implementation of the same join, with a CRC pass per batch, used only for local reads.

### Replication and durability

A column group log replicates like the base log, in the same fetch session.

- **Follower.** For each bucket and group, the follower's fetch request carries its `LEO_g`
  as a cursor. The leader returns group batches from that cursor together with `HW_g` and
  the start and end offsets of its column group log. The follower appends the base records of the response
  first, then the group batches, keeping only group rows below its base LEO, and sets its
  local column group high watermark to `min(leader HW_g, local LEO_g)`.
- **Leader.** The column group high watermark is the minimum `LEO_g` over the maximal ISR (current
  members plus pending additions), the rule HW uses, and is advanced under the log's lock so
  that it never moves backwards. A member that has not yet reported a cursor counts as 0, so
  it holds `HW_g` back rather than being ignored.
- **ISR membership covers the column group logs.** A column group log is part of the replica, so the two
  existing ISR rules apply to it as they apply to the base log:
  - *Shrink* is time-based. A follower that has not caught up to the leader's `LEO_g` within
    the replica lag time is removed, as one that has not caught up to the leader's LEO is.
    Without this, a replica whose column group replication is broken would stay in the ISR and
    hold `HW_g`, and every enrichment write, forever.
  - *Shrink below the committed point* is immediate. A follower that reports an `LEO_g`
    below `HW_g` in two consecutive fetches is treated as out of sync without waiting for
    the lag time, because it no longer holds rows that have been served. One such report is
    normal just after a leader change (the new leader's `HW_g` and the follower's cursor
    each trail by a fetch round), which is why the rule needs two. The removal takes effect
    at the next ISR check, so there is a short interval in which such a replica is still
    electable; see the limits below.
  - *Expansion* requires the follower to have reached HW on the base log and `HW_g` on every
    column group log. Without this, a replica could rejoin below `HW_g`, be elected, and accept
    new writes for offsets that readers have already consumed.

  Neither rule makes base availability depend on the enrichment *job*. A slow or stopped job
  produces no column group data to replicate, so no follower falls behind on it. Column group batches
  travel in the same fetch as base batches, so a follower that keeps up with the base log
  keeps up with the column group logs unless its replication is actually failing, which is the case
  ISR shrink exists for.
- **Checkpoint and flush.** Column group high watermarks are written to a checkpoint file
  alongside the high-watermark checkpoint, on the same schedule, and read at startup. An
  unreadable column group checkpoint is treated as empty (high watermark 0), which is always safe,
  and its failure never blocks the base checkpoint. Column group segments are flushed and
  recovered exactly as base segments are: a segment is flushed when it rolls, the active
  segment whenever the base log is flushed (base roll, the message-count flush threshold
  `log.flush.interval-messages`, clean
  shutdown), and after an unclean shutdown the active segment is recovered and the column group
  log is cut to the recovered base LEO. A column group segment whose tail was lost ends the column group
  log there; later segments are discarded and replicated or appended again. Durability against the loss of every replica at once
  is therefore the base log's: an unflushed active tail can be lost. The flush of a rolled
  column group segment should be asynchronous, as it is for the base log, so that it does not
  stall appends to the bucket.
- **Promotion.** A new leader starts each column group high watermark from the value it already
  holds (in memory or from the checkpoint), capped at its local `LEO_g`. It does not derive
  it from its local end offset. It then advances as ISR followers report.

Together these give the column group log the base log's guarantee: a row of group `g` is served
only once every ISR member holds it, every replica eligible for election is an ISR member
and so holds it, and a demoted replica discards anything above the committed point. This
closes both failures Anton identified in revision 1 (a new leader announcing a `HW_g` above
what the ISR held, and a lagging follower being promoted and pulling `HW_g` below rows
already served). As with HW, a follower's knowledge of `HW_g` trails the leader's by one
fetch round, so after a failover the new leader's `HW_g` can start below the value the old
leader had announced, and `listOffsets` for the group can briefly report that lower value.
A reader beyond it waits (it is parked, not failed) until one fetch round of the ISR
restores the watermark. It is not served different data and its position is not moved back.
If a remaining ISR follower is slow or dead, the wait lasts until that follower is removed
after the replica lag time; `acks=all` enrichment writes wait for the same thing, as base
writes do.

The guarantee is as strong as the base log's and no stronger. Two limits are inherited and
should be stated plainly:

- Unclean leader election can lose committed enrichment exactly as it can lose committed
  base rows.
- Column group logs, like the base log today, do not validate leader epochs on truncation. A
  follower's column group high watermark trails the leader's by one fetch round, so a follower
  that truncates to it on a leader change and is itself elected immediately afterwards can
  hold less than the previous leader's `HW_g`. The same class of window exists while a new
  leader's watermark still trails (a replica can be admitted to the ISR against the trailing
  value) and between a follower discarding a mismatched group log and the ISR check that
  removes it. In each case a second leader failure inside the window is needed to lose
  served rows. This is the window KIP-101 closed for Kafka
  with leader epochs; the fix for Fluss belongs with the base log's and would cover column group
  logs at the same time. Likewise, divergence between replicas is detected only when batch
  boundaries disagree (the follower then re-replicates the group); divergence with identical
  boundaries needs epochs to detect.

### Tiering: base never waits for enrichment

This adopts Anton's proposal from the thread.

**Base.** Remote tiering of base segments is unchanged and consults no group state. Local
base segments are deleted on the usual schedule. Local disk used by the base log is bounded
as for a plain log table, however far any enrichment job is behind.

**Late enrichment.** `appendColumns` needs `last < HW` and `first ≥` log storage start offset. It
does not need the base rows to be on local disk. An enrichment job that is hours behind reads
base rows through the normal scanner, which serves tiered segments transparently, and its
writes land in the column group log, which is local and small. The revision 1 dead end, where
freeing base disk destroyed the ability to enrich the freed range, is gone.

**Column group log tiering.** Rolled column group segments below `HW_g` are uploaded as column group segments
in the bucket's remote directory, and the remote log manifest records them per group. The
manifest change is versioned and old manifests read as "no group segments". Local column group
segments are deleted under the *Local deletion* rule above, so a column group segment is never
deleted while it is the only copy of data above the log storage start offset, and never
while the base rows it covers are still local. Remote remote column group segments are expired by offset, when the base range they cover is expired,
not by their own timestamps.

**Remote reads.** The remote segment descriptor in a fetch response lists every column group
segment that overlaps the base segment for the touched groups (column group and base segment
boundaries do not align); the client downloads them with the base segment and uses the same
stitcher. Base and group need not be in the same tier: when the base range is remote but the
group range is still local, the response carries the remote descriptor for the base and the
group rows inline. The client emits rows up to the end of the group rows it holds and fetches
again from there, reusing the downloaded base segment. The ceiling is still `HW_g`, so a
missing column group segment can only shorten a read, never produce a partial row.

### Lake tiering

The lake tiering job reads through the client and receives stitched rows; lake writers are
unchanged. For a table with column groups the split generator's end offset per bucket is
`min(HW, min over included groups of HW_g)`, obtained with the group-aware `listOffsets`.

This answers the question from the thread about what a lake reader sees while enrichment is
behind: nothing for that range. The lake is complete but lagging, never partial. There is no
timeout that writes nulls. A group listed in `table.datalake.excluded-column-groups` is left
out of the lake schema and out of the minimum. Union reads are consistent with this: the
lake holds complete rows below the lake offset and the log serves the rest under the gate.

A timeout-to-null mode and separate lake commits per group (using lake-format column
updates) were both discussed on the thread. Both are left to follow-up FIPs. The first
weakens the read contract and requires downstream to tell filled nulls from real ones; the
second depends on format features that are not uniformly available.

### Limits of failure isolation

Goal 3 holds for log readers and for local disk. A stalled group still has these effects,
which operators need to know about:

- **Lake freshness.** If the group is included in the lake, lake tiering for the bucket
  stops at `HW_g`. Lake readers of every column, base columns included, see no new rows
  until the group catches up or is excluded.
- **Remote log retention.** On a lake-enabled table, remote log segments expire only after
  they are tiered to the lake. A stalled included group therefore stops remote log expiry
  for that bucket. Local disk is still bounded; remote storage is not. This is the same
  coupling a stalled lake tiering job causes today.
- **Column group log size.** A stalled job writes nothing, so its column group log does not grow. The
  column group logs of other groups are unaffected.

The operational answer in all three cases is the `columnGroupLag` metric and, for an
enrichment that is not essential in the lake, `table.datalake.excluded-column-groups`, which
is alterable so that a stuck group can be taken out of the lake gate without recreating the
table. For an excluded group, rows that have left Fluss log storage are no longer readable
with that group's columns, and the retention rule moves the group past them.

### Schema evolution

- **Adding a default-group column** (`ALTER TABLE ... ADD COLUMN`, nullable, last position)
  works as today. Base batches and column group batches each carry the schema id current when they
  were written, and the stitcher resolves each side by its own schema id. Because a column
  never changes group, the base physical row type for any schema id is that schema's
  default-group columns.
- **Adding a group to an existing table** is not part of this FIP. Two semantics are
  possible and they differ in what old rows mean: *backfill* (the group starts at the log
  start offset and its readers see nothing until a job has enriched all existing rows) or
  *from now* (the group has a per-bucket start offset and earlier rows read as null, as they
  do for an added column). The second matches `ADD COLUMN` but needs a durable, replicated
  per-bucket start offset. We would rather settle this with the community than pick one
  inside this FIP.
- **Moving an existing column into a group, or between groups,** is not allowed.

## Flink integration

Enrichment is a read-transform-write loop on one table with three obligations that an
ordinary pipeline does not have:

1. **Addressing.** Each output row must carry the position (table, partition, bucket, offset)
   of the input row it enriches.
2. **Completeness.** Exactly one output row per input row. A filtered or dropped row is a gap
   that stalls the group.
3. **Order.** Rows of a bucket must reach one writer in offset order.

Each Flink API gives the connector a different amount of control over the pipeline between
source and sink, and that determines how much of this it can take off the user. In
summary, and in answer to Lorenzo's request that the connector handle `_bucket` and `_offset`
internally: the position can be hidden completely in the DataStream API, where the connector
can own the operators. In streaming SQL and the Table API the planner owns everything
between source and sink, and the position has to travel as a column of the user's query. This
FIP's approach there is a pair of catalog-provided views per group, `$pending` and `$enrich`,
which reduce it to one opaque column and no DDL. An `UPDATE` statement could hide the
position in SQL as well, but that is a matter for Flink and is out of scope here (see *Out
of scope: `UPDATE`*).

The proposal uses one runtime under all surfaces.

### Shared runtime

**The position.** A position is an opaque value that encodes table id, partition id, bucket,
offset, the group the source was reading for, and a *read session* (below). It starts with a
magic number and a format version, which the sink validates, so that an arbitrary byte
string is rejected. It is one value, not three, for two
reasons: three adjacent columns of plain types are easy to swap or to feed into the wrong
sink without any plan-time error, and a partition *name* is ambiguous after a partition is
dropped and recreated. Because the position names the group and the partition id, the sink
can reject, per row, a position that came from a different table, group or partition
incarnation.

**Enrichment source mode.** A Fluss source reading *for* group `g`:

- reads default-group columns, and columns of other groups if the enrichment depends on them
  (those are gated by their own watermarks; two groups that each read the other would wait on
  each other forever, which is documented as unsupported);
- never reads `g` itself, so it can never gate itself on the group it feeds;
- produces log splits only (no lake or snapshot splits, whose rows have no offsets), and
  attaches the position to every record;
- **takes its start position from the server, not from Flink state.** Whenever a split is
  started or restored, the reader begins the bucket at `HW_g`. Everything below `HW_g` is
  durably enriched and never needs to be read again; everything at or above it is read
  (again), and rows the server already holds are acknowledged as duplicates. `HW_g` rather
  than `LEO_g` because it is the only value that survives a leader change. Startup options
  (`scan.startup.mode`) are rejected in this mode: "earliest" would recompute rows already
  enriched and "latest" would leave a gap. Each time a reader starts a split this way it
  picks a new read session number, larger than any earlier one, and stamps it into every
  position it emits;
- treats a bounded split as finished only when `HW_g` has reached its stopping offset, not
  when the last row has been read. Until then the split stays in reader state, so a restore
  that has lost the in-flight rows reads them again;
- in bounded mode stops at the offset observed at start: HW, or the minimum `HW_g` of the
  other groups it reads if it reads any. This is how a one-off backfill runs, in streaming or
  batch execution mode.

The start rule deserves its reasoning, because it departs from how Flink sources normally
restore. Between source and sink there may be rows in flight (in an async operator, or in
the sink), so the source's checkpointed offset is normally *ahead* of what has been written.
Restoring from it relies on every in-flight row being restored from operator state. Starting
at `HW_g` instead makes the job correct with no enrichment state at all: it is correct
after a restore, after a restart without state, from an old savepoint (which skips straight
to the current cursor instead of recomputing an already-enriched range through paid lookups),
after rescaling, and after the cluster lost acknowledged enrichment in an unclean election.
The cost is that rows between `HW_g` and the checkpointed offset are recomputed after a
restore. Split state is still snapshotted and redistributed as usual; only the offset in it
is advisory, and source lag metrics step back at a restore.

**Enrichment sink.** Consumes (position, group values) and is insert-only:

- adds a shuffle keyed on (partition id, bucket) in front of the writers, so one subtask owns
  each (bucket, group) regardless of upstream parallelism;
- initialises the next expected offset of each bucket to `HW_g`, the same value the source
  starts from, and drops rows below it. Rows between `HW_g` and the leader's `LEO_g` are
  sent again and acknowledged by the server as duplicates. Using the leader's end offset
  instead would save that resend but breaks if the leader changes between the source's
  lookup and the sink's;
- tracks the highest read session seen per bucket. Rows from an older session are discarded,
  and a newer session clears what the sink holds for that bucket. Rows restored from operator
  or channel state after a failure therefore never mix with the replay from `HW_g`, which
  supersedes them. The sink's own buffer is not checkpointed;
- fails on a null or malformed position itself, without relying on the planner's not-null
  enforcement (which can be configured to drop rows);
- writes with `acks=all`, one request in flight per bucket, and flushes on checkpoint and at
  end of input;
- drops rows whose partition no longer exists.

**Order.** Where the connector controls the plan, order is preserved rather than restored: a
bucket is read by one source subtask, and with forward edges from there and the sink's hash
shuffle, each bucket's rows travel one path. The DataStream helpers below keep it that way.
The SQL sink does not declare a parallelism of its own, so the planner connects it to its
input with a forward edge.

A user or the planner can still introduce disorder: a rebalance where the parallelism of
two operators differs, a keyed shuffle on a business key, or an unordered async operator.
The sink tolerates this with a per-bucket reorder buffer, bounded by
`sink.enrichment.reorder-buffer-rows`; when the buffer is full the sink stops taking input,
which backpressures the job. It waits by yielding to the task's mailbox, so timers and
checkpoint barriers are still processed.

**Gaps.** A buffer that is full does not prove a row is missing: one input channel may simply
be slower than the others. So the sink does not fail on capacity. It fails when the next
expected offset of a bucket has not arrived for `sink.enrichment.gap-timeout` while later
rows of the current session for that bucket are waiting; the clock restarts whenever the
expected offset advances. An idle job, or one waiting on a slow lookup, has nothing waiting
and does not trip it. The failure message names the bucket and offset and the two possible
causes: the query dropped the row (a `WHERE`, an inner join, a deduplication), or the
topology reorders more than the buffer can absorb. Failing is always safe: nothing is
written out of order, and the restarted job resumes from `HW_g`.

The default timeout is one minute, deliberately below Flink's default checkpoint timeout, so
that the job fails with this message and not with an expired checkpoint. A bounded buffer
behind a rebalance can also reach a circular wait between sink subtasks; the timeout ends it
by failing the job, and since the same topology can run into it again, the remedy the
message gives is to remove the reordering operator. Jobs that keep the single-path order do
not use the buffer and cannot hit either case.

**Delivery guarantee.** The contents of the group are exactly-once: at-least-once delivery
plus offset idempotence on the server, with no two-phase commit. The stored value for an
offset is the first one committed, so a non-deterministic enrichment function yields one of
its possible values, never a mix within a row. This guarantee is about the group's contents.
User state in operators between source and sink (DataStream) sees recomputed rows after a
restore, like any at-least-once input.

### DataStream API

The existing builders gain one setter each, and a small helper class provides the operators
that are safe by construction.

```java
FlussSource<Positioned<RowData>> source = FlussSource.<RowData>builder()
        .setBootstrapServers("fluss:9123").setDatabase("mydb").setTable("device_logs")
        .setProjectedFields("ip")
        .setDeserializationSchema(new RowDataDeserializationSchema())
        .setColumnGroup("enriched_geo")                    // enrichment source mode
        .buildPositioned();

DataStream<Positioned<RowData>> pending =
        env.fromSource(source, WatermarkStrategy.noWatermarks(), "pending-geo");

// Level 1: one-in, one-out, position handled by the connector.
SingleOutputStreamOperator<Positioned<RowData>> enriched =
        FlussEnrichment.orderedWait(pending, new GeoLookup(), Duration.ofSeconds(5), 100)
                .uid("geo-lookup");                        // or FlussEnrichment.map(pending, fn)

enriched.sinkTo(FlussSink.<RowData>builder()
        .setBootstrapServers("fluss:9123").setDatabase("mydb").setTable("device_logs")
        .setSerializationSchema(new RowDataSerializationSchema(false, false))
        .setColumnGroup("enriched_geo")                    // enrichment sink
        .buildPositioned());                               // FlussSink<Positioned<RowData>>
```

On both builders `buildPositioned()` requires a column group and plain `build()` rejects one,
so a positioned source or sink cannot be created with the wrong element type.

`Positioned<T>` pairs a position with a value. Its constructor is not public: a position can
only come from the source, and `positioned.withValue(v)` is the only way to produce another.
It has its own `TypeInformation` (`Positioned.typeInfo(inner)`, registered through a
`TypeInfoFactory`, with a versioned, snapshot-capable serializer), so it does not fall back
to Kryo. A test utility creates `Positioned` values for unit-testing user functions. The
source needs a small internal change to produce it: the deserialization schema receives the
record and its offset but not the bucket or partition, which the record emitter has in its
split state.

**Level 1: `FlussEnrichment.map` and `FlussEnrichment.orderedWait`.** These wrap a
`MapFunction<T, R>` or an `AsyncFunction<T, R>` so that the position travels around the user
function: the function sees only the value and returns one result, and the wrapper
re-attaches the position. An async function that completes with no element, with more than
one, or with a timeout produces either a null row or a failure, by configuration, never a
skipped row. The wrapper forwards the rich-function lifecycle and the function's own
`timeout` handling. There are overloads that take a `TypeInformation` for the result (type
extraction fails for lambdas) and `orderedWaitWithRetry` for an async retry strategy. The
helpers return an ordinary `SingleOutputStreamOperator`, so `uid`, `name`, slot sharing and
chaining are set as on any operator. Giving the operator a different parallelism from the
source inserts a rebalance, and order is then restored by the sink, not preserved.

| Pros | Cons |
|---|---|
| Addressing, completeness and order hold by construction: the user function never sees a position and cannot drop or reorder a row. This is the "connector handles `_bucket`/`_offset` internally" that Lorenzo asked for. | One-in, one-out functions over a single input. No joins with other streams, no windows. |
| Ordinary operators: normal handles for uid, parallelism and chaining, so savepoint compatibility does not depend on connector internals. | Async is ordered. Unordered completion would buy nothing, since the sink needs offset order anyway. |
| Covers the common cases (lookup, model inference, parsing) with two small static methods. | |

**Level 2: handle `Positioned<T>` directly.** Any topology between the positioned source and
the enrichment sink, with the user carrying the position through `withValue`:

```java
pending.connect(rulesBroadcast)
       .process(new EnrichWithRules())      // emits in.withValue(result) for every input
       .sinkTo(enrichmentSink);
```

| Pros | Cons |
|---|---|
| Any topology: broadcast state, side inputs, custom operators, micro-batching for model inference. | Completeness is the user's responsibility. An operator that emits nothing for an input creates a gap, which is detected only at runtime, by the gap timeout. |
| No new concepts beyond level 1; level 1 and the SQL sink are built on it. | Operators that reshuffle rows put work on the reorder buffer; user state sees recomputed rows after a restore. |

Alternatives considered for the DataStream API:

- *A single builder that owns the whole chain* (`FlussEnrichment.builder()...build().addTo(env)`).
  Equally safe, but it hides the operators, so users cannot set uids,
  per-stage parallelism or slot sharing without the builder growing a setter for each. The helper methods give the same guarantee with normal operator handles.
- *Only level 2.* Leaves the common case open to the gap mistake.
- *Only level 1.* Users with a broadcast-state or multi-input enrichment would have no
  supported route and would fall back to the raw client.
- *A sink that takes plain values and assumes the n-th output is the n-th input.* Only
  correct for a strictly chained, parallelism-equal pipeline, and nothing would detect a
  violation.
- *`buildForColumnGroup(...)` instead of a setter.* The existing builders are setter-style
  (`setPartialUpdateColumns` is the precedent), so a setter fits better. `buildPositioned()`
  remains only because the produced type changes.

### Flink SQL

In streaming SQL the position has to be a column of the query. The design question is where
that column comes from and where the insert goes. We checked the relevant planner behaviour
with a test connector on Flink 1.18, 1.20 and 2.2 (and 1.19 for the insert and metadata
cases; not yet on 2.3); the findings that shaped the choice are noted with each option.

**Proposed: a catalog-provided source view and sink view per group.** For every group the
Fluss catalog resolves two virtual tables, as it already resolves `$changelog` and `$binlog`.
Nothing is created or stored; the names simply resolve.

| Name | Role | Columns |
|---|---|---|
| `` `device_logs$pending$enriched_geo` `` | Enrichment source for the group. Not writable. | `_position BYTES NOT NULL`, every column of the table except the group's own, and `_proctime` (a processing-time attribute, for lookup joins) |
| `` `device_logs$enrich$enriched_geo` `` | Enrichment sink for the group. Insert-only, not readable. | `_position BYTES NOT NULL`, then the group's columns |

```sql
INSERT INTO `device_logs$enrich$enriched_geo`
SELECT _position, geo_lookup(ip)
FROM `device_logs$pending$enriched_geo`;
```

With a lookup join, and a default for rows that cannot be enriched instead of a `WHERE`:

```sql
INSERT INTO `device_logs$enrich$enriched_risk`
SELECT p._position, r.score, COALESCE(r.class, 'unknown')
FROM `device_logs$pending$enriched_risk` AS p
LEFT JOIN risk_dim FOR SYSTEM_TIME AS OF p._proctime AS r ON p.device_id = r.device_id;
```

Resolution and validation rules:

- Name parsing. The base table is the text before the first `$` (table names cannot contain
  `$`) and the kind is the text from there to the next `$` or the end. Only when the kind is
  `pending` or `enrich` is the name a group view; its argument is the whole remainder and
  must be a valid group name. Any other kind is passed unchanged to today's `$lake`,
  `$changelog` and `$binlog` handling, so names such as `orders$lake$snapshots` keep working.
  The check comes first because the existing handling matches on substrings and suffixes and
  would misread a group named `lake_geo` or `changelog`. One parser is used at every place the
  catalog and the table factory interpret a table name.
- As with `$changelog`, the name must be back-quoted when qualified with a catalog or
  database.
- Selecting from the sink view, inserting into the source view, and startup options on the
  source view are rejected at plan time.
- The sink is insert-only. A query that produces updates (a regular join, an aggregation) is
  rejected by the planner.
- A table that already has a column named `_position` or `_proctime` cannot use the views;
  the DataStream API remains available.
- The sink does not declare a parallelism, so a plain source-to-sink query keeps forward
  edges and single-path order.

| Pros | Cons |
|---|---|
| No DDL per job and nothing to keep in sync: the views follow the table's schema. | Two more reserved `$` kinds. |
| The base table's schema is untouched. Ordinary inserts and `SELECT *` behave exactly as before. | The user still carries one column from source to sink. |
| One opaque, validated column instead of three plain ones: a data column in its place is rejected by the sink, as is a position from another table, group or partition incarnation. | Completeness is only checked at runtime: a `WHERE` or an inner lookup join plans successfully and fails later through the gap timeout. |
| Positional insert into a small fixed schema. No column list, no hint, no null-padding of unlisted columns, so it behaves the same on every supported Flink version and in the Table API. | The position is not human-readable. (A scalar function to decode it for debugging is cheap to add.) |
| The source view carries all enrichment-source behaviour. There is no startup option to get wrong, and the self-gating and constant-only-SELECT problems of revision 1 cannot be expressed. | Write-only and read-only virtual tables are new; today the catalog does not reject an insert into `$changelog` until late. |

**Alternative A: insert into the base table with a hint and a column list** (closest to
what Lorenzo suggested):

```sql
INSERT INTO device_logs /*+ OPTIONS('enrichment.group' = 'enriched_geo') */
  (_partition, _bucket, _offset, geo_region)
SELECT _partition, _bucket, _offset, geo_lookup(ip) FROM device_logs;
```

This parses and plans, but it requires the address columns to be declared on the base table
as persisted (non-`VIRTUAL`) metadata columns, because Flink excludes virtual metadata
columns from a sink's schema. The consequences are disqualifying:

- Every insert without a column list must then supply the metadata columns, so existing
  `INSERT INTO device_logs SELECT ...` statements stop planning.
- A partial column list pads the unlisted columns with null, and Flink rejects that at plan
  time for any `NOT NULL` base column. The enrichment insert cannot be written for such
  tables.
- The source must separately be told where to start and not to project the group.
- The Table API has no column list and no way to attach a hint to an insert.
- The sink learns its target columns through an interface whose behaviour changed between
  Flink 1.18 and 1.19 and which is deprecated in 2.2.
- The Fluss catalog would have to start persisting metadata-column declarations, which it
  rejects today.

**Alternative B: a proxy sink table created by the user** (revision 1). Works on every
version and in the Table API, but needs one `CREATE TABLE` per job whose columns must be
kept in line with the group by hand, plus virtual metadata columns on the base table. The
proposed sink view is this table with the DDL removed and the schema derived.

**Alternative C: readable `VIRTUAL` metadata columns on the base table**, combined with the
sink view, instead of the source view. Familiar from the Kafka connector, and useful beyond
enrichment. But the source would not know it is feeding a group, so the start rule and the
never-read-your-own-group rule would come back as options and documentation, and the address
would be three plain columns again. Worth proposing separately for its own sake; not
sufficient here.

**Alternative D: a procedure or table function that hides the position**, for example
`CALL sys.enrich('mydb.device_logs', 'enriched_geo', 'geo_lookup(ip)')` building the job
from the DataStream helpers. A procedure takes the expression as a string, outside the
planner, with no lookup joins and no composition. A process table function could pass
columns through, but it cannot act as a sink and is not available on the Flink 1.x versions
Fluss supports.

**Out of scope: `UPDATE`.**

```sql
UPDATE device_logs SET geo_region = geo_lookup(ip);
```

This is the form that would give Lorenzo everything he asked for: no position in the user's
SQL, and completeness by construction, because a `WHERE` becomes "new value if the condition
holds, old value otherwise" for every row. It is not part of this FIP and this FIP does not
depend on it. Flink supports row-level `UPDATE` only in batch mode and rejects it in
streaming mode, so a streaming form is a change to Flink's planner and connector interfaces,
not something a Fluss proposal can decide. It should be raised and discussed in the Flink
community. For whoever takes it there: a batch `UPDATE` against a test connector plans on
Flink 1.18, 1.20 and 2.2, `SET` takes scalar expressions only (functions, not lookup joins),
and we have not verified it end to end, in particular whether the row-level scan can carry
the position.

**Longer term**, a declarative form in which the enrichment is defined on the table and run
by the system, in the manner of a materialized table, would remove the job from the user's
hands altogether. That is a separate FIP.

### Table API

The Table API uses the same two views; no additional surface is needed:

```java
tEnv.from("`device_logs$pending$enriched_geo`")
    .select($("_position"), call("geo_lookup", $("ip")))
    .insertInto("`device_logs$enrich$enriched_geo`")
    .execute();
```

This is a direct consequence of the SQL choice. `Table.insertInto` and `StatementSet` have
no equivalent of the SQL column list and accept no dynamic options, so Alternative A could
only be used from the Table API by passing a SQL string. Inserting through an inline
`TableDescriptor` can carry options, but it bypasses the catalog table. A positional insert
into a view with a fixed schema needs neither. Several groups can be filled by one job with
a `StatementSet`; each insert has its own source view and so its own cursor.

Alternative considered: a helper such as `FlussEnrichment.insertInto(table, group, Table)`
that checks the query shape and adds the position. It cannot add a column the user's query
has already projected away, so it could only validate. Not proposed.

### Reading enriched data from Flink

Consumers need nothing new in any API. `SELECT device_id, geo_region FROM device_logs`, the
equivalent Table API query, and `FlussSource` with `setProjectedFields("device_id",
"geo_region")` are all gated by the projection. Three things belong in user documentation:

- `SELECT *` touches every group and waits for the slowest one. This is the one case where
  adding a group to a table changes an existing query's latency.
- A gated reader's event-time watermark stops advancing while its group is stalled, as it
  would for any source that stops producing.
- Batch queries stop at the minimum `HW_g` of the groups they project.

### Summary of the surfaces

| | Position | Completeness | Order | Flexibility |
|---|---|---|---|---|
| DataStream level 1 (`FlussEnrichment.map` / `orderedWait`) | Hidden | By construction | By construction | One-in, one-out function |
| DataStream level 2 (`Positioned<T>`) | Carried by `withValue` | Gap timeout at runtime | Preserved, or restored by the sink | Any topology |
| Streaming SQL and Table API (views) | One opaque column | Gap timeout at runtime | Preserved, or restored by the sink | Any insert-only query |

## Performance

This section states what the design costs on each path and why, then what the POC measured.
The measurements come from one machine with client and servers in one JVM (see *Measured
results* for the method and its limits), so ratios are meaningful and absolute numbers are
not. A claim marked "not measured" is an expectation.

### Where the cost goes

| Path | Compared with | Expected cost | Why |
|---|---|---|---|
| Table without column groups | Today | None intended. Appends measured equal to upstream; a plain four-bucket read measured equal to upstream (*Measured results*, 9). | The follower fetch carries no group cursors and no column group checkpoint file is written when a table has no groups. |
| Base-only read of a table with groups | Plain table with the same base columns | None on the server; none on the client | The server takes today's branch and sends the same file slices. Base batches are narrower than the two-table pipeline's table B, so a base-only consumer that used to read B reads fewer bytes. |
| Read projecting a group | Reading table B with the same projection | Server: one extra index lookup and one extra file-region transfer per touched group per fetch. Client: one merge-join step and one extra field read per group column per row. Measured at 1% to 9% lower throughput for a narrow group and 9% to 21% lower for a group much wider than its base at the default fetch size (none to 12% at 8 MB), in batches of 100 rows or more. Much worse for small column group batches. | No re-encode and no copy on the server. On the client the join happens where columnar rows are already converted to rows. The cost that remains is decoding two batch streams where table B has one. |
| Read projecting a group | Revision 1 (server merge-on-read) | Much lower server CPU (expected, not measured) | Revision 1 decoded and re-encoded every row of every batch that touched a group, and opened a batch iterator per enriched cell. |
| Base append | Plain table with the same base columns | Equal | Same code path and same bytes. It is cheaper than appending the full row to table B, in proportion to the width of the enrichment columns. |
| Enrichment write | Writing the full enriched row to table B | Much smaller payload; one extra RPC stream. Throughput depends almost entirely on rows per request. | Only the group's columns are written and replicated, but each request is acknowledged by all in-sync replicas. |
| Follower fetch | Plain table | One extra cursor and read per written group per bucket per fetch | Column group batches ride the same request. Cost grows with the number of groups that have been written, not with their data when idle. Not measured under enrichment load. |
| Storage | Table A plus table B | Base columns once, plus per-batch overhead of each column group log | See *Small column group batches* below. |
| Remote read projecting a group | Remote read of B | One extra download per overlapping column group segment. Not measured. | Remote column group segments are small relative to base segments unless the group is wide. |

### Risks, and what the design does about them

**Small column group batches.** A column group log stores the batches the enrichment writer sent. Each
batch has a fixed header and Arrow metadata, so a writer that sends a few rows per request
produces a column group log dominated by overhead, and every reader of the group pays to iterate
many tiny batches. The base log has the same property, but base writers batch by default.
The enrichment writer therefore batches with the same size and linger settings as base
appends (see *Client writer*), so a job that calls `appendColumns` once per row still
produces full batches, and the Flink sink does not flush per row. There is no compaction or
re-batching of a column group log in this FIP, on local disk or when it is tiered: like base
segments, column group segments are uploaded as they were written. The writer's batching is the
control.

The POC measured this and it is the largest performance risk in the design. For a group of
two small columns, a column group log written one row per request takes 368 bytes per row on disk
against 13 bytes per row at 1000 rows per request, and a read projecting the group runs at
24% of table B's throughput (67% at 10 rows per request, 86% at 100, 96% at 1000; before
column group reads used the offset index it was 2% at one row). The
per-batch overhead is about 355 bytes. The enrichment writer's batching is therefore part of
the design and not an optimisation, and the documentation must say that flushing after
every row is not a supported way to use the feature.

**Batch misalignment.** Base and column group batches cover different offset ranges. The client's
merge-join handles any alignment. With the per-stream cursor every batch of every stream is
shipped and decoded once on the local path; on the remote path a column group batch that reaches
beyond a response is sent again.

**Mismatched widths.** The larger cost is on the other side. When a group is much wider than
the base, a byte budget that holds one column group batch holds many base batches. The first POC
bounded the two reads independently, so each response carried about 37 times more base rows
than the client could emit (first POC), and the same base batches were sent and decompressed again on
the next fetch. A 768-byte group on a three-column base read at 46% of table B's throughput
for that reason. The common-range rule and the split cursor in *Read path* exist to remove
this; with both, the same read runs at 79% to 91% of table B at the default fetch size.

The mirror case is a narrow group on a wide base written in large column group batches. A cursor
on the base stream alone does not help there, and the cost grows with the number of rows per
column group batch: 0.92 of table B at 1,000 rows per batch, 0.58 at 150,000. This is why the
cursor is per stream. Capping the rows of a column group batch was the alternative; it is a tuning
rule that the writer's defaults already violate, and it works against the batching the
design otherwise asks for.

**Many groups.** Each group that has been written adds a directory, open segment files and
an index per bucket, a checkpoint entry, a cursor in every follower fetch and a read in every
fetch that touches it. (A column group log is created on the first write, so a declared group that
has never been written costs nothing on disk.) Measured per written group per replica: one
directory, three files and about one file descriptor. A `SELECT *` touches all of them. The design is meant for a handful of groups per table,
not hundreds; we propose a default limit of 16 groups per table, configurable, so that the
file-handle and fetch-fan-out cost is a decision and not an accident.

**Gated readers.** A reader waiting at `HW_g` must be parked in the server (see *Waiting at
the gate*). Without that, each waiting reader costs an empty fetch round trip per poll: the
POC without parking measured about 39,000 fetch requests per second from one waiting reader,
against 4 per second for a reader caught up to HW. A base batch that straddles the ceiling is held by the client and is not sent again (see
*Split cursor*); on the remote path it is.

**Response size.** A fetch that touches `|G|` groups can return up to `(1 + |G|)` times the
per-bucket limit in the worst case (see *Size limits and the common range*); measured
responses stayed at about one limit. Client fetch buffers are sized by bytes received, so memory per in-flight
fetch grows by the same factor in the worst case.

**Enrichment write latency.** Writes use `acks=all` and one request in flight per (bucket, group), so
enrichment throughput per bucket is bounded by batch size divided by replication round-trip
time. Larger batches raise throughput at the cost of reader latency for the group. This is
the same trade-off as an idempotent base writer with one in-flight request. Measured with
three replicas in one process, one synchronous request takes about 0.4 to 0.6 ms, which gives
roughly 1,700 to 2,500 requests per second per bucket; real replication round trips will be slower.

**Recompute after restore (Flink).** Starting from `HW_g` recomputes the rows between
`HW_g` and the checkpointed offset. For an enrichment that calls a paid or slow service
this is real cost per restart, bounded by the in-flight window.

### Measured results

Each case was measured after the change that affects it; where a change moved a result,
both figures are given.

**Method.**

- One machine (Apple M4 Max, 16 cores, 128 GB), JDK 11. Client, three tablet servers,
  coordinator and ZooKeeper run in one JVM and talk over loopback with the real RPC stack.
- Defaults throughout: Arrow log format, ZSTD level 3, 1 MB per-bucket fetch limit, 2 MB
  client batch size, `acks=all`. No tiering, so every read is from local segments in page
  cache.
- One bucket, one reader, one writer. Three tables hold identical rows: **CG** (base columns
  plus column groups), **A** (base columns only) and **B** (all columns in one plain table).
- Two shapes. *Wide base*: 40 base columns (about 305 bytes per row on disk) with a group of
  two small columns (13 bytes per row). *Wide group*: 3 base columns (23 bytes per row) with
  a group of one 768-byte column.
- Reads: 6 million rows (wide base) or 2 million (wide group), two warm-up scans, seven timed
  scans with the tables interleaved. Every scan checks row count, offset contiguity and a
  checksum that must match between CG and B; one untimed scan compares every field with the
  generator. All checks passed in every run.
- Figures are medians. Within a run the spread between the fastest and slowest timed scan
  was below 1% of the median for reads, but two identical runs of the same case differed by
  up to 9% in the CG-to-B ratio, so differences smaller than that are noise.

**1. Base-only reads cost nothing.** A reader that projects no group column reads a table
with groups at the same speed as a plain table with the same base columns.

| Shape | Projection | A, rows/s | CG, rows/s | CG / A |
|---|---|---|---|---|
| Wide base | 5 base columns | 5,529,874 | 5,533,445 | 1.001 |
| Wide base | all 40 base columns | 836,842 | 836,165 | 0.999 |
| Wide base, two groups | 5 base columns | 5,575,355 | 5,566,025 | 0.998 |
| Wide group | all 3 base columns | 10,289,959 | 10,284,175 | 0.999 |

Client CPU per row is identical (136 against 136 ns, 1089 against 1090 ns).

**2. Stitched reads of a narrow group cost 1% to 9%.** Column group batches of 1000 rows. Repeated
runs gave ratios between 0.91 and 0.98 for the same cases, which is inside the run-to-run
noise.

| Shape | Projection | B, rows/s | CG, rows/s | CG / B | Client CPU per row, B / CG |
|---|---|---|---|---|---|
| Wide base, one group | 5 base columns + group | 4,084,438 | 3,932,680 | 0.963 | 188 / 206 ns |
| Wide base, one group | all columns | 784,629 | 743,148 | 0.947 | 1167 / 1231 ns |
| Wide base, two groups | 5 base columns + both groups | 3,145,501 | 2,916,353 | 0.927 | 252 / 281 ns |
| Wide base, two groups | 5 base columns + one group | 4,002,360 | 3,953,566 | 0.988 | 190 / 205 ns |
| Wide base, two groups | all columns | 739,286 | 688,066 | 0.931 | 1236 / 1328 ns |

A JMH benchmark of the client decode alone (no network or server) gives the same picture:
stitched against flat is 0.92 to 0.97 for the wide base and 0.92 for the wide group at 1000
rows per column group batch.

**3. Stitched reads of a wide group needed two changes to the read path.** 768-byte group on a 3-column base, 2 million
rows, 1000-row column group batches; CG throughput as a fraction of table B.

| Fetch limit | Projection | First POC | With common range | With split cursor |
|---|---|---|---|---|
| 1 MB (default) | 3 base columns + group | 0.457 | 0.529 | 0.785 |
| 1 MB (default) | all columns | 0.525 | 0.596 | 0.911 |
| 8 MB | 3 base columns + group | 0.584 | 0.826 | 0.877 |
| 8 MB | all columns | 0.689 | 0.948 | 1.003 |

The cause was measured by replaying the scan with raw fetch requests and counting what each
response carries. A default base batch holds about 9,200 of these narrow rows and 1 MB of
group data covers 1,000, and batches are never split. Without the split cursor the same base
batch was sent with every fetch until its rows were used up: 10.4 base rows shipped per row
emitted (with the common range alone), each decoded again. With it, the base bytes shipped equal the size of the base log
(1.000 base rows shipped per row emitted).

What remains at 1 MB has two parts.

- *An unequal comparison.* The Fluss client does not CRC-check batches on a projected read
  of a plain table, but it checks every column group batch. With the check switched off on both
  sides, CG is 0.947 of B projected and 0.924 unprojected. The fair figures are therefore
  about 0.92 to 0.95; the 0.785 above includes integrity checking that the baseline skips.
- *More fetches.* A 1 MB group budget carries one 1000-row column group batch, so CG needs 2,000
  fetches where B needs 1,622. At 8 MB the difference disappears.

The split cursor costs client memory. As first built it kept response buffers: sampled
after every poll over 2,000 fetches, the reader held two in 91.5% of polls (peak 2.0 MB)
where a plain reader held one or none. The per-stream version copies what it holds and
releases the response; see 3b.

**3a. Large column group batches on a wide base.** This is the mirror case, measured
with the cursor on the base stream only. Wide base, group of two small columns, 2 million
rows, all columns read; the column group log is 25 MB at every batch size.

| Rows per column group batch | CG / B at 1 MB | Group rows shipped per row emitted | Group bytes shipped | CG / B at 8 MB | Shipped per row emitted at 8 MB |
|---|---|---|---|---|---|
| 1,000 | 0.921 | 1.31 | 34 MB | 0.947 | 1.04 |
| 10,000 | 0.893 | 4.14 | 105 MB | 0.948 | 1.37 |
| 50,000 | 0.776 | 16.0 | 409 MB | 0.926 | 2.83 |
| 150,000 | 0.580 | 47.0 | 1,196 MB | 0.877 | 6.45 |

- At 150,000 rows per batch a response is 2.8 MB against a 1 MB limit, because the whole
  column group batch travels with every response that touches it.
- About 90% of the added time is client CPU spent decoding the same column group batch again.
- A projected read (5 base columns and the group) is less affected, 0.96 falling to 0.82,
  because one response covers about twelve times more rows.

**3b. The same cases with the per-stream cursor.**

| Rows per column group batch | CG rows/s, 1 MB, all columns | Before | Group rows shipped per row emitted | Before |
|---|---|---|---|---|
| 1,000 | 731,372 | 734,126 | 1.000 | 1.31 |
| 10,000 | 731,959 | 712,228 | 1.000 | 4.14 |
| 50,000 | 734,306 | 618,631 | 1.000 | 16.0 |
| 150,000 | 739,378 | 462,926 | 1.000 | 47.0 |

- Throughput no longer depends on the column group batch size. Against table B it is 0.92 to 0.97
  at 1 MB and 0.94 at 8 MB; the spread is table B's variation between JVMs (4%), so the
  absolute figures are the steadier comparison.
- Group bytes shipped equal the size of the column group log, and responses stay at about 1 MB.
- Client memory per bucket, sampled after every poll: never more than one response buffer
  (the same as a plain reader), one held batch per stream, no growth over the scan. The
  decoded form of the held batch is the larger part: 1.8 MB for the wide-group table and
  5.4 to 6.0 MB at 150,000-row column group batches, against 0.1 to 0.7 MB for a plain reader.
- Keeping an open batch decoded, where an earlier version copied it and decoded it again,
  matters where a batch is held across many fetches. The wide-group read of section 3 now
  gives 0.794 projected and 0.916 unprojected at 1 MB and 0.880 and 1.017 at 8 MB, within
  1.5% of the figures there; copying cost 5% to 7%.
- Base appends and the base log are unaffected: the base log of CG is the same size as
  table A to the byte, with batch statistics off and on.

**4. Small column group batches are expensive.** Wide base, one group of two small columns, 1
million rows. Projected read against table B, before and after the server found the end of
a column group read through the offset index:

| Rows per enrichment request | Column group log bytes per row | CG / B, first POC | CG / B, after | CG + column group bytes / B bytes |
|---|---|---|---|---|
| 1 | 368.0 | 0.023 | 0.244 | 2.118 |
| 10 | 54.2 | 0.431 | 0.671 | 1.130 |
| 100 | 16.8 | 0.842 | 0.863 | 1.012 |
| 1000 | 12.8 | 0.958 | 0.961 | 0.9997 |

The server-side cost per tiny batch is gone: server and client CPU together fell from 11
microseconds per row to 1 at one row per request. What remains is on the client, which
decodes one Arrow batch per row (about 850 ns per row against 185 for table B), and on
disk. One row per request is still four times slower to read and twice the storage, so the
batching requirement stands. For the wide group the same sweep now gives 0.38, 0.76, 0.80
and 0.79 of B (first POC: 0.015, 0.148, 0.426, 0.469).

**5. Storage is the base columns once.** Column group batches of 1000 rows; bytes of log files on
the leader.

| Shape | CG base | CG column group | CG total | A + B | CG / (A + B) | CG / B |
|---|---|---|---|---|---|---|
| Wide base, one group | 1,827,200,136 | 77,015,352 | 1,904,215,488 | 3,731,994,376 | 0.510 | 0.9997 |
| Wide base, two groups | 1,827,200,136 | 257,877,888 | 2,085,078,024 | 3,915,919,384 | 0.533 | 0.998 |
| Wide group | 46,820,152 | 1,540,896,000 | 1,587,716,152 | 1,637,283,584 | 0.970 | 0.998 |

The base log of CG is byte for byte the size of A. The saving against the two-table pipeline
is the size of the base columns, so it is about half for a wide base and 3% when the
enrichment dominates.

**6. Enrichment write throughput is set by rows per request.** Replication factor 1, group
of two small columns, one request at a time as the POC client does:

| Rows per `appendColumns` call | Rows/s | Against batched full-row append to B (5,051,702 rows/s) |
|---|---|---|
| 1 | 16,256 | 0.003 |
| 10 | 149,348 | 0.03 |
| 100 | 1,232,732 | 0.24 |
| 1000 | 6,937,906 | 1.37 |

- The runs at 1000 rows per call last well under a second and are order-of-magnitude only.
- Base appends to CG run at the speed of appends to A (ratio 0.97, ranges overlapping).
- With three replicas, one synchronous `appendColumns` call takes a median of 0.4 to 0.6 ms
  for one row and 1.2 ms for 10,000 rows.
- There is no usable three-replica comparison against base appends. In this in-process
  setup an `acks=all` base append takes 505 ms per flush whatever its size, on unmodified
  upstream as well, which matches the replica fetch wait time. `appendColumns` does not show
  that delay, and the difference must not be read as a property of the design.

**7. A gated reader must be parked.** Nothing being written, five windows of five seconds.

| Reader | Fetch requests/s, first POC | With parking |
|---|---|---|
| Plain table, caught up to HW | 4 | 4 |
| CG, base-only reader caught up to HW | 4 | 4 |
| CG, group reader at `HW_g` equal to HW | 4 | 4 |
| CG, group reader at `HW_g`, 100,000 committed base rows beyond it | 39,379 (92% of a core) | 4 (1% of a core) |

A parked group reader receives rows a median of 0.5 to 0.8 ms after the enrichment write
that releases it is acknowledged (replication factor 1).

**8. Many groups.** Replication factor 3, ten base columns. Base-only read throughput with
16 written groups is 0.6% below a table with none, within the spread. Idle CPU of the three
servers rises from 1.07% to 1.85% of one core between 0 and 16 written groups, with
overlapping ranges. A written group adds one directory, three files and about one file
descriptor per replica; a declared group that has never been written adds none.

**9. More than one bucket.** Four buckets, one scanner, wide group, 1,000-row
column group batches, every row checked by value. With the client's fetch wait set to 10 ms, CG
is 0.90 of table B projected and 1.00 unprojected. With the default fetch wait, projected
scans stall for seconds. That is existing behaviour: a plain four-bucket table shows the
same stall on unmodified upstream (584,507 rows/s there, 584,257 on the POC tree). The
cause was not diagnosed and no ratio is quoted for that setting.

**10. Filter pushdown on a table with column groups.** Wide base, one group of two small
columns, 6 million rows, 1,000-row column group batches, batch statistics on a monotonic `id`
column, 1 MB fetch size, one bucket. The predicate selects 10% of the rows by `id`. The
filter prunes whole batches, so every figure is per row returned in range. Every returned
row was checked by value, and CG and B return the same rows. Projection: five base columns
and the group.

The first measurement was taken with the server reading the group for the whole offset
range of a response, including the parts where the filter dropped every base batch. The
server now reads the base log first and then only the column group batches that overlap a base
batch that passed (see *Other read paths*). Both are shown.

| Layout of the matching rows | CG / B, before | CG / B, after | Fetch requests CG / B, before | after | Group rows received per row returned, before | after |
|---|---|---|---|---|---|---|
| One range, first 10% of the log | 0.98 | 0.93 | 16 / 24 | 17 / 24 | 1.00 | 1.00 |
| One range, middle 10% | 0.90 | 0.93 | 82 / 24 | 17 / 24 | 1.00 | 1.00 |
| One range, last 10% | 0.84 | 0.95 | 149 / 24 | 16 / 24 | 1.00 | 1.00 |
| 60 ranges of 10,000 rows | 0.84 | 0.94 | 122 / 26 | 17 / 26 | 1.08 | 1.08 |
| 600 ranges of 1,000 rows | 0.83 | 1.02 to 1.05 | 140 / 40 | 27 / 40 | 4.99 | 1.54 |

| Layout | Bytes shipped, B | Bytes shipped, CG | CG / B |
|---|---|---|---|
| One range (any position) | 23.2 MB | 23.2 MB | 1.00 |
| 60 ranges of 10,000 rows | 24.8 MB | 26.0 MB | 1.05 |
| 600 ranges of 1,000 rows | 40.3 MB | 48.1 MB (about 94.8 MB before) | 1.19 |

- A filtered run no longer costs extra requests: a CG reader now makes fewer requests than
  a plain-table reader in every layout.
- What remains with many short ranges is the edge effect: a matching base batch needs every
  column group batch that overlaps it, and column group batches are not aligned with base batches.
- The remaining 5% to 7% on one contiguous range is the client's stitch cost, as in an
  unfiltered read (poll CPU about 124 ms against 110 ms per scan).
- The range at the start of the log became 5% to 6% slower with the change (3,787,007 to
  3,602,112 rows/s) while the others gained; all three positions now cost the same. The
  cause was not investigated.
- With 70,000-row column group batches, one range gives CG / B of 0.93 to 0.99, with 1.02 to 1.17
  group rows received per row returned (the partial column group batches at the edges of the
  range).
- At an 8 MB fetch size the ratios are 0.94 to 1.01.
- A base-only projection with the same filter runs at 1.00 of table A, with the same bytes
  and the same number of requests.
- A filter that leaves one batch of the 6 million rows takes two requests and about 11 ms
  on both tables.
- Unfiltered reads did not move with the change on one bucket (every case within 1%). The
  four-bucket read measured 3% lower in a single run in which the plain table moved by a
  similar amount; it was not repeated.

**11. After the merge with current main.** Results 1 to 10 were measured on the POC's
original base. The set was repeated after the merge with main at `438f3679b`, on the same
machine with the same protocol. Upstream changed in between, so the plain tables moved as
well; ratios are the comparison.

| Case | Before the merge | After |
|---|---|---|
| Wide group, 1 MB, projected / unprojected (CG / B) | 0.80 / 0.92 | 0.78 / 0.90 |
| Wide group, 8 MB, projected / unprojected | 0.88 / 1.01 | 0.88 / 1.01 |
| Base-only read (CG / A) | 1.00 | 1.00 |
| Wide base, 1,000-row column group batches, projected / unprojected | 0.96 / 0.92 | 0.94 / 0.94 |
| Wide base, 150,000-row column group batches | 1.00 / 0.94 | 0.98 / 0.96 |
| Four buckets, projected / unprojected | 0.84 to 0.88 / 0.96 to 0.99 | 0.87 to 0.88 / 0.97 to 1.00 |
| Filter, one range, 1,000-row column group batches | 0.93 to 0.95 | 0.93 to 0.95 |
| Filter, 60 ranges / 600 ranges | 0.94 / 1.02 to 1.05 | 0.92 / 1.04 |
| Storage, wide base (CG / B, CG / (A + B)) | 0.9996 / 0.510 | 0.9996 / 0.510 |
| `appendColumns`, 1 / 1000 rows per call (rows/s) | 16,575 / 6,899,450 | 16,757 / 6,995,487 |
| Gated reader, idle fetch requests/s | 4 | 4 |

- Rows and bytes shipped per row used, the number of fetch requests, the bytes of the base
  log, column group bytes per row and the client's held memory are unchanged.
- The wide-group ratios at 1 MB fell by 0.02 because the plain table became about 2% faster;
  CG moved by less than 1%.
- On a wide base, projected stitched reads became 2% to 3% slower in absolute terms while
  the plain table lost 0.6%. This is outside the run-to-run spread and was not explained.
- One measurement differed between JVM launches: a stitched read of the wide base came out
  at 0.88 of B in three launches and 0.98 in a fourth. Result 12 repeats it in six launches.
- Base append throughput cannot be distinguished between CG and A in either tree (the
  spreads overlap completely).
- A plain-table reader at the high watermark is now woken about 6 ms after an append; before
  the merge it took 380 ms. A group reader is woken 0.6 ms after the enrichment write is
  acknowledged, as before.

**12. On the final tree.** The set was repeated on the tree with the routing bucket count,
`VARIANT` handling and the writer's resend (`a534a2870`), built from clean, with the same
harness and parameters as result 11.

- **Nothing moved beyond the run-to-run spread.** Every read and filter ratio is within
  0.01 to 0.02 of result 11 (wide group at 1 MB 0.79 / 0.92, at 8 MB 0.87 / 1.00; wide base
  0.94 / 0.93 and 0.98 / 0.95; one filter range 0.94 to 0.96, 60 ranges 0.93 to 0.94, 600
  ranges 1.04). Rows and bytes shipped, fetch counts, bytes on disk, the gated reader's
  request rate and the client's held memory are identical.
- **`appendColumns` shows no cost from the bucket-count lookup, the leader's check or the
  resend wrapper.** One row per call: 16,735 to 16,793 rows/s in three launches (16,757 in
  result 11). 1,000 rows per call: 6.46 to 7.07 million rows/s (6.99 million).
- **Base append.** On the wide base, CG is 0.94 to 1.00 of A in three launches. On small rows
  the ratio depends on which table the harness writes first (0.79 to 0.88 with A first, 0.93
  to 1.00 with CG first), so parity is not shown more tightly than about 10% there.
- **The launch-dependent read is bimodal.** In six fresh launches the stitched read of the
  wide base cost either 200 to 203 or 242 to 243 ns of poll CPU per row, with nothing in
  between, giving 0.89 to 0.99 of B projected and 0.87 to 0.99 unprojected. The plain tables
  vary by launch as well (A's base-only read by 14%), and the two launches where CG is slow
  are the two where A and B are slowest. The cause was not found. A wide-base stitched read
  should be quoted as that range, not as one figure.
- **`VARIANT` in the base, with and without a group** (2 million rows, three launches each).

| CG / plain | Shredding off | Shredding on |
|---|---|---|
| Base append | 0.95 to 0.97 | 0.99 |
| Read, base columns only | 0.95 to 1.01 | 0.99 to 1.00 |
| Read, all columns (stitched) | 0.94 to 1.01 | 0.96 to 0.98 |

  The shredded base log is byte for byte the same size on both tables, so shredding is
  applied on a column-group table. CG append is 1% to 5% below plain in all six launches;
  the sign is consistent but single chunks vary by 15%.
- Not exercised: the resend itself (the harness never changes a bucket count) and
  replication factor 3.

**13. The batching writer.** Measured on `e2a95e2ba` (client changes only), three launches
per write figure. "Awaited" means the caller waits for each call, which forces one request
and one column group batch per call, as every earlier result did.

| Narrow group, rows/s | Result |
|---|---|
| One row per call, not awaited (batching writer) | 2.5 to 2.8 million |
| One row per call, awaited | 14,000 to 14,500 |
| 1,000 rows per call, awaited | 6.2 to 6.6 million |
| 1,000 rows per call, not awaited | 13.2 to 15.0 million |
| Plain append of table B, for scale | 4.6 to 5.5 million |

- **A caller that passes one row at a time no longer produces small batches.** Its column
  group log takes 12.7 bytes per row, in batches of thousands of rows, the same as a caller
  passing 1,000 rows per call; one row per call awaited takes 368. For the wide group the
  figures are 1.1 to 1.4 million rows/s and 771 bytes per row (1,040 awaited).
- **The read that small batches made slow is gone for such a caller.** A table enriched one
  row per call through the batching writer reads at 0.97 to 0.98 of B projected and 0.94 to
  0.95 unprojected, against 0.24 and 0.59 when every call is awaited. A caller that flushes
  or awaits every row still gets the slow table.
- **Latency.** With the default `client.writer.batch-timeout` of 100 ms, a producer of one
  row every 2 ms sees its calls acknowledged after a median of 52 ms and 105 ms at the 99th
  percentile: the wait for the batch to seal, plus about 5 ms.
- **Back-pressure.** With a 256 KB buffer and 64 KB batches throughput fell smoothly (2.55
  million rows/s on the narrow group, 0.77 million on the wide one) and no call failed.
- **Caller threads.** Two threads writing to two buckets of a table give 1.3 to 1.5 times
  one thread; four give no more than two. Rows are encoded under one lock per table.
- **Costs.** The awaited paths are slower than before the rewrite: one row per call by 13%
  to 15% (16,700 to about 14,300 rows/s), 1,000 rows per call by 5% to 7%. And with a small
  batch size a large call is cut into several batches that go out one at a time: 1,000 wide
  rows per call at a 256 KB batch size reach 1.4 million rows/s not awaited against 1.8
  million awaited; at the 2 MB default it is 2.1 to 2.4 million.
- **A caveat on every read ratio in this section.** All of them were taken with base tables
  written in 256 KB batches, the test cluster's client setting. In one launch with base
  tables written at the 2 MB default, table B read 38% faster and the stitched read of the
  narrow group on the wide base was 0.84 to 0.87 of B instead of 0.95 to 0.97. This has not
  been repeated, and that read is known to vary between launches (result 12).
- Reads, storage and client memory elsewhere are unchanged. Not run: replication factor 3.

**Not measured.** Filter pushdown at other fetch sizes, with more than one bucket or on other schemas; remote and tiered reads; revision 1 for comparison; response size and
client memory with many groups projected; more than two groups projected together; follower
fetch cost under enrichment load; concurrent base writes during reads; more than one
reader or writer; a real network; anything in Flink.

## Compatibility, deprecation and migration

- **Tables without column groups** are untouched: no new files, no new fields on the wire,
  same code path.
- **Why old clients must be kept out.** The group tag is an attribute of a column in the
  schema, and the base log of such a table stores only default-group columns. A client that
  does not know about groups sees the full column list. If it wrote, it would append full-row
  batches that every reader then decodes as base-only rows; if it read, it would decode
  base-only batches against the full schema. The server does not inspect the row type of an
  appended batch today, so this has to be prevented explicitly.
- **Mechanism.** The API versions of `ProduceLog`, `FetchLog` and `LimitScan` are raised. A
  request at the old version for a table that has column groups is rejected with an
  unsupported-version error for that bucket (one request can span tables). Requests at the
  old version for tables without groups are served as today. The request header already
  carries a per-request API version that the tablet server reads, and an unsupported-version
  error code exists; this would be the first version bump of these APIs. The gate applies to
  all clients, including the Rust client and any future protocol endpoint. Replica fetches
  are not client requests and are not subject to it. (The Kafka-protocol fetch and produce handlers are stubs
  at present, so nothing regresses there.)
- **First release.** Only the Java client implements the new versions, and through it Flink
  (intended for all supported versions; planner behaviour checked on 1.18 to 2.2), Spark (reads only) and lake tiering. A base-only mode for other clients is not free, because
  the schema id in a base batch resolves to the full schema for them; it is left to the
  client implementations.
- **Upgrade order.** All tablet servers and the coordinator must be upgraded before a table
  with column groups is created. An old follower would never report a group cursor, so
  `HW_g` would stay at 0 and the group's readers would see nothing: it fails closed. Fluss
  has no cluster feature-version mechanism to enforce the order, so it is a documented
  requirement. A cluster that has such tables cannot be downgraded.
- **Revision 1 POC.** Nothing from revision 1 was released; there is no migration.

## Test plan

| Area | Coverage |
|---|---|
| Schema | Group declaration, name rules, JSON round trip, DDL round trip, invalid configurations |
| Column group log | Write validation table in order, duplicate acknowledgement, roll, index lookup across segments, recovery, truncation, retention advance |
| Read | Base-only fetch byte-identical to a plain table; stitched read with misaligned batches; multiple groups; ceiling inside a batch; batch timestamps and offsets preserved; group-only projection; gated reader parks and wakes |
| Split cursor | Every batch of every stream shipped once whichever stream is wider; base-only, group-only and mixed responses; held rows dropped on seek, leader change, error and remote response; implausible held offsets ignored; no column group batch at or beyond its `HW_g` is served |
| Filter pushdown | Predicate on base columns pushed down and remapped; predicate touching a group column not pushed down; filtered scan stops at the response range across segments; reader moved past filtered rows while holding rows |
| Replication | `HW_g` never above min ISR `LEO_g`; propagation to followers; enrichment-job lag alone never shrinks the ISR; a follower whose column group replication is stuck is removed after the replica lag time; a follower below `HW_g` in two consecutive fetches is removed at the next ISR check; promotion truncates to `min(LEO_g, base LEO)`; re-admission requires group catch-up; demoted replica discards uncommitted column group rows; follower reset with tiered base; checkpoint round trip; clean failover does not expose or lose served rows |
| Tiering | Base tiers and frees local disk while a group lags; enrichment of a range whose base is remote only; mixed-tier read; manifest compatibility; expiry of remote column group segments |
| Lake | Lake offset never above `HW_g` of included groups; excluded group; altering the exclusion |
| Flink | Views resolve (including groups named `lake_x` and `changelog`); insert into the source view and select from the sink view rejected; position from another group or a recreated partition rejected; source starts at `HW_g` on start, restore, stale savepoint, restore without state and rescale; restore with async rows in flight; rebalance and skew under backpressure do not raise a false gap; a dropped row fails through the gap timeout; unaligned checkpoints; bounded backfill terminates, including a restore without state after the split was read to its end; restored in-flight rows from an older read session are discarded; null and forged positions rejected; leader change between the source's and the sink's cursor lookup; two groups in one `StatementSet`; `FlussEnrichment.map` and `orderedWait` |
| Compatibility | Old-version produce, fetch and limit scan rejected on group tables and served on others |
| Performance | The measurements listed under *Performance*, kept as a repeatable harness; JMH for CPU per stitched row on the client |

Documentation: a page on column groups under table design (declaring groups, the read
contract, the batching requirement for enrichment writers, limits), and the Flink views in
the Flink connector pages.

## Rejected alternatives

- **Server merge-on-read (revision 1).** Re-encodes every batch that touches a group; loses
  zero-copy and batch metadata.
- **Server-side splice.** See the comparison under *Read path*.
- **Per-row index over a single enrichment file (revision 1).** Replaced by the column group log.
- **Gating base tiering on enrichment (revision 1).** Lets a stalled job fill local disk, and
  every relief valve removes the base data that late enrichment needs.
- **Keeping column group logs out of ISR membership.** Shrinking the ISR on base lag only was
  considered, to isolate base availability from enrichment. It left no way to remove a replica
  whose column group replication had failed, which would pin `HW_g`.
- **Capping the rows of a column group batch** instead of a per-stream cursor. A tuning rule that
  the writer's default batch size already violates, and it works against the batching the
  design asks for.
- **Timeout then fill with null.** Weakens the read contract; left to a follow-up.
- **Flink alternatives A to E** and the DataStream alternatives: see *Flink integration*.
- **Overlay table keyed by offset; column groups without a watermark; segment-granular
  column append.** As in revision 1: each leaves completeness to the consumer or gives up
  row-level enrichment.
- **Inline `COLUMN GROUP` clause in DDL.** Needs parser changes in Flink; the table option
  form is enough for now.

## Open questions for the thread

1. Is it acceptable that non-Java clients can neither read nor write tables with column
   groups in the first release? This is the main cost of the client stitch.
2. Adding a group to an existing table: backfill semantics or from-now semantics?
3. Names of the two Flink views (`$pending$<group>`, `$enrich$<group>`).
4. Is a default limit of 16 column groups per table (`table.column-groups.max`) acceptable,
   or should there be no limit?

## POC status

Branch `fip45-v2-shadow-log` at https://github.com/leekeiabstraction/fluss. It was built on
upstream main at `da69aee23` and has since been merged with main at `438f3679b`. The tests
below were run again after the merge, and so were the measurements (see *Performance*,
result 11).

The POC was reviewed and tested after each change; the significant findings are listed
below.

**Implemented and covered by tests**

| Area | What exists | Tests |
|---|---|---|
| Column group log storage | `ColumnGroupLog` on standard segments; write validation in the order given above; duplicate acknowledgement; recovery of every segment after an unclean shutdown; truncation on demotion and promotion; asynchronous flush of rolled segments; watermark advanced under a lock | `ColumnGroupLogTest` (24), `ColumnGroupOffsetCheckpointFileTest` (3) |
| Read path | Gate at `HW_g`; base and group bytes as file slices; one common offset range per response; per-stream split cursor in its own request field; column group reads through the offset index; no batch at or beyond a group's `HW_g` is sent; client merge-join; base-only projections on the unchanged path; `listOffsets` with a group | `ColumnGroupReplicaTest` (24), `ColumnGroupITCase` (7), `ColumnGroupHeldRowsITCase` (3), `RetainedRowsTest` (44) |
| Filter pushdown | Predicate remapped to the base schema, not pushed down when it refers to a group column; statistics for default-group columns; filtered scan bounded by the response range; reader moved past filtered rows while holding rows; group batches sent only for base batches that passed; client refuses a base record behind a gap at or beyond the watermark | `ColumnGroupFilterFetchTest` (4), `ColumnGroupFilterSegmentsTest` (15), `ColumnGroupFilterITCase` (7), `ColumnGroupFilterSegmentsITCase` (2) |
| Gated readers | Parked in the delayed-fetch purgatory; completed when rows are servable for every touched group, at once on loss of leadership, and with out-of-range when retention passes them | in `ColumnGroupReplicaTest`, `ColumnGroupRemoteFetchTest` (4) |
| Replication | Follower cursor and column group append in the replica fetch; column group high watermark over the maximal ISR, unreported follower counts as 0; `acks=all` waits for `HW_g`, including for duplicate replays; `acks=0` rejected; follower reset; leader-only retention | `ColumnGroupReplicaTest`, `ColumnGroupReplicationTest` (6, three replica managers with real fetcher threads) |
| ISR | Expansion requires group catch-up; time-based shrink on stuck column group replication; immediate shrink below `HW_g`; enrichment-job lag alone never shrinks the ISR | in `ColumnGroupReplicaTest` |
| Durability and failover | Column group high-watermark checkpoint, written after the base checkpoint and treated as empty when unreadable; nothing seeded from the local end offset on promotion; demoted replica drops its uncommitted column group tail; failover while a follower's watermark trails | `ColumnGroupReplicationTest`, `ColumnGroupReplicationITCase` (3, replication factor 3, stops the leader tablet server) |
| Decoupled tiering | Base tiers and frees local disk with zero enrichment; `appendColumns` succeeds for offsets whose base rows are remote only; read with remote base and inline group rows | `ColumnGroupRemoteLogITCase` (1), `ColumnGroupRemoteFetchTest` |
| Bucket counts per partition | Routing bucket count on `ProduceLogColumns`, validated by the leader; writes and stitched reads on partitions with 2 and 4 buckets of one table | `ColumnGroupRescaleITCase` |
| `VARIANT` columns | Unshredded in the default group and in an appended group, with column and field projections; shredded in the default group with hints translated to base-row positions | `ColumnGroupVariantITCase` (2), `ColumnGroupFetchPlanTest` (3) |
| Client writer | Batching per (bucket, group) by size, timeout and flush; one request in flight in offset order; a call spanning batches; cut to the leader's end offset on overlap, including replay from the committed watermark; retry with metadata refresh on a leader change and on no response; failure of a batch fails what is queued behind it, and new rows wait for a request still on the wire; back-pressure; first of two writers wins; writer replaced when the table is created again; 4,000 one-row calls give under 200 batches; writes across a leader change at replication factor 3 | `ColumnGroupWriterTest` (35), `ColumnGroupBatchingITCase` (4), `ColumnGroupRescaleITCase` (5) |
| End to end | Partitioned table at replication factor 3; two groups read alone and together with one lagging; wide group read across many fetches with seeks | `ColumnGroupITCase` |

Test results: 83 column-group tests in the server module and 113 in the
client module pass, as do the existing suites around the changed code (`ReplicaManagerTest`,
`AdjustIsrTest`, `LogTabletTest`, `LocalLogTest`, `RemoteLogManagerTest`, `RemoteLogITCase`,
`ReplicaFetcherITCase`, the scanner suites and others).

Three test issues seen on the original base, none caused by the POC, did not occur after
the merge with current main: an intermittent failure of
`RemoteLogDownloaderTest.testPrefetchNum`, a hang of `FlussTableITCase.testAppendAndPoll`
after `testAppendWhileTableMaybeNotReady`, and two storage-size gauge tests in `ReplicaTest`
failing when sharing a JVM with `RemoteLogManagerTest`.

The merge changed the POC in these ways:

- Upstream now bounds the filtered scan in `LocalLog.read` itself; the POC's own bound was
  dropped in favour of it.
- The POC's API key, error codes and protobuf field numbers were moved behind the ones
  upstream has taken since.
- Variant shredding and field hints, which upstream added, are keyed by column position;
  the POC translates them to base-row positions for default-group columns (see *Other read
  paths*).
- `ProduceLogColumns` carries the routing bucket count that upstream added for partitions
  with different bucket counts. A request rejected on that count is sent once more after a
  metadata refresh.
- `ReplicaManager` exceeds the 3000-line file limit with the POC's hooks and has a
  checkstyle suppression in the POC.

**Found while building and reviewing it**

- Before the mixed-tier read was implemented, a group projection over a tiered base range
  returned base rows without group columns, silently. The client now refuses a remote
  segment when the response lacks rows for a projected group.
- A follower cannot evaluate the log storage start offset, which is why the retention and
  effective-`HW_g` rules in this document are leader-only. The lake offset must not be part
  of it: the first POC used a start offset that included the lake, which would have wedged
  readers of a lake-enabled table.
- The column group high watermark was advanced without a lock and could move backwards under
  concurrent follower fetches.
- Column group segments were never flushed.
- Bounding the base read and the group read independently halved the throughput of a wide
  group; the common range and the split cursor came from that measurement.
- The split cursor as first built spun when retention passed a reader holding base rows,
  kept every response buffer until the held batch ended, and let another bucket's decode
  overwrite a held batch. All three are fixed and tested.
- A cursor on the base stream alone left the mirror case: large column group batches on a wide
  base were shipped up to 47 times. The cursor is now per stream.
- Filter pushdown did not work on a table with column groups, in three ways. The writer
  wrote no batch statistics; the server built the predicate against the full row type; and
  a reader holding rows looped when a response carried only a filtered end offset.
- Once filters could drop batches, a filtered scan ran past the end of the response range
  into the next segment, and a reader whose group lagged by more than a segment skipped
  rows that were never evaluated. The loop is existing code that the base log rarely
  reaches, because its bound is the high watermark; a bound far below the log end made it
  routine. Upstream main has since bounded this scan, and the POC uses that; the client
  also refuses a response that would move it across such a gap.
- With a filter, the group was read for the whole offset range of a response, and that read
  set the end of the range. A selective filter received five group rows per row returned,
  and a long filtered run took many requests to cross. The server now reads the base log
  first.

**Known gaps in what is implemented**

- A parked reader is not woken when the leader's own tiering task moves the log storage
  start past it; it waits out its maximum wait.
- Retention of a column group log is all or nothing and lazy: the column group start advances only when
  the log storage start passes `LEO_g`, on the next `appendColumns`, and column group segments are
  not trimmed otherwise.
- `append(row)` ignores a non-null group column where the design rejects it; group names
  are not checked for uniqueness ignoring case; group bytes are not counted against the
  request-level fetch budget; `listOffsets` with a group exists in the RPC and on the
  server but has no `Admin` overload yet.
- Unclean recovery scans every column group segment, because column group logs have no recovery point.
- The split cursor does not apply to reads whose base rows come from remote storage.
- The decoded batch a reader holds per stream and bucket has no budget of its own (up to
  6 MB measured at 150,000-row column group batches).
- With a filter and base rows in remote storage, group rows are still sent for the whole
  offset range, including base rows the filter dropped. A filtered read can scan the base
  log twice in one fetch when a group's byte budget does not cover the first scan. Held
  base rows followed by a filtered tail are scanned again by the next fetch.
- The client's read statistics do not count base rows read from remote segments.
- Bytes-out is counted on each read of the log, so a fetch that is parked and then
  completed counts its bytes twice. This is existing behaviour for base bytes, and group
  bytes now share it. A predicate that refers to a group column anywhere is not pushed down at all, even
  when it is an `AND` with a side that could be.
- Batch reads in Arrow form (`pollBatches`) are not supported with a group projected.
- For offsets that exist only in the lake, a group reader waits out its fetch and gets
  nothing; there is no stitched read from the lake.
- A seek during an in-flight fetch can pair the old response with the new position. This
  is existing client behaviour; the POC closes it only for fetches that announce held rows.
- When a column group batch straddles `HW_g` (a violation of the batch-boundary rule), the
  server withholds it and logs once; nothing else surfaces it.
- Several integration tests use wall-clock windows and are timing-sensitive.
- Client writer: a newer handle of a table (after a schema change) closes the writer that
  older `AppendWriter`s of the same client use, and they must be recreated; rows are encoded
  under one lock per table, so callers writing to different buckets of a table do not run in
  parallel; a call that spans batches is reported failed as a whole when a later batch fails.
  Its timeout tests run on the wall clock, and two of its close-path guards have no test
  that fails without them.
- The failover windows that need leader epochs (see *Replication and durability*) are
  described and partly tested, not closed. The state in which a second failover loses served
  rows is not produced by any test.
- Not covered by a test: the server pruning shredded children on a table with column
  groups (a client cannot observe it); column groups with consumer-group offset resets; flush failure isolation, an old server ignoring the held offsets,
  a filter over more than 16 fully filtered segments, a filter with base rows in remote
  storage.

**Not in the POC**

- Upload of column group segments to remote storage and the manifest change. The
  mixed-tier read works but re-downloads the base segment when inline group rows run out.
- In the client writer: one request per leader for several buckets (each batch of a
  (bucket, group) is its own request), encoding outside the writer's table-wide lock, and
  metrics.
- API version gate for old clients; the group limit; metrics; trimming of column group segments.
- Lake tiering changes, including `table.datalake.excluded-column-groups`; the bounded
  stopping offset in the Spark batch source; the whole Flink connector surface.

**Performance results** are in *Performance*, under *Measured results*.
