<!--
Copyright IBM Corp.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
-->

# JSON index design: read path, counts and aggregations

Part of the JSON index design (draft 8): start with the [overview](DESIGN.md), which maps every section to its
document. This document holds sections 10, 11; section numbers are shared by all the documents.

## 10. Read path

Two paths reach the index:

| Path | Used by | Replicas | Rows come from |
| :--- | :--- | :--- | :--- |
| **Range read** with the custom expression | unsorted filter queries | the replicas of the consistency level, per range | the replicas that searched |
| **Search verb**: search, then fetch | sorted queries, BM25, vector search, `json_index_count`, aggregations | one replica per range | point reads by key at the requested consistency level |

### 10.1 Plan

`JsonIndexGroup.queryPlanFor` returns one plan for the whole expression, and **no plan for a single-partition
read**: point reads never use the index (section 10.2).

- **Indexes of the plan**: the document index and only the path indexes the expression uses (a `$match`, a sort
  on a path added by `sortable`, a vector or BM25 sort). The coordinator filters replicas by the status of these
  only, so a path index being built does not affect queries that do not use it.
- **Fingerprint.** The coordinator adds to the expression a fingerprint of the definitions it used: those
  indexes, and the options of the document index that shape fields. A replica accepts it when its serving
  generation contains them, and fails the read with `IndexNotAvailableException` otherwise.
- The expression is built through `Index.customExpressionFor` on coordinators and on replicas (a change to the
  deserialization of row filters, opt-in per index class). Its `isSatisfiedBy` runs the matcher.
- A range command with a custom expression and no plan on the replica fails instead of scanning.
- **Row estimate.** The range-read machinery of this fork asks the plan for the matches **on the local node**
  (`getEstimatedResultRows`) and divides by the tokens and the replication factor itself. The plan returns the
  local count of the most selective clause (document frequency or point count; a string range is estimated by a
  bounded walk of its terms, because Lucene's own estimate for it is the size of the field). A coordinator with
  no local shards for the table (another datacenter, a coordinator-only node, an index being built) asks one
  replica for the estimate with a small request, and caches it per query shape for a few seconds.

### 10.2 Point reads

A query whose CQL restrictions, or top-level `_id` equality ([section 5.4](03-CQL.md)), give the full partition key is a
single-partition read: each replica reads the row and applies the matcher.

- Always fresh; one read. No index status is involved.
- Replica filtering protection, read repair and speculative retry apply. Correct at `SERIAL` for one key.

### 10.3 Unsorted filter queries

**Coordinator.** A standard range read at the requested consistency level, shaped by the estimate:

| Local estimate | Rounds |
| :--- | :--- |
| enough to fill the page within a few ranges | starts on the few ranges that should fill it and grows |
| zero or a few matches | **one round**: every replica receives all its ranges in one request (the cap of `cores × 10` ranges per round is lifted for it) and returns at most `limit` rows; the coordinator merges by token. Its memory is bounded by `search_merge_space`: when replicas return more than it holds the query continues in rounds |

Changes to grouped range reads ([section 13](10-PROJECT.md)), all opt-in by the plan so that SAI's queries keep today's behaviour:

- **Per-replica limit with a stop position.** A replica that serves several ranges of a round is asked for its
  share of the page, with a margin, and its response says **where it stopped**: a token, or "ranges complete". The
  coordinator emits rows only up to the lowest stop position among the replicas still open, then sends one new
  grouped request for the rest. Without the stop position a share limit loses rows: at `ONE` there is no
  short-read protection, and above it the replica looks exhausted.
- **Concurrency.** The existing code counts the returned rows twice when it recomputes the concurrency of the next
  round; that is fixed.
- **Replica filtering protection in batches.** The coordinator asks the silent replicas for the returned keys,
  merges, and re-evaluates the filter with the matcher. Today it sends one blocking request per key; the
  completion reads of a page are batched per replica. With one row per partition its cached-rows thresholds never
  trigger: the bound is the read deadline.
- **Retry.** A replica that answers with an index error, or that reports part of a range as not indexed, has
  those ranges sent to another replica, with a second request context for that endpoint (the grouped coordinator
  allows one per endpoint today). An attempt owns its ranges: answers of an abandoned attempt are discarded
  whole.
- **Deadlines.** Every phase of a statement counts from its start, so a retry after a full timeout has no time
  left. Each replica attempt gets `search_attempt_timeout` (default a third of the range timeout); when it
  passes, the ranges go to another replica while the first is still awaited.

**Replica.** One search per request over the shards that intersect its ranges, in ring order:

- The ranges become sorted, disjoint doc-id intervals per segment (the shard is sorted by token).
- Token order holds inside a segment only. The searcher advances through **token windows**: for each window it
  collects the matches of every segment and merges them by token, then key bytes. The window grows geometrically
  while it yields too few rows and is bounded in hits, so the memory of a request is bounded by its page.
- The lead clause is chosen by cost; the other clauses verify candidates from doc values where they have them.
- For each hit the replica reads the row with the JSON column, applies the matcher and returns the row as stored.
  A rejected candidate does not count against the tombstone thresholds of the read.
- One searcher per request, released when the iterator closes; never kept across pages.
- **Bounds.** The readers are wrapped so that the read's deadline interrupts term enumerations and point
  traversals. Two guardrails fail a **range read** with their own reasons: `max_docs_visited` and
  `max_rejected_candidates` (candidates read and rejected by the matcher; placeholders are not counted, accepted
  rows neither). They do not apply to the search verb, which has its own bounds (section 10.4).

**Cost of a page** on a replica: per shard it opens, the matches of the lead clause inside the token windows,
plus a fixed cost per segment, clause **and window** (30 to 60 segments per shard; a selective filter needs a few
windows per page). It does not depend on the page number when the clauses that verify have doc values. Shapes
that degrade toward building a set over the segment, or a scan of the window, and are stopped by the guardrails:
ranges and large `$in` on **catch-all** paths; filters made only of negations when few rows qualify
(`$exists: false`, `$ne`); `$nin` with many values; paths with many `_trunc` documents. A warning is returned for
a negation-only filter.

**Read repair.** Range reads of this fork group ranges per replica by default, and that path repairs nothing.
With grouping disabled (a system property, or DSE compatibility) range reads repair, and send one request per
range. Monotonic reads hold for point reads only.

**Paging.** Standard `PartitionRangeQueryPager`: the next page starts after the last key. Pages never repeat a
key; a row that changes during paging may be missed or included.

### 10.4 Search verb: search, then fetch

```mermaid
sequenceDiagram
  participant C as coordinator
  participant R as one replica per range
  participant B as replicas of each key
  C->>R: search: filter, sort, cursor, K, exact ranges
  R-->>C: top K entries (sort key or score, token, key) + ranges not completely indexed
  C->>R: those ranges, on another replica
  C->>C: merge, keep the best K plus a margin
  C->>B: read those rows by key, at the requested consistency level, in windows
  B-->>C: rows
  C->>C: matcher, recompute sort keys, final order and limit
```

**The invariant.** The coordinator assigns **every range of the query to exactly one replica**, checks it before
sending, and fails the query if a range has no assignable replica. Everything below about routing is an
optimization on top of it.

**Protocol.** A new internode verb, `JSON_INDEX_SEARCH`, never sent to a node whose release does not know it.

| | |
| :--- | :--- |
| Request | expression with fingerprint, kind (sort, count, aggregation), exact token ranges, K, `nowInSec` of the statement (replicas and matcher must agree on what is expired), elapsed time, deadline, tracing session |
| Response | entries or partial aggregates; the sub-ranges **not indexed** and the sub-ranges **incomplete** (pending sstables, [section 9.2](05-BUILDS-LIFECYCLE.md)); warnings; counters for tracing |
| Stage and limits | the read stage; per node at most `search_max_concurrent` requests, beyond which the replica answers overloaded and the coordinator moves the ranges; payload bounded by K and `aggregation_space` |
| Ownership | a replica rejects, with a retriable reason, a range it does not own or no longer has (range reads do not check this; here it is cheap) |
| Timeout | `search_attempt_timeout` per attempt inside the statement's budget; the coordinator cancels the request when it gives up |
| Not supported | `NODE_LOCAL`, transient replicas (rejected) |

**Search.** Each replica answers with its top K entries, not rows: an entry is the sort key (up to 257 bytes per
string sort path) or the score, the token and the key. The coordinator's memory is replicas × K × entry size,
under `search_merge_space` per request and `search_space` node-wide (requests wait for it briefly, then fail).

- A range reported **not indexed** is searched on another replica; if none can, the query fails
  (`INDEX_NOT_AVAILABLE`).
- A range reported **incomplete** is searched on another replica when one is complete; otherwise the first answer
  is used and the response to the client carries a warning.

**Fetch.** Point reads by key at the consistency level of the statement, with everything a point read has:
freshness, read repair, speculative retry. The reads carry no row filter: the matcher runs on the coordinator
after reconciliation, so replica filtering protection is not involved. `SERIAL` is rejected.

- Keys are read in windows of `fetch_window` (default 128) in flight, in final order, and the fetch stops when
  `LIMIT` rows are accepted. Its memory is bounded in bytes by `search_merge_space`.
- A row that no longer matches, or whose recomputed sort key falls outside the page, is dropped. The coordinator
  fetches a **margin** (`fetch_margin`, default 10% of K, at least 10) beyond K; when that is not enough it
  searches again for the entries after the last one it has, at most `search_max_rounds` (3) times, then fails
  with "too many stale entries".
- **Dropped keys are reported back** to the replica that supplied them, which enqueues refresh entries: a stale
  entry at the top of a sort is paid for once, not by every query.
- **Time.** The statement has one budget: the search attempts share the range timeout, and the fetch must start
  with at least `fetch_min_time` left or the query fails early with a timeout.

**Sort key.** Each sort path has one field, `o:p`, indexed as a keyword term **and** a sorted doc value: a type
byte followed by an order-preserving encoding of the canonical value (numbers by their exact order: the sortable
`double`, then for integers of magnitude 2^53 or more the exact `long`; strings by their first `sort_key_bytes`
bytes, default 256; dates; booleans). Every valid document has a key for every sort path, with an explicit
"missing" key, so a segment is dense in the field. The order **is defined on this key**, in the index and in the
matcher. A query with several sort paths is one Lucene sort on `(o:p1, o:p2, …, _token)`.

**Skipping.** With the terms index Lucene's comparator skips documents that cannot enter the top K; with a doc
value alone it visits every match. Measured on 2 million documents in one segment, match-all, K = 10:

| Sort field | Documents visited |
| :--- | :--- |
| doc value only (draft 7) | 2,000,000 |
| term + doc value | 82,873 |
| term + doc value, K = 1000 | 2,000,000 |
| two keys, the first with 5 distinct values | 400,436 |
| numeric point field | 3,012 |

So: a single-key sort with a small K skips most of a segment; a large K, or a first key with few distinct values,
does not; and a sort path that only ever holds numbers or dates is better served by its point field (`d:p`,
`t:p`), which the replica uses as the leading sort when the path's `o:p` terms show one type in the segment.
Tombstones have no key and use a missing value that is never competitive (last ascending, first descending), so
they do not stop the skipping. Segments are searched in parallel on the search executor in groups: the first
group fixes a bottom value that the later ones start from, since Lucene 9.8 shares no bound between slices.

- **Bounds for the search verb**: the deadline, and `search_max_docs_visited` per replica request (default 500
  million, a few seconds of one thread at the 70 million documents per second measured in memory). A broad sort
  with a large K, a count and an aggregation are scans of their matches by nature; the limit is there to state
  it.
- **Order.** Missing, null, number, string, object, array, boolean, date; descending reverses everything. Objects
  and arrays are unordered among themselves. Strings by UTF-8 bytes of their first `sort_key_bytes`. Ties: token,
  then key bytes, ascending in both directions. Lucene would break a full tie by document id, which differs
  between replicas, so the replica searches after the cursor's sort keys and token with no document id, collects
  the whole group of documents that share that token, and drops the keys up to the cursor itself.
- **`_recheck` and `_trunc` documents.** A rule-5 tie and a legacy cell have a valid sort key and are sorted
  normally. A placeholder, or a document cut on a sort path, has none: it is excluded from the Lucene top K, and
  the replica reads those rows (inside its ranges and the filter), computes their keys and merges them, up to
  `max_rejected_candidates`. Past that bound the range is reported not indexed.
- **Paging.** Top-K queries are not pageable by the native protocol. Deep paging is explicit:
  `"after": [<sort key of each path>, <token>, <key>]`, taken from the last row of the previous page:
  - a sort key element is the JSON value itself, with `{"$missing": true}` for a missing path; a string longer
    than `sort_key_bytes` may be sent whole and is cut by the coordinator; the token is the row's `token(pk)`;
    the key is the `_id` literal, or its 128-bit hash in hexadecimal when longer than 1024 bytes;
  - an optional `"route"` value returned in a client warning of the first page pins the choice of replicas for
    the following pages, when they are still available.
  `skip` is served as a top (skip + limit) of entries, bounded by `search_merge_space`; it counts index entries,
  not verified rows, so stale entries inside the skipped part shift the page.
- **Pages are not a snapshot.** A row whose indexed sort value is stale on the replica searched is dropped on the
  page where the index puts it and lies before the cursor afterwards: the traversal never returns it. A row
  updated to a later position after it was returned comes back again. Pinning the route narrows both; reported
  stale keys shorten them.
- A sorted query without `LIMIT`, or with a `LIMIT` above `search_max_limit` (default 10,000), is rejected.
- Rejected with `sort`: aggregates, `GROUP BY`, `DISTINCT`.

**Routing: one copy of the data, on as few nodes as possible.** Each range must be searched once, and the
replication factor gives a choice of replicas. Choosing them range by range contacts practically every node and
makes each search a part of what it holds. The coordinator instead covers the ring with **whole nodes**:

- **When a datacenter has exactly as many racks with nodes as its replication factor** (with
  `NetworkTopologyStrategy`), every rack holds exactly one replica of every range, with vnodes and with racks of
  different sizes. The coordinator picks **one rack** and asks each of its nodes for all the ranges it
  replicates. A third of the nodes are contacted at RF 3, each searches everything it has, nothing is searched
  twice. **This is the deployment the design recommends for search-heavy tables**;
- with more racks than the replication factor a rack does **not** hold every range (replicas go to RF distinct
  racks out of more), and with one rack or `SimpleStrategy` there is no such structure. The coordinator then
  builds a cover greedily: the node that replicates the most unassigned ranges, ties broken at random, until the
  ring is covered. Simulated with 16 tokens per node at RF 3 this contacts 56% to 71% of the nodes (42% with
  single tokens), most of which search part of what they hold;
- the rack, or the first node of the cover, is chosen per query among the candidates whose nodes are all live,
  queryable and not reported incomplete, weighted by the snitch's scores; a rack with fewer nodes holds a copy on
  fewer machines and is weighted down;
- a node that is down, not queryable or failing has its ranges given to their other replicas;
- **datacenter**: the local one for `LOCAL_*` levels and whenever it replicates the keyspace; otherwise the
  nearest datacenter that does.

**Cost.** A search-verb query costs one copy's worth of work. For work proportional to the data, cluster
throughput is proportional to the number of nodes divided by the data, whatever the replication factor: a higher
RF contacts fewer nodes that each hold more. Adding nodes shortens such queries and raises their throughput in
proportion. Queries whose cost per node is fixed and small gain nothing from more nodes ([section 18](08-SCALABILITY.md)).

### 10.5 Consistency levels

| Level | Unsorted filter | Point read | Search verb: the fetch |
| :--- | :--- | :--- | :--- |
| `ONE` | one queryable replica by snitch order, possibly in another datacenter when the local ones are building | as a base read | as a base read |
| `LOCAL_ONE` | one queryable replica of the local datacenter | as a base read | as a base read |
| `TWO`, `THREE`, `QUORUM`, `LOCAL_QUORUM` | that many queryable replicas, with replica filtering protection | as a base read | as a base read |
| `EACH_QUORUM` | as `QUORUM`; when the queryable replicas are too few in total the read fails with an index reason, when one datacenter alone lacks them it is an unavailable error | as a base read | as a base read |
| `ALL` | fails while any replica is building | as a base read | as a base read |
| `SERIAL`, `LOCAL_SERIAL` | runs as `QUORUM` / `LOCAL_QUORUM` without Paxos | linearizable, one key | rejected |

- The **search** of a search-verb query reads one replica per range at every level (guarantee 2).
- When too few replicas have a queryable index the read fails with `INDEX_NOT_AVAILABLE` or
  `INDEX_BUILD_IN_PROGRESS`.
- **Availability.** A node whose index is not queryable counts as down for index queries, and a range a node
  reports as not indexed counts as down for that range only. A ring-wide query at `QUORUM` with RF 3 fails when
  two replicas of any range are down or not indexed. This is why a failure concerns one shard's range, why most
  failures are repaired in minutes ([section 6.6](04-WRITE-PATH.md)), and why generation builds keep the current generation serving.
- `degraded_index_reads` (node-wide, per table, or `"degraded": true` in the expression) lets a coordinator serve
  a range from fewer queryable replicas than the level asks, with a client warning and a metric. It lowers the
  effective level and is listed in guarantee 2.
- No level gives read-your-writes inside the refresh window for a filter query.

### 10.6 Index status

Through `SecondaryIndexManager.makeIndexQueryable` / `makeIndexNonQueryable`, gossiped by `IndexStatusManager`
with the existing five codes; nothing new is added to gossip.

**Two levels.**

- **Per range, reported by the replica in its answers**: not indexed (a failed, rebuilding or disabled shard, an
  unindexed unknown sstable, a dirty range past `max_dirty_keys`, too many placeholders, a rescan after truncate)
  and incomplete (pending sstables). Coordinators route around them range by range (sections 10.3, 10.4) and
  remember them for a short time.
- **Per node, gossiped**: the JSON indexes of a table become not queryable on a node when more than
  `max_unindexed_percent` (default 25) of its token span is not indexed, when the journal cannot be written, or
  when the index is disabled.

- `isQueryable`: `BUILD_SUCCEEDED`.
- **Startup.** The node publishes its JSON indexes as not queryable in the first gossip state of its new
  generation. They become queryable when the shards are open and the placeholders are in place ([section 6.5](04-WRITE-PATH.md)):
  minutes, not a rebuild. Nothing unbounded runs before the node joins, except the indexing of a bootstrap.
- **A peer that restarted.** Peers reset a node's index statuses when its gossip generation changes (a change in
  `IndexStatusManager`) and treat it as **not queryable until its status arrives**, with a timeout after which it
  is tried; this differs from a peer never heard of by a coordinator that just started, which is tried at once
  and answers with a clean error if it is not ready. A replica checks its own status on every read.
- **Size of the gossiped value.** All the index statuses of a node share one gossip value, limited to 65,535
  bytes by its serialization; exceeding it breaks the node's gossip. Every node publishes every index of the
  schema, so the size is computed **from the schema**, in the legacy status format (about twice the compact one,
  written whenever the cluster's minimum version is unknown, which includes the minute after any restart) and
  with the longest status name. `CREATE INDEX` is refused above 48 KiB of that. If a value is still too long at
  publish time the node keeps its previous value and raises an alert.
- **A node receiving a datacenter rebuild** (`nodetool rebuild`) reports its JSON indexes as building until the
  operation ends when `rebuild_marks_index_building` is set, so `LOCAL_*` queries fail instead of returning
  partial results. By default it behaves as base reads do: no traffic before the rebuild completes.
- **Availability arithmetic**, 200 nodes, RF 3, one shard failure per node per month repaired in 30 minutes:
  with per-range reporting a `QUORUM` query fails only when two replicas of the **same shard-sized range** are
  out together, minutes per year; with whole-node status it was about 5 hours a month.

## 11. Counts and aggregations

Index-only work goes through the search verb: one replica per range, exact ranges, each range owned by one
attempt (a late answer of an abandoned attempt is discarded whole), merged on the coordinator. Replicated data is
counted once.

**How `SELECT` reaches it.** A native function cannot redirect execution by itself: `SelectStatement` detects
`json_index_count(doc)` or `json_index_aggs(doc)` as the **only** selection and replaces the read with a
search-verb request (a change, [section 13](10-PROJECT.md)). Accepted forms: that single selection, an optional `expr` (without
it, every valid document), an optional `token()` range. Rejected: other selected columns, two such functions,
`GROUP BY`, `LIMIT`, `sort`. With a partition key or `_id` restriction the result is computed from the rows read
([section 5.4](03-CQL.md)).

**Count.** `SELECT json_index_count(doc) FROM t WHERE expr(...)` returns the number of index documents that match
the filter: one Lucene count per shard. It is approximate: it reflects the refresh lag, stale and `_late` entries
([section 7](04-WRITE-PATH.md)), the one replica read per range, and the candidates that the matcher would reject (lossy strings,
`_trunc` documents, placeholders). `SELECT count(*)` is checked against the base rows and bounded ([section 5.2](03-CQL.md));
it is still subject to guarantee 2.

**Aggregations** (later phase): OpenSearch-style, on **sort paths**.

- **Arrays are flattened, for aggregations only**: `an:p` (numbers), `at:p` (dates) and `as:p` (strings and
  booleans, with a type byte, capped at `max_exact_bytes`: longer strings share the bucket of their prefix) hold
  every scalar reachable at `p` with arrays traversed at any level. A numeric aggregation counts a document once
  per value; a terms aggregation once per distinct value.
- **No global ordinals.** A terms aggregation counts per segment: a dense array when the segment has few distinct
  values, otherwise a hash map, both under `aggregation_space` per request; segments are merged by term bytes.
  A request that would exceed the budget fails.
- **Coordinator bound.** The request names `shard_size` (default `size × 1.5 + 10`, as OpenSearch); the
  coordinator fails it when replicas × `shard_size` exceeds `aggregation_max_buckets`, and holds the partial
  results under `search_merge_space`.
- **Approximate by default**, for the same reasons as the count, and because documents cut on the path
  (`_trunc`) contribute partial values: the response returns their number.
- **`"verify": true`.** The replica reads every matching row, drops what the matcher rejects and aggregates the
  values of the stored JSON. One base read per match: refused when the estimated matches exceed
  `verify_max_rows` (default 1,000,000 cluster-wide).
- Sub-aggregations are not supported in the first version.
- The deadline cancels the search on the replica.

| Aggregation | Partial result of a replica | Merge | Error |
| :--- | :--- | :--- | :--- |
| count, sum, min, max, avg, stats | count, sum, min, max | sums and extremes | `double` arithmetic |
| terms | the top `shard_size` buckets with typed keys, the count of the last one, the count of the others | sum per key | reported per bucket and in total, as OpenSearch |
| histogram, date histogram | counts per bucket | sum per bucket | none |
| cardinality | HyperLogLog sketch | sketch union | sketch error |
| percentiles | a log-bucketed sketch over the sign, exponent and leading mantissa bits of the `double` | bucket sums | 1% relative, on any range of values |

HDR histograms were measured unusable here: one that recorded 1e-9 throws on 1e12. Mixed types at a path: numeric
aggregations read `an:p`, date ones `at:p`, terms aggregations read all three and keep typed keys. Sketches carry
a format version; HyperLogLog comes from a library already in the build.

The result is OpenSearch's response JSON in one `text` cell.
