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

Part of the JSON index design (draft 9): start with the [overview](DESIGN.md), which maps every section to its
document. This document holds sections 10, 11; section numbers are shared by all the documents.

## 10. Read path

Two paths reach the index:

| Path | Used by | Replicas | Rows come from |
| :--- | :--- | :--- | :--- |
| **Range read** with the custom expression | unsorted filter queries, `SELECT count(*)` with `expr` | the replicas of the consistency level, per range | the replicas that searched |
| **Search verb**: search, then fetch | sorted queries, BM25, vector search, `json_index_count`, aggregations | one replica per range | point reads by key at the requested consistency level; counts and aggregations read no row |

What bounds the cost of each query shape is in section 10.7.

### 10.1 Plan

`JsonIndexGroup.queryPlanFor(RowFilter, boolean singlePartition)` returns one plan for the whole expression, and
**no plan for a single-partition read**, whatever the index hints and the property that lets reads of full keys skip
the indexes: point reads never use the index (section 10.2). The second argument is new; its default implementation
calls the present method ([section 13](10-PROJECT.md)). It is given both when the command is created and when a
replica deserializes it.

- **Indexes of the plan**: the document index and only the path indexes the expression uses (a `$match`, a sort
  on a path added by `sortable`, a vector or BM25 sort). The coordinator filters replicas by the status of these
  only, so a path index being built does not affect queries that do not use it.
- **Grouping.** `supportsMultiRangeReadCommand()` returns true: a replica receives all its ranges of a round in one
  request, and section 10.3 is built on that. Where the coordinator cannot group (the system property
  `cassandra.range_read_endpoint_grouping_enabled` is false, or the node is in DSE compatibility mode) a range
  read with `expr` is rejected with an error that says so; point reads work.
- **Fingerprint.** The coordinator adds to the expression a fingerprint of the definitions it used: the creation
  nonces of those indexes, never their names, which can be used again. The nonce of the document index stands for
  its options, which are frozen. A replica accepts it when its serving generation contains them, and fails the read
  with `INDEX_NOT_AVAILABLE` otherwise.
- **Unknown index.** A replica that does not know the index yet, or no longer, deserializes the expression as
  unresolvable and fails the read when it executes it, with `INDEX_NOT_AVAILABLE` and one rate-limited log line. The
  coordinator treats this reason as retriable on another replica.
- The expression is built through `Index.customExpressionFor` on coordinators and on replicas (a change to the
  deserialization of row filters, opt-in by a capability of the index). Its `isSatisfiedBy` runs the matcher.
- A range command with a custom expression and no plan on the replica fails instead of scanning.
- **Row estimate.** The range-read machinery of this fork asks the plan for the matches **on the local node**
  (`getEstimatedResultRows`) and divides by the tokens and the replication factor itself. The plan returns the
  local count of the most selective clause (document frequency or point count; a string range is estimated by a
  bounded walk of its terms, because Lucene's own estimate for it is the size of the field). It is computed on the
  8 largest local segments and scaled by the documents, and kept for 10 seconds per table and filter, so the pages
  of a query share it. A coordinator with no local shards for the table (another datacenter, a coordinator-only
  node, an index being built) has no estimate and uses one round (section 10.3).

### 10.2 Point reads

A query whose CQL restrictions, or top-level `_id` equality ([section 5.4](03-CQL.md)), give the full partition key is a
single-partition read: each replica reads the row and applies the matcher.

- Always fresh; one read. No index status is involved.
- Restrictions on other columns are accepted with `expr` at `ONE` and `LOCAL_ONE` only, as for range reads
  ([section 5.2](03-CQL.md)).
- Replica filtering protection, read repair and speculative retry apply. Correct at `SERIAL` for one key.

### 10.3 Unsorted filter queries

**Coordinator.** A range read at the requested consistency level, grouped by replica and shaped by the estimate:

| Local estimate | Rounds |
| :--- | :--- |
| enough to fill the page within a few ranges | starts on the few ranges that should fill it and grows |
| zero, a few matches, or none available | **one round**: every replica receives all its ranges in one request (the cap of `cores × 10` ranges per round is lifted for it); the coordinator merges by token |

**What a request and an answer carry.** Two message parameters, each starting with a version byte. A node skips a
parameter it does not know, so the messaging version does not change; neither has a pre-4.0 name, so they are never
sent to such a peer. A replica that does not know them does not know the index either and is not contacted
([section 5.2](03-CQL.md)).

| Parameter | On | Content |
| :--- | :--- | :--- |
| `INDEX_READ_REQUEST` | the request | row limit of this replica, byte limit of this replica, time elapsed since the query started (for `"refresh": "wait_for"`, [section 6.4](04-WRITE-PATH.md)) |
| `INDEX_READ_RESULT` | the successful answer | **stop position**: a token, or "ranges complete"; sub-ranges **not indexed**; sub-ranges **incomplete** (section 10.6) |

An answer to a request that carried the first parameter always carries the second; without it the attempt is
treated as failed.

- **Per-replica limits with a stop position.** The row limit is the replica's share of the page with a margin of
  half; the byte limit is `search_merge_space` divided by the replicas of the round. The replica stops at whichever
  comes first, but never before it has returned one row or moved past one token, and says where it stopped: every
  match up to and including the stop token is in the answer. The coordinator emits rows only up to the lowest stop
  position among the replicas that are not complete, then sends one new grouped request for the rest. So the memory
  of a round is bounded **before** the answers arrive. Without the stop position a share limit loses rows: at `ONE`
  there is no short-read protection, and above it the replica looks exhausted.
- **Short-read protection is off** for plans with a stop position: continuing after the lowest stop position
  replaces it, and also covers rows the coordinator drops after the merge.
- **Other columns.** Above one-replica levels `expr` cannot be combined with restrictions on other columns
  ([section 5.2](03-CQL.md)), so a replica never applies half of an intersection. At `ONE` and `LOCAL_ONE` the
  replica applies the whole filter, and only the rows that pass count toward its limits.
- **Concurrency.** The existing code counts the returned rows twice when it recomputes the concurrency of the next
  round. It is corrected only for plans that ask for it; SAI and plain range reads keep today's round sizes.
- **Replica filtering protection in batches.** The coordinator asks the silent replicas for the returned keys,
  merges, and re-evaluates the filter with the matcher. Today it sends one blocking request per key. For plans that
  opt in, a separate implementation reads the keys in windows of at most `fetch_window`, in parallel, and releases a
  window before the next one. It counts what it caches in bytes, under `search_merge_space`, instead of the
  cached-rows thresholds, which count every row once per replica.
- **Attempts.** A request to one replica is an attempt. Its ranges are given to other replicas when it fails with a
  retriable reason (`INDEX_NOT_AVAILABLE`, `INDEX_BUILD_IN_PROGRESS`, `INDEX_OVERLOADED`, a lost connection) or when
  it is slow (below); a range it reports **not indexed** is read again, as the whole range of its handler, from
  another replica. The grouped coordinator allows one request context per endpoint today; a retry adds a second one.
  **The first complete answer for a range wins and closes the other attempts for it**; the choice is made once.
- **Slow attempts.** Moving work away from a node helps when that node is an outlier, and multiplies the load when
  every node is busy. So an unanswered attempt is moved only when at most `search_max_moved` (default 2) attempts of
  the round are unanswered, and it has run for more than three times the median of the answered ones, at least 100
  ms; when none has answered, for more than a third of the statement's timeout. A request with
  `"refresh": "wait_for"` gets `refresh_max_interval_ms` more. Otherwise the coordinator waits until the deadline.
- **Incomplete ranges.** Coordinators prefer complete replicas (section 10.6). When the level could be reached only
  with replicas that reported part of a range incomplete, the rows are returned with a client warning, or the query
  fails when the expression has `"strict": true`.
- **Deadline.** Every phase of a statement counts from its start.

**Replica.** One search per request over the shards that intersect its ranges, in ring order:

- **Ranges.** A Cassandra range `(a, b]` becomes the token interval `[a + 1, b]`; a range that wraps is two intervals;
  the minimum token on either side is an open end. When the range starts at a key (a following page) the interval
  starts at that key's token and the keys up to it are dropped. Adjacent ranges are merged first.
- The intervals become sorted, disjoint doc-id intervals per segment (the shard is sorted by token). They are kept per
  segment for the set of ranges the node replicates, until the ring changes; a request that covers all of them uses
  the kept ones, and skips the check for a segment whose documents all lie inside.
- Token order holds inside a segment only. The searcher advances through **token windows**: for each window it
  collects the matches of every segment and merges them by token, then key bytes. The window grows geometrically
  while it yields too few rows and is bounded in hits, so the memory of a request is bounded by its page.
- The lead clause is chosen by cost; the other clauses verify candidates from doc values where they have them.
- For each hit the replica reads the row with the JSON column, applies the matcher and returns the row as stored.
  A rejected candidate does not count against the tombstone thresholds of the read.
- One searcher per request, released when the iterator closes; never kept across pages. A query takes its reader
  first and reads the shard's set of dedicated paths afterwards, so the set covers every document it sees
  ([section 4.5](02-DOCUMENT-MODEL.md)). The searcher skips Lucene's count of clauses ([section 5.3](03-CQL.md)).
- **Threads.** Range reads run on the read stage. At most `filter_max_concurrent` (default half of
  `concurrent_reads`) with a JSON plan run at once on a node; the next ones are parked without a thread, as
  `"refresh": "wait_for"` requests are ([section 6.4](04-WRITE-PATH.md)), so point reads always find a free thread.
- **Bounds.** The readers are wrapped so that the read's deadline interrupts term enumerations and point
  traversals. Two guardrails end **one request**, not the query: `max_docs_visited` and `max_rejected_candidates`
  (candidates read and rejected by the matcher; accepted rows are not counted). When one is reached at the end of a
  token the replica answers with the rows it has and its stop position, and the coordinator continues from there
  until the page is full or the statement's deadline passes; then the query times out. Work that a clause does for a
  whole segment, such as building a set, is not counted: a continuation would repeat it. Returning a short page to
  the client instead is a later change: the pager takes a page below its size as the end.
- **Placeholders** ([section 6.5](04-WRITE-PATH.md)) are candidates of every filter and are not counted as rejected.
  They have their own bound, `max_recheck_rows` (default 1,000) per request: when the ranges of a request hold more,
  the slices with the most are reported not indexed until the rest fits.

**Cost of a page** on a replica: per shard it opens, the matches of the lead clause inside the token windows,
plus a fixed cost per segment, clause **and window** (30 to 60 segments per shard; a selective filter needs a few
windows per page). It does not depend on the page number when the clauses that verify have doc values. Shapes
that degrade toward building a set over the segment, or a scan of the window: ranges and large `$in` on
**catch-all** paths; filters made only of negations when few rows qualify (`$exists: false`, `$ne`); `$nin` with many
values; paths with many `_trunc` documents. A warning is returned for a negation-only filter.

**Read repair.** Range reads grouped by replica repair nothing. Monotonic reads hold for point reads only.

**Paging.** Standard `PartitionRangeQueryPager`: the next page starts after the last key. Pages never repeat a
key; a row that changes during paging may be missed or included.

### 10.4 Search verb: search, then fetch

```mermaid
sequenceDiagram
  participant C as coordinator
  participant R as one replica per range
  participant B as replicas of each key
  C->>R: search: filter, sort, start position, exact ranges, share of K
  R-->>C: entries (sort key or score, token, key), bound, excluded ranges
  C->>R: excluded ranges, to another replica
  loop until LIMIT rows are verified and no better one can exist
    C->>C: merge; entries up to the lowest bound are final
    C->>B: read those rows by key, at the requested consistency level, in windows
    B-->>C: rows; matcher, recomputed sort keys
    C->>R: continue from your bound (only replicas that hold the merge back)
  end
```

**Position.** The place of an entry in the result order: its sort key for each path (or its score), then its token,
then its key bytes. Positions are total: two entries never tie.

**The invariants.** Everything below about routing is an optimization on top of them.

1. **Every range of the query is searched by exactly one attempt**, checked before sending. A range with no
   assignable replica fails the query with `INDEX_NOT_AVAILABLE`.
2. **Every answer states its bound**: "exhausted", or the position up to which it is complete. All that the replica's
   index holds for the ranges of the attempt, up to the bound, is in the entries sent so far; nothing is known after it.
3. **The frontier** is the lowest bound over all the ranges of the query. A range not answered yet has the start
   position as its bound. **Only entries up to the frontier may be used.** An entry after it may be preceded by one that
   a truncated replica has not sent.

**Merge, continue, verify.** Let `K = LIMIT` and `W = K + skip + margin` (`fetch_margin`: 10% of K, at least 10).

1. **Share.** Each replica is first asked for `max(32, 1.5 × W × its part of the ring)` entries, at most `W`. With
   one rack of 16 nodes and `LIMIT 10000` that is about 1,030 entries per node, 16,500 in all, instead of 11,000 per
   node.
2. **Merge** the entries by position and compute the frontier. The first `skip` entries up to the frontier are passed
   over without reading their rows.
3. **Verify** the entries up to the frontier in order, in windows of at most `fetch_window` (default 128) keys:
   fetch the row, apply the matcher, recompute the sort keys from the row. A row that does not match is dropped. A
   row that matches is **verified** at its recomputed position; one that lies before the start of the page is
   dropped.
4. **Stop** when `LIMIT` rows are verified and neither the frontier nor any entry still to verify lies before the
   `LIMIT`-th verified row; or when every attempt is exhausted and every entry verified. The first `LIMIT` verified
   rows, in order of recomputed position, are the answer.
5. **Continue.** While the frontier holds the result back, the coordinator takes the position of the last entry it needs
   among those it has, and asks each attempt whose bound lies before it, or every truncated attempt when there are too
   few entries, to continue **from its own bound**. Each request to the same attempt asks for four times the previous
   number, at most `search_max_limit`.

- A replica keeps no state between two requests: a continuation is a new search that starts after a position. A key
  that comes back at another position, because its document changed meanwhile, is used once.
- When a replica fails between two requests, another one continues its ranges from the same bound.
- **By score.** Scores differ between replicas and refreshes, so a continuation of a BM25 or vector search asks the
  replica again, from the start, for more entries, and the coordinator ignores the keys it has already seen. When the
  replica is replaced, its entries that are not verified yet are dropped and its ranges start again. The largest
  request is `search_max_limit` entries, for a vector search `vector_max_limit` plus its margin: when that is not
  enough the rows verified are returned, with a warning. A BM25 row is verified at the score of its entry, a vector
  row at its recomputed similarity ([section 14](07-SEARCH.md)).
- **There is no limit on the number of rounds.** Stale entries at the head of a sort cost rounds, not a failure: the
  loop ends at the statement's deadline, with a timeout.

**Memory of the coordinator**, per statement, under `search_merge_space` (default 64 MiB), reserved from `search_space`
node-wide (a statement waits for it briefly, then fails with `INDEX_OVERLOADED`):

- each request carries a byte limit: the free part of the space divided by the requests being sent. A replica that
  reaches it answers with a lower bound, and at least one entry;
- an entry is freed when it is verified or dropped. If the space is still full, the entries furthest in the order are
  discarded and the bound of the attempts they came from moves back to their last entry kept;
- an entry is about 320 bytes with one string sort path, so `LIMIT 10000` needs 5 MB of entries, and a few more
  under skew. The rows of the answer count too: the JSON column of a verified row is freed when the statement does
  not select it. When the verified rows alone exceed the space the query fails with `INDEX_RESULT_TOO_LARGE`, which
  names the setting and asks for a lower `LIMIT`. For a vector sort the verified rows count in `search_space` only
  ([section 14.2](07-SEARCH.md)).

**Verbs.** Four constants of `Verb`, with ids reserved above the range Cassandra uses
([section 13](10-PROJECT.md)), sent only to nodes whose release knows them:

| Verb | Use |
| :--- | :--- |
| `JSON_INDEX_SEARCH_REQ` / `_RSP` | the search, below. The message expires at the statement's deadline, not at the verb's default |
| `JSON_INDEX_CANCEL_REQ`, one way | a search id: the replica stops the search and frees its slot. Sent when the statement ends, or the attempt was replaced. If it is lost the deadline does the same |
| `JSON_INDEX_STALE_KEYS_REQ`, one way | table, up to 1,000 keys (with the vector id for a vector entry): the replica enqueues refresh entries, or drops the message when their share of the queue is full ([section 6.3](04-WRITE-PATH.md)) |

`JSON_INDEX_SEARCH_REQ`:

| Field | Content |
| :--- | :--- |
| version | of this payload, one byte |
| search id | a UUID per attempt, used by the cancel verb |
| table id, expression | the bytes of the custom expression, with the fingerprint (section 10.1) |
| kind | sort, BM25, vector, count, aggregation |
| ranges | the exact token ranges of the attempt |
| start | absent, or a position: only entries strictly after it are wanted. Sort only |
| max entries, max bytes | the limits of this answer |
| accept incomplete | false: incomplete ranges are left out and listed; true: they are searched |
| nowInSec | of the statement: replicas and matcher must agree on what is expired |
| elapsed | time since the statement started, for `"refresh": "wait_for"` |

`JSON_INDEX_SEARCH_RSP`. A failure is an ordinary failure answer with its reason:

| Field | Content |
| :--- | :--- |
| version | one byte |
| excluded ranges | (range, reason, index) for each sub-range **not** searched. The index is the vector index when the report holds for it alone (section 10.6). Reasons: `NOT_INDEXED`, `INCOMPLETE` (only when incomplete ranges are not accepted), `NOT_OWNED` (the node does not replicate it, or no longer) |
| incomplete ranges | the sub-ranges searched although incomplete, with the index as above |
| entries | in order: sort key of each path or score; token; key; vector id for a vector search |
| bound | "exhausted", or a position. It can lie **after** the last entry, when the replica examined and dropped the following ones |
| partial result | of a count or an aggregation (section 11), with the documents that could contribute only in part |
| notes | code and count, turned into client warnings: documents without a usable sort key or score that were left out |
| counters | segments, documents visited, rows read, time queued, time searching: for tracing and metrics |

| | |
| :--- | :--- |
| Threads | never the read stage. The verb handler only admits the request; its segments run on the search executor (`search_threads`, half of the cores by default), and the last one sends the answer. Segments of different requests take turns, and one request holds at most half of the threads. Segments of a vector search run on their own executor (`vector_search_threads`) |
| Admission on the replica | `search_max_concurrent` slots; a request costs the part of the node's ranges it covers, at least an eighth of a slot. Beyond, it waits at most `search_queue_timeout` (default 250 ms), then answers `INDEX_OVERLOADED`. A vector request takes no slot: it is admitted by its estimated cost ([section 14.2](07-SEARCH.md)) |
| Overload at the coordinator | the ranges of overloaded attempts are given to other replicas **once** per statement; a second overload fails it with a read failure of reason `INDEX_OVERLOADED`. It is not the protocol's overloaded error, which drivers retry on the next coordinator. A coordinator runs at most `search_max_statements` (default 128) search-verb statements |
| Slow attempts | the rule of section 10.3, with the same `search_max_moved`; the unit of choice is the whole attempt: either its own answer or those of all its substitutes, whichever is complete first |
| Not supported | `NODE_LOCAL`, `SERIAL` and `LOCAL_SERIAL`, transient replicas: rejected |
| Metrics | per kind: statements, attempts, continuations, moved attempts, overloaded answers, entries received and dropped, rows fetched, incomplete ranges used, latency of search and fetch, time queued |

**Excluded and incomplete ranges.** A replica searches everything it was asked for except the ranges it lists as
excluded, so entries and partial results never have to be split afterwards and nothing is counted twice. The
coordinator gives an excluded range to another replica:

- the first attempts do not accept incomplete ranges;
- when every candidate for a range is incomplete, as reported now or remembered (section 10.6), one of them is asked
  again with "accept incomplete" and the client gets a warning. With `"strict": true` in the expression the query
  fails with `INDEX_RANGE_INCOMPLETE` instead;
- a range that no replica has indexed fails the query with `INDEX_NOT_AVAILABLE`.

**Fetch.** Point reads by key at the consistency level of the statement, with everything a point read has:
freshness, read repair, speculative retry. The reads carry no row filter: the matcher runs on the coordinator
after reconciliation, so replica filtering protection is not involved.

- **The replica that supplied the entry is always contacted**, and is the one asked for the data while the others give
  digests. At `ONE` and `LOCAL_ONE` it is the only one; another replica is asked when it does not answer within the
  table's speculative retry delay. So a row that only the searched replica has is found, and read repair reaches the
  replica whose index is behind.
- **Stale keys.** When the merged row does not match, or has another position than the entry, and the supplier's digest
  or data agreed with the result, the coordinator reports the key to the supplier: its base row is right and its
  index is not. When the supplier's version was older nothing is reported: read repair writes the row, and the write
  path updates the index. A stale entry is therefore paid for until the supplier has refreshed, not by every
  query.
- **Time.** The statement has one budget, the range timeout; the first fetch must start with at least `fetch_min_time`
  left or the query fails early with a timeout.

**Search on the replica.** The replica returns entries, never rows, but reads some rows of its own:

- **Entries superseded since the last refresh.** For each entry the replica probes the shard's version maps
  ([section 6.3](04-WRITE-PATH.md)), which hold the keys written since the last refresh. When the key is there it
  reads its local base row, applies the matcher and gives the entry its current position, or drops it. A work queue
  that consumes the head of its sort (`status = pending` by `createdAt`) is served correctly this way: the consumed
  rows are dropped on the replica that indexed the change. Dropping without reading would hide rows whose update
  left the position unchanged. An entry whose current position lies after the bound is sent all the same, and used
  when the frontier reaches it.
- **Documents without a usable sort key.** A document cut at the root may carry the "missing" key in place of its
  value; a placeholder and a rejected document ([section 6.6](04-WRITE-PATH.md)) have none. The search excludes them
  by their terms: `_trunc` "cut at the root", and `_recheck` without `_doc`. The replica reads those rows, inside its
  ranges, and merges the ones that match and lie between the start and the bound at their computed position. Other
  cuts do not affect sort keys, which are computed from the parsed document, and a legacy cell (`_recheck` with
  `_doc`) has a valid key: both are sorted normally.
- **Documents without a usable score.** A BM25 sort leaves out the documents without indexed text (placeholders,
  rejected documents, documents over `max_document_bytes`) and a note counts them. A text cut by `max_analyzed_tokens`
  is returned with the score of its indexed tokens ([section 14.1](07-SEARCH.md)).
- **Bound.** These reads count toward `max_recheck_rows` (default 1,000) per request. Placeholders beyond it make
  their slices not indexed, as in section 10.3. Cut and rejected documents beyond it make their ranges **incomplete**
  for this query: they exist on every replica and must not make a table unsortable. Superseded entries beyond it end
  the answer: the bound is the last position examined.

**Sort key.** Each sort path has one field, `o:<nonce>:<path>`, `o:p` for short, indexed as a keyword term **and** a
sorted doc value: a type byte followed by an order-preserving encoding of the canonical value. The type bytes and test
vectors are in [section 4.7](02-DOCUMENT-MODEL.md):

- numbers: the largest `double` not above the number, in its 8-byte sortable form; for an integer of magnitude 2^53
  or more, then the exact `long` in its 8-byte sortable form. Rounding **down** matters: with the nearest `double`,
  2^63 and `Long.MAX_VALUE` would share their first 8 bytes and compare in the wrong order. The byte order is the
  exact numeric order of [section 4.4](02-DOCUMENT-MODEL.md). An unrepresentable number sorts after all the others;
- strings: their first `sort_key_bytes` bytes, default 256; dates: the sortable `long`; booleans: one byte; objects and
  arrays: the type byte only.

Every valid document has a key for every sort path, with an explicit "missing" key, so a segment is dense in the
field. The order **is defined on this key**, in the index and in the matcher.

**Order.** Missing, null, number, string, object, array, boolean, date; descending reverses everything. Objects
and arrays are unordered among themselves. Strings by UTF-8 bytes of their first `sort_key_bytes`. Ties: token,
then key bytes, ascending in both directions, for scores too.

**Finding the best entries of a segment.** A segment is sorted by token and ties are broken by ascending token, so
the postings of one `o:p` term are already in result order. Two ways, chosen per segment:

- **Term walk.** Walk the terms of `o:p` in order (for descending, backwards through the ordinals of the doc value)
  from the start position, and take postings in order until enough entries are found. Each posting is checked: live,
  not expired, inside the token intervals, not excluded, matching the filter. The filter is checked in batches: the
  next candidates are sorted by document id, tested against one pass of the filter, and put back in order.
- **Lucene's sort** on `(o:p1, o:p2, …, _token)` over the matches of the filter, for selective filters. Its
  comparator skips part of the documents through the terms index.

With `n` entries wanted and a filter that matches a part `d` of the `N` documents of the segment, the walk examines
about `n / d` documents and the sort at most `d × N`: the walk is used when the first is smaller. When filter and
sort key are correlated the estimate can be wrong: a walk that has examined four times its estimate continues as a
Lucene sort from its current position.

**Several sort paths.** The walk runs on the first path. A term that matches more documents than are still wanted
is a tie group, and the same choice is made again inside it, with the term as one more filter clause and the next
sort path. A first key with few distinct values is therefore cheap too.

**Across segments.** The segments of the node are searched in parallel and share the worst of the best `n` entries found
so far: a walk stops at the first term after it.

Measured on 2 million documents in one segment, no filter, one sort path; both return the same list:

| Values of the sort path | K | Documents visited by Lucene's sort | By the term walk |
| :--- | :--- | :--- | :--- |
| 5 distinct | 20 | 400,491 | 20 |
| unique | 1,100 | 2,000,000 | 1,100 |
| unique | 11,000 | 2,000,000 (113 ms) | 11,000 (4 ms) |

There is no limit on the documents a search may visit: the deadline interrupts it, as in section 10.3.

**`LIMIT`, `skip`, cursor.** Top-K queries are not pageable by the native protocol: all the rows return in one page.

- `LIMIT` is required, and `LIMIT + skip` may not exceed `search_max_limit` (default 10,000).
- `skip` counts index entries, not verified rows, so stale entries inside the skipped part shift the page.
- **Deep paging is explicit**: `"after": [<sort key of each path>, <key>]`, from the last row of the previous page.
  It is the start position of the search.

| Element | Form |
| :--- | :--- |
| Sort key | the JSON value itself, `null` included; `{"$missing": true}` for a missing path; `{"$type": "object"}` or `{"$type": "array"}` for an object or an array. A string longer than `sort_key_bytes` may be cut by the client at any character after that many bytes |
| Key, one column | the `_id` literal of [section 5.4](03-CQL.md) |
| Key, several columns | an array with one literal per key column, in order, with the conversions of the same table |
| Key longer than 1024 bytes, optional form | `{"$hash": "<128-bit hash, hexadecimal>", "$token": "<token as a string>"}` |

The token is computed from the key and never sent as a JSON number, which clients that read numbers as `double`
would corrupt. A search from a cursor starts at its sort keys and token included, and drops the keys up to the
cursor's own (with the hash form, up to and including the key that has this hash).

- **Route.** `"route": "new"` on the first page returns a client warning of the exact form
  `json_index.route=<value>`; sending the value back as `"route"` on the next pages searches the same replicas while
  they are available. The value is `rack:<name>` or `seed:<number>`, below.
- **Pages are not a snapshot.** A row whose indexed sort value is stale on the replica searched is dropped on the
  page where the index puts it, unless its real position is on that page too; when it lies before the cursor
  afterwards the traversal never returns it. A row updated to a later position after it was returned comes back again.
  Pinning the route narrows both; reported stale keys shorten them.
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
  builds a cover greedily: the node that replicates the most unassigned ranges, ties broken by a random seed, until
  the ring is covered. Simulated with 16 tokens per node at RF 3 this contacts 56% to 71% of the nodes (42% with
  single tokens), most of which search part of what they hold;
- the rack, or the first node of the cover, is chosen per query among the candidates whose nodes are all live,
  queryable and not reported incomplete, weighted by the snitch's scores; a rack with fewer nodes holds a copy on
  fewer machines and is weighted down. When no rack qualifies, the one with the fewest missing ranges is taken;
- a node that is down, not queryable or failing, and a range known to be not indexed on it, have their ranges given to
  their other replicas;
- **datacenter**: the local one for `LOCAL_*` levels and whenever it replicates the keyspace; otherwise the
  nearest datacenter that does.

**Cost.** A search-verb query costs one copy's worth of work. For work proportional to the data, cluster throughput
is proportional to the number of nodes divided by the data, whatever the replication factor: a higher RF contacts
fewer nodes that each hold more. Adding nodes shortens such queries and raises their throughput in proportion.
Queries whose cost per node is fixed and small gain nothing from more nodes ([section 18](08-SCALABILITY.md)).

**Tests** that this section requires: ranges with very unequal shares of the best rows; more stale entries at the head
than the first share; a work queue consumed at its head, and a bulk delete of the newest rows, under a constant
query load; a replica lost between two continuations; excluded ranges in counts; `LIMIT 10000` with all rows on one
node; every cursor form.

### 10.5 Consistency levels

| Level | Unsorted filter | Point read | Search verb: the fetch |
| :--- | :--- | :--- | :--- |
| `ONE` | one queryable replica by snitch order, possibly in another datacenter when the local ones are building | as a base read | the replica that supplied the entry |
| `LOCAL_ONE` | one queryable replica of the local datacenter | as a base read | the replica that supplied the entry |
| `TWO`, `THREE`, `QUORUM`, `LOCAL_QUORUM` | that many queryable replicas, with replica filtering protection | as a base read | as a base read, the supplier included |
| `EACH_QUORUM` | as `QUORUM`; when the queryable replicas are too few in total the read fails with an index reason, when one datacenter alone lacks them it is an unavailable error | as a base read | as a base read, the supplier included |
| `ALL` | fails while any replica is building | as a base read | as a base read |
| `SERIAL`, `LOCAL_SERIAL` | runs as `QUORUM` / `LOCAL_QUORUM` without Paxos | linearizable, one key | rejected |

- The **search** of a search-verb query reads one replica per range at every level (guarantee 2).
- When too few replicas have a queryable index the read fails with `INDEX_NOT_AVAILABLE` or
  `INDEX_BUILD_IN_PROGRESS`.
- **Availability.** A node whose index is not queryable counts as down for index queries, and a range a node reports
  as not indexed counts as down for that range only. A ring-wide query at `QUORUM` with RF 3 fails when two replicas
  of any range are down or not indexed. This is why a failure concerns one shard's range, why most failures are
  repaired in minutes ([section 6.6](04-WRITE-PATH.md)), and why generation builds keep the current generation
  serving.
- `degraded_index_reads` (node-wide, per table, or `"degraded": true` in the expression) lets a coordinator serve
  a range of an unsorted filter from fewer queryable replicas than the level asks, with a client warning and a metric.
  It lowers the effective level and is listed in guarantee 2.
- No level gives read-your-writes inside the refresh window for a filter query.

### 10.6 Index status

**Two levels.**

- **Per range, reported by the replica in its answers** (sections 10.3, 10.4):

| Report | Causes | What the coordinator does |
| :--- | :--- | :--- |
| **Not indexed**: the replica may lack rows that a base read on it would find | a failed shard or one rebuilt from nothing; a shard with a **gap** ([section 6.5](04-WRITE-PATH.md)); ranges received by any ownership change (bootstrap, replace, decommission, `removenode`, `move`, `nodetool rebuild`); **large** additions by `nodetool import`, `refresh` or `sstableloader`, of sstables the journal never saw, and of rows that survive a truncate; more placeholders than `max_recheck_rows`; a journal being rebuilt | never uses it: the replica counts as down for the range |
| **Incomplete**: the replica may lack rows it received late, or few rows | sstables received by repair; the same additions when **small**; a covered sstable that disappeared; for a sort, too many cut or rejected documents (section 10.4) | prefers other replicas; uses it with a client warning, or fails with `"strict": true` |

  The source of the sstables decides. For the additions reported by size, `large_import_percent` does; for the
  survivors of a truncate, one `build_window_bytes` ([section 12](05-BUILDS-LIFECYCLE.md)). Both levels are read from
  the pending set ([sections 9.2, 9.3](05-BUILDS-LIFECYCLE.md)).
- **For one vector index only.** A range can be indexed in Lucene while its vectors are not in the store yet
  ([section 14.2](07-SEARCH.md)). Its report then carries the name of the vector index, and only queries sorted by that
  index use it; the range serves every other query.

- **Per node, gossiped**: the JSON indexes of a table become not queryable on a node when more than
  `max_unindexed_percent` (default 25) of its token span is not indexed, when the journal cannot be written, or
  when the index is disabled. A node that has just bootstrapped is in this state until most of its ranges are built.

**Remembered ranges.** A coordinator remembers the ranges reported by each peer, with their kind, for
`range_status_ttl` (default 10 s), in the JSON index group of the table; at most 10,000 ranges per table, the oldest
dropped first. A report for one vector index is kept under that index. A normal answer for a range removes it, and the
first query after the expiry asks the replica again, so a repaired range returns to service within that time.

- They are used **before** the contacts are chosen, through a new method of the query plan,
  `filterReplicas(range, endpoints)` (default: no change), called for each range after the filter by status: a
  replica that lacks part of the range as "not indexed" is removed, one that is incomplete goes last. When too few
  are left for the level, the remembered ranges are ignored and the replicas are asked.
- Adjacent ranges whose replicas have different remembered states are not merged into one plan.
- The search verb uses the same memory for its cover, and to ask directly with "accept incomplete" when every replica
  of a range is known to be incomplete.

**Gossiped status.** The five existing codes, through `IndexStatusManager`; nothing new is added to gossip. The JSON
index **manages its own build status** (`Index.managesOwnBuildStatus()`, [section 13](10-PROJECT.md)):
`SecondaryIndexManager` runs a short initialization task and does not mark the index built or failed when it ends.

| State of the index on the node | Code | Reason a client sees |
| :--- | :--- | :--- |
| starting, first build, more than `max_unindexed_percent` not indexed | `FULL_REBUILD_STARTED` | `INDEX_BUILD_IN_PROGRESS` |
| serving | `BUILD_SUCCEEDED` | |
| disabled, failed, journal not writable, format not readable, lost a definition conflict ([section 5.1](03-CQL.md)) | `BUILD_FAILED` | `INDEX_NOT_AVAILABLE` |
| dropped | `DROPPED`: the entry is removed | |

The real state and its reason are in the virtual tables ([section 8.2](04-WRITE-PATH.md)).

- **A release that does not know the index.** A node whose release no longer knows the index class registers a no-op
  index that is not queryable ([section 13](10-PROJECT.md)). A node of an older release is kept out by the version gates
  of [section 5.2](03-CQL.md).
- `isQueryable` is true for `BUILD_SUCCEEDED` and for `UNKNOWN`, as in SAI: a peer whose status a coordinator has
  not heard is tried, after those known to serve. A replica checks its own status on every read, so the worst case
  is a clean, retriable error.
- **Startup.** The first gossip state of a node's new **gossip** generation contains its index statuses, with the JSON
  indexes as `FULL_REBUILD_STARTED` (today that state has none, and peers keep the statuses of before the restart). They
  replace the old ones at every peer in the same step that marks the node restarted, so no peer uses an old status and
  none has to wait for a new one. The statuses are published once more after gossip has started, for a change made in
  between. A node does this only when it has an index of a class that asks for it.
- The indexes become queryable when the shards are open and the placeholders are in place
  ([section 6.5](04-WRITE-PATH.md)): minutes, not a rebuild. By default a bootstrapping node joins when streaming
  ends, without waiting for the index ([section 9.2](05-BUILDS-LIFECYCLE.md)).
- **Size of the gossiped value.** All the index statuses of a node share one gossip value, limited to 65,535 bytes
  by its serialization; exceeding it breaks the node's gossip. Every node publishes every index of the schema, so
  the size is computed **from the schema**, in the legacy status format (about twice the compact one, written
  whenever the cluster's minimum version is unknown, which includes the minute after any restart) and with the
  longest status name. Above `gossip_status_max_bytes` (default 48 KiB) creating a **JSON** index is refused;
  creating any other index is not affected, and logs a warning when the cluster has a JSON index. If a value is
  still too long at publish time, entries of JSON indexes with `BUILD_SUCCEEDED` are left out until it fits: peers
  read them as `UNKNOWN`, which is queryable, while failed and building ones stay visible. An alert is raised.
- **A node receiving a datacenter rebuild** (`nodetool rebuild`) reports its JSON indexes as building until the
  operation ends when `rebuild_marks_index_building` is set, so `LOCAL_*` queries fail instead of returning partial
  results. By default it behaves as base reads do for the ranges not received yet: no traffic before the rebuild
  completes. The ranges received are reported not indexed until they are built, in both cases.
- **Availability arithmetic**, 200 nodes, RF 3, one shard failure per node per month repaired in 30 minutes:
  with per-range reporting a `QUORUM` query fails only when two replicas of the **same shard-sized range** are
  out together, minutes per year; with whole-node status it was about 5 hours a month.

### 10.7 What bounds each query shape

At the recommended density, up to **1 billion documents per node** ([section 18](08-SCALABILITY.md)), a node has
roughly 300 to 2,000 segments. Estimates: a seek costs about 0.1 ms on NVMe when it is not cached and a few
microseconds when it is; a scan of matches in memory was measured at 70 million documents per second and thread.

| Shape | Bounded by | At 1 billion documents per node |
| :--- | :--- | :--- |
| Partition key, `_id` equality or small `$in` | the keys | base reads only |
| Filter that fills its page quickly | the page and the few ranges read | independent of density |
| Selective filter on dedicated paths | one or two seeks per segment, clause and window, on one thread | about 0.1 to 0.4 s with a cold cache, milliseconds with a warm one |
| Broad clauses with few common rows | the matches of the lead clause, in steps of `max_docs_visited` | a lead clause of 5%: 50 million documents, 0.7 s on one thread |
| Negations only, few rows qualify | the documents of the ranges | a full pass, about 14 s on one thread: longer than the default range timeout. Add a positive clause or raise the timeout |
| Ranges and large `$in` on catch-all paths | the matches of the clause in whole segments, repeated by each request | hundreds of milliseconds per 10 million matches: declare the path |
| Sort, filter absent or dense | the term walk: a seek per segment, then about entries wanted / filter density | as a selective filter, on several threads; the same for few distinct values |
| Sort, selective filter | the matches of the filter | 1 million matches: tens of milliseconds |
| Sort with `LIMIT` up to 10,000 | entries: 1.5 × K in all; then K point reads in windows of 128 | the fetch dominates: 80 windows, a few hundred milliseconds |
| `skip` | as a sort with `LIMIT + skip`, without the reads of the skipped rows | |
| `count(*)` | as its filter, at most `count_max_rows` rows | |
| `json_index_count` without a filter | per-segment statistics | milliseconds |
| `json_index_count` with a filter, aggregations | the matches, on `aggregation_threads`; `aggregation_timeout` | 1 billion matches: at least 15 s of CPU, 2 s on 8 threads; reading values costs more |
| BM25, vector | [section 14](07-SEARCH.md) | |

Above that density only the shapes bounded by the page, the keys or a selective filter keep these costs.

## 11. Counts and aggregations

Index-only work goes through the search verb: one replica per range, exact ranges, each range counted from exactly one
attempt, merged on the coordinator. Replicated data is counted once.

**How `SELECT` reaches it.** A native function cannot redirect execution by itself: `SelectStatement` detects
`json_index_count(doc)` or `json_index_aggs(doc)` as the **only** selection and replaces the read with a search-verb
request (a change, [section 13](10-PROJECT.md)). Accepted forms: that single selection, an optional `expr` (without
it, every valid document), an optional `token()` range. Rejected: other selected columns, two such functions,
`GROUP BY`, `LIMIT`, `sort`. With a partition key or `_id` restriction the result is computed from the rows read
([section 5.4](03-CQL.md)).

**Whole tables are supported.** There is no limit on the documents counted or aggregated. What bounds the work:

- **Time.** `aggregation_timeout` (default 60 s) replaces the range timeout for these two functions. The statement
  computes its own deadline, which `native_transport_timeout` (12 s by default) does not shorten; the client's request
  timeout must be raised to match, and the error of a timeout says so.
- **Concurrency.** At most `aggregation_max_concurrent` (default 1; 2 is the largest value recommended) such
  requests run on a node, apart from the slots of the other searches, on at most `aggregation_threads` (default half
  of `search_threads`) threads of the search executor. Up to `aggregation_max_queued` (default 16) more wait, until
  their deadline; beyond, the replica answers `INDEX_OVERLOADED`.
- **Memory.** `aggregation_space` per request on the replica, `search_merge_space` on the coordinator.

**Cancellation and retry.**

- A search checks its deadline and the cancel flag between batches of documents. The coordinator sends
  `JSON_INDEX_CANCEL_REQ` to every unanswered attempt when the statement fails or times out, so no replica keeps
  computing for nobody.
- A partial result covers all the ranges of its attempt except the excluded ones it lists, and cannot be split. An
  attempt that fails gives its **whole** set of ranges to other replicas, and its late answer is discarded.
- An attempt is moved for slowness only under the rule of section 10.3 (at most `search_max_moved` unanswered, with
  `aggregation_timeout` as the timeout of the statement). The first complete side wins, as a whole, and the other is
  cancelled. When many nodes are still working the coordinator waits: restarting them elsewhere would double the load.
- Ranges reported incomplete follow section 10.4: another replica, else a warning, or a failure with `"strict": true`.

**Count.** `SELECT json_index_count(doc) FROM t WHERE expr(...)` returns the number of index documents that match
the filter, summed over the segments. It is approximate: it reflects the refresh lag, stale and `_late` entries
([section 7](04-WRITE-PATH.md)), the one replica read per range, and the candidates that the matcher would reject
(lossy strings, `_trunc` documents, placeholders). `SELECT count(*)` is checked against the base rows and bounded
([section 5.2](03-CQL.md)); it is still subject to guarantee 2.

- **Without a filter no posting is read**: per segment, the live documents inside the request's doc-id intervals are
  counted from the live-document bits, or from the segment's counters when it lies wholly inside. Only a segment that
  holds expiring documents, or documents without `_doc`, is counted by a pass over it.
- With a filter, the count is a pass over the matches of each segment, in parallel.

**Aggregations** (later phase): OpenSearch-style, on **sort paths**.

- **Arrays are flattened, for aggregations only**: the fields hold the scalars reachable at `p` with arrays traversed
  at any level. `an:p` has the numbers, `at:p` the dates, and `as:p` every scalar but null, with its type
  ([section 4.7](02-DOCUMENT-MODEL.md)); strings longer than `max_exact_bytes` share the bucket of their prefix. A
  numeric aggregation counts a document once per value; a terms aggregation once per distinct value.
- **No global ordinals.** A terms aggregation counts per segment: a dense array when the segment has few distinct
  values, otherwise a hash map, both under `aggregation_space` per request; segments are merged by term bytes.
  A request that would exceed the budget fails with `INDEX_RESULT_TOO_LARGE`.
- **Coordinator bound.** The request names `shard_size` (default `size × 1.5 + 10`, as OpenSearch); the
  coordinator fails it when replicas × `shard_size` exceeds `aggregation_max_buckets`, and holds the partial
  results under `search_merge_space`.
- **Approximate by default**, for the same reasons as the count, and because documents over `max_document_bytes`
  contribute nothing and documents with more than `max_indexed_values` values at the path only the first ones: the
  response returns their number.
- **`"verify": true`.** The replica reads every matching row, drops what the matcher rejects and aggregates the
  values of the stored JSON. One base read per match, on `aggregation_threads` in parallel, in token order: refused when
  the estimated matches exceed `verify_max_rows` (default 1,000,000 cluster-wide, about 62,000 reads per node on a
  rack of 16: a few seconds of one thread).
- Sub-aggregations are not supported in the first version.

| Aggregation | Partial result of a replica | Merge | Error |
| :--- | :--- | :--- | :--- |
| count, sum, min, max, avg, stats | count, sum, min, max | sums and extremes | `double` arithmetic |
| terms | the top `shard_size` buckets with typed keys, the count of the last one, the count of the others | sum per key | reported per bucket and in total, as OpenSearch |
| histogram, date histogram | counts per bucket | sum per bucket | none |
| cardinality | HyperLogLog sketch | sketch union | sketch error |
| percentiles | a log-bucketed sketch over the sign, exponent and leading mantissa bits of the `double` | bucket sums | 1% relative, on any range of values |

HDR histograms were measured unusable here: one that recorded 1e-9 throws on 1e12. Mixed types at a path: numeric
aggregations read `an:p`, date ones `at:p`, terms and cardinality aggregations read `as:p` and keep typed keys.
Sketches carry a format version; HyperLogLog comes from a library already in the build.

**Request.** `aggs` is an object: a name chosen by the client → `{"<kind>": { parameters }}`, with exactly one kind.
An unknown kind or parameter, a nested `aggs` and an empty `aggs` are errors, and so is a `field` that is not a sort
path.

| Kind | Parameters besides `field` (required) |
| :--- | :--- |
| `value_count`, `sum`, `min`, `max`, `avg`, `stats` | none. They cover the numbers at the path; `value_count` is their count |
| `terms` | `size`: buckets returned, default 10, at least 1. `shard_size`: buckets asked from each replica, at least `size`, default above |
| `histogram` | `interval` (required): a number above 0. The key of a bucket is `floor(value / interval) × interval` |
| `date_histogram` | `interval` (required): a string, a whole number above 0 and a unit, `ms`, `s`, `m`, `h` or `d` (`"1d"`). Fixed lengths from the epoch, in UTC; there are no calendar intervals |
| `cardinality` | none |
| `percentiles` | `percents`: numbers from 0 to 100, default `[1, 5, 25, 50, 75, 95, 99]` |

**Result.** `json_index_aggs` returns one row with one `text` cell, in the form of an OpenSearch response:

```json
{ "hits": {"total": {"value": 1200, "relation": "eq"}},
  "partial_documents": 0,
  "aggregations": {
    "by_name": {"doc_count_error_upper_bound": 0, "sum_other_doc_count": 1100,
                "buckets": [{"key": "trail-runner-2", "doc_count": 100}]},
    "prices":  {"count": 1200, "min": 5.0, "max": 240.0, "avg": 61.5, "sum": 73800.0},
    "by_day":  {"buckets": [{"key": 1766361600000, "key_as_string": "2025-12-22T00:00:00.000Z", "doc_count": 1200}]},
    "p95":     {"values": {"95.0": 180.0}} } }
```

- `hits.total.value` is the number of documents that match the filter; `partial_documents` is the number of those that
  contribute only in part or not at all.
- `value_count`, `sum`, `min`, `max`, `avg` and `cardinality` return `{"value": x}`. Without any value `min`, `max`,
  `avg` and the percentiles are `null`, the others 0.
- Terms buckets are in descending order of `doc_count`, ties by key. A key is the JSON value itself, with its type; a
  date is `{"$date": n}`.
- Histogram buckets are in ascending order of key, and empty ones are not returned. A document counts once per bucket.
  More than `aggregation_max_buckets` buckets in all fail the request with `INDEX_RESULT_TOO_LARGE`.
