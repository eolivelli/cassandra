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

Part of the JSON index design (draft 13): start with the [overview](DESIGN.md), which maps every section to its
document. This document holds sections 10, 11; section numbers are shared by all the documents.

## 10. Read path

Two paths reach the index:

| Path | Used by | Replicas | Rows come from |
| :--- | :--- | :--- | :--- |
| **Range read** with the custom expression | unsorted filter queries, `SELECT count(*)` with `expr` | the replicas of the consistency level, per range | the replicas that searched |
| **Search verb**: search, then fetch | sorted queries, BM25, vector search, `json_index_count`, aggregations | one replica per range | point reads by key at the requested consistency level; aggregations read no row, and a count only those that its index cannot decide on ([section 11](#11-counts-and-aggregations)) |

What bounds the cost of each query shape is in section 10.7.

### 10.1 Plan

`JsonIndexGroup.queryPlanFor(RowFilter, boolean singlePartition)` returns one plan for the whole expression, and
**no plan for a single-partition read**, whether or not the property that lets reads of full keys skip the indexes is
set; a point read whose hints include the index (`included_indexes`) is refused on the coordinator, as for any index
that cannot be used, and excluding it changes nothing: point reads never use the index (section 10.2). The hint
validation of the shared code is unchanged. Short-read protection copies the plan of a range read into the
single-partition commands that ask a replica for more rows of a partition, but never for a table without clustering
columns, which a JSON index requires: it stops at a partition whose last row has the empty clustering, and a partition
without rows has nothing counted. So no single-partition command reaches the searcher, which fails one with an
`IllegalStateException`. The second argument is new; its default implementation
calls the present method ([section 13](10-PROJECT.md)). It is given both when the command is created and when a
replica deserializes it.

- **Indexes of the plan**: the document index and only the path indexes the expression uses (a `$match`, `$phrase` or
  `$word`, a sort on a path added by `sortable`, a vector or BM25 sort). The coordinator filters replicas by the status
  of these only, so a path index being built does not affect queries that do not use it. A wildcard index is never one
  of them, nor in the fingerprint: it changes the cost of a `$wildcard` and not its result, and each replica decides by
  its shards ([section 5.6](03-CQL.md)).
- **Grouping.** `supportsMultiRangeReadCommand()` returns true: a replica receives all its ranges of a round in one
  request, and section 10.3 is built on that. Where the coordinator cannot group (the system property
  `cassandra.range_read_endpoint_grouping_enabled` is false, or the node is in DSE compatibility mode) a range
  read with `expr` is rejected with an error that says so; point reads work. `QueryPlan.validate` makes the test,
  through an accessor of the range-read code (a change, [section 13](10-PROJECT.md)).
- **Fingerprint.** The coordinator adds to the expression a fingerprint of the definitions it used: the creation
  nonces of those indexes, never their names, which can be used again. The nonce of the document index stands for
  its options, which are frozen. The layout is in [section 5.2](03-CQL.md). A range read accepts it when every shard it
  reads, those whose slices intersect the asked ranges, was committed with that document-index nonce and holds those
  path indexes. A shard keeps the data of its commit in memory, and nonce and path indexes are fixed for a shard, so the
  check costs no I/O and holds for the reader taken later. Otherwise the read fails with `INDEX_NOT_AVAILABLE`. For a
  point read a replica compares the nonces with its schema only, since it does not use the index.
- **Unknown index.** A replica that does not know the index yet, or no longer, deserializes the expression as
  unresolvable and fails the read when it executes it, with `INDEX_NOT_AVAILABLE` and one rate-limited log line. The
  coordinator treats this reason as retriable on another replica. An expression that the replica cannot parse, after its
  fingerprint was accepted, fails in the same way.
- The expression is built by the index on coordinators and on replicas, through **two entry points**: that of a CQL
  statement, `Index.customExpressionFor`, takes plain JSON; `Index.customExpressionForReplica`, for a value read from a
  message, requires the fingerprint ([section 5.2](03-CQL.md)). The second is a change to the deserialization of row
  filters, opt-in by a capability of the index ([section 13](10-PROJECT.md)). `isSatisfiedBy` of the expression runs the
  matcher.
- A range command with a custom expression and no plan on the replica fails instead of scanning.
- **Row estimate.** The range-read machinery of this fork asks the plan for the matches **on the local node**
  (`getEstimatedResultRows`) and divides by the tokens and the replication factor itself. The plan returns the local
  count of the most selective clause (document frequency or point count; a range or a set of terms is estimated by the
  bounded walk of [section 5.3](03-CQL.md), because Lucene's own estimate for it is the size of the field; a pattern by
  a sample of values, and a filter with one on a catch-all path or in a `$word` has no estimate, [sections 5.6,
  5.7](03-CQL.md); a `$phrase` by its rarest word). Two bounds on one path are one range, [section 5.3](03-CQL.md):
  estimated apart, each would count the whole side of the field that it leaves open. It is computed on the 8 largest
  segments of a shard and scaled by the documents, one shard after the other. A shard has the keys of a slice of the ring, so what it finds is scaled to the
  documents of the node: no other shard is asked once that is below the page, which already means one round (section
  10.3), or once 32 matches are found. The estimate is kept for 10 seconds per table and filter, so the pages of a query
  share it. A coordinator with no local shards for the table (another datacenter, a coordinator-only node, an index
  being built) has no estimate and uses one round (section 10.3). **The estimate can be wrong**: when the matches are in
  a few partitions, the shards asked have more or fewer of them than their share, and this node than its own. It decides
  only how many ranges are asked at once: too high a number costs more rounds, too low a one asks replicas for rows that
  the page does not need. The rows of the answer never depend on it.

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
| `INDEX_READ_RESULT` | the successful answer | **stop position**: a token, or "ranges complete"; sub-ranges **not indexed**; sub-ranges **incomplete** (section 10.6), bounded together (below); time the request was **queued**, from its creation on the coordinator, on the replica's clock, until its search started: it includes the transit, and it is 0 when the clocks disagree |

These parameters travel in the header of the message, which the receiver must find whole in its first frame. An answer
with many rows goes on the large-message connection, which guarantees 32 KiB for that frame (128 KiB is only the frame
of small messages). So the value of `INDEX_READ_RESULT` takes at most 16 KiB, half of it, the rest being left to the
other parameters of the answer (tracing, sensors, warnings). The replica merges adjacent sub-ranges of a list and drops
the incomplete sub-ranges that a sub-range not indexed contains. Beyond 1,022 sub-ranges in the two lists together, it
joins the nearest incomplete sub-ranges first, and the nearest sub-ranges not indexed only when the incomplete ones are
a single one, since a replica is not used at all where it is not indexed: it reports more than necessary, never less,
and a short list leaves its room to the other. An incomplete sub-range can still overlap one not indexed, partly or once
joined: a token in both lists counts as not indexed. The value of `INDEX_READ_REQUEST` takes at most 25 bytes. Before it
sends an answer, the replica measures its header, at the messaging version of the coordinator, with the size of the
payload that follows it in the first frame: when the other parameters leave less room, it joins the nearest sub-ranges
further until the header fits, and as a last resort reports the whole ring not indexed; when even that does not fit, it
answers with a failure.

A joined sub-range can span tokens between the ranges asked of the replica. The coordinator therefore intersects a
report with the ranges it asked of that replica before it uses or remembers it (section 10.6).

A replica sets `INDEX_READ_RESULT` only when the request was sent and its search reached the end of its ranges, "ranges
complete", or a limit, with the parts that no shard of the node covers. A search closed before its end sets none.

Layout. Each value is a version byte (1), the length of the rest as an unsigned vint, then the fields in this order.
Later versions only append fields; a reader ignores the bytes after those it knows, and accepts more sub-ranges than
1,022, as many as the length holds, which it joins down. A value is read while the header of its message is parsed,
where an exception would close the connection and drop every message in flight on it. So a value that a node cannot
read (unknown version, shorter than its known fields, a field out of its range, more sub-ranges than its length holds)
is skipped to the end of its length and fails only its message: a replica answers a malformed request with a failure,
and a coordinator fails the answer that carries a malformed result.

| Parameter | Fields |
| :--- | :--- |
| `INDEX_READ_REQUEST` | row limit, byte limit, elapsed milliseconds: unsigned vints |
| `INDEX_READ_RESULT` | one byte, 0 for "ranges complete" or 1 for a stop token, then that token; the sub-ranges not indexed, then those incomplete: each list is its size, an unsigned vint, and for each sub-range `(left, right]` its two tokens. A token is its long value, in 8 bytes: the index requires Murmur3, and a result with other tokens is refused when it is built; then queued milliseconds, an unsigned vint |

The byte limit is in bytes of `Row.dataSize()`, summed over the rows. The replica stops by this measure, and the
coordinator reserves and releases the rows it holds by the same one.

An answer to a request that carried the first parameter always carries the second; without it the attempt is
treated as failed. The result describes the rows of the answer: a read that a warning rejects answers with no rows and
no result, and the coordinator does not hand the plan the result of an answer that a read warning fails.

- **Per-replica limits with a stop position.** The row limit is the replica's share of the page with a margin of
  half; the first byte limit of an attempt, a substitute included, is what the statement reserved at its start (below)
  divided by the replicas of the round, at least the floor (below). Each continuation of a replica asks for four times
  the rows of the previous one, at most the rows still missing plus the margin, and has as its byte limit the free part
  of the space divided by the requests being sent, at least its first byte limit. The replica stops at whichever comes
  first, but never before it has returned one row or moved past one token, and says where it stopped: every match up to
  and including the stop token is in the answer. So the memory of a round is bounded **before** the answers arrive.
  Without the stop position a share limit loses rows: at `ONE` there is no short-read protection, and above it the
  replica looks exhausted.
- **Attempts and places.** An *attempt* is one replica, its ranges, one stop position and at most one unanswered
  request. A level that reads N replicas gives every range N *places*. A place is held by one open attempt, or by two
  while a slow attempt and its substitute compete for it. An attempt that is replaced, or that another answer beats, is
  closed for that place; the rows it gave are kept. The rules below never mix the places of a range.
- **One stop position per replica.** The coordinator keeps the stop position of each replica and continues each one
  from **its own**, with only the ranges that this replica has left. A complete replica is not asked again, and no work
  is repeated: a filter that finds nothing costs one pass over the ranges of each replica, and takes as many steps as
  the busiest replica needs, not the sum over the ring.
  - **Emission.** The *frontier* is the lowest stop position among the open attempts that are not complete. Rows are
    merged and emitted in token order up to the frontier, so a range is resolved piece by piece, each piece with an
    answer for every place of the range. Rows after the frontier are kept.
  - **When to continue.** As soon as a replica has answered, without waiting for the others, with one request at a
    time for its ranges; unless the rows already received up to its stop position would fill the page. The test is made
    again when the coordinator has dropped rows.
  - **Memory.** The rows kept, the rows emitted and not yet consumed, and the byte limits of the unanswered requests
    fit in `search_merge_space` together, plus one row per attempt, closed ones included, since an answer may pass its
    limit by one row, plus the first byte limit of an attempt for each unanswered request that discard rule 6 does not
    wait for; rows emitted leave it once consumed. A replica stops only between tokens, so where keys share a
    token, the row per attempt is the rows of that token. Keys can be written to share a token on purpose, so that
    margin is not bounded by the hash; it is still reserved from the node-wide space. A replica ahead of the frontier
    is continued only when its first byte limit is free.
  - **Node-wide.** That space is reserved from `search_space`. The accounting is one object of the index per node,
    shared with the search verb; the range-read code reaches it through `Index.QueryPlan.rowSpace()`
    ([section 13](10-PROJECT.md), C24).
    - The reservation belongs to the coordinator of a round, one per round of a page. It first reserves what the
      round expects to need, the page × the average row size of the table on this node (1 KiB when it holds no data),
      at least the floor and at most `search_merge_space`, or what is free if less, and grows when it needs more. When
      it cannot grow, only the replicas at the frontier are continued, inside what it has.
    - The *floor* is the smallest byte limit worth a request: 64 KiB. Only a request to a substitute
      ([section 13](10-PROJECT.md), C26) **at the frontier** may go under it, down to the largest row the round has
      received when that is less, and only to fit in the space that is free or that discards free: ahead of the
      frontier it would take the space that is being discarded for the frontier. A request sent beyond the space
      (discard rule 6) asks for the first byte limit.
    - The round fails only when the floor is not free at its start, after a wait of `search_queue_timeout`, which
      the shared code reads as `maxWaitNanos()`, and no later than the deadline of the request; that much it keeps
      until the round ends. In the first round of a page nothing of the statement has been sent, so the client gets
      the protocol's overloaded error (`OverloadedException`), whose message names `search_space`, which a driver
      retries on another coordinator when the statement is marked idempotent. It is logged at WARN at most once per
      second, traced, and counted in `unavailables`, not in the read failures. A later round of the page fails with
      a read failure of reason `INDEX_OVERLOADED`, as do the refusals of replicas.
    - What these rules let it hold beyond its reservation, such as the row over the limit of an answer, is reserved
      too, whatever is free, so the other statements see it.
    - The `close()` of the coordinator releases everything, the byte limits of unanswered requests included.
  - **Discard rules.** The first byte limit of an attempt at the frontier must be free, in the reservation or by
    growing it, before the attempt is sent a request:
    1. While it is not, the rows of one token of one attempt are discarded: the furthest token held after the frontier,
       except those of rule 2.
    2. The rows of the first token that each attempt holds after the frontier are never discarded, for closed attempts
       too. So every answer to an attempt at the frontier is progress.
    3. **Every open attempt for the place the rows were held for moves back** to just before their token: the attempt
       they came from, and any other started for that place, whether the first one was replaced or is only slow. Every
       other attempt that gave rows for a place that moves back, closed ones included, discards its rows of that place
       after the position, those of rule 2 too: they are read again.
    4. To move back to a position is to take it as the stop position. The attempt's own rows after it are discarded, in
       all its ranges, and rule 3 applies to them too. An answer it still owes is ignored when it arrives, unless it is
       a failure: nothing in it is used and it wins no place; its index read result does not reach `onReadResult`, and
       neither a reason of the plan nor a warning in it can fail the read. The byte limit of that request stays
       reserved until then.
       An attempt whose stop position is already at or before the position does not change.
    5. An attempt that moved back is continued only when the frontier reaches it. A range it had completed is no longer
       complete when the position is before its end.
    6. When rules 1 and 2 leave nothing to discard, the request waits until the rows held up to the frontier have
       been consumed, which frees their space, and no other request it must wait for is unanswered. It is then sent
       with the first byte limit, reserved whatever is free. It does not wait for a request whose answer will not be
       used (rule 4 ignores it, or its attempt is closed for all its places), nor for that of a slow attempt when each
       range it still has to answer has a substitute started after it: that attempt may never answer, and would keep
       its substitutes from being asked. It does wait for the request of a substitute. So a statement passes
       `search_merge_space` by at most one first byte limit for each request not waited for, besides the rows of the
       paragraph on memory. That is reserved in `search_space` whatever is free, and new statements are refused until
       it is released. The completion reads of one window can pass it too (below, replica filtering protection in
       batches), and are reserved in the same way.
- **Short-read protection is off** for plans with a stop position: the continuations replace it, and also cover rows the
  coordinator drops after the merge.
- **Other columns.** Above one-replica levels `expr` cannot be combined with restrictions on other columns
  ([section 5.2](03-CQL.md)), so a replica never applies half of an intersection. At `ONE` and `LOCAL_ONE` the
  replica applies the whole filter, and only the rows that pass count toward its limits.
- **Concurrency.** The existing code counts the returned rows twice when it recomputes the concurrency of the next
  round. It is corrected only for plans that ask for it; SAI and plain range reads keep today's round sizes.
- **Replica filtering protection in batches.** The coordinator asks the silent replicas for the returned keys, merges,
  and re-evaluates the filter with the matcher. Today it sends one blocking request per key. For plans that opt in, a
  separate implementation reads the keys in windows of at most 32 keys and at most `fetch_window`, in parallel, and
  releases a window before the next one. It counts what it caches in bytes, under `search_merge_space`, instead of the
  cached-rows thresholds, which count every row once per replica. These reads are made for the frontier and have
  priority: rows after it are discarded for them, by the discard rules, and a window is cut to the keys that fit, at
  least one, and to the rows that the page still needs, doubled at each window. The size of what a silent replica holds
  is not known before it answers: a read is expected to give as much as a replica that returned the row, and at least as
  the largest completion read of the last window, or half of what was expected before it. So the windows start at 4 keys
  and double, but not after one that gave more than was expected. When the documents of a silent replica are much larger
  than all those read before, one window passes the space, by at most the keys of the window × the replicas read × the
  largest partition read: 4 keys when it is the first window, 32 at worst: 128 MB for documents of 4 MB with one replica
  read per key. A read not answered in the timeout of a point read, counted from when it is sent, is a failure of the
  attempt. In place of a replica that was replaced, its substitute for the range is asked; one that is down now is
  replaced by substitute rule 5.
- **Substitute rules.** An attempt is replaced when it fails with a retriable reason (`INDEX_NOT_AVAILABLE`,
  `INDEX_BUILD_IN_PROGRESS`, `INDEX_OVERLOADED`, a lost connection, which reaches the coordinator as `TIMEOUT`,
  `NODE_DOWN`, and `UNKNOWN_TABLE` or `INCOMPATIBLE_SCHEMA`, from a replica that has not applied the schema of the table
  yet), unless less than 100 ms are left before the deadline: the statement then fails with that reason, a
  timeout as such, rather than with a late retry. One that is slow (below) gets substitutes and stays open. An answer
  that the plan refuses with a retriable reason (`onReadResult`) is a failure of the attempt; its rows are not used.
  The grouped coordinator allows one request context per endpoint today; continuations and retries add more.
  1. The substitutes take **all the ranges** whose place the attempt holds, those it had completed included: they count
     as complete until rows of theirs are discarded (discard rule 3). A place that has another open attempt needs no new
     one.
  2. A substitute starts at the stop position the attempt has at that moment: token order is the same on every replica,
     so what was answered before it stays valid.
  3. **Exception: a range reported not indexed, or incomplete with `"strict": true`.** Only that range is read from
     another replica, as all that is left of the range of its handler: the whole range of the round that contains the
     reported sub-range, which is intersected with the ranges asked first. The substitute starts at the stop position
     **before** the answer that reported it; the rows of the first replica in that range after that position are
     dropped, and the frontier does not pass it until the substitute has answered.
  4. While a slow attempt and its substitute are both open, **the first answer for a place wins it and closes the other
     attempt for it**; the choice is made once.
  5. A failed completion read is a failure of the attempt that holds the place: [section 13](10-PROJECT.md), C27.
- **Double-failure rules.** They keep the places of a range on different replicas, however many attempts fail:
  1. A substitute is a replica **not contacted yet for that range by this statement**, at any of its places.
  2. When there is none the statement fails; when the attempt is only slow, that range is not moved.
  3. A substitute that fails is replaced by the same rules, from its own stop position; when the slow attempt it was
     started for is still open, by the next check of slow attempts. The rows that all the earlier attempts of the place
     gave are kept, and discard rule 3 covers them.
- **Slow attempts.** Moving work away from a node helps when that node is an outlier, and multiplies the load when
  every node is busy. So an unanswered attempt is moved only when at most `search_max_moved` (default 2, read through
  `Index.QueryPlan.maxMovedAttempts()`) **replicas** owe an answer, and it has run for more than three times its
  expected time, at least 100 ms. The limit counts the replicas, slow or only busy, not their attempts: a silent
  replica can hold several, as the substitute of others. Each of them costs that replica one request, and the statement
  up to one first byte limit beyond the space (discard rule 6).
  - The expected time comes from all the answers the statement has had, those to earlier requests included: their median
    time per part of the ring asked, times the part this attempt was asked for, whatever ended those answers. The time
    an answer reports as queued is left out.
  - When the statement has had no answer, the limit is a third of its timeout, or `search_move_after` if that is less
    for the first replica of a range in a sort or a count (section 10.4). An answer that leaves out all its ranges
    says nothing about the time of a search. A statement with only one or two attempts, as a search on few nodes, has
    nothing to compare with: when all its replicas are slow it is started a second time at that point, which is
    accepted.
  - A request with `"refresh": "wait_for"` gets `refresh_max_interval_ms` more.
  - A place is moved from the attempt opened last for it, so a slow substitute is moved too, while its range has a
    replica left: a read does not time out while a healthy replica was never asked and at most `search_max_moved`
    replicas are slow, unless slow answers made the expected time longer than what is left. A range is not moved with
    less than 100 ms left. Otherwise the coordinator waits until the deadline. At `QUORUM` with RF 3 a read with two
    silent replicas in a range cannot complete: it needs two answers.
  - **Worst case.** A round never gives a range to a replica twice. So it ends, with at most as many attempts per range
    as the range has replicas, and failures and moves together add at most one per range and spare replica: ranges ×
    (replicas of the range − replicas the level reads). The ranges that one failure, one answer or one slow attempt
    gives to a replica are one attempt, with one request at a time.
  - **Beyond the space.** No setting bounds the bytes beyond `search_merge_space` (discard rule 6). In practice each
    further request beyond it waits for one more slow move, at least 100 ms.
  - **Abandoned reads are not cancelled.** A replica that was replaced goes on until its answer or the timeout of the
    read, and each such read holds at least 1/8 of a search slot. Row 4.3a of the plan cancels them earlier.
- **Incomplete ranges.** Coordinators prefer complete replicas (section 10.6). When the level could be reached only
  with replicas that reported part of a range incomplete, the rows are returned with a client warning. With
  `"strict": true` in the expression another replica is asked (substitute rule 3), and the query fails with
  `INDEX_RANGE_INCOMPLETE` when none is left.
- **Deadline.** Every phase of a statement counts from its start.

**Replica.** One search per request over the shards that intersect its ranges, in ring order:

- **Ranges.** A Cassandra range `(a, b]` becomes the token interval `[a + 1, b]`; a range that wraps is two intervals;
  the minimum token on either side is an open end. When the range starts at a key (a following page) the interval
  starts at that key's token and the keys up to it are dropped. Adjacent ranges are merged first.
- **Shards whose slices overlap** (two generations, a shard and its halves during a split): their keys are merged in
  ascending order and read once. A part is opened before any key at or after its first token is returned. A key out
  of order, within a shard or across the merge, fails the read.
- The intervals become sorted, disjoint doc-id intervals per segment (the shard is sorted by token). They are kept per
  segment for the set of ranges the node replicates, until the ring changes; a request that covers all of them uses
  the kept ones, and skips the check for a segment whose documents all lie inside.
- Token order holds inside a segment only. The searcher advances through **token windows**: for each window it
  searches the segments one after the other up to the window's last token, and merges their matches by token, then
  key bytes. The last token is chosen before the window is searched. Its documents, over all segments, are at most
  what is left of `max_docs_visited` for the request, plus one per segment and those of its first token: each segment
  takes a share by its documents, found with one binary search on its tokens; the limit is checked between windows.
  Within that, a
  window is as wide in tokens as the last one, scaled by the matches it found to half the bound in hits, or twice as
  wide when it found none; the first window ends where the largest segment, searched first, finds its share of that
  half. A window also ends at the end of the token where its matches reach the bound in hits; the segments searched
  before drop their matches after that token, which the next window finds again.
- A segment's plan and its iterators are kept from one window to the next, so a set of terms is built once per segment
  and request. A request holds at most `filter_read_space` of heap (by default 64 MiB, at most 1/256 of the heap),
  counted in bytes: 2 KiB per segment, the plans and iterators of its segments, the sets of documents they build, and
  the matches it holds. A set of terms verified from doc values keeps the ordinals of its terms, not a bit per distinct
  value of the field. After each segment that a window searches, while the request holds more than half of it beside the
  matches of the window, the segment searched least recently reads its matches ahead, as many bytes as it gave to the
  windows so far, at least one match and at most its share of a quarter of the space (at least 64 KiB), within what
  `max_docs_visited` allows; then it releases its plan and iterators. The next windows take its matches from there, and
  it is planned again only when they are used up. When the space is full while a segment is searched, the other segments
  release their plans and iterators first, those searched least recently first, the matches of the window counted.
  Inside a segment a conjunction costs its members in order until one costs at most 16 or 1/1,024 of the segment's
  documents (at most 64 of them), the members that verify are planned and opened at their first candidate, and a
  disjunction opens all its members; the sets of terms of one field in a disjunction are one set. While what the members
  open along one path of the query does not fit beside what the request holds once no other segment keeps a plan, a
  member keeps only its cost once costed, the members of conjunctions, disjunctions and exclusions are closed after each
  use and opened again at the next, and a window ends at the end of a token. So a request never holds more than
  `filter_read_space`, provided that it holds the 2 KiB per segment and what one path of the query opens, with two
  exceptions: the matches of one token, which are one or two rows since a table of a JSON index has no clustering
  columns and only rows whose partition keys collide on the token share one; and `deleteMatching`, which only the index
  runs, for purges and cleanups, one segment at a time, with no budget. A query whose iterators do not fit is slower,
  never refused, but for one with a `$wildcard` whose set of documents, kept while the request searches the shard, does
  not fit and has no other way ([section 5.6](03-CQL.md)): it may open the members of the query again for each
  candidate. So the read asks its stop signal, which answers true once the read is aborted or its timeout has passed,
  before each window, each segment and each query on a field that it plans, costs or opens (so each member opened
  again), and every 64 candidates, besides the enumerations of the bounds below: once it answers true the read stops
  before the next of these, releases its plans, iterators and matches, and ends with a timeout, never a failure of the
  shard. Such a request, also one that stops after closing members, is a **read in reduced mode**: the replica counts it
  in the metrics of the table and logs, at most once a minute, a warning that names the table and the directory of the
  shard, says that the filter does not fit `filter_read_space`, and gives the queries on fields of the filter, the
  documents of the largest segment, the most bytes the request held and how many times it closed members.
- The lead clause is chosen by cost (for ranges and sets of terms, the cost of [section 5.3](03-CQL.md)); the other
  clauses verify candidates from doc values where they have them.
- For each hit the replica reads the row with the JSON column, applies the matcher and returns the row as stored.
  A row on which the matcher, or the making of its sort key, fails unexpectedly matches no filter, as one whose JSON is
  not valid, instead of failing every query that reads it: `MatchFailures` counts it and a line at most once a minute
  names its key. A row whose text an analyzer cannot split fails the read instead: its document is valid. A line at
  most once a minute names that key and the path index, whose name is in the error too.
  A rejected candidate does not count against the tombstone thresholds of the read.
- One searcher per request, released when the iterator closes; never kept across pages. A query takes its reader
  first and reads the shard's set of dedicated paths afterwards, so the set covers every document it sees
  ([section 4.5](02-DOCUMENT-MODEL.md)). The whole query is one query class of the index, which Lucene's count of
  clauses does not look into ([section 5.3](03-CQL.md)).
- **Threads.** Range reads run on the read stage. At most `filter_max_concurrent` (default half of
  `concurrent_reads`) with a JSON plan run at once on a node; the next ones are parked without a thread, as
  `"refresh": "wait_for"` requests are ([section 6.4](04-WRITE-PATH.md)), so point reads always find a free thread.
- **Bounds.** The readers are wrapped so that the read's deadline interrupts term enumerations and point
  traversals. Two guardrails end **one request**, not the query: `max_docs_visited` and `max_rejected_candidates`
  (candidates read and rejected by the matcher; accepted rows are not counted; one whose text is analyzed counts 1 more
  for each 500 tokens, and for the first a document whose positions a `$phrase` reads counts 10,
  [section 5.7](03-CQL.md)). When one is reached at the end of a token the replica answers with the rows it has and its
  stop position, and the coordinator continues it from there until the page is full or the statement's deadline passes;
  then the query times out. Work that a clause does for a whole segment, such as building a set, is not counted: a
  continuation repeats it once per segment. A third one, `max_pattern_terms`, bounds the terms that the patterns of a
  request (`$wildcard`, `$regexp`, `$fuzzy`) read and the work of its `$elemMatch`, per shard
  ([sections 5.6 to 5.8](03-CQL.md)). It also ends the request, between two shards or after a bounded part of one, and
  it **fails the read** when one shard alone needs more and nothing else can finish it: the replica sends the reason
  `INDEX_RESULT_TOO_LARGE` (506), which is not retriable, so the first one fails the statement at any consistency level,
  and the client gets an `InvalidRequestException` ([section 5.2](03-CQL.md)). The plan of the query makes it, before
  the coordinator counts a failed read.
  Returning a short page to the client instead is a later change: the pager takes a page below its size as the end.
- **Placeholders** ([section 6.5](04-WRITE-PATH.md)) are candidates of every filter and are not counted as rejected.
  They have their own bound, `max_recheck_rows` (default 1,000) per request: when the ranges of a request hold more,
  the slices with the most are reported not indexed until the rest fits.

**Cost of a page** on a replica: per shard it opens, the matches of the lead clause inside the token windows,
plus a fixed cost per segment and clause for each request, and per window the matches merged and one binary search
per segment (up to about 75 segments per shard). When the iterators of the segments do not fit in `filter_read_space`,
the cost per segment and clause is paid again once per buffer of matches a segment reads ahead, not per window: at
most log2 of the largest buffer over the bytes of one match, plus the bytes of its matches over the largest buffer,
times per segment. When those of one segment do not fit, each candidate opens again the members it verifies, and
builds again the sets that they read. It does not depend on the page number when the clauses that verify have doc
values. Shapes
that degrade toward building a set over the segment, or a scan of the window: ranges and large `$in` on
**catch-all** paths; `$wildcard` and `$regexp` without a literal start ([sections 5.6, 5.7](03-CQL.md)); filters made
only of negations when few rows qualify (`$exists: false`, `$ne`); `$nin` with many values; paths with many `_trunc`
documents. A warning is returned for a negation-only filter.

**Read repair.** Range reads grouped by replica repair nothing. Monotonic reads hold for point reads only.

**Paging.** Standard `PartitionRangeQueryPager`: the next page starts after the last key. Pages never repeat a
key; a row that changes during paging may be missed or included.

### 10.4 Search verb: search, then fetch

```mermaid
sequenceDiagram
  participant C as coordinator
  participant R as one replica per range
  participant B as replicas of each key
  C->>R: search: filter, sort, page start, exact ranges, share of K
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
then its key bytes. Positions are total: two entries never tie. A score can be negative in a vector sort by
`dot_product`: its bytes are the sortable form of the `float`, whose order is that of the numbers.

**The invariants.** Everything below about routing is an optimization on top of them.

1. **Every range of the query is searched by exactly one attempt**, or with `sort_searches_quorum` by one on each of
   as many replicas as the level reads, checked before sending. A range with no
   assignable replica fails the query, with the reason of each replica that did not search it.
2. **Every answer states its bound**: "exhausted", or the position up to which it is complete. All that the replica's
   index holds for the ranges of the attempt, up to the bound, is in the entries sent so far; nothing is known after it.
   **In a sort by path, a bound that is not "exhausted" lies strictly after the position the request started from**, so
   every request makes progress. An answer that breaks this is a failed attempt: the coordinator logs the replica and
   the index, and the ranges go to another replica, or the query fails.
3. **The frontier** is the lowest bound over all the ranges of the query. A range not answered yet has the start
   position as its bound. **Only entries up to the frontier may be used.** An entry after it may be preceded by one that
   a truncated replica has not sent.

**No member is left to the matcher.** The index answers the whole filter of a search verb request: a pattern is never
left out of a segment, as a range read may do ([sections 5.6, 5.7](03-CQL.md)). A sort would verify and reject every
such entry, and a count reads only the rows of the documents that the index cannot decide on ([section
11](#11-counts-and-aggregations)).

**Merge, continue, verify.** Let `K = LIMIT` and `W = K + skip + margin` (`fetch_margin`: 10% of K, at least 10).

1. **Share.** Each replica is first asked for `max(32, 1.5 × W × its part of the ring)` entries, at most `W`. With
   one rack of 16 nodes and `LIMIT 10000` that is about 1,030 entries per node, 16,500 in all, instead of 11,000 per
   node.
2. **Merge** the entries by position and compute the frontier.
3. **Verify** the entries up to the frontier in order, in windows of the rows still missing, plus `fetch_margin` once an
   entry had no row that matches, at most `fetch_window` (default 128) keys; the window doubles, up to that maximum,
   after one that dropped more than half of its rows. For each key: fetch the row, apply the matcher, recompute the sort
   keys from the row. A row that does not match is dropped. A row that matches is **verified** at its recomputed
   position; one that lies before the start of the page is dropped. Only the best `skip + LIMIT` verified rows are kept
   (below, `LIMIT` stands for that sum), and those to skip only until no entry can precede them: of these the position
   alone is kept, and one that turns out to be of the page, since a row read later precedes it, is read again. Whatever
   lies after the `LIMIT`-th one, a verified row or an entry, is dropped at once, since that row can only move earlier;
   for a vector sort nothing is dropped before the stop rule of [section 14.2](07-SEARCH.md) holds, as its extra rows
   are among these. The key of a verified row stays among the keys seen.
4. **Stop** when `LIMIT` rows are verified and neither the frontier nor any entry still to verify lies before the
   `LIMIT`-th verified row; or when every attempt is exhausted and every entry verified. The first `LIMIT` verified
   rows, in order of recomputed position and without the first `skip`, are the answer.
5. **Continue.** While the frontier holds the result back, the coordinator takes the position of the last entry it needs
   among those it has, and asks each attempt whose bound lies before it, or every truncated attempt when there are too
   few entries, to continue **from its own bound**. Each request to the same attempt asks for four times the previous
   number, at most `search_max_limit`.

- A replica keeps no state between two requests: a continuation is a new search that starts after a position. A key
  that comes back at another position, because its document changed meanwhile, is used once.
- When a replica is replaced between two requests, because it failed or reports a range as not indexed, the ranges
  **start again from the start of the page** on the other one, with a first share, and the keys already seen are
  ignored. The bound of one replica means nothing on another: a row that one still has at a stale position after the
  bound can be, correctly, before the bound on the other, and neither would send it. The entries that the replaced
  replica sent are kept: an entry is only a reason to read a row, and the row decides. A replica never gets a range
  back that it failed for.
- **Which failures move the ranges.** Those of `RequestFailureReason.mayBeServedByAnotherReplica()`, and
  `INDEX_RANGE_INCOMPLETE`. The predicate is right to be false for the latter: it is also the answer to a `"strict"`
  request, which every replica would give for the documents that they all have. But a request of this verb concerns
  ranges, and the documents that one replica cannot sort differ after a crash or an import, so the coordinator of a sort
  has this rule of its own. When no replica is left the query fails with the reason of each, never with a short page.
  One that failed for other ranges is asked last. As soon as nobody is left for some ranges the query fails, also when
  another replica is still silent; at the deadline the failure of a replica is reported before the silence of another,
  so the client of a count is then not told to raise `aggregation_timeout`.
- **A replica that does not answer or fails**, as built for sorts and counts. When the failure detector marks it down,
  or it fails, others get its ranges at once, while the rest of the statement goes on. When it is only slow, by the
  rule of the table below, others get them too and **it goes on beside them**: what is used is its answer, or those of
  all that took its place, whichever is complete first. The others are cancelled at once, and what they sent is not
  kept. A replica that takes the place of another is replaced by the same rules, while one is left that did not have
  the ranges. The statement holds its thread and its place in `search_max_statements` until its end.
  - An answer of the slow replica that leaves out some ranges is kept aside while the others work. It is used, and only
    what it leaves out is searched again, once they cannot complete theirs: for some ranges nobody is left, or only a
    copy that is slow itself and that no other replica can help.
  - When only replicas with incomplete ranges are left beside a slow one, one of them searches these ranges after the
    time of another slow attempt, but not before a third of the time that the statement had left, since a replica that
    has them complete can be a little slow, and not later than two thirds. The client is warned.
  - The ranges of an overloaded replica go at once to one that owes no answer. The others can refuse too, so they get
    them only after `search_queue_timeout`, if they have not answered by then.
  - A request that is a copy, as the replica it helps may still answer, is refused by a node that has no place for
    another count at that moment. So copies wait in no queue, and do not push the first requests out of it. The time
    that a replica has a count in its queue is not known to the coordinator, and makes it slow. A replica that refused a
    copy is asked for the same ranges once more, with a request that waits for a place: at once when no other answer is
    to come, and after the time of another slow attempt when the replica that it helps has still not answered, but not
    before `search_move_after`: a count that waits its turn for a moment must not fill the queues of the others. This
    comes before a replica whose ranges are incomplete.
  - When several replicas search each range and one of them fails, the last replica left for its ranges can be a copy
    that helps a slow one, or a slow one that its copy has beaten, for this request or an earlier one of the page. It is
    asked for the ranges of the failed one, and the slow one goes on without its copy. One that was beaten also helps
    a replica that is only slow. A replica whose ranges are incomplete comes before a copy that is still at work.
  - Each copy may send half as many bytes as the request it helps, so the answers held together stay within what is left
    of `search_merge_space`.
- **A ring that changes.** The page is read again when the ring that the coordinator knows changed meanwhile, whether the
  search succeeded or failed: a node that joined can have rows that the search did not see, and a replica that lost a
  range refuses it. When the coordinator learns of the change only after the failure, the query fails.
- **What a page can miss.** Every row returned matches and is what a read at the level gives.
  - *One replica of each range*, the default: a page has the rows that the index of the replica searched shows. An
    acknowledged write can be missing at any level, `ALL` included, until that replica has it refreshed; when it did not
    receive the write, until a hint, a read repair or a repair brings it.
  - *Several*, with `sort_searches_quorum`: as many replicas search each range as the level reads, 2 of 3 at
    `LOCAL_QUORUM`, and at `EACH_QUORUM` a quorum of each datacenter. Their entries are merged by key, so each row is
    read once. An acknowledged write is found when the levels of the write and of the read overlap and a replica in the
    overlap has it refreshed. It costs about as many times the searches, and fails when fewer replicas can search a
    range.
  - For example, a write through a node that does not know yet of a `nodetool removenode` can miss the new replica of
    its range: one replica of each range can then lack the row until a repair, and several at `LOCAL_QUORUM` find it.
  - *Several, with `"refresh": "wait_for"`*: read-your-writes.
  - *Across pages*, in all these cases: a page starts after the position of the last row of the one before, so a row
    whose index is behind can be missed by both. One that moved before that position between two pages is on none, and
    one that moved after it is missed when the index searched still has it before. An unsorted filter, whose order never
    changes, has no such case.
- **Incomplete ranges.** The first requests leave them out. Another replica of the range is preferred; when each has
  left it out, one is asked again and accepts it, and the client gets a warning ([section 5.2](03-CQL.md)). A page does
  not remember what the one before learned.
- **`"refresh": "wait_for"`.** Each replica waits before its first search of a page until its index shows the writes
  that it received before the statement; the request says how long ago that was. One that takes the place of another waits
  too. On one node a sort then sees every write acknowledged before it. On several nodes only with
  `sort_searches_quorum`, at a level that overlaps that of the write: the one replica searched otherwise may not have
  received the write.
- **A row on which the filter or the computation of its place fails** is left out and counted (`MatchFailures`), as in a
  query without a sort.
- **By score.** Scores differ between replicas and refreshes, so a continuation names the views of the first answer,
  which the replica keeps for a while ([section 14.2](07-SEARCH.md)). That of a vector search asks the replica again,
  from the start, for more entries, and the coordinator ignores the keys it has already seen. Its entries come in the
  order of the stored similarity and the rows in that of the exact one, so `W` has more rows,
  `vector_extra_rows_percent` of the `LIMIT`, and the stop rule is that of [section 14.2](07-SEARCH.md). That of a BM25
  search goes on after the last entry, up to the limit on the rows read below. A replica whose vector search was stopped
  is continued like any other when it gave the entries asked for; with fewer it is not, and its bound is "exhausted", so
  that it does not hold back the frontier. The client gets the warning in both cases, so no statement ends short of its
  `LIMIT` for a stop in silence. Until row 11.10c of the plan is built, and when the replica had no place to keep its
  views, a BM25 search is continued from the start too. For a search from the start the largest request is
  `search_max_limit` entries, up to which each one asks for four times as many, for a vector search `vector_max_limit`
  plus its extra rows and its margin: when that gives fewer rows than the `LIMIT`, the rows verified are returned, with
  a warning. A BM25 row is verified at the score of its entry, a vector row at its exact similarity, computed from the
  row ([section 14](07-SEARCH.md)). A hybrid sort runs this merge once for each side, over the same requests ([section
  14.3](07-SEARCH.md)). A BM25 request may take 1 KiB for each entry; a replica whose entries need more, because of long
  keys, says so (`ENTRIES_THAT_FIT`), and is asked again, when the page needs more of them, with half of the bytes that
  the statement has left, divided among the replicas asked together; the other half is for the rows of the entries. If
  they do not fit either, a search that is continued from the start is refused as one that needs more than
  `search_merge_space`, since a new one would give the same entries.
- **There is no limit on the number of rounds, but one on the rows read**: `search_max_limit` and ten for each row
  wanted, per page. Stale entries at the head of a sort cost rounds, not a failure, up to there. The rows of documents
  that the index cannot decide on, such as those with a string longer than `max_exact_bytes`, are read beside them, up
  to `max_rejected_candidates`: a replica counts these documents in each request that continues another
  (`UNDECIDED_DOCUMENTS`), so the coordinator knows how many of the rows it may read in vain for them. When they are
  more, the query is too expensive ([section 5.2](03-CQL.md)), also when old versions of rows are the cause, since the
  coordinator cannot tell the two apart; its log names the replicas searched. When the index decided on them, beyond the
  limit the query fails with the read failure `INDEX_NOT_AVAILABLE`: the query is not at fault. The replica searched has
  old versions of most of these rows, because it missed writes that the others have; a write that only waits for a
  refresh is not such a case, since the replica reads those rows itself (`max_recheck_rows`). The coordinator finds this
  itself, so it asks no other replica, and starts again only when the ring has changed; its log says why. Hints or a
  repair of the table cure it, once the index is refreshed. The statement's deadline ends the loop too, with a timeout.
  When the statement ends in any way, the searches not answered are cancelled on their replicas.

**Memory of a sort by path, as built.** A page reserves from `search_space`, and may hold `search_merge_space`: its
entries, the rows kept, and the window being read, at the size of the largest row so far. The first window, of 32 rows
at most, is read before any size is known. A window has as many rows as fit. Without room for its first bytes after
`search_queue_timeout` the statement gets the overloaded error; later `INDEX_OVERLOADED`; and `INDEX_RESULT_TOO_LARGE`
when the page itself is too large, which the client gets as a query that is too expensive ([section 5.2](03-CQL.md)).
What follows is the design for the rest.

**Memory of the coordinator**, per statement. "The space" is `search_merge_space` (default 64 MiB), not the amount
reserved. A sort reserves from `search_space`, node-wide, what it expects to need (entries × entry size), after a wait
of at most `search_queue_timeout`, or fails with the protocol's overloaded error, which names `search_space`
(section 10.3). It grows its reservation up to the space, as a
filter does (section 10.3):

- each request carries a byte limit: the free part of the space divided by the requests being sent. A replica that
  reaches it answers with a lower bound, and at least one entry;
- an entry is freed when it is verified or dropped. If the space is still full, the entries furthest in the order are
  discarded and the bound of the attempts they came from moves back to their last entry kept. The first entry of each
  attempt after the frontier is never discarded, so every answer to an attempt at the frontier is progress. The space
  is passed by one entry per attempt at most and, until they are merged, by the entries of documents without a sort key
  of the answers, at most `max_recheck_rows` for each. The key of a discarded entry is not one of the keys
  seen;
- when entries of an attempt are discarded while it has an unanswered request, that answer is ignored when it arrives.
  An attempt that was replaced has no entries left to discard;
- an entry marked **out of place** (below) does not count as the first or the last one, and is not discarded by this
  rule: the index of the replica holds it elsewhere, so a continuation would not send it again. Such entries may take
  half of the space, whatever is reserved. Beyond it, or when the space is full and nothing else can be discarded, the
  furthest of them is discarded, and the coordinator remembers the lowest position discarded this way: every entry at or
  after it is of no use and is dropped. The result is right when its last row lies before that position, the usual case,
  since such entries are mostly far. When the frontier reaches it and fewer than `LIMIT` rows are verified before it,
  the query fails with `INDEX_RESULT_TOO_LARGE`;
- when the node has no room for the reservation to grow, entries in place are discarded first, by the same rule. When
  only entries out of place and verified rows are left and they do not fit in what is reserved, the query fails with
  `INDEX_OVERLOADED`, not `INDEX_RESULT_TOO_LARGE`;
- an entry is about 320 bytes with one string sort path, so `LIMIT 10000` needs 5 MB of entries, and a few more
  under skew. The rows of the answer count too: the JSON column of a verified row is freed when the statement does
  not select it. When the verified rows alone exceed the space the query fails with `INDEX_RESULT_TOO_LARGE`. For both
  causes of this error the client reads the same message, that of a query that is too expensive ([section
  5.2](03-CQL.md)), which names the setting and asks for a lower `LIMIT`. For a vector sort the verified rows count in
  `search_space` only ([section 14.2](07-SEARCH.md)); those of a hybrid sort count here as those of any other.

**Verbs.** Six constants of `Verb`, with ids that Cassandra does not use ([section 13](10-PROJECT.md)), sent only to
nodes whose gossiped release has them. A node that does not know an id closes the connection, at each such message. The
check cannot tell an HCD 2 build without the verbs from one that has them, as both gossip the same release number: a
search must not reach such a node, see C38. A replica that fails with `INCOMPATIBLE_SCHEMA`, as it has opened no JSON
index, is treated as one that answers `INDEX_NOT_AVAILABLE`: its ranges go to another replica.

| Verb | Use |
| :--- | :--- |
| `JSON_INDEX_SEARCH_REQ` / `_RSP` | the search, below. The message expires at the statement's deadline, not at the verb's default |
| `JSON_INDEX_CANCEL_REQ`, one way | a search id: the replica stops the search and frees its slot, or releases the views that it keeps for that search ([section 14.2](07-SEARCH.md)). Sent when the statement ends, in success too to every replica whose answer named a view, or when the attempt was replaced. If it is lost the deadline does the same |
| `JSON_INDEX_STALE_KEYS_REQ`, one way | table, up to 1,000 keys (with the vector id for a vector entry): the replica enqueues refresh entries, or drops the message when their share of the queue is full ([section 6.3](04-WRITE-PATH.md)) |
| `JSON_INDEX_HELD_HINTS_REQ` / `_RSP` | no content; the answer is one byte: whether the replica holds hints for the sender, and whether it delivers them (section 10.6) |

Nothing is delivered before the whole feature is ready, so the formats of these messages have no intermediate version,
and no rule for a cluster where only some nodes know a field.

`JSON_INDEX_SEARCH_REQ`:

| Field | Content |
| :--- | :--- |
| version | of this payload, one byte |
| search id | a UUID per request, not per attempt: the replica also drops a request that comes after its cancellation |
| table id, expression | the bytes of the custom expression, with the fingerprint (section 10.1) |
| kind | sort, vector, hybrid, count, aggregation; the expression says whether a sort is by paths or by score |
| sides | what the answer must have a list of entries for: one side, or for a hybrid sort the lexical one, the vector one or both. "Continue after", "max entries" and "max bytes" are given for each side. With the vector phase |
| view id | absent, or the id that an earlier answer named: the request searches the same views, or fails when they are gone ([section 14.2](07-SEARCH.md)). By score only |
| ranges | the exact token ranges of the attempt |
| page start | absent, a position, or a cursor (sort keys, token, key or its hash): only entries whose **current** position is after it are wanted. Sort only |
| continue after | absent in the first request to an attempt, then its bound: only entries whose position **in the index** is after it are examined. The documents without a usable sort key are read again, and those after it are sent again. In a BM25 sort it only says that the request continues another: the search starts from the first entry. Sort only |
| max entries, max bytes | the limits of this answer. The replica lowers the bytes to its own `search_merge_space` and to half of `internode_max_message_size` |
| accept incomplete | false: incomplete ranges are left out and listed; true: they are searched |
| nowInSec | of the statement: replicas and matcher must agree on what is expired |
| elapsed | time since the statement started, for `"refresh": "wait_for"`, and for how long the replica keeps the views of its answer: until the range timeout of the statement |

`JSON_INDEX_SEARCH_RSP`. A failure is an ordinary failure answer with its reason:

| Field | Content |
| :--- | :--- |
| version | one byte |
| excluded ranges | (range, reason, scope) for each sub-range **not** searched. The scope is all queries, sorts by path, or one vector index (section 10.6); for a hybrid sort a range that either index lacks is excluded for both sides. Reasons: `NOT_INDEXED`, `INCOMPLETE` (only when incomplete ranges are not accepted), `NOT_OWNED` (the node does not replicate it, or no longer), `AWAITS_HINTS` (as `INCOMPLETE`: the node was down and waits for its hints) |
| incomplete ranges | the sub-ranges searched although incomplete, with the scope as above |
| view id | the views that were searched, for a sort by score that can be continued; absent when the replica keeps none ([section 14.2](07-SEARCH.md)) |
| entries | for each side of the request, as are the bound and the notes, in order: sort key of each path or score; token; key; vector id for a vector search, whose score is the stored similarity; for a sort, the mark **out of place**: the index of the replica has the document at another position, or without a sort key |
| bound | "exhausted", or a position. It can lie **after** the last entry, when the replica examined and dropped the following ones. With the note "search stopped", "exhausted" means that the replica cannot find more, not that there is no more: it gave fewer entries than asked for, and is not asked again. With that note and all the entries asked for, the bound is the position of the last one, as without it |
| partial result | of a count or an aggregation (section 11), with the documents that could contribute only in part |
| notes | code and count, turned into client warnings: documents without a usable sort key or score that were left out; "search stopped": a vector search ended by the deadline, by `vector_max_visits` or `vector_request_visits` without a scan of the segment after it, or by too many expired documents, also when it found the entries asked for, and can then be continued; in a hybrid sort the deadline is a failure instead ([section 14.2](07-SEARCH.md)) |
| counters | segments, documents visited, rows read, time queued, time searching: for tracing and metrics |

| | |
| :--- | :--- |
| Threads | never the read stage. The verb handler only admits the request; its segments run on the search executor (`search_threads`, half of the cores by default), and the last one sends the answer. Segments of different requests take turns, and one request holds at most half of the threads. Segments of a vector search run on their own executor (`vector_search_threads`) |
| Admission on the replica | `search_max_concurrent` slots; a request costs the part of the node's ranges it covers, at least an eighth of a slot. A request without a slot or a thread `search_queue_timeout` (default 250 ms) after it came is answered with `INDEX_OVERLOADED`. A vector request takes no slot: it is admitted by its estimated cost ([section 14.2](07-SEARCH.md)). A hybrid request passes both tests before any work |
| Overload at the coordinator | the ranges of overloaded attempts are given to other replicas **once**: when a replica that took such a range is overloaded too, only one that left the range out as incomplete, or because it waits for hints, is still asked, and without one the statement fails with a read failure of reason `INDEX_OVERLOADED`. It is not the protocol's overloaded error, which a driver retries on another coordinator when the statement is marked idempotent. A filter or a sort whose coordinator cannot make its first reservation in `search_space`, and a statement refused by the limits below, get that error instead: another coordinator may have room (section 10.3) |
| Admission at the coordinator | a statement holds a thread of the native request stage until it ends, so their number is limited: `search_max_statements` (default a quarter of `native_transport_max_threads`, 32) sorted, BM25, vector and hybrid statements, and `aggregation_max_statements` (default 8, at most an eighth of those threads and at least 1) counts and aggregations. Beyond, the statement fails at once with the protocol's overloaded error, which names the setting. The sum of the two is at most half of `native_transport_max_threads`: at startup larger values are lowered to fit, neither below 1, with a warning; `nodetool json_index set`, once built ([section 20](09-OPERATIONS.md)), refuses them |
| Slow attempts | the rule of section 10.3, with the same `search_max_moved`; the first replica of a range is also slow after `search_move_after` (default 3 s) when no replica has answered the statement yet and a third of its timeout is longer; whatever the answers took, a replica is slow at the latest after a third of the time that the statement had left when it sent the requests, so that another one still has time (its own work is not given up for that); the unit of choice is the whole attempt: either its own answer or those of all its substitutes, whichever is complete first |
| Not supported | `NODE_LOCAL`, `SERIAL` and `LOCAL_SERIAL`, transient replicas: rejected |
| Metrics | per kind: statements, attempts, continuations, moved attempts, overloaded answers, entries received and dropped, rows fetched, incomplete ranges used, latency of search and fetch, time queued, stale entries of a supplier that read repair will not correct |

**Excluded and incomplete ranges.** A replica searches everything it was asked for except the ranges it lists as
excluded, so entries and partial results never have to be split afterwards and nothing is counted twice. The
coordinator gives an excluded range to another replica:

- the first attempts do not accept incomplete ranges;
- when every candidate for a range is incomplete, as reported now or remembered (section 10.6), one of them is asked
  again with "accept incomplete" and the client gets a warning. With `"strict": true` in the expression the query
  fails with `INDEX_RANGE_INCOMPLETE` instead;
- a range that no replica has indexed fails the query with `INDEX_NOT_AVAILABLE`.

The replica reads, in this order, which ranges it replicates, whether its index is queryable, which ranges are not
built, and then the shards. It can get a range before it has built its rows: read the other way round, a range that it
got in between would be missing from both reports. A continuation does the same. An index that is not queryable, of
which the coordinator may not know yet, fails the search with `INDEX_BUILD_IN_PROGRESS` or `INDEX_NOT_AVAILABLE`, as for
a read. The ranges that a leaving or moving node gave to this one are reported as not indexed until they are built
([section 9.1](05-BUILDS-LIFECYCLE.md)). A range is reported once: as not replicated when it is both.

**Fetch.** Point reads by key at the consistency level of the statement, with everything a point read has:
freshness, read repair, speculative retry. The reads carry no row filter: the matcher runs on the coordinator
after reconciliation, so replica filtering protection is not involved.

- **The replica that supplied the entry is always contacted**, and is the one asked for the data while the others give
  digests. At `ONE` and `LOCAL_ONE` it is the only one. Another replica is asked when it does not answer within the
  table's speculative retry delay, or within a tenth of the read timeout when there is none (`speculative_retry` of
  `NEVER`, `EACH_QUORUM`), and at once when it is marked down. So a row that only the searched replica has is found, and
  read repair reaches the replica whose index is behind.
- **Stale keys.** When the merged row does not match, or has another position than the entry, and the supplier's digest
  or data agreed with the result, the coordinator reports the key to the supplier: its base row is right and its
  index is not. When the supplier's version was older nothing is reported: read repair writes the row, and the write
  path updates the index. A stale entry is therefore paid for until the supplier has refreshed, not by every
  query. The exception is a table with `read_repair = 'NONE'`: there the older version of the supplier stays, and every
  query pays for the entry until a hint or a repair brings the write. A metric counts these entries.
- **Time.** The statement has one budget, the range timeout, which ends the searches and is checked before each window
  of rows. The reads of a window have the read timeout from their own start: counted from the start of the statement, as
  usual, a search longer than that would leave them no time; the first fetch must start with at least `fetch_min_time`
  left or the query fails early with a timeout.

**Search on the replica.** The replica returns entries, never rows, but reads some rows of its own:

- **One view for a sort by score.** A BM25, vector or hybrid search reads each data directory at one moment, in a view
  that has the readers of its shards and, with vector indexes, the live vectors that these readers name ([section
  14.2](07-SEARCH.md)).
- **Entries superseded since the last refresh.** For each entry the replica probes the shard's version maps
  ([section 6.3](04-WRITE-PATH.md)), which hold the keys written since the last refresh. When the key is there it
  reads its local base row, applies the matcher and gives the entry its current position, or drops it. A work queue
  that consumes the head of its sort (`status = pending` by `createdAt`) is served correctly this way: the consumed
  rows are dropped on the replica that indexed the change. Dropping without reading would hide rows whose update
  left the position unchanged. An entry whose current position differs is marked out of place; when that position is
  after the page start it is sent, even if it lies before "continue after" or after the bound, and used when the
  frontier reaches it.
- **Documents without a usable sort key.** A document cut at the root may carry the "missing" key in place of its
  value; a placeholder and a rejected document ([section 6.6](04-WRITE-PATH.md)) have none. The search excludes them
  by their terms: `_trunc` "cut at the root", and `_recheck` without `_doc`. A sort by `_id` alone leaves out the second
  only: a document cut at the root has the key of its `_id`. It is then in place whether it matches or not, and the
  coordinator, which reads the row, drops it if it does not. The replica reads the rows of the documents left out, inside
  its ranges and one at a time, and sends all that match and lie after the page start and "continue after", those after
  the bound included, at their computed position and marked out of place. Neither the number of entries nor the byte
  limit cuts them. A continuation reads them again, since a document can lose its key between two requests of an
  attempt, when it grows over the size limit: the first request found it sorted after the bound. The coordinator ignores
  the keys that it has seen. Other cuts do not affect sort keys, which are computed from the parsed
  document, and a legacy cell (`_recheck` with `_doc`) has a valid key: both are sorted normally.
- **Documents without a usable score.** A BM25 sort leaves out the documents without indexed text (placeholders,
  rejected documents, documents over `max_document_bytes` or `max_parsed_values`) and a note counts those that the
  filter can match. Placeholders
  beyond `max_recheck_rows` make their slices not indexed, as for a sort, so that another replica is searched after a
  crash. A text cut by `max_analyzed_tokens` is returned with the score of its indexed tokens ([section
  14.1](07-SEARCH.md)).
- **Bound.** Two budgets per request, each of `max_recheck_rows` (default 1,000), so that one cannot use up the other:
  - documents without a key. Placeholders beyond it make their slices not indexed, as in section 10.3. The cut
    and rejected documents beyond it, or left when `max_recheck_bytes` (default 64 MiB) of such rows have been read, are
    not read and make their ranges **incomplete** for sorts by path: they exist on every replica and must not make a
    table unsortable. The replica decides for each shard, before it searches it: what is excluded is all that the
    request asks of the shard, and a continuation must not ask for it again. When incomplete ranges are accepted the
    rows within the limits are read, and a note counts the others;
  - superseded entries, also within `max_recheck_bytes`. Beyond it the answer ends: the bound is the last position
    examined, which is always after the start.

  The shards of a request share its budgets, in the order in which they are searched: when two have together more cut
  documents than the limit, either can be the incomplete one, though a request for it alone would be answered in full.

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
- **Sort of the matches** of the filter on `(o:p1, o:p2, …, _token, key)`, for selective filters. It examines every
  document that the leading clause of the filter gives. The ordinals of the sort keys are compared first, so the filter
  is verified only on the documents that would be kept. A segment whose sort keys on the first path are all after the
  entries found, or all before the start, is not read.

The documents without a usable sort key are given to the engine as a query of their own, which it excludes. A document
that matches and has no sort key is then an error of the index, never a row left out: the engine looks at the documents
of each segment without the key before any other, wherever the entries end. The sort then fails on this replica with
`INDEX_NOT_AVAILABLE`, the coordinator asks another one, and `nodetool rebuild_index` of the path index repairs it.
These documents are found once for a segment, by one pass over it, and at each refresh that changes the segment those
replaced or removed since are left out of them, so a sort looks at the live ones only, of which there is normally none.
The build of a sort path does leave replaced ones until a merge drops them. Documents that no filter matches, as those
of a text that is not valid JSON, are not among them. What is kept takes at most one bit for each document and sort key,
only in the segments where some lack it. Expired documents are left out by a condition on `_ldt` in the filter. The
entries kept have a limit of their number and one of their bytes; when the bytes end the answer, no entry at or after
the first one left out is returned, so the next page has it.

With `n` entries wanted and a filter that matches a part `d` of the `N` documents of the segment, the walk examines
about `n / d` documents and the sort at most `d × N`, where `d` comes from the cost of the leading clause. Finding a
term costs about as much as 32 documents, or 4 when it is the one after the last term in the order of the terms, so
the walk counts more when the sort key has few documents per value. The walk is used when it costs less. When filter
and sort key are correlated the estimate can be wrong: a walk that has examined four times its estimate continues as a
sort of the matches, without the documents it has read.

The walk verifies the filter on batches of documents. A range, a set or a wildcard on an undeclared path has no values
per document to look at: its documents are found once for the segment and kept until the segment is read, in the memory
that a read may take. When they do not fit they are found again for each batch, which counts as documents examined.

**Several sort paths.** The walk runs on the first path. A term with more than 32 documents is a tie group, and the
cheapest way is chosen again inside it:

- read all its documents, which costs their number;
- walk the terms of the next sort path, leaving out the documents of other groups. With a group that has a part `g` of
  the segment this examines about `n / (d × g)` documents, or fewer when the entries found so far have the same first
  value: the walk ends at the last of them;
- scan the matches of the filter, when these are fewer than both.

The cost of the group is added to what the walk may examine, up to that of a scan of the matches: a large tie group is
not a wrong estimate. A first key with few distinct values is therefore cheap, also with a unique second one: this is
the sort of the Data API, which ends each sort with `_id`. An ascending `_id` is read by enumerating its terms.

Measured with 1 million documents in 21 segments of one node, pages of 20, median time of the statement, on a loaded
machine. The documents examined are those of a search for 32 entries:

| First key, descending | Filter | Alone | With an ascending `_id` | Documents examined |
| :--- | :--- | :--- | :--- | :--- |
| 10 distinct values | none | 4.7 ms | 6.4 ms | 672, 1,459 |
| 10 distinct values | 1% match | 7.8 ms | 9.0 ms | 9,940, 10,027 |
| 10 distinct values | 50% match | 4.8 ms | 7.4 ms | 800, 2,780 |
| nearly unique | none | 5.3 ms | 6.1 ms | 125, 125 |
| nearly unique | 1% match | 5.1 ms | 5.7 ms | 9,845, 9,845 |
| nearly unique | 50% match | 4.1 ms | 4.7 ms | 1,160, 1,160 |

**Across segments.** The segments of a node share the bound of the best `n` entries found so far: a walk stops at the
first term after it. The segments of a shard are read one after the other, so all but the first stop early.

Measured on 1 million documents in 11 segments, one sort path, descending, medians on a loaded laptop, in documents
examined and time:

| Values of the sort path | Filter | K | Sort of the matches only | As chosen |
| :--- | :--- | :--- | :--- | :--- |
| unique | none | 20 | 1,000,000 (67 ms) | 128 (1.4 ms) |
| unique | none | 1,000 | 1,000,000 (77 ms) | 5,849 (24 ms) |
| 5 distinct | none | 20 | 1,000,000 (71 ms) | 352 (0.3 ms) |
| 5 distinct | none | 1,000 | 1,000,000 (76 ms) | 6,568 (8 ms) |
| unique | 1% match | 20 | 10,000 (2.1 ms) | 10,000 (2.6 ms) |

A string range on an undeclared path that matches half of them, with 5,000 values of the sort path in 7 segments. Most
of the time finds the documents of the range, which both ways do once:

| Order of the matches in the sort | K | Sort of the matches only | As chosen |
| :--- | :--- | :--- | :--- |
| any | 1,000 | 500,168 (104 ms) | 6,560 (101 ms) |
| any | 10,000 | 500,168 (186 ms) | 61,065 (146 ms) |
| all last | 1,000 | 500,311 (105 ms) | 524,695 (104 ms) |
| all last | 10,000 | 500,311 (156 ms) | 745,879 (192 ms) |

Several sort paths and a deep page: 1 million documents in 11 segments, no filter, descending, medians on a loaded
laptop, in documents examined and time. "After half" starts after the entry in the middle of the order. A sort of the
matches examines the 1,000,000 documents in each case, and took 50 to 100 ms in another run, on a less loaded machine.

| Values of the sort paths | K = 20, first page | K = 20, after half | K = 1,000, first page | K = 1,000, after half |
| :--- | :--- | :--- | :--- | :--- |
| unique | 117 (2.7 ms) | 108 (1.0 ms) | 5,732 (31 ms) | 5,829 (21 ms) |
| 5 distinct | 352 (0.4 ms) | 352 (0.4 ms) | 7,464 (9 ms) | 6,824 (10 ms) |
| 5 distinct, unique | 715 (2.8 ms) | 659 (2.3 ms) | 200,763 (45 ms) | 201,268 (37 ms) |
| 5 distinct, 5 distinct, unique | 2,700 (8.8 ms) | 1,964 (6.1 ms) | 200,763 (61 ms) | 201,268 (61 ms) |

There is no limit on the documents a search may visit: the deadline interrupts it, as in section 10.3.

**`LIMIT`, `skip`, pages, cursor.** A sort by path is paged by the driver; a BM25 or vector sort returns all its rows in
one page.

- `LIMIT` is required, and `LIMIT + skip` may not exceed `search_max_limit` (default 10,000).
- `skip` counts verified rows: the rows passed over are read too, since stale entries among them, or large documents
  that do not match, would otherwise shift the page.
- **Pages of the driver.** With a page size below `LIMIT` the coordinator runs the algorithm above once for each page,
  with the size of the page as `K`. The paging state has the position of the last row returned, at the sort keys that its
  document had when it was read, the rows left of `LIMIT`, the nonce of the document index, and a hash of the text
  of the expression: a state of an index created meanwhile, or of any other text (another sort, filter or `skip`), is
  refused, also when only the format of the JSON is another. The next page starts after that position. `skip` and
  `after` of the expression apply to the first page only. A page size in bytes is refused.
- **`after` is the same position, written by the client**: `"after": [<sort key of each path>, <key>]`, from the last
  row of a page. It starts a statement where a paging state cannot: beyond the `LIMIT` of the statement before, whose
  rows and `skip` do not pass `search_max_limit`, or when no state was kept. A row gives the same next rows by either.

| Element | Form |
| :--- | :--- |
| Sort key | the JSON value itself, `null` included; `{"$missing": true}` for a missing path; `{"$type": "object"}` or `{"$type": "array"}` for an object or an array. A string longer than `sort_key_bytes` may be cut by the client at any character after that many bytes |
| Number, in a sort key or in a key | a JSON number, or `{"$number": "9007199254740993"}`: its text in a string, read as that number would be. Recommended from 2^53 up and for `decimal` keys, since clients that read numbers as `double` change them and the traversal would then repeat or skip rows. Accepted in `after` only |
| Key, one column | the `_id` literal of [section 5.4](03-CQL.md) |
| Key, several columns | an array with one literal per key column, in order, with the conversions of the same table |
| Any key, by its hash | `{"$hash": "<128-bit hash, hexadecimal>", "$token": "<token as a string>"}`: shorter for a key of more than 1024 bytes, and the only form of a key that no literal names, below |
| Sort key of `_id` | the literal of the key. With the key itself in the cursor the two must be of the same key, or the expression is refused; a hash is not checked. `{"$number": "1e400"}` for a `float` or `double` key that is `NaN` or an infinity: these are sorted together, after the other numbers |

A `float` or `double` key that is `NaN` or an infinity, and a text key whose bytes are not well-formed UTF-8, have no
literal. A page that ends on one continues with `$hash`, and in a sort by `_id` with the sort key above. **Limit**: a
sort by `_id` cannot continue after a text key that is not well-formed UTF-8, since no JSON string has its bytes; it
needs a range on `_id` that leaves the key out. A sort by paths can.

The token is computed from the key and never sent as a JSON number, for the same reason. A search from a cursor starts
at its sort keys and token included, and drops the keys up to the cursor's own (with the hash form, up to and including
the key that has this hash).

- **Route.** `"route": "new"` on the first page returns a client warning of the exact form
  `json_index.route=<value>`; sending the value back as `"route"` on the next pages searches the same replicas while
  they are available. The value is `rack:<name>` or `seed:<number>`, below.
- **Pages are not a snapshot.** A row whose indexed sort value is stale on the replica searched is dropped on the
  page where the index puts it, unless its real position is on that page too. A later page returns it only when its
  position is after the cursor **and** the index of the replica searched has been refreshed before that page: until then
  the index still has the row before the cursor, and the traversal misses it. A row updated to a later position after it
  was returned comes back again. The requests to a replica for one page are not a snapshot either: a row that moves from
  after the bound to before it between two of them, once a refresh has shown the change, is in neither answer.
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
than the first share; a work queue consumed at its head, and a bulk delete of the newest rows, under a constant query
load; `max_recheck_rows` placeholders together with superseded entries; an entry out of place when the space of the
coordinator is full, more of them than half of that space, and a node with no room to grow; entries discarded with an
answer in flight; a replica lost between two continuations, with a row stale on one of the two; excluded ranges in
counts; `LIMIT 10000` with all rows on one node; every cursor form.

### 10.5 Consistency levels

| Level | Unsorted filter | Point read | Search verb: the fetch |
| :--- | :--- | :--- | :--- |
| `ONE` | one queryable replica by snitch order, possibly in another datacenter when the local ones are building | as a base read | the replica that supplied the entry |
| `LOCAL_ONE` | one queryable replica of the local datacenter | as a base read | the replica that supplied the entry |
| `TWO`, `THREE`, `QUORUM`, `LOCAL_QUORUM` | that many queryable replicas, with replica filtering protection | as a base read | as a base read, the supplier included |
| `EACH_QUORUM` | as `QUORUM`; when the queryable replicas are too few in total the read fails with an index reason, when one datacenter alone lacks them it is an unavailable error | as a base read | as a base read, the supplier included |
| `ALL` | fails while any replica is building | as a base read | as a base read |
| `SERIAL`, `LOCAL_SERIAL` | runs as `QUORUM` / `LOCAL_QUORUM` without Paxos | linearizable, one key | rejected |
| `NODE_LOCAL` (debugging only, behind a system property) | rejected: it runs without a coordinator, so nothing would continue a search from its stop position | as a base read | rejected |

- The **search** of a search-verb query reads one replica per range at every level (guarantee 2). So a sorted find at a
  quorum level can miss a row acknowledged at quorum until the searched replica has it indexed: when it did not receive
  the write, until a hint or a repair brings it. A node that was down is left out while it waits for its hints
  ([section 10.6](#106-index-status)).
- **`sort_searches_quorum`**, off by default, searches for a sort as many replicas as the level reads ([section
  10.4](#104-search-verb-search-then-fetch)): a row acknowledged at a level that overlaps it is then in the index of one
  of them, after the refresh. `"refresh": "wait_for"` with a sort gives read-your-writes only on one node or with this
  setting on.
- **`json_index_count` counts on one replica per range at every level**, `ONE` included, and does not use
  `sort_searches_quorum`: to add up two copies would count the rows twice. A higher level does not make it exact.
  - It **misses** a row that the replica asked lacks, or has not made visible yet (`"refresh": "wait_for"` covers the
    writes that the replica has received), and, with a warning, rows of ranges reported incomplete.
  - It **counts in excess** entries whose row has changed or is gone: until the next refresh after a write or a delete,
    until they are corrected when they are stale or `_late`, and without a bound for the documents of rows that
    vanished without a trace ([section 12](05-BUILDS-LIFECYCLE.md)).
  - It is **off either way** by the documents that the index cannot decide on, beyond those whose rows it reads
    ([section 11](#11-counts-and-aggregations)): at most by the number that the client warning gives. **An equality with
    a string of `max_exact_bytes` or more that very many documents have pays for this**: the index has only the first
    bytes, so each document that has them is undecided, also when all of them match. The count then reads as many rows
    as it may, is an estimate, and has a warning with nearly all the documents in it.
  - It counts in excess the numbers and dates of a path that is not dedicated and whose hash starts as that of the path
    of a range ([section 5.3](03-CQL.md)). Without a warning; two such paths are not met by chance.
  - Rows that have expired are not counted.
- **Until the fetch from the supplier exists** a sort is refused at `ONE`, `LOCAL_ONE`, `TWO` and `THREE` when a range
  has several replicas: the row could be read from replicas that do not have it.
- **A sort needs as many replicas that can sort as its level reads**, though without `sort_searches_quorum` it searches
  one replica of each range. While a new sort path is built ([section 9.4](05-BUILDS-LIFECYCLE.md)), a sort on it at
  `QUORUM` with RF 3 is refused with `INDEX_BUILD_IN_PROGRESS` until two replicas of each range have it. It is the rule
  of every query of the index, and it keeps the same guarantee when the setting is turned on.
- When too few replicas have a queryable index the read fails with `INDEX_NOT_AVAILABLE` or
  `INDEX_BUILD_IN_PROGRESS`.
- **Availability.** A node whose index is not queryable counts as down for index queries, and a range a node reports
  as not indexed counts as down for that range only. A ring-wide query at `QUORUM` with RF 3 fails when two replicas
  of any range are down or not indexed. This is why a failure concerns one shard's range, why most failures are
  repaired in minutes ([section 6.6](04-WRITE-PATH.md)), and why generation builds keep the current generation
  serving.
- `degraded_index_reads` (node-wide, per table, or `"degraded": true` in the expression) lets a coordinator serve
  a range of an unsorted filter from fewer queryable replicas than the level asks, with a client warning and a metric.
  It lowers the effective level and is listed in guarantee 2. `"degraded": true` together with `"strict": true` is an
  error; `"strict": true` alone wins over the setting.
- No level gives read-your-writes inside the refresh window for a filter query, with a sort or without. That window is
  the time in the queue, `refresh_interval_ms` (default 1 second) and the refreshes of the tick
  ([section 6.4](04-WRITE-PATH.md)): both kinds of search read the view of the last refresh of each shard.

### 10.6 Index status

**Two levels.**

- **Per range, reported by the replica in its answers** (sections 10.3, 10.4):

| Report | Causes | What the coordinator does |
| :--- | :--- | :--- |
| **Not indexed**: the replica may lack rows that a base read on it would find | a failed shard or one rebuilt from nothing; a shard with a **gap** ([section 6.5](04-WRITE-PATH.md)), one paused for lack of disk space included; ranges received by any ownership change (bootstrap, replace, decommission, `removenode`, `move`, `nodetool rebuild`); **large** additions by repair, `nodetool import`, `refresh` or `sstableloader`, and of rows that survive a truncate; sstables the journal never saw, whatever their size; more placeholders than `max_recheck_rows`; a journal being rebuilt | never uses it: the replica counts as down for the range |
| **Incomplete**: the replica may lack rows it received late, or few rows | the same additions when **small**, as those of a regular repair; a covered sstable that disappeared; for a sort, too many cut or rejected documents (section 10.4) | prefers other replicas; uses it with a client warning, or, with `"strict": true`, asks another replica and fails when none is left |

  The source of the sstables decides. For the additions reported by size, `large_import_percent` (default 1) does, and
  for repair `large_repair_percent` (default 10): a repair that restores a lost disk brings whole ranges. For the
  survivors of a truncate, one `build_window_bytes` ([section 12](05-BUILDS-LIFECYCLE.md)). Both levels are read from
  the pending set ([sections 9.2, 9.3](05-BUILDS-LIFECYCLE.md)).
- **A node that was down waits for its hints**, and is left out of the sorts and the counts meanwhile. It lacks the rows
  of these hints in its table, so no report of its index names them, and a search that asks it alone misses them.
  - *The node decides*, as only it sees the hints of every other node arrive. It answers with the reason `AWAITS_HINTS`
    for all the tokens that it would search, at once: it waits neither for a refresh nor for its turn among the counts.
    The coordinator treats it as incomplete ranges: it asks another replica, and this one again only when no other is
    left, then with a client warning. It is the last choice also after replicas whose ranges are incomplete for another
    reason, since these lack few rows, and before a statement fails because the others are overloaded. The warning is of
    the same kind as that of an import or a repair, with another cause, and has the same start
    ([section 5.2](03-CQL.md)). A sort that searches several replicas of each range (`sort_searches_quorum`) uses the
    node last too, but without the warning, whichever datacenter the others are in: a row written at a level that
    overlaps that of the read is on one of them, also when they all wait for hints.
  - *It starts* when the node starts, or when a hint older than 60 seconds arrives. A write that only timed out leaves a
    hint too, but in general a younger one: it is delivered within about 30 seconds. A node that was never down can get
    an old hint too: of a write that timed out and whose hint waited behind those of other nodes, of a batch that was
    replayed late, or from a node that is no longer a replica and passes its hint on to all those that are. It may lack
    the row in the first two cases. In the last one it seldom does, and all the replicas can wait together: that costs
    a round trip, and the warning, until the wait ends.
  - *It ends* when every other node of the ring has said, in one round, that it holds no hints for this one, and no such
    hint has arrived since. An answer of an earlier round is not enough: that node can have been given the hints of one
    that is decommissioned, or have seen this one down for a while. So when only some were asked again, all are asked
    once more. The node asks them with `JSON_INDEX_HELD_HINTS_REQ`, 2 seconds after the start or the last such hint, and
    again every 2 seconds those that have not said so. **A restart without hints waits a few seconds**, once the node
    sees the others up. Only a node that waits asks, and only until `search_returning_node_after`.
    - *What the holder counts*: the hints submitted to its mutation stage, in its buffers, in its files, and on their
      way until they are acknowledged. It also answers that it holds some while it sees the asking node down, as its
      next write can leave one. Hints that have expired count until they are sent, which does not take long; those of a
      corrupted file, which are never sent, and writes for which no hint was kept do not.
    - *A holder that is up and does not answer* is not one without hints: the wait goes on, until the limit at worst. So
      it does with an HCD 2 build without the verb, whose release number is the same (C38).
    - *A holder whose delivery is paused* (`nodetool pausehandoff`) says so. The wait goes on, until the limit at worst,
      since the node knows that it lacks rows, and leaving it out costs little while other replicas are there. Its log
      and `json_index_status` name the holder and `nodetool resumehandoff`. The same holds for a holder that goes down
      after it said that it has hints, until that node leaves the ring. `nodetool disablehandoff` only
      stops new hints: those that are there are delivered.
    - *Another holder that is down*, or one of a release that does not know the question, cannot be asked. It counts as
      one without hints, once no old hint has arrived for 60 seconds, or for twice the time that a page of hints takes
      at `hinted_handoff_throttle` if that is longer (100 seconds with 100 nodes, 16 minutes with 1000). Not at once, as
      a node that has just started sees all the others down. One that goes down in the round in which it said that it
      holds none counts so at once. When the holder is back and delivers, its first old hint starts the wait again. The
      time counts from when the others can reach the node: with gossip on, and in the ring.
  - *After `search_returning_node_after`* (default 1 hour) the node is searched whether the hints have ended or not. 0
    turns the rule off.
  - It is for the whole node and all its tables, whose hints come together, but not for a keyspace with one replica: a
    write to it fails while the node is down, except at the level `ANY`, whose hints bring the row without a warning.
  - *A node that joins the ring* has no hints to wait for: the rule does not start with it, also when its start is tried
    again. Its ranges are not indexed until their rows are built. A range that is not indexed stays so when the node
    waits for hints too, and is never searched. An index that was just built from the table of a node that waits for
    hints lacks the same rows as the table: the rule holds for it as well.
  - Filters without a sort are not changed: they read as many replicas as the level asks.
  - *What it does not cover.* A node that was unreachable and did not restart is searched until its first old hint
    arrives, 20 to 30 seconds after it is back, or later when its holders deliver to more than
    `max_hints_delivery_threads` (2) others first: it does not know that it was away, so it does not ask (row 9.9h of
    the plan). The hints of a holder that is down longer than the time above come later, and until the first one the
    node answers without their rows and without a warning. Rows without a hint, after an outage longer than
    `max_hint_window`, need a repair. Clocks that differ by more than about 30 seconds make young hints look old, or old
    ones young.
  - A coordinator asks the node again for each query until row 4.2 of the plan, which costs one more round trip.
- **First version of the incomplete reports, for filters.** The coordinator accepts the answer of an incomplete replica
  as it is and gives the client a warning whenever one was used, at every level: one complete replica is not enough, as
  the incomplete one can have a newer version that matches and that it has not indexed. The warning is given once for
  each response; [section 5.2](03-CQL.md) has the client warnings of the index. Preferring other replicas, and `strict`,
  come later (row 5.19 of the plan).
- **A read of one partition** has nothing to report: it reads the base row without the index
  ([section 10.2](06-READ-PATH.md)), so a range not indexed or incomplete does not matter to it.
- **For one vector index only.** A range can be indexed in Lucene while its vectors are not in the store yet
  ([section 14.2](07-SEARCH.md)). Its report then carries the name of the vector index, and only queries sorted by that
  index use it; the range serves every other query.
- **For sorts by path only.** Too many cut or rejected documents make a range incomplete for these queries (section
  10.4).

- **Per node, gossiped**: the JSON indexes of a table become not queryable on a node when more than
  `max_unindexed_percent` (default 25) of its token span waits for a **first build** or for the build of the ranges
  received by a **bootstrap** or a replace, when the journal cannot be written, or when the index is disabled. A node
  that has just bootstrapped is in this state until most of its ranges are built. Failed shards, gaps and every other
  cause of the table above are not counted: with 4 shards on a node, or one disk of two lost, the node keeps serving
  the rest.

- **For now** the only ranges reported are those of the sstables received by any stream but a bootstrap and by an
  import, those that a start does not know, the slices of the shards that dropped writes, and after a restart those of
  the shards that had not indexed a flush, until they are built. For a first build, a bootstrap, a shard that the start
  builds again, and a stream or an import that could not be recorded, the index of the node is building, so not
  queryable, until its rows are built ([section 9.1](05-BUILDS-LIFECYCLE.md)).

**Remembered ranges.** A coordinator remembers the ranges reported by each peer, with their kind, intersected with
the ranges it asked of that peer (a report may be wider, section 10.3), for `range_status_ttl` (default 10 s), in the JSON index group of the table; at most 10,000 ranges per table, the oldest
dropped first. A report is kept with its scope (all queries, sorts by path, one vector index) and only queries of that
scope use it. A normal answer for a range removes the reports of the scopes that apply to the query answered, so a
filter does not erase what a sort needs. The first query after the expiry asks the replica again, so a repaired range
returns to service within that time.

- They are used **before** the contacts are chosen, through a new method of the query plan,
  `filterReplicas(keyspace, consistencyLevel, range, endpoints)` (default: no change), called for each range after the
  filter by status and the filter by affinity of the snitch, so it sees the candidates the read can really use: a
  replica that lacks part of the range as "not indexed" is removed, one that is incomplete goes last. When too few are
  left for the level (per datacenter for `EACH_QUORUM`), the replicas removed because of a remembered range are put back
  and asked. The same method removes a replica whose release does not know the index ([section 5.2](03-CQL.md)); that
  one is never put back. The method may remove and reorder candidates, never add one: an added replica fails the read
  with an error that names the index. When too few are returned, the read fails with `UnavailableException`, whose
  message names the replicas that the index excluded.
- Adjacent ranges are never merged into one plan: a range is retried whole on another replica (section 10.3), and after
  a node leaves a cluster of as many nodes as replicas, each of the replicas lacks another part of a merged range. A
  plan with stop positions that does not retry merges only ranges with the same candidates in the same order, the same
  contacts and the same quorum, which is what the columns *Stop positions* below count. A read of the JSON index has the
  number of plans of the column *Ranges*, and the rounds of those columns: a round goes on past its number of ranges
  while the next plan would have been merged with the last one. Mean number of plans of a read of the whole ring, with
  `SimpleStrategy`, RF 3, random tokens, over 100 rings (*ring order*: the snitch keeps the order of the ring; *score
  order*: it sorts all the nodes in one order):

  | Nodes × tokens | Ranges | `ONE`, other reads | `QUORUM`, other reads | Stop positions, ring order | Stop positions, score order |
  | :--- | ---: | ---: | ---: | ---: | ---: |
  | 3 × 16 | 49 | 1 | 1 | 34 | 1 |
  | 6 × 16 | 97 | 14 | 25 | 82 | 51 |
  | 16 × 16 | 257 | 65 | 105 | 242 | 211 |

  The plans are not the cost: the ranges of a round are grouped by replica, and each replica gets one **first** request
  per round, whatever the number of plans; its continuations (section 10.3) add more. The cost is the number of
  replicas asked. On 16 nodes × 16 tokens, simulated:

  | Replicas asked | `ONE`, other reads | `ONE`, stop positions, ring / score order | `QUORUM`, other reads | `QUORUM`, stop positions, ring / score order |
  | :--- | ---: | ---: | ---: | ---: |
  | One round | 15.9 | 16.0 / 13.0 | 16.0 | 16.0 / 15.0 |
  | First round of 8 ranges | 2.4 | 6.5 / 3.6 | 6.3 | 7.1 / 6.0 |
  | Full ring in rounds of 8 ranges: requests | 64 | 208 / 112 | 185 | 229 / 189 |

  A read in one round, as a filter with few matches is, pays nothing. The worst case is a filter with many matches at
  `ONE` in ring order, whose first round asks up to 2.7 times more replicas. With `NetworkTopologyStrategy` and 3 racks
  the conclusion is the same: in rounds of 8 ranges, 45 requests become 96 on 18 nodes at `ONE`, and 100 become 190 on
  24 nodes in 2 datacenters at `LOCAL_QUORUM`, while in one round at `ONE` the read stays on the local rack and asks
  fewer replicas (17.1 become 6.0). The rule stays strict: accepting another order of the same candidates, with the same
  contacts and quorum, would be safe but gains nothing at `ONE` and little at `QUORUM` (227 plans for 242).

- The search verb uses the same memory for its cover, and to ask directly with "accept incomplete" when every replica
  of a range is known to be incomplete.

**Gossiped status.** The five existing codes, through `IndexStatusManager`; nothing new is added to gossip. The JSON
index **manages its own build status** (`Index.managesOwnBuildStatus()`, [section 13](10-PROJECT.md)):
`SecondaryIndexManager` runs a short initialization task and does not mark the index built or failed when it ends. The
index must report *building* in `register`, before that task: the manager ignores a report made before the index is
registered, and until the first report the status is `UNKNOWN` for the other nodes (which try the node) and a query on
this one fails with `INDEX_NOT_AVAILABLE`. When the task fails, the index reports *failed*. A report of the status the
index already has is not sent again. For an index that manages its own status the default `isQueryable` accepts a
replica only when it is built or its status is unknown. The status is not persisted: `system."IndexInfo"` has no entry
for a JSON index, and after a restart the index reports *building* again, then its state.

| State of the index on the node | Code | Reason a client sees |
| :--- | :--- | :--- |
| starting, first build, more than `max_unindexed_percent` waiting for a first build or after a bootstrap | `FULL_REBUILD_STARTED` | `INDEX_BUILD_IN_PROGRESS` |
| its reads disabled by an operator (`disable_reads`, [section 8.2](04-WRITE-PATH.md)), and none of the failures below: it takes the writes, so the admission of writes must not count it as failed | `FULL_REBUILD_STARTED` | `INDEX_BUILD_IN_PROGRESS` |
| serving | `BUILD_SUCCEEDED` | |
| disabled, failed, journal not writable, format not readable, lost a definition conflict ([section 5.1](03-CQL.md)), on a table that breaks a rule ([section 2](01-ARCHITECTURE.md)) | `BUILD_FAILED` | `INDEX_NOT_AVAILABLE` |
| dropped | `DROPPED`: the entry is removed | |

The real state and its reason are in `system_views.json_index_status` ([section 8.2](04-WRITE-PATH.md)).

**How a client learns the reason of a read that failed**, on whichever node it was found:

| Native protocol | In the error response |
| :--- | :--- |
| version 5 | the code of the reason of each replica that failed, and the warning below |
| version 4 | the number of failures, without their reasons, and the warning `The read of the JSON index <name> failed: INDEX_BUILD_IN_PROGRESS, INDEX_NOT_AVAILABLE` |

The coordinator gives the warning once, for a filter, `SELECT count(*)`, a sort and a count of the index, when a reason is
`INDEX_NOT_AVAILABLE`, `INDEX_BUILD_IN_PROGRESS`, `INDEX_OVERLOADED` or `INDEX_RANGE_INCOMPLETE`. It has the names of
all the reasons, those of other causes such as `TIMEOUT` included, each once and in alphabetical order. The text is a
contract ([section 5.2](03-CQL.md)). There is none when the read times out, nor for `INDEX_RESULT_TOO_LARGE`, which has
an error of its own. The failure comes without the warning that an answer can miss rows, but for a `SELECT count(*)` that
gave it for a page it had read before the one that failed.

The text of the error on the wire names the reason of each replica too, in both versions: `<reason> from <endpoint>`,
separated by commas. Clients on version 4 parse this text and that of the warning, so both are kept stable. **The Java
driver 4 gives an application neither**: its `ReadFailureException` has a text of its own, and the `ExecutionInfo` of a
request that failed has no warnings and no custom payload. An application needs access to the response itself.

Other rules of the status:

- **A release that does not know the index.** A node whose release no longer knows the index class registers a no-op
  index that is not queryable ([section 13](10-PROJECT.md)). A node of an older release is kept out by the version gates
  of [section 5.2](03-CQL.md).
- `isQueryable` is true for `BUILD_SUCCEEDED` and for `UNKNOWN`, as in SAI: a peer whose status a coordinator has
  not heard is tried, after those known to serve. A replica checks its own status on every read, so the worst case
  is a clean, retriable error. The coordinator asks another replica after such a refusal with the stop positions of
  [section 10.3](#103-unsorted-filter-queries).
- **Startup.** The first gossip state of a node's new **gossip** generation contains its index statuses, with the JSON
  indexes as `FULL_REBUILD_STARTED` (today that state has none, and peers keep the statuses of before the restart). They
  replace the old ones at every peer in the same step that marks the node restarted, so no peer uses an old status and
  none has to wait for a new one. The statuses are published once more after gossip has started, for a change made in
  between, and when gossip is started again by `nodetool enablegossip`. A node does this only when it has an index that
  manages its own build status; the gossip of the others does not change. A value too long to be gossiped is
  treated as at any other moment, see "Size of the gossiped value" below.
- **SAI indexes of such a node.** The value has all the indexes of the node, so after a restart the peers see its SAI
  indexes as building too, where they keep the status of before the restart today. An SAI index whose files are complete
  is reported built when the node joins the ring, before it accepts clients, and often earlier, by its initialization
  task, so that the first value already says built; one with files to build, when they are built. Until then reads go to
  the other replicas. Today the peers keep "built" and send them to this replica, which refuses them; at RF 3 a range
  read at `QUORUM` can then fail only after its whole timeout. When too few replicas are left (`ALL`, RF 1, RF 2 at
  `QUORUM`) reads fail with `INDEX_BUILD_IN_PROGRESS`, as today, but at once. New failures: at these levels only, reads
  also fail between the moment the index becomes queryable on the node and the moment the peers hear it, a few gossip
  rounds, although the node could serve them.
- The indexes become queryable when the shards are open and the placeholders are in place
  ([section 6.5](04-WRITE-PATH.md)): minutes, not a rebuild. By default a bootstrapping node joins when streaming
  ends, without waiting for the index ([section 9.2](05-BUILDS-LIFECYCLE.md)).
- **Size of the gossiped value.** All the index statuses of a node share one gossip value, limited to 32,767 bytes:
  above it the size of a gossip message with the state of the node cannot be computed (`TypeSizes.sizeof(String)` has
  an assertion, and nodes run with `-ea`), so the node cannot send its state, and neither can a peer relay it. Every
  node publishes every index of the schema, so the size is computed **from the schema**, in the legacy status format
  (about twice the compact one, written whenever the cluster's minimum version is unknown, which includes the minute
  after any restart) and with the longest status name. Above `gossip_status_max_bytes` (default 24 KiB, at most 32,767
  bytes) creating a **JSON** index is refused; creating any other index is not affected, and logs a warning, also sent
  to the client, when the node has a JSON index. If a value is still too long at publish time, entries of JSON indexes
  that are built are left out until it fits, in the order of their names, so the same ones are left out each time. The
  peers read them as `UNKNOWN`, which is queryable, but ask this node last, after the replicas whose indexes are all
  known as built; when every replica leaves an index out, all are asked as usual. Failed and building ones stay
  visible. If the value does not fit even so, for example with very many SAI indexes, it is not sent: the peers keep
  the last one they received, which may be stale, until one that fits is sent, and the node goes on gossiping. While
  the value is not sent, or not complete, the node computes it again once a minute, without waiting for a change of a
  status, and sends it if it is different: the compact format is used only once the minimum version of the cluster is
  known, a minute or two after a start. A node without a JSON index gossips as before. The log has a warning for the
  first case and an error for the second, each at most once an hour; one gauge has the number of entries left out, and
  another says that nothing is sent ([section 21.1](09-OPERATIONS.md)).
- **A node receiving a datacenter rebuild** (`nodetool rebuild`) reports its JSON indexes as building until the
  operation ends when `rebuild_marks_index_building` is set, so `LOCAL_*` queries fail instead of returning partial
  results. **The setting has no effect yet.** By default the node behaves as base reads do for the ranges not received
  yet, which are answered without their rows and without a warning: no traffic before the rebuild has ended on every
  node of the datacenter ([section 9.1](05-BUILDS-LIFECYCLE.md)). The ranges received are reported not indexed until
  they are built, in both cases. A query that finds no other replica for one of them fails with `INDEX_NOT_AVAILABLE`,
  as for any range that no replica has indexed (section 10.4): the index of the node is queryable, so the reason is not
  `INDEX_BUILD_IN_PROGRESS`, and `INDEX_RANGE_INCOMPLETE` is for a range that is searched although rows are missing,
  which `"strict": true` refuses.
- **Availability arithmetic**, 200 nodes, RF 3, one shard failure per node per month repaired in 30 minutes:
  with per-range reporting a `QUORUM` query fails only when two replicas of the **same shard-sized range** are
  out together, minutes per year; with whole-node status it was about 5 hours a month.

### 10.7 What bounds each query shape

At the recommended density, up to **1 billion documents per node** ([section 18](08-SCALABILITY.md)), a node has
roughly 300 to 2,000 segments. Estimates: a seek costs about 0.1 ms on NVMe when it is not cached and a few
microseconds when it is; a scan of matches in memory was measured at 70 million documents per second and thread.

The time of a filter that is not selective is that of the busiest replica. In a simulation of section 10.3 (48 nodes in
three racks, RF 3, random tokens, mean of 30 rings) it reads, relative to the documents an average node holds, 0.7 at
`ONE` and 1.2 at `QUORUM` with 16 tokens per node, 1.1 and 1.7 with 4 tokens. Each step of `max_docs_visited` adds a
round trip, not included below.

| Shape | Bounded by | At 1 billion documents per node |
| :--- | :--- | :--- |
| Partition key, `_id` equality or small `$in` | the keys | base reads only |
| Filter that fills its page quickly | the page and the few ranges read | independent of density |
| Selective filter on dedicated paths | one or two seeks per segment, clause and window, on one thread | about 0.1 to 0.4 s with a cold cache, milliseconds with a warm one |
| Broad clauses with few common rows | the matches of the lead clause, in steps of `max_docs_visited` | a lead clause of 5%, 50 million documents, with 16 tokens per node: 4 steps, 0.5 s, at `ONE`; 6 steps, 0.8 s, at `QUORUM`; one thread per replica. With 4 tokens 0.8 and 1.2 s |
| Negations only, few rows qualify | the documents of the ranges | 14 s of one thread for a full pass; with 16 tokens per node 10 s at `ONE` and 17 s at `QUORUM`, in 70 and 120 steps, where the default range timeout is 10 s. Add a positive clause or raise the timeout |
| Ranges and large `$in` on catch-all paths | the matches of the clause in whole segments, repeated by each request, and by each buffer of matches read ahead when the sets do not fit in `filter_read_space` | hundreds of milliseconds per 10 million matches: declare the path |
| `$wildcard` and `$regexp` without a literal start | the distinct strings of the path in the segments searched, about 0.1 µs each when cached, **repeated by each request**; `max_pattern_terms` per shard, beyond which a request reads doc values or rows in its place, or fails (as built first, it only leaves the pattern to the matcher behind few rows, or fails, [section 5.6](03-CQL.md)). On a dedicated path a frequent pattern costs the values until the page is full | 1 s per 10 million distinct strings, the default bound for one shard. Add a selective condition or a wildcard index ([sections 5.6, 5.7](03-CQL.md)) |
| `$fuzzy` | 200 to 400 seeks per segment at distance 1 and about 6,000 at distance 2, on 5 million distinct words (up to 13,000 on another set of words), each counting as 10 in `max_pattern_terms` | at distance 2, with 50 segments, 0.3 to 0.4 s per shard when cached (up to 0.9 s on the other set). A `prefix_length` of 1 or 2 takes off 27% or 50%. On the second set 13,000 seeks × 10 × 50 segments are 6.5 million terms: one `$fuzzy` at distance 2 fits in the default budget of a shard, **two do not**. A range read then leaves one to the matcher or reads doc values, where [section 5.6](03-CQL.md) allows it, and is slower; otherwise, and always for a count, an aggregation or a sort on a catch-all path, the client gets a read failure with the reason `INDEX_RESULT_TOO_LARGE` that names `max_pattern_terms` and the paths. The way out is a `prefix_length`, or a selective condition |
| `$hasValue` on a path that is not a value path | the rows that have the path, read and rejected; `max_rejected_candidates` | 1 s per 10,000 rows. Declare it in `value_paths`, or add a selective condition ([section 5.3](03-CQL.md)) |
| `$elemMatch` with an equality inside | one seek per condition and segment, then the terms of its positions and the documents they share; `max_pattern_terms` | 0.26 ms per segment of 80,000 documents with two selective conditions, arrays of 20 and a few of 1,000 (measured, one machine); about 8 pages of 4 KiB per segment, 0.8 ms with a cold cache (scaled) ([section 5.8](03-CQL.md)) |
| `$elemMatch` with an equality and a range on numbers | at each position of the equality, every document in the range; the range is left to the matcher in a range read, never in a count, an aggregation or a sort, which fail over the same budget | 28 ms per 400,000 documents with a range of 10%, and 2,855 pages (measured, one machine): 70 s of one thread for a billion (scaled) |
| `$elemMatch` with only ranges on numbers, or `$exists` | the longest array of each segment × the conditions, then the documents of each position; the same budget | 0.05 ms per 1,000 documents with a range of 10% and arrays of 20, and about 19 µs per segment for each position beyond; cold about 0.04 ms per segment and position (scaled) |
| negated `$elemMatch`, or one with only negated conditions | the documents that have the array, then those that have the value, position by position; ranges on numbers from terms; the same budget | per 400,000 documents with one negated condition, 2 ms when 1 value in 1,000 is excluded, 23 ms for 1 in 5, 27 ms when every position is read (measured, one machine): 5, 57 and 68 s of one thread for a billion (scaled) |
| `$phrase` | the documents that have all its words, in steps of `max_docs_visited` | 0.2 to 1 µs per document (estimated): two words in 10 million documents, 2 to 10 s. Add a selective condition ([section 5.7](03-CQL.md)) |
| Sort, filter absent or dense | the term walk: a seek per segment, then about entries wanted / filter density | as a selective filter, on several threads; the same for few distinct values |
| Sort, selective filter | the matches of the filter | 1 million matches: tens of milliseconds |
| Sort with `LIMIT` up to 10,000 | entries: 1.5 × K in all; then K point reads in windows of 128 | the fetch dominates: 80 windows, a few hundred milliseconds |
| `skip` | as a sort with `LIMIT + skip`, the reads of the skipped rows included | |
| `count(*)` | as its filter, at most `count_max_rows` rows | |
| `json_index_count` without a filter | per-segment statistics | milliseconds |
| `json_index_count` with a filter, aggregations | the matches, and for a count at most `max_recheck_rows` rows of a replica, on `aggregation_threads`; `aggregation_timeout` | 1 billion matches: at least 15 s of CPU, 2 s on 8 threads; reading values costs more |
| BM25, vector, hybrid | [section 14](07-SEARCH.md) | |

Above that density only the shapes bounded by the page, the keys or a selective filter keep these costs.

**Patterns, measured.** One node, 1 million documents with a distinct string of about 25 characters at the path, in two
shards of a few segments, everything in memory; times of the client, medians of 11, one query at a time. The first
time is that of a page of 100 rows, the second that of `json_index_count`; the numbers of terms are those read.

| Pattern, matches | Alone | Beside a condition with 10,000 matches | Beside one with 10 |
| :--- | :--- | :--- | :--- |
| `marino.t*`, 19,424: a range, no terms counted | 6 ms; 12 ms | 6 ms; 9 ms | 4 ms; 4 ms |
| `a*kim.com`, 2,549: a literal start, 50,000 strings | 11 ms; 12 ms | 9 ms; 12 ms | 4 ms; 3 ms |
| `?ar*`, 100,005 | 32 ms, 0.5 million terms; 142 ms, 2 million | 33 ms; 112 ms | 3 ms; 6 ms |
| `*son*`, 189,868 | 85 ms, 0.5 million; 353 ms, 2 million | 78 ms; 289 ms | 5 ms, 10,000; 13 ms, 56,000 |
| `*trs5*`, 37 | 136 ms, 1 million; 234 ms, 2 million | 116 ms; 232 ms | 3 ms; 9 ms |
| `*trs5*kim.com`, 1 | 62 ms, 1 million; 121 ms, 2 million | 61 ms; 124 ms | 3 ms; 7 ms |

These are on a dedicated path. On a catch-all path the pages and counts that read all the strings take the same; a
count beside the selective condition took 70 to 150 ms, as it read half of the strings. So a term costs 0.06 to 0.17
µs, the 0.1 µs assumed above, and a search of a shard reaches the default budget after about one second, at 10 million
distinct strings. A count reads the strings twice, and three times when some rows must be read; a sort twice, and up
to five times when some matches have no sort key ([section 5.6](03-CQL.md), as built first). To read them once, the
searches of a request would have to share what they found and hold it, within `filter_read_space`, from the first
search of a shard to the last: not done, as the engine takes one budget for each search. Only the condition with few
matches makes a pattern without a literal start cheap: behind the broader one the terms of the pattern are read all
the same.

**The first queries** after a load or a restart are slow because the JVM has not compiled the code of the read path yet,
not because the data of the index is cold: every stage gets faster together, parsing and messages included. Measured on
one node with 100,000 documents, equality with one match, median of each 250 queries: 13 ms, then 5 ms after about 1,000
queries; 15 to 24 ms for the first ones after a restart. When the same code had run on another table before the load, the
first queries took 5.5 ms. So the index does not warm the segments of a new reader: it would not help.

**A `SELECT` reads the base row of every match**, also when it selects only the key or `count(*)`: the matcher decides on
the row, since the index can lag behind overwrites and deletes, and a level above `ONE` needs the rows to reconcile
them. With 100 matches these reads were 2 to 8 ms of 10 to 13 ms in the same measurement, the larger part once the rows
are in sstables. Only `json_index_count` (section 11) answers without them, and it is approximate.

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
- **`max_count`**, for a count: a client that only needs to know whether there are more than `n` matches asks for
  `n + 1`, and each replica stops there.
- **Concurrency.** At most `aggregation_max_concurrent` (default 1; 2 is the largest value recommended) such
  requests run on a node, apart from the slots of the other searches, on at most `aggregation_threads` (default half
  of `search_threads`) threads of the search executor. Up to `aggregation_max_queued` (default 16) more wait, until
  their deadline; beyond, the replica answers `INDEX_OVERLOADED`. A coordinator runs at most
  `aggregation_max_statements` of these statements (section 10.4).
- **Memory.** `aggregation_space` per request on the replica, `search_merge_space` on the coordinator.

**Cancellation and retry.**

- A search checks its deadline and the cancel flag between batches of documents. The coordinator sends
  `JSON_INDEX_CANCEL_REQ` to every unanswered attempt when the statement fails or times out, so no replica keeps
  computing for nobody. When a sort by score ends, in success too, it sends it to every replica whose answer named a
  view, which releases that view ([section 14.2](07-SEARCH.md)).
- A partial result covers all the ranges of its attempt except the excluded ones it lists, and cannot be split. An
  attempt that fails gives its **whole** set of ranges to other replicas, and its late answer is discarded.
- An attempt is moved for slowness only under the rule of section 10.3 (at most `search_max_moved` replicas owe an
  answer, with `aggregation_timeout` as the timeout of the statement and `search_move_after` as long as none has
  answered). The first complete side wins, as a whole, and the other is cancelled. A copy never waits for a place.
  When many nodes are still working the coordinator waits: restarting them elsewhere would double the load.
- Ranges reported incomplete follow section 10.4: another replica, else a warning, or a failure with `"strict": true`.

**Count.** `SELECT json_index_count(doc) FROM t WHERE expr(...)` returns the number of index documents that match the
filter, summed over the segments. It is approximate: it reflects the refresh lag, stale and `_late` entries ([section
7](04-WRITE-PATH.md)), and the one replica read per range. `SELECT count(*)` is checked against the base rows and
bounded ([section 5.2](03-CQL.md)); it is still subject to guarantee 2. Deleted rows are out of the count with the
refresh that follows the delete, and rows that have expired at once: the search has the condition `_ldt` above the time
of the statement. What a count can miss or count in excess is listed in [section 10.5](#105-consistency-levels).

**Documents that the index cannot decide on.** The replica reads their rows and applies the matcher. They are:

- the **placeholders** ([section 6.5](04-WRITE-PATH.md)), for every filter;
- the documents that the engine **rejected**, for every filter;
- those whose value has an **invalid deletion time** ([section 7](04-WRITE-PATH.md)), for every filter;
- those that were **not parsed**, over `max_document_bytes` or `max_parsed_values`, and those cut at the root, for every
  filter with which they can match, `{}` included: they may not be valid JSON;
- those with a **cut value**, only when the filter, negations included, matches them or not by what was cut;
- those with the first `max_exact_bytes` bytes of a **string in the filter** that is as long or longer, only when they
  match or not by it: the index has no more of a string ([section 4.7](02-DOCUMENT-MODEL.md)). A range has only its
  bounds of this length in doubt. A shorter string is decided, also against longer ones.

They are counted apart, by their marks and by the terms of those strings, so without any of them a count reads no row. A
request of a count to a replica reads at most `max_recheck_rows` rows and `max_recheck_bytes` of documents, one at a
time, after it has counted the others, and stops at `max_count`. The rows are read as they are then, on this replica
only. Those left are counted **in the proportion of the ones read that match**: these come first in the order of the
tokens, which is that of a hash of the keys. The answer gives their number, and the client gets a warning with the sum,
by which the count can be off at most, either way; none when `max_count` is reached without them. No range is reported
as not indexed, unlike for a sort: the count does not look for a replica without placeholders.

**The count as built first.** It needs `expr`: `expr(idx, '{}')` counts every valid document. It refuses a `token()`
range, a restriction on the partition key or `_id`, `"verify"`, `SERIAL`, `LOCAL_SERIAL` and `NODE_LOCAL`. A count
without a filter is a pass over the matches as any other, with the same answer. There is no `aggregation_threads` yet: a
count uses at most half of `search_threads`, as every request.

- **Without a filter no posting is read**: per segment, the live documents inside the request's doc-id intervals are
  counted from the live-document bits, or from the segment's counters when it lies wholly inside. Only a segment that
  holds expiring documents, or documents without `_doc`, is counted by a pass over it.
- With a filter, the count is a pass over the matches of each segment, in parallel. No matcher follows, here and in an
  aggregation, so every member of the filter is answered by the index: when the terms of the patterns do not fit in
  `max_pattern_terms` for a shard, a dedicated path is read in doc values to its end, without steps, if at most ten
  steps of values are to be looked up; otherwise, on a catch-all path and in a `$word`, the request fails
  ([sections 5.6, 5.7](03-CQL.md)).

**Aggregations** (later phase): OpenSearch-style, on **sort paths**.

- **Arrays are flattened, for aggregations only**: the fields hold the scalars reachable at `p` with arrays traversed
  at any level. `an:p` has the numbers, `at:p` the dates, and `as:p` every scalar but null, with its type
  ([section 4.7](02-DOCUMENT-MODEL.md)); strings longer than `max_exact_bytes` share the bucket of their prefix. A
  metric (`sum`, `avg`, `min`, `max`, `stats`, `value_count`, percentiles) takes every value of a document; an
  aggregation with buckets counts a document once per bucket.
- **No global ordinals.** A terms aggregation counts per segment: a dense array when the segment has few distinct
  values, otherwise a hash map, both under `aggregation_space` per request; segments are merged by term bytes.
  A request that would exceed the budget fails as too expensive ([section 5.2](03-CQL.md)), with a text of its own.
- **Coordinator bound.** The request names `shard_size` (default `size × 1.5 + 10`, as OpenSearch); the
  coordinator fails it when replicas × `shard_size` exceeds `aggregation_max_buckets`, and holds the partial
  results under `search_merge_space`.
- **Approximate by default**, for the same reasons as the count, and because documents over `max_document_bytes` or
  `max_parsed_values` contribute nothing and documents with more than `max_indexed_values` values at the path only the
  first ones: the response returns their number.
- **`"verify": true`.** The replica reads every matching row, drops what the matcher rejects and aggregates the
  values of the stored JSON. One base read per match, on `aggregation_threads` in parallel, in token order: refused when
  the estimated matches exceed `verify_max_rows` (default 1,000,000 cluster-wide, about 62,000 reads per node on a
  rack of 16: a few seconds of one thread).
- Sub-aggregations are not supported in the first version.

| Aggregation | Partial result of a replica | Merge | Error |
| :--- | :--- | :--- | :--- |
| count, sum, min, max, avg, stats | count, sum, min, max; for `min` and `max` also the extreme date | sums and extremes | `double` arithmetic |
| terms | the top `shard_size` buckets with typed keys, the count of the last one, the count of the others | sum per key | reported per bucket and in total, as OpenSearch |
| histogram, date histogram | counts per bucket | sum per bucket | none |
| cardinality | HyperLogLog sketch | sketch union | sketch error |
| percentiles | a log-bucketed sketch over the sign, exponent and leading mantissa bits of the `double` | bucket sums | 1% relative, on any range of values |

HDR histograms were measured unusable here: one that recorded 1e-9 throws on 1e12. Mixed types at a path: numeric
aggregations read `an:p`, date ones `at:p`, `min` and `max` both, terms and cardinality aggregations read `as:p` and
keep typed keys. Sketches carry a format version; HyperLogLog comes from a library already in the build.

**Request.** `aggs` is an object: a name chosen by the client → `{"<kind>": { parameters }}`, with exactly one kind.
An unknown kind or parameter, a nested `aggs` and an empty `aggs` are errors, and so is a `field` that is not a sort
path.

| Kind | Parameters besides `field` (required) |
| :--- | :--- |
| `value_count`, `sum`, `min`, `max`, `avg`, `stats` | none. They cover the numbers at the path; `value_count` is their count. `min` and `max` give the extreme **date** when no matching document has a number there. A client warning names the other types that the segments searched hold at the path and that were ignored |
| `terms` | `size`: buckets returned, default 10, at least 1, at most `shard_size`. `shard_size`: buckets asked from each replica, default above, at most `aggregation_max_buckets` |
| `histogram` | `interval` (required): a number above 0. The key of a bucket is `floor(value / interval) × interval` |
| `date_histogram` | `interval` (required): a string, a whole number above 0 and a unit, `ms`, `s`, `m`, `h` or `d` (`"1d"`). Fixed lengths from the epoch, in UTC; there are no calendar intervals |
| `cardinality` | none |
| `percentiles` | `percents`: numbers from 0 to 100, default `[1, 5, 25, 50, 75, 95, 99]` |

**Result.** `json_index_aggs` returns one row with one `text` cell, in the form of an OpenSearch response:

```json
{ "hits": {"total": {"value": 1200}},
  "partial_documents": 0,
  "aggregations": {
    "by_name": {"doc_count_error_upper_bound": 0, "sum_other_doc_count": 1100,
                "buckets": [{"key": "trail-runner-2", "doc_count": 100}]},
    "prices":  {"count": 1200, "min": 5.0, "max": 240.0, "avg": 61.5, "sum": 73800.0},
    "by_day":  {"buckets": [{"key": 1766361600000, "key_as_string": "2025-12-22T00:00:00.000Z", "doc_count": 1200}]},
    "p95":     {"values": {"95.0": 180.0}} } }
```

- `hits.total.value` is the number of documents that match the filter, approximate as the count above, so OpenSearch's
  `relation` is not returned; `partial_documents` is the number of those that
  contribute only in part or not at all.
- `value_count`, `sum`, `min`, `max`, `avg` and `cardinality` return `{"value": x}`. Without any value `min`, `max`,
  `avg` and the percentiles are `null`, the others 0. A `min` or `max` over dates is `{"value": {"$date": n}}`.
- Terms buckets are in descending order of `doc_count`, ties by key: in the order of the sort keys ([section
  4.7](02-DOCUMENT-MODEL.md)), so numbers in numeric order, with strings compared on all the bytes of the bucket. A key
  is the JSON value itself, with its type; a date is `{"$date": n}`.
- Histogram buckets are in ascending order of key, and empty ones are not returned.
  More than `aggregation_max_buckets` buckets in all fail the request as too expensive, with a text of its own.
