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

# PR 2654 review and K-shard JVector merge: work in progress

Paused 2026-11-05, waiting for Piotr's feedback. This is a resume point, not the final report.

Reviewed head: `cb23531b0e` (CNDB-19296). JVector checkout at the pinned version: `~/dev/jvector-rc8-hf1`
(tag `4.0.0-rc.8-hf1`).

## To do when resuming

1. Add Piotr's feedback. Questions for him: which JVector commit his 2M test used (his branch pins
   `4.0.2-SNAPSHOT`, and #740 landed on 2026-10-16), and why `VECTOR-23` turned L0 shards off.
2. Write the final markdown report: picky review plus the merge investigation.
3. Optional: prototype "train once per compaction" on a JVector 4.0.2 worktree to measure the saving.
4. Optional: rerun the 2M rebuilds and the 768-dimension K=8 case, which were stopped.
5. File the JVector bug if the owner agrees (see `JVECTOR-BUG.md`). Not filed yet.

The user said to ignore Butler, so the flagged tests were not rerun.

## The problem

UCS produces K non-overlapping output sstables, but `OnDiskGraphIndexCompactor` is N:1, so the
`origin/jvector-compaction` branch runs K merges over the same input graphs, each rejecting most nodes.
Piotr's data (2M vectors): merge over 2x faster than build with no sharding, about 2x slower at 8 shards.

L0 is the worst case because `Controller.java:420` keeps L0 shards off by default (`FIXME VECTOR-23`), so
flushes span the whole ring and the first compaction gets the full K: 4 for 1 GiB flushes, 8 for 4 GiB.

## Measurements

JVector 4.0.2 from Maven Central, JDK 22, 16 threads, 4 equal sources, synthetic clustered vectors, sources
fully in page cache, merges run one at a time. Recall is top-10 across all shard graphs, so it is not
comparable between different K values (K shards search K graphs per query).

2M vectors, 128 dimensions:

| K | Merge s, first run | Merge s, clean rerun | Rebuild s, first run | Merge recall, first run | Rebuild recall |
|---|---|---|---|---|---|
| 1 | 150 | 163 | 246 | 0.886 | 0.715 |
| 2 | 107 | 122 | | 0.954 | |
| 4 | 116 | 128 | | 0.965 | |
| 8 | 199 | 198 | 193 | 0.985 | 0.988 |

In the first run K=1 ran first and K=8 ran under JFR. The clean rerun used order 8, 4, 2, 1 with no profiler,
and confirmed the merge numbers. Rebuilds were not rerun.

Phase totals in seconds, first run:

| K | Total | Sidecar PQ | Upper layers | Hub + region | Wide PQ | Store | Level 0 |
|---|---|---|---|---|---|---|---|
| 1 | 150 | 1.7 | 3.7 | 17 | 6.7 | 8 | 112 |
| 2 | 107 | 3.4 | 4.4 | 9 | 12.4 | 8 | 69 |
| 4 | 116 | 6.7 | 9.3 | 8 | 24.9 | 8 | 60 |
| 8 | 199 | 14.0 | 17.8 | 9 | 53.0 | 9 | 97 |

Level 0 does not grow with K. Repeated per-merge setup does, mostly PQ training on 128k samples per merge.

Other runs:

- 800k, 128 dimensions, K=1: equal sources: merge 51 s, rebuild 92 s. Skewed sources (560k + 3 x 80k): merge
  33 s, rebuild 90 s.
- 1M, 768 dimensions, K=1: merge 225 s, of which PQ training 43 s. K=8 did not run.

Not explained: my ratio goes from 1.6x faster to about equal, Piotr's from over 2x faster to 2x slower. Possible
causes: cold storage, concurrent shard tasks, Cassandra-side per-shard work, a JVector build without #740, or
higher dimensions.

## Recommendation given so far

1. Choose merge or rebuild by K in `newSegmentBuilder`. The crossover must come from Piotr's setup (mine is
   about 8, his numbers suggest 3 to 4).
2. Pass each shard only overlapping inputs: `V1OnDiskFormat` on the branch uses `originals()`, and
   `PartialLifecycleTransaction` returns all inputs. Found by reading the code, not run.
3. JVector option for a pretrained sidecar PQ and wide code, and train once per compaction. Estimate: K=8 goes
   from 199 s to about 140 s. Not measured.
4. Evaluate `unified_compaction.l0_shards_enabled=true` so L0 inputs line up with outputs. Risk: more small
   graphs and more query fan-out.
5. No full N:K compactor yet: each output still needs its own level 0.

## PR review findings so far

Production code:

- `createGenericRenumberedMapping` sizes `Int2IntHashMap` by `maxOldOrdinal`, not the live count (Jeremiah's
  P1). The author calls it pre-existing, but the PR brings it into compaction. Sizing by live count is a one-line
  fix. The harder PQ-holes-in-memory problem is separate; `490f1d4bec` on his branch removes sparse ordinals.
- The renumbered mapping is used even with no holes (synthetic ordinals). Use identity when
  `maxOrdinal + 1 == graph size`. His benchmark: 2641 ms vs 981 ms at 10M, and it only measures mapping creation.
- `MapMapper.oldToNew` boxes on every neighbour in the graph write. Consider an int[] mapper; `7b92c3f217` on his
  branch moves to memory-mapped mappers.
- `RemappedPQVectors` is only used for `write()`. The score functions, `equals`, `hashCode` and `get` bounds
  logic are not needed for that, and likely contribute to the Sonar coverage failure (58%). A small write helper
  would also remove Jeremiah's P2 and P3.
- P2 (non-array sequences): on the pinned jar with JDK 22 the default provider is Panama and `get()` is `byte[]`,
  so it is not reachable by default.
- `requireNonNull(source)` runs after `super(source.getCompressor())`, so it can never fire.
- `flush()` passes `perIndexComponents.version()` to `describeForCompaction` but uses `context.version()`
  elsewhere. If they differed, holes with an identity mapper would throw in `RemappedPQVectors.get`. I did not
  establish whether they can differ.
- `ordinalMapper` `AtomicReference` is now redundant (use `rp.ordinalMapper`), and the `writePostings` return
  value is unused.
- Pre-existing: `createNVQ` divides the mean by `compressedVectors.count()`, which includes holes.
- Dependency: JVector PR #742 is open with changes requested, and this PR does not use it yet.

Comments and tests:

- `describeForCompaction` Javadoc says "deleted vectors" and "via remapForMemtable", both wrong for compaction.
  The `CompactionGraph` constructor comment on holes and the `RemappedPostings` Javadoc (`ordinalMap`) are stale.
- `VectorSegmentDiskUsageTest`: `@After` sets `GLOBAL_HOLES_ALLOWED` to 1.0, not the 0.01 default (Copilot
  finding still open). It never runs a query and does not cover null rows. Comments are stale ("row ID is 3000",
  "EC and earlier").
- Nits: extra blank line in `CompactionGraph`, redundant parentheses in `describeForCompaction`.

What was verified:

- The PR's test passes on 11 of 11 parameter sets, and fails on 9 of 11 with the production fix removed.
- `harness/ScratchPr2654Test.java.txt` was run at PR head with an sstable of only null-vector rows plus a dense
  one, which produces real ordinal holes: self-recall 200/200 on every version. The file holds its last edited
  state: copy it to `test/unit/.../sai/cql/ScratchPr2654Test.java`, remove `@Ignore` and restore the version list
  to rerun that case.
- `main-5.0` merges cleanly as of `5614e72e16`.

## Rerunning the harness

Compile with JDK 22 against `jvector-4.0.2.jar`, agrona 1.20.0, commons-math3 3.6.1, slf4j-api and slf4j-simple:

    java -Xmx40g --add-modules jdk.incubator.vector -cp classes:$CP \
      KMerge <vectors> <dimension> <sources> <workdir> <merge Ks> <rebuild Ks> <K to profile, 0 for none>
    python3 phases.py <log>

Example: `KMerge 2000000 128 4 /tmp/mb 8,4,2,1 8,1 0`.
