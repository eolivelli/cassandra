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

# OnDiskGraphIndexCompactor fails with "No live nodes found at maxLevel" when the live set misses the top level

Draft, not filed.

## Summary

`OnDiskGraphIndexCompactor.compact()` throws `IllegalStateException` if no live node exists at the highest level
of the source graphs, even when plenty of live nodes exist at lower levels. Those nodes could still produce a valid
graph with fewer levels, so the merge should not need to fail.

Upper levels are sparse, so this is easy to hit whenever a merge keeps only a fraction of each source, for example
when a caller splits the sources into K non-overlapping outputs and runs one compaction per output.

## Affected versions

- Reproduced on 4.0.2 (Maven Central jar).
- Likely on `main`: the same check is present at 8f5422d5, not run there.

## Error

    java.lang.IllegalStateException: No live nodes found at maxLevel=2

## Cause

`resolveEntryNodeSource()` (`OnDiskGraphIndexCompactor.java:723` in 4.0.2) sets `maxLevel` to the highest level
across all sources regardless of `liveNodes`, uses a live designated entry node at that level if there is one,
otherwise scans for any live node at that level, and throws if there is none. `checkBeforeCompact` does not check
this, so it only surfaces during `compact()`.

## Steps to reproduce

1. Build 4 source graphs with hierarchy enabled, inline vectors and a PQ sidecar (degree 32, beam 100, alpha 1.2,
   overflow 1.2, COSINE).
2. Split each source's ordinals into K contiguous ranges.
3. For each range, compact only that range, with one `FixedBitSet` per source.

`harness/KMerge.java` does this: `KMerge 100000 64 4 <workdir> 4,16,64 1 0`.

## Results

Synthetic vectors: normalized Gaussian mixture with 200 centers, split evenly across 4 sources.

| Vectors | Dimension | K | Failed shards |
|---|---|---|---|
| 100k | 64 | 4 | 0 of 4 |
| 100k | 64 | 16 | 0 of 16 |
| 100k | 64 | 64 | 14 of 64 |
| 2M | 128 | 8 | passed in one run; failed on shard 2 in another (that run aborted there) |

The 100k failures happened immediately. Whether it fails depends on the random level assignment, so the same
configuration can pass on one build and fail on the next.

## Expected behaviour

The compaction succeeds, with an output graph whose height is the highest level that has a live node. It should only
fail if there are no live nodes at all.

## Suggested fix

1. Derive the output's max level from live nodes.
2. Have `resolveEntryNodeSource()` use that level, preferring a designated entry node only if it is live and at that
   level.
3. Apply the same level to `maxDegrees`, the upper-layer merge and writing, and the header's layer info. These paths
   were not all checked, so this needs review.
4. Add a regression test with hierarchical sources and a live set that excludes every top-level node.
5. Update the "Entry Node" section of `docs/compaction.md`.

## Workaround

Before calling `compact()`, check whether any live node exists at the highest source level and fall back to a full
rebuild if not. Retrying with the same sources and live set fails again.
