# Report: Feasibility of DSE 5.1 → HCD 2.0 Direct Upgrade Support

**Date:** 2026-10-28  
**Prepared by:** Bob (engineering assistant), with guidance from Alice (senior engineering review)  
**Status:** Findings report — no commitment to implement; validated with Alice

---

## Executive Summary

This report assesses what it would take to add DSE 5.1 to the in-place upgrade path currently
supported for DSE 6.8/6.9 → HCD 2.0. The conclusion, shared with Alice, is:

> **The recommended path for DSE 5.1 customers is the existing two-hop route: DSE 5.1 → DSE 6.8
> (DataStax-supported, in-place) → HCD 2.0 (this work).** A direct single-hop path is technically
> feasible but carries an engineering cost that is not justified without concrete customer demand,
> because: (1) DSE 5.1 is EOL; (2) the two-hop path already exists and is vendor-tested; (3) direct
> support requires a new mode, new version tables, and a new test matrix that the DSE 6 work does not
> provide for free.

A lab spike (one or two days) could produce a data-driven estimate of what breaks when an HCD 2.0
node in the current `DSE_6` mode encounters a real DSE 5.1 peer, and would clarify the scope
before any commitment.

---

## 1. What DSE 5.1 Is

| Property | DSE 5.1 | DSE 6.8 / 6.9 |
|---|---|---|
| GA date | April 2017 | 2018 / 2019 |
| Apache Cassandra base | **3.11** | 4.0-pre (TPC fork) |
| SSTable formats | BigFormat only (`ma`–`md`, `me` on 5.1.x late) | BigFormat (`ma`–`me`) + TrieIndex (`aa`–`cc`) |
| Internode messaging version | **10** (OSS 3.0) or **11** (OSS 3.0.14, all 5.1.x > 5.1.0) | DSE's own `dse(N)` internal versions; speaks 11 to non-DSE peers |
| Commit log version | **6** (OSS 3.0, `VERSION_30`) | **680** (`VERSION_DSE_68`) |
| Streaming | Netty-based from 6.0 on; 5.1 uses blocking NIO for some paths | Netty, with zero-copy for TrieIndex `ba`+ |
| NodeSync | No | Yes (must be disabled before upgrade) |
| TPC architecture | No | Yes |
| DSE RELEASE_VERSION pattern | `3.11.x.<dse build>` | `4.0.0.<dse build>` |
| DSE EOL | Yes | No (6.8 and 6.9 still supported) |

---

## 2. How the Current DSE 6 Compatibility Mode Identifies DSE Peers

The current HCD 2.0 patch identifies a DSE 6 node by two independent mechanisms, both of which
are version-specific:

### 2a. RELEASE_VERSION in gossip

[`DseCompat.isDse6ReleaseVersion()`](src/java/org/apache/cassandra/net/DseCompat.java:265) recognises
DSE 6 nodes by the pattern `4.0.0.<build>` — the Cassandra-compatible version DSE 6 reports (e.g.
`4.0.0.6865` for DSE 6.8.65, `4.0.0.6926` for DSE 6.9.26). DSE 5.1 reports `3.11.x.<dse build>`:
**this check does not match DSE 5.1 nodes at all.** The HCD 2.0 node would see a `3.11.x` peer as an
unknown ancient Cassandra node, not as a DSE 5.1 node, and would attempt to refuse it or ignore it.

### 2b. The DSE handshake flag (`255, 0, N`)

[`DseCompat.isDseFlaggedInitiate()`](src/java/org/apache/cassandra/net/DseCompat.java:143) looks for
the DSE 6 proprietary first handshake message: `requestedVersion == 255`, `minVersion == 0`,
`maxVersion >= DSE_RELATIVE_MIN`. DSE 5.1, being based on stock 3.11, does **not** send this
DSE-private handshake marker — it sends a plain pre-4.0 three-message handshake at version 10 or 11.
So this detection path would also miss a DSE 5.1 peer.

Result: a DSE 5.1 node connecting to an HCD 2.0 node in DSE_6 mode would be unrecognised as a DSE
peer. Its connections would be processed as plain pre-4.0 3.x connections (which the re-added codec
can handle at the byte level) but all the higher-level version gating (gossip state translation,
schema exchange, peer tracking, operational guards) would not apply to it, leading to undefined
behaviour.

---

## 3. The Wire Protocol: Largely Shared, But Not Identical

The good news: the pre-4.0 framing and the `VERSION_3014 = 11` serializers are already reinstated in
HCD 2.0 as part of the DSE 6 work. DSE 5.1's wire protocol is a strict subset of what is already
there. Specifically:

- Both products use the same pre-4.0 three-message handshake at messaging version 10 or 11.
- HCD 2.0 already keeps `VERSION_30 = 10` and `VERSION_3014 = 11` in
  [`MessagingService`](src/java/org/apache/cassandra/net/MessagingService.java) and in the
  serializer branches.
- The commit log version `6` (`VERSION_30`) is already defined in
  [`CommitLogDescriptor`](src/java/org/apache/cassandra/db/commitlog/CommitLogDescriptor.java:68).

The bad news: DSE 5.1 uses **its own verb ordinals** for DSE-specific verbs appended after the OSS
set. These ordinals are almost certainly not the same as DSE 6's, which is what the current
[`DseGossipStates`](src/java/org/apache/cassandra/gms/DseGossipStates.java) and verb tables are keyed
on. An unknown verb ordinal in the pre-4.0 path causes an `ArrayIndexOutOfBoundsException` and a
dropped connection.

Similarly, DSE 5.1's `ApplicationState` ordinals for its DSE-specific gossip states differ from DSE
6's. The gossip translation tables in
[`EndpointState`](src/java/org/apache/cassandra/gms/EndpointState.java) would need a 5.1-specific
variant.

---

## 4. On-Disk Format Differences

| Area | DSE 5.1 | Impact on HCD 2.0 upgrade |
|---|---|---|
| SSTable | BigFormat `mc` / `md` / possibly `me` | HCD reads all `ma`–`me` already (and DSE's `me`). No new reader needed. `upgradesstables` needed post-upgrade. |
| Commit log | Version `6` (`VERSION_30`) | `CommitLogDescriptor.VERSION_30 = 6` already exists in HCD 2.0. A replayer must accept version 6 segments (currently only `VERSION_DSE_68` = 680 is explicitly replayed by the DSE 6 work). |
| Hints | Serialized at messaging version 10 or 11 | The DSE 6 hints converter (`DseHintsConverter`) handles v11 hints from DSE 6 nodes. A 5.1 hints converter would be needed for v10/v11 DSE-5.1-flavoured hints. |
| System tables | `system.peers` (no `peers_v2`); no DSE 6 columns | DSE 6 node-file import handles DSE 6's layout. A 5.1-specific import path is needed for `3.11.x` layout. |
| DSE keyspaces | `dse_system`, `dse_security`, `dse_leases`, `dse_perf`, `dse_audit`, `dse_insights`, `solr_admin` (older layout than 6.8) | Existing schema-migration for DSE 6.8 keyspaces does not cover 5.1 layouts. A 5.1-specific migration is needed. |
| TrieIndex (BTI) | **Not present** | HCD 2.0 in `DSE_6` mode pins its sstable output to BTI `bb`. A 5.1 upgrade path must write BigFormat instead (or convert BigFormat 5.1 sstables, then accept that rollback cannot go to BTI). |
| SAI indexes | Not present in DSE 5.1 | SAI version pin logic (`Dse6SaiVersionPin`) does not apply; a 5.1 mode must skip the SAI pin startup check. |
| Paxos | Standard v1 Paxos | Same as DSE 6. The `paxos_variant: v1` requirement carries over. |
| Compact Storage / Thrift tables | May still be present | DSE 6.8 forced customers to remove compact storage before its own upgrade. A 5.1 pre-flight must block on them, or HCD 2.0's startup failure on compact storage tables becomes the error. |

---

## 5. Gossip and Schema

### Gossip

- DSE 5.1 nodes report `RELEASE_VERSION` as `3.11.x.<build>` — not `4.0.0.<build>`.
  `DseCompat.isDse6ReleaseVersion()` returns false for them. A new `isDse51ReleaseVersion()` function
  and a separate peer-detection branch would be needed.
- DSE 5.1 does not send the `255, 0, N` DSE-flagged initiate; detection by handshake alone is not
  possible for 5.1. Gossip-based detection is the only reliable path, using `3.11.x.<build>`.
- DSE 5.1 has `DSE_GOSSIP_STATE` at a different `ApplicationState` ordinal (the exact ordinal is in
  the DSE 5.1 bdp tree and needs to be read and confirmed; it is not in the 6.9 bdp tree in this
  workspace).
- The `ClusterVersionBarrier` of DSE 5.1 (which gates DSE 5.x features) would fire differently than
  DSE 6's; an HCD 2.0 node reporting `RELEASE_VERSION = 5.0.x.0` would be below 5.1's barrier and
  might trigger feature-off states on DSE 5.1 nodes.

### Schema

- DSE 5.1 (3.11-based) has no `peers_v2`; schema push/pull uses raw `Mutation`s of `system_schema`,
  same protocol as DSE 6. The no-DDL rule and schema-freeze logic from the DSE 6 mode would carry
  over conceptually, but the schema digest algorithm and column sets differ from DSE 6's.
- HCD 5.0 columns pushed to a DSE 5.1 node during schema pull would fail deserialization on the 5.1
  side. The existing schema-translation for DSE 6 must be adapted for the narrower 5.1 schema.

---

## 6. What a "DSE_51" Compatibility Mode Would Require

A hypothetical `internode_compatibility_mode: DSE_51` would be a new mode alongside `DSE_6`, not a
generalisation of it, because the version tables, peer-detection logic, and several startup checks
differ fundamentally. The key additions:

1. **New peer detection**: gossip `RELEASE_VERSION` matching `3.11.x.<dse build>` instead of
   `4.0.0.<build>`; no DSE handshake flag path.
2. **New verb ordinal tables**: DSE 5.1 appended its own verbs after OSS 3.11 verbs with different
   ordinals than DSE 6. These must be collected from the DSE 5.1 source tree (not present in the
   bdp 6.9 workspace here).
3. **New gossip `ApplicationState` ordinal table**: DSE 5.1's `DSE_GOSSIP_STATE` ordinal and its
   translation table, again from the 5.1 source.
4. **New commit log replayer entry**: recognise and replay version-6 segments post-upgrade (currently
   only version 680 is treated as a DSE commit log; version 6 / `VERSION_30` must be checked for 5.1
   flavour mutations, not OSS 3.x mutations, if DSE 5.1 added any serialization extensions).
5. **Hints converter for 5.1**: DSE 5.1's hints use messaging version 10/11 and potentially DSE 5.1
   serialization extensions; a separate converter from `DseHintsConverter`.
6. **Node-file import for 5.1**: DSE 5.1's `nodes/local` and `nodes/peers` (msgpack, same mechanism
   as DSE 6) but with different fields (3.11-era layout, no DSE 6 columns).
7. **Preflight tool for 5.1**: the `dsepreflight` tool is currently DSE 6.x only. A 5.1 variant
   must check for compact-storage tables, the DSE 5.1 keyspace layouts, and the 5.1-specific access
   controls and features to remove before upgrade.
8. **SSTable output**: the mode must write **BigFormat** (not BTI `bb`) so a rollback can go back to
   DSE 5.1. The SAI pin check must be suppressed (no SAI in 5.1).
9. **New test matrix**: a complete set of lab runs for DSE 5.1 mixed clusters (internode TLS,
   rollbacks, flag drop) — the DSE 6 test suite does not transfer. This is the largest cost.
10. **DSE 5.1 keyspace and auth schema migrations**: the DSE 6 migration code targets DSE 6.8 layouts
    of `dse_security`, `dse_leases`, etc.; 5.1 layouts differ.

---

## 7. Risks Specific to DSE 5.1 That Do Not Apply to DSE 6

- **Compact Storage / Thrift tables.** DSE 5.1 customers may still have compact-storage tables.
  HCD 2.0 refuses to start with them. The DSE 6 upgrade path inherits DSE 6.8's own compact-storage
  removal enforcement; a DSE 5.1 path would need to add this as a pre-flight blocking check.
- **No vendor-tested path.** The 5.1 → HCD 2.0 path is brand new. There is no DataStax or
  community experience running mixed 3.11 / 5.0 clusters; the OSS project itself never supported it.
- **DSE 5.1 is EOL.** The customers still on it represent the segment least likely to have current
  operator familiarity with their cluster state and most likely to have accumulated legacy artefacts
  (compact storage, old DSE features, older access-control patterns).
- **Three-version clusters are not supported.** A customer partially mid-way through a 5.1 → 6.8
  migration who tries to continue to HCD 2.0 must be stopped: mixed clusters with three protocol
  generations are explicitly unsupported.

---

## 8. Alice's Recommendation (validated)

Alice reviewed the engineering challenges and confirmed:

> "Via 6.x, unless there is a concrete, sizeable customer base demanding otherwise. DataStax already
> supports 5.1.x → 6.8 directly (in place, rolling), and you support 6.8 → HCD 2.0. The two-hop
> path exists today, is vendor-tested, and the 6.8 hop flushes out compact-storage and other 3.x
> leftovers before they reach HCD. OSS itself never supported 3.x → 5.0 directly."

> "The one argument for direct: the wire protocol is largely already there (3.0.14 dialect), so a
> feasibility spike is cheap. Point an HCD 2.0 node in DSE_6 mode at a lab 5.1 cluster, log where it
> dies (handshake version check, verb ordinals, gossip ordinals, RELEASE_VERSION gating, sstable
> version check). That gives you a data-driven estimate in a day or two."

---

## 9. Decision Options

| Option | Cost | Risk | Customer value |
|---|---|---|---|
| **A. Two-hop only (document the existing path)** | Minimal (document) | Low | Covers all DSE 5.1 customers via DSE 6.8 hop |
| **B. Lab spike before deciding** | 1–2 days | Low | Produces a data-driven gap list before any commitment |
| **C. Implement DSE_51 mode** | High (+similar scope to DSE_6 work; new test matrix required) | High (EOL product, no vendor test baseline) | Only for customers who cannot or will not upgrade through 6.8 |

**Recommendation: Option A immediately; Option B if customers request direct support.**

---

## 10. Where to Read the Evidence

| Claim | Source |
|---|---|
| DSE 5.1 based on Cassandra 3.11 | [`bdp/dse-db/src/java/org/apache/cassandra/streaming/StreamSession.java:313`](bdp/dse-db/src/java/org/apache/cassandra/streaming/StreamSession.java) |
| DSE 5.1 messaging version 10/11 | [`bdp/dse-db/src/java/org/apache/cassandra/net/MessagingVersion.java:46-47`](bdp/dse-db/src/java/org/apache/cassandra/net/MessagingVersion.java) (`OSS_30 = 10`, `OSS_3014 = 11`) |
| DSE 6 peer recognised by `4.0.0.<build>` pattern only | [`src/java/org/apache/cassandra/net/DseCompat.java:265-268`](src/java/org/apache/cassandra/net/DseCompat.java) |
| DSE 6 peer recognised by `255, 0, N` handshake flag | [`src/java/org/apache/cassandra/net/DseCompat.java:143-145`](src/java/org/apache/cassandra/net/DseCompat.java) |
| Commit log version 6 (`VERSION_30`) exists in HCD 2.0 | [`src/java/org/apache/cassandra/db/commitlog/CommitLogDescriptor.java:68`](src/java/org/apache/cassandra/db/commitlog/CommitLogDescriptor.java) |
| DSE 5.1/6.0 streaming keep-alive version gating | [`bdp/dse-db/src/java/org/apache/cassandra/streaming/StreamSession.java:338-346`](bdp/dse-db/src/java/org/apache/cassandra/streaming/StreamSession.java) |
| BigFormat `ma`–`me` version history | [`bdp/dse-db/src/java/org/apache/cassandra/io/sstable/format/big/BigFormat.java:183-196`](bdp/dse-db/src/java/org/apache/cassandra/io/sstable/format/big/BigFormat.java) |
| DSE 6 gossip translation tables | [`src/java/org/apache/cassandra/gms/DseGossipStates.java`](src/java/org/apache/cassandra/gms/DseGossipStates.java) |
| DSE 6 commit log version = 680 only | [`src/java/org/apache/cassandra/service/StartupChecks.java:870`](src/java/org/apache/cassandra/service/StartupChecks.java) |
