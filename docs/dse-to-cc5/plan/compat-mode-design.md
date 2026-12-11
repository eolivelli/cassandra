# Design: the DSE 6 internode compatibility mode

Status: the current design, in force for the setting and its runtime effects (§1, §2). Q01–Q05 were answered in
collection round 1 (A01–A05, received and reviewed on 2026-09-24, `collect/REVIEW-ROUND1.md`), and on 2026-10-19 the
owner kept the two settings of §1, `internode_compatibility_mode: DSE_6` together with `storage_compatibility_mode:
HCD_1`, rather than a new `storage_compatibility_mode` value (decision 3ca of `plan/stages.md`). The procedure of §3
(lifecycle, rollback) is superseded by `RUNBOOK-DSE6.md` (then `RUNBOOK.md`), which covers DSE 6.8 and 6.9; where a
later decision of `plan/stages.md` or the runbook differs from any other detail below, the later text holds.

*The status above holds for §2 only. Superseded in part (2026-12-02, decision 3fq of `plan/stages.md`, P09's rework):
§1's setting and its reasoning ("Why a separate key and not a new `storage_compatibility_mode` value") no longer hold.
There is one setting: `storage_compatibility_mode: DSE_6_8` or `DSE_6_9` turns the mode of this design on (and selects
the SAI on-disk version, `aa` or `ca`); `internode_compatibility_mode` and its system property are removed. The "who we
talk to" mode had driven the on-disk output from the start, and no procedure needed the two settings to hold independent
values. §2's table describes the mode itself, which is unchanged: read "`DSE_6`" there as "`storage_compatibility_mode`
`DSE_6_8` or `DSE_6_9`" and its "Storage" row as "the storage mode is the mode itself".*

## 1. The setting

`cassandra.yaml`:

```yaml
# Transitional. Set to DSE_6 on every node of a cluster that is being upgraded in place from
# DataStax Enterprise 6.9. Remove (or set to NONE) with a rolling restart once every node runs
# this software. Default: NONE.
internode_compatibility_mode: NONE   # NONE | DSE_6
```

System property override for tests and emergencies: `-Dcassandra.internode_compatibility_mode=DSE_6`.

Why a separate key and not a new `storage_compatibility_mode` value: storage mode governs what we
write to disk and already has a documented lifecycle (`HCD_1` → `UPGRADING` → `NONE`). The new mode
governs who we can talk to. They compose: `DSE_6` **requires** `storage_compatibility_mode: HCD_1`
and refuses to start otherwise.

## 2. What `DSE_6` changes at runtime

| Area | `NONE` (today) | `DSE_6` |
|---|---|---|
| `MessagingService.minimum_version` | `VERSION_40` | `VERSION_30` (accept 10, 11 and the DSE ≥ 256 first attempt) |
| Handshake | 4.0 framed only | 4.0 framed with CC5/HCD peers, pre-4.0 3-message unframed with DSE peers (per-peer negotiation, WP2) |
| Verbs | all | verbs without an OSS id are never routed to DSE peers (WP3) |
| Serializers | 5.0/DS dialects | v11 dialect selected per peer (WP4) |
| Paxos | `paxos_variant` as configured (a runtime change to a v2 variant is refused while DSE peers are seen) | exactly `v1`, at start and at runtime (decision 3o) |
| Gossip | 5.0 states | plus DSE-tolerated values (WP5); "cluster is upgrading" forced true while DSE peers exist |
| Schema | 5.0 digest, push/pull to same-version peers | DSE-compatible digest published; pulls answered with filtered mutations; no pushes to DSE peers; DDL refused locally (WP6) |
| Storage | `storage_compatibility_mode` as configured | must be `HCD_1`; bti `cc` (or `bb`, see WP7); no `upgradesstables` |
| Operations | all | bootstrap/replace/decommission/removenode/rebuild/repair/import refused with `DSE_6` in the message |
| Unknown custom index classes | startup failure unless property set | DSE index classes → no-op index automatically, logged; DSE Search classes (`com.datastax.bdp.search.solr.*`) refuse the start (decision 3j) |
| Native protocol | v3–v5 | unchanged; DSE_V1/V2 still rejected (drivers must pin v4) |
| Logging | – | one `WARN` at startup and every 10 minutes: "running in DSE_6 compatibility mode, N DSE peers: …" |

## 3. Lifecycle and the safety net

```
DSE 6.9 cluster
   │  preflight (automation): features removed, sstables bti bb, DDL frozen, drivers pinned v4,
   │  repairs finished and disabled, NodeSync disabled, hints drained, snapshots taken
   ▼
per node: drain → stop DSE → install CC5 + generated cassandra.yaml with DSE_6 → start → wait UN + schema agreement + canary OK
   │  (rollback at this point: drain → stop → start DSE 6.9)
   ▼
all nodes CC5 in DSE_6                      ← must be held for at least gc_grace? No: only until stable; hint windows matter
   │  rolling restart with internode_compatibility_mode: NONE (each node refuses if a DSE peer is still in gossip)
   ▼
all nodes CC5, NONE, storage HCD_1           ← rollback now = snapshot restore only
   │  later: storage_compatibility_mode UPGRADING → NONE, upgradesstables; paxos v2 only after DSE's Paxos state has expired (runbook §5, decision 3o)
   ▼
done
```

Startup checks (WP8):

1. `DSE_6` set and any 5.0-only artefact on disk (`oa`/`da` sstables, commit log version ≥ 5.0,
   Paxos v2 state) → refuse: "cannot enter DSE_6 compatibility mode: node has already run without it".
2. `DSE_6` set and `storage_compatibility_mode` ≠ `HCD_1` → refuse.
3. `NONE` set and a DSE peer is recorded in `system.peers`/`peers_v2` (release version or
   `dse_version` column, Q04.11) or answers gossip during the shadow round → refuse:
   "DSE peers present (…); set internode_compatibility_mode: DSE_6". Override:
   `-Dcassandra.internode_compatibility_mode.ignore_dse_peers=true` for the case where dead DSE
   peers were never removed.
4. `DSE_6` set and no DSE peer known → start normally, `WARN` "no DSE peers found, mode can be dropped".
5. `DSE_6` set and the SAI on-disk version not pinned to the cluster's DSE release (`-Dcassandra.sai.latest.version`,
   `aa` for 6.8, `ca` for 6.9, derived from the `4.0.0.<build>` releases in `nodes/local` and the saved peers;
   `aa` or `ca` required when no release is stored), a custom `cassandra.sai.version.selector.class`, or stored
   releases of more than one DSE version → refuse (owner decision 2026-09-28, stage 9 `Dse6SaiVersionPin`).
   Override: `-Dcassandra.internode_compatibility_mode.ignore_sai_version_pin=true`, `WARN` on every start.

Runtime: `nodetool compatstatus` prints the mode, storage mode, per-peer messaging version and
product guess (DSE/CC5/unknown), the schema version we publish and the one we compute natively,
and the count of requests refused because of the mode. Same over JMX
(`org.apache.cassandra.net:type=MessagingService`, new attributes) for the automation.

## 4. Code shape

* One enum `InternodeCompatibilityMode { NONE, DSE_6 }` in `org.apache.cassandra.config`, read once
  into `DatabaseDescriptor`, with a static `isDse6()` used at the gates. No sprinkling of string checks.
* The pre-4.0 code lives in the same classes as on `origin/hcd-1.2.3` (so diffs against that branch
  stay reviewable), and each entry point is guarded by `isDse6()`; when `NONE`, behaviour and byte
  output must be **identical to today** (guaranteed by running the whole existing test suite with
  `NONE`, and by unit tests asserting `minimum_version`/`accept_messaging` unchanged).
* DSE detection facts (`>= 256`, `168`, `680`, the `(255,0,4)` first attempt) are constants in one
  place (`net/DseCompat.java` or similar) with a comment pointing at the questionnaire answer id.
* Tests that need the mode set it through `DatabaseDescriptor.setInternodeCompatibilityMode` and
  reset it; in-JVM dtests pass it as a yaml override per instance.

## 5. Removal

The mode is deleted (code and yaml key) one release after DSE 6.9 leaves support, or when the
product decides no DSE → CC5 single hop is offered any more. Deleting it restores `main-5.0`'s
current messaging layer; the removal ticket is filed at M8 with the list of guarded call sites.

## 6. Decisions after round 1 (2026-09-24)

* **Gossip in `DSE_6` mode.** Per-peer serialization at version 11 uses the translation already in
  `gms/EndpointState.java` (HCD-241): our 15/16/17/19 → DSE 7+17/15/0/21, 18 and 20 dropped, release
  version sha suffix stripped. Incoming 15/17/21 from DSE map back. Pending `Q14`: value of
  `NET_VERSION` we publish, and whether a minimal `DSE_GOSSIP_STATE` is required for ACK/ECHO.
* **No schema traffic across the dialect.** CC5 does not publish `SCHEMA_COMPATIBILITY_VERSION`, so
  DSE neither pulls from nor pushes to CC5 (A05.04); CC5 does not pull from DSE (release major).
  `nodetool compatstatus` shows both schema versions; the DDL guard on CC5 is mandatory.
* **Repair, streaming: refused in code** while any DSE peer is in gossip (REPAIR group is `null` at
  11; DSE refuses stream init to lower versions).
* **Rollback cleanup list** (automation, per node, after `nodetool drain` and stop): delete
  `CommitLog-7-*.log` (DSE cannot read version 7); leave hints (ignored); leave `cc` sstables
  (readable, pending `Q16`); restore `cassandra.yaml`/`dse.yaml`; do not touch `nodes/`.
* **Startup in `DSE_6` mode must import DSE `nodes/` files** if `system.local` sstables are absent
  (first start after the swap) and must refuse to start if neither exists.
* **Handshake constants** (`net/DseCompat.java`): `DSE_VERSION_BYTE = 255`, relative versions 4/5/6
  accepted, first-attempt reply 10, retry reply 11, per HCD 1.2; to be revisited after `Q12.02`.

## 7. Decisions after A12/A14 (2026-09-24)

* **Superseded 2026-10-02 (lab):** a node in `DSE_6` mode gossips a `DSE_GOSSIP_STATE` (DSE ordinal 9, `X_11_PADDING`)
  with `dse_version` 6.8.1 (property `cassandra.internode_compatibility_mode.dse_version`: 6.8.0, 6.8.1 or `none`,
  checked at startup). DSE keeps the `dse_version` a node had while it ran DSE in its `system.peers` and keeps using it
  when the node gossips none, so it went on sending SAI range reads as `READS.MULTI_RANGE_READ`, which it cannot write
  to us; a version below 6.8.2 turns that endpoint grouping off. DSE still counts the node as a DSE node: NodeSync
  must stay disabled, DSE logs a version-downgrade WARN, and on DSE 6.9 the 6.9-only features are off while an
  upgraded node is in the cluster (to verify on 6.9.26). Also: a DSE peer gets only the states of this node above the
  version its digest asks for, not all of them as CASSANDRA-19983 does (DSE runs its listeners for every state it
  receives: "state jump to NORMAL" 30–48 times a minute per DSE node before the fix, 0 after).
  Original text kept below for history.
* **No `DSE_GOSSIP_STATE` is published.** DSE processes SYN/ACK/ACK2/ECHO/SHUTDOWN from a peer
  without it; `maybeBelongsInCluster` returns true when the state is absent (A14 Q14.03).
* **`NET_VERSION` in `DSE_6` mode.** DSE parses our value with `updateNetVersion`; an unknown value
  such as our real `110` raises an `AssertionError` on the DSE side (A14 Q14.09). Two candidate values,
  decision pending `Q19.04`:
  * publish `11`: DSE maps it to `OSS_3014` and would initiate to us with version byte 11. Side
    effect on CC5 peers: their `updateNetVersion` would store 11 for us and their first outbound
    attempt to us would be a pre-4.0 Initiate at 11 (a CC5↔CC5 connection in the old dialect). To
    avoid it, CC5 nodes in `DSE_6` mode ignore `NET_VERSION` from peers whose `RELEASE_VERSION` major
    is 5 (they learn the real version from the 4.0 handshake).
  * publish `12`: DSE maps it to `OSS_40` (same framing as 3014 in DSE) and would initiate with
    version byte 12; we answer 11 in msg2 (pre-4.0 branch) and DSE settles on 11. CC5 peers store 12
    and their 4.0-style Initiate negotiates up to 110 through min/max, so nothing special is needed on
    the CC5 side. Preferred if `Q19.02/Q19.04` confirm DSE accepts "peer answered lower than my
    target" without a reconnect storm.
    Chosen (wp2-handshake-design.md §4). The lab (DSE 6.8.65, 2026-09-27,
    `collect/answers/captures/lab-6865-reconnect-at-12/`) showed that DSE does not accept 11 on the same socket after a
    request at 12: it gives that socket up and reconnects at 11 once, which succeeds. One extra
    round trip per DSE reconnection and connection type, plus, if DSE leaves it open, one abandoned
    socket held until our handshake timeout, is no storm, so the choice stands (wp2-handshake-design.md §2 lab finding and §4).
* **`updateNetVersion` on CC5 in `DSE_6` mode** maps any peer value ≥ 256 (DSE marker) to 11 before
  storing, so our first outbound Initiate to a DSE node is already the pre-4.0 one at 11 (DSE closes
  a 4.0-style Initiate without answering, A12 Q12.03). `StartupClusterConnectivityChecker` keeps
  recognising DSE peers through the stored value < 40.
* **Inbound reply to the DSE-flagged first message.** HCD 1.2 answers 10 and relies on a doomed
  connection plus two reconnects. Target for CC5: answer 11 directly and set up the pipeline at 11
  after msg3, if `Q19.02` confirms DSE sends msg3 at 11 on the same socket. Otherwise replicate HCD 1.2.
  *Lab, 2026-09-28:* DSE 6.8.65 does not send msg3 on that socket; it closes it and reconnects at 11 about
  120 ms later (`collect/answers/captures/lab-6865-flagged-255/`). Answering 11 stays right (the reconnection
  at 11 succeeds); the abandoned socket is closed quietly in `DSE_6` (stage 6, `609884ac9d`).
* **`RELEASE_VERSION`** published to pre-4.0 peers stays `5.0.7.0` (sha suffix stripped, HCD-241).
* **Port states**: DSE never uses gossip port states to choose our port (A12 Q12.06); HCD-241's
  translation still writes numeric ports at 15/17 to keep DSE's parser happy (A14 Q14.02).

## 8. Handshake and `NET_VERSION` decisions (final, 2026-09-24, from A19)

Specified in `plan/wp2-handshake-design.md`: inbound answers **11** directly to the DSE-flagged first
message; outbound detects DSE from the 4-byte `≥ 256` reply to our normal first message, or from
gossip; we publish `NET_VERSION = 12` and map DSE values ≥ 256 to 11 on receipt. The candidates
listed in §7 are closed.

## 9. SSTable version in `DSE_6` mode (2026-09-24, from A22-v2)

`DSE_6` forces trie version `bb` (DSE's native format) **and numeric sstable generations**
(`uuid_sstable_identifiers_enabled: false`) for every sstable the node writes, because DSE decodes
trie indexes with its own byte-comparable encoding only and parses numeric generations only.
Verified in the lab against DSE 6.8.65 (plan §6.15). `cc` is written again only after
the flag is dropped. Startup refuses `DSE_6` if `cassandra.trie_index_format_version` is not `bb`,
if the selected format is not `bti`, or if any `c*`/`d*`/`nb`/`oa` file is present in the data
directories (it means the node already ran without the flag; rollback is then snapshot-only).
