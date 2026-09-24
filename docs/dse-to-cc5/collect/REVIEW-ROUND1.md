# Review of the round-1 answers (A01–A11)

Reviewed 2026-09-24 against this tree (`main-5.0` at `bd3b503745`, `origin/hcd-1.2.3`) and the
Apache Cassandra 3.0/3.11 layouts we know. Each answer was checked for internal consistency, for
consistency with code we own that already interoperates with DSE (HCD 1.2, HCD-136, HCD-241), and
for whether the collector actually read the code or inferred. Verdicts: **CONFIRMED** (matches
independent evidence), **PLAUSIBLE** (no contradiction, not independently verified),
**CONTRADICTED** (conflicts with evidence or with another answer), **NOT ANSWERED** (inferred or
skipped). Items marked → `Q1x.yy` are re-asked in round 2 (`collect/round2/`).

## Overall

* Strong: identity/versions (A01), handshake mechanics (A02), verb id table (A03.02), gossip
  ordinal table (A04.01), the "DSE does not exclude non-DSE replicas" conclusion (A10.04), NodeSync
  auto-stop (A07.04), hints re-serialization (A07.05), commit log/hints/sstable version gates (A06).
* Weak: everything about **payload layouts** (A03.06–A03.16): almost all "identical to Apache
  3.0.14" claims are unverified, and one is provably false (see A03.07). Schema digest (A05.03) is
  described at the table level, not at the byte level we need. TDE (A06.08) was not read.
* The collector inferred in several places instead of reading (A05.02, A05.08, A05.09, A06.07,
  A09.01, A09.07, A11.01). Those answers are treated as unknown.
* Several DSE fact patterns are corroborated by code DataStax engineers already wrote in this
  repository (HCD-241 gossip translation, HCD-136 handshake, `CC4NodesFileReader`), which raises the
  trust in the corresponding answers.

## A01 — identity and versions

| Item | Verdict | Notes |
|---|---|---|
| A01.01 `RELEASE_VERSION` = `4.0.0` | PLAUSIBLE | Our `MigrationCoordinator` refuses to pull from a peer whose release major differs from ours (5): good, no schema pulls from DSE. → `Q14.06` asks for the exact string (any 4th component). |
| A01.05 DSE version numbering, `<< 8` | CONFIRMED in spirit, **CONTRADICTED in detail** | The table in A02.02 says the DSE relative version sits in bits 16–23; the text says `(6 << 24)`. HCD 1.2's decoder reads bits 24–31 as `max` and compares it with `cassandra.dse.messaging.version` (default 4 = DSE 6.8.1), so bits 24–31 is right and the table is wrong. Consequence for HCD 1.2 as a lab reference node against DSE 6.9.7+: it must be started with `-Dcassandra.dse.messaging.version=6`. → `Q12.01` |
| A01.06 `NET_VERSION` = `"1536"`; unknown values map "gracefully" | PLAUSIBLE | The mapping described for `13` and `110` is inconsistent (13 → `OSS_40`, 110 → `DSE_697`). Our tree treats a raw peer version ≥ 168 as DSE (`StartupClusterConnectivityChecker`), and HCD-241's `EndpointState` code handles pre-4.0 peers by *messaging* version, not by `NET_VERSION`, so we may not depend on it. → `Q14.09` lists every consumer of `NET_VERSION`. |
| A01.08 trie `bb` written; `ca/cb/cc` readable | CONFIRMED by A06 and by DSP-25246 references | Big-format `nb` unreadable: matches our expectation. |
| A01.09 no ports in gossip addresses; separate port states | CONFIRMED | HCD-241's `filterOutgoingState` on `main-5.0` writes our port into ordinal 17 and 15, exactly DSE's `STORAGE_PORT`/`NATIVE_TRANSPORT_PORT`. |
| A01.10 no OSS-compat switch | PLAUSIBLE | |

## A02 — handshake

| Item | Verdict | Notes |
|---|---|---|
| A02.01 `OSS_40` is real but uses pre-4.0 framing | PLAUSIBLE, important | If true, DSE's "OSS_40" is not Cassandra 4.0's dialect (no CRC framing, no 4.0 header). We stay on 11. But we must know what DSE does when it receives our **4.0-style Initiate** (bits 16–31 non-zero, version byte 110): → `Q12.03`. |
| A02.02 first message layout | CONTRADICTED (bit table vs text), see A01.05 | → `Q12.01` exact hex for 6.8.1, 6.9.0, 6.9.7+. |
| A02.02 retry sequence | INCOMPLETE | Does not say, per msg2 value (10, 11, 12, 1536), whether DSE continues with msg3 on the same socket or closes and reconnects. HCD 1.2 deliberately answers 10 first and 11 on the reconnect; we need to know why that works. → `Q12.02` |
| A02.03 per-peer version map, gossip not used pre-handshake | PLAUSIBLE | Consistent with A07.05 ("version unknown → hints deferred"). |
| A02.04 msg2 values | PLAUSIBLE | Case "peer 13/110 → respond 1536, peer downgrades in msg3" needs confirmation that the inbound side really re-reads the version from msg3. → `Q12.02` |
| A02.05 msg3 = version + address (+ params only for DSE versions) | PLAUSIBLE | Matches HCD 1.2's `ConfirmOutboundPre40` (address without port, `VERSION_30` encoding). |
| A02.07 raw stream, LZ4 when `internode_compression` applies | PLAUSIBLE | Our pre-4.0 port must support LZ4 towards DSE when `dc`/`all`; in the lab, set `internode_compression: none` on DSE first, test compression later. → `Q12.05` asks for the exact LZ4 framing (lz4-java `LZ4BlockOutputStream`? block size, checksum). |
| A02.08 single port, TLS by config, no probing | PLAUSIBLE | |
| A02.10 log messages | PLAUSIBLE | Will be used in lab triage. |
| A02.12 OSS header | CONFIRMED (matches Apache 3.x and HCD 1.2 `ParamType` aliases `FWD_TO`, `FWD_FRM`, `FAIL`, `FAIL_REASON`, `CAL_BAC`, `TraceSession`, `TraceType`) | **Error:** says `INTERNAL_RESPONSE` = 21; A03.02 says 23. Apache 3.x: 23. → `Q13.01` |
| A02.13 timestamp reconstruction | GARBLED | Formula as written is meaningless. HCD 1.2's `Message.deserializePre40` already implements the 3.x rule; we will trust our code. Not re-asked. |

## A03 — verbs and payloads

| Item | Verdict | Notes |
|---|---|---|
| A03.01 verb groups | PLAUSIBLE | Matches the earlier fact sheet. |
| A03.02 OSS verb id table | CONFIRMED (equals Apache 3.11 `MessagingService.Verb` ordinals) | Missing: what DSE does on receiving id 37–41 (`UNUSED_*` → null definition) and ≥ 42. HCD 1.2 maps unsendable verbs to id 37 relying on the peer ignoring it. → `Q13.02` |
| A03.03 responses, failure codes | PLAUSIBLE | `INTERNAL_RESPONSE` for schema/repair/snapshot/replication-finished matches 3.x. |
| A03.06 mutation "identical to 3.0.14" | NOT VERIFIED | Confidence claimed HIGH without reading the serializer. → `Q13.04` |
| A03.07 read commands "identical to 3.0.14" | **CONTRADICTED** | Our own `DataLimits.java` (both branches) carries a DSE ordinal remap because DSE lacks `THRIFT_LIMIT`(2) and `SUPER_COLUMN_COUNTING_LIMIT`(3): DSE's `DataLimits.Kind` ordinals on the wire differ from Apache 3.0.14's. The answer even states the missing kinds and still calls the layout identical. Every enum serialized by ordinal must be listed. → `Q13.03`, `Q13.04` |
| A03.08 digest identical | NOT VERIFIED (MEDIUM) | Digest mismatch = permanent read repair. → `Q13.06` |
| A03.09 Paxos identical; `system.paxos` columns | PLAUSIBLE for the flow; **wrong claim** that `most_recent_commit_version`/`proposal_version` are DSE-only (they exist in Apache 3.0+). Harmless, but shows inference. |
| A03.10 hints identical | NOT VERIFIED | → `Q13.04` |
| A03.12 schema pull payload `PullRequest` with an int | IMPORTANT, INCOMPLETE | Apache 3.x `MIGRATION_REQUEST` has no payload. If DSE sends/expects an int at OSS versions, schema pulls across the dialect break in one direction. → `Q15.03` |
| A03.13 gossip payloads | CONFIRMED | `clusterId` = cluster name; same as our `GossipDigestSyn`. |
| A03.14 REPAIR group version is `null` at `OSS_30`/`OSS_3014` | IMPORTANT | Means repair messages **cannot** be exchanged at 11 in either direction. Our plan already blocks repair while mixed; this makes it mandatory, not a policy. |
| A03.16 helpers | PLAUSIBLE | |

## A04 — gossip

| Item | Verdict | Notes |
|---|---|---|
| A04.01 ordinal table (15 `NATIVE_TRANSPORT_PORT` … 20 `SCHEMA_COMPATIBILITY_VERSION`, 21 `DISK_USAGE`) | CONFIRMED by HCD-241 code on `main-5.0` (`EndpointState.filterOutgoingState` writes ordinals 7/15/17/21 and drops 18/20) and by the HCD 1.2 comment "dse's 18 is STORAGE_PORT_SSL" | This is the collision table we must honour. |
| A04.02 unknown ordinals | NOT VERIFIED ("inspection needed") | Ordinals 21–30 from us land in DSE's `DISK_USAGE`(21) and `X1..X9`. Our `DISK_USAGE` is 19 and HCD-241 already remaps it to 21. → `Q14.02` must be answered from the deserializer code. |
| A04.03 `DSE_GOSSIP_STATE`; absence = "OSS node" | PLAUSIBLE, critical | But A04.09/A04.10 say `maybeBelongsInCluster(from, epState)` gates ACK and ECHO handling using `DSE_GOSSIP_STATE`'s cluster name and partitioner. What it returns when the state is **absent** decides whether gossip works at all. → `Q14.03` |
| A04.04 `RELEASE_VERSION` `5.0.x` accepted | PLAUSIBLE | Our string is `5.0.7.0` plus possibly a `-<sha>` suffix (HCD-241's `filterValue` strips it for pre-4.0 peers, so somebody hit a parse problem). → `Q14.06` |
| A04.05 barrier does not block reads/writes | PLAUSIBLE | |
| A04.07 "OSS 4.0 uses ordinal 18 for STATUS_WITH_PORT" | **WRONG** (17 is `STATUS_WITH_PORT`, 18 is `SSTABLE_VERSIONS`) | The DSE side of the table is right. |
| A04.08 shadow round, seeds need not be DSE | PLAUSIBLE | |
| A04.11 `system.local`/`peers` columns; "virtual view backed by the same class" | IMPORTANT, INCOMPLETE | HCD 1.2 (= DSE 6.8 lineage) stores node metadata in `<metadata_directory>/nodes/{local,peers}` msgpack files and exposes `system.local`/`peers` as virtual tables; `main-5.0` has `CC4NodesFileReader` for the CC4 variant. DSE 6.9's physical format was not described at all. → `Q17` (new questionnaire). |
| A04.12 same host id → same node | PLAUSIBLE | |

## A05 — schema

| Item | Verdict | Notes |
|---|---|---|
| A05.01 column lists | PLAUSIBLE | `hidden_columns`, `vertices`, `edges`, `required_for_liveness`, `graph_engine`, `deterministic/monotonic`, views `version` are new to us. |
| A05.02 unknown columns skipped | NOT VERIFIED | Apache 3.0 mutation deserialization of an unknown column throws `UnknownColumnException` and drops the mutation, the opposite of what is claimed. → `Q15.05` |
| A05.03 digest | PLAUSIBLE at table level; NOT USABLE at byte level | Our `calculateSchemaDigest` also hashes every non-local-system partition with MD5 and `UUID.nameUUIDFromBytes`, so the table/row/cell byte feed is what decides equality. → `Q15.01`. Also: whether agreement is even needed depends on `Q14.04` (`SCHEMA_COMPATIBILITY_VERSION`). |
| A05.04 pull gated by `SCHEMA_COMPATIBILITY_VERSION == 2`; incompatible pushes ignored | IMPORTANT, PLAUSIBLE | If a CC5 node does not publish ordinal 20 with `"2"`, DSE never pulls from it and ignores its pushes. That is the behaviour we want. But our ordinal 20 is `INDEX_STATUS` (a JSON string); HCD-241 drops it for pre-4.0 peers, good. → `Q14.04` what DSE does with a missing or non-numeric value. |
| A05.06 keyspaces | INCOMPLETE | Replication strategies not given. → `Q15.06` |
| A05.08 auth | NOT ANSWERED | → `Q15.07` |
| A05.09 UDT/tuple | NOT ANSWERED | → `Q16.04` |
| A05.13 DDL during upgrade | NOT ANSWERED | → `Q15.08` |

## A06 — storage

| Item | Verdict | Notes |
|---|---|---|
| A06.01 versions and startup check | CONFIRMED | `cc` passes `isCompatible()`; `nb`/`oa`/`da` refuse startup. |
| A06.02 `ca/cb/cc` semantics; byte-comparable encoding | PARTLY CONTRADICTORY | Says `cc` is readable, then says reading it "under the DSE encoding assumption can silently miss rows". Our `BtiFormat` selects `ByteComparable.Version.OSS41` for `ca+` and `LEGACY` below; if DSE's reader does the same per version, `cc` is safe. → `Q16.01` |
| A06.03 `StatsMetadata` layout | USEFUL but must be reconciled | Claims `hasPartitionLevelDeletionsPresenceMarker` from `ba` (our tree: "misplaced" marker for `b..cc`, real marker from `da`), `metadataAreEncrypted` false for `ca+` (our tree has no such flag), `indicesAreEncrypted` true for `ca+`. We need DSE's exact boolean matrix per version. → `Q16.02` |
| A06.05 commit log `680`, unknown version → startup failure | CONFIRMED (our `CommitLogDescriptor` maps 680) | Rollback must delete CC5 commit log segments after drain. Adopted in the plan. |
| A06.06 hints unknown version ignored with WARN | PLAUSIBLE | |
| A06.08 TDE | NOT ANSWERED ("source not read"); the conclusion "CC5 cannot read TDE files" is unfounded: this tree has `Encryptor`, `EncryptionConfig`, `LocalFileSystemKeyProviderFactory`, and BTI reads encrypted `ba+` indices | → `Q16.05` must be answered from `com.datastax.bdp.cassandra.crypto`. |
| A06.09 SAI `aa` (6.8) / `ca` (6.9), class `org.apache.cassandra.index.sai.StorageAttachedIndex` | PLAUSIBLE; note A05.11 gives a different class name (`com.datastax.bdp...`). → `Q16.06` |
| A06.12 rollback table | USEFUL | Adopted, pending `Q16.02`. |

## A07 — streaming, repair, NodeSync, hints

| Item | Verdict | Notes |
|---|---|---|
| A07.01 streaming impossible to lower versions | PLAUSIBLE | Combined with A03.14: no repair, no streaming while mixed, in either direction. |
| A07.04 NodeSync does not start with non-DSE peers | PLAUSIBLE, useful | No configuration needed; still disable it in preflight. |
| A07.05 hints re-serialized at the peer's `HintsVersion` | PLAUSIBLE, useful | Requires our `HintMessage` at 11. |
| A07.06–A07.09 | INFERRED | Acceptable; lab will show. |

## A08 — native protocol

Mostly PLAUSIBLE and consistent with our `ProtocolVersion`. Driver behaviour (A08.03) is from
memory, not source; the "pin V4" recommendation stands regardless. A08.05 (PLAIN SASL identical)
is what we expected. No re-ask except `Q18.06` (which driver versions are bundled, for the lab).

## A09 — configuration

| Item | Verdict | Notes |
|---|---|---|
| A09.01 unknown yaml keys silently ignored | DOUBTFUL | Apache 3.x already rejects unknown keys ("Invalid yaml. Please remove properties"). → `Q18.05` verify by reading the loader. Low impact. |
| A09.01 `num_tokens` default 256 | DOUBTFUL | DSE 6.x ships `num_tokens: 8`-style defaults in some releases. Irrelevant for in-place (tokens come from the node's own metadata). |
| A09.03 startup checks that must match | CONFIRMED (same checks exist here) | |
| A09.04 `DseSimpleSnitch` DC names | PLAUSIBLE, useful | Our automation must derive `dc=Cassandra`, `rack=rack1` for `GossipingPropertyFileSnitch`. |
| A09.06 no "non-DSE peers" startup check | PLAUSIBLE | |
| A09.07 paths | INFERRED | Verify on the tarball in the lab. |

## A10 — mixed-version behaviour

A10.04 (no replica exclusion) and A10.02 are the answers we most needed; they are consistent with
A04/A07 and with HCD 1.2's field experience. Re-ask only the `maybeBelongsInCluster` point
(`Q14.03`) and DDL (`Q15.08`).

## A11 — tests and binaries

Useful: `HandshakeProtocolTest`, `MessageSerializerTest`, `CrossClusterNodesTest`,
`LegacySSTableTest` (fixtures `ca/`, `cb/`; `cc/` excluded because of the ULID generation).
Gaps: which messaging versions `MessageSerializerTest` covers (`OSS_3014`? `OSS_40`?), what
`LegacySSTableTest` asserts for `ca/cb`, whether golden serialization fixtures exist. → `Q18`.
Captures (`Q11.06`) were not produced; we will produce them in our lab.

## Facts from this repository that the answers did not know

* `main-5.0` already contains HCD-241's gossip translation for pre-4.0 peers
  (`gms/EndpointState.java:534-625`): ours ↔ DSE ordinals 7/15/17/21, drops 18 and 20, strips a
  `-<sha>` suffix from `RELEASE_VERSION`. This is the base of WP5.
* `main-5.0` reads CC4 node metadata files (`nodes/CC4NodesFileReader.java`, msgpack via Jackson);
  HCD 1.2's `NodesTest` loads a **DSE 6.8** `nodes/` fixture, so HCD 1.2 can read DSE's files.
  Whether `CC4NodesFileReader` tolerates DSE 6.9's fields is unknown (→ `Q17`, WP7).
* HCD 1.2's `Initiate.maybeDecode` puts DSE's relative version in `acceptVersions.max` (bits
  24–31) and only recognises it when equal to `cassandra.dse.messaging.version` (default 4).

## What changes in the plan (applied in `plan/`)

1. Gossip: reuse and extend HCD-241's translation; in `DSE_6` mode publish the 3.x state set to
   pre-4.0 peers only (per-peer serialization already exists), never ordinals 18/20 to DSE.
2. Schema: do **not** aim at digest equality first. Rely on `SCHEMA_COMPATIBILITY_VERSION` absence
   to keep DSE from pulling/pushing, freeze DDL, and tolerate two schema versions in our tooling.
   Digest equality becomes a stretch goal pending `Q15.01`.
3. Repair and streaming are impossible at 11 (REPAIR group null, stream init refused): enforce in
   code, not only in the runbook.
4. Rollback: delete CC5 commit log segments after drain; hints files are ignored by DSE; `cc`
   sstables readable provided the `StatsMetadata` matrix matches (`Q16.02`).
5. Node metadata: add a work item for DSE 6.9 `nodes/` files → CC5 system tables (and the
   reverse on rollback: DSE reads its own stale files; verify what goes stale).
6. HCD 1.2 as lab reference: start with `-Dcassandra.dse.messaging.version=6` for DSE 6.9.7+.
