# Review of the round-2 answers

Same method and verdict scale as `REVIEW-ROUND1.md`. Updated as answers arrive.

## A12 — handshake exact bytes (received 2026-09-24)

| Item | Verdict | Notes |
|---|---|---|
| Q12.01 bits 24–31 hold the DSE relative version; exact hex `CA 55 2D FA 0N 00 FF 00` (N = 4/5/6), compression `…FF 04`, streaming `…03 00 FF 08`; connection type not encoded | CONFIRMED (matches HCD 1.2 decoder and its `dse == max` check) | Header says the DSE commit is `6f37ac4200`, which is **our** commit: sloppy, but harmless. |
| Q12.02 per-value table | PARTLY CONTRADICTED | Row "110 → `DSE_681`" is impossible (110 < 256 is an OSS value; Q12.03 says `MessagingVersion.from(oss(110))` is null). Row "13 → `OSS_40`" conflicts with A02.04 ("13 → null → reply 1536"). The HCD 1.2 explanation describes HCD initiating, which is not the scenario; the real sequence (DSE initiates, HCD answers 10, DSE reconnects with 10, HCD answers 11, …) is reconstructed below and must be confirmed. → `Q19.01–Q19.03` |
| Q12.03 our 4.0-style Initiate (version byte 110) → DSE closes at once, log "Unable to read obsolete handshake version 110 …", no msg2 | IMPORTANT, CONTRADICTS A02.04 step 4 (reply 1536) | HCD 1.2 has an outbound branch for a `≥ 256` reply, so DSE replies with its own version in *some* case. Which one? → `Q19.01` |
| Q12.03 pre-4.0 Initiate with version byte 11 → msg2 = 11, waits msg3 (rpc timeout), msg3 must equal 11 | CONFIRMED against HCD 1.2's outbound pre-4.0 path (`ConfirmOutboundPre40(11)`) | This is the path our outbound will use once the peer version is known. |
| Q12.04 msg3: version re-derived, parameters block absent for OSS versions, extra bytes make decode fail | PLAUSIBLE | |
| Q12.05 LZ4: lz4-java block stream, 64 KB, no checksum, starts after msg3, `dc` = only cross-DC | PLAUSIBLE | HCD 1.2 has `FrameDecoderLegacyLZ4` for pre-4.0 peers: the port covers it (WP2). |
| Q12.06 port: `storage_port` unless legacy SSL port for pre-6.9.7 peers; gossip ports not used | USEFUL | Simplifies WP5: our port states are irrelevant to DSE's connection logic. |
| Q12.07 identity = msg3 address | CONFIRMED (same as 3.x) | Our msg3 must carry the broadcast address, no port (HCD 1.2 does). |
| Q12.08 timeouts | PLAUSIBLE | |
| Q12.09 streaming | PLAUSIBLE | |
| Q12.10 tests: no golden bytes, round-trip only | USEFUL | Golden bytes will come from our lab captures only. |

### Reconstructed DSE → HCD 1.2 handshake sequence (from our code + A12; to be confirmed by `Q19`)

1. DSE opens a connection, msg1 = `0x0600FF00` (relative 6). HCD 1.2 decodes requested = 255, min = 0,
   max = 6; with `-Dcassandra.dse.messaging.version=6` it takes the DSE branch and replies msg2 = **10**
   (`Accept.respondPre40(accept.min)`).
2. DSE (A12 Q12.02, msg2 = 10): `compatibleVersion` = `OSS_30`, sends msg3 (version 10, address, no
   parameters) on the same socket, stores `OSS_30` for the peer.
3. HCD 1.2 `confirmPre40` reads msg3 and calls `setupMessagingPipeline(from, useMessagingVersion = 255,
   maxMessagingVersion = 10)`: it records version 10 for the peer, but because 255 ≥ 40 it installs the
   4.0 frame decoders, so the first real message from DSE kills this connection. This is the
   "intentionally failed first attempt" in the HCD 1.2 comment.
4. DSE reconnects; its target is now the stored `OSS_30`, so msg1 = `(10,0,0)` (version byte 10, no
   DSE marker). HCD 1.2 takes the pre-4.0 branch and replies msg2 = **11** (`max(min, 3014)`).
5. DSE has target 10 and receives 11 (peer newer). Either it accepts 11 and sends msg3 at 11, or it
   closes and reconnects with 11 (A12 says "peer > local → close and reconnect" for 1536; unknown for
   this case). Either way it ends with msg3 = 11 and HCD 1.2 sets up the pipeline at 11.

For our port we want to know whether replying **11 directly at step 1** would work (DSE would send
msg3 at 11 on the same socket; we could set up the pipeline at 11 immediately) — that removes two
reconnects and the fragile "install the wrong decoder" trick. `Q19.02`.

### HCD 1.2 → DSE (our outbound), from our code

`OutboundConnection` requests `EndpointMessagingVersions.get(peer)` = `min(stored, current_version)`.
The stored value comes either from gossip `NET_VERSION` (`updateNetVersion`, raw 1536 → clamped to
`current_version` → a 4.0-style Initiate that DSE closes, per Q12.03) or from the inbound handshake
(`versions.set(from, 11)` in `setupMessagingPipeline`). In practice DSE connects to us first, so the
inbound handshake sets 11 and our outbound then sends a pre-4.0 Initiate at 11, DSE replies 11, we
send `ConfirmOutboundPre40(11)`. Design consequence for CC5 (`compat-mode-design.md` §7): in `DSE_6`
mode, `updateNetVersion` must map any `NET_VERSION ≥ 256` to 11 immediately, so our first outbound
attempt is already correct.

## A14 — gossip collisions and checks (received 2026-09-24)

| Item | Verdict | Notes |
|---|---|---|
| Q14.01 ordinals 0–21 + padding 22–31; readers named; A04.07 error acknowledged | CONFIRMED | |
| Q14.02 ordinal ≥ 32 → AIOOBE, state dropped; 22–31 ignored; non-numeric in 15–19 or 20 → `NumberFormatException` → `AssertionError` → gossip processing for that message fails | IMPORTANT, PLAUSIBLE (read from code) | Confirms why HCD-241 translates. In `DSE_6` mode nothing non-numeric may ever reach DSE at 15–20; already the case with HCD-241's filter (17/15 get port numbers, 18/20 dropped, 19→21). |
| Q14.03 `maybeBelongsInCluster` returns true when ordinal 9 is absent; SYN/ACK/ACK2/ECHO/SHUTDOWN do not call it | **R1a retired** | Gossip with a CC5 node that publishes no `DSE_GOSSIP_STATE` works. We will not publish one. |
| Q14.04 ordinal 20 absent → incompatible → no pulls, pushes ignored; log every ~10 s "(or similar)" | PLAUSIBLE, log text not read | → `Q19.05` exact text and frequency (operators will see it for the whole upgrade). |
| Q14.05 minimal state keys | USEFUL, not needed now | |
| Q14.06 `5.0.7.0[-x]` parses; parse failure would break gossip for the peer | PLAUSIBLE | Keep HCD-241's sha stripping; publish `5.0.7.0`. |
| Q14.07 `INTERNAL_IP` absence tolerated; STATUS extra components tolerated | PLAUSIBLE | |
| Q14.08 ECHO response suffices to be marked UP | PLAUSIBLE | |
| Q14.09 `NET_VERSION`: `updateNetVersion` parses and **stores** the version (`MessagingService.setVersion`), used as the initial outbound target; `110` → `AssertionError` → gossip processing of our state fails | **CONTRADICTS A02.03** ("gossip not used before handshake") but is read from code | Decides what we publish. Options in `compat-mode-design.md` §7. → `Q19.04` to confirm the initial-target rule and what happens if the stored gossip version disagrees with the handshake. |
| Q14.10 shadow round | PLAUSIBLE | |

## A19 — handshake follow-up (received 2026-09-24)

| Item | Verdict | Notes |
|---|---|---|
| Q19.01 check order: unknown enum (OSS 0–9) → close without msg2; known-but-no-exact-match (OSS 13–255, future DSE) → msg2 = local version (1536); exact match → that version | CONFIRMED against HCD 1.2's outbound `≥ 256` branch (it exists because DSE answers 1536 to our 4.0-style Initiate) | A12 Q12.03 withdrawn by Bob; A02.04 was right for 13–255. Our default first message (version byte 110) therefore gets a 1536 reply: DSE detection on the outbound side works before gossip. |
| Q19.02 inbound DSE, peer answers 11 to the DSE-flagged msg1 → DSE sends msg3 at 11 on the same socket, stores `OSS_3014`; same for 10 | CONFIRMED consistent with the HCD 1.2 reconstruction (step 2) | We can answer 11 immediately and install the pre-4.0 pipeline after msg3. HCD 1.2's 10-then-11 sequence is an artefact of its `setupMessagingPipeline(255, …)` bug, not a DSE requirement. |
| Q19.02 outbound DSE with a lower msg1 receiving a higher msg2 → close and reconnect | PLAUSIBLE | Not a case we produce. |
| Q19.03 `MessagingVersion.from`: largest known version ≤ requested, null below 10 | CONFIRMED (explains every earlier discrepancy) | |
| Q19.04 gossip `NET_VERSION` seeds the initial outbound target; handshake result overwrites it; unparseable value → `AssertionError` logged by the executor, gossip stage survives, that message's remaining states may be partially applied | CONFIRMED (A02.03 withdrawn) | Decides `NET_VERSION`: publish `12` (see design §8). |
| Q19.05 incompatible-schema peer: DEBUG log every ~10 s, no push, no warning at DDL time, no metric | USEFUL | Operator-invisible; documented in the runbook only. |
| Q19.06 version map is in memory only; overwritten by gossip or handshake; cleared on endpoint removal | CONFIRMED | |

## A13 part 1 — verb ids, group-version matrix, READS enums (received 2026-09-24)

| Item | Verdict | Notes |
|---|---|---|
| Q13.01 `OSSVerb` ordinals 0–41; `INTERNAL_RESPONSE` = 23; ids 36–41 → `AssertionError` in DSE's deserializer, ≥ 42 → `IllegalArgumentException`, message skipped and connection possibly closed | CONFIRMED (Apache 3.11 ordinals) | **WP3 change**: HCD 1.2 maps unsendable verbs to id 37 assuming the peer ignores it; DSE does not. We must fail fast on our side and never emit 36–41 towards a DSE peer. |
| Q13.02 group-version matrix: at `OSS_3014` only READS differs from `OSS_30` (`ReadVersion.OSS_3014`); WRITES/LWT/HINTS/OPERATIONS/GOSSIP/SCHEMA use their `OSS_30` serializers; REPAIR/AUTH/NODESYNC/BACKUP null | USEFUL | Reduces WP4 to "3.0 serializers + the 3.0.14 `ColumnFilter` fix", plus the ordinal deviations below. |
| Q13.03 `DataLimits.Kind` ordinals at 11: CQL_LIMIT 0, CQL_PAGING_LIMIT 1, CQL_GROUP_BY_LIMIT 2, CQL_GROUP_BY_PAGING_LIMIT 3 | CONFIRMED: identical to the `dseCompatibilityOrdinal` values in our `DataLimits.java` | Bytes limit not written at OSS versions. |
| Q13.03 `ReadCommand.Kind`, flags byte, `ClusteringIndexFilter.Kind`, `RowFilter.Expression.Kind` 0–4, `Operator` 0–14, `AbstractBounds`, `PagingState`, no repaired-data fields at 11 | PLAUSIBLE (read, with line refs) | Our `RowFilter` kinds are 0,1,(2 unused),3,4 plus `VECTOR_RADIUS = 100`; our `Operator` codes 0–14 match, but **15+ collide**: ours ANN 15, NOT_IN 16, NOT_CONTAINS 17…, DSE 6.9's OR 15, NOT 16, ANN 17. At 11 DSE refuses codes > 14. WP4: refuse to serialize any operator > 14 or kind ≥ 100 towards a DSE replica (fail the request with a clear message before sending). |
| Q13.03 `ColumnFilter`: same header bits; CASSANDRA-13004 semantics at 3014; meaning changes again at DSE's `OSS_40` | IMPORTANT | `main-5.0`'s `ColumnFilter` serializer has **no** version branches; `origin/hcd-1.2.3` has the `>= VERSION_3014` branches (`ColumnFilter.java:984-1037,1106`). WP4 must restore them and cross-check the 5.0 `isFetchAll`/`queried` semantics against 3.0.14's. |
| Digest version written as the messaging version int (11) | PLAUSIBLE | Same as Apache 3.x. |

## A13 part 2 — WRITES/LWT/HINTS/OPERATIONS layouts, types, digest, sizes (received 2026-09-24)

| Item | Verdict | Notes |
|---|---|---|
| Q13.04 group-version identity (`OSS_3014` = `OSS_30` serializers for everything but READS) | CONFIRMED (consistent with part 1) | |
| Q13.04 #1 `Mutation`/`PartitionUpdate` **row and cell layout** | **CONTRADICTED** | The described layout ("hasStatic boolean then flags", "rows count + rows, then range tombstones count + markers", row = "kind ordinal, clustering, deletion, liveness, cell count, cells with isCounter boolean and localDeletionTime only for hidden columns") is the **digest feed** (`Row.digest`/`Cell.digest`), not the wire format. Apache 3.0 (and our `UnfilteredRowIteratorSerializer`) writes: header flags byte (`IS_EMPTY 0x01, IS_REVERSED 0x02, HAS_PARTITION_DELETION 0x04, HAS_STATIC_ROW 0x08, HAS_ROW_ESTIMATE 0x10`), partition key, `SerializationHeader.serializeForMessaging` (`EncodingStats` + column subsets), partition deletion, static row, row estimate, then rows **and** markers interleaved in clustering order, each with a flags byte, terminated by `END_OF_PARTITION`. → `Q20` |
| Q13.04 #2 `CounterMutation` "DSE writes the CL name as UTF, Apache writes an int" | **WRONG on the Apache side**: Apache 3.x and our `CounterMutation.java:548` write `writeUTF(consistency.name())`. No difference. | Harmless, but another inference. |
| Q13.04 #3–#9 `Truncation`, `TruncateResponse` (3-field form at OSS), `SnapshotCommand`, `REPLICATION_FINISHED` empty, `Commit`, `PrepareResponse`, `ProposeResponse` (1 byte) | PLAUSIBLE, match Apache 3.0 | |
| Q13.04 #10 `HintMessage`: hostId, vint size, creationTime long, gcgs vint, mutation; re-serialized for OSS peers | CONFIRMED (Apache 3.0 layout) | |
| Q13.04 #11 `Batch`: id, creationTime (µs), vint count, per mutation vint size + bytes | CONFIRMED | |
| Q13.05 type name strings; DSE has `VectorType`, `DateRangeType`, `PointType`, `LineStringType`, `PolygonType` under `org.apache.cassandra.db.marshal` | CONFIRMED: same class names exist in `main-5.0` (`db/marshal/`) | Any 5.0-only type name would fail `TypeParser` on DSE → never let such a column reach a DSE peer (only possible after DDL, which is frozen). |
| Q13.06 read digest feed: key, partition deletion `markedForDeleteAt` only, regular then static column names, reverse flag, static row, rows (deletion, liveness timestamp, cells: value, timestamp, ttl, isCounter, path; ldt only for hidden columns), markers | PLAUSIBLE, matches Apache 3.0 `digest` except the DSE-only "hidden column ldt" rule | Our `Digest`-based 4.0/5.0 code hashes the same fields; R3 (digest mismatch) is verified in the lab by watching read-repair counters. |
| Q13.07 seven parameter keys, unknown keys ignored | CONFIRMED (HCD 1.2 `ParamType` aliases) | |
| Q13.08 large-message threshold 64 KB, per-connection buffers | USEFUL | Our `LARGE_MESSAGES` routing threshold is configurable; keep ≤ 64 KB towards DSE peers or verify DSE's inbound buffer for the small connection (`otc_small_max_message_buffer_kb`) accepts what we send. |

## A15 — schema agreement, exchange, DDL (received 2026-09-24)

| Item | Verdict | Notes |
|---|---|---|
| Q15.01 digest: MD5 over `RowIterators.digest` of every non-local-system partition, tables in the order columns, hidden_columns, (dropped_columns skipped), triggers, types, functions, aggregates, indexes, vertex_labels, edge_labels, tables, views, keyspaces; `UUID.nameUUIDFromBytes` | PLAUSIBLE (read) | Our `calculateSchemaDigest` has the same shape (MD5 `Digest.forSchema`, `RowIterators.digest`, same UUID construction) but a different **table order** and different column sets. Digest equality therefore needs, in compat mode: DSE's table order, DSE-shaped `system_schema` metadata (their columns, not ours), and identical cell values. Recorded as the WP6 stretch design. |
| Q15.02 DSE-only cells always present in `tables`/`views`: `nodesync {"enabled":"false"}`, `additional_write_policy '99p'`, `read_repair 'NONE'`, `cdc false`, views `version 1` | PLAUSIBLE | Our tree already defines `nodesync`, `additional_write_policy`, `read_repair`, `cdc` columns; `version` and `hidden_columns`/graph tables do not exist here. In an in-place start we read DSE's rows as they are on disk, so the cells are DSE's; equality then depends only on which columns we *read* and hash. |
| Q15.03 at OSS versions: PULL request empty, PULL response `int count + mutations`, PUSH `int count + mutations`, no compatibility flag | CONFIRMED (Apache 3.x `MigrationsSerializer` layout; HCD 1.2 speaks it) | The paragraph about "int where empty expected" is muddled but irrelevant: we never pull from or push to DSE. |
| Q15.04 pull/push rules: compatible peers only, `isGossipOnlyMember` excluded, 60 s migration delay, DEBUG logs | PLAUSIBLE (read) | |
| Q15.05 "unknown columns in an incoming schema mutation are ignored" | DOUBTFUL | Apache 3.0's `Columns` deserializer throws `UnknownColumnException` for a name absent from the local table; the answer's reasoning is about read selections, not mutation deserialization. Not re-asked: we never push to DSE, and data mutations carry only columns both sides know (DDL frozen). |
| Q15.06 keyspace table | PARTLY DOUBTFUL | `dse_security` and `dse_leases` as `LocalStrategy` contradicts DSE documentation (both are replicated; operators set their RF). `dse_system.local/peers/peers_v2` "written by the Gossiper" conflicts with the `nodes/` file model of A04.11/Q17. → `Q21.01`, `Q21.02` |
| Q15.07 auth tables, permissions, bcrypt cost 12 | PARTLY DOUBTFUL | Permission names (`PROXY.LOGIN`, `AUTHORIZE FOR`, `SEARCH.*`, `RLAC.*`) match DSE documentation; the resource strings (`RLAC://…`, `PROXY://…`) look invented (DSE resources are `data/ks/table`-style names with DSE prefixes). `roles.credentials map<text,text>` is new to us. → `Q21.03`. Work item: `CassandraAuthorizer` on CC5 must tolerate unknown resource strings in `role_permissions` (they are read back on `LIST ALL PERMISSIONS`, `DROP ROLE` and revoke-all paths). |
| Q15.08 DDL on DSE returns immediately, pushes only to compatible peers, no agreement wait | IMPORTANT | A DDL executed on a DSE node during the mixed period never reaches CC5 nodes (they never pull). The CC5 DDL guard is not enough: the automation must watch the DSE schema version and alarm/abort on any change, and the runbook forbids DDL on DSE nodes too. |

## A16 — sstable matrix, byte-comparable encoding, TDE (received 2026-09-24)

| Item | Verdict | Notes |
|---|---|---|
| Q16.03 ordered `StatsMetadata` field list DSE reads for `cc` (#1–#28) | **CONFIRMED against our writer**: `StatsMetadata.serialize` in `main-5.0` for `cc` writes exactly that sequence (improved min/max, no zero-copy/NodeSync/max-column-lengths, `isTransient`, the "misplaced" partition-deletion marker before `originatingHostId`, `tokenSpaceCoverage` last) | R4 narrowed to encodings of the shared sub-structures (histograms, `Slice`, `IntervalSet`, type strings) and the byte-comparable index encoding; both settled by one lab test (CC5 writes `cc`, DSE 6.9 opens it). |
| Q16.02 capability matrix | PARTLY CONTRADICTED by its own §Q16.03 and by our flags | `hasLegacyMinMax` Y for `ba+` (must be N when improved min/max is written), `hasKeyRange` Y for all trie versions (no such field in the ordered list; ours is `da+` only), `hasMisplaced…` N everywhere (DSE has one marker method, at our "misplaced" position), `hasImplicitlyFrozenTuples` N for `aa/ba/bb` and Y for `ca/cb/cc` (ours: Y below `cc`, N for `cc`, Y for `da`). → `Q22.01`, `Q22.02` |
| Q16.01 byte-comparable encoding selected per version; `ca/cb/cc` use a CNDB encoding (constants named `CA/CB/CC`?) | PLAUSIBLE in mechanism, names doubtful | Ours: `LEGACY` below `ca`, `OSS41` for `ca..cz`, `OSS50` for `da`. If DSE's `ca+` encoding equals our `OSS41` (which is what DSP-25246 cherry-picked from CNDB), `cc` reads correctly. → `Q22.03` |
| Q16.04 tuples in `cc` headers implicitly frozen on DSE | CONTRADICTS our `BtiFormat` (`cc` = explicit) | Only matters for non-frozen tuples, which a DSE-created schema cannot contain (tuples are frozen in 4.0-lineage code); nested cases to be checked in the lab. → `Q22.01` |
| Q16.05 TDE: `compression.class = org.apache.cassandra.io.compress.Encryptor`; options `cipher_algorithm`, `secret_key_strength`, `secret_key_provider_factory_class`, `key_provider`, KMIP keys; key file `<cipher>:<strength>:<base64>` under `system_key_directory` | CONFIRMED where we can compare: same `Encryptor` class name, same option keys, same key-file line format (`crypto/LocalSystemKey.java:75`). Differences: DSE factory `com.datastax.bdp.cassandra.crypto.LocalFileSystemKeyProviderFactory` vs ours `org.apache.cassandra.crypto.LocalFileSystemKeyProviderFactory` (alias needed); no KMIP provider here (preflight refuses KMIP-encrypted tables). Encrypted `Data.db`/index/metadata for `bb` readable by our BTI reader (`indicesAreEncrypted` from `ba`). Commit-log/hints encryption parameter names (`encCipher`, `encKeyAlias`, `encIV`) to compare with our `EncryptionContext` in WP7. |
| Q16.06 SAI class: 6.8 `com.datastax.bdp.index.StorageAttachedIndex` aliased to `org.apache.cassandra.index.sai.StorageAttachedIndex` in 6.9 | USEFUL: our `IndexMetadata` has no such alias → WP7 item (indexes created on 6.8 keep the old `class_name`). Component naming example in this answer (`mc-1-big-sai-idx1-Data.db`) contradicts A06.09 (`SAI+ca+…`) and is not credible; ignored. → `Q22.04` |
| Q16.07 DSE never writes big format; `upgradesstables` converts `me` → `bb` | USEFUL | Preflight: run `upgradesstables` on DSE before the swap so no big files remain. |
| Q16.08 no numeric-generation `cc` fixture in DSE tests | USEFUL | Our lab test is the only proof. |

## A17 — node metadata files (received 2026-09-24)

| Item | Verdict | Notes |
|---|---|---|
| Q17.01 `<metadata_directory>/nodes/local` and `nodes/peers`, msgpack via Jackson, `.txn`/`.old` transactional writes, no lock or version marker | CONFIRMED (identical mechanism in HCD 1.2's `Nodes` and in our `CC4NodesFileReader`, which handles the same `.old` recovery) | |
| Q17.02 field lists | MOSTLY PLAUSIBLE; one error | `release_version` is **not** the DSE version: HCD 1.2's `NodesTest.testDse6Compat` reads the DSE 6.8 fixture and asserts `4.0.0.6855` (Cassandra-compatible version with the DSE build number as 4th component). Our `CassandraVersion` regex accepts a 4th component. Field names differ from CC4's: DSE has `native_transport_address` + `native_transport_port`, `storage_port`, `jmx_port`, `dse_version`, `graph`, `server_id`, `workloads`, `last_nodesync_checkpoint_time`; CC4 has `native_transport_address_and_port`, `broadcast_address_and_port`, `listen_address_and_port`. Our reader must learn the DSE names. |
| Q17.03 read behaviour: missing file → fresh node; unknown fields ignored (Jackson default); corrupt → `FSReadError`; authoritative fields host id, tokens, bootstrap state, cluster name, partitioner, truncation records | PLAUSIBLE (read) | |
| Q17.04 local record written synchronously for bootstrap/truncation/cluster/partitioner changes, asynchronously otherwise; peers on gossip changes | PLAUSIBLE | |
| Q17.05 DSE ignores `system.local`/`system.peers` sstables; on restart `nodes/` files win | IMPORTANT, PLAUSIBLE | **Rollback blocker found in our own code**: `CC4UpgradeNodesPersistence` reads the files then `archiveCC4NodesDirectory()` **moves** `nodes/` to `nodes.migrated`. A DSE restarted after that finds no `nodes/` and would start as a fresh node (no host id, no tokens). WP7/WP9 fix below. |
| Q17.06 other local state: system key files, leases (in `system_distributed`), insights/audit keyspaces, NodeSync checkpoint and truncation records inside `nodes/local` | USEFUL | Truncations performed while on CC5 live in our `system.local` only; after a rollback DSE does not know them (harmless once commit logs are deleted and the truncated sstables are gone). |

## A18 — tests, fixtures, binaries (received 2026-09-24)

| Item | Verdict | Notes |
|---|---|---|
| Q18.01 `MessageSerializerTest` covers `OSS_30`, `OSS_3014`, `OSS_40`, `DSE_60`, current; round-trip only | USEFUL (corrects A11.05, which omitted 3014) | "`current_version` maps to `DSE_60`" is wrong (it is `DSE_697`, A01.05); harmless. No golden bytes anywhere in DSE for the OSS dialect: our lab captures remain the only reference. |
| Q18.02 `AbstractSerializationsTester` fixtures exist for `3.0/` (repair messages only) | NOT USEFUL | Repair cannot cross the dialect. |
| Q18.03 `CrossClusterNodesTest`: ACK/ACK2/ECHO handlers **do** reject a peer whose `DSE_GOSSIP_STATE` names a foreign cluster, and `testMaybeBelongsInCluster` asserts `true` for "no state" | CONTRADICTS A14.03's handler table (which said the handlers do not call the check) but **confirms the conclusion we rely on**: a peer without `DSE_GOSSIP_STATE` is accepted. | Design unchanged: publish no `DSE_GOSSIP_STATE`. |
| Q18.04 `LegacySSTableTest`: `ca`/`cb` fixtures have ULID generations, load only with the tool property, excluded from the upgrade/downgrade round trip | USEFUL | DSE's own evidence for reading `c*` files on a server is weak; our M0 lab test is the proof (already planned). DSE also has an sstable *downgrade* path to big `me` (not needed by us). |
| Q18.05 `cassandra.yaml` unknown keys rejected ("Invalid yaml. Please remove properties … from your cassandra.yaml"); `dse.yaml` unknown keys ignored | CONFIRMED (A09.01 was wrong, as suspected) | Automation: the rollback config must be the backed-up original, never a generated one. |
| Q18.06 DSE Java driver 1.10.0 / 2.1.1 bundled; `cqlsh` does not pin a protocol version | USEFUL | Runbook: run `cqlsh --protocol-version 4` during the mixed period. |
| Q18.07 `:dse-db:distTar` builds a Cassandra-only "DDAC" tarball (`ddac-<version>-bin.tar.gz`), not the DSE release; full DSE needs the root `distTar` | USEFUL | Lab: prefer the released DSE 6.9.25 tarball (A11.01); DDAC is a fallback if it contains the DSE gossip/version-barrier classes (→ `Q24.01`). |
| Q18.08 no production Dockerfile in the tree | USEFUL | Lab uses tarballs or the private registry image. |

## A22 — sstable capability follow-up (received 2026-09-24) — REJECTED except Q22.04

**A22 answers Q22.01, Q22.02, Q22.03 (trie part) and Q22.05 by reading this repository, not DSE.**
Proof: the "exact rule" quoted for `hasImplicitlyFrozenTuples` is `src/java/org/apache/cassandra/io/sstable/format/bti/BtiFormat.java:400` of `main-5.0` word for word, including our comment about `da`; the flags `bOrLater/cOrLater/dOrLater`, `hasMisplacedPartitionLevelDeletionsPresenceMarker`, `hasKeyRange = dOrLater`, the `StatsMetadata.java:549-581` positions and the `ByteComparable.Version` names `LEGACY/OSS41/OSS50` are all ours; several citations have no `bdp/` prefix at all, and the DSE file is `trieindex/TrieIndexFormat.java` (cited correctly in A06 and A16), not `bti/BtiFormat.java`, which does not exist in DSE. The "corrections" to A16 are therefore corrections of DSE facts using CC5 code: invalid. Nothing from Q22.01/02/03(trie)/05 is used.

| Item | Verdict | Notes |
|---|---|---|
| Q22.04 SAI versions `AA`/`BA`/`CA`, component names, file patterns (`SAI_<comp>.db` for `AA`, `SAI+ca+[<index>+]<comp>.db` for `CA`), A16's pattern withdrawn | ACCEPTED (cites `bdp/…/index/sai/disk/format/Version.java`, `IndexComponent.java`, `V1/V2/V3OnDiskFormat.java`) | Consistent with A06.09. |
| Q22.03 DSE-specific `ByteComparable.Version` enum `DSE6`, `DSE68` (cites `bdp/…/utils/bytecomparable/ByteComparable.java:34-38`); SAI mapping | ACCEPTED for those two facts | The trie-version mapping and the "OSS41 changes" list are from our tree and rejected. Open question remains: which DSE encoding constant DSE's `TrieIndexFormat` uses for `ca/cb/cc`, and whether it equals our `OSS41`. |
| Q22.01, Q22.02, Q22.05 | REJECTED | Re-asked unchanged with the "DSE tree only" rule (`Q22` v2). |

New standing rule (added to `AGENTS.md`): only files under `bdp/` are evidence about DSE; a citation
without the `bdp/` prefix is invalid; if a class exists in both trees under different names, the DSE
name must be used.

## A23 — node metadata files follow-up (received 2026-09-24)

Citations are under `bdp/` (one legitimate cross-reference to our `CC4NodesFileReader` for
compatibility). Accepted with two corrections.

| Item | Verdict | Notes |
|---|---|---|
| Q23.01 `release_version` = `4.0.0.6925` for 6.9.25, `dse_version` = `6.9.25`, both `ProductVersion.Version` strings | PLAUSIBLE (pattern confirmed by the DSE 6.8 fixture `4.0.0.6855`) | **Error**: "populated from gossip `RELEASE_VERSION` (ordinal 15)" and "`DSE_VERSION` (ordinal 21)" from a `gossip/GossipState.java` contradict A14.01 (`RELEASE_VERSION` is ordinal 5; 21 is `DISK_USAGE`; `dse_version` comes from the `DSE_GOSSIP_STATE` JSON). → `Q23.06` |
| Q23.02 encodings: token raw partitioner bytes, `InetAddress` raw 4/16 bytes, UUID as array of two int64, version as string, truncation record as `[truncatedAt, segmentId, position]`, workloads as array of enum names | CONFIRMED compatible with our `CC4NodesFileReader` deserializers (`TokenDeserializer` uses `fromByteArray`, `UUIDDeserializer` reads a two-long array, `TruncationRecordDeserializer` reads the same triple, `CassandraVersionDeserializer` parses the string) | Only gap: DSE address fields are plain `InetAddress` (raw bytes) under different names, while ours expects `[bytes, port]` arrays under `*_address_and_port` names. WP7 importer: add the DSE field names and an `InetAddress` deserializer. |
| Q23.03 field tables (18 shared + 11 local-only + 2 peer fields; deprecated `rpc_address`, `workload` accepted on read) | ACCEPTED | "`partitioner` not written (no `@JsonProperty`)" is wrong: HCD 1.2's fixture test reads `partitioner` from the DSE 6.8 `local` file (Jackson serializes the getter). |
| Q23.04 no fixture in DSE | UNANSWERED, acceptable | We generate a 6.9 fixture in the lab; the DSE 6.8 fixture from `origin/hcd-1.2.3` is used meanwhile. |
| Q23.05 `metadata_directory` has no built-in default (must be set in `cassandra.yaml` or via `-Dcassandra.storagedir`); packages set it | USEFUL | Automation: carry `metadata_directory` from the DSE `cassandra.yaml` into the generated CC5 one. |

## A21 — keyspaces and auth follow-up (received 2026-09-24)

All citations under `bdp/`. Accepted except Q21.02.

| Item | Verdict | Notes |
|---|---|---|
| Q21.01 replication from the creation code: `dse_system` `EverywhereStrategy` (forced at startup), `dse_system_local`/`dse_insights_local` `LocalStrategy`, `dse_security`/`dse_leases`/`dse_perf`/`dse_audit`/`system_auth` `KeyspaceParams.systemDistributed(1)` (SimpleStrategy RF 1 or NTS per DC via `dse.system_distributed_replication_*` properties), `system_distributed` RF 3, `system_traces` RF 2, `dse_insights`/`solr_admin` `EverywhereStrategy`; no `spark_system` | ACCEPTED; A15.06 corrected by Bob | All strategies exist in our tree (`EverywhereStrategy`, `LocalStrategy`, `SimpleStrategy`, NTS). `dse_system` forcing `EverywhereStrategy` at startup is DSE-side only. |
| Q21.02 "`system.local`/`system.peers` are real tables written by the Gossiper; `system.peers_v2` does not exist; `dse_system.local/peers` do not exist" | **CONTRADICTS A17** ("DSE ignores `system.local` sstables; `nodes/` files exclusively") **and HCD 1.2's code**, where `system.local`/`system.peers` are virtual views (`nodes/virtual/LocalNodeSystemView`, `PeersSystemView`, `NodesSystemViews.virtualFromLegacy`) over the `nodes/` files | The retraction of `dse_system.local/peers` is accepted. The real-vs-virtual question must be settled with evidence (`Q25`). Our importer design (read `nodes/`) stands until then. |
| Q21.03 resource name formats: `data/…`, `roles/…`, `functions/…`, `mbean/…`, DSE `rows/<target>/data/…`, `rpc/…`, `authentication_schemes/…`, `any_work_pool_in_any_dc/…`, `any_submission_in_any_workpool_in_any_dc/…`, `search/<ks>.<table>`; permissions CORE `CREATE ALTER DROP SELECT MODIFY AUTHORIZE DESCRIBE EXECUTE UPDATE TRUNCATE BACKUP` (+ deprecated `READ`, `WRITE`), `PROXY.EXECUTE`, `PROXY.LOGIN`, `SEARCH.*`; `roles.credentials` does not exist; `salted_hash` empty string for password-less roles | ACCEPTED (A15.07's invented strings withdrawn) | **Concrete WP7 requirement**: our `CassandraAuthorizer` calls `Permission.valueOf` on every stored name (`CassandraAuthorizer.java:258,290`) and `Resources.fromName` throws on unknown prefixes; a DSE role holding `UPDATE`/`TRUNCATE`/`BACKUP`/`PROXY.*`/`SEARCH.*` on `data/ks` would make **every** authorization for that role fail on CC5. Also `UNMASK` exists here but not in DSE (irrelevant). |
| Q21.04 `hidden_columns` only for materialized views (same columns as `columns`); `vertices`/`edges` empty without Graph; all read at schema load | ACCEPTED | Digest stretch goal must include `hidden_columns` rows when MVs exist. |

## A24 — lab binaries follow-up (received 2026-09-24)

| Item | Verdict | Notes |
|---|---|---|
| Q24.01 DDAC tarball (`:dse-db:distTar`) contains `DseState`, `ClusterVersionBarrier`, NodeSync, `NodesSystemViews`, publishes the same `DSE_GOSSIP_STATE`/`NET_VERSION 1536`/`RELEASE_VERSION 4.0.0.6925`, same `DSE_697` handshake; lacks `dse.yaml` loading, `DseSimpleSnitch`, `bin/dse`, Search/Graph/Analytics | ACCEPTED (cites `bdp/dse-db/build.gradle`, `bin/cassandra`) | A DDAC build is a valid stand-in for M1/M2 (handshake, gossip, reads/writes, schema, `nodes/` files). Full DSE is still needed for `dse.yaml` translation, `DseSimpleSnitch` DC naming, TDE key providers in `dse-core`, and the runbook rehearsal. Whether a DDAC build may be produced for our lab is a licensing question for the user, not for this review. |
| Q24.02 released tarball URL pattern (`downloads.datastax.com/enterprise/dse-6.9.25.tar.gz`, account required); collector cannot provide binaries | ACCEPTED | Lab binaries are the user's responsibility (M0 prerequisite). |
| Q24.03 `MessageSerializerTest` at `OSS_3014`: header round trips for gossip verbs, forwards, tracing, failure responses, partial data; `SINGLE_READ` request/response round trip with a digest equality check; repair skipped | ACCEPTED | Round-trip only; it does not validate against Apache bytes. Our lab captures remain the reference. |

## A12/A14 rewrite (received 2026-09-24, commit `a3a3529272`) — NOT ACCEPTED

Bob re-ran Q12 and Q14 after a restart and overwrote the reviewed answers. The rewrite is worse than
the originals and contradicts facts settled by A19 and by our code:

* Q12.01: first-message hex given as `CA 55 2D FA 06 FF 00 00` (0xFF in bits 16–23), contradicting
  its own bit table (0xFF in bits 8–15) and HCD 1.2's decoder (requested version byte = 255). The
  original `CA 55 2D FA 06 00 FF 00` is consistent with both.
* Q12.03: claims a 4.0-style Initiate "breaks DSE's inbound handshake" and that DSE answers 12; A19
  (read from `handleStart`) established that DSE answers its own version (1536) to version byte 110.
* Q14.01: the "correction" paragraph now lists 17 = `NATIVE_TRANSPORT_PORT`, 19 = `STORAGE_PORT`,
  contradicting the table above it and HCD-241's translation (15 native port, 17 storage port).
* Q14.09: recommends publishing `NET_VERSION = 1536`, i.e. impersonating DSE 6.9.7, which would make
  DSE open connections in its own dialect towards us. Rejected; decision stays `12`.

Action: the reviewed originals (commit `b0201df052`) are restored as `A12-…` and `A14-…`; the
rewrites are kept as `A12-v2-rewrite-unreviewed.md` and `A14-v2-rewrite-unreviewed.md` and are not
used. Rule added to `AGENTS.md`: a reviewed answer file is never overwritten; corrections go into a
new file (`A<nn>-v2-…`) that states what changed and why.

## A20, A22-v2, A23-v2, A25 (received 2026-09-24, commit `6215b32289`)

**Rule breach.** A25 and A22-v2 pasted Java snippets from the DSE tree. They were removed by the
reviewer before the files were committed here (replaced by one-line descriptions); the rule in
`collect/README.md` and `AGENTS.md` stands: no code, not even as illustration.

### A20 — row, cell, partition wire format at `OSS_30`

| Item | Verdict | Notes |
|---|---|---|
| Partition layout (table id, header flags 0x01…0x10, key, `SerializationHeader` with `EncodingStats` deltas and column subsets, partition deletion, static row, row estimate, interleaved unfiltereds, `END_OF_PARTITION`) | ACCEPTED, identical to Apache 3.0 and to `origin/hcd-1.2.3`'s pre-4.0 serializers | "Apache 3.0 does not write the table id in the partition payload" is wrong (Apache 3.0 writes the cf id first as well); the bytes are the same either way. |
| Column subset encoding (0 = all, bitmap under 64 columns, delta list otherwise) | ACCEPTED | |
| Row flags, extended flags, cell flags, marker kinds and ordinals, delta rules, sentinels, counter context | ACCEPTED, identical to Apache 3.0; no DSE-only flags; no unsigned deletion times at `OSS_30` | Closes WP4's remaining doubt on the write path: our v11 serializers ported from HCD 1.2 are the reference; golden captures confirm at M0. |
| Tests: round trip only | as expected | |

### A22-v2 — sstable capabilities, now read from the DSE tree

| Item | Verdict | Notes |
|---|---|---|
| Q22.01 no `hasImplicitlyFrozenTuples` in DSE; DSE headers always write tuples without a frozen wrapper (3.x behaviour) | ACCEPTED | Equivalent to our "implicitly frozen" rule for versions below `cc`. A `cc` header written by us with an explicit `FrozenType(TupleType…)` wrapper is still parseable by DSE; a `bb` header written by us uses the implicit form (our `BtiFormat` says `bb` is implicit). |
| Q22.02 field order #1–#27 for DSE's serializer | ACCEPTED (same as A16 #1–#28) | The capability table contradicts its own rule text and A06.02: `supportsZeroCopy`, `hasIncrementalNodeSyncMetadata`, `hasMaxColumnValueLengths` are given as "Yes" for `ca/cb/cc` while the quoted rule is "`>= b` and `< c`" (i.e. No). The rule text, A06.02 and our writer agree: absent for `c*`. |
| Q22.03 **DSE reads every trie partition/row index with the constant `PartitionIndex.BYTE_COMPARABLE_VERSION = DSE6`**, for `ca/cb/cc` too; `DSE68` is the converged encoding (no trailing escape byte for values ending in an escaped zero, empty value = single 0x00) and is used only for trie memtables | **IMPORTANT, ACCEPTED** | Our `cc` writer encodes partition keys with `OSS41` (which is the `DSE68` behaviour: our `ByteSource` adds the extra escape only for `LEGACY`). A `cc` file written by CC5 would be looked up by DSE with the wrong encoding for keys ending in 0x00 or with empty components: silent misses on rollback. **Decision: in `DSE_6` mode CC5 writes trie `bb`, DSE's native version.** Our `BtiFormat` accepts `cassandra.trie_index_format_version=bb`; `bb` selects `LEGACY` (= DSE6), implicit frozen tuples, and our `StatsMetadata` writer already emits the DSE-only fields for `bb` (zero-copy absent byte, NodeSync `Long.MAX_VALUE`, empty max-column-lengths map), matching field order #1–#27. Plan §6.14. |
| Q22.04 "no SAI classes under `bdp/dse-db`" | CONTRADICTS A06.09/A16/A22 v1, which cited `bdp/dse-db/src/java/org/apache/cassandra/index/sai/disk/format/Version.java` with line numbers | One of them is fabricated. → `Q26.01` (a directory listing settles it). SAI alias item unchanged. |
| Q22.05 sub-structure encodings | CONTRADICTS A16 and Apache 3.x (histogram counts as vints, `CommitLogPosition` as long+long) | Not trusted either way; the `bb` decision plus the M0 lab test (DSE opens a CC5-written file) make it moot. |

### A23-v2 — Q23.06

| Item | Verdict |
|---|---|
| `gossip/GossipState.java` does not exist in DSE; peers' `release_version` comes from ordinal 5, `dse_version` from the `DSE_GOSSIP_STATE` JSON; A23.01 was wrong, A14.01 right | ACCEPTED |

### A25 — `system.local`/`system.peers`

| Item | Verdict | Notes |
|---|---|---|
| Virtual views (`system_views.local_node`, `peer_nodes`) remapped onto `system.local`/`system.peers`, backed by the `nodes/` files; CQL writes rejected; no `peers_v2`; pre-6.0 sstables migrated once by `LegacySystemKeyspaceToNodes` and then ignored; A21.02 wrong, A17 right | ACCEPTED (matches HCD 1.2's design) | WP7 importer and WP9 rollback design confirmed: `nodes/` is the only identity store DSE reads. The note "`metadata_directory` default `$DSE_HOME/data/metadata`" contradicts A23.05 (no default); the automation carries the configured value either way. |

## A26 — SAI tree check (received 2026-09-24)

| Item | Verdict |
|---|---|
| `bdp/dse-db/src/java/org/apache/cassandra/index/sai/` exists, including `disk/format/Version.java` with `AA` (6.8, `SAI_<component>.db`), `BA` (never shipped), `CA` (6.9, `SAI+ca+<index>+<component>.db`); A22-v2's Q22.04 was wrong | ACCEPTED; closes the SAI naming question (A06.09 stands). |

With A26 the collection is complete for the current plan. Remaining unknowns are lab-only (golden
captures, the `bb` rollback gate, read digest equality).

## A27 — build and run artefacts (received 2026-09-24, commit `a55ea2bd52`)

The first answer backed by a running DSE. The artefacts are real and several were verified against
our own code by execution (§6.16 of the plan). Missing pieces go to `Q28`.

| Item | Verdict | Notes |
|---|---|---|
| Q27.01 build: full DSE distribution, JDK 11, SHA-256 given, layout | ACCEPTED | `resources/cassandra/conf`, `resources/dse/conf`, `bin/dse`, `resources/cassandra/tools/bin` confirmed by the paths in the outputs. |
| Q27.02 minimal `cassandra.yaml` (`metadata_directory`, `endpoint_snitch: DseSimpleSnitch`, `commitlog_sync`, `partitioner` mandatory; `start_rpc` rejected; `rpc_address` deprecated for `native_transport_address`) | ACCEPTED, useful for WP11 | Stock DSE yaml keys must be filtered when we generate the CC5 yaml, and the reverse on rollback. `startup.log` is cited but was not committed. |
| Q27.03 `nodetool gossipinfo`: `RELEASE_VERSION 4.0.0.6926`, `NET_VERSION 1536`, `SCHEMA_COMPATIBILITY_VERSION 2`, `DSE_GOSSIP_STATE` JSON with `dse_version`, `workload(s)`, `server_id`, `health`, `active`, `graph`, `cluster_name`, `partitioner_name`; `NATIVE_TRANSPORT_PORT_SSL` equals the plain port when TLS is off | ACCEPTED | Confirms A01.06/A12 (`NET_VERSION` 1536 = relative version 6), A05.04 (schema compatibility value `2`), A14/A23 (state names and JSON keys). `gossipinfo` prints names, not ordinals, so the ordinal table stays on A14. `system.local.native_protocol_version` = `66` (`DSE_V2`), `cql_version 3.4.5`, `release_version 4.0.0.6926`. |
| Q27.04 `nodes/local` 29 keys, `nodes/peers` empty | ACCEPTED, with a finding | Same 29 keys as the lab's 6.8.65 file (`captures/dse-6.8.65-lab/`). The empty peers file is a **msgpack empty map** (`80`), whereas a 6.8.65 peers file with two peers is an **array** (`92 de 00 14 …`). Our reader aborts on the `80` file (plan §6.16). Whether 6.9 writes a map keyed by address when peers exist is unknown → `Q28.01`. |
| Q27.05 schema dump | PARTIAL | The requested test table (int partition key, text clustering, frozen and non-frozen UDT, tuple, list, map, static column, counter table, SAI) was replaced by a four-column `uuid` table, so `Rows.db` is empty and no UDT/tuple/collection/counter rows appear in `system_schema.columns`/`types`. The `system_schema` dump itself (tables `edges`, `vertices`, `hidden_columns` are DSE-only, `nodesync` table option, `additional_write_policy`) is useful for WP6. Redo in `Q28.02`. |
| Q27.05 "SAI not available: `USING 'sai'` fails" | REJECTED | `'sai'` is not a DSE class name; A16.06/A26 give `org.apache.cassandra.index.sai.StorageAttachedIndex` (short form `StorageAttachedIndex`). Retry in `Q28.02`. |
| Q27.06 sstable components and hex dumps; commit log `CommitLog-680-<id>.log`, header `version 680, id, "{}" parameters, CRC` | ACCEPTED | `Statistics.db` header has the count-then-CRC layout our `bb` reader expects (the lab already showed CC5 reads and writes `bb` compatibly). `commitlog-sample.log` is cited but was not committed; `Rows.db` hex is missing because the table has no clustering. |
| Q27.07 two nodes | UNANSWERED (was optional) | Now needed for the peers file → `Q28.01`. |
| Q27.08 `reproduce.sh` | REJECTED as is | Step 5 copies the stock `resources/cassandra/conf/*` over the minimal `cassandra.yaml` written in step 4 (order bug); step 11 is a placeholder; the tarball path is relative to the captures directory. Fix in `Q28.04`. |

## A28 — two-node peers, test schema, `truncated_at` (received 2026-09-24, commit `fcabfaa1b4`)

| Item | Verdict | Notes |
|---|---|---|
| Q28.01 non-empty 6.9.26 `nodes/peers` is a msgpack **array** of 20-key maps (`91 de 00 14 …`), same keys and order as 6.8.65; the `80` file of A27 is the empty case only | ACCEPTED, verified by execution | Our reader read the two-node file: peer `127.0.0.2` + configured storage port, host id, DC, rack, release, 8 tokens correct; native address null; `preferred_ip` is **nil** (`c0`), not "binary IP, 4 bytes" as the key list says. Other description slips, bytes are right: `tokens` are `bin8` per token (not varints), `host_id`/`schema_version` are arrays of two longs (not 16-byte binaries). |
| Q28.02 schema created as requested; SAI created with `USING 'StorageAttachedIndex'` on the first try; schema stores `class_name: StorageAttachedIndex` (short name) | ACCEPTED | Reverses A27's "SAI not available". `system_schema.tables` for the counter table carries flags `compound, counter`; the `nodesync` and `additional_write_policy` options are DSE-only and must be dropped or mapped by WP6. main-5.0 knows the SAI `ca` on-disk version (`Version.CA`, V3 format). |
| Q28.02 sstable components | REJECTED as committed | `test-sstable/` still holds the A27 `uuid` table files (`Data.db` 403 bytes, `Statistics.db` 4801) next to the new SAI `ca` files of table `t`; the `t` data components (`Data.db` 15977, `Statistics.db` 5953, …) were not committed. `Rows.db` 0 bytes is expected: DSE's trie format writes a row index only for partitions above `column_index_size`. Redo in `Q29.01`. |
| Q28.03 `truncated_at`: string UUID key → `[timestamp ms, segment id, position]`; DSE rewrites `local` in place, no `.old`/`.txn` | ACCEPTED, verified by execution | Our reader decoded the record (segment `1790256233261`, position `253237`, truncated at `1790262194516`, which is milliseconds, not microseconds as written). The `.old`/`.txn` recovery branch of the reader is harmless for DSE files. |
| Q28.04 `startup.log`, `commitlog-sample.log` | STILL MISSING | Both names match the repository's `.gitignore` rule `*.log`, so `git add` skipped them silently. Rename to `.txt` (`Q29.02`). Commit log header bytes as quoted: version `0x2a8` = 680, id, `"{}"`, CRC, consistent with A27. |
| Q28.04 `reproduce.sh` | ACCEPTED | Stock configuration copied before the minimal yaml, real inserts, artefacts directory and tarball as arguments. It hard-codes a `pyenv` Python path for `cqlsh`; acceptable for a lab script. |

## A29 — sstable components and logs (received 2026-09-24, commit `9d1454ea20`)

| Item | Verdict | Notes |
|---|---|---|
| Q29.01 `test-sstable-t/` with the 18 components of one flush (`TOC.txt` lists all of them, sizes match A28) | ACCEPTED, used | This sstable was imported into the lab's CC5 cluster the same day, hot and cold (plan §6.17). |
| Q29.02 `startup.txt` (124 lines), `commitlog-sample.txt` | ACCEPTED | |

The artefact collection is complete. Further questions to the collector will be code-driven (during the work packages), not part of the questionnaire rounds.

## A30 — the lab on the collector's machine (received 2026-09-24/25, commits `1f8e7050de`, `d5ecedf3de`)

| Item | Verdict | Notes |
|---|---|---|
| First attempt: Vagrant on the libvirt session daemon, private network missing | ACCEPTED, fixed in the lab | Diagnosis correct; the lab now forces `qemu:///system`, creates the system pool and ships `check-host.sh` (all `ok` on the second attempt). |
| Q30.01 phase L0 with 6.9.26: three nodes `UN`, one schema version, `dataset.yml` and `verify.yml` green, `GossipingPropertyFileSnitch`, `dc1`/`rack1-3` | ACCEPTED | First run of the lab against a 6.9 build. |
| Q30.02 CC5 tarball from the branch (`build/dse-db-5.0.7.0-SNAPSHOT-bin.tar.gz`, JDK 17), one CC5 node `UN` | ACCEPTED | The runbook now names both tarball spellings. |
| Q30.03 rollback-format gate: **DSE 6.9.26 reads the CC5-written `bb` sstable** (201 rows, tricky rows identical, 202 partitions dumped) | ACCEPTED, important | Closes the rollback direction for 6.9 (until now only 6.8 had confirmed it). |
| Q30.03 `dse-write-t-sstable.yml` + cold read check: CC5 reads the 6.9.26 sstable and its `ca` SAI index in place (197 rows, `val50` → `(25, ck2)`, tombstones and static row correct, `ca` files untouched) | ACCEPTED | Same result as on the project owner's lab, on a second host and with the collector's own build. |
| Q30.04 captures `l1-6926` (5–7 MB per node, kept on the machine) | ACCEPTED, but incomplete for our purpose | The capture started on a running cluster, so the internode **handshake** (what WP2 needs) is not in it. `Q31` asks for a capture around a node restart, trimmed to a committable size. |

## A31 — 6.9.26 internode handshake capture (received 2026-09-25, commit `9b4c5d017e`)

| Item | Verdict | Notes |
|---|---|---|
| Q31.01/02 three trimmed captures (0.7–0.8 MB each, 6/6/16 handshakes) | ACCEPTED | Reproduced the counts from the files. |
| Q31.03 bytes: msg1 `CA 55 2D FA 06 00 FF 00`; msg2 `00 00 06 00`; msg3 `00 00 06 00` + `04 C0 A8 39 0B` (address, 1-byte length + IPv4) + parameters block starting `02 00 0E "BASE_TIMESTAMP" 10 00 00 01 A0 D8 1D 0E 86` | ACCEPTED, matches A12 exactly | First real bytes of a DSE 6.9 handshake: msg1 flags for relative version 6, msg2 = 1536 as a 4-byte int, msg3 repeats the version and carries the sender address without port, then the DSE-only parameters block (present only between DSE peers; at version 11 msg3 has no block, A12/A19). The block's layout is not needed by WP2, which only ever receives msg3 at 11; the leading `02` and the `10` before the 8-byte `BASE_TIMESTAMP` value are left undecoded on purpose. The first frame after msg3 is DSE's own framing (gossip SYN with cluster name and partitioner), also irrelevant at 11. |

With A31 the artefact collection is complete. The lab pointer for this capture: `9f8cebb`.
