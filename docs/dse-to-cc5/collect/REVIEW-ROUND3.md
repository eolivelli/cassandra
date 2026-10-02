# Review of A32, A33 and A34 (received 2026-09-28)

Same method and verdict scale as `REVIEW-ROUND1.md` and `REVIEW-ROUND2.md`.

## A34 — M1 on DSE 6.9.26

**Verdict: M1 reached on DSE 6.9.26**, with one caveat on the soak (below). Build `39e06bfe6b` (before the SAI pin
enforcement; the lab playbook pinned `ca`).

| Item | Verdict | Notes |
|---|---|---|
| Q34.01–03 sources, cluster, prepare | CONFIRMED | 3 nodes UN, one schema version, NodeSync off, `internode_compression: all`. |
| Q34.04 upgrade, pin `ca` | CONFIRMED | |
| Q34.05 data through both products | CONFIRMED | Two schema versions as designed, counts right at ALL through DSE and through the upgraded node. |
| Q34.06 view checks | CONFIRMED | 12 PASS, 0 failures: the `.v` translation works against DSE 6.9.26 too. |
| Q34.06b SAI files | CONFIRMED | The upgraded node wrote `SAI+ca+` files only. |
| Q34.07 restart and logs | CONFIRMED, NEW FACT | `handshake_errors=0` on the DSE nodes, peers at 11. **DSE 6.9.26 completes its flagged handshake on the same socket**: the upgraded node identified both peers by `DSE-flagged first handshake message`, which DSE 6.8.65 never did (it closes that socket and reconnects at 11). No `Seed gossip version is 11` warning on 6.9.26. |
| Q34.08 soak, 145 min | CONFIRMED WITH A CAVEAT | The Q32 playbook ran during the soak (09:21 and 10:01) against node 3 while it ran HCD 2.0: it drained HCD 2.0 through `nodetool` and tried to start DSE on the same host (refused: `Unsupported commit log version 7`). Node 3's log shows HCD 2.0 restarts at 09:54 and 10:16 and ERRORs (`COMMIT-LOG-ALLOCATOR` exception ×6, `JVM state determined to be unstable` ×5, `Exception encountered during startup` ×5): a test-procedure accident, not a product fault, but the clean part of the soak is 10:16–11:42 (86 min) at most. Q35.01 asks for the details and a clean re-run. The `types_all` count of 301 is the Q34.06b test row (our procedure did not delete it). |
| Q34.09 rollback | CONFIRMED | DSE started, one schema version, no ERROR after the start, **no SAI rebuild; DSE 6.9.26 read the `ca` files the upgraded node wrote**. |
| Q34.10 NodeSync off for good | IMPORTANT, ACCEPTED | `nodesync: enabled: false` in `cassandra.yaml` keeps the service off across restarts; `nodetool nodesyncservice disable` is in memory only. Runbook step updated (both: the yaml key for restarts, `nodetool` to avoid a restart). |
| Requests refused (upgrade) | NEW FACT | 7103 DSE schema pulls answered empty in about 4 hours (6.8.65: 151 in six hours): DSE 6.9.26 retries its pull much more often. Harmless (no merge, no error) but worth a runbook line and a look at the log volume (Q35.02). |

## A33 — mixed-phase behaviour

| Item | Verdict | Notes |
|---|---|---|
| Q33.01 `RESTRICT`/`AUTHORIZE FOR` only in `role_permissions` (`restricted`, `grantables`); a restriction on any role or parent resource wins | CONFIRMED (matches stage 9's check) | Nothing to change. |
| Q33.02 RLAC: `dse.yaml` `authorization_options.allow_row_level_security`; the only table extension key is `DSE_RLACA` (value = the tenant column name); search/graph write no extension keys; `rows/<target>/data/<ks>/<table>` resources | IMPORTANT, ACCEPTED | Decision 3d: the extensions check now refuses on `DSE_RLACA` and stops warning on other keys (stage 9 follow-up). The preflight tool also reads `allow_row_level_security`. |
| Q33.03.1 DSE acks a HINT it accepts (`AckedRequest`, empty payload), no ack when it drops one | **CONTRADICTS A03** ("HINT one-way", basis of stage 7's `HintsSentWithoutAcknowledgement`) | Must be resolved for the OSS dialect specifically (Q35.03) and checked in the lab before stage 7 changes; the mandatory repair after the flag drop covers the risk meanwhile. |
| Q33.03.2 DSE's dispatcher waits for an ack per hint | PLAUSIBLE | Moot during the mixed phase given .3. |
| Q33.03.3 DSE dispatches hints only to peers with the same schema version | CONFIRMED (matches the lab: DSE holds back hints for upgraded nodes) | Runbook: hints to upgraded nodes accumulate on DSE nodes; the repair after the flag drop is mandatory (already there). |
| Q33.04 responses routed by id only; unknown id dropped silently; ECHO/TRUNCATE/SCHEMA responses use verb 23 | ACCEPTED | Routing by id means our response verb id choice cannot break DSE. |
| Q33.05.1–3, .5 digest `OSS_30`, GROUP BY ordinals, `ColumnFilter` 0x03, paging state | CONFIRMED (match stage 7 and A13) | |
| Q33.05.4 DSE accepts map-entry range predicates (`MapSliceRestriction`) | NEW FACT, MEDIUM | Our read guard refuses them towards DSE replicas. Kept (safe) until the row-filter serialization at 11 is checked; listed as a mixed-phase limitation. |
| Q33.06 DSE 6.9 reads `ca`, `ba`, `aa`; 6.8 only `aa` | CONFIRMED (and by A34 Q34.09 and our 6.8.65 lab run) | Matches decision 3h. |

## A32 — 6.9.26 commit log and hints fixtures

| Item | Verdict | Notes |
|---|---|---|
| Q32.01–02 `CommitLog-680-1790581074756.log.gz`, a `-v1.hints` file, table id `bd1016f0-bb1d-11f1-afdb-fb0517c9d423`, UDT `addr` | ACCEPTED | Stage 0/10 follow-up: add them to `DseFixturesTest` and the replay tests (the two tests skipped until now). The hints file grew between two runs (55 037 → 109 526 bytes): the tests must not assume a row count; the table id and UDT are enough. |
| Play 3 failure: DSE refuses to start on a node holding HCD 2.0 commit log segments (`Unsupported commit log version 7`) | NEW FACT, IMPORTANT FOR THE RUNBOOK | Confirms that the rollback must remove `CommitLog-7-*` (stage 10 does) and that **DSE must never be started on an upgraded node**: the runbook disables DSE after the upgrade and adds a systemd drop-in with `RefuseManualStart=yes` (a mask fails
when the unit file lives in `/etc/systemd/system`), removed only by the rollback; lab `5791e16`, tested both ways. |

## A35 — follow-up (received 2026-09-28)

| Item | Verdict | Notes |
|---|---|---|
| Q35.01 part 1: the six DSE start attempts (09:21 ×3, 10:01 ×3) failed on `Unsupported commit log version 7`; HCD 2.0 was drained by the fixture playbook and restarted by hand at 09:54 and 10:16 | CONFIRMED, closes the soak caveat | The ERRORs in node 3's log were DSE's, not HCD 2.0's. Guarded now by the systemd drop-in (runbook §3). |
| Q35.01 part 2: clean soak 12:57–14:58 (121 min), build `2d6a26e3f4`, no other playbook | **CONFIRMED: M1 on DSE 6.9.26 fully reached** | No ERROR on any node, `handshake_errors=0`, counts right at ALL (the 301st `types_all` row is the Q34.06b test row), compatstatus `SAI version pinned: ca, derived from DSE 6.9`. New: DSE 6.9.26 also completes a plain first message at 12 on the same socket (identified as `pre-4.0 first handshake message requesting version 12`); 6.8.65 abandons it. |
| Q35.02 DSE 6.9 schedules a schema pull per gossip event for a peer with another schema version (`PullRequestScheduler`, no de-duplication, 60 s delay, `-Dcassandra.migration_delay_in_ms`), DEBUG only; 6.8 kept one pending pull per peer | ACCEPTED | Harmless per pull (answered empty), but the volume grows with (DSE nodes × upgraded nodes): runbook line; stage 11 measures it on the lab and the preflight/runbook sizing notes it. Publishing DSE's schema version from upgraded nodes would stop the pulls but also open DSE's hint delivery and schema agreement to us: not pursued without a separate decision. |
| Q35.03 HINT is an `AckedRequest` in DSE at every dialect: DSE answers a HINT from an OSS peer with `REQUEST_RESPONSE` (verb 4, empty payload) and waits for an ack when it sends one | **ACCEPTED, A03 WRONG** | Stage 7 follow-up: hints this software sends to a DSE node must wait for DSE's acknowledgement (a hint DSE drops is not acknowledged and must stay in the hints file), instead of counting as delivered when sent; check first whether the schema-version gate lets them flow at all, then verify in the lab. |

## A36 — on-disk detection for the preflight tool (received 2026-09-28)

**Verdict: ACCEPTED as the detection spec of stage 12b**, with one contradiction to settle.

| Item | Verdict | Notes |
|---|---|---|
| Q36.01 workloads in `nodes/local` (`workloads` set, `graph`, legacy `workload`) and per peer in `nodes/peers`; startup flags leave no other file trace | ACCEPTED | One node's `nodes/peers` gives every node's workload: the aggregate can cross-check. |
| Q36.02 Search: `system_schema.indexes` custom index `com.datastax.bdp.search.solr.Cql3SolrSecondaryIndex` (every node), `solr_admin` keyspace, `solr.data/` directories (Search nodes only) | ACCEPTED | |
| Q36.03 Graph: non-null `system_schema.keyspaces.graph_engine` (`Core`, `Classic`); no graph system keyspace | ACCEPTED | |
| Q36.04 Analytics/DSEFS keyspaces `dse_analytics`, `HiveMetaStore`, `dsefs` (or `dsefs_options.keyspace_name`), `cfs`, `cfs_archive`; `dse.yaml` `dsefs_options`, `spark_*` | ACCEPTED, WITH A NUANCE | `dse_analytics` can exist without real use: the tool blocks on non-empty data in these keyspaces and warns on empty ones (they must be dropped before the upgrade, the runbook says how). |
| Q36.05 Advanced Replication: `dse_advrep` keyspace, rows in its `advrep_*_config` tables, `advanced_replication_options.enabled`; tiered storage: `compaction['class'] = org.apache.cassandra.db.compaction.TieredCompactionStrategy`, `tiered_storage_options` | ACCEPTED | Generalised in the tool: any compaction, compression or index class in `system_schema` that HCD 2.0 cannot load blocks. |
| Q36.06 `cassandra.yaml` `authenticator`/`authorizer`/`role_manager` with `com.datastax.bdp.*`; `dse.yaml` schemes `ldap`/`kerberos`, `role_management_options.mode: ldap`, `allow_row_level_security` | ACCEPTED | `DseAuthenticator` with only the internal scheme maps to `PasswordAuthenticator` (a configuration change, not a blocker). |
| Q36.06 proxy grants stored "as a bit mask" in `role_permissions.permissions` | **CONTRADICTS A21** (DSE stores permission names as text, e.g. `PROXY.LOGIN`, which stage 4 already parses) | Our stage 4 code and the lab rows are text; to confirm in the next round. The tool reads the names. |
| Q36.07 JavaScript UDFs: `system_schema.functions.language = 'JavaScript'`; continuous paging leaves no trace on disk; `insights_options`; no other `com.datastax.bdp.*` class in `system_schema` | ACCEPTED | Compare `language` case-insensitively; continuous paging stays a runbook item (driver settings), not a tool check. |
| Q36.08 release in `nodes/local` (`dse_version`, `release_version`) and `<dse home>/ds_version.txt`; identity from `cassandra.yaml` `cluster_name` + `cassandra-rackdc.properties`, or `nodes/local` | ACCEPTED | |

**A36 erratum (2026-09-28):** `solr_admin` exists on every DSE node whatever its workload (6.9.26 schema of A27, lab
6.8.65 Cassandra-only cluster); its presence says nothing about Search. `dse_leases` also exists without Analytics
(lab 6.8.65).

**A32 erratum (2026-09-28, from the fixture tests):** the 6.9.26 hints file holds the hints of both playbook runs:
node 3 was already running this software during the runs and DSE kept the first run's hints for it (it sends hints
only to peers with its own schema version, A33 Q33.03); they were not re-delivered. The segment holds the fixture
writes of both runs (2 × 203 mutations) and six batchlog updates.

## A37 — grant storage (lab, received 2026-10-03)

| Item | Verdict | Notes |
|---|---|---|
| `permissions` is `set<text>` of names (`MODIFY`, `PROXY.LOGIN`, `PROXY.EXECUTE`); A36's "bit mask" wrong, A21 right | CONFIRMED | Matches stage 4. |
| DSE 6.9.26 stores `GRANT MODIFY` as `MODIFY` (with a deprecation warning: "replaced with the UPDATE, TRUNCATE permissions"), on table, keyspace and all keyspaces; REVOKE deletes the row when the set empties | NEW FACT | 6.8.65 stored `UPDATE`+`TRUNCATE` (lab M1). Stage 4 already reads `MODIFY` as is and maps the pair; nothing to change. |

## A38 — verbs refused to an OSS peer, SAI, gossip churn (received 2026-10-03)

| Item | Verdict | Notes |
|---|---|---|
| Q38.01 only `READS.MULTI_RANGE_READ` and `READS.NODESYNC` have no OSS mapping; DSE logs ERROR, closes and reconnects (100 ms backoff), backlog retried | ACCEPTED | Matches the lab. |
| Q38.02 SAI uses `MULTI_RANGE_READ` only while `ENDPOINT_GROUPING` is supported, i.e. every live endpoint gossips a DSE version (`DSE_GOSSIP_STATE`); otherwise plain `RANGE_READ`; override `-Ddse.disable_endpoint_group_range_reads=true` | **IMPORTANT** | Our node gossips no DSE version, yet the lab DSE used `MULTI_RANGE_READ`: DSE believes node 3 is DSE. Stage 8 investigation (with the topology churn). Fallback: the JVM property on DSE nodes (runbook). |
| Q38.03 `handleStateNormal` runs on every `onChange(STATUS)`, no deduplication; the repeating trigger is UNANSWERED (candidates: ordinal 17 mismatch, relayed DSE state) | PARTLY ANSWERED | Stage 8 investigation in progress. |

