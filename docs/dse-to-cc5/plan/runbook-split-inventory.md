# Runbook split: the step inventory (draft of Appendix R)

**Draft for stage 14b (`plan/stages.md`, decision 3cj), made with R-a to R-d in the runbook and before R-e lands.** At
the split this table becomes Appendix R of `RUNBOOK-REFERENCE.md`, "Where each step went"; its line ranges are then
dropped, and the rows that R-e changes are brought up to date. It is a proposal: the "Target" column applies the rules
of the short runbook in stage 14b's plan, and a row that ends with "?" is one to decide at the split. Its links to
`RUNBOOK.md#...` resolve only once the table is in `RUNBOOK-REFERENCE.md`, next to `RUNBOOK.md`.

Line ranges refer to `RUNBOOK.md` on branch `dse-to-cc5` at the commit "A59: review fixes 2" (2,357 lines). Two
adjacent rows share a line when a paragraph changes from steps to evidence, or back, in the middle of it. One row per
numbered item, step or check, and per bold-titled paragraph that tells the operator to do something; also one row per
section heading, and per paragraph of rationale or lab evidence, so that every part of today's text has a destination
(hence more rows than the plan's "about 170").

Columns:
- **Anchor**: the id of the explicit HTML anchor (`<a id="..."></a>`) the row's text gets in both files, from the plan's
  anchor scheme. Several rows share the anchor of the item, step or paragraph they belong to.
- **Lines**: the lines of today's `RUNBOOK.md`.
- **Step**: what the text says, in a few words.
- **Target**: the anchor of the short `RUNBOOK.md` that holds the step, or "reference only: <reason>", the reason being
  lab evidence, rationale, applies only to builds older than the requirement, or an edge case kept here (with the short
  runbook's pointer).

Anchors this draft adds to the plan's scheme, for the owner's approval: `use` (How to use this runbook), `s1-item1b`
(the code cites "section 1, item 1b" ten times), `s3b-step6b`, `s3b-hints` (Hints to DSE nodes, which section 6 cites),
`s4-hints` and `s4-paxos` (the two bold paragraphs that open section 4's steps 0 to 4 and 5 to 6), `s4-logs` (What to
expect in the logs at DSE's start, which section 6 cites), `s6-paxos`, `s6-variant`, `s6-batch` and `s6-tls-dn` (the
four remedies of section 6), and `a` (appendix A's preamble, which `SECURITY.md` cites as "runbook appendix A").

`tools/check-runbook-split.sh --pre-split` checks this table: every anchor of the scheme has a row, and every row's
anchor and target is a known anchor or a reason.

### Header

| Anchor | Lines | Step | Target |
|---|---|---|---|
| `header` | 1 | The title | [header](RUNBOOK.md#header) |
| `history` | 5 | Version row: the dated list of revisions | reference only: header history (the short header has a status block instead) |
| `history` | 6 | Status row: the approvals, by decision | reference only: header history (no decision ids in the short runbook; its status block says version 2.0) |
| `header` | 7 | From: DSE 6.8 or 6.9 at the latest patch release, DSE core, one release | [header](RUNBOOK.md#header) |
| `header` | 8 | To: HCD 2.0 with `internode_compatibility_mode: DSE_6` | [header](RUNBOOK.md#header) |
| `header` | 9 | Build required: the build, and its dated changes and lab runs | [header](RUNBOOK.md#header); the dated changes and the lab runs stay here |
| `header` | 10 | Scope: one or more data centers, the racks tested, no TDE or KMIP | [header](RUNBOOK.md#header); the rack layouts tested stay here |
| `validated` | 11 | Validated: the milestones and lab rounds | [validated](RUNBOOK.md#validated) as a matrix; the run-by-run evidence stays here |
| `not-validated` | 12 | Not validated | [not-validated](RUNBOOK.md#not-validated) as about 15 one-line bullets linking to their steps |

### The procedure in brief

| Anchor | Lines | Step | Target |
|---|---|---|---|
| `brief` | 14 | Heading | [brief](RUNBOOK.md#brief) |
| `brief` | 16-27 | What it is: rolling, in place, the flag drop as the point of no return | [brief](RUNBOOK.md#brief) |
| `brief` | 29-41 | Phase 1: prepare the cluster on DSE | [brief](RUNBOOK.md#brief) |
| `brief` | 42-46 | Phase 2: the preflight on every DSE node, NodeSync off, the full repair | [brief](RUNBOOK.md#brief) |
| `brief` | 47-61 | Phase 3: one node at a time; the way back; a rollback | [brief](RUNBOOK.md#brief) |
| `brief` | 62-65 | Phase 4: the flag drop, F1 to F4, regular repairs after it | [brief](RUNBOOK.md#brief) |
| `brief` | 67-72 | The rules from the preflight until the flag drop | [brief](RUNBOOK.md#brief) |
| `brief` | 74-98 | Diagram: the whole procedure | [brief](RUNBOOK.md#brief) |
| `brief` | 100-118 | Diagram: one node | [brief](RUNBOOK.md#brief) ? |
| `brief` | 120-131 | Diagram: the cluster over time | reference only: rationale (the state table below says the same) ? |
| `brief` | 133-137 | Table: what each state of the cluster allows | [brief](RUNBOOK.md#brief) |

### How to use this runbook

| Anchor | Lines | Step | Target |
|---|---|---|---|
| `use` | 139 | Heading | [use](RUNBOOK.md#use) |
| `use` | 141-144 | Work by hand; stop and report on any deviation | [use](RUNBOOK.md#use) |
| `use` | 145-147 | What to read before planning | [use](RUNBOOK.md#use) |
| `use` | 148-151 | The order of the sections | [use](RUNBOOK.md#use) |
| `use` | 152-154 | Section, item, step and check numbers are stable; the tool cites them | [use](RUNBOOK.md#use) |
| `use` | 155-156 | Package install of DSE, tarball of HCD 2.0; HCD 2.0 logs in UTC | [use](RUNBOOK.md#use) |
| `use` | 157-158 | Facts carry their source (answer ids, milestones, decisions) | reference only: rationale (the short runbook carries no ids; its "Details" links lead here) |
| `use` | 160-163 | Words used: DSE node, upgraded node, mixed phase, upgrade owner | [use](RUNBOOK.md#use) |

### Security first

| Anchor | Lines | Step | Target |
|---|---|---|---|
| `security` | 165 | Heading | [security](RUNBOOK.md#security) |
| `security` | 167-170 | Why the access controls go first | [security](RUNBOOK.md#security) |
| `security` | 172-186 | Rule 1: refused, remove on DSE (`RESTRICT`, row-level access control, scheme permissions) | [security](RUNBOOK.md#security) |
| `security` | 187-192 | Rule 2: dropped, removing access | [security](RUNBOOK.md#security) |
| `security` | 193-195 | Rule 3: internal authentication only | [security](RUNBOOK.md#security) |
| `security` | 196-199 | Rule 4: no grant, restriction or role change during the upgrade | [security](RUNBOOK.md#security) |
| `security` | 200-201 | Rule 5: each node enforces its own rules | [security](RUNBOOK.md#security) |

### Stopping a node

| Anchor | Lines | Step | Target |
|---|---|---|---|
| `stop` | 203 | Heading | [stop](RUNBOOK.md#stop) |
| `stop` | 205-207 | When it applies; 1. `nodetool disablebinary` | [stop](RUNBOOK.md#stop) |
| `stop` | 208 | 2. Wait 15 s; `enablebinary` to give up | [stop](RUNBOOK.md#stop) |
| `stop` | 209 | 3. Drain, check `DRAINED`, stop the node | [stop](RUNBOOK.md#stop) |
| `stop` | 211-213 | More steps in 3b and 4; a whole-cluster stop | [stop](RUNBOOK.md#stop) |
| `stop` | 215-235 | Why, and what clients see | reference only: rationale and lab evidence (pointer: [stop](RUNBOOK.md#stop), [c](RUNBOOK.md#c)) |

### 0. Known limitations

| Anchor | Lines | Step | Target |
|---|---|---|---|
| `s0` | 237 | Heading | [s0](RUNBOOK.md#s0) |
| `s0` | 239-263 | Not for production; one or more data centers; the rules with several | [s0](RUNBOOK.md#s0); the list of lab runs stays here |
| `s0` | 265-266 | Only DSE core | [s0](RUNBOOK.md#s0) |
| `s0` | 268-274 | Only the latest patch release; check `dse -v` | [s0](RUNBOOK.md#s0) |
| `s0` | 276-286 | No TDE and no KMIP; the check for encrypted tables | [s0](RUNBOOK.md#s0) |
| `s0` | 288-308 | Internode TLS and compression: what ran where | reference only: lab evidence (pointer: [validated](RUNBOOK.md#validated)) |
| `s0` | 309-317 | DSE dials an upgraded node's `ssl_storage_port` | reference only: rationale (pointer: [s3b-step3](RUNBOOK.md#s3b-step3)) |
| `s0` | 318-325 | An upgraded node dials each DSE node on its release's port | reference only: rationale (pointer: [s3b-step3](RUNBOOK.md#s3b-step3)) |
| `s0` | 326-343 | The TLS configuration for both releases; the same ports on every node | [s0](RUNBOOK.md#s0) as one rule; the INTERNODE_TLS history stays here ? |
| `s0` | 344-364 | A rollback with TLS on DSE 6.9 without DSE's legacy TLS port | reference only: lab evidence (pointer: [s4-tls](RUNBOOK.md#s4-tls)) ? |
| `s0` | 366-371 | Internode compression between data centers | reference only: lab evidence |
| `s0` | 373-384 | Serial reads under contention fail with a write timeout | [s0](RUNBOOK.md#s0) |
| `s0` | 386-409 | A schema change through a DSE node: the signs and what to do | [s0](RUNBOOK.md#s0) |

### 1. Before the first node

| Anchor | Lines | Step | Target |
|---|---|---|---|
| `s1` | 411 | Heading | [s1](RUNBOOK.md#s1) |
| `s1-release` | 413-420 | Required DSE release; `dse -v` on every node | [s1-release](RUNBOOK.md#s1-release) |
| `s1-build` | 422-436 | Build requirement | [s1-build](RUNBOOK.md#s1-build) |
| `s1-build` | 437-468 | The fixes that earlier builds of this work lack | reference only: applies only to builds older than the requirement |
| `s1-build` | 470-486 | A quick check of a tarball; what older builds print | [s1-build](RUNBOOK.md#s1-build) for the quick check; what older builds print stays here ? |
| `s1-tls69` | 488-512 | Set `enable_legacy_ssl_storage_port: true` on DSE 6.9; the check by hand | [s1-tls69](RUNBOOK.md#s1-tls69) |
| `s1-tls69` | 513-528 | Why; nothing else changes | reference only: rationale and lab evidence (pointer: [s1-tls69](RUNBOOK.md#s1-tls69)) |
| `s1-order` | 530-531 | Order of work: the items are numbered as the tool cites them | [s1-order](RUNBOOK.md#s1-order) |
| `s1-order` | 532 | Order 0. The required release on every node | [s1-order](RUNBOOK.md#s1-order) |
| `s1-order` | 533-534 | Order 1. Appendix B, items 1, 1b and 2 | [s1-order](RUNBOOK.md#s1-order) |
| `s1-order` | 535 | Order 2. Appendix C (P8) | [s1-order](RUNBOOK.md#s1-order) |
| `s1-order-2b` | 536-542 | Order 2b. The `dse.yaml` and `cassandra.yaml` changes; restart every DSE node | [s1-order-2b](RUNBOOK.md#s1-order-2b) |
| `s1-order` | 543-545 | Order 3. Item 6, first part: the NodeSync flags off | [s1-order](RUNBOOK.md#s1-order) |
| `s1-order` | 546-547 | Order 3b. Item 7, with several data centers | [s1-order](RUNBOOK.md#s1-order) |
| `s1-order` | 548 | Order 4. Item 4: decide the SAI pin | [s1-order](RUNBOOK.md#s1-order) |
| `s1-order` | 549-552 | Order 4b. The order of the data centers; the seed lists | [s1-order](RUNBOOK.md#s1-order) |
| `s1-order` | 553 | Order 5. Item 0: the preflight, the aggregate, the schema version | [s1-order](RUNBOOK.md#s1-order) |
| `s1-order` | 554 | Order 6. Item 3: NodeSync off; the date and time | [s1-order](RUNBOOK.md#s1-order) |
| `s1-order` | 555 | Order 7. Item 5 applies from now on | [s1-order](RUNBOOK.md#s1-order) |
| `s1-order` | 556-557 | Order 8. Item 6, second part: the full repair and its check | [s1-order](RUNBOOK.md#s1-order) |
| `s1-item0` | 559-586 | Item 0. The preflight on every DSE node; the aggregate; the schema version | [s1-item0](RUNBOOK.md#s1-item0) |
| `s1-item0` | 588-598 | Item 0. EC2 snitches: `ec2_naming_scheme=legacy` and DSE's `dc_suffix` | [s1-item0](RUNBOOK.md#s1-item0), marked not validated |
| `s1-item1` | 599-604 | Item 1. Security checks | [s1-item1](RUNBOOK.md#s1-item1) |
| `s1-item1b` | 605-620 | Item 1b. Only DSE core: remove Search, Graph, Analytics, DSEFS/CFS, Advanced Replication | [s1-item1b](RUNBOOK.md#s1-item1b) |
| `s1-item2` | 621-623 | Item 2. Materialized views with other hidden columns dropped | [s1-item2](RUNBOOK.md#s1-item2) |
| `s1-item3` | 624-628 | Item 3. NodeSync off on every DSE node, for good | [s1-item3](RUNBOOK.md#s1-item3) |
| `s1-item4` | 629-630 | Item 4. Decide the SAI pin | [s1-item4](RUNBOOK.md#s1-item4) |
| `s1-item5` | 631-637 | Item 5. No topology or schema change, no repair | [s1-item5](RUNBOOK.md#s1-item5) |
| `s1-item6` | 638-650 | Item 6. Read the deadline; the `gc_grace_seconds` decisions | [s1-item6](RUNBOOK.md#s1-item6) |
| `s1-item6` | 651-653 | Item 6. What "DSE's keyspaces" and "user tables" mean | [s1-item6](RUNBOOK.md#s1-item6) |
| `s1-item6` | 654-667 | Item 6. DSE's repair skips the tables with NodeSync enabled | reference only: rationale and lab evidence (pointer: [s1-item6](RUNBOOK.md#s1-item6)) |
| `s1-item6` | 668-676 | Item 6. NodeSync and HCD 2.0 | reference only: rationale (pointer: [s1-item6](RUNBOOK.md#s1-item6), [s5](RUNBOOK.md#s5)) |
| `s1-item6` | 677-688 | Item 6. Save the `nodesync` maps and the replication | [s1-item6](RUNBOOK.md#s1-item6) |
| `s1-item6` | 689-699 | Item 6. Generate the `ALTER TABLE` statements | [s1-item6](RUNBOOK.md#s1-item6) |
| `s1-item6` | 700-712 | Item 6. Run them; check that no flag is left on | [s1-item6](RUNBOOK.md#s1-item6) |
| `s1-item6` | 713-721 | Item 6. If DSE refuses a statement or a flag stays on | [s1-item6](RUNBOOK.md#s1-item6); the lab run stays here |
| `s1-item6` | 722-724 | Item 6. Views | [s1-item6](RUNBOOK.md#s1-item6) |
| `s1-item6` | 725-734 | Item 6. The gap before the repair; NodeSync not keeping up | [s1-item6](RUNBOOK.md#s1-item6) ? |
| `s1-item6` | 735-741 | Item 6. If the upgrade is abandoned: the maps back, NodeSync on | reference only: edge case kept here (pointer: [s1-item6](RUNBOOK.md#s1-item6)) ? |
| `s1-item6` | 742-754 | Item 6. The full repair right before the first node; the time limit | [s1-item6](RUNBOOK.md#s1-item6) |
| `s1-item6` | 755-769 | Item 6. Check which tables the repair covered | [s1-item6](RUNBOOK.md#s1-item6) |
| `s1-item7` | 770-778 | Item 7. Several data centers: the replicated system keyspaces on `NetworkTopologyStrategy` | [s1-item7](RUNBOOK.md#s1-item7) |
| `s1-item7` | 779-780 | Item 7, sub-step 1: the NodeSync flags already off | [s1-item7](RUNBOOK.md#s1-item7) |
| `s1-item7` | 781-784 | Item 7, sub-step 2: `ALTER KEYSPACE` through one DSE node | [s1-item7](RUNBOOK.md#s1-item7) |
| `s1-item7` | 785-790 | Item 7, sub-step 3: the repair on every node right after | [s1-item7](RUNBOOK.md#s1-item7) |
| `s1-item7` | 791 | Item 7, sub-step 4: the order of work goes on | [s1-item7](RUNBOOK.md#s1-item7) |
| `s1-item7` | 792-800 | Item 7. Why; the labs set it when they created the cluster | reference only: rationale and lab evidence (pointer: [s1-item7](RUNBOOK.md#s1-item7)) |

### 2. Pin the SAI on-disk version

| Anchor | Lines | Step | Target |
|---|---|---|---|
| `s2` | 802 | Heading | [s2](RUNBOOK.md#s2) |
| `s2` | 804-809 | Why | reference only: rationale (pointer: [s2](RUNBOOK.md#s2)) |
| `s2` | 811-820 | Which value: `aa` for 6.8, `ca` for 6.9; check it on a DSE node | [s2](RUNBOOK.md#s2) |
| `s2` | 822-829 | How: on each node, before its first start; 1. Add `-Dcassandra.sai.latest.version` | [s2](RUNBOOK.md#s2) |
| `s2` | 830-831 | How 2. Check that the JVM runs with it | [s2](RUNBOOK.md#s2) |
| `s2` | 832-833 | How 3. Check the index files of the first flush | [s2](RUNBOOK.md#s2) |
| `s2` | 835-848 | Enforced: the refusals; the one-start override | [s2](RUNBOOK.md#s2); the texts are in [a5](RUNBOOK.md#a5) |
| `s2` | 850-852 | How long: until the flag drop | [s2](RUNBOOK.md#s2) |
| `s2` | 854-857 | If a node ran without the pin | [s2](RUNBOOK.md#s2) ? |
| `s2` | 859-864 | Lab evidence | reference only: lab evidence |

### 3. Per node

| Anchor | Lines | Step | Target |
|---|---|---|---|
| `s3` | 866 | Heading | [s3](RUNBOOK.md#s3) |
| `s3-order-dc` | 868-879 | Order across data centers | [s3-order-dc](RUNBOOK.md#s3-order-dc) |
| `s3-staging` | 881-894 | Staging, before 3a: JDK 17 and HCD 2.0 on the node while DSE runs | [s3-staging](RUNBOOK.md#s3-staging) |
| `s3a` | 896 | Heading: stop on any deviation | [s3a](RUNBOOK.md#s3a) |
| `s3a-p0` | 898-900 | P0. `dsepreflight` on the next node | [s3a-p0](RUNBOOK.md#s3a-p0) |
| `s3a-p1` | 901-902 | P1. Every node `UN` in every view | [s3a-p1](RUNBOOK.md#s3a-p1) |
| `s3a-p2` | 903-904 | P2. One schema version, or exactly two in the mixed phase | [s3a-p2](RUNBOOK.md#s3a-p2) |
| `s3a-p3` | 905-911 | P3. One DSE release; DSE's legacy TLS port on DSE 6.9 | [s3a-p3](RUNBOOK.md#s3a-p3) |
| `s3a-p4` | 912-913 | P4. NodeSync not running, `enabled: false` in the yaml | [s3a-p4](RUNBOOK.md#s3a-p4) |
| `s3a-p5` | 914-915 | P5. No `big` sstable | [s3a-p5](RUNBOOK.md#s3a-p5) |
| `s3a-p6` | 916-917 | P6. No validation, anticompaction or stream | [s3a-p6](RUNBOOK.md#s3a-p6) |
| `s3a-p7` | 918-920 | P7. `nodetool compatstatus` on every upgraded node | [s3a-p7](RUNBOOK.md#s3a-p7) |
| `s3a-p8` | 921 | P8. Every driver pins native protocol V4 | [s3a-p8](RUNBOOK.md#s3a-p8) |
| `s3a-p9` | 922-924 | P9. Monitoring green; DSE's schema version unchanged | [s3a-p9](RUNBOOK.md#s3a-p9) |
| `s3a` | 925 | A restarted DSE node sees two schema versions: expected | [s3a](RUNBOOK.md#s3a) |
| `s3b` | 927 | Heading | [s3b](RUNBOOK.md#s3b) |
| `s3b-batches` | 929-934 | Batches, before step 0 | [s3b-batches](RUNBOOK.md#s3b-batches) |
| `s3b-wayback` | 936-944 | A failure after the drain, before HCD 2.0 starts: when DSE can start again | [s3b-wayback](RUNBOOK.md#s3b-wayback), marked not validated |
| `s3b-wayback` | 946-950 | Way back 1. Stop DSE if it runs; is HCD 2.0 on the node | [s3b-wayback](RUNBOOK.md#s3b-wayback) |
| `s3b-wayback` | 952-974 | Way back 2. The evidence: the unit's journal, the log files, the marker | [s3b-wayback](RUNBOOK.md#s3b-wayback) |
| `s3b-wayback` | 976-995 | Way back 3. The preflight check from a scratch copy | [s3b-wayback](RUNBOOK.md#s3b-wayback) |
| `s3b-wayback` | 997-1000 | If HCD 2.0 started since the drain | [s3b-wayback](RUNBOOK.md#s3b-wayback) |
| `s3b-wayback` | 1002-1019 | Way back 4. Refuse HCD 2.0, start DSE, remove the snapshot, report | [s3b-wayback](RUNBOOK.md#s3b-wayback) |
| `s3b-step0` | 1021-1025 | Step 0. `disablebinary`, wait; the hints for DSE nodes delivered | [s3b-step0](RUNBOOK.md#s3b-step0) |
| `s3b-step1` | 1026-1027 | Step 1. Flush, snapshot, the configuration copied aside | [s3b-step1](RUNBOOK.md#s3b-step1) |
| `s3b-step2` | 1028-1032 | Step 2. Hints delivered, drain, the drain's UTC time, DSE stopped | [s3b-step2](RUNBOOK.md#s3b-step2) |
| `s3b-step3` | 1033-1047 | Step 3. DSE refused on the node; JDK 17 and HCD 2.0 there | [s3b-step3](RUNBOOK.md#s3b-step3) |
| `s3b-step3` | 1048-1079 | Step 3. The `hcd.service` unit | [s3b-step3](RUNBOOK.md#s3b-step3) |
| `s3b-step3` | 1080-1101 | Step 3. The settings carried; the keys of `DSE_6` | [s3b-step3](RUNBOOK.md#s3b-step3) |
| `s3b-step3` | 1102-1114 | Step 3. `paxos_variant`, `flush_compression`, JVM options, the marker, seeds, data center and rack | [s3b-step3](RUNBOOK.md#s3b-step3) |
| `s3b-step3` | 1116-1135 | Step 3. Internode TLS: the keys to carry | [s3b-step3](RUNBOOK.md#s3b-step3) |
| `s3b-step3b` | 1136-1138 | Step 3b. DSE's hints files kept | [s3b-step3b](RUNBOOK.md#s3b-step3b) |
| `s3b-step4` | 1139-1168 | Step 4. Start HCD 2.0; the expected lines; the checks | [s3b-step4](RUNBOOK.md#s3b-step4) |
| `s3b-step5` | 1169-1172 | Step 5. Expected and unexpected lines on the DSE nodes | [s3b-step5](RUNBOOK.md#s3b-step5) |
| `s3b-step6` | 1173-1180 | Step 6. A restarted DSE node shown `DN` for a while | [s3b-step6](RUNBOOK.md#s3b-step6) |
| `s3b-step6b` | 1181-1197 | Step 6b. DSE sees the node as DSE 6.8.1; endpoint grouping | [s3b-step6b](RUNBOOK.md#s3b-step6b); the lab timings stay here |
| `s3b-step6c` | 1198-1209 | Step 6c. An upgraded node `DN` on another: collect, then restart | [s3b-step6c](RUNBOOK.md#s3b-step6c) |
| `s3b-step7` | 1210-1215 | Step 7. The gate before the next node | [s3b-step7](RUNBOOK.md#s3b-step7) |
| `s3b-auth-start` | 1217-1230 | Starting an upgraded node while other replicas are down | [s3b-auth-start](RUNBOOK.md#s3b-auth-start) |
| `s3b-seeds` | 1232-1250 | Seeds: no change; seeds last; the seed lists checked | [s3b-seeds](RUNBOOK.md#s3b-seeds); the lab runs stay here |
| `s3b-load` | 1252-1281 | Expected load: schema pulls; DSE's hints for upgraded nodes | [s3b-load](RUNBOOK.md#s3b-load); the counts stay here |
| `s3b-load` | 1282-1290 | The hints check: the commands | [s3b-load](RUNBOOK.md#s3b-load) |
| `s3b-load` | 1292-1293 | No change of DSE's hint window during the upgrade | [s3b-load](RUNBOOK.md#s3b-load) |
| `s3b-hints` | 1295-1300 | Hints to DSE nodes: `truncatehints` when the WARN repeats | [s3b-hints](RUNBOOK.md#s3b-hints) |
| `s3b` | 1302-1304 | Map-entry range predicates refused | reference only: rationale (the texts are in [a8](RUNBOOK.md#a8)) ? |
| `s3b` | 1306-1307 | Reads during the mixed phase | reference only: rationale ? |
| `s3b` | 1309-1310 | Serial reads under contention | reference only: rationale (pointer: [s0](RUNBOOK.md#s0)) |

### 4. Rolling a node back to DSE

| Anchor | Lines | Step | Target |
|---|---|---|---|
| `s4` | 1312 | Heading | [s4](RUNBOOK.md#s4) |
| `s4-time` | 1314-1331 | Time limit; the repair after the last rollback; prepare steps 0 to 6 | [s4-time](RUNBOOK.md#s4-time) |
| `s4-hints` | 1333-1334 | First drain this node's hints | [s4-hints](RUNBOOK.md#s4-hints) |
| `s4-step0` | 1335-1341 | Step 0. `system.batches` | [s4-step0](RUNBOOK.md#s4-step0) |
| `s4-step1` | 1342 | Step 1. `disablebinary`, wait 15 s | [s4-step1](RUNBOOK.md#s4-step1) |
| `s4-step2` | 1343-1346 | Step 2. No pending hint and no hints file | [s4-step2](RUNBOOK.md#s4-step2) |
| `s4-step3` | 1347-1351 | Step 3. If files remain | [s4-step3](RUNBOOK.md#s4-step3) |
| `s4-step4` | 1352-1358 | Step 4. Drain, stop, HCD 2.0 refused on the node | [s4-step4](RUNBOOK.md#s4-step4) |
| `s4-paxos` | 1360-1366 | Then complete the node's open Paxos rounds before DSE starts: why | [s4-paxos](RUNBOOK.md#s4-paxos) as one line; the anomalies stay here ? |
| `s4-step5` | 1367-1383 | Step 5. `dsepreflight --paxos-rollback` | [s4-step5](RUNBOOK.md#s4-step5) |
| `s4-step5` | 1383-1394 | Step 5. Where it ran | reference only: lab evidence |
| `s4-step5` | 1394-1397 | Step 5. The exit codes | [s4-step5](RUNBOOK.md#s4-step5) |
| `s4-step5` | 1398-1402 | Step 5, exit 1: the serial consistency of each keyspace | [s4-step5](RUNBOOK.md#s4-step5) |
| `s4-step5` | 1403-1404 | Step 5, exit 1: an unknown data center | [s4-step5](RUNBOOK.md#s4-step5) |
| `s4-step5` | 1405-1424 | Step 5, exit 1: `system` restored already (out of order) | reference only: edge case kept here (pointer: [s4-step5](RUNBOOK.md#s4-step5)) ? |
| `s4-step5` | 1425-1426 | Step 5, exit 1: replication factor 1 | [s4-step5](RUNBOOK.md#s4-step5) |
| `s4-step5` | 1427-1428 | Step 5, exit 1: reads marked to check | [s4-step5](RUNBOOK.md#s4-step5) |
| `s4-step5` | 1429-1438 | Step 5, exit 1: an sstable read by hand with `sstabledump` | reference only: edge case kept here (pointer: [s4-step5](RUNBOOK.md#s4-step5)) |
| `s4-step6` | 1439-1454 | Step 6. The serial reads through a DSE node | [s4-step6](RUNBOOK.md#s4-step6) |
| `s4-restore` | 1456-1474 | Restore `system` and `system_schema`; remove HCD 2.0's files; start DSE | [s4-restore](RUNBOOK.md#s4-restore) |
| `s4-logs` | 1476-1487 | The handshake ERROR expected at DSE's start | [s4-logs](RUNBOOK.md#s4-logs); the counts stay here |
| `s4-restore` | 1489-1506 | After DSE starts: views, NodeSync, the checks, the hints | [s4-restore](RUNBOOK.md#s4-restore) |
| `s4-tls` | 1508-1526 | With internode TLS on DSE 6.9: when T0 to T3 apply | [s4-tls](RUNBOOK.md#s4-tls); the runs stay here |
| `s4-gate` | 1528-1541 | The restart gate | [s4-gate](RUNBOOK.md#s4-gate) |
| `s4-gate` | 1541-1563 | Why two views; why the client port; the 10 minutes | reference only: rationale and lab evidence (pointer: [s4-gate](RUNBOOK.md#s4-gate)) |
| `s4-t0` | 1564-1566 | T0. `start_native_transport: false` before DSE starts | [s4-t0](RUNBOOK.md#s4-t0) |
| `s4-t1` | 1567-1572 | T1. `disablebinary`; does the case apply | [s4-t1](RUNBOOK.md#s4-t1) |
| `s4-t2` | 1573-1582 | T2. The list, from this node's view after its `NORMAL` line | [s4-t2](RUNBOOK.md#s4-t2) |
| `s4-t2` | 1583-1601 | T2. DSE nodes in the list: the echo reset | [s4-t2](RUNBOOK.md#s4-t2) |
| `s4-t2` | 1602-1605 | T2. The restart candidates, one at a time | [s4-t2](RUNBOOK.md#s4-t2) |
| `s4-t2` | 1606-1610 | T2. Upgraded nodes in the list; then T3 | [s4-t2](RUNBOOK.md#s4-t2) |
| `s4-t2` | 1612-1619 | T2. The two cases left to T3 | [s4-t2](RUNBOOK.md#s4-t2) |
| `s4-t2` | 1619-1643 | T2. What the labs saw | reference only: lab evidence |
| `s4-t3` | 1644-1648 | T3. P1, then `enablebinary` | [s4-t3](RUNBOOK.md#s4-t3) |
| `s4-tls` | 1650-1662 | Where T0 to T3 ran | reference only: lab evidence (pointer: [s6](RUNBOOK.md#s6)) |
| `s4-last` | 1664-1681 | After the last rollback with TLS on DSE 6.9: restart every DSE node | [s4-last](RUNBOOK.md#s4-last) |
| `s4-last` | 1681-1699 | Why | reference only: rationale and lab evidence |
| `s4-last` | 1699-1716 | If it comes back, or without TLS: the count of the refusal lines | [s4-last](RUNBOOK.md#s4-last) |

### 5. After the last node: the flag drop

| Anchor | Lines | Step | Target |
|---|---|---|---|
| `s5` | 1718 | Heading | [s5](RUNBOOK.md#s5) |
| `s5-f1` | 1720-1724 | F1. The conditions of the flag drop | [s5-f1](RUNBOOK.md#s5-f1) |
| `s5-f2` | 1725-1737 | F2. One node at a time in `NONE` | [s5-f2](RUNBOOK.md#s5-f2); the lab runs stay here |
| `s5-f3` | 1738-1744 | F3. The full repair, `system_distributed` included | [s5-f3](RUNBOOK.md#s5-f3) |
| `s5-f4` | 1745-1758 | F4. The reverse index of the permissions | [s5-f4](RUNBOOK.md#s5-f4) |
| `s5` | 1759-1766 | NodeSync after the upgrade: regular repairs | [s5](RUNBOOK.md#s5) |
| `s5` | 1767-1768 | `X_11_PADDING` in `gossipinfo`: harmless | [s5](RUNBOOK.md#s5) ? |
| `s5` | 1769-1772 | Settings that stay after the flag drop | [s5](RUNBOOK.md#s5) |
| `s5` | 1773-1779 | `paxos_variant: v1` stays | [s5](RUNBOOK.md#s5) |
| `s5` | 1780-1781 | What is allowed again | [s5](RUNBOOK.md#s5) |

### 6. Troubleshooting

| Anchor | Lines | Step | Target |
|---|---|---|---|
| `s6` | 1783-1801 | Heading; the table of symptoms | [s6](RUNBOOK.md#s6) |
| `s6-paxos` | 1803-1809 | `Cannot decode system.paxos`: the cause | [s6-paxos](RUNBOOK.md#s6-paxos) |
| `s6-paxos` | 1811-1813 | 1. Read the write times of the row | [s6-paxos](RUNBOOK.md#s6-paxos) |
| `s6-paxos` | 1814-1816 | 2. Delete that one row | [s6-paxos](RUNBOOK.md#s6-paxos) |
| `s6-paxos` | 1817-1821 | 3. The round completes; the Paxos repair after the flag drop | [s6-paxos](RUNBOOK.md#s6-paxos) |
| `s6-variant` | 1823-1832 | `paxos_variant v1` required | [s6-variant](RUNBOOK.md#s6-variant) |
| `s6-batch` | 1834-1846 | A batch that cannot be decoded: save it, delete it, repair later | [s6-batch](RUNBOOK.md#s6-batch) |
| `s6-tls-dn` | 1848-1861 | After a rollback with TLS, the rolled-back node `DN`: the symptom, how to confirm | [s6-tls-dn](RUNBOOK.md#s6-tls-dn) |
| `s6-tls-dn` | 1863-1868 | When it was seen | reference only: lab evidence |
| `s6-tls-dn` | 1870-1889 | Cause | reference only: rationale |
| `s6-tls-dn` | 1891-1898 | With several data centers | reference only: lab evidence |
| `s6-tls-dn` | 1900-1911 | Remedy and prevention | [s6-tls-dn](RUNBOOK.md#s6-tls-dn) |

### Appendix A. Error and refusal texts

| Anchor | Lines | Step | Target |
|---|---|---|---|
| `a` | 1913-1926 | The conventions of the texts; the overrides | [a](RUNBOOK.md#a) |
| `a1` | 1928-1966 | A.1 The configuration of the mode | [a1](RUNBOOK.md#a1) |
| `a2` | 1968-1998 | A.2 The startup checks | [a2](RUNBOOK.md#a2) |
| `a3` | 2000-2035 | A.3 DSE access controls | [a3](RUNBOOK.md#a3) |
| `a4` | 2037-2063 | A.4 DSE features outside DSE core | [a4](RUNBOOK.md#a4) |
| `a5` | 2065-2092 | A.5 The SAI version pin | [a5](RUNBOOK.md#a5) |
| `a6` | 2094-2101 | A.6 Security settings that need tables DSE lacks | [a6](RUNBOOK.md#a6) |
| `a7` | 2103-2139 | A.7 Operations refused during the upgrade | [a7](RUNBOOK.md#a7) |
| `a8` | 2141-2147 | A.8 Reads | [a8](RUNBOOK.md#a8) |
| `a9` | 2149-2177 | A.9 Gossip, schema and messaging | [a9](RUNBOOK.md#a9) |
| `a10` | 2179-2206 | A.10 Commit log, hints, Paxos and batchlog | [a10](RUNBOOK.md#a10) |
| `a11` | 2208-2216 | A.11 Node mode: exit codes, `EC2_NAMING`, `INTERNODE_TLS` | [a11](RUNBOOK.md#a11) |
| `a11` | 2216-2234 | A.11 The dated note on `INTERNODE_TLS`; what earlier builds say | [a11](RUNBOOK.md#a11) for the remedy; what earlier builds say stays here ? |
| `a11` | 2234-2246 | A.11 Aggregate mode | [a11](RUNBOOK.md#a11) |
| `a11` | 2246-2263 | A.11 `MIXED_STORAGE_PORTS` and its remedy | [a11](RUNBOOK.md#a11) |
| `a11` | 2263-2273 | A.11 The check by hand: DSE's command line, the port DSE listens on | [a11](RUNBOOK.md#a11) |
| `a11` | 2273-2281 | A.11 Where the check by hand ran; the lines each release writes | reference only: lab evidence (pointer: [a11](RUNBOOK.md#a11)) |
| `a11` | 2281-2286 | A.11 Which line to compare; the remedy when the port differs | [a11](RUNBOOK.md#a11) |
| `a11` | 2286-2289 | A.11 Rollback mode | [a11](RUNBOOK.md#a11) |

### Appendix B. DSE features to remove or disable

| Anchor | Lines | Step | Target |
|---|---|---|---|
| `b` | 2291 | Heading | [b](RUNBOOK.md#b) |
| `b` | 2293-2296 | What "blocks" and "refuses" mean | [b](RUNBOOK.md#b) |
| `b` | 2297-2325 | The table of features and settings | [b](RUNBOOK.md#b) |

### Appendix C. Driver requirements

| Anchor | Lines | Step | Target |
|---|---|---|---|
| `c` | 2327 | Heading | [c](RUNBOOK.md#c) |
| `c` | 2329-2333 | Pin native protocol V4 | [c](RUNBOOK.md#c) |
| `c` | 2334-2337 | DSE-only client features off | [c](RUNBOOK.md#c) |
| `c` | 2338-2341 | Retries | [c](RUNBOOK.md#c) |
| `c` | 2342-2344 | Serial reads | [c](RUNBOOK.md#c) |
| `c` | 2345-2355 | Load balancing | [c](RUNBOOK.md#c); the runs stay here |
| `c` | 2356-2357 | Authentication | [c](RUNBOOK.md#c) |

### Added by the split

| Anchor | Lines | Step | Target |
|---|---|---|---|
| `r` | - | Appendix R, this table | reference only: the inventory of the split |
