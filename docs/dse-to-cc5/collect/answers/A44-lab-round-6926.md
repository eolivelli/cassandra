# Answers to Q44 — Lab round on DSE 6.9.26 with the stage 12b build

| | |
|---|---|
| Questionnaire | `Q44-lab-round-6926.md` |
| DSE version inspected | `6.9.26` (tag `6.9.26`, see section 1) |
| Secondary version | HCD 2.0 build from `dse-to-cc5-integration` at commit `05d24b605284998b81201f936c7e99d7645ae28e` (2026-10-07) |
| Comparison baseline | n/a (lab run) |
| Collector | bob |
| Date | 2026-10-07 |
| Completeness | sections 0-build, 1-fresh answered so far |

**Note (sections 3–5):** Sections 3 to 5 run on a schema where DSE's own replicated tables have
`nodesync = {'enabled': 'false'}` and five of them have `gc_grace_seconds = 864000`, set in section 2
— which runbook §1 item 6 tells operators not to do. This is intentional per the questionnaire.

---

## Section 0 — The HCD 2.0 build of stage 12b

Steps run: 2026-10-07 (UTC).

**Step 0.1** — `date -u` at destroy + mem check: as expected; `MEMORY OK` (available 19084 MB, swap used 0 MB after operator ran `swapoff -a && swapon -a`).

**Step 0.2** — Source tree: `merge: 1`; commit as expected.

- Commit: `05d24b605284998b81201f936c7e99d7645ae28e 2026-10-07T12:12:45+02:00 Merge dse-to-cc5-s12b-preflight into dse-to-cc5-integration (TLS ports with DSE 6 nodes, EC2_NAMING and INTERNODE_TLS warnings, product text fixes; no conflicts)`

**Step 0.3** — JDK 17: `/home/eolivelli/.sdkman/candidates/java/17.0.19-tem` → `openjdk version "17.0.19" 2026-04-21` — as expected.

**Step 0.4** — Build: `BUILD SUCCESSFUL`, `Total time: 2 minutes 40 seconds` — as expected.

**Step 0.5** — Tarball: the build produced **two** tarballs (`dse-db-5.0.7.0-SNAPSHOT-bin.tar.gz` and `db-all-5.0.7.0-SNAPSHOT-bin.tar.gz`). Following project-owner guidance, `dse-db-*` was used. `grep -c 'tools/bin/dsepreflight$'` = 1 (as expected). Both sha256 lines match:

```
c21d9df514520c7d6cd4bf66f7e330ece4ceccc6f1aa3e459d370332278077eb  dse-db-5.0.7.0-SNAPSHOT-bin.tar.gz
c21d9df514520c7d6cd4bf66f7e330ece4ceccc6f1aa3e459d370332278077eb  artifacts/cc5-5.0.7.0-SNAPSHOT-bin.tar.gz
```

**Summary for section 0:**
- HCD 2.0 commit: `05d24b605284998b81201f936c7e99d7645ae28e` (2026-10-07T12:12:45+02:00)
- sha256: `c21d9df514520c7d6cd4bf66f7e330ece4ceccc6f1aa3e459d370332278077eb`

---

## Section 1 — Fresh DSE 6.9.26 cluster

Steps run: 2026-10-07 (UTC).

**Step 1.1** — `MEMORY OK` (available 25594 MB, swap 0 MB). `e2e.sh` ended with `SUCCESS — DSE 6.9.26 deployed.`; all recaps `failed=0` — as expected.

**Step 1.2** — `MEMORY OK` with VMs running (available 10990 MB, swap 74 MB). All three playbooks `failed=0`. m1-prepare reported `internode_compression all` and `NodeSync: The NodeSync service is not running` on every node — as expected. verify passed `Assert every counter holds the expected value` — as expected.

NodeSync turned off by the m1-prepare run at approximately 2026-10-07 17:11 UTC (runbook §1 item 3).

**Step 1.3** — python3: `/usr/bin/python3` on each of nodes 1, 2, 3 — as expected.
