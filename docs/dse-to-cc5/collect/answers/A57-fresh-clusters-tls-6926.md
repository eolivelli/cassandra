# Answers to Q57 — New clusters: DSE's `FWD_TO` in plain; internode TLS across data centers to the flag drop (DSE 6.9.26)

| | |
|---|---|
| Questionnaire | `Q57-fresh-clusters-tls-6926.md` |
| DSE version inspected | `6.9.26` (tag `6.9.26`, commit `0c77b67`) |
| Secondary version (if any) | HCD 2.0 at `fa15ef2ba82` (Q55's build) |
| Comparison baseline | n/a (lab run) |
| Collector | collector |
| Date | 2026-10-14 |
| Completeness | pending |

---
### Section 0 — The old cluster destroyed; the build (no VMs)

Section start: 2026-10-14 17:30:16 UTC

**Step 1** (2026-10-14 17:30:16 UTC) — destroy old cluster, memory: as expected.

- Lab destroyed.
- 0 (VMs after destroy)
- MEMORY OK (17408), containers: 0

**Step 2** — code change check and sha256: as expected.

- no code change since fa15ef2ba82
- 7e42a50fb80aa9e949cb9cf3e3f814bc86c96b750846d68cf4e637083f3472b5  artifacts/cc5-5.0.7.0-SNAPSHOT-bin.tar.gz
- 1 (dsepreflight present)

---

### Section 1 — Without TLS: two `dc2` nodes upgraded, the capture of DSE's `FWD_TO`


