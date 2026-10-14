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

Section start: 2026-10-14 17:31:26 UTC

**Step 1** (2026-10-14 17:31:26 UTC) — memory: as expected. MEMORY OK (17408), containers: 0.

**Step 1 second block** — e2e.sh: **STOP AND REPORT** — `recap: 7 host line(s), FAILED or UNREACHABLE: dse-node-1.lab dse-node-2.lab dse-node-3.lab dse-node-4.lab dse-node-5.lab dse-node-6.lab`

The VMs cannot reach `mirrors.almalinux.org` (network timeout from inside the VMs). All six DSE nodes failed at the task `dse : Install the JDK and runtime prerequisites`. Error: `Failed to download metadata for repo 'appstream': Cannot prepare internal mirrorlist: Curl error (28): Timeout was reached for https://mirrors.almalinux.org/mirrorlist/9/appstream [Failed to connect to mirrors.almalinux.org port 443: Connection timed out]`.

- SUCCESS count: 0 (expected 1)
- topology two-dc count: 1
- Internode encryption: none; enable_legacy_ssl_storage_port: unset
- oom: node 1–6: kernel OOM kills 0


