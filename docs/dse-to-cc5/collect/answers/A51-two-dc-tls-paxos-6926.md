# Answers to Q51 — two data centers with internode TLS, the rollback's Paxos steps

| | |
|---|---|
| Questionnaire | `Q51-two-dc-tls-paxos-6926.md` |
| DSE version inspected | `6.9.26` (tag `6.9.26`, commit `0c77b67`) |
| Secondary version (if any) | HCD 2.0 at `48749214c4f`, Q49's build |
| Comparison baseline | n/a (lab run) |
| Collector | Bob |
| Date | 2026-10-09 |
| Completeness | in progress |

---

### Section 0 — The build, the old cluster (D=0-build)

Step 1: `Lab destroyed.`; `0`; `MEMORY OK` (available 21367 MB, minimum 17408).

Step 2:
- `no code change since 48749214c4f`
- `e04ab52aa155d8cf55dc4e5a862790c7d413706bded5038ff417d294c25e8ae1  …/cc5-5.0.7.0-SNAPSHOT-bin.tar.gz`
- `1`

