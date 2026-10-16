# Answers to Q58 — The cross-DC handshake, a failed forwarded write, internode TLS `all` across data centers (DSE 6.9.26)

| | |
|---|---|
| Questionnaire | `Q58-handshake-failed-write-tls-all-6926.md` |
| DSE version inspected | `6.9.26` (tag `6.9.26`, commit `0c77b67`) |
| Secondary version (if any) | HCD 2.0 at `d603c5fca24` (section 0's build) |
| Comparison baseline | n/a (lab run) |
| Collector | collector |
| Date | 2026-10-16 |
| Completeness | section 0 answered (in progress) |

---

## Setup

Pull of the branch `dse-to-cc5` (remote `eolivelli`): `76c97bb444`, Q58 present. Setup block: last line `174b2c9`, as
expected. Second block: `lab 174b2c9`; `settings: internode_encryption none, internode_compression dc,
enable_legacy_ssl_storage_port unset, small maximum mutation size on dse-node-6.lab`; paths of `AGENTS.md` and the
capture directory printed. Host: no VM existed before section 0 (`virsh` count 0). Other workloads on the host during the
run: a browser, a chat client and the Bob sessions (the owner's relaxation of 2026-10-07).

## 0. The old cluster destroyed; the build (no VMs)

| Step | UTC | Result |
|---|---|---|
| 1 | 2026-10-16 07:19:08 | `c58987a32b A57: section post-review`; `Lab destroyed.`; `0`; `MEMORY OK` (available 21828 MB, minimum 17408); `containers: 0`. As expected. |
| 2 | 2026-10-16 07:19:14 | `7e42a50fb80aa9e949cb9cf3e3f814bc86c96b750846d68cf4e637083f3472b5  artifacts/cc5-q55-fa15ef2ba82.tar.gz`. As expected. |
| 3 | 2026-10-16 07:19:20 | `HEAD is now at d603c5fca2 Merge dse-to-cc5 into dse-to-cc5-integration (A57 post-review: DSE's connections encrypted; DSE's FWD_FRM golden bytes)`; `fix: yes`; `72	3	src/java/org/apache/cassandra/net/Message.java`; ` 1 file changed, 72 insertions(+), 3 deletions(-)`; `d603c5fca245c6f0ddb3a85e0b0bbc6fdbb122eb 2026-10-15T20:32:15+02:00 Merge dse-to-cc5 into dse-to-cc5-integration (A57 post-review: DSE's connections encrypted; DSE's FWD_FRM golden bytes)`. As expected. |
| 4 | 2026-10-16 07:19:26 | JDK `$HOME/.sdkman/candidates/java/17.0.19-tem` (A55 section 1 step 5): `openjdk version "17.0.19" 2026-04-21`. As expected. |
| 5 | 2026-10-16 07:19:29 | `BUILD SUCCESSFUL`, `Total time: 2 minutes 47 seconds`; tarballs `build/db-all-5.0.7.0-SNAPSHOT-bin.tar.gz` and `build/dse-db-5.0.7.0-SNAPSHOT-bin.tar.gz`; `1` (dsepreflight in the tarball); sha256 of `artifacts/cc5-5.0.7.0-SNAPSHOT-bin.tar.gz`: `38588cfb6aac6f1e3100c6fcfed5eee95c659729fa6c0ce6cd6347331db84b57` (not `7e42a50f…`). As expected. |
| 6 | 2026-10-16 07:23:44 | `MEMORY OK` (available 20394 MB, minimum 17408); `containers: 0`. As expected. |

Build commit `d603c5fca245c6f0ddb3a85e0b0bbc6fdbb122eb`; only code change since Q55's build (`fa15ef2ba82`):
`src/java/org/apache/cassandra/net/Message.java` (72 insertions, 3 deletions). Q55's tarball kept as
`artifacts/cc5-q55-fa15ef2ba82.tar.gz`. Files: `captures/q58-6926/0-build/`.
