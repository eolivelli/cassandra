# Answers to Q55 — The late echo answer on purpose, before and after decision 3be (DSE 6.9.26, two data centers)

| | |
|---|---|
| Questionnaire | `Q55-echo-loss-3be-6926.md` |
| DSE version inspected | `6.9.26` (tag `6.9.26`, commit `0c77b67`) |
| Secondary version (if any) | HCD 2.0 at `48749214c4f` (Q49's build) and at `fa15ef2ba82` (section 1's build) |
| Comparison baseline | n/a (lab run) |
| Collector | collector |
| Date | 2026-10-14 |
| Completeness | pending |

---

### 0. A54's window logs

1. `git log --grep='^A54: window logs$'`: printed nothing — the commit did not exist yet.
2. `find` on `/logs/` paths in `captures/q54-6926`: 48 files, 9 MB total, none over 50 MB. `git add -f`: 48 staged in `/logs/`, 0 outside. `git commit -m "A54: window logs"` then pushed: `PUSHED`.



### 1. The state, the build with 3be

`D=1-build`. Times are UTC.

1. 08:03 UTC. VMs: 7 total, 7 running. Nodes: 1–3 `dse`, 4–6 `cc5`. `mem 1-build 8192`: `MEMORY OK`, `containers: 0` (available 8664 MB). `views 01-views`: all six nodes `6 UN; DN:` with nothing after it. As expected.
2. `netem` install and load on nodes 4, 5, 6: all three printed `netem ok`. `oom 1-build`: six lines `node N: kernel OOM kills 0`. As expected.
3. Q49's tarball copied as `cc5-q49-48749214c4f.tar.gz` and checksummed: `e04ab52aa155d8cf55dc4e5a862790c7d413706bded5038ff417d294c25e8ae1  artifacts/cc5-q49-48749214c4f.tar.gz`. Nodes 4, 5, 6 each record `e04ab52aa155d8cf55dc4e5a862790c7d413706bded5038ff417d294c25e8ae1`. As expected.
4. Worktree at `fa15ef2ba82`. `3be: yes`. Changed paths (only these three, as expected): `src/java/org/apache/cassandra/gms/DseEchoRetries.java`, `src/java/org/apache/cassandra/gms/Gossiper.java`, `test/unit/org/apache/cassandra/gms/DseEchoRetryTest.java`. Last commit: `fa15ef2ba828a417448566fd050cbf5d1e48e6e1 2026-10-13T17:50:51+02:00 Merge dse-to-cc5 into dse-to-cc5-integration (A54 so far reviewed; decision 3be; runbook section 3b step 6c)`. As expected.
5. JDK at `$HOME/.sdkman/candidates/java/17.0.19-tem`: `openjdk version "17.0.19" 2026-04-21`. As expected.
6. Build (owner's exception). `tail -3` of `06-ant.txt`: `BUILD SUCCESSFUL`; `Total time: 3 minutes 5 seconds`. Tarballs: `db-all-5.0.7.0-SNAPSHOT-bin.tar.gz` and `dse-db-5.0.7.0-SNAPSHOT-bin.tar.gz`. `dsepreflight` count: `1`. Checksum of `artifacts/cc5-5.0.7.0-SNAPSHOT-bin.tar.gz`: `7e42a50fb80aa9e949cb9cf3e3f814bc86c96b750846d68cf4e637083f3472b5`. Not `e04ab52a…`. As expected.
7. After the build: all six nodes `6 UN; DN:` with nothing after it. `oom 1-build`: six lines `node N: kernel OOM kills 0`. `mem 1-build 2048 07-host-free`: `MEMORY OK`, `containers: 0` (available 8957 MB). As expected.
8. Three canaries started (reset), each `failed=0`, each `RESULT: GREEN`. `cr -e canary_mark=q55-old`: all three `RESULT: GREEN`, `write_failures=0, read_failures=0, wrong_reads=0, cas_failures=0, cas_wrong=0`. `oom 1-build`: six lines `node N: kernel OOM kills 0`. As expected.

