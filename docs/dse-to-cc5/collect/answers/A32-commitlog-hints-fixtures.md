# A32 — Commit log segment and hints file from DSE 6.9.26 (test fixtures)

| | |
|---|---|
| Questionnaire | `Q32-commitlog-hints-fixtures.md` |
| DSE version inspected | `6.9.26` (tag `6.9.26`, commit `0c77b67`) |
| Secondary version (if any) | — |
| Comparison baseline | — |
| Collector | collector |
| Date | 2026-09-28 |
| Completeness | 2 answered / 2 total, 0 UNANSWERED |

---

### Q32.01 — Run the playbook

**Answer.** The playbook `dse-fetch-commitlog-hints.yml` was run against the three-node 6.9.26
cluster (phase L0). Play 1 stopped node 3 (drained and stopped the service). Play 2 wrote the
collection table in keyspace `test_ks_fixture`, waited for the periodic commit log sync and hints
flush, packaged the newest segment gzipped together with the hints file, and fetched them. Play 3
attempted to restart the stopped node; it failed because node 3 was running CC5 at the time of the
stop (its commit log directory contained version-7 segments that DSE 6.9 cannot read). The playbook
data-collection steps (plays 1 and 2) completed successfully; the restart failure is documented
below.

**Report message (play 2):**

```
ok: [dse-node-1.lab] => {
    "msg": [
        "/tmp/dse-fixture:",
        "total 196",
        "-rw-r--r--. 1 root root 109526 Sep 28 10:01 ac3923c3-6b54-4752-af03-ff2831b62388-1790587137402-v1.hints",
        "-rw-r--r--. 1 root root  87846 Sep 28 10:01 CommitLog-680-1790581074756.log.gz",
        "",
        "/var/lib/cassandra/hints:",
        "total 180",
        "-rw-r--r--. 1 cassandra cassandra 109526 Sep 28 10:00 ac3923c3-6b54-4752-af03-ff2831b62388-1790587137402-v1.hints"
    ]
}
```

**PLAY RECAP:**

```
dse-node-1.lab             : ok=9    changed=5    unreachable=0    failed=0    skipped=0    rescued=0    ignored=0
dse-node-3.lab             : ok=6    changed=2    unreachable=0    failed=1    skipped=0    rescued=1    ignored=0
```

**Play 3 failure — node 3 had CC5 commit log version 7 files:**

Node 3 was running HCD 2.0 (`cc5` service) at the time the playbook ran. Play 3 issued
`systemctl restart dse`, which attempted to start DSE 6.9 on the node. DSE failed immediately
because the commit log directory contained a CC5 version-7 segment
(`CommitLog-7-<id>.log`); DSE 6.9 supports only versions up to 6 (680 decimal) and raised
`IllegalArgumentException: Unsupported commit log version 7 found; cannot read.` The `cc5` service
was restarted manually after the playbook exited, and the cluster returned to all-UN.

**Last journal entries from node 3 (play 3 failure):**

```
Sep 28 10:01:38 dse-node-3.lab dse[20320]: Caused by: java.lang.IllegalArgumentException:
  Unsupported commit log version 7 found; cannot read.
Sep 28 10:01:38 dse-node-3.lab dse[20320]:         at
  org.apache.cassandra.db.commitlog.CommitLogDescriptor$CommitLogVersion.fromCode(CommitLogDescriptor.java:78)
Sep 28 10:01:48 dse-node-3.lab systemd[1]: dse.service: Start request repeated too quickly.
Sep 28 10:01:48 dse-node-3.lab systemd[1]: dse.service: Failed with result 'exit-code'.
Sep 28 10:01:48 dse-node-3.lab systemd[1]: Failed to start DataStax Enterprise.
```

**Confidence.** HIGH

---

### Q32.02 — Commit the files and the table id

**Answer.** Both files are committed under
`docs/dse-to-cc5/collect/answers/captures/dse-6.9.26-0c77b67/commitlog-hints/`.
Sizes: `CommitLog-680-1790581074756.log.gz` 87,846 bytes (below the 8 MB limit),
`ac3923c3-6b54-4752-af03-ff2831b62388-1790587137402-v1.hints` 109,526 bytes.

**Table id query (on node 1 at 192.168.57.11):**

```
 keyspace_name   | table_name | id
-----------------+------------+--------------------------------------
 test_ks_fixture |          t | bd1016f0-bb1d-11f1-afdb-fb0517c9d423

(1 rows)
```

**UDT query:**

```
 type_name | field_names       | field_types
-----------+-------------------+-----------------
      addr | ['street', 'zip'] | ['text', 'int']

(1 rows)
```

**`ls -la` of node 1's `commitlog/` at the time of the fetch:**

```
total 1156
drwxr-x---.  2 cassandra cassandra     84 Sep 28 07:37 .
drwxr-x---. 12 cassandra cassandra    168 Sep 28 07:37 ..
-rw-r--r--.  1 cassandra cassandra 924612 Sep 28 09:54 CommitLog-680-1790581074756.log
-rw-r--r--.  1 cassandra cassandra     20 Sep 28 07:37 CommitLog-680-1790581074757.log
```

**`ls -la` of node 1's `hints/` at the time of the fetch:**

```
total 56
drwxr-x---.  2 cassandra cassandra    73 Sep 28 09:18 .
drwxr-x---. 12 cassandra cassandra   168 Sep 28 07:37 ..
-rw-r--r--.  1 cassandra cassandra 55037 Sep 28 09:20 ac3923c3-6b54-4752-af03-ff2831b62388-1790587137402-v1.hints
```

Note: the hints file on node 1 disk at time of first fetch was 55,037 bytes; after node 3 came back
up and the hints were re-delivered following the second playbook run, the hints file grew to 109,526
bytes. The committed capture file reflects the final (larger) state.

**Confidence.** HIGH

---
