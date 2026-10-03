# system.paxos of the DSE 6.8.65 lab cluster after its upgrade (milestone M4)

Taken on 2026-10-03 at about 11:00 UTC from the three lab nodes (192.168.57.11–13), all running this
software in `NONE` after the mode was dropped, before the fix that decodes DSE's Paxos rows was
installed: one ad-hoc Ansible shell command on each node, as the superuser,

```
/opt/cc5/bin/cqlsh <node address> -u <superuser> -p <password> --no-color -f px.cql
```

with `px.cql`:

```
PAGING OFF;
SELECT row_key, cf_id, in_progress_ballot, in_progress_read_ballot, proposal_ballot, proposal, proposal_version,
       most_recent_commit_at, most_recent_commit, most_recent_commit_version, writetime(most_recent_commit_at),
       ttl(most_recent_commit_at) FROM system.paxos;
```

`system-paxos-blobs-all-nodes.txt` is the output as Ansible printed it, node 3, then 2, then 1. Rows tagged
1024 were written by DSE 6.8.65 (the first two nodes also hold the rows DSE stored for rounds the third
node coordinated at milestone M3, when it already ran this software); rows tagged 12 were written by
this software. `m3-checks.txt` is the report of the lab's M3 checks of 2026-10-02 (playbook
`m3-checks.yml`), copied unchanged: its first line lists the coordinators, `dse-node-3.lab hcd
5.0.7.0-SNAPSHOT` among them, and the conditional batches of its section 3 wrote the `bbtest.t` rows
whose value is `cas-<coordinator>`. Every ballot of those rounds ends in 0 (in tenths of a microsecond)
when the coordinator was a DSE node and in 2 when it was the third node. The fixture
`test/data/dse-compat/paxos/dse-6.8.65/system-paxos.tsv` holds the first node's rows tagged 1024; its
README describes them.
