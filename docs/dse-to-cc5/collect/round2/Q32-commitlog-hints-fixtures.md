# Q32 — Commit log segment and hints file from DSE 6.9.26 (test fixtures)

Stage 0 of the implementation needs, for 6.9.26, the same two on-disk artefacts the lab produced
from 6.8.65: a commit log segment (version 680) and a hints file, both holding known rows. The lab
has a playbook for it.

### Q32.01 — Run the playbook
`git pull`, `git submodule update --init docs/dse-to-cc5/lab` (pointer `6b2e50b` or later). With the
three-node 6.9.26 cluster up (phase L0; bring it back if needed), in `docs/dse-to-cc5/lab/ansible`:

```
export DSE_VERSION=6.9.26-0c77b67
ansible-playbook -i inventories/vagrant/hosts.yml playbooks/dse-fetch-commitlog-hints.yml
```

It stops the last node, writes the collection table into keyspace `test_ks_fixture` on the first
node at `CONSISTENCY ONE`, fetches the newest commit log segment (gzipped) and the hints file of the
first node into `captures/dse-commitlog-hints-6.9.26-0c77b67/dse-fixture/`, and restarts the node.
Report the `Report` message and the `PLAY RECAP`.

### Q32.02 — Commit the files and the table id
Copy the `CommitLog-680-*.log.gz` and the `*.hints` file (and `*.crc32` if present) to
`docs/dse-to-cc5/collect/answers/captures/dse-6.9.26-0c77b67/commitlog-hints/`. Then, on the first
node, run and paste the output of:

```
SELECT keyspace_name, table_name, id FROM system_schema.tables WHERE keyspace_name = 'test_ks_fixture';
SELECT type_name, field_names, field_types FROM system_schema.types WHERE keyspace_name = 'test_ks_fixture';
```

Also `ls -l` of the node's `commitlog/` and `hints/` directories at the time of the fetch. If the
gzipped segment is above 8 MB, say so and keep it on the machine instead of committing it.
