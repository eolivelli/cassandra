# Q42 guidance 2 — finish the rollback of node 3 after the hold timed out (2026-10-06)

**Status: READY (revised 2026-10-06: `sudo` to read the rollback point, checks before any change, the playbook's own
start checks, a longer wait).** Answer to the stop you reported in A42 section 3 step 8 (commit `11cbe86410`).
Stopping was right.

**What happened.** `rollback-node.yml` did everything up to the hold (hints drained, HCD 2.0 drained and stopped,
`system` restored from the snapshot), then waited for the hold file for 7200 s and failed at about 08:26 UTC. The
Paxos steps of the hold (runbook §4 steps 5 and 6: the tool, exit 0, and the reads through node 1, no error) were done
before you touched the hold file at 08:45. So the only part missing is what the playbook does after the hold: restore
DSE's configuration, remove the drop-in, enable and start DSE, then check the node. **Do exactly those steps by hand,
below, and nothing else.** Do not run `rollback-node.yml` again: it would redo the restore and move the restored files
into the quarantine over the ones HCD 2.0 left.

Node 3 has been down since about 06:12 UTC, longer than DSE's hint window (3 hours): nodes 1 and 2 stopped storing
hints for it at about 09:12, so node 3 misses some writes until the repairs after the flag drop. This is expected and
accepted; do **not** run a repair on node 3. QUORUM, ALL and SERIAL reads in the next steps are not affected.

Materialized views (runbook §4) need no rebuild here: no write reached `lab.wide` while node 3 ran HCD 2.0. NodeSync
off and internode compression are in the restored configuration (the rollback point was taken after `m1-prepare.yml`);
H1 shows them.

Use the same bash setup as Q42 (Setup block, then `export ANSIBLE_TIMEOUT=60`). **If anything differs from the
expected result, stop and report.**

### H1 — State before
```
for n in 1 2 3; do echo "== node $n"; on $n 'systemctl is-active dse cc5'; done 2>&1 | tee $C/3-m5/12b-services-before.txt
on 3 'R=$(sudo cat /var/lib/cassandra/rollback/LATEST); echo "LATEST=$R"; sudo ls -la "$R" /etc/systemd/system/dse.service.d/ /var/lib/cassandra/rollback/hold; sudo grep -n "^internode_compression:" "$R/cassandra.yaml"; sudo grep -n -A3 "^nodesync:" "$R/cassandra.yaml" "$R/dse.yaml"' > $C/3-m5/12b-node3-rollback-files.txt 2>&1
```
Expected: nodes 1 and 2 `active` / `inactive`; node 3 `inactive` / `inactive`. In `12b-node3-rollback-files.txt`:
`LATEST=/var/lib/cassandra/rollback/20261006T050355Z` (any other value: stop), that directory holding
`cassandra.yaml`, `dse.yaml` and `cassandra-rackdc.properties`; the file `hcd-upgraded.conf` in `dse.service.d`; the
hold file (you touched it at 08:45); `internode_compression: all` in `cassandra.yaml`, and a `nodesync:` line followed
by `  enabled: false` (the three lines after `nodesync:` are printed).

### H2 — Finish the rollback (the playbook's remaining tasks)
```
on 3 'set -e; R=$(sudo cat /var/lib/cassandra/rollback/LATEST); test -n "$R"; sudo test -f "$R/cassandra.yaml"; sudo test -f "$R/dse.yaml"; sudo test -f "$R/cassandra-rackdc.properties"
sudo rm -f /var/lib/cassandra/rollback/hold
sudo install -o root -g cassandra -m 0640 "$R/cassandra.yaml" /opt/dse/resources/cassandra/conf/cassandra.yaml
sudo install -o root -g cassandra -m 0640 "$R/dse.yaml" /opt/dse/resources/dse/conf/dse.yaml
sudo install -o root -g cassandra -m 0640 "$R/cassandra-rackdc.properties" /opt/dse/resources/cassandra/conf/cassandra-rackdc.properties
sudo rm -f /etc/systemd/system/dse.service.d/hcd-upgraded.conf
sudo systemctl daemon-reload; sudo systemctl enable dse; sudo systemctl start dse; echo done' 2>&1 | tee $C/3-m5/12c-finish-rollback.txt
```
Expected: at most a `Created symlink … dse.service` line, then `done`; no other line. If `done` is missing, stop and
report (nothing after the failing command ran).

Then wait for node 3, up to 15 minutes, and check it as the playbook would (node 3 up in both views, one schema
version):
```
for i in $(seq 1 90); do nt 1 dse status | grep -qE '^UN +192\.168\.57\.13 ' && break; sleep 10; done
{ nt 1 dse status; nt 3 dse status; nt 1 dse describecluster; on 3 'systemctl is-active dse cc5'; } 2>&1 | tee $C/3-m5/12d-status-after.txt
```
Expected: all three nodes `UN` in both `status` outputs; `describecluster` lists a single schema version,
`6990ea2b-b2ec-3a26-8823-24b141bbfe7a`, with 192.168.57.11, .12 and .13; node 3 `active` / `inactive`. If node 3 is not
`UN` after 15 minutes, stop and report, with `on 3 'sudo journalctl -u dse --no-pager -n 60'` and the last 100 lines of
node 3's `/var/log/cassandra/system.log`.

### In the answer
In A42 section 3 step 8, add: the timeout, this guidance (`Q42-guidance-2-hold-timeout.md`), and the results of H1–H2
with their files.

### H3 — Commit, then continue
After writing the answer above, commit (from the Setup shell):
```
git -C ../.. add collect/answers/A42-m4-m5-on-6926.md collect/answers/captures/q42-6926 && git -C ../.. commit -m "A42: section 3-m5 guidance 2" && git -C ../.. push
```
Then continue with Q42
section 3 **step 12** ("While node 3 runs DSE") and every following step as written, with the canary rule of guidance
1 (exactly the one accepted write failure). Step 12's ERROR check applies as written: no ERROR line dated after the
start of step 8 (06:11 UTC) on any node; on node 3 this includes the DSE start of H2.

