# Q42 guidance 2 — finish the rollback of node 3 after the hold timed out (2026-10-06)

**Status: READY.** Answer to the stop you reported in A42 section 3 step 8 (commit `11cbe86410`). Stopping was right.

**What happened.** `rollback-node.yml` did everything up to the hold (hints drained, HCD 2.0 drained and stopped,
`system` restored from the snapshot), then waited for the hold file for 7200 s and failed at about 08:26 UTC. The
Paxos steps of the hold (runbook §4 steps 5 and 6: the tool, exit 0, and the reads through node 1, no error) were done
before you touched the hold file at 08:45. So the only part missing is what the playbook does after the hold: restore
DSE's configuration, remove the drop-in, enable and start DSE. **Do exactly those steps by hand, below, and nothing
else.** Do not run `rollback-node.yml` again (it would refuse or redo the restore over the quarantine).

Use the same bash setup as Q42 (Setup block, then `export ANSIBLE_TIMEOUT=60`). **If anything differs from the
expected result, stop and report.**

### H1 — State before
```
for n in 1 2 3; do echo "== node $n"; on $n 'systemctl is-active dse cc5'; done 2>&1 | tee $C/3-m5/12b-services-before.txt
on 3 'cat /var/lib/cassandra/rollback/LATEST; sudo ls -la $(cat /var/lib/cassandra/rollback/LATEST) /etc/systemd/system/dse.service.d/ /var/lib/cassandra/rollback/hold 2>&1' > $C/3-m5/12b-node3-rollback-files.txt
```
Expected: nodes 1 and 2 `active` / `inactive`; node 3 `inactive` / `inactive`. In `12b-node3-rollback-files.txt`: the
rollback directory of the last upgrade (the one created at about 2026-10-06 05:03 UTC) holding `cassandra.yaml`,
`dse.yaml` and `cassandra-rackdc.properties`; the file `hcd-upgraded.conf` in `dse.service.d`; the hold file (you
touched it at 08:45) or "No such file".

### H2 — Finish the rollback (the playbook's remaining tasks)
```
on 3 'R=$(cat /var/lib/cassandra/rollback/LATEST); set -e; sudo rm -f /var/lib/cassandra/rollback/hold
sudo install -o root -g cassandra -m 0640 $R/cassandra.yaml /opt/dse/resources/cassandra/conf/cassandra.yaml
sudo install -o root -g cassandra -m 0640 $R/dse.yaml /opt/dse/resources/dse/conf/dse.yaml
sudo install -o root -g cassandra -m 0640 $R/cassandra-rackdc.properties /opt/dse/resources/cassandra/conf/cassandra-rackdc.properties
sudo rm -f /etc/systemd/system/dse.service.d/hcd-upgraded.conf
sudo systemctl daemon-reload; sudo systemctl enable dse; sudo systemctl start dse; echo done' 2>&1 | tee $C/3-m5/12c-finish-rollback.txt
```
Expected: the last line is `done`, no error line. Then wait until node 3 is `UN` again (up to 5 minutes):
```
for i in $(seq 1 30); do nt 1 dse status | grep -q '^UN  192.168.57.13' && break; sleep 10; done; nt 1 dse status 2>&1 | tee $C/3-m5/12d-status-after.txt; on 3 'systemctl is-active dse cc5' | tee -a $C/3-m5/12d-status-after.txt
```
Expected: all three nodes `UN`; node 3 `active` / `inactive`. If node 3 is not `UN` after 5 minutes, stop and report
(paste the last 100 lines of node 3's `/var/log/cassandra/system.log`).

### H3 — Continue
Continue with Q42 section 3 **step 12** ("While node 3 runs DSE") and every following step as written, with the
canary rule of guidance 1 (exactly the one accepted write failure). Step 12's ERROR check ("no ERROR line dated after step 8") applies as written; on node 3 the ERROR lines of its DSE start come from H2.

### In the answer
In A42 section 3 step 8, add: the timeout, this guidance (`Q42-guidance-2-hold-timeout.md`), and the results of H1–H2
with their files. Then commit, as after every section.
