# Lab answer A63 — An HCD 2.0 node lost for good during the upgrade

| | |
|---|---|
| Lab | `docs/dse-to-cc5/lab`, commit `cccb5ff` |
| DSE release | 6.9.26 |
| HCD 2.0 tarball | `db-all-5.0.7.0-SNAPSHOT-bin.tar.gz` (apache layout), commit `497130fee4` |
| Topology | `one-dc`, 3 nodes, VM size `small` |
| Run tag | `demo-6926-one-dc-20261031T060815Z` |
| Collector | Bob |
| Date | 2026-10-31 |

---

## Step times (UTC)

| Step | Time |
|---|---|
| Step 0 — git pull | 2026-10-31 06:04 |
| Step A — HCD 2.0 build | 2026-10-31 06:05–07:07 |
| Skill step 3 — tarballs recorded | 2026-10-31 06:08:18 |
| Skill step 4 — lab destroyed, host OK | 2026-10-31 06:08 |
| Skill step 5 — DSE cluster deployed | 2026-10-31 06:08–06:20 |
| Skill step 6 — preflight, NodeSync off, repair | 2026-10-31 06:22–06:24 |
| Step 2 — canary started, nodes 1 and 2 upgraded | 2026-10-31 06:24–06:35 |
| Step 3 — canary stopped, node 2 host id | 2026-10-31 06:35 |
| Step 4 — property test (30 refused, 120 accepted) | 2026-10-31 06:35–06:39 |
| Step 5 — node 2 stopped (t0) | 2026-10-31 06:39:31 |
| Step 6 — early assassinate refused | 2026-10-31 06:40 |
| Step 7 — 4-minute mark reached | 2026-10-31 06:43:38 |
| Step 8 — lost-node operations | 2026-10-31 06:43–06:45 |
| Step 9 — service file restored | 2026-10-31 06:46 |

---

## Step 2 — nodes 1 and 2 upgraded (07-upgrade2)

```
failed=0
"Upgraded 2 node(s): ['dse-node-1.lab', 'dse-node-2.lab']. Reports in captures/demo-6926-one-dc-20261031T060815Z/; last canary mark after-dse-node-2.lab.
../captures/demo-6926-one-dc-20261031T060815Z/canary-preflight.txt:RESULT: GREEN
../captures/demo-6926-one-dc-20261031T060815Z/canary-after-dse-node-1.lab.txt:RESULT: GREEN
../captures/demo-6926-one-dc-20261031T060815Z/canary-after-dse-node-2.lab.txt:RESULT: GREEN
node 1 (cc5): 3 UN; DN:
node 2 (cc5): 3 UN; DN:
node 3 (dse): 3 UN; DN:
```

---

## Step 3 — canary stopped; node 2 host id

Node 2 host id: `f90c187e-5def-4a01-8ed6-cc5350425381`.

---

## Step 4 — property `cassandra.internode_compatibility_mode.lost_node_silence_seconds`

**Value 30 — refused**

State after restart: `failed`

ERROR in `system.log` and `journalctl`:
```
-Dcassandra.internode_compatibility_mode.lost_node_silence_seconds=30 is refused: the silence after which a node that is down counts as lost during the DSE 6 upgrade must be at least 60 seconds, the larger of one minute and twice the ring delay; unset it for the default (the largest of 30 minutes, max_hint_window and twice the ring delay)
```

**Value 120 — accepted**

State after restart: `active`

INFO in `system.log` and `journalctl`:
```
A node that is down counts as lost during the DSE 6 upgrade once nothing has been heard of it for 120 seconds (cassandra.internode_compatibility_mode.lost_node_silence_seconds=120)
```

Views after both restarts (08-views-property):
```
node 1 (cc5): 3 UN; DN:
node 2 (cc5): 3 UN; DN:
node 3 (dse): 3 UN; DN:
```

---

## Step 5 — node 2 stopped; views (08-views-stop2)

Node 2 stopped at `2026-10-31 06:39:31 UTC`.

```
node 1 (cc5): 2 UN; DN: 192.168.57.12
node 2 (none): 0 UN; DN:
node 3 (dse): 2 UN; DN: 192.168.57.12
```

---

## Step 6 — early assassinate (t < 120 s)

Node 2 had been silent for less than 90 seconds at the time of the attempt.

**08-assassinate2-early: exit=2**

Refusal text:
```
assassinate is refused while the DSE 6 upgrade is in progress (internode_compatibility_mode: DSE_6, DSE 6 peers: [/192.168.57.13:7000]); finish the upgrade of every node and drop the mode first
```

Node 2 still in ring: count 1.

---

## Step 8 — lost-node operations at t=4 min (08-lost2)

Node 2 had been silent for 266 seconds (~4.4 min) at the time of the assassination. The property set 120 s as the threshold, so node 2 was lost.

**08-assassinate3-t4: exit=2** (node 3 is a live DSE node — never lost)

Refusal text:
```
assassinate is refused while the DSE 6 upgrade is in progress (internode_compatibility_mode: DSE_6, DSE 6 peers: [/192.168.57.13:7000]); finish the upgrade of every node and drop the mode first
```

**08-removenode2-t4: exit=2** (removenode of lost HCD 2.0 node refused — DSE 6 node still present)

Refusal text:
```
removenode of the node /192.168.57.12:7000 of this software lost for good is refused while DSE 6 nodes not known to be lost are in the cluster ([/192.168.57.13:7000]): it streams data with the other replicas, which DSE 6 nodes cannot do with this software; upgrade those DSE 6 nodes first, or remove the lost node with nodetool assassinate 192.168.57.12:7000 (no streaming: the data of its ranges is then held by fewer replicas until a full repair, which runs once the upgrade is finished)
```

**08-assassinate2-t4: exit=0** (lost HCD 2.0 node — allowed)

Node 2 removed: `node 2 in node 1's ring: 0, in node 3's ring: 0`.

WARN log from node 1's `system.log`:
```
WARN  [RMI TCP Connection(14)-127.0.0.1] 2026-10-31T06:43:52,336 DseUpgradeGuards.java:437 - Allowing the assassination of the node /192.168.57.12:7000 of this software, silent for 266 seconds, during the DSE 6 upgrade: nothing is streamed, so the data of its ranges is held by fewer replicas until a full repair, which runs once the upgrade is finished; the guard cannot tell a node lost for good from one silent for longer (restarting slowly, being upgraded or rolled back): make sure first that it will not come back; after a rollback to DSE the node is back in DSE's ring, down (DSE keeps its own record of its peers): remove it again there with DSE's nodetool removenode
```

---

## Step 9 — service file restored

`grep -c lost_node_silence` on node 1's override file returned `0`. The property is no longer in the file. Node 1 was not restarted.

---

## Output files

- Run outputs: `$HOME/lab-demo/demo-6926-one-dc-20261031T060815Z/`
- Canary and preflight captures: `$HOME/lab-demo/demo-6926-one-dc-20261031T060815Z/../captures/demo-6926-one-dc-20261031T060815Z/`
- Key files: `08-assassinate2-early.txt`, `08-assassinate3-t4.txt`, `08-removenode2-t4.txt`, `08-assassinate2-t4.txt`, `08-status1-after.txt`, `08-status3-after.txt`

---

## Unexpected observations

None. Every step produced the expected output. The early assassinate at step 6 was issued within 60 seconds of the node stop (well within the 90-second target). The 4-minute wait (step 7) was sufficient for the 120-second threshold of the property set in step 4. The `grep -c` in step 9 exits 1 when the count is 0, but the count `0` was printed correctly.
