# Lab answer A62 — A DSE 6 node lost for good during the upgrade

| | |
|---|---|
| Lab | `docs/dse-to-cc5/lab`, commit `cccb5ff` |
| DSE release | 6.9.26 |
| HCD 2.0 tarball | `db-all-5.0.7.0-SNAPSHOT-bin.tar.gz` (apache layout), commit `f8502591f8` |
| Topology | `one-dc`, 3 nodes, VM size `small` |
| Run tag | `demo-6926-one-dc-20261030T143235Z` |
| Collector | Bob |
| Date | 2026-10-30 |

---

## Step times (UTC)

| Step | Time |
|---|---|
| Step 0 — git pull | 2026-10-30 14:29 |
| Step A — HCD 2.0 build started | 2026-10-30 14:30 |
| Step A — HCD 2.0 build finished | 2026-10-30 15:31 |
| Skill step 3 — tarballs recorded | 2026-10-30 14:32:38 |
| Skill step 4 — lab destroyed, host OK | 2026-10-30 14:46 |
| Skill step 5 — DSE cluster deployed | 2026-10-30 14:46–14:59 |
| Skill step 6 — preflight, NodeSync off, repair | 2026-10-30 15:00–15:03 |
| Step 2 — canary started, node 1 upgraded | 2026-10-30 15:03–15:14 |
| Step 3 — canary stopped, hint window set | 2026-10-30 15:14 |
| Step 4 — node 3 stopped (t0) | 2026-10-30 15:15:14 |
| Step 5 — early assassinate/removenode (refused) | 2026-10-30 15:15 |
| Step 6 — node 2 stopped, assassinate refused, node 2 restarted | 2026-10-30 15:15–15:18 |
| Step 7 — 15-minute mark reached | 2026-10-30 15:30:14 |
| Step 7 — assassinate at t15 (both refused) | 2026-10-30 15:30 |
| Step 8 — 35-minute mark reached | 2026-10-30 15:50:18 |
| Step 9 — lost-node operations | 2026-10-30 17:39–17:41 |

---

## Step 2 — node 1 upgrade (07-upgrade1)

```
failed=0
"Upgraded 1 node(s): ['dse-node-1.lab']. Reports in captures/demo-6926-one-dc-20261030T143235Z/; last canary mark after-dse-node-1.lab.
../captures/demo-6926-one-dc-20261030T143235Z/canary-preflight.txt:RESULT: GREEN
../captures/demo-6926-one-dc-20261030T143235Z/canary-after-dse-node-1.lab.txt:RESULT: GREEN
node 1 (cc5): 3 UN; DN:
node 2 (dse): 3 UN; DN:
node 3 (dse): 3 UN; DN:
```

---

## Step 3 — canary stopped; hint window; node 3 host id

Hint window set to 600000 ms (10 minutes). Node 3 host id: `817c860a-170f-40bf-8934-943acc178bff`.

---

## Step 4 — node 3 stopped; views (08-views-stop3)

Node 3 stopped at `2026-10-30 15:15:14 UTC`.

```
node 1 (cc5): 2 UN; DN: 192.168.57.13
node 2 (dse): 2 UN; DN: 192.168.57.13
node 3 (none): 0 UN; DN:
```

---

## Step 5 — early assassinate and removenode (t ≈ 0 min)

Both refused with `exit=2`. Node 3 still in ring (count 1).

**08-assassinate3-early: exit=2**

Refusal text:
```
assassinate is refused while the DSE 6 upgrade is in progress (internode_compatibility_mode: DSE_6, DSE 6 peers: [/192.168.57.12:7000, /192.168.57.13:7000]); finish the upgrade of every node and drop the mode first
```

**08-removenode3-early: exit=2**

Refusal text:
```
removenode is refused while the DSE 6 upgrade is in progress (internode_compatibility_mode: DSE_6, DSE 6 peers: [/192.168.57.12:7000, /192.168.57.13:7000]); finish the upgrade of every node and drop the mode first
```

---

## Step 6 — node 2 stopped, assassinate while down, node 2 restarted (08-views-restart2)

**08-assassinate2-down: exit=2**

Refusal text:
```
assassinate is refused while the DSE 6 upgrade is in progress (internode_compatibility_mode: DSE_6, DSE 6 peers: [/192.168.57.12:7000, /192.168.57.13:7000]); finish the upgrade of every node and drop the mode first
```

Views after node 2 restarted:
```
node 1 (cc5): 2 UN; DN: 192.168.57.13
node 2 (dse): 2 UN; DN: 192.168.57.13
node 3 (none): 0 UN; DN:
```

---

## Step 7 — assassinate at t=15 min (both refused)

Both refused with `exit=2` at t=15 minutes after step 4.
Node 3 not yet lost (silence below the 30-minute floor).

**08-assassinate2-t15: exit=2**

Refusal text:
```
assassinate is refused while the DSE 6 upgrade is in progress (internode_compatibility_mode: DSE_6, DSE 6 peers: [/192.168.57.12:7000, /192.168.57.13:7000]); finish the upgrade of every node and drop the mode first
```

**08-assassinate3-t15: exit=2**

Refusal text:
```
assassinate is refused while the DSE 6 upgrade is in progress (internode_compatibility_mode: DSE_6, DSE 6 peers: [/192.168.57.12:7000, /192.168.57.13:7000]); finish the upgrade of every node and drop the mode first
```

---

## Step 9 — lost-node operations at t=35 min (08-lost3)

Node 3 had been silent for approximately 8668 seconds (~144 minutes) at the time of the run (the block ran late — the
wait was extended by an interruption between steps 8 and 9).

**08-assassinate2-t35: exit=2** (node 2 is a live DSE node — refused)

Refusal text:
```
assassinate is refused while the DSE 6 upgrade is in progress (internode_compatibility_mode: DSE_6, DSE 6 peers: [/192.168.57.12:7000, /192.168.57.13:7000]); finish the upgrade of every node and drop the mode first
```

**08-removenode3-t35: exit=2** (removenode of lost node refused — streaming not possible)

Refusal text:
```
removenode of the DSE 6 node /192.168.57.13:7000 lost for good is refused while DSE 6 nodes not known to be lost are in the cluster ([/192.168.57.12:7000]): it streams data with the other replicas, which DSE 6 nodes cannot do with this software; upgrade those DSE 6 nodes first, or remove the lost node with nodetool assassinate 192.168.57.13:7000 (no streaming: the data of its ranges is then held by fewer replicas until a full repair, which runs once the upgrade is finished)
```

**08-assassinate3-t35: exit=0** (lost DSE 6 node — allowed)

Node 3 removed: `node 3 in node 1's ring: 0, in node 2's ring: 0`.

WARN log from node 1's `system.log` at the moment of the assassination:
```
WARN  [RMI TCP Connection(42)-127.0.0.1] 2026-10-30T17:39:32,855 DseUpgradeGuards.java:437 - Allowing the assassination of the DSE 6 node /192.168.57.13:7000, silent for 8668 seconds, during the DSE 6 upgrade: nothing is streamed, so the data of its ranges is held by fewer replicas until a full repair, which runs once the upgrade is finished; the guard cannot tell a node lost for good from one silent for longer (restarting slowly, being upgraded or rolled back): make sure first that it will not come back; after a rollback to DSE the node is back in DSE's ring, down (DSE keeps its own record of its peers): remove it again there with DSE's nodetool removenode
```

---

## Output files

- Run outputs: `/home/eolivelli/lab-demo/demo-6926-one-dc-20261030T143235Z/`
- Canary and preflight captures: `/home/eolivelli/lab-demo/demo-6926-one-dc-20261030T143235Z/../captures/demo-6926-one-dc-20261030T143235Z/`
- Key files: `08-assassinate3-early.txt`, `08-removenode3-early.txt`, `08-assassinate2-down.txt`, `08-assassinate2-t15.txt`, `08-assassinate3-t15.txt`, `08-assassinate2-t35.txt`, `08-removenode3-t35.txt`, `08-assassinate3-t35.txt`, `08-status1-after.txt`, `08-status2-after.txt`

---

## Unexpected observations

- The block for step 9 ran approximately 144 minutes after step 4 (t0 = 15:15:14 UTC, step 9 started at 17:39 UTC), rather than at the 35-minute mark. This was due to an interruption of the session between steps 8 and 9. The lost-node logic still applied correctly: the guard measured 8668 seconds of silence and allowed the assassination.
- The `on 1` WARN grep for `$NET.13` returned only the gossip timeout lines (dropping GOSSIP_DIGEST_SYN); the "Allowing the assassination" WARN was found with a separate grep for `Allowing the assassination`. It is at `DseUpgradeGuards.java:437`.
