# A30 — Lab on the collector's machine

DSE tag: 6.9.26 / commit 0c77b67  
Machine: Fedora Linux 44 (Workstation Edition), kernel 7.2.5-200.fc44.x86_64,
32 GB RAM (~16 GB available), 22 vCPUs, /dev/kvm present.  
Vagrant 2.3.4, vagrant-libvirt 0.11.2 (system rpm), ansible-core 2.20.7.

## Status: BLOCKED on vagrant-libvirt / Fedora 44 modular libvirt mismatch

The lab VMs could not be started. All five Q30 steps are pending. This answer
documents the failure in detail so the controller can prescribe a fix.

---

## What was done

1. `git submodule update --init docs/dse-to-cc5/lab` — succeeded (commit 13d3994a).
2. `test-env/scripts/setup-host.sh` — run manually step by step with sudo:
   `dnf install -y @virtualization vagrant vagrant-libvirt rsync curl ansible
   python3-cryptography python3-bcrypt`, `systemctl enable --now libvirtd`,
   `virsh net-autostart default`, `usermod -aG libvirt eolivelli`.
   After setup: `virsh -c qemu:///system list` prints an empty table (daemon
   reachable), `vagrant --version` = 2.3.4, `vagrant plugin list` = vagrant-libvirt
   0.11.2 (system), `ansible --version` = core 2.20.7.
3. `DSE_TARBALL=/home/eolivelli/dev/cassandra/bdp/build/dse-6.9.26-0c77b67-bin.tar.gz
   LAB_MEM=4096 test-env/scripts/e2e.sh` — first attempt.

---

## First failure — no private network

`test-env/scripts/e2e.sh` calls `test-env/scripts/up.sh` which calls
`vagrant up --provider=libvirt`. All four VMs (dse-node-1..3, tools-node-1)
failed at the `create_network_interfaces` action with:

```
Network 192.168.57.11 is not available. Specify available network name,
or an ip address if you want to create a new network.
(same for .12, .13, .101)
```

vagrant-libvirt 0.11.2 does **not** auto-create private networks. Its
`interface_network()` method iterates `libvirt_networks()` looking for a
network whose `network_address` equals `IPAddr("192.168.57.11").mask("255.255.255.0")`
= `192.168.57.0`. No such network existed, so it raised
`NetworkNotAvailableError`.

---

## Attempted fix — created the network manually

```
virsh -c qemu:///system net-define /tmp/lab-net.xml   # name=lab-57,
                                                       # ip=192.168.57.1/24
virsh -c qemu:///system net-autostart lab-57
virsh -c qemu:///system net-start lab-57
```

`virsh -c qemu:///system net-list --all` then showed `lab-57  active  yes  yes`.

Sanity test: a throwaway domain referencing `<source network='lab-57'/>` was
defined and started via `virsh -c qemu:///system`; it started and was
immediately undefined — proving the network is reachable from the **system**
context.

---

## Second failure — network not found at domain start

`LAB_MEM=4096 vagrant up --provider=libvirt` (second attempt). Vagrant printed
the domain settings as expected:

```
==> dse-node-1:  -- Storage pool:      default
==> dse-node-1:  -- Image(vda):  /home/eolivelli/.local/share/libvirt/images/dselab_dse-node-1.img
```

All four images were snapshotted from the box. Then every domain failed at
`virDomainCreate`:

```
Call to virDomainCreate failed: Network not found: no network with matching name 'lab-57'
```

Traceback anchor: `vagrant-libvirt/action/handle_storage_pool.rb:63` and
`handle_box_image.rb:127`.

---

## Root cause diagnosis

Fedora 44 ships **modular libvirt**: `libvirtd` (monolithic, system) is active
but the **per-user** `virtqemud` daemon is also running:

```
/run/user/1000/libvirt/virtqemud-sock   (present and active)
```

vagrant-libvirt 0.11.2 constructs its connection URI as `qemu:///system`
(driver = kvm, qemu_use_session = false, LIBVIRT_DEFAULT_URI unset).
However, on Fedora 44 with the modular stack, **`qemu:///system` resolves to
the monolithic `libvirtd`, while the box storage pool (`default`) and the
domains vagrant creates live under the per-user `virtqemud`
(`qemu:///session`)**.

Evidence:

- Box images are written to `~/.local/share/libvirt/images/` — this is the
  path of the **session** default storage pool.
- `virsh -c qemu:///system pool-list --all` → **empty** (no pools in system
  daemon).
- `virsh -c qemu+unix:///session?socket=/run/user/1000/libvirt/virtqemud-sock
  pool-list --all` → `default  active`.
- `virsh -c qemu+unix:///session?socket=... net-list --all` → **empty** (our
  `lab-57` network was created in the system daemon, not the session daemon).

So vagrant-libvirt's `libvirt_networks()` call queries the system daemon (where
`lab-57` exists), finds a match, writes the domain XML with `source
network='lab-57'`, but then `virDomainCreate` is executed against the **session
daemon** where `lab-57` does not exist → "Network not found".

The storage pool discrepancy (system has none, session has `default`) further
confirms the split: vagrant-libvirt is using two different daemons for different
operations, or it consistently uses the session daemon and the `lab-57` network
we created in the system daemon is simply invisible to it.

---

## Questions for the controller

1. **Which URI should `LIBVIRT_DEFAULT_URI` be set to** on this Fedora 44
   machine to make vagrant-libvirt 0.11.2 use a single daemon consistently?
   Options:
   - `qemu:///system` — requires the system daemon to have the `default`
     storage pool (needs `virsh pool-define` + `pool-start` as root), and the
     private network must also be in the system daemon.
   - `qemu:///session` (or the explicit socket URI above) — the session daemon
     already has the `default` pool; the private network must be created there.
   - Something else on Fedora 44 modular libvirt.

2. **Does the Vagrantfile need a `libvirt__network_name` option** so that
   vagrant-libvirt looks up the network by name rather than by IP match?
   The lab cannot be edited (no commits inside the submodule), but
   `LIBVIRT_DEFAULT_URI` can be set in the shell.

3. **Is there a supported way to run vagrant-libvirt 0.11.2 on Fedora 44 with
   the modular libvirt stack** (virtqemud per-user), or must the monolithic
   `libvirtd` be the sole daemon?

Current state of VMs: `vagrant status` → all four machines `not created`.
Current networks in system daemon: `default`, `isolated`, `lab-57` (active).
Current networks in session daemon: none.
Current pools in system daemon: none.
Current pools in session daemon: `default` (active, path
`~/.local/share/libvirt/images/`).

---

## Fix applied — second attempt

### check-host.sh output (after setup-host.sh re-run)

```
ok /dev/kvm present
ok user in group libvirt
ok vagrant 2.3.4
ok vagrant-libvirt plugin 0.11.2
ok ansible 2.20.7
ok LIBVIRT_DEFAULT_URI unset
ok qemu:///system reachable without sudo
ok system pool 'default' exists (/var/lib/libvirt/images)
ok system network 'default' exists
info system networks: default isolated  
info system domains:
```

---

## Q30.01 — Phase L0 with 6.9.26 (LAB_MEM=4096 TOOLS_MEM=2048)

### e2e.sh + site.yml — PLAY RECAP

```
dse-node-1.lab             : ok=91   changed=5    unreachable=0    failed=0    skipped=28   rescued=0    ignored=0
dse-node-2.lab             : ok=62   changed=0    unreachable=0    failed=0    skipped=24   rescued=0    ignored=0
dse-node-3.lab             : ok=62   changed=0    unreachable=0    failed=0    skipped=24   rescued=0    ignored=0
tools-node-1.lab           : ok=32   changed=13   unreachable=0    failed=0    skipped=23   rescued=0    ignored=0
```

### dataset.yml — PLAY RECAP

```
tools-node-1.lab           : ok=5    changed=1    unreachable=0    failed=0    skipped=0    rescued=0    ignored=0
```

### verify.yml — PLAY RECAP

```
dse-node-1.lab             : ok=7    changed=0    unreachable=0    failed=0    skipped=0    rescued=0    ignored=0
dse-node-2.lab             : ok=7    changed=0    unreachable=0    failed=0    skipped=0    rescued=0    ignored=0
dse-node-3.lab             : ok=7    changed=0    unreachable=0    failed=0    skipped=0    rescued=0    ignored=0
tools-node-1.lab           : ok=7    changed=0    unreachable=0    failed=0    skipped=0    rescued=0    ignored=0
```

### nodetool status (dse-node-1)

```
Datacenter: dc1
===============
Status=Up/Down
|/ State=Normal/Leaving/Joining/Moving/Stopped
--  Address        Load       Tokens       Owns (effective)  Host ID                               Rack
UN  192.168.57.11  150.28 KiB  8            100.0%            d2c68b8d-c2c1-46f2-9995-b26052e1f4ec  rack1
UN  192.168.57.12  172.83 KiB  8            100.0%            4b16abfe-06b6-4a09-a7ec-49ea91577262  rack2
UN  192.168.57.13  143.82 KiB  8            100.0%            2f20c5c0-1ad3-479c-97fc-71e9ae574119  rack3
```

### nodetool describecluster (dse-node-1)

```
Cluster Information:
	Name: dse-lab
	Snitch: org.apache.cassandra.locator.GossipingPropertyFileSnitch
	DynamicEndPointSnitch: enabled
	Partitioner: org.apache.cassandra.dht.Murmur3Partitioner
	Schema versions:
		5d9e9d35-47f9-3bcb-9c01-b40c716a2313: [192.168.57.11, 192.168.57.12, 192.168.57.13]
```

---

## Q30.02 — CC5 tarball and phase L2 (LAB_NODES=1 CC5_NODES=1 LAB_MEM=4096 TOOLS_ENABLED=false)

CC5 tarball built from the `dse-to-cc5` branch HEAD with JDK 17:
`ant -Dno-checkstyle=true -Drat.skip=true artifacts` →
`build/dse-db-5.0.7.0-SNAPSHOT-bin.tar.gz` (210 MB) copied to
`ansible/artifacts/cc5-5.0.7.0-SNAPSHOT-bin.tar.gz`.

### cc5.yml — PLAY RECAP

```
cc5-node-1.lab             : ok=47   changed=15   unreachable=0    failed=0    skipped=6    rescued=0    ignored=0
```

### nodetool status (cc5-node-1)

```
Datacenter: dc1
===============
Status=Up/Down
|/ State=Normal/Leaving/Joining/Moving
--  Address        Load        Tokens  Owns (effective)  Host ID                               Rack
UN  192.168.57.21  113.47 KiB  8       100.0%            8934c56e-2145-4ff9-bf3b-dce9d1cf5f94  rack1
```

---

## Q30.03 — Storage gates against 6.9.26

### rollback-format-check.yml — last Report msg

```
"msg": "DSE read the CC5-written bb sstable: 201 rows, tricky rows identical. partitions dumped: 202"
```

PLAY RECAP:
```
cc5-node-1.lab             : ok=11   changed=4    unreachable=0    failed=0    skipped=0    rescued=0    ignored=0
dse-node-1.lab             : ok=13   changed=6    unreachable=0    failed=0    skipped=0    rescued=0    ignored=0
```

### dse-write-t-sstable.yml — last Report msg

```
"msg": "18 components fetched to /home/eolivelli/dev/cassandra/docs/dse-to-cc5/lab/captures/dse-t-sstable-6.9.26-0c77b67"
```

PLAY RECAP:
```
dse-node-1.lab             : ok=9    changed=4    unreachable=0    failed=0    skipped=0    rescued=0    ignored=0
```

### read-dse-sstable-cold-check.yml — last Report msg

```
"msg": " count\n-------\n   197\n(1 rows)\nAggregation query used without partition key\n id | ck  | v\n----+-----+-------\n 25 | ck2 | val50\n(1 rows)\n id | ck   | v    | s\n----+------+------+----\n  2 |  ck1 | null | 20\n  2 |  ck2 | val4 | 20\n  3 | null | null | 30\n(3 rows)\nfiles: bb-1-bti-CompressionInfo.db bb-1-bti-Data.db bb-1-bti-Digest.crc32 bb-1-bti-Filter.db bb-1-bti-Partitions.db bb-1-bti-Rows.db bb-1-bti-SAI+ca+GroupComplete.db bb-1-bti-SAI+ca+GroupMeta.db bb-1-bti-SAI+ca+PrimaryKeyBlockOffsets.db bb-1-bti-SAI+ca+PrimaryKeyBlocks.db bb-1-bti-SAI+ca+PrimaryKeyTrie.db bb-1-bti-SAI+ca+TokenValues.db bb-1-bti-SAI+ca+t_v_sai+ColumnComplete.db bb-1-bti-SAI+ca+t_v_sai+Meta.db bb-1-bti-SAI+ca+t_v_sai+PostingLists.db bb-1-bti-SAI+ca+t_v_sai+TermsData.db bb-1-bti-Statistics.db bb-1-bti-TOC.txt \nlog:\nINFO  [main] 2026-09-25T09:39:40,786 BtiFormat.java:315 - Trie index format current version: bb\n..."
```

PLAY RECAP:
```
cc5-node-1.lab             : ok=19   changed=5    unreachable=0    failed=0    skipped=0    rescued=0    ignored=0
```

---

## Q30.04 — Captures (phase L1) on the 6.9.26 cluster

Captures run on the 3-node 6.9.26 cluster (before destroy):
`capture-start.yml -e capture_tag=l1-6926`, then `verify.yml` (all assertions
passed) and cqlsh writes/reads at `CONSISTENCY QUORUM` from the tools box
(`lab.types_all` count=300, `lab.wide` count=5000), then
`capture-stop.yml -e capture_tag=l1-6926`.

### capture-start.yml — PLAY RECAP

```
dse-node-1.lab             : ok=4    changed=1    unreachable=0    failed=0    skipped=0    rescued=0    ignored=0
dse-node-2.lab             : ok=4    changed=1    unreachable=0    failed=0    skipped=0    rescued=0    ignored=0
dse-node-3.lab             : ok=4    changed=1    unreachable=0    failed=0    skipped=0    rescued=0    ignored=0
```

### capture-stop.yml — PLAY RECAP

```
dse-node-1.lab             : ok=3    changed=2    unreachable=0    failed=0    skipped=0    rescued=0    ignored=0
dse-node-2.lab             : ok=3    changed=2    unreachable=0    failed=0    skipped=0    rescued=0    ignored=0
dse-node-3.lab             : ok=3    changed=2    unreachable=0    failed=0    skipped=0    rescued=0    ignored=0
```

### .pcap file sizes (above 5 MB — kept on machine, not committed)

```
5.0M  captures/l1-6926/l1-6926-dse-node-3.lab.pcap
7.2M  captures/l1-6926/l1-6926-dse-node-1.lab.pcap
7.2M  captures/l1-6926/l1-6926-dse-node-2.lab.pcap
```
