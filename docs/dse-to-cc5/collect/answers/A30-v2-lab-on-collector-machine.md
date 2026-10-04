# A30-v2 — Lab on the collector's machine (second run)

DSE tag: 6.9.26 / commit 0c77b67  
CC5 build: dse-to-cc5 branch HEAD, `build/dse-db-5.0.7.0-SNAPSHOT-bin.tar.gz`, JDK 17  
Machine: Fedora Linux 44 (Workstation Edition), kernel 7.2.5-200.fc44.x86_64,  
32 GB RAM (~20 GB available after VMs destroyed), 22 vCPUs.  
Vagrant 2.3.4, vagrant-libvirt 0.11.2, ansible-core 2.20.7.

Note: A30 (commits `1f8e7050de`, `d5ecedf3de`) is reviewed in REVIEW-ROUND3 and
is not overwritten. This file records the fresh run requested after the Q40 sessions.
The earlier VMs (mixed DSE 6.9.26 / HCD 2.0 from Q39/Q40) were destroyed first.

---

## check-host.sh output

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

Run: `DSE_TARBALL=…/dse-6.9.26-0c77b67-bin.tar.gz LAB_MEM=4096 TOOLS_MEM=2048 test-env/scripts/e2e.sh`

### e2e.sh + site.yml — PLAY RECAP

```
dse-node-1.lab             : ok=89   changed=29   unreachable=0    failed=0    skipped=31   rescued=0    ignored=0
dse-node-2.lab             : ok=60   changed=23   unreachable=0    failed=0    skipped=27   rescued=0    ignored=0
dse-node-3.lab             : ok=60   changed=23   unreachable=0    failed=0    skipped=27   rescued=0    ignored=0
tools-node-1.lab           : ok=32   changed=15   unreachable=0    failed=0    skipped=23   rescued=0    ignored=0
```

### dataset.yml — PLAY RECAP

```
tools-node-1.lab           : ok=5    changed=3    unreachable=0    failed=0    skipped=0    rescued=0    ignored=0
```

### verify.yml — PLAY RECAP

```
dse-node-1.lab             : ok=8    changed=0    unreachable=0    failed=0    skipped=0    rescued=0    ignored=0
dse-node-2.lab             : ok=8    changed=0    unreachable=0    failed=0    skipped=0    rescued=0    ignored=0
dse-node-3.lab             : ok=8    changed=0    unreachable=0    failed=0    skipped=0    rescued=0    ignored=0
tools-node-1.lab           : ok=7    changed=0    unreachable=0    failed=0    skipped=0    rescued=0    ignored=0
```

### nodetool status (dse-node-1)

```
Datacenter: dc1
===============
Status=Up/Down
|/ State=Normal/Leaving/Joining/Moving/Stopped
--  Address        Load       Tokens       Owns (effective)  Host ID                               Rack
UN  192.168.57.11  154.38 KiB  8            100.0%            cdaebd38-bad8-40ee-bbc1-07346ca0d8a5  rack1
UN  192.168.57.12  161.6 KiB  8            100.0%            f6fb1363-52dd-4a58-814f-5d2d959279ff  rack2
UN  192.168.57.13  161.61 KiB  8            100.0%            b320f09f-3e08-42f8-a742-4946c1ecb025  rack3
```

### nodetool describecluster (dse-node-1)

```
Cluster Information:
	Name: dse-lab
	Snitch: org.apache.cassandra.locator.GossipingPropertyFileSnitch
	DynamicEndPointSnitch: enabled
	Partitioner: org.apache.cassandra.dht.Murmur3Partitioner
	Schema versions:
		f6ef37e9-107a-3a9c-8374-1593574f34f2: [192.168.57.11, 192.168.57.12, 192.168.57.13]
```

---

## Q30.04 — Captures (phase L1) on the 6.9.26 cluster

Captures run on the three-node 6.9.26 cluster before the L0 destroy:
`capture-start.yml -e capture_tag=l1-6926`, then `verify.yml` (all assertions passed)
and cqlsh reads at `CONSISTENCY QUORUM` from the tools box
(`lab.types_all` count=300, `lab.wide` count=5000), then
`capture-stop.yml -e capture_tag=l1-6926`.

### capture-start.yml — PLAY RECAP

```
dse-node-1.lab             : ok=5    changed=1    unreachable=0    failed=0    skipped=0    rescued=0    ignored=0
dse-node-2.lab             : ok=5    changed=1    unreachable=0    failed=0    skipped=0    rescued=0    ignored=0
dse-node-3.lab             : ok=5    changed=1    unreachable=0    failed=0    skipped=0    rescued=0    ignored=0
```

### capture-stop.yml — PLAY RECAP

```
dse-node-1.lab             : ok=3    changed=2    unreachable=0    failed=0    skipped=0    rescued=0    ignored=0
dse-node-2.lab             : ok=3    changed=2    unreachable=0    failed=0    skipped=0    rescued=0    ignored=0
dse-node-3.lab             : ok=3    changed=2    unreachable=0    failed=0    skipped=0    rescued=0    ignored=0
```

### .pcap file sizes (all below 5 MB — committed to captures/l1-6926/)

```
1.2M  captures/l1-6926/l1-6926-dse-node-1.lab.pcap
563K  captures/l1-6926/l1-6926-dse-node-2.lab.pcap
1.1M  captures/l1-6926/l1-6926-dse-node-3.lab.pcap
```

---

## Q30.02 — CC5 tarball and phase L2 (LAB_NODES=1 CC5_NODES=1 LAB_MEM=4096 TOOLS_ENABLED=false)

L0 cluster destroyed; fresh `up.sh` with `LAB_NODES=1 CC5_NODES=1 LAB_MEM=4096 TOOLS_ENABLED=false`,
then `site.yml` (DSE node only) and `playbooks/cc5.yml`.

CC5 tarball: `build/dse-db-5.0.7.0-SNAPSHOT-bin.tar.gz` from the `dse-to-cc5` branch HEAD (JDK 17,
`ant -Dno-checkstyle=true -Drat.skip=true artifacts`), copied to
`ansible/artifacts/cc5-5.0.7.0-SNAPSHOT-bin.tar.gz`.

### site.yml (DSE side, 1 node) — PLAY RECAP

```
cc5-node-1.lab             : ok=7    changed=0    unreachable=0    failed=0    skipped=3    rescued=0    ignored=0
dse-node-1.lab             : ok=89   changed=25   unreachable=0    failed=0    skipped=31   rescued=0    ignored=0
```

### cc5.yml — PLAY RECAP

```
cc5-node-1.lab             : ok=52   changed=16   unreachable=0    failed=0    skipped=7    rescued=0    ignored=0
```

### nodetool status (cc5-node-1)

```
Datacenter: dc1
===============
Status=Up/Down
|/ State=Normal/Leaving/Joining/Moving
--  Address        Load        Tokens  Owns (effective)  Host ID                               Rack
UN  192.168.57.21  113.48 KiB  8       100.0%            e74bbca9-e844-41e9-81f1-45bd04753df4  rack1
```

---

## Q30.03 — Storage gates against 6.9.26

All three gates run with `DSE_VERSION=6.9.26-0c77b67` exported.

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
"msg": " count\n-------\n   197\n(1 rows)\nAggregation query used without partition key\n id | ck  | v\n----+-----+-------\n 25 | ck2 | val50\n(1 rows)\n id | ck   | v    | s\n----+------+------+----\n  2 |  ck1 | null | 20\n  2 |  ck2 | val4 | 20\n  3 | null | null | 30\n(3 rows)\nfiles: bb-1-bti-CompressionInfo.db bb-1-bti-Data.db bb-1-bti-Digest.crc32 bb-1-bti-Filter.db bb-1-bti-Partitions.db bb-1-bti-Rows.db bb-1-bti-SAI+ca+GroupComplete.db bb-1-bti-SAI+ca+GroupMeta.db bb-1-bti-SAI+ca+PrimaryKeyBlockOffsets.db bb-1-bti-SAI+ca+PrimaryKeyBlocks.db bb-1-bti-SAI+ca+PrimaryKeyTrie.db bb-1-bti-SAI+ca+TokenValues.db bb-1-bti-SAI+ca+t_v_sai+ColumnComplete.db bb-1-bti-SAI+ca+t_v_sai+Meta.db bb-1-bti-SAI+ca+t_v_sai+PostingLists.db bb-1-bti-SAI+ca+t_v_sai+TermsData.db bb-1-bti-Statistics.db bb-1-bti-TOC.txt \nlog:\nINFO  [main] 2026-10-04T19:32:30,579 BtiFormat.java:317 - Trie index format current version: bb\n..."
```

PLAY RECAP:
```
cc5-node-1.lab             : ok=19   changed=5    unreachable=0    failed=0    skipped=0    rescued=0    ignored=0
```
