# Lab design: real clusters for the DSE 6.9 → CC5 upgrade

Status: design, 2026-09-24. Implements WP0 (lab) and the first incarnation of WP11 (automation).
The lab is built on an existing in-house Ansible framework (`opensearch-ansible`: TLS-secured DSE
and HCD clusters from tarballs on RPM-based VMs, libvirt/Vagrant test environment, health-gated
rolling restarts, a tools box for clients). That framework is the template; the lab lives in its
own repository, `dse-to-cc5-lab`, so the upgrade playbooks can evolve without dragging the
OpenSearch parts along.

## 1. Hosts

* Any Linux host with KVM: the template's `test-env/scripts/setup-host.sh` installs libvirt,
  Vagrant with the libvirt provider and Ansible on Fedora (`dnf`) or Ubuntu (`apt`).
* VMs: AlmaLinux 9 (`almalinux/9` box), private network `192.168.57.0/24` (a different subnet and
  VM prefix from the template so both environments can coexist on one host).
* Sizing per VM: 2 vCPU, 6 GB (DSE with the plain Cassandra workload, 3 GB heap; Search is not
  deployed, it is not supported on CC5 anyway). A 3-node cluster plus a tools box needs ~24 GB.
* Optional extra VMs: a **reference node** running HCD 1.2 (built from `origin/hcd-1.2.3`) for
  golden captures of DSE ↔ HCD 1.2 traffic, and a standalone CC5 cluster for testing the CC5 role.

## 2. Repository layout (`dse-to-cc5-lab`)

```
ansible/
  site.yml                  DSE cluster (Cassandra workload) + tools box
  playbooks/
    dse.yml, dse-start.yml, dse-stop.yml, dse-rolling-restart.yml   (from the template)
    dataset.yml             creates the test schema and loads data from the tools box
    canary-start.yml / canary-stop.yml / canary-report.yml
    capture-start.yml / capture-stop.yml   tcpdump on the storage port, files fetched to the controller
    preflight.yml           the WP11 preflight report (read-only)
    upgrade-node.yml        one node: snapshot, drain, stop DSE, install CC5, render config, start, gate
    upgrade-cluster.yml     upgrade-node for every node, one at a time, canary gate between nodes
    rollback-node.yml       drain, stop CC5, delete CC5 commit logs, restore config, start DSE, gate
    drop-compat.yml         rolling restart with internode_compatibility_mode: NONE (refuses if DSE peers remain)
                            (since 3fs: storage_compatibility_mode: HCD_1, the switch to HCD_1)
    verify.yml              ring, schema versions, per-peer messaging versions, row counts vs. the data set
  roles/
    certificates, common, tools          (from the template, OpenSearch parts removed)
    dse, dse_security                    (from the template; default workload changed to Cassandra-only, TLS optional)
    cc5                                  new: installs an Apache-layout tarball (bin/cassandra, conf/), Java 17,
                                         renders conf/cassandra.yaml from the DSE node's settings, systemd unit `cc5`
    canary                               new: a small client on the tools box (Python driver) writing/reading
                                         continuously at several consistency levels, protocol v4 pinned
test-env/                                Vagrantfile + scripts (up, gen-inventory, e2e, destroy), from the template
```

Both products share `/var/lib/cassandra` on a node; the upgrade swaps the binary and the
service. `/opt/dse` (DSE) and `/opt/cc5` (CC5) coexist so a rollback is a service switch plus
the cleanup list.

## 3. What the CC5 role derives from the DSE node

The template renders `cassandra.yaml` by deep-merging overrides onto the tarball's pristine file.
The `cc5` role does the same with CC5's pristine `conf/cassandra.yaml`, taking every value that
must not change from the DSE inventory variables and the DSE node's rendered files:

| CC5 key | Source |
|---|---|
| `cluster_name`, `num_tokens`, `allocate_tokens_for_local_replication_factor`, `partitioner` | DSE inventory / DSE `cassandra.yaml` |
| `listen_address`, `broadcast_address`, `rpc_address`, `broadcast_rpc_address` | DSE `listen_address`, `broadcast_address`, `native_transport_address`, `native_transport_broadcast_address` |
| `storage_port`, `ssl_storage_port`, `native_transport_port` | same values |
| `seed_provider` seeds | DSE seeds, with `:7000` appended (4.0+ syntax) |
| `data_file_directories`, `commitlog_directory`, `saved_caches_directory`, `hints_directory`, `metadata_directory` | same paths (`metadata_directory` must be carried over: DSE has no default, A23.05) |
| `endpoint_snitch` + `cassandra-rackdc.properties` | `GossipingPropertyFileSnitch`, same `dc`/`rack` (`dc=Cassandra`, `rack=rack1` when the source used `DseSimpleSnitch`) |
| `authenticator`, `authorizer`, `role_manager` | `PasswordAuthenticator`, `CassandraAuthorizer`, `CassandraRoleManager` (DSE internal scheme data is compatible, A08.05) |
| `server_encryption_options`, `client_encryption_options` | same keystores when TLS is on (PKCS12 is accepted by 5.0); off by default in the lab |
| `storage_compatibility_mode` | `HCD_1` |
| `internode_compatibility_mode` | `DSE_6` (dropped by `drop-compat.yml`) |

*Superseded (2026-12-03, decision 3fs): no `internode_compatibility_mode`; `storage_compatibility_mode` is the mode of
the DSE release, `DSE_6_8` or `DSE_6_9`, and `drop-compat.yml` sets `HCD_1`.*
| `paxos_variant` | `v1` |
| JVM | `conf/jvm-server.options` + `jvm17-server.options`, heap as DSE's, `JAVA_HOME` = JDK 17 in the unit |

Everything else keeps CC5 defaults. Keys DSE has and CC5 does not (or renamed) are never copied
blindly: CC5 rejects unknown keys the same way DSE does (A18.05).

## 4. Phases and exit criteria

| Phase | What runs | Exit criterion |
|---|---|---|
| L0 | `e2e.sh`: VMs up, DSE 3 nodes (Cassandra workload) + tools box, `dataset.yml`, canary running | all nodes `UN`, one schema version, canary error-free for 10 min |
| L1 | `capture-start.yml` during L0 traffic; optional HCD 1.2 reference node joins and leaves | `.pcap` files for DSE ↔ DSE and DSE ↔ HCD 1.2 stored under `captures/` with the exact tarball versions |
| L2 | CC5 role tested standalone: a fresh CC5 cluster from `ant artifacts` on 3 more VMs | CC5 cluster `UN`, canary green (validates the role, not the upgrade) |
| L3 | `upgrade-node.yml` on one node with the compat build (M1 of the plan) | node `UN` on both sides for 1 h, per-peer versions 11, canary green |
| L4 | `upgrade-cluster.yml` (M4) | zero canary failures, all nodes CC5 in `DSE_6` |
| L5 | `rollback-node.yml` after 1 h mixed (M5) | node back on DSE, `UN`, canary green, row counts intact |
| L6 | `drop-compat.yml`, then storage mode advancement per existing docs | cluster in `NONE`, canary green |

*Since decision 3fs (2026-12-03): L6 is the switch to `HCD_1` (cluster in `HCD_1`); the lab has no later step.*

The same playbooks run against real hosts with a production-style inventory (`cluster-info.txt`
style discovery, as in the template's `configure-inventory-dse.sh`).

## 5. Data set and canary

* Data set (`dataset.yml`, run from the tools box with `cqlsh` and NoSQLBench or `cassandra-stress`):
  keyspace RF 3; tables covering every type, frozen and non-frozen UDTs, tuples, collections,
  counters, static columns, TTLs, wide partitions, tombstones; one materialized view; one SAI index
  (created on DSE, so its `class_name` is the DSE one: exercises the alias); LWT-managed rows;
  logged batches. Row counts per table are recorded to compare after every phase.
* Canary (`roles/canary`, Python driver, protocol v4): writes and reads its own keyspace at
  `ONE`, `LOCAL_QUORUM`, `QUORUM`, `ALL`, `SERIAL` (LWT), counters, batches; verifies
  read-your-writes; logs per-second success/failure/latency per coordinator; the report is fetched
  by `canary-report.yml`. Any failure during a node's upgrade window fails that phase.

## 6. Versions in the lab

* DSE: whatever DSE 6.x tarball is available for the environment (the Cassandra-only workload and
  the launcher/config layout are the same across 6.8 and 6.9; SAI on-disk versions differ, which
  matters only for L3+ on 6.9-specific behaviour). The definitive runs use DSE 6.9.25.
* HCD 1.2 reference: built from `origin/hcd-1.2.3` (`ant artifacts`), Java 11.
* CC5: `ant artifacts` of the `dse-to-cc5` branch (`build/<name>-bin.tar.gz`, Apache layout), Java 17.

## 7. Out of scope for the lab

Search, Graph, Analytics, DSEFS, LDAP/Kerberos, KMIP, multi-DC (a second DC can be added later by
inventory only).
