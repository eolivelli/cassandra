# Answers to Q23 — Node metadata files follow-up (version 2, Q23.06 only)

| | |
|---|---|
| Questionnaire | `Q23-nodes-file-followup.md` (Q23.06) |
| DSE version inspected | `6.9.25` (tag `6.9.25`, commit `744b7d05e5`) |
| Collector | bob |
| Date | 2025-08-14 |
| Completeness | 1 answered / 1 total, 0 UNANSWERED |

---

### Q23.06 — Reconcile A23.01 with A14.01

**Answer.**

**`gossip/GossipState.java` does NOT exist in `bdp/dse-db`.** The file `org/apache/cassandra/gossip/GossipState.java` is part of the non-DSE (Apache Cassandra) codebase in this repository, not the DSE source tree. A23.01 incorrectly cited it as the source of gossip state ordinals for DSE.

**Which class fills `NodeInfo.releaseVersion` and `NodeInfo.dseVersion` for a peer:**

The peer's `NodeInfo` (stored in `Peers.peers` map as `PeerInfo` objects) is populated from gossip by **`Gossiper.getEndpointInfo(InetAddress ep)`** (`bdp/dse-db/src/java/org/apache/cassandra/gms/Gossiper.java:2176-2195`). This method reads the `EndpointState` for the peer and extracts:

| Peer field | Source in gossip | Code path |
|------------|------------------|-----------|
| `releaseVersion` | `ApplicationState.RELEASE_VERSION` (ordinal **5**) | `EndpointState.getReleaseVersion()` → `getApplicationState(ApplicationState.RELEASE_VERSION)` → parses `VersionedValue.value` as `ProductVersion.Version` |
| `dseVersion` | `ApplicationState.DSE_GOSSIP_STATE` (ordinal **9**) → JSON key `"dse_version"` | `DseState.getDseVersion(EndpointState)` → `doGetState(state)` → `getValues(VersionedValue)` (parses JSON) → `values.get("dse_version")` → wraps in `ProductVersion.Version` |

If the gossip state is absent (e.g., peer not yet seen), both fall back to the persisted `nodes/peers` file via `Nodes.nodes().map(ep, NodeInfo::getReleaseVersion)` / `getDseVersion()`.

**Gossip state ordinals in DSE 6.9.25 (`bdp/dse-db/src/java/org/apache/cassandra/gms/ApplicationState.java:20-55`):**

| Ordinal | State | Notes |
|---------|-------|-------|
| 0 | `STATUS` | |
| 1 | `LOAD` | |
| 2 | `SCHEMA` | |
| 3 | `DC` | |
| 4 | `RACK` | |
| **5** | **`RELEASE_VERSION`** | Carries the Cassandra release version string (e.g., `"4.0.0.6855"`) |
| 6 | `REMOVAL_COORDINATOR` | |
| 7 | `INTERNAL_IP` | |
| 8 | `NATIVE_TRANSPORT_ADDRESS` | |
| **9** | **`DSE_GOSSIP_STATE`** | JSON map containing multiple DSE-specific keys: `"dse_version"`, `"workload"`, `"workloads"`, `"coreIndexingStatus"`, `"secondaryIndexStatus"`, `"active"`, `"blacklisted"`, `"health"`, `"cluster_name"`, `"partitioner_name"`, `"server_id"`, `"dsefs_state"` |
| 10 | `SEVERITY` | |
| 11 | `NET_VERSION` | |
| 12 | `HOST_ID` | |
| 13 | `TOKENS` | |
| 14 | `NATIVE_TRANSPORT_READY` | |
| 15 | `NATIVE_TRANSPORT_PORT` | |
| 16 | `NATIVE_TRANSPORT_PORT_SSL` | |
| 17 | `STORAGE_PORT` | |
| 18 | `STORAGE_PORT_SSL` | |
| 19 | `JMX_PORT` | |
| 20 | `SCHEMA_COMPATIBILITY_VERSION` | |
| **21** | **`DISK_USAGE`** | Carries disk usage info, **not** DSE version |
| 22–31 | `X1`–`X10` | Padding |

**There is no `DSE_VERSION` gossip state.** The DSE version is a **JSON key inside `DSE_GOSSIP_STATE`** (ordinal 9), not a separate `ApplicationState` enum value.

**Which answer was wrong:**

- **A23.01 was wrong.** It claimed:
  - `release_version` comes from gossip ordinal **15** (actually ordinal 5, `RELEASE_VERSION`)
  - `dse_version` comes from a `DSE_VERSION` state at ordinal **21** (no such state exists; ordinal 21 is `DISK_USAGE`; DSE version is in `DSE_GOSSIP_STATE` at ordinal 9)
  - It cited `org/apache/cassandra/gossip/GossipState.java`, which does not exist in `bdp/dse-db`.

- **A14.01 was correct** on the ordinals it reported for `ApplicationState` (`RELEASE_VERSION` at 5, `DISK_USAGE` at 21, no `DSE_VERSION` state). The review's summary of A14.01 ("has `RELEASE_VERSION` at 5, `DISK_USAGE` at 21 and no `DSE_VERSION` state") matches the `bdp/dse-db` source exactly.

**Evidence.**
- `bdp/dse-db/src/java/org/apache/cassandra/gms/ApplicationState.java:20-55` (enum with ordinals)
- `bdp/dse-db/src/java/org/apache/cassandra/gms/EndpointState.java:183-189` (`getReleaseVersion()` reads `ApplicationState.RELEASE_VERSION`)
- `bdp/dse-db/src/java/com/datastax/bdp/gms/DseState.java:97, 466-480` (`DSE_VERSION` constant = `"dse_version"`; `getDseVersion()` extracts from `DSE_GOSSIP_STATE` JSON)
- `bdp/dse-db/src/java/org/apache/cassandra/gms/Gossiper.java:2176-2195` (`getEndpointInfo()` reads both from `EndpointState` and `DseState`)

**Confidence.** HIGH

**Notes.** The local node's `releaseVersion` and `dseVersion` are set at startup from `ProductVersion.getReleaseVersion()` and `ProductVersion.getDSEVersion()` (`Nodes.java:935-936`). Peers' values are updated asynchronously via gossip as described above. The `nodes/peers` msgpack file is a persisted cache of the gossip-derived `PeerInfo` objects.