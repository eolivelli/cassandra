# Q04 — Gossip, membership and version awareness

Goal: know exactly what a DSE 6.9 node publishes in gossip, what it expects from peers, and how it
reacts to a peer that is not DSE (a CC5 node advertising release version `5.0.x`).

Hints: `org.apache.cassandra.gms.ApplicationState`, `VersionedValue`, `Gossiper`, `EndpointState`,
`com.datastax.bdp.gms.DseState`, `ClusterVersionBarrier`, `EndpointStateTracker*`, `StorageService`.

### Q04.01 — ApplicationState table
Full list of `ApplicationState` constants with ordinals, and for each: whether DSE 6.9 publishes it,
which class writes it, the value format (examples with placeholders, e.g. `NORMAL,<token>`,
`<ip>` vs `<ip>:<port>`), and whether DSE 6.9 reads it from peers.

### Q04.02 — Unknown ordinals
What does DSE do when a received `EndpointState` contains an ordinal it does not know (larger than
its enum)? (Exception type and effect: message dropped, state partially applied, connection closed.)
CC5 publishes ordinals up to 20 and reserves up to 29; we must know whether that breaks DSE.

### Q04.03 — `DSE_GOSSIP_STATE`
Ordinal, value format (JSON keys with types and example values, compression marker/header and
algorithm, maximum size), which keys are mandatory, and — most important — what DSE does when a
peer has **no** `DSE_GOSSIP_STATE`: is the peer treated as a non-DSE Cassandra node? Which features
change behaviour for such a peer (workload routing, search, analytics, NodeSync, leases, insights,
health, `nodetool status` output)? Does anything refuse to operate?

### Q04.04 — `RELEASE_VERSION` handling
Describe every place DSE parses a peer's `RELEASE_VERSION` (or `dse_version` from `DSE_GOSSIP_STATE`)
and compares it: minimum accepted versions, "cluster is upgrading" detection, feature gating
(`ClusterVersionBarrier`), schema pull decisions, streaming decisions, `nodetool` output. For each
comparison state what happens when the peer reports `5.0.x` (a major greater than DSE's Cassandra
base): is it "newer, fine", "unknown, refuse", or "parse error"? Give log message texts.

### Q04.05 — Version barrier
Describe `ClusterVersionBarrier` (or its real name): what it tracks, what it gates, whether an
unrecognised peer version keeps the barrier closed forever, and whether that blocks anything a
DSE node needs to keep serving reads and writes during the upgrade.

### Q04.06 — `NET_VERSION` handling
How DSE converts a peer's `NET_VERSION` string into a messaging version, what it does with values
it does not know (`12`, `13`, `110`), and whether the value affects serialization before a
handshake has happened (e.g. for hints or the first gossip message).

### Q04.07 — Addresses and ports in gossip
Which of `INTERNAL_IP`, `INTERNAL_ADDRESS_AND_PORT`, `RPC_ADDRESS`, `NATIVE_ADDRESS_AND_PORT`, `STATUS`,
`STATUS_WITH_PORT` DSE 6.9 publishes and reads; whether it tolerates values with a `:port` suffix; and
whether it publishes `STORAGE_PORT_SSL` or similar (we saw a note that DSE's ordinal 18 is
`STORAGE_PORT_SSL` while OSS 4.0's is `STATUS_WITH_PORT`; confirm and give both formats).

### Q04.08 — Shadow round and seeds
Describe the shadow round at startup: what is sent, what the node waits for, timeouts for seeds and
non-seeds, and what it does if a seed answers with an `EndpointState` map that contains a CC5 node.
Also: does DSE require seeds to be DSE nodes?

### Q04.09 — Cluster id and partitioner checks
For the SYN validation: the exact value compared as "cluster id" (cluster name? a UUID from
`system.local`?), the partitioner string compared (class name, full or simple), what happens on
mismatch (log text, message dropped, node marked?), and whether these are also checked in the
shadow round.

### Q04.10 — Failure detection and echo
Phi failure detector settings (`phi_convict_threshold` default), gossip interval, `ECHO` usage when
a peer flips to alive, and whether a peer that never answers `ECHO` is kept "dead" (we must make sure
our echo responses satisfy DSE).

### Q04.11 — `system.local` and `system.peers`
Full column list (name, CQL type) of DSE 6.9's `system.local`, `system.peers` and any other peer
metadata table (`peers_v2`? `dse_*`?). Say which columns DSE clients (drivers, OpsCenter, `nodetool`)
depend on and which are filled from `DSE_GOSSIP_STATE` (workload, workloads, graph, server_id, dse_version).

### Q04.12 — Down/removal/replace flows
What happens in gossip when a node is stopped and restarted with a different `RELEASE_VERSION` and
`NET_VERSION` but the same host id and tokens: does DSE accept it as the same node? Anything special
in `STATUS` transitions (`shutdown`, `NORMAL`) that CC5 must emit in the pre-4.0 format?

### Q04.13 — Differences in 6.8 (also 6.8)
Anything in Q04.01–Q04.12 that differs between DSE 6.8 latest and 6.9 latest.
