# Q07 — Streaming, repair, NodeSync, hints delivery towards non-DSE peers

Goal: know what DSE 6.9 will refuse or attempt when a peer is a non-DSE node. During the mixed
period we intend to block bootstrap, decommission, rebuild, repair and NodeSync; we need to know
what DSE does on its own initiative (NodeSync is automatic, hints delivery is automatic).

Hints: `org.apache.cassandra.streaming.*`, `StreamSession`, `StreamMessage`, `repair.*`,
`com.datastax.bdp.nodesync.*`, `hints.HintsService`.

### Q07.01 — Streaming protocol version and handshake
The streaming protocol version constant(s), the stream init message layout, and whether DSE 6.9 can
stream with an OSS 3.0/3.11 peer, an OSS 4.0 peer, or only with DSE peers. What happens when a
stream is attempted with an incompatible peer (exception, log text, session failure)?

### Q07.02 — Operations that stream
For bootstrap, decommission, removenode, rebuild, repair sync, `nodetool refresh`/`import`: whether
DSE checks peers' versions before starting, and the log/exception text when the cluster is mixed.

### Q07.03 — Repair
Whether DSE 6.9 refuses to run a repair when any peer is not DSE or has a different version; whether
incremental/consistent repair sessions coordinate with OSS peers; what happens if a CC5 node
coordinates a full repair that includes a DSE replica (which verbs are used and whether they map
to OSS verb ids — cross-reference Q03.14).

### Q07.04 — NodeSync
Whether NodeSync validation skips ranges whose replicas include non-DSE nodes, what it logs, whether
it can be disabled cluster-wide with one setting and whether disabling it requires DDL (table option)
or only configuration. Whether NodeSync writes anything to `system_distributed` that a CC5 node would
misinterpret.

### Q07.05 — Hints
Whether DSE stores and later delivers hints for a peer that speaks an OSS dialect; how it serializes
the hint mutation for that peer (re-serialize at the peer's version, or send the stored bytes); what
it does if the peer's version is unknown at delivery time; the `max_hint_window` behaviour across
restarts with a version change.

### Q07.06 — Batchlog replay
Whether batchlog replay towards an OSS peer re-serializes the mutations at the peer's version.

### Q07.07 — Read repair and speculative retry
Whether DSE 6.9 sends read-repair mutations (or "repair" verbs) to OSS peers; any DSE-only read
repair mode; speculative retry verbs.

### Q07.08 — Counters
Counter mutation leader selection and forwarding: does DSE forward counter writes to OSS peers, and
with which verb.

### Q07.09 — Views
Materialized view mutation propagation towards OSS peers (verb, layout, whether it is blocked).

### Q07.10 — Differences in 6.8 (also 6.8)
Anything above that differs between 6.8 latest and 6.9 latest.
