# Q14 — Gossip: ordinal collisions, cluster checks, version parsing

Round-1 references: A04.01–A04.12, A01.06, A05.04. Our code already translates gossip states for
pre-4.0 peers (ordinals 7/15/17/21) — we need the remaining facts from the DSE side.

### Q14.01 — Ordinal table, re-verified from the enum
Re-read `ApplicationState` and give the full table again: ordinal, name, and for each the class and
method that **reads** it on the receiving side (not just who writes it). Confirm 22–31 are padding.
State that A04.07's "OSS 4.0 ordinal 18 = STATUS_WITH_PORT" was wrong (it is 17) if you agree.

### Q14.02 — Unknown ordinals and bad values, from the code
Read `EndpointState`'s deserializer and `Gossiper.applyStateLocally`/`applyNewStates`. Give
numbered steps for: (a) ordinal ≥ 32 received, (b) ordinal 22–31 received, (c) ordinal 15/16/17/18/19
received with a non-numeric value (e.g. `10.0.0.1:7000` or `NORMAL,-1234`), (d) ordinal 20 received
with a non-numeric value (e.g. a JSON object), (e) ordinal 9 received with a value that is not JSON.
For each: exception type if any, whether the whole `EndpointState` is dropped, partially applied,
or the node crashes the gossip stage, and the log line.

### Q14.03 — `maybeBelongsInCluster` with no `DSE_GOSSIP_STATE`
Give the exact rules of `maybeBelongsInCluster(from, epState)` (and any similar helper used by the
ACK, ACK2 and ECHO handlers): return value when ordinal 9 is absent, when present but without
`cluster_name`/`partitioner_name`, when present with matching values, and when the endpoint is not
yet known. Then confirm, per handler (SYN, ACK, ACK2, ECHO, SHUTDOWN), whether a message from a peer
**without** `DSE_GOSSIP_STATE` is processed normally.

### Q14.04 — `SCHEMA_COMPATIBILITY_VERSION` (ordinal 20)
Its value in 6.9 (`2`?), the class that publishes it, every consumer (`isSchemaCompatibleWith`,
pull/push decisions, `nodetool` output), and the behaviour for a peer whose ordinal 20 is absent
(treated as incompatible? as compatible? logs?). Then: the behaviour of DSE's schema pull scheduler
when a peer is incompatible but has a different `SCHEMA` (ordinal 2) value for hours: log lines and
their frequency, retries, metrics, anything an operator would see.

### Q14.05 — Minimal `DSE_GOSSIP_STATE`, in case we publish one
If a peer publishes ordinal 9 with only `{"cluster_name":…, "partitioner_name":…, "workload":"Cassandra",
"workloads":"Cassandra", "active":true, "dse_version":"6.9.25", "graph":false, "server_id":""}`, which
consumers would misbehave (missing keys → exceptions?). Give the list of keys that `DseState`
parsing requires versus tolerates absent, with the type it expects for each. Say what
`dse_version` would trigger if set to a non-DSE string such as `"5.0.7"` and if absent.

### Q14.06 — Parsing of our `RELEASE_VERSION`
Our node publishes `5.0.7.0` (four components) possibly followed by `-<git sha>`. For every place
that parses a peer's `RELEASE_VERSION` (`ProductVersion.Version`, `CassandraVersion` if used
anywhere, `supportsSerialEcho`, `ClusterVersionBarrier`, `nodetool`, drivers' `system.peers`),
say whether `5.0.7.0`, `5.0.7.0-abc1234` and `5.0.7.0-SNAPSHOT` parse and what happens on failure.

### Q14.07 — `INTERNAL_IP`, `NATIVE_TRANSPORT_ADDRESS`, `STATUS` consumers
Which DSE code reads ordinal 7 and 8, and what it does when 7 is absent (we do not publish
`INTERNAL_IP`). How `preferred_ip` in `system.peers` is derived. Whether `STATUS` (0) values with
extra components (e.g. `NORMAL,<token>` vs `NORMAL,<token>,<port>`) are tolerated.

### Q14.08 — Heartbeat, generation and version rules
Any DSE deviation from Apache 3.x in generation/version comparison, in the "restarted node with
lower generation" handling, and in `Gossiper.markAlive`/`ECHO` sequencing (what DSE needs from us
to mark us UP: an ECHO response only?).

### Q14.09 — Every consumer of `NET_VERSION`
List every method that reads a peer's `NET_VERSION` (ordinal 11) and what it does with it, including
`nodetool gossipinfo`, `supportsNodeSync`, hints, `MessagingService` pre-population, and any
"is peer OSS?" helper. We must decide what to publish (`11`, `12`, or our own `110`).

### Q14.10 — Shadow round and seed answers
What a DSE seed answers to a shadow-round SYN from an OSS peer, and what a DSE node does when its
shadow round receives an `EndpointState` for a peer whose ordinal set is the 3.x set (no 15–21).
