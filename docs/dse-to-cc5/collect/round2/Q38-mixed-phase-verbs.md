# Q38 — DSE verbs refused to an OSS-dialect peer, and gossip churn

Lab milestone M2 on DSE 6.8.65 (one node upgraded to HCD 2.0 at messaging version 11) found two DSE behaviours.
Source questions for 6.8 and 6.9, facts only, as usual.

### Q38.01 — Verbs DSE will not send to a "legacy" peer
DSE logs `Cannot write message READS.MULTI_RANGE_READ ... to legacy node` (and, before NodeSync was disabled,
`READS.NODESYNC`), then closes and reopens that connection every ~100 ms until the read times out, dropping the other
messages queued on it. List every verb DSE refuses to send to a peer at an OSS dialect (OSS_30/OSS_3014), where the
check is (class, method), and what DSE does next: close the connection, fail the request, try another replica?

### Q38.02 — Keeping SAI reads away from upgraded nodes
When does DSE's SAI use `READS.MULTI_RANGE_READ` instead of a plain range read (always for SAI? only above a size?)?
Is there a setting (yaml key, JVM property, table option, per-query option) that makes DSE coordinate SAI queries
with the OSS range read verb, or exclude replicas that cannot receive the verb? Does DSE's replica selection know a
peer cannot receive a verb before trying it?

### Q38.03 — `state jump to NORMAL` every ~1.3 s
Each DSE node logs `Node /<upgraded node> state jump to NORMAL` plus two `TokenMetadata ... Updating topology` lines
about every 1.3 s for the upgraded node, while that node's gossip state (generation, STATUS version) does not change.
Which gossip input makes DSE's `StorageService.onChange`/`handleStateNormal` run again for an endpoint (a STATUS
versioned value seen again, a change in another application state such as TOKENS, HOST_ID, NET_VERSION, a DSE
state)? Which states does DSE compare to decide nothing changed?
