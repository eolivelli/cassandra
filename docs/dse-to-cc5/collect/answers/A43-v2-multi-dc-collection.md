# Answers to Q43 — Several data centers (version 2: corrections asked by Q45.0)

| | |
|---|---|
| Questionnaire | `Q43-multi-dc-collection.md` (version 2, asked by Q45.0 of `Q45-a43-follow-ups.md`) |
| DSE version inspected | `6.9.26` (tag `6.9.26`, commit `0c77b67`) |
| Collector | bob |
| Date | 2026-10-06 |
| Completeness | Q45.0 corrections only |

Only what changes is listed here. Everything else in `A43-multi-dc-collection.md` stands.

### Q43.00 — replaces A43 lines 18–31 (the count, the pasted lines and the sentence "The remaining 3 …")

The first `grep` of Q43.00, run again on the committed capture, prints:

```
9
```

The second `grep` of Q43.00, run again on the committed capture, prints:

```
Oct 05 16:11:08 li-befea34c-1f39-11b2-a85c-d67711a1a08d.ibm.com kernel: NVRM: nvCheckOkFailedNoLog: Check failed: Out of memory [NV_ERR_NO_MEMORY] (0x00000051) returned from _memdescAllocInternal(pMemDesc) @ mem_desc.c:1348
Oct 05 16:11:08 li-befea34c-1f39-11b2-a85c-d67711a1a08d.ibm.com kernel: dbus-broker invoked oom-killer: gfp_mask=0x140cca(GFP_HIGHUSER_MOVABLE|__GFP_COMP), order=0, oom_score_adj=200
Oct 05 16:11:08 li-befea34c-1f39-11b2-a85c-d67711a1a08d.ibm.com kernel:  oom_kill_process.cold+0xa/0xba
Oct 05 16:11:08 li-befea34c-1f39-11b2-a85c-d67711a1a08d.ibm.com kernel: Free swap  = 176kB
Oct 05 16:11:08 li-befea34c-1f39-11b2-a85c-d67711a1a08d.ibm.com kernel: [  pid  ]   uid  tgid total_vm      rss rss_anon rss_file rss_shmem pgtables_bytes swapents oom_score_adj name
Oct 05 16:11:08 li-befea34c-1f39-11b2-a85c-d67711a1a08d.ibm.com kernel: [   1366]   995  1366     3965      242      238        4         0    73728       25          -900 systemd-oomd
Oct 05 16:11:08 li-befea34c-1f39-11b2-a85c-d67711a1a08d.ibm.com kernel: oom-kill:constraint=CONSTRAINT_NONE,nodemask=(null),cpuset=user.slice,mems_allowed=0,global_oom,task_memcg=/user.slice/user-1000.slice/user@1000.service/app.slice/ptyxis-spawn-ff3311b7-c639-4eaa-9891-22b4435e22ed.scope,task=java,pid=87336,uid=1000
Oct 05 16:11:08 li-befea34c-1f39-11b2-a85c-d67711a1a08d.ibm.com kernel: Out of memory: Killed process 87336 (java) total-vm:14267784kB, anon-rss:5357836kB, file-rss:16kB, shmem-rss:32kB, UID:1000 pgtables:11292kB oom_score_adj:200
Oct 05 16:11:41 li-befea34c-1f39-11b2-a85c-d67711a1a08d.ibm.com kernel: NVRM: nvCheckOkFailedNoLog: Check failed: Out of memory [NV_ERR_NO_MEMORY] (0x00000051) returned from _memdescAllocInternal(pMemDesc) @ mem_desc.c:1348
```

A43 line 33 (the paragraph that starts "At 16:11:08 UTC") is withdrawn.

### Code fragments of A43, rewritten in words

| # | A43 line | A43 section | What is replaced | Replacement (words, no code) |
|---|---|---|---|---|
| 1 | 76 | Q43.06.4 | the field declaration in brackets after `Config.java:17` | a string field of DSE's `Config` class |
| 2 | 133 | Q43.05.1 | the call with its three arguments, in brackets (the empty ack) | the method that sends an ack, called with the sender address and two empty collections |
| 3 | 337 | Q43.02.1, row "How many" | the whole row (see Step 4) | Applies: yes. How: at most two endpoints; the setting `dse.batchlog.required_replica_count` can lower it. file:line: `BatchlogManager.java:85`. |
| 4 | 359 | Q43.02.3 | the call with its two arguments | the method that creates a counter-forwarding request, called with the endpoint and the counter mutation |
| 5 | 390 | Q43.07.1 | the assignment of the local endpoints | the write endpoints for the key are computed and then restricted to the local data center |
| 6 | 392 and 406 | Q43.07.1 | the assignment of the quorum (both lines) | the required participant count is set to majority: one more than half of the total participants |
| 7 | 396 | Q43.07.1, row "Prepare" | the quorum formula in the "Quorum" cell | one more than half of the total participant count |
| 8 | 415 | Q43.07.2 | the assignment of the consistency of a serial read | the commit-or-fetch consistency is set to `LOCAL_QUORUM` for a `LOCAL_SERIAL` read |
| 9 | 443 | Q43.04.0 (c) | the two conditions joined by "and" | the legacy socket is opened only when both encryption is enabled and the legacy-ssl-storage-port flag is true |
| 10 | 463–472 | Q43.04.2 | the whole item 2, drafting text included | Withdrawn: A45 Q45.2 replaces it. |
| 11 | 508 | Q43.08, before item 1 | the statement that skips an endpoint with a pull in flight | when an endpoint already has an in-flight pull request the scheduler skips it and moves to the next entry |
| 12 | 620 | Q43.10.1 | the comparison of the downtime with the window | if the endpoint's downtime exceeds the maximum hint window, no new hint is written for it |
| 13 | 626 | Q43.10.2 | the two formulas (the TTL and the expiration time) | the hint TTL is the smaller of the gc-grace-seconds at creation and the current smallest gc-grace-seconds of the tables; the expiration time is the creation time plus the smaller of that TTL and the maximum hint TTL |
| 14 | 630 | Q43.10.2 | the formula of a file's expiry | a hint file's estimated expiry is its last-modified time plus the smaller of the largest gc-grace-seconds of all tables and the maximum hint TTL |
| 15 | 634 | Q43.10.3 | the chain of calls that compares the schema versions | the schema manager checks whether its own version matches the gossip schema version of the address stored in the hints store |
| 16 | 642 | Q43.10.5 | the comparison of the current time, the window and the earliest hint | when the current time minus the maximum hint window is greater than the timestamp of the earliest stored hint for the host, no new hint is written |
| 17 | 663 | Q43.11.1 | the quorum formula in brackets | half of the replication factor, rounded down, plus one |
| 18 | 723 | Q43.12.2 | the call with its two arguments | the method that sends a read-repair request, called with the destination endpoint and the repair mutation |
| 19 | 164 | Q43.05.5 | the two assignments of the shadow round delay | for a non-seed node the delay is twice `RING_DELAY`; for a seed node it is `RING_DELAY` |
| 20 | 193 | Q43.03.1 | the method with its parameter types | the method that decides whether to compress a connection, taking the local host address and the remote host address as arguments |
| 21 | 196 | Q43.03.1, step 2 | the two equality tests | the method returns true if compression is `all`, or if compression is `dc` and the two data centers are not equal |
| 22 | 198 | Q43.03.1 | the two calls that decide "local" | the snitch's `getDatacenter` is called for the local address and for the remote address to obtain their respective data centers |
| 23 | 370 | Q43.02.4, step 2 | the call with its two arguments | the write endpoints are computed for the counter mutation's keyspace and partition key |
| 24 | 391 | Q43.07.1 | the assignment of the participants | the participant count is set to the total number of endpoints, live and pending |
| 25 | 446 | Q43.04.0 (d) | the calls with their arguments | when the peer's stored protocol version has changed, the connection identifier is updated by calling `portFor` with the peer's address, which in turn calls the secure variant of that method with the peer's address |
| 26 | 450 | Q43.04.1 | the chain of calls with their arguments | DSE checks whether to encrypt a connection by calling `shouldEncrypt` on the server encryption options with the peer's address |
| 27 | 480 | Q43.04.4 | the two calls with their arguments | the inbound encryption check calls `isEncryptionRequired` with the local broadcast address, and `shouldEncrypt` is evaluated on that local address |
| 28 | 529 | Q43.08.3 | the assignment of the constant | the maximum concurrency constant is set to the value of the JVM property `dse.schema.max_pull_requests_concurrency`, defaulting to 3 |
| 29 | 543 | Q43.08.5 | the constant written with its value | the in-flight limit of 3 at most concurrent pull requests across all endpoints |
| 30 | 564 | Q43.09.1 | the method with its parameter type | the method that sets the severity gossip value, taking a double as its argument |
| 31 | 628 | Q43.10.2 | the call with its three arguments | the hint-liveness check, called with the creation time, the current time, and the gc-grace-seconds of the table |
| 32 | 644 | Q43.10.5 | the call with its argument and the downtime written as an assignment | the earliest hint timestamp for the host is retrieved from `HintsService`, and the downtime is taken as zero because the peer is alive |
| 33 | 674–675 | Q43.11.2, steps 3 and 4 | the assignment of the index and the call that uses it | the index of the local node in the base endpoints list is found, and the view endpoint at that same index position is returned |
| 34 | 727 | Q43.12.3 | the call with its arguments | the read-repair request is sent by calling the messaging service's send method with the request addressed to the destination |
