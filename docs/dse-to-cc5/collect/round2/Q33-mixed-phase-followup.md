# Q33 — Mixed-phase behaviour: access controls, hints, responses, reads

Stages 4, 7, 9 and 10 raised questions only the DSE source can answer. Answer from the DSE 6.9 source
(6.8 where it differs), no code shared, as usual. Each answer: the behaviour, the class and method names,
and your confidence.

### Q33.01 — RESTRICT and AUTHORIZE FOR
Where does DSE 6.8/6.9 store `RESTRICT` and `AUTHORIZE FOR` (we see `restricted` and `grantables` sets in
`system_auth.role_permissions`)? Are there other places (other tables, caches, `dse.yaml`) that restrict
access? How are restrictions combined with grants inherited from other roles?

### Q33.02 — Row-level access control (RLAC)
How is RLAC stored and enforced: the `rows/<target>/data/<ks>/<table>` resources, the table `extensions`
keys (exact key names and value format), `authorization_options.row_level_access_controls` in `dse.yaml`?
Without RLAC data, does a role with `SELECT` on a table see every row? Which extension keys does DSE
write for search and graph tables (so we can tell them apart from RLAC)?

### Q33.03 — Hints towards and from a non-DSE peer
1. Does DSE 6.9 answer a HINT received from an OSS-dialect peer (version 11) with any response?
2. Does DSE's hint dispatcher to an OSS-dialect peer wait for a response?
3. Does DSE deliver hints only to peers that gossip the same schema version (`isSameSchemaVersion`-like gate)?

### Q33.04 — Responses at OSS_3014
1. What does DSE do with a `REQUEST_RESPONSE`/`INTERNAL_RESPONSE` whose id has no callback: drop silently,
   log (level), or close the connection?
2. Does DSE check verb id 4 against 23 against the callback, or route by id only?
3. Which verb id does DSE use on the wire for the responses to ECHO, TRUNCATE, SCHEMA.VERSION and
   SCHEMA.PULL at OSS_3014?
4. Is the timestamp in a DSE response header the start of the operation or the time the response was built?

### Q33.05 — Reads at OSS_3014
1. Is DSE's read digest at OSS_3014 byte-identical to Cassandra 3.0.14's for the same partition?
2. Does DSE handle `DataLimits` GROUP BY kinds at ordinals 2/3 with an `AggregationSpecification` kind of 2
   (selector) as A13 describes?
3. For a `ColumnFilter` with header `0x03` whose fetched columns contain no static column, does DSE fetch all
   static columns?
4. Does DSE reject a map-entry comparison with an operator other than `=`?
5. What is DSE's native-protocol paging state format for protocol v4/v5 (to page across coordinators of the
   two products)?

### Q33.06 — SAI on-disk version during a rollback
Which SAI on-disk versions can DSE 6.8 and 6.9 read (we write SAI `aa`/`ca` compatible files?). If an
upgraded node flushes or compacts an SAI-indexed table, can DSE read the resulting index files after a
rollback, or must it rebuild the index?
