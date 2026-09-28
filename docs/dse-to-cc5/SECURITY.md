# Security: DSE access controls this software does not enforce

**Read this before upgrading a DSE 6 cluster.** The final runbook (stage 12) reproduces this page in
its first section, and the upgrade automation (stage 11) runs the same checks before touching a node.

DataStax Enterprise stores access controls that this software does not understand. Anything that
*restricts* access in DSE and is silently ignored here would **grant access after the upgrade**. The
project therefore **fails fast**: a node refuses to start in `internode_compatibility_mode: DSE_6`
while such controls exist (decision of the project owner, 2026-09-25, same rule as for DS-only
reads). The operator removes or replaces them on DSE before upgrading the first node.

## 1. Controls that would open access if ignored: the node refuses to start

| DSE control | Where DSE stores it | What would happen if ignored | Status |
|---|---|---|---|
| `RESTRICT` (per-role deny list, e.g. `RESTRICT SELECT ON ks.t TO analyst`) | `system_auth.role_permissions.restricted` (A33 Q33.01: the only store; a restriction on any role or parent resource wins) | The role regains every permission the restriction removed, typically through a grant inherited from another role. Nothing is logged. | Stage 9 refuses the start. Remedy on DSE before the upgrade: `UNRESTRICT`. Override: `-Dcassandra.internode_compatibility_mode.ignore_dse_restrictions=true`. |
| Row-level access control (RLAC: `RESTRICT ROWS ON <ks>.<table> USING <column>`, then `GRANT … ON ROWS` to targets) | `DSE_RLACA` key in the table `extensions` (value: the tenant column name), `rows/<target>/data/<ks>/<table>` resources in `system_auth.role_permissions`; enabled by `authorization_options.allow_row_level_security` in `dse.yaml` | A role limited to some rows of a table reads every row of it. | Q33.02 (A33). Stage 9 refuses both the `rows/` grants and any table with `DSE_RLACA`, whether or not RLAC is enabled in `dse.yaml` (fail closed). Remedy on DSE before the upgrade: `UNRESTRICT ROWS ON <ks>.<table>` and `REVOKE` the row grants. Override: `-Dcassandra.internode_compatibility_mode.ignore_dse_restrictions=true`. |

**Decision (2026-09-26), applied after Q33.02 (2026-09-28):** the stage 9 check refuses on the table extension key
`DSE_RLACA`, the only one DSE writes (by `RESTRICT ROWS`, removed by `UNRESTRICT ROWS`). Other extension keys are not
DSE access controls; the first startup pass lists them in one INFO line. The check reads `system_auth.role_permissions`
and the schema at startup in `DSE_6` mode. It refuses when any row has a non-empty `restricted` set or a `rows/…`
resource, or when a table carries `DSE_RLACA`. The refusal lists the roles, resources and tables (with the tenant
column) and the statements to run on DSE, for example:
```
internode_compatibility_mode DSE_6 refused: DSE access controls that this software does not enforce would grant access if ignored (found by this node's replica): row-level restricted tables in the schema [ks.t (tenant column tenant)]. Roll this node back to DSE (the rollback procedure of the runbook), remove them there (UNRESTRICT ROWS ON ks.t) and upgrade it again; or start with -Dcassandra.internode_compatibility_mode.ignore_dse_restrictions=true to drop them knowingly
```
The same list appears in `nodetool compatstatus` and, from the periodic check, at ERROR. The override is logged at
`WARN` on every start. **Limitation:** the tables come from each upgraded node's own schema, which DSE DDL does not
reach during the upgrade: a `RESTRICT ROWS` run on DSE after a node was upgraded is not detected, so `GRANT`,
`REVOKE`, `RESTRICT`, `UNRESTRICT`, `RESTRICT ROWS` and `UNRESTRICT ROWS` must not be run on DSE nodes during the
upgrade.

## Open items

- Answered by A33 (Q33.01, Q33.02): `RESTRICT` lives only in `role_permissions.restricted`; RLAC is the `DSE_RLACA`
  table extension plus `rows/…` grants. Still open, without effect on the refusal: how DSE treats a role with
  table-level `SELECT` on a table restricted to rows while RLAC is on.
- Confirmed in the lab (M1, DSE 6.8.65): DSE stores `GRANT MODIFY` as `UPDATE` + `TRUNCATE`. To confirm with the
  collector: whether DSE 6.9 does the same, and whether `GRANT UPDATE` alone exists as a user-facing grant.
- Override `ignore_dse_peer_workloads` (decision 3j): skips only DSE's `nodes/peers` workload records (stale entries
  or an unreadable file); it opens no access and cannot hide a search index, a non-core keyspace, `solr.data` or this
  node's own workload.

