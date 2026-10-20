# Security: DSE access controls this software does not enforce

**Read this before upgrading a DSE 6 cluster.** The runbook (`RUNBOOK.md`, version 2.0; its full text in
`RUNBOOK-REFERENCE.md`) reproduces these rules in its section "Security first"; the preflight tool
(`dsepreflight`, runbook section 1 item 0) blocks on every control of section 1 below and warns on those of section 2
(except LDAP, Kerberos and LDAP role management, which block, `AUTH_SCHEME`), and an upgraded node refuses to start on
the controls it can see (section 1).

DataStax Enterprise stores access controls that this software does not understand. Anything that
*restricts* access in DSE and is silently ignored here would **grant access after the upgrade**. The
project therefore **fails fast**: a node refuses to start in `internode_compatibility_mode: DSE_6`
while such controls exist (decision of the project owner, 2026-09-25, same rule as for DS-only
reads). The operator removes or replaces them on DSE before upgrading the first node.

## 1. Controls that would open access if ignored: the upgrade is refused

| DSE control | Where DSE stores it | What would happen if ignored | Status |
|---|---|---|---|
| `RESTRICT` (per-role deny list, e.g. `RESTRICT SELECT ON ks.t TO analyst`) | `system_auth.role_permissions.restricted` (A33 Q33.01: the only store; a restriction on any role or parent resource wins) | The role regains every permission the restriction removed, typically through a grant inherited from another role. Nothing is logged. | The preflight blocks (`RESTRICT`) and an upgraded node refuses to start (stage 9). Remedy on DSE before the upgrade: `UNRESTRICT`. Override: `-Dcassandra.internode_compatibility_mode.ignore_dse_restrictions=true`. |
| Row-level access control (RLAC: `RESTRICT ROWS ON <ks>.<table> USING <column>`, then `GRANT … ON ROWS` to targets) | `DSE_RLACA` key in the table `extensions` (value: the tenant column name), `rows/<target>/data/<ks>/<table>` resources in `system_auth.role_permissions`; enabled by `authorization_options.allow_row_level_security` in `dse.yaml` | A role limited to some rows of a table reads every row of it. | Q33.02 (A33). The preflight blocks (`ROW_LEVEL_ACCESS`) and an upgraded node refuses both the `rows/` grants and any table with `DSE_RLACA`, whether or not RLAC is enabled in `dse.yaml` (fail closed). Remedy on DSE before the upgrade: `UNRESTRICT ROWS ON <ks>.<table>` and `REVOKE` the row grants, then set `allow_row_level_security: false` (the preflight blocks while it is true). Override: `-Dcassandra.internode_compatibility_mode.ignore_dse_restrictions=true`. |
| Scheme permissions (`authentication_options.scheme_permissions: true` in `dse.yaml`, with `authentication_options.enabled: true`: a role logs in only with the schemes it has `EXECUTE` on) | `dse.yaml`, and `EXECUTE` grants on `authentication_schemes/<scheme>` resources in `system_auth.role_permissions` | A role DSE keeps out could log in. | Decision 3m: the preflight blocks (`SCHEME_PERMISSIONS`). An upgraded node does not read `dse.yaml`, so only the preflight catches it. Remedy on DSE before the upgrade: give the roles that must log in `EXECUTE` on their scheme, make the others unable to log in (`ALTER ROLE … WITH LOGIN = false`), then set `scheme_permissions: false`. |

**Decision (2026-09-26), applied after Q33.02 (2026-09-28):** the stage 9 check refuses on the table extension key
`DSE_RLACA`, the only one DSE writes (by `RESTRICT ROWS`, removed by `UNRESTRICT ROWS`). Other extension keys are not
DSE access controls; the first startup pass lists them in one INFO line. The check reads
`system_auth.role_permissions` and the schema at startup in `DSE_6` mode. It refuses when any row has a non-empty
`restricted` set or a `rows/…` resource, or when a table carries `DSE_RLACA`. The refusal lists the roles, resources
and tables (with the tenant column) and the statements to run on DSE, for example:
```
internode_compatibility_mode DSE_6 refused: DSE access controls that this software does not enforce would grant access if ignored (found by this node's replica): row-level restricted tables in the schema [ks.t (tenant column tenant)]. Roll this node back to DSE (the rollback procedure of the runbook), remove them there (UNRESTRICT ROWS ON ks.t) and upgrade it again; or start with -Dcassandra.internode_compatibility_mode.ignore_dse_restrictions=true to drop them knowingly
```
The check runs twice at startup: on this node's replica of `system_auth.role_permissions` (source `this node's
replica`), then, once the node has joined the ring, on a read of the whole table at `auth_read_consistency_level`
(`LOCAL_QUORUM` by default; source `a LOCAL_QUORUM read`), retried for up to
`cassandra.internode_compatibility_mode.dse_restrictions_check_wait_seconds` (120 s) while the replicas are not
reachable (runbook section 3, "Starting an upgraded node while other replicas are down"). The same list appears in
`nodetool compatstatus` (`DSE access controls ignored`) and, from the check repeated every 10 minutes, at ERROR. The
override is logged at `WARN` at every start where it drops something (or where a read fails). **Limitation:** the
tables come from each upgraded node's own schema, which DSE DDL does not reach during the upgrade: a `RESTRICT ROWS`
run on DSE after a node was upgraded is not detected, so `GRANT`, `REVOKE`, `RESTRICT`, `UNRESTRICT`, `RESTRICT ROWS`
and `UNRESTRICT ROWS` must not be run on DSE nodes during the upgrade.

## 2. Controls that are dropped and remove access (fail closed)

These do not open access, but users can lose access they had. The node starts and logs a warning; the preflight
warns with the code in brackets (it blocks on LDAP and Kerberos, `AUTH_SCHEME`, last row).

| DSE control | Effect after the upgrade | What to do |
|---|---|---|
| `AUTHORIZE FOR` delegations (`system_auth.role_permissions.grantables`) [`DELEGATION`] | The delegate can no longer grant the permission (WARN `DSE AUTHORIZE FOR delegation in system_auth.role_permissions is not enforced by this software and is dropped …`). | Re-grant `AUTHORIZE` where needed, once the upgrade is complete. |
| `GRANT MODIFY` as DSE 6.8 stores it: the pair `UPDATE` + `TRUNCATE` on one **data** resource (table, keyspace, all keyspaces; seen in the M1 lab cluster, DSE 6.8.65). DSE 6.9.26 stores `MODIFY` itself (A37), read as is. | Read as this software's `MODIFY`, which covers exactly inserts, updates, deletes and truncate: no access change (INFO, once). In `DSE_6`, `GRANT MODIFY` through an upgraded node writes DSE's form (the pair, no literal `MODIFY`) so DSE nodes and a rolled-back node honour it, and `REVOKE MODIFY` removes the pair, so a revoke on either product revokes everywhere. On non-data resources (e.g. MBeans) the two names stay unknown. | Nothing. |
| `UPDATE` alone, or `TRUNCATE` alone, on a data resource [`LONE_WRITE_GRANT`] | Dropped: mapping either to `MODIFY` would also grant the other and widen access. The role loses what it gave (writes, or truncate). One warning per role and resource; in `DSE_6` the access-control check lists them (one warning from its second startup pass, new ones from the periodic check); `nodetool compatstatus` shows them in the line `DSE UPDATE/TRUNCATE alone`, in every mode. | Before upgrading, `GRANT MODIFY` on DSE where both are wanted, or accept the loss. |
| `GRANT ALL` on a keyspace or table in `DSE_6` mode (and the creator grant with `allow_ddl`) | `UNMASK` and `SELECT_MASKED` are not written, because DSE, which reads the same table, does not have them; the client is warned. An explicit `GRANT UNMASK`/`SELECT_MASKED` is refused (runbook appendix A). | Grant them once every node runs `internode_compatibility_mode: NONE`. |
| Other DSE-only permissions (for example `PROXY.LOGIN`, `PROXY.EXECUTE`, the `SEARCH` permissions) [`PROXY_GRANT`, `DSE_ONLY_PERMISSION`] | Ignored, with one WARN per permission name (`Ignoring the unknown permission '<name>' granted to role …`): the role loses what they gave. DSE grants the proxy permissions to the creator of every role, so most clusters have them (decision 3m: a warning). This software has no proxy login or proxy execution. | Make every application that uses proxy login or execution log in as the role it needs before the upgrade; grant the nearest equivalent of the others. |
| DSE-only resources (for example `search/…`, `rpc/…`, `authentication_schemes/…`) [`DSE_ONLY_RESOURCE`] | Ignored, with one WARN per resource type (`Ignoring the grants to role '<role>' on resource '<resource>' found in system_auth.role_permissions: resources of type …`). | Check that no application relies on them. |
| DSE authentication and role management: `DseAuthenticator`, `DseRoleManager`, `DseAuthorizer` [`AUTH_CONFIG_CHANGE`, `AUTH_SCHEME`] | Not in this software. With the internal scheme only, the roles and grants in `system_auth` are kept and the classes change: `PasswordAuthenticator`, `CassandraRoleManager`, `CassandraAuthorizer` (the preflight's "Settings to carry"). LDAP or Kerberos schemes, or `role_management_options.mode: ldap`, block the upgrade. `authentication_options.transitional_mode` other than `disabled` warns (`TRANSITIONAL_MODE`): HCD 2.0 lets no client in without a valid login. | Move every role to internal authentication on DSE before the upgrade; set the classes of the preflight report in HCD 2.0's `cassandra.yaml`. |

Decision of the project owner (2026-09-26): the `UPDATE` + `TRUNCATE` pair becomes `MODIFY`; a single one is never
widened to `MODIFY` (security first: no access is granted that DSE did not grant).

## 3. During the mixed phase

While DSE and upgraded nodes coexist, each node enforces its own rules: the same request can be allowed by one
coordinator and refused by another. The fail-fast check of section 1 removes the dangerous case (a DSE restriction
ignored by an upgraded coordinator); the fail-closed cases of section 2 can still make requests coordinated by
upgraded nodes fail where DSE nodes accept them (an application that logs in by proxy, for example).

## Open items

- Answered by A33 (Q33.01, Q33.02): `RESTRICT` lives only in `role_permissions.restricted`; RLAC is the `DSE_RLACA`
  table extension plus `rows/…` grants. Still open, without effect on the refusal: how DSE treats a role with
  table-level `SELECT` on a table restricted to rows while RLAC is on.
- Answered: DSE 6.8.65 stores `GRANT MODIFY` as `UPDATE` + `TRUNCATE` (lab M1); DSE 6.9.26 stores `MODIFY` with a
  deprecation warning naming `UPDATE` and `TRUNCATE` (A37). Still open: whether `GRANT UPDATE` alone exists as a
  user-facing grant on DSE 6.9.
- The preflight's text of `SCHEME_PERMISSIONS` names the resources `scheme/...`; DSE's name is
  `authentication_schemes/<scheme>` (A21): a text fix for the tool (stage 12b follow-up).
- Override `ignore_dse_peer_workloads` (decision 3j): skips only DSE's `nodes/peers` workload records (stale entries
  or an unreadable file); it opens no access and cannot hide a search index, a non-core keyspace, `solr.data` or this
  node's own workload.
