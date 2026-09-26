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
| `RESTRICT` (per-role deny list, e.g. `RESTRICT SELECT ON ks.t TO analyst`) | `system_auth.role_permissions.restricted` | The role regains every permission the restriction removed, typically through a grant inherited from another role. Nothing is logged. | Found in the stage 4 review from the 6.9.26 schema capture. Fail-fast check planned in stage 9. |
| Row-level access control (RLAC: `GRANT SELECT ON 'filter' ROWS IN ks.t TO role`) | `rows/…` resources in `system_auth.role_permissions`, RLAC settings in the table `extensions` and in `dse.yaml` (`authorization_options.row_level_access_controls`) | A role limited to some rows of a table reads every row of it. | Inferred from A09/A21/A05; how DSE enforces RLAC is to be confirmed by the collector. Fail-fast check planned in stage 9. |

Before stage 9 lands, the stage 4 code skips these rows with a warning, and **does not yet enforce
or refuse them**. No build from stages 4 to 8 may be used on a cluster that has either control.

**Decision (2026-09-26):** until the collector names the exact `extensions` keys DSE writes for RLAC (Q33.02),
the check on table `extensions` only **warns** (DSE also keeps search and graph settings there); once the keys
are known it refuses on those keys only. RLAC *grants* (`rows/…` resources) and `RESTRICT` refuse from stage 9 on.

The stage 9 check reads `system_auth.role_permissions` at startup in `DSE_6` mode and refuses when
any row has a non-empty `restricted` set or a `rows/…` resource, or when a table carries RLAC
settings in its `extensions`. The refusal lists the roles and resources. An explicit override
property exists for an operator who has reviewed the list and accepts the consequence; it is logged
at `WARN` on every start.

## 2. Controls that are dropped and remove access (fail closed)

These do not open access, but users can lose access they had. The node starts and logs one warning
per name.

| DSE control | Effect after the upgrade | What to do |
|---|---|---|
| `AUTHORIZE FOR` delegations (`system_auth.role_permissions.grantables`) | The delegate can no longer grant the permission. | Re-grant `AUTHORIZE` where needed. |
| DSE-only permissions: `UPDATE`, `TRUNCATE`, `BACKUP`, `READ`, `WRITE`, `PROXY.LOGIN`, `PROXY.EXECUTE`, `SEARCH.*` | The role loses what they gave. | Grant the nearest equivalent (`MODIFY` covers `UPDATE` and `TRUNCATE` but grants more). |
| DSE-only resources: `authentication_schemes/…`, `search/…`, `rpc/…`, workpool resources | Ignored. | Remove on DSE before the upgrade. |
| DSE authentication (`DseAuthenticator`, LDAP/Kerberos schemes, proxy login) | Not available in this software. | Plan the authenticator change before the upgrade. |

## 3. During the mixed phase

While DSE and upgraded nodes coexist, each node enforces its own rules: the same request can be
allowed by one coordinator and refused by another. The fail-fast check above removes the dangerous
case (a DSE restriction ignored by an upgraded coordinator); the fail-closed cases in section 2 can
still make requests coordinated by upgraded nodes fail where DSE nodes accept them.

## Open items

- Confirm with the collector how DSE 6.8/6.9 stores and enforces `RESTRICT` and RLAC (tables,
  columns, `dse.yaml` keys, caching) so the stage 9 check covers every place.
- Confirm how DSE stores `GRANT MODIFY`, `UPDATE` and `TRUNCATE`.
