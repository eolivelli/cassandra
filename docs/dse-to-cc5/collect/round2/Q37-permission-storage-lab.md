# Q37 — How DSE stores a few grants (lab, 6.9.26)

A36 Q36.06 says proxy grants are stored "as a bit mask" in `system_auth.role_permissions.permissions`; A21 and our
stage 4 code read that column as a set of names (`SELECT`, `UPDATE`, `PROXY.LOGIN`...). The lab can settle it, and
two older lab questions with it. Use the 6.9.26 cluster with **every node on DSE** (roll node 3 back first if it is
on HCD 2.0), `cqlsh` as the DSE superuser, and paste the outputs as they are.

### Q37.01 — The rows DSE writes
```
CREATE ROLE IF NOT EXISTS q37_a WITH LOGIN = false;
CREATE ROLE IF NOT EXISTS q37_b WITH LOGIN = true AND PASSWORD = 'Q37pass!';
CREATE KEYSPACE IF NOT EXISTS q37 WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 3};
CREATE TABLE IF NOT EXISTS q37.t (k int PRIMARY KEY, v int);
GRANT MODIFY ON TABLE q37.t TO q37_a;
GRANT MODIFY ON KEYSPACE q37 TO q37_a;
GRANT MODIFY ON ALL KEYSPACES TO q37_a;
GRANT PROXY.LOGIN ON ROLE q37_a TO q37_b;
GRANT PROXY.EXECUTE ON ROLE q37_a TO q37_b;
SELECT role, resource, permissions, restricted, grantables FROM system_auth.role_permissions WHERE role IN ('q37_a', 'q37_b');
```
Then `REVOKE MODIFY ON TABLE q37.t FROM q37_a;` and the same `SELECT` again.

### Q37.02 — What the column type is
`SELECT column_name, type FROM system_schema.columns WHERE keyspace_name = 'system_auth' AND table_name = 'role_permissions';`

### Q37.03 — Clean up
`DROP KEYSPACE q37; DROP ROLE q37_a; DROP ROLE q37_b;` and, if you like,
`DELETE FROM lab.types_all WHERE id = 99001 AND ck = 'sai-pin-ck';` (the Q34 test row).
