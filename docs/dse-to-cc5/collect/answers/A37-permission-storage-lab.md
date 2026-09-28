# A37 — How DSE stores a few grants (lab, 6.9.26)

| | |
|---|---|
| Questionnaire | `Q37-permission-storage-lab.md` |
| DSE version inspected | `6.9.26` (tag `6.9.26`, commit `0c77b67`) |
| Secondary version (if any) | — |
| Comparison baseline | A21, A36 Q36.06 |
| Collector | collector |
| Date | 2026-09-29 |
| Completeness | 3 answered / 3 total, 0 UNANSWERED |

Node 3 was rolled back from HCD 2.0 to DSE 6.9.26 with `rollback-node.yml` before running any
of the commands below. All commands were run as `dseadmin` via `cqlsh` against node 1
(`192.168.57.11`).

---

### Q37.01 — The rows DSE writes

**After the five GRANTs and before any REVOKE:**

    role  | resource    | permissions                      | restricted | grantables
   -------+-------------+----------------------------------+------------+------------
    q37_a |        data |                       {'MODIFY'} |       null |       null
    q37_a |    data/q37 |                       {'MODIFY'} |       null |       null
    q37_a |  data/q37/t |                       {'MODIFY'} |       null |       null
    q37_b | roles/q37_a | {'PROXY.EXECUTE', 'PROXY.LOGIN'} |       null |       null

   (4 rows)

The three `GRANT MODIFY` statements also printed this warning each time:

    Warnings :
    The permission MODIFY is deprecated and has been replaced with the UPDATE, TRUNCATE permissions. Please migrate to the new permission(s).

**After `REVOKE MODIFY ON TABLE q37.t FROM q37_a`:**

    role  | resource    | permissions                      | restricted | grantables
   -------+-------------+----------------------------------+------------+------------
    q37_a |        data |                       {'MODIFY'} |       null |       null
    q37_a |    data/q37 |                       {'MODIFY'} |       null |       null
    q37_b | roles/q37_a | {'PROXY.EXECUTE', 'PROXY.LOGIN'} |       null |       null

   (3 rows)

The row for `data/q37/t` was deleted by the REVOKE. The row for `data` (all keyspaces) and the
row for `data/q37` (keyspace level) remained. The proxy rows were unaffected.

**Answer.** `permissions` stores plain text names, not a bit mask.
A36 Q36.06 was wrong on this point; A21 was correct. The `permissions` column is a
`set<text>` (confirmed by Q37.02). The stored values observed are:

| permission | resource prefix | stored text |
|---|---|---|
| GRANT MODIFY ON TABLE | `data/<ks>/<table>` | `{'MODIFY'}` |
| GRANT MODIFY ON KEYSPACE | `data/<ks>` | `{'MODIFY'}` |
| GRANT MODIFY ON ALL KEYSPACES | `data` | `{'MODIFY'}` |
| GRANT PROXY.LOGIN ON ROLE | `roles/<role>` | part of `{'PROXY.EXECUTE', 'PROXY.LOGIN'}` |
| GRANT PROXY.EXECUTE ON ROLE | `roles/<role>` | part of `{'PROXY.EXECUTE', 'PROXY.LOGIN'}` |

Both `PROXY.LOGIN` and `PROXY.EXECUTE` on the same grantee-role pair share a single row in
`role_permissions` (same `role` + `resource` primary key), and the two permission names appear
together in the `permissions` set.

**Evidence.** cqlsh output, DSE 6.9.26 node `192.168.57.11`, 2026-09-29

**Confidence.** HIGH

**Notes.** The `restricted` and `grantables` columns are both `null` for all rows created by
these statements, consistent with A33 Q33.01 (restrictions are stored in `restricted` as a
set, not null). The REVOKE removes the entire row when the set becomes empty (no partial
set update — the `data/q37/t` row was deleted, not left with an empty set).

---

### Q37.02 — What the column type is

**Output of `SELECT column_name, type FROM system_schema.columns WHERE keyspace_name = 'system_auth' AND table_name = 'role_permissions'`:**

    column_name | type
   -------------+-----------
     grantables | set<text>
    permissions | set<text>
       resource |      text
     restricted | set<text>
           role |      text

   (5 rows)

**Answer.** `permissions` is `set<text>`. The stored values are permission name strings such as
`MODIFY`, `PROXY.LOGIN`, `PROXY.EXECUTE`. There is no bit mask. A36 Q36.06 incorrectly
characterised this as a bit mask; the correct description is a `set<text>` of permission name
strings, as A21 stated.

**Evidence.** cqlsh output, DSE 6.9.26 node `192.168.57.11`, 2026-09-29

**Confidence.** HIGH

---

### Q37.03 — Clean up

Executed `DROP KEYSPACE q37; DROP ROLE q37_a; DROP ROLE q37_b;` — no output, no errors.

`lab.types_all` already had 300 rows from the previous session's cleanup; no further delete
needed.

**Evidence.** cqlsh output, DSE 6.9.26 node `192.168.57.11`, 2026-09-29

**Confidence.** HIGH

---
