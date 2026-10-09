-- LOCAL_SERIAL reads completing the open Paxos rounds of dse-node-5.lab before its rollback to DSE (upgrade runbook, section 4, step 6).
-- Written by dsepreflight 5.0.7.0-SNAPSHOT at 2026-10-09T20:06:52.365Z.
-- Run it through a node of data center dc2 (this node's) other than this node, never through a node of another
-- data center, as a role with SELECT on these tables, with every replica of that data center up: cqlsh <node of dc2> -f <this file>. Run it again until no statement fails
-- (Unavailable, a timeout, CasWriteUnknownResult): the reads can be repeated. Do not start DSE before every read has succeeded.
CONSISTENCY LOCAL_SERIAL;
SELECT id FROM lab.canary WHERE id = 2001500001 LIMIT 1;
SELECT id FROM lab.canary WHERE id = 2001500002 LIMIT 1;
SELECT id FROM lab.canary WHERE id = 2001500003 LIMIT 1;
SELECT id FROM lab.canary WHERE id = 2001500004 LIMIT 1;
SELECT id FROM lab.canary WHERE id = 2001500008 LIMIT 1;
SELECT id FROM lab.canary WHERE id = 2001500010 LIMIT 1;
SELECT id FROM lab.canary WHERE id = 2001500012 LIMIT 1;
SELECT id FROM lab.canary WHERE id = 2001500015 LIMIT 1;
SELECT id FROM lab.canary WHERE id = 2001500017 LIMIT 1;
SELECT id FROM lab.canary WHERE id = 2001500018 LIMIT 1;
SELECT id FROM lab.canary WHERE id = 2001500020 LIMIT 1;
SELECT id FROM lab.canary WHERE id = 2001500021 LIMIT 1;
SELECT id FROM lab.canary WHERE id = 2001500023 LIMIT 1;
SELECT id FROM lab.canary WHERE id = 2001500026 LIMIT 1;
SELECT id FROM lab.canary WHERE id = 2001500028 LIMIT 1;
SELECT id FROM lab.canary WHERE id = 2001500029 LIMIT 1;
SELECT id FROM lab.canary WHERE id = 2001500030 LIMIT 1;
SELECT id FROM lab.canary WHERE id = 2001500031 LIMIT 1;
SELECT id FROM lab.canary WHERE id = 2001500032 LIMIT 1;
SELECT id FROM lab.canary WHERE id = 2001500034 LIMIT 1;
SELECT id FROM lab.canary WHERE id = 2001500036 LIMIT 1;
SELECT id FROM lab.canary WHERE id = 2001500037 LIMIT 1;
SELECT id FROM lab.canary WHERE id = 2001500039 LIMIT 1;
SELECT id FROM lab.canary WHERE id = 2001500040 LIMIT 1;
SELECT id FROM lab.canary WHERE id = 2001500042 LIMIT 1;
SELECT id FROM lab.canary WHERE id = 2001500045 LIMIT 1;
SELECT id FROM lab.canary WHERE id = 2001500046 LIMIT 1;
SELECT id FROM lab.canary WHERE id = 2001500047 LIMIT 1;
SELECT id FROM lab.canary WHERE id = 2001500048 LIMIT 1;
SELECT id FROM lab.canary WHERE id = 2001500049 LIMIT 1;
SELECT id FROM paxos_local.px WHERE id = 10 LIMIT 1;
SELECT id FROM paxos_local.px WHERE id = 20 LIMIT 1;
SELECT id FROM paxos_local.px WHERE id = 30 LIMIT 1;
