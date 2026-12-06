-- SERIAL reads completing the open Paxos rounds of dse-node-5.lab before its rollback to DSE (upgrade runbook, section 4, step 6).
-- Written by dsepreflight 5.0.7.0-SNAPSHOT at 2026-10-09T20:06:52.365Z.
-- Run it through another node (a DSE node while one exists), as a role with SELECT on these tables, with every other replica
-- of these partitions up: cqlsh <node> -f <this file>. Run it again until no statement fails
-- (Unavailable, a timeout, CasWriteUnknownResult): the reads can be repeated. Do not start DSE before every read has succeeded.
CONSISTENCY SERIAL;
SELECT id FROM paxos_serial.canary WHERE id = 2010500000 LIMIT 1;
SELECT id FROM paxos_serial.canary WHERE id = 2010500001 LIMIT 1;
SELECT id FROM paxos_serial.canary WHERE id = 2010500003 LIMIT 1;
SELECT id FROM paxos_serial.canary WHERE id = 2010500004 LIMIT 1;
SELECT id FROM paxos_serial.canary WHERE id = 2010500006 LIMIT 1;
SELECT id FROM paxos_serial.canary WHERE id = 2010500012 LIMIT 1;
SELECT id FROM paxos_serial.canary WHERE id = 2010500022 LIMIT 1;
SELECT id FROM paxos_serial.canary WHERE id = 2010500026 LIMIT 1;
SELECT id FROM paxos_serial.canary WHERE id = 2010500031 LIMIT 1;
SELECT id FROM paxos_serial.canary WHERE id = 2010500032 LIMIT 1;
SELECT id FROM paxos_serial.canary WHERE id = 2010500036 LIMIT 1;
SELECT id FROM paxos_serial.canary WHERE id = 2010500044 LIMIT 1;
SELECT id FROM paxos_serial.canary WHERE id = 2010500048 LIMIT 1;
SELECT id FROM paxos_serial.canary WHERE id = 2020500001 LIMIT 1;
SELECT id FROM paxos_serial.canary WHERE id = 2020500003 LIMIT 1;
SELECT id FROM paxos_serial.canary WHERE id = 2020500009 LIMIT 1;
SELECT id FROM paxos_serial.canary WHERE id = 2020500013 LIMIT 1;
SELECT id FROM paxos_serial.canary WHERE id = 2020500022 LIMIT 1;
SELECT id FROM paxos_serial.canary WHERE id = 2020500023 LIMIT 1;
SELECT id FROM paxos_serial.canary WHERE id = 2020500024 LIMIT 1;
SELECT id FROM paxos_serial.canary WHERE id = 2020500027 LIMIT 1;
SELECT id FROM paxos_serial.canary WHERE id = 2020500028 LIMIT 1;
SELECT id FROM paxos_serial.canary WHERE id = 2020500031 LIMIT 1;
SELECT id FROM paxos_serial.canary WHERE id = 2020500033 LIMIT 1;
SELECT id FROM paxos_serial.canary WHERE id = 2020500036 LIMIT 1;
SELECT id FROM paxos_serial.canary WHERE id = 2020500040 LIMIT 1;
SELECT id FROM paxos_serial.canary WHERE id = 2020500042 LIMIT 1;
SELECT id FROM paxos_serial.px WHERE id = 10 LIMIT 1;
SELECT id FROM paxos_serial.px WHERE id = 20 LIMIT 1;
