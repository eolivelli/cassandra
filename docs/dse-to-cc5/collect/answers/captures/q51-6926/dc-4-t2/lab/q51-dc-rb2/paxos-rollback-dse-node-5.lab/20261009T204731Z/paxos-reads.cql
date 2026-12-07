-- SERIAL reads completing the open Paxos rounds of dse-node-5.lab before its rollback to DSE (upgrade runbook, section 4, step 6).
-- Written by dsepreflight 5.0.7.0-SNAPSHOT at 2026-10-09T20:47:37.740Z.
-- Run it through another node (a DSE node while one exists), as a role with SELECT on these tables, with every other replica
-- of these partitions up: cqlsh <node> -f <this file>. Run it again until no statement fails
-- (Unavailable, a timeout, CasWriteUnknownResult): the reads can be repeated. Do not start DSE before every read has succeeded.
CONSISTENCY SERIAL;
SELECT id FROM paxos_serial.canary WHERE id = 2010500000 LIMIT 1;
SELECT id FROM paxos_serial.canary WHERE id = 2010500003 LIMIT 1;
SELECT id FROM paxos_serial.canary WHERE id = 2010500009 LIMIT 1;
SELECT id FROM paxos_serial.canary WHERE id = 2010500010 LIMIT 1;
SELECT id FROM paxos_serial.canary WHERE id = 2010500012 LIMIT 1;
SELECT id FROM paxos_serial.canary WHERE id = 2010500014 LIMIT 1;
SELECT id FROM paxos_serial.canary WHERE id = 2010500016 LIMIT 1;
SELECT id FROM paxos_serial.canary WHERE id = 2010500018 LIMIT 1;
SELECT id FROM paxos_serial.canary WHERE id = 2010500021 LIMIT 1;
SELECT id FROM paxos_serial.canary WHERE id = 2010500022 LIMIT 1;
SELECT id FROM paxos_serial.canary WHERE id = 2010500023 LIMIT 1;
SELECT id FROM paxos_serial.canary WHERE id = 2010500025 LIMIT 1;
SELECT id FROM paxos_serial.canary WHERE id = 2010500026 LIMIT 1;
SELECT id FROM paxos_serial.canary WHERE id = 2010500033 LIMIT 1;
SELECT id FROM paxos_serial.canary WHERE id = 2010500034 LIMIT 1;
SELECT id FROM paxos_serial.canary WHERE id = 2010500035 LIMIT 1;
SELECT id FROM paxos_serial.canary WHERE id = 2010500037 LIMIT 1;
SELECT id FROM paxos_serial.canary WHERE id = 2010500039 LIMIT 1;
SELECT id FROM paxos_serial.canary WHERE id = 2010500040 LIMIT 1;
SELECT id FROM paxos_serial.canary WHERE id = 2010500044 LIMIT 1;
SELECT id FROM paxos_serial.canary WHERE id = 2010500046 LIMIT 1;
SELECT id FROM paxos_serial.canary WHERE id = 2010500048 LIMIT 1;
SELECT id FROM paxos_serial.canary WHERE id = 2010500049 LIMIT 1;
SELECT id FROM paxos_serial.canary WHERE id = 2020500000 LIMIT 1;
SELECT id FROM paxos_serial.canary WHERE id = 2020500002 LIMIT 1;
SELECT id FROM paxos_serial.canary WHERE id = 2020500007 LIMIT 1;
SELECT id FROM paxos_serial.canary WHERE id = 2020500008 LIMIT 1;
SELECT id FROM paxos_serial.canary WHERE id = 2020500011 LIMIT 1;
SELECT id FROM paxos_serial.canary WHERE id = 2020500012 LIMIT 1;
SELECT id FROM paxos_serial.canary WHERE id = 2020500013 LIMIT 1;
SELECT id FROM paxos_serial.canary WHERE id = 2020500015 LIMIT 1;
SELECT id FROM paxos_serial.canary WHERE id = 2020500016 LIMIT 1;
SELECT id FROM paxos_serial.canary WHERE id = 2020500017 LIMIT 1;
SELECT id FROM paxos_serial.canary WHERE id = 2020500018 LIMIT 1;
SELECT id FROM paxos_serial.canary WHERE id = 2020500020 LIMIT 1;
SELECT id FROM paxos_serial.canary WHERE id = 2020500022 LIMIT 1;
SELECT id FROM paxos_serial.canary WHERE id = 2020500023 LIMIT 1;
SELECT id FROM paxos_serial.canary WHERE id = 2020500025 LIMIT 1;
SELECT id FROM paxos_serial.canary WHERE id = 2020500026 LIMIT 1;
SELECT id FROM paxos_serial.canary WHERE id = 2020500027 LIMIT 1;
SELECT id FROM paxos_serial.canary WHERE id = 2020500030 LIMIT 1;
SELECT id FROM paxos_serial.canary WHERE id = 2020500034 LIMIT 1;
SELECT id FROM paxos_serial.canary WHERE id = 2020500035 LIMIT 1;
SELECT id FROM paxos_serial.canary WHERE id = 2020500037 LIMIT 1;
SELECT id FROM paxos_serial.canary WHERE id = 2020500038 LIMIT 1;
SELECT id FROM paxos_serial.canary WHERE id = 2020500040 LIMIT 1;
SELECT id FROM paxos_serial.canary WHERE id = 2020500041 LIMIT 1;
SELECT id FROM paxos_serial.canary WHERE id = 2020500042 LIMIT 1;
SELECT id FROM paxos_serial.canary WHERE id = 2020500048 LIMIT 1;
SELECT id FROM paxos_serial.canary WHERE id = 2020500049 LIMIT 1;
