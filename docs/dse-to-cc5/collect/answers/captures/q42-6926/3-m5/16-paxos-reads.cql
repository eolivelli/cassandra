-- SERIAL reads completing the open Paxos rounds of dse-node-3.lab before its rollback to DSE (upgrade runbook, section 4, step 6).
-- Written by dsepreflight 5.0.7.0-SNAPSHOT at 2026-10-06T08:29:09.266Z.
-- Run it through another node (a DSE node while one exists), as a role with SELECT on these tables, with every other replica
-- of these partitions up: cqlsh <node> -f <this file>. Run it again until no statement fails
-- (Unavailable, a timeout, CasWriteUnknownResult): the reads can be repeated. Do not start DSE before every read has succeeded.
CONSISTENCY SERIAL;
SELECT id FROM lab.scratch WHERE id = 1764359000 LIMIT 1;
SELECT id FROM lab.scratch WHERE id = 1764359001 LIMIT 1;
SELECT id FROM lab.scratch WHERE id = 1764359002 LIMIT 1;
