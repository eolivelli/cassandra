#!/bin/bash
# M5b step 2: LWT traffic on m5.px ids 200..219 through every coordinator, failing LWTs through node 3
# (empty proposals), SERIAL reads through every node, logged batches through every coordinator.
set -u
CQ=/opt/dse/bin/cqlsh
N=(192.168.57.11 192.168.57.12 192.168.57.13)
NAME=(dse-node-1.lab dse-node-2.lab dse-node-3.lab)
q() { $CQ "$1" -e "$2" 2>&1; }
echo "== M5b-a: chained CAS rounds on m5.px ids 200..219, round r via dse-node-((r mod 3)+1) (node 3 = HCD 2.0), CL QUORUM, SERIAL"
for r in 0 1 2 3 4 5 6 7 8; do
  i=$((r % 3)); f=/tmp/m5b-r$r.cql
  { echo "CONSISTENCY QUORUM; SERIAL CONSISTENCY SERIAL;"
    for id in $(seq 200 219); do
      if [ $r -eq 0 ]; then echo "INSERT INTO m5.px (id, v, note) VALUES ($id, 1, 'm5b') IF NOT EXISTS;"
      else echo "UPDATE m5.px SET v = $((r+1)) WHERE id = $id IF v = $r;"; fi
    done; } > $f
  out=$($CQ ${N[$i]} -f $f 2>&1)
  echo "round $r via ${NAME[$i]}: $(grep -c ' True' <<<"$out") applied of 20; errors: $(grep -ciE 'error|timeout|unavailable' <<<"$out")"
done
echo "== M5b-b: LWTs that do not apply (IF v = -1) on ids 200..209 via every node (empty proposals)"
for i in 0 1 2; do
  f=/tmp/m5b-neg.cql
  { echo "CONSISTENCY QUORUM; SERIAL CONSISTENCY SERIAL;"
    for id in $(seq 200 209); do echo "UPDATE m5.px SET v = 0 WHERE id = $id IF v = -1;"; done; } > $f
  out=$($CQ ${N[$i]} -f $f 2>&1)
  echo "via ${NAME[$i]}: $(grep -c ' False' <<<"$out") not applied of 10; errors: $(grep -ciE 'error|timeout|unavailable' <<<"$out")"
done
echo "== M5b-c: logged batches via every coordinator (m5.px ids 250..252 + bbtest.t id 9000+i)"
for i in 0 1 2; do
  out=$(q ${N[$i]} "CONSISTENCY QUORUM; BEGIN BATCH INSERT INTO m5.px (id, v, note) VALUES ($((250+i)), $((250+i)), 'batch'); INSERT INTO bbtest.t (id, ck, v, n) VALUES ($((9000+i)), 'b', 'batch-${NAME[$i]}', $i); APPLY BATCH; BEGIN BATCH UPDATE m5.px SET note = 'batch2' WHERE id = $((250+i)); INSERT INTO bbtest.t (id, ck, v, n) VALUES ($((9000+i)), 'c', 'batch2', $i); APPLY BATCH;")
  echo "via ${NAME[$i]}: rc-output='${out}'"
done
echo "== SERIAL reads via every node of m5.px 200..219 and 250..252, value -> count"
for i in 0 1 2; do
  echo "-- via ${NAME[$i]}"
  q ${N[$i]} "CONSISTENCY SERIAL; SELECT id, v, note FROM m5.px WHERE id IN ($(seq -s, 200 219),250,251,252);" | awk -F'|' 'NF==3 && $1+0>0 {print $2, $3}' | sort | uniq -c
done
for i in 0 1 2; do
  echo "-- QUORUM read of bbtest.t ids 9000..9002 via ${NAME[$i]}"
  q ${N[$i]} "CONSISTENCY QUORUM; SELECT id, ck, v, n FROM bbtest.t WHERE id IN (9000,9001,9002);" | grep -E '^ +900'
done
