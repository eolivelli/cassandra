#!/bin/bash
# M5b: LWT/serial consistency check through every node. Arg: label, base value for the CAS round on ids 260..269 (new rows per call)
set -u
CQ=/opt/dse/bin/cqlsh
N=(192.168.57.11 192.168.57.12 192.168.57.13)
NAME=(dse-node-1.lab dse-node-2.lab dse-node-3.lab)
LABEL=$1; BASE=$2; S=$3
IDS="10,11,12,20,21,22,$(seq -s, 100 109),$(seq -s, 200 219),240,241,242,250,251,252"
echo "== $LABEL: SERIAL reads of m5.px ($IDS) through every node: md5 of the (id, v, note) rows, then value -> count"
for i in 0 1 2; do
  { echo "CONSISTENCY SERIAL;"; for id in ${IDS//,/ }; do echo "SELECT id, v, note FROM m5.px WHERE id = $id;"; done; } > /tmp/m5b-sr.cql
  raw=$($CQ ${N[$i]} -f /tmp/m5b-sr.cql 2>&1); errs=$(grep -ciE 'error|timeout|unavailable' <<<"$raw")
  out=$(grep -E '^ +[0-9]+ \|' <<<"$raw" | sort -n)
  echo "-- via ${NAME[$i]}: $(wc -l <<<"$out") rows, md5 $(md5sum <<<"$out" | cut -c1-12), errors $errs"
  [ $i -eq 0 ] && echo "$out" | sed 's/^/     /'
done
echo "== $LABEL: SERIAL reads of lab.lwt ids 0..39 and 100..109 through every node: md5"
for i in 0 1 2; do
  { echo "CONSISTENCY SERIAL;"; for id in $(seq 0 39) $(seq 100 109); do echo "SELECT * FROM lab.lwt WHERE id = $id;"; done; } > /tmp/m5b-sr2.cql
  raw=$($CQ ${N[$i]} -f /tmp/m5b-sr2.cql 2>&1); errs=$(grep -ciE 'error|timeout|unavailable' <<<"$raw")
  out=$(grep -E '^ +[0-9]+ \|' <<<"$raw" | sort -n)
  echo "-- via ${NAME[$i]}: $(wc -l <<<"$out") rows, md5 $(md5sum <<<"$out" | cut -c1-12), errors $errs"
done
echo "== $LABEL: CAS through every node on the touched partitions (m5.px 240..242 IF v = -1: not applied; 200..202 chained) and new chained rounds on ids $BASE..$((BASE+9))"
for i in 0 1 2; do
  f=/tmp/m5b-cas.cql
  { echo "CONSISTENCY QUORUM; SERIAL CONSISTENCY SERIAL;"
    for id in $(seq $BASE $((BASE+9))); do
      if [ $i -eq 0 ]; then echo "INSERT INTO m5.px (id, v, note) VALUES ($id, 1, '$LABEL') IF NOT EXISTS;"
      else echo "UPDATE m5.px SET v = $((i+1)) WHERE id = $id IF v = $i;"; fi
    done
    for id in 240 241 242; do echo "UPDATE m5.px SET v = v0 WHERE id = $id IF v = -1;" | sed 's/v0/0/'; done
    for id in 200 201 202; do echo "UPDATE m5.px SET v = $((S+1+i)) WHERE id = $id IF v = $((S+i));"; done
  } > $f
  out=$($CQ ${N[$i]} -f $f 2>&1)
  echo "via ${NAME[$i]}: applied $(grep -c ' True' <<<"$out"), not applied $(grep -c ' False' <<<"$out") (expected 13 applied, 3 not applied); errors: $(grep -ciE 'error|timeout|unavailable|CasWriteUnknown' <<<"$out")"
  grep -iE 'error|timeout|unavailable' <<<"$out" | head -3
done
echo "== $LABEL: SERIAL read of the CAS rows through every node"
for i in 0 1 2; do
  { echo "CONSISTENCY SERIAL;"; for id in $(seq $BASE $((BASE+9))) 200 201 202 240 241 242; do echo "SELECT id, v FROM m5.px WHERE id = $id;"; done; } > /tmp/m5b-sr3.cql
  echo "-- via ${NAME[$i]}: $($CQ ${N[$i]} -f /tmp/m5b-sr3.cql 2>&1 | grep -E '^ +[0-9]+ \||rror' | awk -F'|' '{gsub(/ /,""); printf "%s=%s ", $1, $2}')"
done
