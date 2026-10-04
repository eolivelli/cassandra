#!/bin/bash
# M5b step 2b: open Paxos rounds held by node 3 (HCD 2.0), made as at M5 by direct writes into system.paxos
# (superuser, cqlsh connected to the node that holds the row; system.paxos is local).
#  240: 555/X committed, then 666/Y committed; X re-proposed with a fresh ballot, accepted on nodes 1 and 3 (a quorum), never committed
#  241: same, accepted on node 3 only (a minority)
#  242: same, accepted on nodes 2 and 3 (a quorum)
set -eu
CQ=/opt/dse/bin/cqlsh
CF=0f59f853-bf41-11f1-9b7d-b57cc343566d
declare -A HOLDERS=([240]="11 13" [241]="13" [242]="12 13")
hex() { printf '0x%08x' "$1"; }
for id in 240 241 242; do
  $CQ 192.168.57.11 -e "CONSISTENCY QUORUM; SERIAL CONSISTENCY SERIAL; INSERT INTO m5.px (id, v, note) VALUES ($id, 555, 'X') IF NOT EXISTS;" | grep -E 'True|False'
done
declare -A BLOB VER
for id in 240 241 242; do for n in 11 12 13; do
  line=$($CQ 192.168.57.$n -e "SELECT most_recent_commit, most_recent_commit_version FROM system.paxos WHERE row_key = $(hex $id) AND cf_id = $CF;" | grep -E '^ *0x')
  BLOB[$id.$n]=$(awk -F'|' '{gsub(/ /,"",$1); print $1}' <<<"$line"); VER[$id.$n]=$(awk -F'|' '{gsub(/ /,"",$2); print $2}' <<<"$line")
  echo "id $id node $n: commit of 555/X, version ${VER[$id.$n]}, ${#BLOB[$id.$n]} hex chars"
done; done
for id in 240 241 242; do
  $CQ 192.168.57.12 -e "CONSISTENCY QUORUM; SERIAL CONSISTENCY SERIAL; UPDATE m5.px SET v = 666, note = 'Y' WHERE id = $id IF v = 555;" | grep -E 'True|False'
done
sleep 1
for id in 240 241 242; do
  b=$(python3 -c 'import uuid; print(uuid.uuid1())')
  echo "$id $b holders ${HOLDERS[$id]}"
  for n in ${HOLDERS[$id]}; do
    $CQ 192.168.57.$n -e "INSERT INTO system.paxos (row_key, cf_id, in_progress_ballot, proposal_ballot, proposal, proposal_version) VALUES ($(hex $id), $CF, $b, $b, ${BLOB[$id.$n]}, ${VER[$id.$n]});"
  done
done
for n in 11 12 13; do
  echo "-- node $n: row_key | in_progress_ballot | proposal_ballot | proposal_version | most_recent_commit_at"
  $CQ 192.168.57.$n -e "SELECT row_key, in_progress_ballot, proposal_ballot, proposal_version, most_recent_commit_at FROM system.paxos WHERE row_key IN (0x000000f0, 0x000000f1, 0x000000f2) AND cf_id = $CF;" | grep -E '^ *0x'
done
