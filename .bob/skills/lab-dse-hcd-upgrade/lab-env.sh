#
# Copyright IBM Corp.
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
# http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.
#

# Settings and helpers of the skill lab-dse-hcd-upgrade. Source it in bash, from docs/dse-to-cc5/lab/ansible:
#
#   source ../../../../.bob/skills/lab-dse-hcd-upgrade/lab-env.sh [--new] [--internode-tls all] <topology> <VM size> \
#     <DSE tarball> <HCD 2.0 tarball>
#
# --internode-tls all (DSE 5.1 only) builds the DSE cluster with internode_encryption all (LAB_INTERNODE_ENCRYPTION);
# without it, none. tlsck <name> then runs the lab's internode TLS check.
# <topology> is one-dc (three nodes in dc1) or two-dc (six nodes, dc1 and dc2); <VM size> is small (node VMs of 2048 MB,
# heaps of 531 MB, tools VM of 1024 MB) or large (node VMs of 4096 MB, tools VM of 2048 MB; one-dc only); the two
# tarballs are absolute paths. The DSE tarball is of DSE 6.8, 6.9 or 5.1 (the release comes from its name; the lab's
# group variables derive the source family from it, dse_major and lab_dse_compat_mode, DSE_6 or DSE_5_1; the storage
# mode, DSE_6_8, DSE_6_9 or DSE_5_1, comes from each node's DSE release at its upgrade); DSE 5.1
# runs one-dc only. HOST_MIN_MB, the host memory the checks of steps 4 and 5 ask for before the VMs start,
# is the memory of the VMs plus 2048 MB: 9216 (one-dc small), 16384 (one-dc large) or 15360 (two-dc small).
# This first source starts a run: its tag G (demo-<DSE release digits>-<topology>-<UTC time>), its output directory
# $HOME/lab-demo/<G>, and the file $HOME/lab-demo/current-<VM prefix> (one per lab: LAB_PREFIX, dselab_ by default),
# which loads the same settings again in a shell that does not have them (each command of the collector's tool runs in
# a new shell: need says so) and in the background shell of every long block:
#
#   source $HOME/lab-demo/current-<VM prefix>
#
# (it passes the tag as a fifth argument, and the layout of the HCD 2.0 tarball in LAB_LAYOUT; such a load prints one
# short line). A run is started once: while that file names a run without its end file (99-end.txt), a source with the
# four arguments is refused, unless --new comes first (a new run, which the user asked for; still refused while a long
# block of the old run runs). LAB_PREFIX and LAB_SUBNET are kept when set (a second lab beside a running one, see the
# lab's README), and written into that file. It prints one line with the settings and the lab commit, or a line ending
# in "stop".
#
# The helpers also record what they find, from step 3 on, in $C/run.jsonl (JSON Lines, one record per line), with
# run-data.py beside this file; rundata (step 10) writes $C/summary.json and validates both. Recording never prints a
# line and never changes what a helper prints or its exit status: a recording that fails leaves a line in
# $C/run-data.log. The schema is in run-data.py.

(return 0 2>/dev/null) || { echo "lab-env.sh must be sourced (source lab-env.sh …), not executed: stop"; exit 1; }
# set again only at the end, once every check passed: a failed source leaves need refusing every block; the layout a
# load of the settings file passes is kept in LAY (used below), so a failed load leaves no LAB_LAYOUT behind (the VM
# sizes a source refused after the VM size can leave set, LAB_MEM, TOOLS_MEM, LAB_VM_SIZE, HOST_MIN_MB, are harmless:
# need refuses)
LAY=${LAB_LAYOUT:-}
unset LAB_ENV NEW LAB_LAYOUT LAB_STEP LAB_VM_SIZE HOST_MIN_MB

# The Cassandra checkout this file belongs to, and the directory every block runs from
R=$(cd "$(dirname "${BASH_SOURCE[0]}")/../../.." && pwd -P)
A=$R/docs/dse-to-cc5/lab/ansible
[ "$(pwd -P)" = "$(cd "$A" 2>/dev/null && pwd -P)" ] || { echo "source it from $A (here: $PWD): stop"; return 1; }

NEW=
LAB_TLS_OPT=none
# the options, in any order, before the topology
while :; do
  case "$1" in
    --new) NEW=1; shift ;;
    --internode-tls)
      [ "$2" = all ] || { echo "--internode-tls takes all (got '$2'): stop"; unset LAB_TLS_OPT; return 1; }
      LAB_TLS_OPT=all; shift 2 ;;
    *) break ;;
  esac
done
# LAB_TLS_OPT lives only while this file is sourced
trap 'unset LAB_TLS_OPT; trap - RETURN' RETURN
case "$1" in
  one-dc) N=3 ;;
  two-dc) N=6 ;;
  *) echo "the first argument, the topology, must be one-dc or two-dc (got '$1'): stop"; return 1 ;;
esac
TOPO=$1
# the VM sizes: small (the lab's two-DC runs: 2048 MB node VMs need the off-heap reserve of 1280 MB, which leaves heaps
# of 531 MB) or large (4096 MB node VMs, the lab's default reserve); six large VMs need too much host memory
case "$TOPO $2" in
  "one-dc small"|"two-dc small") LAB_VM_SIZE=small; export LAB_MEM=2048 TOOLS_MEM=1024 LAB_OFFHEAP_RESERVE_MB=1280 ;;
  "one-dc large") LAB_VM_SIZE=large; export LAB_MEM=4096 TOOLS_MEM=2048; unset LAB_OFFHEAP_RESERVE_MB ;;
  "two-dc large") echo "the VM size large is for one-dc only (six VMs of 4096 MB need too much host memory):" \
       "two-dc runs with small: stop"; return 1 ;;
  # a path here: the VM size left out, or a settings file written by an earlier version of this file (its run cannot
  # go on with this version); the path itself is not printed
  "$TOPO /"*) echo "the second argument must be the VM size, small or large, before the tarballs (got a path): the VM" \
       "size left out of step 2's line, or a settings file of an earlier version of the skill: stop"; return 1 ;;
  *) echo "the second argument, the VM size, must be small or large (got '$2'): stop"; return 1 ;;
esac
# two data centers: the canary keeps its traffic in each data center, as the lab's two-DC runs do
[ "$TOPO" = two-dc ] && export LAB_CANARY_CONSISTENCY=LOCAL_QUORUM || unset LAB_CANARY_CONSISTENCY
# the host memory the checks ask for before the VMs start (mem 04 $HOST_MIN_MB, mem 05a $HOST_MIN_MB): the memory of the
# node VMs and the tools VM, plus 2048 MB for the host
HOST_MIN_MB=$((N * LAB_MEM + TOOLS_MEM + 2048))
case "$3" in
  /*/dse-6.[89].*-bin.tar.gz|/*/dse-5.1.*-bin.tar.gz) ;;
  *) echo "the third argument must be the absolute path of dse-6.8.<n>…-bin.tar.gz, dse-6.9.<n>…-bin.tar.gz or" \
       "dse-5.1.<n>…-bin.tar.gz (got '$3'): stop"; return 1 ;;
esac
[ -f "$3" ] || { echo "the DSE tarball $3 is not a file: stop"; return 1; }
# the release, without a build suffix (dse-6.9.26-<build>-bin.tar.gz gives 6.9.26)
DSE_VERSION=$(basename "$3" | sed -E 's/^dse-([0-9]+\.[0-9]+\.[0-9]+).*-bin\.tar\.gz$/\1/')
[[ $DSE_VERSION =~ ^(6\.[89]|5\.1)\.[0-9]+$ ]] ||
  { echo "no DSE 6.8, 6.9 or 5.1 release in the name $(basename "$3"): stop"; return 1; }
# DSE 5.1 (storage_compatibility_mode DSE_5_1): 5.1.51 only, the one release the upgrade takes (the preflight refuses
# any other), and one data center only, the topology its lab runs were made with
[[ $DSE_VERSION == 5.1.* && $DSE_VERSION != 5.1.51 ]] &&
  { echo "DSE $DSE_VERSION: of DSE 5.1, only 5.1.51 is upgraded to HCD 2.0: stop"; return 1; }
[[ $DSE_VERSION == 5.1.* && $TOPO != one-dc ]] &&
  { echo "DSE $DSE_VERSION runs with the topology one-dc only (got $TOPO): stop"; return 1; }
[[ $LAB_TLS_OPT == all && $DSE_VERSION != 5.1.* ]] &&
  { echo "--internode-tls all is for DSE 5.1 only (got DSE $DSE_VERSION): stop"; unset LAB_TLS_OPT; return 1; }
case "$4" in
  /*.tar.gz) ;;
  *) echo "the fourth argument must be the absolute path of the HCD 2.0 tarball, a .tar.gz (got '$4'): stop"
     return 1 ;;
esac
[ -f "$4" ] || { echo "the HCD 2.0 tarball $4 is not a file: stop"; return 1; }
# The layout of the HCD 2.0 tarball, as the lab's cc5 role reads it: hcd (bin/hcd at its top, the Cassandra tree under
# resources/cassandra) or apache (the Cassandra tree at its top). T: the Cassandra tree inside the tarball.
# (a load of the settings file takes it from LAB_LAYOUT, written there by the first source, without listing the tarball)
if [ -n "$5" ] && [[ $LAY =~ ^(hcd|apache)$ ]]; then
  L=$LAY
else
  L=$(set -o pipefail; tar -tzf "$4" | awk -F/ '$2 == "bin" && $3 == "hcd" && NF == 3 {f = 1} END {print (f ? "hcd" : "apache")}') ||
    { echo "the HCD 2.0 tarball $4 cannot be listed: stop"; unset LAY; return 1; }
fi
unset LAY
[ "$L" = hcd ] && T=resources/cassandra/ || T=
export DSE_TARBALL=$3 DSE_VERSION CC5_TARBALL=$4 LAB_TOPOLOGY=$TOPO LAB_INTERNODE_COMPRESSION=dc \
  LAB_INTERNODE_ENCRYPTION=$LAB_TLS_OPT LAB_CANARY_LWT_KEYS=50 ANSIBLE_TIMEOUT=60
unset LAB_NODES LAB_CPUS LAB_BOX LAB_LIBVIRT_URI LAB_CANARY_TABLE LAB_CANARY_LOCAL_DC CC5_NODES CC5_VERSION \
  REF_ENABLED TOOLS_ENABLED TOOLS_NODES TOOLS_CPUS LAB_DSE_ENABLE_LEGACY_SSL_STORAGE_PORT \
  LAB_CC5_LEGACY_SSL_STORAGE_PORT_ENABLED LAB_MAX_MUTATION_NODE LAB_MAX_MUTATION_KIB

NET=${LAB_SUBNET:-192.168.57}
# the settings file of this lab's runs
CUR=$HOME/lab-demo/current-${LAB_PREFIX:-dselab_}
PIN=$(git -C "$R" ls-tree HEAD docs/dse-to-cc5/lab | awk '{print $3}')
[ -n "$PIN" ] || { echo "no lab commit pinned in $R (git ls-tree HEAD docs/dse-to-cc5/lab): stop"; return 1; }
I="-i inventories/vagrant/hosts.yml"
# the run data helper, and the lab's captures directory (../captures from the blocks' directory)
RD=$R/.bob/skills/lab-dse-hcd-upgrade/run-data.py
CAP=$R/docs/dse-to-cc5/lab/captures
K=$R/docs/dse-to-cc5/lab/test-env/keys/id_ed25519
if [ -z "$5" ]; then
  G=demo-${DSE_VERSION//./}-$TOPO-$(date -u +%Y%m%dT%H%M%SZ)
elif [[ $5 =~ ^demo-${DSE_VERSION//./}-$TOPO-[0-9]{8}T[0-9]{6}Z$ ]]; then
  G=$5
else
  echo "the fifth argument must be the tag of a run of this release and topology (got '$5'): stop"; return 1
fi
[ -n "$5" ] && [ -n "$NEW" ] && { echo "--new starts a run: it takes no tag: stop"; return 1; }

# need: this shell sourced lab-env.sh and is in the directory of the blocks (every block starts with it); it also ends
# the rerun mode of the block before
need() { unset LAB_RERUN; [ "${LAB_ENV:-}" = "${G:-}" ] && [ -n "$G" ] && [ "$(pwd -P)" = "$(cd "$A" && pwd -P)" ] || { echo "the settings are not loaded in this shell (a new shell), or it is not in $A: put source ${CUR:-\$HOME/lab-demo/current-<VM prefix>} && in front of the block and run it again: stop"; return 1; }; }
# rec <kind> [options]: appends the record(s) of a helper to $C/run.jsonl (run-data.py record, at most 60 seconds);
# only once step 3 wrote $C/00-start.txt (step 3 checks that $C is empty); prints nothing and always succeeds, a
# failure is written to $C/run-data.log (run-data.py writes its own errors there; an exit status other than 0, such as
# an argument error, is written here with what it printed)
rec() { local e; [ -n "${C:-}" ] && [ -e "$C/00-start.txt" ] || return 0; e=$(timeout 60 python3 "$RD" record --dir "$C" --run "$G" --step "${LAB_STEP:-}" --captures "$CAP" "$@" 2>&1 > /dev/null) || echo "$(date -u '+%F %T') recording $1 failed (run-data.py exit $?): $e" >> "$C/run-data.log" 2>/dev/null; return 0; }
# step <n>: the first command of a step's first block (after need): records that the step begins; the records of the
# helpers after it in the same shell that have no name of their own (vpn, subnet, net) carry that step. Prints nothing
step() { LAB_STEP=$1; rec step; }
# rerun: right after need, for a block the skill allows to run once more: until the next need, an output file the block
# writes again is not refused or overwritten, the earlier one is kept as <name>.failed-<n>.<ext> (n = 1, 2, …)
rerun() { LAB_RERUN=1; echo "rerun: the earlier outputs this block writes again are kept as <name>.failed-<n>.<ext>"; rec rerun; }
# fresh <file>: a file a block must not overwrite: refused when it exists, kept aside in the rerun mode
# (fresh <file> <n> keeps it as <name>.failed-<n>.<ext>, for a set of files kept under one n)
fresh() { local f=$1 b e n=${2:-1}; [ -e "$f" ] || return 0; [ -n "${LAB_RERUN:-}" ] || { echo "$f exists already: stop"; return 1; }; b=${f%.*} e=${f##*.}; if [ -z "$2" ]; then while [ -e "$b.failed-$n.$e" ]; do n=$((n + 1)); done; fi; if [ ! -e "$b.failed-$n.$e" ] && mv "$f" "$b.failed-$n.$e"; then rec kept --file "$f" --kept-as "$b.failed-$n.$e"; else echo "cannot keep $f as $b.failed-$n.$e: stop"; return 1; fi; }
# keep <file>: a file a check writes again: overwritten, kept aside in the rerun mode
keep() { [ -n "${LAB_RERUN:-}" ] && [ -e "$1" ] || return 0; fresh "$1"; }
# on <n> <command>: runs a command on dse-node-<n>
on() { local node=$1; shift; ssh -n -q -o StrictHostKeyChecking=no -o UserKnownHostsFile=/dev/null -o ConnectTimeout=10 -i "$K" "vagrant@$NET.1$node" "$@"; }
# nt <n> <dse|cc5> <args>: nodetool on dse-node-<n>
nt() { local node=$1 prod=$2; shift 2; timeout 120 ssh -n -q -o StrictHostKeyChecking=no -o UserKnownHostsFile=/dev/null -o ConnectTimeout=10 -i "$K" "vagrant@$NET.1$node" "sudo /opt/$prod/bin/nodetool $*"; }
# prod <n>: the product running on dse-node-<n>: cc5, dse, none (neither service active) or unreachable
prod() { local p; p=$(on "$1" 'if systemctl is-active --quiet cc5; then echo cc5; elif systemctl is-active --quiet dse; then echo dse; else echo none; fi'); echo "${p:-unreachable}"; }
# pr <file>: the recap of a playbook's output file (NO RECAP … stop when it has none); it fails unless every host
# line has failed=0 and unreachable=0 (recorded as a play, unless play or cr called it: they record their own)
pr() { local r; grep -E '^[A-Za-z0-9.-]+ +: ok=' "$1" | awk '{h++} /(failed|unreachable)=[1-9]/ {b = b " " $1} END {if (!h) print "recap: NO RECAP, the playbook did not finish: stop"; else print "recap: " h " host line(s), " (b ? "FAILED or UNREACHABLE:" b : "failed=0, unreachable=0"); exit (h && !b) ? 0 : 1}'; r=$?; [[ ${FUNCNAME[1]:-} =~ ^(play|cr)$ ]] || rec play --name "$(basename "$1" .txt)" --file "$1"; return $r; }
# pb <name>: for the playbook that play <name> runs or ran (any playbook): running (an ansible-playbook process still
# writes $C/<name>.txt), finished, failed, interrupted or not run; a finished or failed playbook is recorded as a
# play (its block died before it could record it), once, unless a play of that name was recorded since its block
# started
pb() { local f=$C/$1.txt r p; r=$(for p in $(pgrep -f 'ansible-playbook'); do [ "$(readlink /proc/$p/fd/1 2>/dev/null)" = "$(cd "$C" && pwd -P)/$1.txt" ] && ps -o pid=,args= -p $p; done); if [ -n "$r" ]; then echo "running: $(head -1 <<< "$r" | sed 's/^ *//' | cut -c1-160) ($(grep -c . <<< "$r") process(es))"; elif [ ! -e "$f" ]; then echo "not run: $1"; elif ! grep -q 'PLAY RECAP' "$f"; then echo "interrupted: $1"; elif grep -Eq '(failed|unreachable)=[1-9]' "$f"; then echo "failed: $1"; rec play --name "$1" --file "$f" --event pb; else echo "finished: $1"; rec play --name "$1" --file "$f" --event pb; fi; }
# play <name> <playbook> [args]: runs a playbook, its whole output in $C/<name>.txt (refused when that file exists,
# kept aside in the rerun mode), then its recap; it fails when pr does
play() { local n=$1 p=$2 t r; shift 2; fresh "$C/$n.txt" || return 1; t=$(date -u +%FT%TZ); ansible-playbook $I "playbooks/$p" "$@" > "$C/$n.txt" 2>&1; pr "$C/$n.txt"; r=$?; rec play --name "$n" --file "$C/$n.txt" --playbook "$p" --started "$t" --args="$*"; return $r; }
# long <name>, with the block's commands on its standard input (a here-document): runs a long block in the background,
# detached from this shell and its session (setsid, nohup), in a new bash that loads $CUR (the settings file) and runs
# need first; its files are $C/<name>-block.sh (the commands), -block.txt (their output), -block.pid and -block.exit
# (the exit status, once finished). Refused while another long block of the run is running, and when <name> was
# started already (kept aside in the rerun mode). It prints "started <name>"; then wt <name> waits for it.
long() {
  local n=$1 b x o k t
  [[ $n =~ ^[0-9][0-9a-z.-]*$ ]] || { echo "long needs a block name, like 05-cluster (got '$n'): stop"; return 1; }
  # a here-document is there at once: no first line within 5 seconds means none was given
  IFS= read -r -t 5 k || { echo "long reads the block's commands from a here-document (none given): stop"; return 1; }
  k=$k$'\n'$(cat)
  [ -n "${k//[[:space:]]/}" ] || { echo "no commands on the standard input of long: stop"; return 1; }
  for x in "$C"/*-block.pid; do
    [ -e "$x" ] || continue
    o=${x%.pid}
    [ -e "$o.exit" ] || ! running "$o" ||
      { x=$(basename "$o"); echo "the long block ${x%-block} is still running (source $CUR && need && wt ${x%-block}): stop"; return 1; }
  done
  b=$C/$n-block
  # the four files of an earlier start are kept under one n, in the rerun mode
  o=1; while [ -e "$b.failed-$o.sh" ] || [ -e "$b.failed-$o.txt" ] || [ -e "$b.failed-$o.pid" ] || [ -e "$b.failed-$o.exit" ]; do o=$((o + 1)); done
  for x in sh txt pid exit; do fresh "$b.$x" $o || return 1; done
  {
    echo "# the long block $n of the run $G"
    echo "source $(printf %q "$CUR") > /dev/null 2>&1 ||"
    echo "  { source $(printf %q "$CUR"); echo \"loading $CUR failed: stop\"; exit 1; }"
    echo "[ \"\$G\" = $(printf %q "$G") ] || { echo \"$CUR names the run \$G, not $G: stop\"; exit 1; }"
    echo 'need || exit 1'
    [[ $n =~ ^[0-9][0-9] ]] && echo "LAB_STEP=$((10#${n:0:2}))"
    [ -n "${LAB_RERUN:-}" ] && echo 'LAB_RERUN=1'
    printf '%s\n' "$k"
  } > "$b.sh"
  t=$(date -u +%FT%TZ)
  # in a subshell, so an interactive shell prints no job lines; the block's end is recorded before its exit file
  # appears, so it is in run.jsonl once wt says finished
  ( setsid nohup bash -c 'echo $$ > "$1.pid"; bash "$1.sh" > "$1.txt" 2>&1 < /dev/null; echo $? > "$1.exit.tmp"; [ -e "$3/00-start.txt" ] && { e=$(timeout 60 python3 "$2" record --dir "$3" --run "$4" --captures "$5" block --event finished --name "$6" --exit "$(cat "$1.exit.tmp")" 2>&1 > /dev/null) || echo "$(date -u "+%F %T") recording block failed (run-data.py exit $?): $e" >> "$3/run-data.log"; }; mv "$1.exit.tmp" "$1.exit"' \
    _ "$b" "$RD" "$C" "$G" "$CAP" "$n" > /dev/null 2>&1 < /dev/null & )
  for x in $(seq 20); do [ -s "$b.pid" ] && break; sleep 0.5; done
  [ -s "$b.pid" ] || { echo "the long block $n did not start: stop"; return 1; }
  rec block --event started --name "$n" --time "$t"
  echo "started $n at $(date -u '+%T') UTC (pid $(cat "$b.pid")); now run: source $CUR && need && wt $n"
}
# running <$C/name-block>: whether a process of that long block is alive: its background shell, or a process left in
# its session (setsid made that shell the session leader, its pid the session id) that runs the block's script or runs
# in the blocks' directory (a playbook), and that started after the block (a later, unrelated session that got the
# same id, even one opened in that directory, does not count)
running() { local p q t; p=$(cat "$1.pid" 2>/dev/null); [ -n "$p" ] || return 1; grep -qaF "$1" "/proc/$p/cmdline" 2>/dev/null && return 0; t=$(stat -c %Y "$1.pid"); for q in $(pgrep -s "$p"); do [ $(( $(date +%s) - $(ps -o etimes= -p "$q" 2>/dev/null || echo 0) )) -ge $((t - 2)) ] || continue; grep -qaF "$1" "/proc/$q/cmdline" 2>/dev/null || [ "$(readlink "/proc/$q/cwd" 2>/dev/null)" = "$(cd "$A" && pwd -P)" ] && return 0; done; return 1; }
# wt <name>: waits for the long block <name>, at most 4 minutes per call: "running: …" (call wt again right away),
# "finished exit=<n>" then the block's whole output, "died: …" (no process of the block is left, and no exit status)
# or "not started: …"
wt() { local n=$1 b=$C/$1-block s=$SECONDS; [ -e "$b.pid" ] || { echo "not started: $n (no $b.pid)"; return 1; }; while :; do if [ -e "$b.exit" ]; then echo "finished exit=$(cat "$b.exit"): $n, output below"; cat "$b.txt"; return 0; elif ! running "$b"; then [ -e "$b.exit" ] && continue; echo "died: $n, no process of the block is left and it wrote no exit status; the last lines of $b.txt:"; tail -5 "$b.txt"; rec block --event died --name "$n"; return 1; elif [ $((SECONDS - s)) -ge 240 ]; then echo "running: $n, started $(date -u -r "$b.pid" '+%T') UTC, $(( ($(date +%s) - $(date -r "$b.pid" +%s)) / 60 )) min ago; call source $CUR && need && wt $n again"; return 0; fi; sleep 5; done; }
# ctr: the host's Docker and Podman containers that are not stopped (docker ps and podman ps leave out the exited
# ones; paused ones, which still hold memory, are counted), conmon processes counted too (rootful Podman), one line
ctr() { local d p; if d=$(docker ps -q 2>/dev/null); then d="$(grep -c . <<< "$d") (docker ps)"; else d="$(pgrep -c '^(containerd-shim|docker-proxy)') (docker processes)"; fi; if p=$(podman ps -q 2>/dev/null); then p="$(grep -c . <<< "$p") (podman ps)"; else p="0 (no podman)"; fi; echo "containers: $d, $p, $(pgrep -c '^conmon$') (conmon processes)"; }
# mem <name> <minimum MB>: the host's memory and its containers (ctr; a count above 0 is looked at again 10 seconds
# later, as a container that is ending can still be counted, and both looks are written), in $C/<name>-host-free.txt;
# "MEMORY OK: <n> MB available, at least <minimum> MB needed" or the same with MEMORY LOW and ": stop" (also written
# at the end of the file), then containers: 0 or CONTAINERS RUNNING: stop; it fails on a stop, so the rest of a block
# does not run (a minimum that is not a number, such as an empty HOST_MIN_MB, is a stop before anything is written)
mem() { local f=$C/$1-host-free.txt c s= z='^containers: 0 \([a-z ]+\), 0 \([a-z ]+\), 0 \([a-z ]+\)$'; [[ ${2:-} =~ ^[0-9]+$ ]] || { echo "mem needs a minimum in MB (got '${2:-}'): stop"; return 1; }; keep "$f" || return 1; rm -f "$f.tmp"; c=$(ctr); grep -qE "$z" <<< "$c" || { echo "first look, $(date -u '+%T') UTC: $c" > "$f.tmp"; sleep 10; c=$(ctr); }; { free -m; [ -e "$f.tmp" ] && cat "$f.tmp"; echo "$c"; } > "$f"; rm -f "$f.tmp"; awk -v min="$2" '/^Mem:/ {a=$7} END {printf "MEMORY %s: %d MB available, at least %d MB needed%s\n", (a >= min) ? "OK" : "LOW", a, min, (a >= min) ? "" : ": stop"; exit (a >= min) ? 0 : 1}' "$f" >> "$f" || s=1; cat "$f"; if grep -qE "$z" <<< "$c"; then echo "containers: 0"; else echo "CONTAINERS RUNNING: stop"; s=1; fi; rec mem --name "$1" --file "$f" --min "$2"; [ -z "$s" ]; }
# net: whether each node and the tools VM reach the AlmaLinux mirrors through the host's NAT (the lab's dnf tasks
# install packages from them): node <n>: 200 (tools: 200) when it does; 000 (no answer in 20 seconds), another code,
# "no curl", "no output" or "ssh failed": NETWORK DOWN: stop
# (net, vpn and subnet print their lines as they come and keep them in a temporary file for the record, removed when
# they return; a shell killed meanwhile can leave it in /tmp)
_net() { local n h c r=0; for n in $(seq 1 $N) tools; do [ $n = tools ] && h=$NET.101 || h=$NET.1$n; c=$(ssh -n -q -o StrictHostKeyChecking=no -o UserKnownHostsFile=/dev/null -o ConnectTimeout=10 -i "$K" "vagrant@$h" "command -v curl > /dev/null || { echo no curl; exit 0; }; curl -s -o /dev/null -m 20 -w '%{http_code}' https://mirrors.almalinux.org/mirrorlist/9/baseos; exit 0"); if [ $? = 255 ]; then c="ssh failed"; elif [ -z "$c" ]; then c="no output"; fi; [ $n = tools ] && echo "tools: $c" || echo "node $n: $c"; [ "$c" = 200 ] || r=1; done; [ $r = 0 ] || echo "NETWORK DOWN (the host's VPNs, sysctl net.ipv4.ip_forward, its default route): stop"; return $r; }
net() { local t r; t=$(mktemp) || { _net; return; }; _net | tee "$t"; r=${PIPESTATUS[0]}; rec net --text="$(cat "$t")"; rm -f "$t"; return $r; }
# vpn: the host's connected VPNs, whose connection or disconnection can break the NAT of the VMs: "vpn: none found", or
# what it found, then "VPN ON: stop": the VPN interfaces that are up (tunl0, the ipip device, left out), the active
# NetworkManager VPN and WireGuard connections, and the client processes that run only while connected (the clients
# that run as services, connected or not, such as AnyConnect or GlobalProtect, show by their interface)
_vpn() { local i c p; i=$(ip -o link show up 2>/dev/null | awk -F': ' '{sub(/@.*/, "", $2); print $2}' | grep -E '^(tun|wg|ppp|ipsec|vpn|cscotun|gpd|nordlynx|proton)' | grep -vx 'tunl0' | paste -sd' ' -); c=$(nmcli -t -f NAME,TYPE connection show --active 2>/dev/null | grep -E ':(vpn|wireguard)$' | sed 's/:[^:]*$//; s/\\:/:/g' | paste -sd',' - | sed 's/,/, /g'); p=$(pgrep -lx 'openvpn|openconnect|vpnc|openfortivpn' | awk '{print $2}' | sort -u | paste -sd' ' -); if [ -z "$i$c$p" ]; then echo "vpn: none found"; else i="vpn:${i:+ interfaces $i;}${c:+ NetworkManager connections $c;}${p:+ processes $p;}"; echo "${i%;}"; echo "VPN ON: stop"; return 1; fi; }
vpn() { local t r; t=$(mktemp) || { _vpn; return; }; _vpn | tee "$t"; r=${PIPESTATUS[0]}; rec vpn --text="$(cat "$t")"; rm -f "$t"; return $r; }
# kl <name>: the host's kernel log and the log of systemd-oomd from the run's start ($C/00-start.txt) to now, in
# $C/<name>-host-kernel.txt (AGENTS.md, "The lab host")
kl() { local f=$C/$1-host-kernel.txt s e p=; keep "$f" || return 1; s=$(cat "$C/00-start.txt" 2>/dev/null); e=$(date -u '+%F %T'); [ -n "$s" ] || { echo "KERNEL LOG NOT SAVED (no $C/00-start.txt): stop"; return 1; }; journalctl _TRANSPORT=kernel --utc --since "$s UTC" --until "$e UTC" --no-pager > "$f" 2>&1; grep -qE 'insufficient permissions|not seeing messages' "$f" && p=sudo; [ -n "$p" ] && sudo -n journalctl _TRANSPORT=kernel --utc --since "$s UTC" --until "$e UTC" --no-pager > "$f" 2>&1; ${p:+sudo -n} journalctl -u systemd-oomd --utc --since "$s UTC" --until "$e UTC" --no-pager >> "$f" 2>&1; if grep -qE 'Failed to parse|^sudo:|No journal files|insufficient permissions|not seeing messages' "$f"; then echo "KERNEL LOG NOT SAVED (see $f): stop"; rec kernel-log --name "$1" --file "$f" --saved no; return 1; else echo "kernel log $s to $e UTC: $(wc -l < "$f") lines in $f"; rec kernel-log --name "$1" --file "$f" --saved yes; fi; }
# tarball <name>: the sha256 of the two tarballs and the files of the HCD 2.0 tarball the lab and the runbook use
tarball() { local f=$C/$1.txt l m= x r; sha256sum "$DSE_TARBALL" "$CC5_TARBALL" | tee "$f"; l=$(tar -tzf "$CC5_TARBALL" | sed -E 's#^[^/]+/##'); for x in bin/cassandra bin/nodetool conf/cassandra.yaml conf/cassandra-env.sh conf/jvm17-server.options tools/bin/dsepreflight; do grep -qx "$T$x" <<< "$l" || { echo "MISSING in the HCD 2.0 tarball: $T$x" | tee -a "$f"; m=1; }; done; if [ "$L" = hcd ]; then for x in bin/hcd resources/hcd/conf/hcd.yaml; do grep -qx "$x" <<< "$l" || { echo "MISSING in the HCD 2.0 tarball: $x" | tee -a "$f"; m=1; }; done; [ "$(grep -cE '^lib/hcd-core-[0-9][^/]*\.jar$' <<< "$l")" = 1 ] || { echo "MISSING in the HCD 2.0 tarball: exactly one lib/hcd-core-<version>.jar" | tee -a "$f"; m=1; }; fi; [ -z "$m" ] && echo "layout ok: $L" | tee -a "$f"; r=$?; rec run-start --file "$f" --release "$DSE_VERSION" --topology "$TOPO" --nodes "$N" --prefix "${LAB_PREFIX:-dselab_}" --subnet "$NET" --lab "$PIN" --layout "$L" --vm-size "$LAB_VM_SIZE" --vm-mb "$LAB_MEM" --tools-mb "$TOOLS_MEM" --internode-tls "$LAB_INTERNODE_ENCRYPTION"; return $r; }
# subnet: whether the lab's subnet is free on the host, or used only by the libvirt network of this prefix's lab
_subnet() { local n x d o=; n=$(for x in $(virsh -c qemu:///system net-list --all --name); do virsh -c qemu:///system net-dumpxml "$x" | grep -q "ip address='$NET\.1'" && echo "$x"; done); if [ -z "$n" ]; then if ip -4 addr | grep -q " $NET\."; then echo "SUBNET $NET IN USE on the host, not by libvirt: stop"; return 1; fi; echo "subnet $NET: free"; return 0; fi; for d in $(virsh -c qemu:///system list --all --name); do [[ $d == "${LAB_PREFIX:-dselab_}"* ]] && continue; virsh -c qemu:///system domiflist "$d" | awk 'NR > 2 {print $3}' | grep -qx "$n" && o="$o $d"; done; if [ -n "$o" ]; then echo "SUBNET $NET USED BY$o: stop"; return 1; fi; echo "subnet $NET: network $n, no VM of another lab on it"; }
subnet() { local t r; t=$(mktemp) || { _subnet; return; }; _subnet | tee "$t"; r=${PIPESTATUS[0]}; rec subnet --text="$(cat "$t")"; rm -f "$t"; return $r; }
# chk <name>: the lab's host check (check-host.sh), its whole output in $C/<name>-check-host.txt; prints its exit
# status and its FAIL lines
chk() { local f=$C/$1-check-host.txt r; keep "$f" || return 1; ../test-env/scripts/check-host.sh > "$f" 2>&1; r=$?; echo "check-host: exit $r, $(grep -c '^FAIL' "$f") FAIL line(s)"; rec check-host --name "$1" --file "$f" --exit "$r"; return $r; }
# views <name>: each node's product and its view of the ring
views() { local n p r; for n in "" $(seq 1 $N); do keep "$C/$1${n:+-n$n}.txt" || return 1; done; for n in $(seq 1 $N); do p=$(prod $n); nt $n $p status > "$C/$1-n$n.txt" 2>&1; echo "node $n ($p): $(grep -c '^UN ' "$C/$1-n$n.txt") UN; DN: $(grep '^DN ' "$C/$1-n$n.txt" | awk '{print $2}' | paste -sd' ' -)"; done | tee "$C/$1.txt"; r=$?; rec views --name "$1" --file "$C/$1.txt"; return $r; }
# daemon <name>: the main class of each node's JVM, for the upgraded nodes (HcdDaemon when bin/hcd started it, else
# CassandraDaemon); "none found" for a node without one
daemon() { local n c r; keep "$C/$1.txt" || return 1; for n in $(seq 1 $N); do c=$(on $n 'ps -o args= -C java' | grep -oE 'com\.datastax\.hcd\.server\.HcdDaemon|org\.apache\.cassandra\.service\.CassandraDaemon' | head -1); echo "node $n: main class ${c:-none found}"; done | tee "$C/$1.txt"; r=$?; rec daemon --name "$1" --file "$C/$1.txt"; return $r; }
# compat <name>: each upgraded node's storage compatibility mode (the internode one too in the output of earlier
# builds, which printed it)
compat() { local n p r; for n in "" $(seq 1 $N); do keep "$C/$1${n:+-n$n}.txt" || return 1; done; for n in $(seq 1 $N); do p=$(prod $n); if [ "$p" = cc5 ]; then nt $n cc5 compatstatus > "$C/$1-n$n.txt" 2>&1; echo "node $n: $(grep -E '^(Internode|Storage) compatibility mode' "$C/$1-n$n.txt" | sed 's/  */ /g' | paste -sd';' -)"; else echo "node $n: $p"; fi; done | tee "$C/$1.txt"; r=$?; rec compat --name "$1" --file "$C/$1.txt"; return $r; }
# oom <name>: the kernel OOM kills on each node since its boot (with the kernel's lines when there are some)
oom() { local n c r; keep "$C/$1.txt" || return 1; for n in $(seq 1 $N); do c=$(on $n 'grep "^oom_kill " /proc/vmstat | cut -d" " -f2'); echo "node $n: kernel OOM kills ${c:-? (ssh failed)}"; [ "${c:-0}" = 0 ] || on $n 'sudo dmesg -T | grep -i "killed process"'; done | tee "$C/$1.txt"; r=$?; rec oom --name "$1" --file "$C/$1.txt"; return $r; }
# cr <name> [args]: a report of the default canary: the recap, its totals and its result, and the report's path; it
# fails, with a line ending in stop, when the playbook failed or wrote no new report
cr() { local m r p f=$C/$1.txt n=$1; shift; fresh "$f" || return 1; m=$(mktemp); ansible-playbook $I playbooks/canary-report.yml -e capture_tag=$G "$@" > "$f" 2>&1; r=$(find ../captures/$G -maxdepth 1 -name 'canary-report-2*.txt' -newer "$m" 2>/dev/null | sort | tail -1); rm -f "$m"; p=$(pr "$f" | cut -d' ' -f2- | sed 's/: stop$//'); if [ -n "$r" ] && pr "$f" > /dev/null; then echo "canary: $p $(grep -hE '^ *(totals|RESULT)' "$r" | paste -sd' ' -) (report $r)"; rec cr --name "$n" --file "$f" --report "$r" --exit 0; else echo "canary: $p${r:+ (report $r)}${r:-, NO NEW REPORT}: stop"; rec cr --name "$n" --file "$f" --report "$r" --exit 1; return 1; fi; }
# rundata: at the run's end (step 10): records its end, writes $C/summary.json from $C/run.jsonl and validates both:
# "summary: …" then "run data: ok (<n> records)", or the problems and a line ending in stop
rundata() { command -v python3 > /dev/null || { echo "run data: no python3 on this host: stop"; return 1; }; python3 "$RD" finish --dir "$C" --run "$G" --step "${LAB_STEP:-}" --captures "$CAP"; }
# tlsck <name>: with --internode-tls all, the lab's internode TLS check (playbooks/internode-tls-check.yml) into
# $C/<name>.txt, its evidence in ../captures/$G-<name>/: the recap, then its report lines
tlsck() {
  local r
  [ "$LAB_INTERNODE_ENCRYPTION" = all ] || { echo "tlsck: internode TLS is off in this run: stop"; return 1; }
  play "$1" internode-tls-check.yml -e capture_tag=$G-$1; r=$?
  [ -e "$C/$1.txt" ] || return $r
  grep -oE '"msg": "dse-node-[0-9]+\.lab [^"]*"' "$C/$1.txt" | sed -E 's/^"msg": "//; s/"$//'
  return $r
}
# lab: the lab checkout is at the commit the branch pins
lab() { [ -n "$PIN" ] && [ "$(git -C "$R/docs/dse-to-cc5/lab" rev-parse HEAD 2>/dev/null)" = "$PIN" ] && echo "lab ${PIN:0:7}" || echo "LAB NOT AT ${PIN:+${PIN:0:7}}${PIN:-a pinned commit}: stop"; }

lab | grep -q '^lab ' || { lab; echo "the lab checkout is not at the commit the branch pins: stop"; return 1; }
# a run is started once: the run $CUR names must have ended (its 99-end.txt), or --new be given, and even then no long
# block of that run may still run
if [ -z "$5" ] && [ -e "$CUR" ]; then
  LAB_OLD_RUN=$(grep -oE 'demo-[0-9]+-(one|two)-dc-[0-9]{8}T[0-9]{6}Z' "$CUR" | tail -1)
  if [ -n "$LAB_OLD_RUN" ] && [ -d "$HOME/lab-demo/$LAB_OLD_RUN" ] && [ ! -e "$HOME/lab-demo/$LAB_OLD_RUN/99-end.txt" ]; then
    if [ -z "$NEW" ]; then
      echo "the run $LAB_OLD_RUN is not finished: load its settings with 'source $CUR';" \
        "a new run only when the user asked for one, with --new before the topology: stop"
      unset LAB_OLD_RUN NEW; return 1
    fi
    for LAB_OLD_PID in "$HOME/lab-demo/$LAB_OLD_RUN"/*-block.pid; do
      [ -e "$LAB_OLD_PID" ] && [ ! -e "${LAB_OLD_PID%.pid}.exit" ] && running "${LAB_OLD_PID%.pid}" &&
        { echo "a long block of the run $LAB_OLD_RUN still runs ($LAB_OLD_PID): stop"; unset LAB_OLD_RUN LAB_OLD_PID NEW; return 1; }
    done
  fi
  unset LAB_OLD_RUN LAB_OLD_PID
fi
unset NEW
# every output of the run, outside git
C=$HOME/lab-demo/$G
mkdir -p "$C" || { echo "cannot create $C: stop"; return 1; }
if [ -z "$5" ]; then
  {
    [ -n "${LAB_PREFIX:-}" ] && echo "export LAB_PREFIX=$(printf %q "$LAB_PREFIX")" || echo "unset LAB_PREFIX"
    [ -n "${LAB_SUBNET:-}" ] && echo "export LAB_SUBNET=$(printf %q "$LAB_SUBNET")" || echo "unset LAB_SUBNET"
    echo "export LAB_LAYOUT=$L"
    echo "cd $(printf %q "$A") && source $(printf %q "$R/.bob/skills/lab-dse-hcd-upgrade/lab-env.sh")" \
      "$([ "$LAB_TLS_OPT" = all ] && echo "--internode-tls all ")$TOPO $LAB_VM_SIZE" \
      "$(printf %q "$DSE_TARBALL") $(printf %q "$CC5_TARBALL") $G"
  } > "$CUR"
fi
LAB_ENV=$G
# a load of the settings file, in every new shell: one short line
[ -n "$5" ] && { echo "settings: run $G loaded, VM size $LAB_VM_SIZE (host memory check $HOST_MIN_MB MB), VM prefix ${LAB_PREFIX:-dselab_}, subnet $NET$([ "$LAB_TLS_OPT" = all ] && echo ", internode TLS all"); $(lab)"; unset LAB_TLS_OPT; return 0; }
echo "settings: DSE $DSE_VERSION, HCD 2.0 $(basename "$CC5_TARBALL") ($L layout), topology $TOPO ($N nodes), VM size $LAB_VM_SIZE (VMs ${LAB_MEM} MB + tools ${TOOLS_MEM} MB, host memory check $HOST_MIN_MB MB), internode TLS $LAB_TLS_OPT, compression dc, canary LWT keys 50, VM prefix ${LAB_PREFIX:-dselab_}, subnet $NET, run $G, outputs in $C; $(lab)"
unset LAB_TLS_OPT
