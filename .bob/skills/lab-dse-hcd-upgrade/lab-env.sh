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
#   source ../../../../.bob/skills/lab-dse-hcd-upgrade/lab-env.sh <topology> <DSE tarball> <HCD 2.0 tarball>
#
# <topology> is one-dc (three nodes in dc1) or two-dc (six nodes, dc1 and dc2); the two tarballs are absolute paths.
# This first source starts a run: its tag G (demo-<DSE release digits>-<topology>-<UTC time>), its output directory
# $HOME/lab-demo/<G>, and the file $HOME/lab-demo/current, which sets the same values again in a new terminal:
#
#   source $HOME/lab-demo/current
#
# (it passes the tag as a fourth argument). LAB_PREFIX and LAB_SUBNET are kept when set (a second lab beside a running
# one, see the lab's README), and written into current. It prints one line with the settings and the lab commit, or a
# line ending in "stop".

(return 0 2>/dev/null) || { echo "lab-env.sh must be sourced (source lab-env.sh …), not executed: stop"; exit 1; }
# set again only at the end, once every check passed: a failed source leaves need refusing every block
unset LAB_ENV

# The Cassandra checkout this file belongs to, and the directory every block runs from
R=$(cd "$(dirname "${BASH_SOURCE[0]}")/../../.." && pwd -P)
A=$R/docs/dse-to-cc5/lab/ansible
[ "$(pwd -P)" = "$(cd "$A" 2>/dev/null && pwd -P)" ] || { echo "source it from $A (here: $PWD): stop"; return 1; }

case "$1" in
  one-dc) N=3; export LAB_MEM=4096 TOOLS_MEM=2048; unset LAB_OFFHEAP_RESERVE_MB LAB_CANARY_CONSISTENCY ;;
  # two data centers: small VMs, and the canary keeps its traffic in each data center, as the lab's two-DC runs do
  two-dc) N=6; export LAB_MEM=2048 TOOLS_MEM=1024 LAB_OFFHEAP_RESERVE_MB=1280 LAB_CANARY_CONSISTENCY=LOCAL_QUORUM ;;
  *) echo "the first argument, the topology, must be one-dc or two-dc (got '$1'): stop"; return 1 ;;
esac
TOPO=$1
case "$2" in
  /*/dse-6.[89].*-bin.tar.gz) ;;
  *) echo "the second argument must be the absolute path of dse-6.8.<n>…-bin.tar.gz or dse-6.9.<n>…-bin.tar.gz" \
       "(got '$2'): stop"; return 1 ;;
esac
[ -f "$2" ] || { echo "the DSE tarball $2 is not a file: stop"; return 1; }
# the release, without a build suffix (dse-6.9.26-<build>-bin.tar.gz gives 6.9.26)
DSE_VERSION=$(basename "$2" | sed -E 's/^dse-([0-9]+\.[0-9]+\.[0-9]+).*-bin\.tar\.gz$/\1/')
[[ $DSE_VERSION =~ ^6\.[89]\.[0-9]+$ ]] || { echo "no DSE 6.8 or 6.9 release in the name $(basename "$2"): stop"; return 1; }
case "$3" in
  /*.tar.gz) ;;
  *) echo "the third argument must be the absolute path of the HCD 2.0 tarball, a .tar.gz (got '$3'): stop"; return 1 ;;
esac
[ -f "$3" ] || { echo "the HCD 2.0 tarball $3 is not a file: stop"; return 1; }
# The layout of the HCD 2.0 tarball, as the lab's cc5 role reads it: hcd (bin/hcd at its top, the Cassandra tree under
# resources/cassandra) or apache (the Cassandra tree at its top). T: the Cassandra tree inside the tarball.
L=$(set -o pipefail; tar -tzf "$3" | awk -F/ '$2 == "bin" && $3 == "hcd" && NF == 3 {f = 1} END {print (f ? "hcd" : "apache")}') ||
  { echo "the HCD 2.0 tarball $3 cannot be listed: stop"; return 1; }
[ "$L" = hcd ] && T=resources/cassandra/ || T=
export DSE_TARBALL=$2 DSE_VERSION CC5_TARBALL=$3 LAB_TOPOLOGY=$TOPO LAB_INTERNODE_COMPRESSION=dc \
  LAB_INTERNODE_ENCRYPTION=none LAB_CANARY_LWT_KEYS=50 ANSIBLE_TIMEOUT=60
unset LAB_NODES LAB_CPUS LAB_BOX LAB_LIBVIRT_URI LAB_CANARY_TABLE LAB_CANARY_LOCAL_DC CC5_NODES CC5_VERSION \
  REF_ENABLED TOOLS_ENABLED TOOLS_NODES TOOLS_CPUS LAB_DSE_ENABLE_LEGACY_SSL_STORAGE_PORT \
  LAB_CC5_LEGACY_SSL_STORAGE_PORT_ENABLED LAB_MAX_MUTATION_NODE LAB_MAX_MUTATION_KIB

NET=${LAB_SUBNET:-192.168.57}
PIN=$(git -C "$R" ls-tree HEAD docs/dse-to-cc5/lab | awk '{print $3}')
[ -n "$PIN" ] || { echo "no lab commit pinned in $R (git ls-tree HEAD docs/dse-to-cc5/lab): stop"; return 1; }
I="-i inventories/vagrant/hosts.yml"
K=$R/docs/dse-to-cc5/lab/test-env/keys/id_ed25519
if [ -z "$4" ]; then
  G=demo-${DSE_VERSION//./}-$TOPO-$(date -u +%Y%m%dT%H%M%SZ)
elif [[ $4 =~ ^demo-${DSE_VERSION//./}-$TOPO-[0-9]{8}T[0-9]{6}Z$ ]]; then
  G=$4
else
  echo "the fourth argument must be the tag of a run of this release and topology (got '$4'): stop"; return 1
fi

# need: this shell sourced lab-env.sh and is in the directory of the blocks (every block starts with it)
need() { [ "${LAB_ENV:-}" = "${G:-}" ] && [ -n "$G" ] && [ "$(pwd -P)" = "$(cd "$A" && pwd -P)" ] || { echo "lab-env.sh is not sourced here, or this is not $A: stop"; return 1; }; }
# on <n> <command>: runs a command on dse-node-<n>
on() { local node=$1; shift; ssh -n -q -o StrictHostKeyChecking=no -o UserKnownHostsFile=/dev/null -o ConnectTimeout=10 -i "$K" "vagrant@$NET.1$node" "$@"; }
# nt <n> <dse|cc5> <args>: nodetool on dse-node-<n>
nt() { local node=$1 prod=$2; shift 2; timeout 120 ssh -n -q -o StrictHostKeyChecking=no -o UserKnownHostsFile=/dev/null -o ConnectTimeout=10 -i "$K" "vagrant@$NET.1$node" "sudo /opt/$prod/bin/nodetool $*"; }
# prod <n>: the product running on dse-node-<n>: cc5, dse, none (neither service active) or unreachable
prod() { local p; p=$(on "$1" 'if systemctl is-active --quiet cc5; then echo cc5; elif systemctl is-active --quiet dse; then echo dse; else echo none; fi'); echo "${p:-unreachable}"; }
# pr <file>: the recap of a playbook's output file
pr() { grep -E '^[A-Za-z0-9.-]+ +: ok=' "$1" | awk '{h++} /(failed|unreachable)=[1-9]/ {b = b " " $1} END {print "recap: " h " host line(s), " (b ? "FAILED or UNREACHABLE:" b : "failed=0, unreachable=0")}'; }
# pb <name>: running (upgrade-cluster.yml or drop-compat.yml still runs from this checkout), finished, failed,
# interrupted or not run, for the output file $C/<name>.txt
pb() { local f=$C/$1.txt r p; r=$(for p in $(pgrep -f 'ansible-playbook.*(upgrade-cluster|drop-compat)'); do [ "$(readlink /proc/$p/cwd)" = "$(cd "$A" && pwd -P)" ] && ps -o pid=,args= -p $p; done); if [ -n "$r" ]; then echo "running: $(head -1 <<< "$r" | cut -c1-160) ($(grep -c . <<< "$r") process(es))"; elif [ ! -e "$f" ]; then echo "not run: $1"; elif ! grep -q 'PLAY RECAP' "$f"; then echo "interrupted: $1"; elif grep -Eq '(failed|unreachable)=[1-9]' "$f"; then echo "failed: $1"; else echo "finished: $1"; fi; }
# play <name> <playbook> [args]: runs a playbook, its whole output in $C/<name>.txt (refused when that file exists),
# then its recap
play() { local n=$1 p=$2; shift 2; [ -e "$C/$n.txt" ] && { echo "$C/$n.txt exists already: stop"; return 1; }; ansible-playbook $I "playbooks/$p" "$@" > "$C/$n.txt" 2>&1; pr "$C/$n.txt"; }
# mem <name> <minimum MB>: the host's memory and its running Docker and Podman containers (conmon processes counted
# too: rootful Podman), in $C/<name>-host-free.txt; MEMORY OK or MEMORY LOW: stop, then containers: 0 or CONTAINERS
# RUNNING: stop; it fails on a stop, so the rest of a block does not run
mem() { local f=$C/$1-host-free.txt d p c; if d=$(docker ps -q 2>/dev/null); then d="$(grep -c . <<< "$d") (docker ps)"; else d="$(pgrep -c '^(containerd-shim|docker-proxy)') (docker processes)"; fi; if p=$(podman ps -q 2>/dev/null); then p="$(grep -c . <<< "$p") (podman ps)"; else p="0 (no podman)"; fi; c="$(pgrep -c '^conmon$') (conmon processes)"; { free -m; echo "containers: $d, $p, $c"; } > "$f"; cat "$f"; awk -v min="$2" '/^Mem:/ {a=$7} END {print ((a >= min) ? "MEMORY OK" : "MEMORY LOW: stop"); exit (a >= min) ? 0 : 1}' "$f" || c=low; if grep -qE '^containers: 0 \([a-z ]+\), 0 \([a-z ]+\), 0 \([a-z ]+\)$' "$f"; then echo "containers: 0"; else echo "CONTAINERS RUNNING: stop"; c=low; fi; [ "$c" != low ]; }
# kl <name>: the host's kernel log and the log of systemd-oomd from the run's start ($C/00-start.txt) to now, in
# $C/<name>-host-kernel.txt (AGENTS.md, "The lab host")
kl() { local f=$C/$1-host-kernel.txt s e p=; s=$(cat "$C/00-start.txt" 2>/dev/null); e=$(date -u '+%F %T'); [ -n "$s" ] || { echo "KERNEL LOG NOT SAVED (no $C/00-start.txt): stop"; return 1; }; journalctl _TRANSPORT=kernel --utc --since "$s UTC" --until "$e UTC" --no-pager > "$f" 2>&1; grep -qE 'insufficient permissions|not seeing messages' "$f" && p=sudo; [ -n "$p" ] && sudo -n journalctl _TRANSPORT=kernel --utc --since "$s UTC" --until "$e UTC" --no-pager > "$f" 2>&1; ${p:+sudo -n} journalctl -u systemd-oomd --utc --since "$s UTC" --until "$e UTC" --no-pager >> "$f" 2>&1; if grep -qE 'Failed to parse|^sudo:|No journal files|insufficient permissions|not seeing messages' "$f"; then echo "KERNEL LOG NOT SAVED (see $f): stop"; return 1; else echo "kernel log $s to $e UTC: $(wc -l < "$f") lines in $f"; fi; }
# tarball <name>: the sha256 of the two tarballs and the files of the HCD 2.0 tarball the lab and the runbook use
tarball() { local f=$C/$1.txt l m= x; sha256sum "$DSE_TARBALL" "$CC5_TARBALL" | tee "$f"; l=$(tar -tzf "$CC5_TARBALL" | sed -E 's#^[^/]+/##'); for x in bin/cassandra bin/nodetool conf/cassandra.yaml conf/cassandra-env.sh conf/jvm17-server.options tools/bin/dsepreflight; do grep -qx "$T$x" <<< "$l" || { echo "MISSING in the HCD 2.0 tarball: $T$x" | tee -a "$f"; m=1; }; done; if [ "$L" = hcd ]; then for x in bin/hcd resources/hcd/conf/hcd.yaml; do grep -qx "$x" <<< "$l" || { echo "MISSING in the HCD 2.0 tarball: $x" | tee -a "$f"; m=1; }; done; [ "$(grep -cE '^lib/hcd-core-[0-9][^/]*\.jar$' <<< "$l")" = 1 ] || { echo "MISSING in the HCD 2.0 tarball: exactly one lib/hcd-core-<version>.jar" | tee -a "$f"; m=1; }; fi; [ -z "$m" ] && echo "layout ok: $L" | tee -a "$f"; }
# subnet: whether the lab's subnet is free on the host, or used only by the libvirt network of this prefix's lab
subnet() { local n x d o=; n=$(for x in $(virsh -c qemu:///system net-list --all --name); do virsh -c qemu:///system net-dumpxml "$x" | grep -q "ip address='$NET\.1'" && echo "$x"; done); if [ -z "$n" ]; then if ip -4 addr | grep -q " $NET\."; then echo "SUBNET $NET IN USE on the host, not by libvirt: stop"; return 1; fi; echo "subnet $NET: free"; return 0; fi; for d in $(virsh -c qemu:///system list --all --name); do [[ $d == "${LAB_PREFIX:-dselab_}"* ]] && continue; virsh -c qemu:///system domiflist "$d" | awk 'NR > 2 {print $3}' | grep -qx "$n" && o="$o $d"; done; if [ -n "$o" ]; then echo "SUBNET $NET USED BY$o: stop"; return 1; fi; echo "subnet $NET: network $n, no VM of another lab on it"; }
# views <name>: each node's product and its view of the ring
views() { local n p; for n in $(seq 1 $N); do p=$(prod $n); nt $n $p status > "$C/$1-n$n.txt" 2>&1; echo "node $n ($p): $(grep -c '^UN ' "$C/$1-n$n.txt") UN; DN: $(grep '^DN ' "$C/$1-n$n.txt" | awk '{print $2}' | paste -sd' ' -)"; done | tee "$C/$1.txt"; }
# daemon <name>: the main class of each node's JVM, for the upgraded nodes (HcdDaemon when bin/hcd started it, else
# CassandraDaemon); "none found" for a node without one
daemon() { local n c; for n in $(seq 1 $N); do c=$(on $n 'ps -o args= -C java' | grep -oE 'com\.datastax\.hcd\.server\.HcdDaemon|org\.apache\.cassandra\.service\.CassandraDaemon' | head -1); echo "node $n: main class ${c:-none found}"; done | tee "$C/$1.txt"; }
# compat <name>: each upgraded node's compatibility modes
compat() { local n p; for n in $(seq 1 $N); do p=$(prod $n); if [ "$p" = cc5 ]; then nt $n cc5 compatstatus > "$C/$1-n$n.txt" 2>&1; echo "node $n: $(grep -E '^(Internode|Storage) compatibility mode' "$C/$1-n$n.txt" | sed 's/  */ /g' | paste -sd';' -)"; else echo "node $n: $p"; fi; done | tee "$C/$1.txt"; }
# oom <name>: the kernel OOM kills on each node since its boot (with the kernel's lines when there are some)
oom() { local n c; for n in $(seq 1 $N); do c=$(on $n 'grep "^oom_kill " /proc/vmstat | cut -d" " -f2'); echo "node $n: kernel OOM kills ${c:-? (ssh failed)}"; [ "${c:-0}" = 0 ] || on $n 'sudo dmesg -T | grep -i "killed process"'; done | tee "$C/$1.txt"; }
# cr <name> [args]: a report of the default canary: the recap, its totals and its result, and the report's path; it
# fails when the playbook failed or wrote no new report
cr() { local m r f=$C/$1.txt; shift; [ -e "$f" ] && { echo "$f exists already: stop"; return 1; }; m=$(mktemp); ansible-playbook $I playbooks/canary-report.yml -e capture_tag=$G "$@" > "$f" 2>&1; r=$(find ../captures/$G -maxdepth 1 -name 'canary-report-2*.txt' -newer "$m" 2>/dev/null | sort | tail -1); rm -f "$m"; if [ -n "$r" ]; then echo "canary: $(pr "$f" | cut -d' ' -f2-) $(grep -hE '^ *(totals|RESULT)' "$r" | paste -sd' ' -) (report $r)"; else echo "canary: $(pr "$f" | cut -d' ' -f2-) NO NEW REPORT"; fi; [ -n "$r" ] && ! grep -Eq '(failed|unreachable)=[1-9]' "$f"; }
# lab: the lab checkout is at the commit the branch pins
lab() { [ -n "$PIN" ] && [ "$(git -C "$R/docs/dse-to-cc5/lab" rev-parse HEAD 2>/dev/null)" = "$PIN" ] && echo "lab ${PIN:0:7}" || echo "LAB NOT AT ${PIN:+${PIN:0:7}}${PIN:-a pinned commit}: stop"; }

lab | grep -q '^lab ' || { lab; echo "the lab checkout is not at the commit the branch pins: stop"; return 1; }
# every output of the run, outside git
C=$HOME/lab-demo/$G
mkdir -p "$C" || { echo "cannot create $C: stop"; return 1; }
if [ -z "$4" ]; then
  {
    [ -n "${LAB_PREFIX:-}" ] && echo "export LAB_PREFIX=$(printf %q "$LAB_PREFIX")" || echo "unset LAB_PREFIX"
    [ -n "${LAB_SUBNET:-}" ] && echo "export LAB_SUBNET=$(printf %q "$LAB_SUBNET")" || echo "unset LAB_SUBNET"
    echo "cd $(printf %q "$A") && source $(printf %q "$R/.bob/skills/lab-dse-hcd-upgrade/lab-env.sh") $TOPO" \
      "$(printf %q "$DSE_TARBALL") $(printf %q "$CC5_TARBALL") $G"
  } > "$HOME/lab-demo/current"
fi
LAB_ENV=$G
echo "settings: DSE $DSE_VERSION, HCD 2.0 $(basename "$CC5_TARBALL") ($L layout), topology $TOPO ($N nodes), VMs ${LAB_MEM} MB + tools ${TOOLS_MEM} MB, internode TLS none, compression dc, canary LWT keys 50, VM prefix ${LAB_PREFIX:-dselab_}, subnet $NET, run $G, outputs in $C; $(lab)"
