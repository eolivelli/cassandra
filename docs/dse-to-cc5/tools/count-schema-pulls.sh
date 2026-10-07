#!/usr/bin/env bash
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
# Counts, per hour, the schema pull requests a DSE 6 node logged at DEBUG in debug.log (and its rotated
# debug.log.<n>.zip files), per peer and reason, then the immediate, dropped, scheduled, sent, cancelled and failed
# pulls: the counts of collect/REVIEW-ROUND3.md, A46 §3, step 2. With two arguments, a start and an end time in DSE's
# log format ("YYYY-MM-DD HH:MM:SS", UTC), it counts only the lines logged between them (start included, end
# excluded). Run as root on a DSE node, for example from the lab host:
#   ssh <node> 'sudo bash -s' < count-schema-pulls.sh
#   ssh <node> "sudo bash -s -- '2026-10-07 10:00:00' '2026-10-07 11:00:00'" < count-schema-pulls.sh
L=/var/log/cassandra; T=$(mktemp); trap 'rm -f $T $T.w' EXIT
python3 -c 'import sys,zipfile; [sys.stdout.write(zipfile.ZipFile(f).read(n).decode("utf-8","replace")) for f in sys.argv[1:] for n in zipfile.ZipFile(f).namelist()]' $(ls $L/debug.log.*.zip 2>/dev/null) > $T && cat $L/debug.log >> $T
if [ $# -eq 2 ]; then
  echo "== window: from $1 to $2"
  awk -v s="$1" -v e="$2" 'match($0, /[0-9][0-9][0-9][0-9]-[0-9][0-9]-[0-9][0-9] [0-9][0-9]:[0-9][0-9]:[0-9][0-9]/) { t = substr($0, RSTART, RLENGTH); if (t >= s && t < e) print }' $T > $T.w && mv $T.w $T
fi
grep 'has been requested due to' $T | sed -E 's/^[A-Z]+ +\[[^]]*\] ([0-9-]+ [0-9]{2}):.* pull from (\S+) has been requested due to (gossip schema version change|endpoint joined|endpoint alive).*/\1h \2 \3/' | sort | uniq -c
for t in 'Immediately submitting migration task for' 'Not pulling schema from' 'Scheduling schema pull request from' 'Pulling schema from endpoint' 'Cancelling pull request to' "Can't send schema pull request"; do echo "== $t"; grep -F "$t" $T | sed -E 's/^[A-Z]+ +\[[^]]*\] ([0-9-]+ [0-9]{2}):.*/\1h/' | sort | uniq -c; done
