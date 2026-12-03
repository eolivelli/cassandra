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

"""The run data of the skill lab-dse-hcd-upgrade: what a run did, machine readable.

Python 3.10 or later, standard library only. The helpers of lab-env.sh call it; the collector runs only `rundata`
(step 10). The report of the skill lab-demo-report (its report.py) imports it, for its parsers, outputs_records,
summarize and the helpers summarize uses (usable_records, records_by_step, split_attempts), parse_canary_times, and
the writers of from-outputs (write_records_file, write_summary_file).

Files, in the run's output directory $C:

  run.jsonl      JSON Lines: one JSON object per line, appended while the run goes (from step 3 on)
  summary.json   built from run.jsonl at the end (step 10), pretty-printed
  run-data.log   only when a recording failed: one line per failure (the blocks never fail because of it)

Subcommands:

  record --dir C --run G [--step N] [--captures D] <kind> [--time ISO] [options]
      appends the record(s) of one helper to C/run.jsonl. It reads the files the helper wrote, with the same parsers
      as from-outputs. Once its arguments are read it never fails: an error is written to C/run-data.log, and the
      exit status is 0 (an argument error exits 2, which rec in lab-env.sh writes to C/run-data.log). Writes nothing
      while C/00-start.txt does not exist (step 3 needs an empty C).
  finish --dir C --run G [--step N] [--captures D]
      appends the run-end record (once; again when the last one had no end and 99-end.txt now exists), writes
      C/summary.json, then validates both (as validate). A summary that cannot be written prints a line ending in
      "stop".
  summary <run.jsonl> [--captures D]
      writes the summary beside it (run.jsonl gives summary.json, run-from-outputs.jsonl gives
      summary-from-outputs.json); D, the lab's captures directory, when the run-start record does not name it.
  validate <run dir or run.jsonl>
      checks the records and the summary against the schema below (the common fields, each kind's fields and their
      types, the nodes keys, the steps 3 to 10, every started block's end, a summary not older than the records, an
      empty run-data.log); prints "run data: ok (<n> records)", or each problem on a line and then "run data: <n>
      problem(s): stop" (exit status 1).
  from-outputs <run dir C> <captures dir> [--out DIR]
      rebuilds the run data of a run from the text files it left: the NN-*.txt files and the *-block.* files of C (kept
      *.failed-<n>.* files included), and the lab's captures (<captures dir>/<tag>, <tag>-preflight). Its records carry
      "source": "outputs" and the time of the file they come from (its modification time, UTC: a copy of the run that
      did not keep the times loses them; the summary then says so and gives no durations). It cannot rebuild what only
      the live recording sees: the step, vpn, subnet and rerun records, net outside the long blocks' output, the start
      time of the plays, the VM prefix and the lab commit; so step 10 shows "not run". A long block without an exit
      status is "died" when the run went on without it, else "unfinished". It writes DIR/run.jsonl and DIR/summary.json
      (DIR is C by default) when no live recording can write there (in C, only once 99-end.txt exists) and DIR/run.jsonl
      is new or was written by from-outputs; else DIR/run-from-outputs.jsonl and DIR/summary-from-outputs.json, and a
      live run.jsonl is left as it is.

Schema of run.jsonl ("lab-demo-run/1")
--------------------------------------

Every record (one JSON object per line) has:

  schema  str   "lab-demo-run/1"
  time    str   UTC, ISO 8601 with Z (2026-10-26T09:12:03Z): when it was recorded (from-outputs: the file's time)
  run     str   the run's tag G (demo-<release digits>-<topology>-<UTC time>)
  step    int or null   the skill's step (from the helper's <name>, NN-…, else the last `step`), null when unknown
  kind    str   one of the kinds below
  source  str   "live" (recorded by the helpers) or "outputs" (from-outputs)

Nodes are keyed by their number as a string ("1", "2", …). File paths are relative: `file` to $C, `report`, `dir` and
the gate files to the lab's captures directory. "?" marks a value that can be null. The kinds and their fields:

  step         (none)                     the step begins (`step <n>`, the first command of its first block)
  run-start    run_dir? (absolute path of $C) release? topology? nodes(int)? vm_prefix? subnet? lab_commit?
               layout? vm_size? ("small" or "large"; a field the records of earlier runs do not have: the summary's
               settings then give it from the topology and vm_mb) vm_mb(int)?
               tools_mb(int)? internode_tls? ("none" or "all"; also absent from earlier records)
               captures? (absolute path of the lab's captures directory)
               start? (00-start.txt, ISO) file tarballs {dse: {name, sha256}, hcd: {name, sha256}} (base names only)
               missing [str] ok(bool)
  run-end      start? end? (99-end.txt, ISO) duration_s(int)?
  block        name event ("started", "finished", "died"; from-outputs also "unfinished": no exit status)
               attempt(int, 1 + the earlier starts kept as .failed-<n>) exit(int)? rerun(bool, attempt > 1)
  mem          name file available_mb(int) total_mb(int) minimum_mb(int) (the file's MEMORY line, else the minimum
               given) memory_ok(bool) containers {docker(int), docker_by(str), podman(int), podman_by(str),
               conmon(int)?}? (null: no containers line)
               containers_first_look {…}? (the first of two looks) containers_ok(bool) ok(bool)
  net          nodes {"<n>": "<answer>"} tools? ok(bool)   (answer: "200", "000", another code, "no curl", …)
  vpn          interfaces [str] connections [str] processes [str] ok(bool)
  subnet       subnet? state ("free", "lab network", "in use", "used by") network? used_by [str] ok(bool)
  check-host   name file exit(int)? fail_lines(int) fails [str] ok(bool)
  views        name file nodes {"<n>": {product, un(int), dn [str]}} ok(bool)
  daemon       name file nodes {"<n>": main class or null} ok(bool)
  compat       name file nodes {"<n>": {product, storage?, internode? (only from the output of builds that printed
               the line "Internode compatibility mode")}} ok(bool: every node cc5 with its mode)
  oom          name file nodes {"<n>": kills(int) or null (ssh failed)} ok(bool)
  play         name file playbook? started? hosts {"<host>": {ok, changed, unreachable, failed, skipped, rescued,
               ignored (int)}} (the last recap line of each host) host_lines(int, all of them) failed_hosts [str]
               finished(bool, a recap) ok(bool)
  cr           the fields of play, and report? plus the canary fields (below); ok: cr did not stop and the result is
               GREEN, or RED only for coordinators that were unavailable (the planned restarts)
  canary-final name report? ok(bool: as cr's, and no failure, wrong_reads or cas_wrong in the totals; stricter
               than step 9, which only asks to report a failure count above 0) plus the canary fields
               canary fields: canary_run? state? since? (the mark counted from, null: the start)
               totals {writes, reads, …: int} coordinators {"<n>": {host, product, release, up(bool), <counter>:
               int}} result? ("GREEN", "RED") problems [str] marks [str] notes [str]
  counts       name file tables [{table, rows(int), consistency?, through?}]
  preflight    name dir nodes {"<n>": {hostname, address?, data_center?, rack?, result?, exit(int)?, blocking(int),
               warnings(int), notes(int), codes {severity: [code]}, dse_version?, release_version?, schema_version?,
               file}} aggregate {result?, exit(int)?, reports_read(int)?, findings [code], warnings_by_code {code:
               [address]}, file}? ok(bool)
  gates        name phase ("upgrade", "drop") gates [{gate, file, result?, problems [str], totals {…}}]
               upgraded [str]? ok(bool)
  statics      name checks [{phase, file, mix?, result? (its STATICS RESULT line, null: none), verdicts
               {"<partition>/<shape>": verdict}}] ok(bool: every check has its STATICS RESULT line and no
               WRONG_RESULT or ERROR verdict; a DIGEST_MISMATCH is reported, not judged)   (upgrade-cluster.yml with
               lab_static_digest_check=true: the static column digest checks, plan item 7.2.30)
  repair       name file nodes {"<n>": {dc?, commands(int)?, seconds [num]}}
  kernel-log   name file lines(int) oom_lines(int) saved(bool)   (kl: saved after a failure or a stall)
  rerun        (none)                     `rerun`: the block's earlier outputs are kept
  kept         file kept_as               a file kept as <name>.failed-<n>.<ext>

Schema of summary.json ("lab-demo-summary/1")
---------------------------------------------

  schema, generated (ISO), run, source ("live", "outputs" or "mixed")
  status        "red" when a step is red; "green" when steps 3 to 9 are green and no file of the lab is missing;
                "incomplete" otherwise, and always when the times are lost (below) and the run had reruns, kernel
                logs or died blocks, whose attempts the file names cannot order
  settings      the fields of the last run-start record (without run_dir, file and ok), or {}; with vm_size, from
                the topology and vm_mb (null when none matches), when that record has none
  start?, end?, duration_s?
  steps         {"3".."10": {status ("green", "red", "incomplete", "not run"), start?, end?, duration_s?,
                attempts [{status, start, end, records(int), problems [str]}]}}: the step's records in the order of
                their times; a new attempt begins at `rerun`, at a `step` record that follows other records, after a
                died block or a kernel log (a kernel log saved right after a died block stays in its attempt), and
                when a check of the step is recorded again (a b check such as 04b counts as its check 04); an
                attempt is red when a record in it is not ok, a block died or a kernel log was saved (and the step's
                last attempt when its counts differ from the first counts), incomplete when a long block started in
                it has no end or a finished playbook's data from the captures is missing (preflight, gates, the final
                canary report); the step's status is that of its last attempt. Only the records validate accepts
                are used (the others are counted in problems)
  checkpoints   {"<step>": {state, nodes {"<n>": {state ("dse", "cc5/DSE_6_8", "cc5/DSE_6_9", "cc5/DSE_5_1",
                "cc5/UPGRADING", "cc5/HCD_1", …: cc5/<the storage mode>; with an internode mode, from builds that
                printed it, cc5/<the internode mode>: "cc5/DSE_6", "cc5/DSE_5_1", "cc5/NONE"), product?, un?, dn?,
                main_class?, internode?, storage?, oom_kills?}}}} for each step with views or compat records
  counts        {"steps": {"<step>": [{table, rows, consistency?, through?}]}, unchanged (bool or null)}
  preflight     {nodes, aggregate, ok} of the last preflight record, or null
  canary        {final {…canary fields}?, reports [{step, name, report?, result?, since?, totals, problems, marks}]}
  gates         {"upgrade": [...]?, "drop": [...]?, upgraded [str]?}
  reruns        [{step, reruns(int), kept [{file, kept_as}]}]
  files         {run_dir (the run-start's run_dir, else the directory of run.jsonl), captures_dir?,
                run [paths relative to run_dir], captures {canary_events?, canary_status?,
                canary_reports [...], gates [...], preflight_json [...], aggregate_json?, aggregate_txt?, repair_dir?}
                (relative to captures_dir), missing [str]}
  problems      [str]: the problems of the last attempts, changed counts, missing files, records whose times are not
                the run's (most of them outside its start and end, or all the same: a copy that did not keep the
                files' times; the steps then have no start, end or duration, and attempts and gates follow the file
                names; not told apart: a copy of a run without 99-end.txt whose times all differ, or one made within
                minutes of the run)
"""

import argparse
import datetime
import fcntl
import glob
import json
import os
import re
import sys
import traceback

SCHEMA = "lab-demo-run/1"
SUMMARY_SCHEMA = "lab-demo-summary/1"
RUN_TAG = re.compile(r"^demo-[0-9]+-(one|two)-dc-[0-9]{8}T[0-9]{6}Z$")
ISO = re.compile(r"^\d{4}-\d\d-\d\dT\d\d:\d\d:\d\dZ$")

# The playbook of each play output, by the name the skill gives it (without its NN- prefix)
PLAYBOOKS = {
    "e2e": "e2e.sh", "dataset": "dataset.yml", "verify": "verify.yml", "preflight": "dse-preflight.yml",
    "prepare": "m1-prepare.yml", "repair": "dse-repair.yml", "canary-start": "canary-start.yml",
    "upgrade": "upgrade-cluster.yml", "upgrade-rerun": "upgrade-cluster.yml", "drop": "drop-compat.yml",
    "drop-rerun": "drop-compat.yml", "canary-stop": "canary-stop.yml", "canary-mark": "canary-report.yml",
    "canary": "canary-report.yml", "canary-rerun": "canary-report.yml",
    # DSE 5.1 (steps 6 and 7)
    "prepare51": "dse51-prepare.yml", "m2": "m2-checks.yml", "m3": "m3-checks.yml", "refusals": "dse51-refusals.yml",
    "rollback": "rollback-node-dse51.yml",
    # DSE 5.1 with internode TLS all (steps 5 to 9)
    "tls": "internode-tls-check.yml",
}


# ---------------------------------------------------------------------------------------------------------------------
# small helpers

def now():
    return datetime.datetime.now(datetime.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def iso_of_mtime(path):
    t = os.stat(path).st_mtime
    return datetime.datetime.fromtimestamp(t, datetime.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def iso_of_utc_line(text):
    """'2026-10-23 13:51:19' (UTC, as 00-start.txt and 99-end.txt hold it) -> '2026-10-23T13:51:19Z'"""
    m = re.search(r"(\d{4}-\d\d-\d\d) (\d\d:\d\d:\d\d)", text or "")
    return f"{m.group(1)}T{m.group(2)}Z" if m else None


def seconds_between(a, b):
    if not a or not b:
        return None
    fa = datetime.datetime.strptime(a, "%Y-%m-%dT%H:%M:%SZ")
    fb = datetime.datetime.strptime(b, "%Y-%m-%dT%H:%M:%SZ")
    return int((fb - fa).total_seconds())


def read(path):
    with open(path, encoding="utf-8", errors="replace") as f:
        return f.read()


def read_or_none(path):
    try:
        return read(path)
    except OSError:
        return None


def step_of_name(name):
    m = re.match(r"^(\d\d)", name or "")
    return int(m.group(1)) if m else None


def node_key(host):
    """dse-node-3.lab -> '3'"""
    m = re.search(r"dse-node-(\d+)", host or "")
    return m.group(1) if m else None


def duration_seconds(text):
    """'0:00:02.781147' -> 2.781147"""
    m = re.match(r"^(\d+):(\d\d):(\d\d(?:\.\d+)?)$", text.strip())
    if not m:
        return None
    return round(int(m.group(1)) * 3600 + int(m.group(2)) * 60 + float(m.group(3)), 6)


def kv_ints(text):
    """'writes=1, reads=2' -> {'writes': 1, 'reads': 2}"""
    return {k: int(v) for k, v in re.findall(r"([a-z_]+)=(-?\d+)", text)}


def rel(path, base):
    if not path:
        return None
    try:
        return os.path.relpath(path, base)
    except ValueError:
        return path


# ---------------------------------------------------------------------------------------------------------------------
# parsers: text (the content of a file a helper wrote, or the lines it printed) -> the fields of a record.
# The live recording and from-outputs both use them, so one code path parses each file.

def parse_tarballs(text):
    sums = re.findall(r"^([0-9a-f]{64})\s+(\S.*)$", text, re.M)
    tarballs = {}
    for key, (sha, path) in zip(("dse", "hcd"), sums):
        tarballs[key] = {"name": os.path.basename(path.strip()), "sha256": sha}
    layout = re.search(r"^layout ok: (\S+)$", text, re.M)
    missing = re.findall(r"^MISSING in the HCD 2\.0 tarball: (.*)$", text, re.M)
    return {"tarballs": tarballs, "layout": layout.group(1) if layout else None, "missing": missing,
            "ok": bool(layout) and not missing and len(tarballs) == 2}


# (the conmon count came later: an older file has the first two counts only)
CONTAINERS = re.compile(r"^(?:first look, \S+ UTC: )?containers: (\d+) \(([a-z ]+)\), (\d+) \(([a-z ]+)\)"
                        r"(?:, (\d+) \(([a-z ]+)\))?$", re.M)


# the verdict mem writes at the end of the file (earlier runs' files do not have it)
MEM_VERDICT = re.compile(r"^MEMORY (?:OK|LOW): -?\d+ MB available, at least (\d+) MB needed", re.M)


def parse_host_free(text, minimum):
    v = MEM_VERDICT.search(text)
    if v:
        minimum = int(v.group(1))
    mem = re.search(r"^Mem:\s+(.*)$", text, re.M)
    cols = mem.group(1).split() if mem else []
    total = int(cols[0]) if len(cols) > 0 else None
    available = int(cols[5]) if len(cols) > 5 else None
    looks = []
    for m in CONTAINERS.finditer(text):
        looks.append({"docker": int(m.group(1)), "docker_by": m.group(2), "podman": int(m.group(3)),
                      "podman_by": m.group(4), "conmon": int(m.group(5)) if m.group(5) else None})
    final = looks[-1] if looks else None
    first = looks[0] if len(looks) > 1 else None
    memory_ok = available is not None and available >= minimum
    containers_ok = final is not None and final["docker"] == 0 and final["podman"] == 0 and not final["conmon"]
    return {"available_mb": available, "total_mb": total, "minimum_mb": minimum, "memory_ok": memory_ok,
            "containers": final, "containers_first_look": first, "containers_ok": containers_ok,
            "ok": memory_ok and containers_ok}


def minimum_of_mem_name(name):
    """The minimum the skill gave each mem before its files said it (parse_host_free reads it there when they do):
    16384 for step 4 and before the VMs (05a), whatever the topology, 2048 for the others"""
    return 16384 if name.startswith("04") or name == "05a" else 2048


# the VM sizes of lab-env.sh: (topology, size) -> node VM MB, tools VM MB; the host memory check of steps 4 and 5
# (HOST_MIN_MB) is the memory of the VMs plus 2048 MB
VM_SIZES = {("one-dc", "small"): (2048, 1024), ("one-dc", "large"): (4096, 2048), ("two-dc", "small"): (2048, 1024)}
NODES_OF = {"one-dc": 3, "two-dc": 6}


def host_min_mb(topology, size):
    vm, tools = VM_SIZES[(topology, size)]
    return NODES_OF[topology] * vm + tools + 2048


NET_ANSWER = r"(\d{3}|no curl|no output|ssh failed)"


def parse_net(text):
    nodes = {n: a for n, a in re.findall(r"^node (\d+): " + NET_ANSWER + r"$", text, re.M)}
    tools = re.search(r"^tools: " + NET_ANSWER + r"$", text, re.M)
    down = re.search(r"^NETWORK DOWN", text, re.M)
    ok = bool(nodes) and all(a == "200" for a in nodes.values()) and bool(tools) and tools.group(1) == "200" \
        and not down
    return {"nodes": nodes, "tools": tools.group(1) if tools else None, "ok": ok}


def parse_vpn(text):
    if re.search(r"^vpn: none found$", text, re.M):
        return {"interfaces": [], "connections": [], "processes": [], "ok": True}
    line = re.search(r"^vpn:(.*)$", text, re.M)
    body = line.group(1) if line else ""
    out = {"interfaces": [], "connections": [], "processes": []}
    for part in body.split(";"):
        part = part.strip()
        if part.startswith("interfaces "):
            out["interfaces"] = part[len("interfaces "):].split()
        elif part.startswith("NetworkManager connections "):
            out["connections"] = [c.strip() for c in part[len("NetworkManager connections "):].split(", ") if c]
        elif part.startswith("processes "):
            out["processes"] = part[len("processes "):].split()
    out["ok"] = False
    return out


def parse_subnet(text):
    m = re.search(r"^subnet (\S+): free$", text, re.M)
    if m:
        return {"subnet": m.group(1), "state": "free", "network": None, "used_by": [], "ok": True}
    m = re.search(r"^subnet (\S+): network (\S+), no VM of another lab on it$", text, re.M)
    if m:
        return {"subnet": m.group(1), "state": "lab network", "network": m.group(2), "used_by": [], "ok": True}
    m = re.search(r"^SUBNET (\S+) IN USE on the host", text, re.M)
    if m:
        return {"subnet": m.group(1), "state": "in use", "network": None, "used_by": [], "ok": False}
    m = re.search(r"^SUBNET (\S+) USED BY (.*): stop$", text, re.M)
    if m:
        return {"subnet": m.group(1), "state": "used by", "network": None, "used_by": m.group(2).split(), "ok": False}
    return {"subnet": None, "state": "unknown", "network": None, "used_by": [], "ok": False}


def parse_check_host(text, exit_status):
    fails = re.findall(r"^FAIL\s*(.*)$", text, re.M)
    return {"exit": exit_status, "fail_lines": len(fails), "fails": fails,
            "ok": not fails and exit_status in (0, None)}


def parse_views(text):
    nodes = {}
    for n, prod, un, dn in re.findall(r"^node (\d+) \(([a-z0-9]+)\): (\d+) UN; DN: ?(.*)$", text, re.M):
        nodes[n] = {"product": prod, "un": int(un), "dn": dn.split()}
    ok = bool(nodes) and all(v["un"] == len(nodes) and not v["dn"] for v in nodes.values())
    return {"nodes": nodes, "ok": ok}


def parse_daemon(text):
    nodes = {}
    for n, c in re.findall(r"^node (\d+): main class (.*)$", text, re.M):
        nodes[n] = None if c.strip() == "none found" else c.strip()
    return {"nodes": nodes, "ok": bool(nodes) and all(nodes.values())}


def parse_compat(text):
    """ok: every node runs cc5 with its mode (compat runs only where every node should be upgraded). The Storage line
    gives the mode; the Internode line, printed by earlier builds only, is kept when there is one"""
    nodes = {}
    for n, body in re.findall(r"^node (\d+): (.*)$", text, re.M):
        modes = dict(re.findall(r"(Internode|Storage) compatibility mode\s*:\s*([A-Za-z0-9_]+)", body))
        if modes:
            nodes[n] = {"product": "cc5", "storage": modes.get("Storage")}
            if "Internode" in modes:
                nodes[n]["internode"] = modes["Internode"]
        else:
            nodes[n] = {"product": body.strip(), "storage": None}
    return {"nodes": nodes, "ok": bool(nodes) and all(node_mode(v) for v in nodes.values())}


def node_mode(n):
    """The mode a cc5 node runs: its internode mode when its build printed one (earlier builds), else its storage
    mode"""
    return n.get("internode") or n.get("storage")


def parse_oom(text):
    nodes = {}
    for n, c in re.findall(r"^node (\d+): kernel OOM kills (\S+)", text, re.M):
        nodes[n] = int(c) if c.isdigit() else None
    return {"nodes": nodes, "ok": bool(nodes) and all(v == 0 for v in nodes.values())}


RECAP = re.compile(r"^([A-Za-z0-9.-]+) +: ok=(\d+) +changed=(\d+) +unreachable=(\d+) +failed=(\d+)"
                   r"(?: +skipped=(\d+))?(?: +rescued=(\d+))?(?: +ignored=(\d+))?", re.M)


def parse_recap(text):
    """As pr does: every host line of every recap in the file; ok when there is one and none failed or unreachable.
    hosts keeps the last recap line of each host (e2e.sh runs several playbooks), host_lines counts them all"""
    hosts, lines, bad = {}, 0, []
    for m in RECAP.finditer(text):
        lines += 1
        vals = [int(x) if x is not None else 0 for x in m.groups()[1:]]
        h = dict(zip(("ok", "changed", "unreachable", "failed", "skipped", "rescued", "ignored"), vals))
        hosts[m.group(1)] = h
        if h["failed"] or h["unreachable"]:
            if m.group(1) not in bad:
                bad.append(m.group(1))
    return {"hosts": hosts, "host_lines": lines, "failed_hosts": bad, "finished": lines > 0,
            "ok": lines > 0 and not bad}


COUNT = re.compile(r'"lab\.([a-z_]*): ([0-9]*) rows([^"]*)"')


def parse_counts(text, consistency):
    tables = []
    for t, n, rest in COUNT.findall(text):
        m = re.search(r"\((\w+) through ([^)]+)\)", rest)
        tables.append({"table": "lab." + t, "rows": int(n) if n else 0,
                       "consistency": m.group(1) if m else consistency, "through": m.group(2) if m else None})
    return {"tables": tables}


def canary_lines_of_play(text):
    """The report lines a canary playbook printed (its "msg": [ … ] list), or ''"""
    m = re.search(r'"msg": \[\n(.*?)\n\s*\]', text, re.S)
    if not m:
        return ""
    out = []
    for line in m.group(1).split("\n"):
        s = re.match(r'^\s*"(.*)",?\s*$', line)
        if s:
            try:
                out.append(json.loads('"' + s.group(1) + '"'))
            except ValueError:
                out.append(s.group(1))
    return "\n".join(out)


def parse_canary_report(text):
    text = text or ""
    head = re.search(r"^canary run (\S+), state (\S+), .*counted since (?:the start|mark (\S+))", text, re.M)
    totals = re.search(r"^\s*totals: (.*)$", text, re.M)
    coords = {}
    for host, prod, release, up, rest in re.findall(
            r"^\s+(dse-node-\S+)\s+(\S+)\s+(\S+)\s+up=(True|False)\s+schema \S+\s+(.*)$", text, re.M):
        c = {"host": host, "product": prod, "release": release, "up": up == "True"}
        c.update(kv_ints(rest))
        coords[node_key(host) or host] = c
    result = re.search(r"^RESULT: ([A-Z]+)(?:: (.*))?$", text, re.M)
    problems = [p.strip() for p in result.group(2).split(";")] if result and result.group(2) else []
    return {"canary_run": head.group(1) if head else None, "state": head.group(2) if head else None,
            "since": head.group(3) if head else None, "totals": kv_ints(totals.group(1)) if totals else {},
            "coordinators": coords, "result": result.group(1) if result else None, "problems": problems,
            "marks": re.findall(r"^marked (\S+) at ", text, re.M), "notes": re.findall(r"^NOTE: (.*)$", text, re.M)}


def parse_preflight(capdir, tag_dir):
    """The lab's preflight reports (preflight-<host>.json and .txt) and their aggregate, in <captures>/<tag_dir>"""
    d = os.path.join(capdir, tag_dir)
    nodes = {}
    for jf in sorted(glob.glob(os.path.join(d, "preflight-*.json"))):
        try:
            j = json.loads(read(jf))
        except (OSError, ValueError):
            continue
        host = j.get("hostname") or os.path.basename(jf)[len("preflight-"):-len(".json")]
        n = node_key(host) or host
        node = j.get("node") or {}
        codes = {}
        for f in j.get("findings") or []:
            codes.setdefault(f.get("severity", "?"), []).append(f.get("code"))
        txt = read_or_none(jf[:-len(".json")] + ".txt") or ""
        ex = re.search(r"^exit=(\d+)$", txt, re.M)
        nodes[n] = {"hostname": host, "address": node.get("broadcast_address"),
                    "data_center": node.get("data_center"), "rack": node.get("rack"), "result": j.get("result"),
                    "exit": int(ex.group(1)) if ex else None, "blocking": len(codes.get("BLOCKING", [])),
                    "warnings": len(codes.get("WARNING", [])), "notes": len(codes.get("INFO", [])),
                    "codes": codes, "dse_version": node.get("dse_version"),
                    "release_version": node.get("release_version"), "schema_version": node.get("schema_version"),
                    "file": rel(jf, capdir)}
    aggregate = None
    af = os.path.join(d, "aggregate.json")
    if os.path.exists(af):
        try:
            a = json.loads(read(af))
        except ValueError:
            a = {}
        txt = read_or_none(os.path.join(d, "aggregate.txt")) or ""
        ex = re.search(r"^exit=(\d+)$", txt, re.M)
        aggregate = {"result": a.get("result"), "exit": int(ex.group(1)) if ex else None,
                     "reports_read": a.get("reports_read"),
                     "findings": [f.get("code") for f in a.get("findings") or []],
                     "warnings_by_code": a.get("warnings_by_code") or {}, "file": rel(af, capdir)}
    ok = bool(nodes) and all(v["result"] == "READY" and v["exit"] == 0 for v in nodes.values()) \
        and aggregate is not None and aggregate["result"] == "READY" and aggregate["exit"] == 0
    return {"dir": tag_dir, "nodes": nodes, "aggregate": aggregate, "ok": ok}


def gate_files(capdir, tag, phase):
    d = os.path.join(capdir, tag)
    if phase == "upgrade":
        first = [os.path.join(d, "canary-preflight.txt")]
        rest = [f for f in glob.glob(os.path.join(d, "canary-after-*.txt")) if "/canary-after-none-" not in f]
        last = []
    else:
        first = [os.path.join(d, "canary-dc-preflight.txt")]
        rest = glob.glob(os.path.join(d, "canary-after-none-*.txt"))
        last = [os.path.join(d, "canary-final.txt")]
    rest.sort(key=lambda f: (os.stat(f).st_mtime, f))
    return [f for f in first + rest + last if os.path.exists(f)]


def parse_gates(capdir, tag, phase):
    gates = []
    for f in gate_files(capdir, tag, phase):
        r = parse_canary_report(read(f))
        g = os.path.basename(f)[len("canary-"):-len(".txt")]
        gates.append({"gate": g, "file": rel(f, capdir), "result": r["result"], "problems": r["problems"],
                      "totals": r["totals"]})
    return {"phase": phase, "gates": gates, "ok": bool(gates) and all(g["result"] == "GREEN" for g in gates)}


def parse_statics(capdir, tag):
    """The static column digest checks of an upgrade (static-digest-<phase>.txt, by time), or None when it ran none"""
    d = os.path.join(capdir, tag)
    files = [f for f in glob.glob(os.path.join(d, "static-digest-*.txt"))
             if not os.path.basename(f).startswith("static-digest-counters-")]
    if not files:
        return None
    files.sort(key=lambda f: (os.stat(f).st_mtime, f))
    checks = []
    for f in files:
        text = read(f)
        res = re.search(r"^STATICS RESULT: (\S+) \(([^)]*)\): (.*)$", text, re.M)
        verdicts = {m[0]: m[1] for m in re.findall(r"^VERDICT \S+ (\S+) \([^)]*\): ([A-Z_]+);", text, re.M)}
        checks.append({"phase": os.path.basename(f)[len("static-digest-"):-len(".txt")], "file": rel(f, capdir),
                       "mix": res.group(2) if res else None, "result": res.group(3) if res else None,
                       "verdicts": verdicts})
    ok = all(c["result"] is not None and not {"WRONG_RESULT", "ERROR"} & set(c["verdicts"].values()) for c in checks)
    return {"checks": checks, "ok": ok}


def parse_canary_times(text):
    """The times in a canary report, which the records do not keep (the report of the skill lab-demo-report charts
    them): the canary's start, its last status, the time of the mark counted since (null: the start), and each mark
    the report made, with the canary's counters then (counted from its start)"""
    text = text or ""
    head = re.search(r"^canary run (\S+), state \S+, started (\S+), last status (\S+)"
                     r"(?:.*counted since mark \S+ \((\S+)\))?", text, re.M)
    marks = [{"label": m[0], "time": m[1], "run": m[2], "writes": int(m[3]), "reads": int(m[4])}
             for m in re.findall(r"^marked (\S+) at (\S+) \(run (\S+), writes (\d+), reads (\d+)\)", text, re.M)]
    return {"canary_run": head.group(1) if head else None, "started": head.group(2) if head else None,
            "last_status": head.group(3) if head else None, "since_time": head.group(4) if head else None,
            "marks": marks}


def parse_upgraded(text):
    m = re.search(r'"Upgraded (\d+) node\(s\): \[([^\]]*)\]', text)
    return [h.strip(" '") for h in m.group(2).split(",") if h.strip(" '")] if m else None


def parse_repair(text):
    nodes = {}
    for host, dc, times in re.findall(r'"(dse-node-\d+)\.lab \((dc\d+)\): \[([^\]]*)\] \(repair, system_distributed\)"',
                                      text):
        secs = [duration_seconds(t.strip(" '")) for t in times.split(",")]
        nodes[node_key(host)] = {"dc": dc, "commands": None, "seconds": [s for s in secs if s is not None]}
    drop = r'"(dse-node-\d+)\.lab \((dc\d+)\): (\d+) repair command\(s\) [^"]*?completed in ([0-9:.]+), ' \
        r'system_distributed in ([0-9:.]+)'
    for host, dc, n, a, b in re.findall(drop, text):
        nodes[node_key(host)] = {"dc": dc, "commands": int(n),
                                 "seconds": [s for s in (duration_seconds(a), duration_seconds(b)) if s is not None]}
    return {"nodes": nodes}


def parse_kernel_log(text, saved):
    lines = text.count("\n")
    oom = len(re.findall(r"Out of memory|oom-kill|Killed process|oomd", text))
    if saved is None:
        saved = not re.search(r"Failed to parse|^sudo:|No journal files|insufficient permissions|not seeing messages",
                              text, re.M)
    return {"lines": lines, "oom_lines": oom, "saved": saved}


# ---------------------------------------------------------------------------------------------------------------------
# builders: from a helper's arguments and files to the records' kind-specific fields (the same for live and outputs)

def args_of(text):
    """The few -e key=value pairs of a play's arguments the run data uses (nothing else is kept)"""
    keep = ("capture_tag", "lab_count_consistency", "lab_canary_since", "canary_since", "canary_mark")
    return {k: v for k, v in re.findall(r"(?:^|\s)([a-z_]+)=(\S+)", text or "") if k in keep}


def playbook_of_name(name):
    return PLAYBOOKS.get(re.sub(r"^\d\d[a-z]?-", "", name))


def play_records(ctx, name, path, playbook, started, args, kept=False):
    """The play record of a playbook output, then the records derived from what that playbook writes"""
    text = read(path)
    recs = []
    base = {"name": name, "file": rel(path, ctx["dir"]), "playbook": playbook, "started": started}
    if playbook == "canary-report.yml":
        return [cr_record(ctx, name, path, None)]
    recs.append(("play", dict(base, **parse_recap(text))))
    g = ctx["run"]
    cap = ctx.get("captures")
    if playbook == "verify.yml":
        recs.append(("counts", dict({"name": name, "file": rel(path, ctx["dir"])},
                                    **parse_counts(text, args.get("lab_count_consistency", "ALL")))))
    elif playbook == "dse-repair.yml":
        recs.append(("repair", dict({"name": name, "file": rel(path, ctx["dir"])}, **parse_repair(text))))
    # what the playbook wrote in the lab's captures (<captures>/<capture_tag>); nothing when that directory is missing
    # (the summary lists it as missing) or for a kept output (the captures hold the last run of the playbook)
    tag = args.get("capture_tag", g + "-preflight" if playbook == "dse-preflight.yml" else g)
    if kept or not cap or not os.path.isdir(os.path.join(cap, tag)) or not recs[0][1]["finished"]:
        return recs
    if playbook == "dse-preflight.yml":
        recs.append(("preflight", dict({"name": name}, **parse_preflight(cap, tag))))
    elif playbook in ("upgrade-cluster.yml", "drop-compat.yml"):
        phase = "upgrade" if playbook == "upgrade-cluster.yml" else "drop"
        r = dict({"name": name}, **parse_gates(cap, tag, phase))
        if phase == "upgrade":
            r["upgraded"] = parse_upgraded(text)
        recs.append(("gates", r))
        st = parse_statics(cap, tag) if phase == "upgrade" else None
        if st is not None:
            recs.append(("statics", dict({"name": name}, **st)))
        if phase == "drop":
            recs.append(("repair", dict({"name": name, "file": rel(path, ctx["dir"])}, **parse_repair(text))))
    elif playbook == "canary-stop.yml":
        rf = os.path.join(cap, tag, "canary-report-final.txt")
        if os.path.exists(rf):
            c = parse_canary_report(read(rf))
            c["ok"] = canary_ok(c["result"], c["problems"]) and not any(
                v for k, v in c["totals"].items() if k.endswith("failures") or k in ("wrong_reads", "cas_wrong"))
            recs.append(("canary-final", dict({"name": name, "report": rel(rf, cap)}, **c)))
    return recs


def canary_ok(result, problems):
    """As the skill reads a canary report: GREEN, or RED only for coordinators that were unavailable (restarts)"""
    return result == "GREEN" or (result == "RED" and bool(problems)
                                 and all(re.match(r"^coordinator \S+ was unavailable", p) for p in problems))


def cr_record(ctx, name, path, report, exit_status=None):
    """cr: the canary report playbook's recap, and its report (the file cr found; from-outputs: the report file whose
    first line the play printed, else the lines the play printed). ok: cr did not stop (exit status 0, a recap without
    a failed host, a report) and the report is as the skill accepts it (canary_ok)"""
    text = read(path)
    cap = ctx.get("captures")
    if report is None and cap and ctx.get("source") == "outputs":
        # from-outputs: the report file whose first line is the first line the play printed
        lines = canary_lines_of_play(text)
        first = lines.split("\n", 1)[0] if lines else None
        for f in sorted(glob.glob(os.path.join(cap, ctx["run"], "canary-report-2*.txt"))):
            if first and (read_or_none(f) or "").split("\n", 1)[0] == first:
                report = f
                break
    rtext = read_or_none(report) if report else None
    if rtext is None:
        rtext = canary_lines_of_play(text)
    rec = {"name": name, "file": rel(path, ctx["dir"]), "playbook": "canary-report.yml", "started": None,
           "report": rel(report, cap) if report and cap else None}
    rec.update(parse_recap(text))
    rec.update(parse_canary_report(rtext))
    rec["ok"] = rec["ok"] and rec["result"] is not None and exit_status in (0, None) \
        and canary_ok(rec["result"], rec["problems"])
    return ("cr", rec)


def run_start_fields(ctx, path, opts):
    f = parse_tarballs(read(path))
    start = read_or_none(os.path.join(ctx["dir"], "00-start.txt"))
    out = {"run_dir": os.path.abspath(ctx["dir"]), "release": opts.get("release"), "topology": opts.get("topology"),
           "nodes": opts.get("nodes"),
           "vm_prefix": opts.get("prefix"), "subnet": opts.get("subnet"), "lab_commit": opts.get("lab"),
           "layout": f["layout"] or opts.get("layout"), "vm_size": opts.get("vm_size"), "vm_mb": opts.get("vm_mb"),
           "tools_mb": opts.get("tools_mb"), "internode_tls": opts.get("internode_tls"),
           "captures": ctx.get("captures"), "start": iso_of_utc_line(start), "file": rel(path, ctx["dir"]),
           "tarballs": f["tarballs"], "missing": f["missing"], "ok": f["ok"]}
    return out


# ---------------------------------------------------------------------------------------------------------------------
# writing records

def make(ctx, kind, fields, step=None, time=None):
    rec = {"schema": SCHEMA, "time": time or now(), "run": ctx["run"], "step": step, "kind": kind,
           "source": ctx.get("source", "live")}
    rec.update(fields)
    return rec


def append(path, records, unless=None):
    """One write per record, under an exclusive lock, to a file opened with O_APPEND; nothing when unless(the records
    already there) is true (read under the same lock)"""
    fd = os.open(path, os.O_RDWR | os.O_APPEND | os.O_CREAT, 0o644)
    try:
        fcntl.flock(fd, fcntl.LOCK_EX)
        if unless is not None and unless(load_records(path)[0]):
            return
        for r in records:
            data = (json.dumps(r, separators=(",", ":"), ensure_ascii=False) + "\n").encode("utf-8")
            while data:
                data = data[os.write(fd, data):]
    finally:
        os.close(fd)


def load_records(path):
    recs, bad = [], []
    if not os.path.exists(path):
        return recs, bad
    with open(path, encoding="utf-8", errors="replace") as f:
        for i, line in enumerate(f, 1):
            if not line.strip():
                continue
            try:
                r = json.loads(line)
            except ValueError as e:
                bad.append(f"line {i}: not JSON ({e})")
                continue
            recs.append(r)
    return recs, bad


def block_attempt(cdir, name):
    return 1 + len(glob.glob(os.path.join(glob.escape(cdir), glob.escape(name) + "-block.failed-*.sh")))


def cmd_record(a):
    cdir = a.dir
    if not cdir or not os.path.exists(os.path.join(cdir, "00-start.txt")):
        return 0  # before step 3's start file: C must stay empty
    try:
        ctx = {"dir": cdir, "run": a.run, "captures": a.captures, "source": "live"}
        step = step_of_name(a.name) if a.name else None
        if step is None and a.name is None and a.file:
            step = step_of_name(os.path.basename(a.file))
        if step is None and a.step not in (None, ""):
            step = int(a.step)
        out = []  # (kind, fields)
        unless = None
        k = a.kind
        if k in ("step", "rerun"):
            out.append((k, {}))
        elif k == "run-start":
            opts = {"release": a.release, "topology": a.topology, "nodes": a.nodes, "prefix": a.prefix,
                    "subnet": a.subnet, "lab": a.lab, "layout": a.layout, "vm_size": a.vm_size, "vm_mb": a.vm_mb,
                    "tools_mb": a.tools_mb, "internode_tls": a.internode_tls}
            out.append((k, run_start_fields(ctx, a.file, opts)))
        elif k == "block":
            attempt = block_attempt(cdir, a.name)
            if a.event == "died":
                def unless(recs):
                    return any(r.get("kind") == "block" and r.get("name") == a.name and r.get("attempt") == attempt
                               and r.get("event") == "died" for r in recs if isinstance(r, dict))
            out.append((k, {"name": a.name, "event": a.event, "attempt": attempt,
                            "exit": int(a.exit) if a.exit not in (None, "") else None, "rerun": attempt > 1}))
        elif k == "mem":
            out.append((k, dict({"name": a.name, "file": rel(a.file, cdir)},
                                **parse_host_free(read(a.file), int(a.min)))))
        elif k == "net":
            out.append((k, parse_net(a.text or "")))
        elif k == "vpn":
            out.append((k, parse_vpn(a.text or "")))
        elif k == "subnet":
            out.append((k, parse_subnet(a.text or "")))
        elif k == "check-host":
            out.append((k, dict({"name": a.name, "file": rel(a.file, cdir)},
                                **parse_check_host(read(a.file), int(a.exit) if a.exit not in (None, "") else None))))
        elif k in ("views", "daemon", "compat", "oom"):
            parser = {"views": parse_views, "daemon": parse_daemon, "compat": parse_compat, "oom": parse_oom}[k]
            out.append((k, dict({"name": a.name, "file": rel(a.file, cdir)}, **parser(read(a.file)))))
        elif k == "play":
            if a.event == "pb":
                # pb, after a died block: once, unless a play of that name comes after the block's died record in
                # the file (after its started record when its death was not recorded); positions, not times, which
                # have a one-second resolution
                def unless(recs):
                    def last(event):
                        return max((i for i, r in enumerate(recs) if isinstance(r, dict) and r.get("kind") == "block"
                                    and r.get("name") == a.name and r.get("event") == event), default=None)
                    i0 = last("died")
                    i0 = last("started") if i0 is None else i0
                    return any(isinstance(r, dict) and r.get("kind") == "play" and r.get("name") == a.name
                               for r in recs[(i0 if i0 is not None else -1) + 1:])
            pb = a.playbook or playbook_of_name(a.name)
            out.extend(play_records(ctx, a.name, a.file, pb, a.started, args_of(a.args)))
        elif k == "cr":
            out.append(cr_record(ctx, a.name, a.file, a.report or None,
                                 int(a.exit) if a.exit not in (None, "") else None))
        elif k == "kernel-log":
            out.append((k, dict({"name": a.name, "file": rel(a.file, cdir)},
                                **parse_kernel_log(read(a.file), a.saved == "yes" if a.saved else None))))
        elif k == "kept":
            out.append((k, {"file": rel(a.file, cdir), "kept_as": rel(a.kept_as, cdir)}))
        else:
            raise ValueError(f"unknown kind {k}")
        t = a.time if a.time and ISO.match(a.time) else now()
        append(os.path.join(cdir, "run.jsonl"), [make(ctx, kind, f, step, t) for kind, f in out], unless)
    except Exception as e:  # never fail a block: write the problem down beside the records
        try:
            with open(os.path.join(cdir, "run-data.log"), "a", encoding="utf-8") as log:
                log.write(f"{now()} recording {a.kind} {a.name or ''} failed: {e!r}\n")
                log.write("".join(traceback.format_exception(type(e), e, e.__traceback__)[-3:]))
        except OSError:
            pass
    return 0


# ---------------------------------------------------------------------------------------------------------------------
# from-outputs: the records of a run that is over, from its files

FAILED = re.compile(r"^(.*)\.failed-(\d+)\.([a-z]+)$")


def split_kept(fname):
    """'05-views.failed-1.txt' -> ('05-views.txt', 1); '05-views.txt' -> ('05-views.txt', None)"""
    m = FAILED.match(fname)
    return (f"{m.group(1)}.{m.group(3)}", int(m.group(2))) if m else (fname, None)


def outputs_records(cdir, capdir):
    g = os.path.basename(os.path.normpath(cdir))
    ctx = {"dir": cdir, "run": g, "captures": capdir if capdir and os.path.isdir(capdir) else None,
           "source": "outputs"}
    out = []  # (time, order, step, kind, fields)
    order = 0

    def add(t, step, kind, fields):
        nonlocal order
        order += 1
        out.append((t, order, step, kind, fields))

    names = sorted(os.listdir(cdir))
    # the time of a file of a long block is the time its block ended (its exit file), when there is one
    for fname in names:
        path = os.path.join(cdir, fname)
        if not os.path.isfile(path):
            continue
        base, kept_n = split_kept(fname)
        t = iso_of_mtime(path)
        if kept_n is not None:
            add(t, step_of_name(base), "kept", {"file": base, "kept_as": fname})
        # long blocks
        m = re.match(r"^(\d\d[0-9a-z.-]*)-block\.(pid|exit|txt)$", base)
        if m:
            name, ext = m.group(1), m.group(2)
            if kept_n is not None:
                attempt = kept_n
            else:
                attempt = 1 + len([x for x in names if re.match(re.escape(name) + r"-block\.failed-\d+\.sh$", x)])
            step = step_of_name(name)
            stem = f"{name}-block" + (f".failed-{kept_n}" if kept_n is not None else "")
            if ext == "pid":
                add(t, step, "block", {"name": name, "event": "started", "attempt": attempt, "exit": None,
                                       "rerun": attempt > 1})
                if not os.path.exists(os.path.join(cdir, stem + ".exit")):
                    # no exit status: it died when the run went on without it (a kept attempt, a block started
                    # later, the run's end file), else it may still run (unfinished); its time: its last output
                    later = any(os.stat(os.path.join(cdir, x)).st_mtime > os.stat(path).st_mtime
                                for x in names if x.endswith("-block.pid") and x != fname)
                    over = kept_n is not None or later or os.path.exists(os.path.join(cdir, "99-end.txt"))
                    txt = os.path.join(cdir, stem + ".txt")
                    dt = iso_of_mtime(txt) if os.path.exists(txt) else t
                    # a died block whose playbook (the same name) finished: the play comes after the death, as pb
                    # records it live
                    po = os.path.join(cdir, name + ".txt")
                    if over and kept_n is None and os.path.exists(po) and os.path.exists(txt) \
                            and RECAP.search(read(po)) and os.stat(po).st_mtime < os.stat(txt).st_mtime:
                        dt = (datetime.datetime.fromtimestamp(os.stat(po).st_mtime, datetime.timezone.utc)
                              - datetime.timedelta(seconds=1)).strftime("%Y-%m-%dT%H:%M:%SZ")
                    add(dt, step, "block",
                        {"name": name, "event": "died" if over else "unfinished", "attempt": attempt, "exit": None,
                         "rerun": attempt > 1})
            elif ext == "exit":
                ex = (read_or_none(path) or "").strip()
                add(t, step, "block", {"name": name, "event": "finished", "attempt": attempt,
                                       "exit": int(ex) if ex.isdigit() else None, "rerun": attempt > 1})
            elif ext == "txt":
                text = read(path)
                ex = os.path.join(cdir, stem + ".exit")
                bt = iso_of_mtime(ex) if os.path.exists(ex) else t
                if re.search(r"^tools: " + NET_ANSWER + r"$", text, re.M):
                    add(bt, step, "net", parse_net(text))
            continue
        if not base.endswith(".txt") or not re.match(r"^\d\d", base):
            continue
        name = base[:-len(".txt")]
        step = step_of_name(name)
        if name in ("00-start", "99-end") or re.search(r"-(help|schema)$", name) or re.search(r"-n\d+$", name):
            continue
        rf = {"name": name, "file": fname}
        if re.match(r"^\d\d-tarballs$", name):
            if kept_n is None:
                add(t, step, "run-start", run_start_fields(ctx, path, run_start_guess(cdir, g)))
        elif name.endswith("-host-free"):
            n = name[:-len("-host-free")]
            add(t, step, "mem", dict({"name": n, "file": fname}, **parse_host_free(read(path), minimum_of_mem_name(n))))
        elif name.endswith("-check-host"):
            add(t, step, "check-host", dict({"name": name[:-len("-check-host")], "file": fname},
                                            **parse_check_host(read(path), None)))
        elif name.endswith("-host-kernel"):
            add(t, step, "kernel-log", dict({"name": name[:-len("-host-kernel")], "file": fname},
                                            **parse_kernel_log(read(path), None)))
        elif name.endswith("-views"):
            add(t, step, "views", dict(rf, **parse_views(read(path))))
        elif name.endswith("-daemon"):
            add(t, step, "daemon", dict(rf, **parse_daemon(read(path))))
        elif name.endswith("-compat"):
            add(t, step, "compat", dict(rf, **parse_compat(read(path))))
        elif name.endswith("-oom"):
            add(t, step, "oom", dict(rf, **parse_oom(read(path))))
        else:
            text = read(path)
            if not (RECAP.search(text) or re.search(r"^PLAY \[", text, re.M)):
                continue
            pb = "canary-report.yml" if re.search(r"^PLAY \[Canary report\]", text, re.M) else playbook_of_name(name)
            args = {"capture_tag": g + "-preflight"} if pb == "dse-preflight.yml" else {}
            # the capture tag an upgrade names in its last line (DSE 5.1: <tag>-first for the first node alone)
            tm = re.search(r"Reports in captures/(" + re.escape(g) + r"[a-z-]*)/", text) \
                if pb == "upgrade-cluster.yml" else None
            if tm:
                args["capture_tag"] = tm.group(1)
            elif pb == "upgrade-cluster.yml" and name.startswith("07a-"):
                args["capture_tag"] = g + "-first"
            for kind, fields in play_records(ctx, name, path, pb, None, args, kept=kept_n is not None):
                add(t, step, kind, fields)
    end = read_or_none(os.path.join(cdir, "99-end.txt"))
    if end:
        start = iso_of_utc_line(read_or_none(os.path.join(cdir, "00-start.txt")))
        e = iso_of_utc_line(end)
        add(e or iso_of_mtime(os.path.join(cdir, "99-end.txt")), None, "run-end",
            {"start": start, "end": e, "duration_s": seconds_between(start, e)})
    out.sort(key=lambda x: (x[0], x[1]))
    return ctx, [make(ctx, kind, fields, step, t) for t, _, step, kind, fields in out]


def run_start_guess(cdir, g):
    """What a run's files say about its settings (the live record has them all)"""
    m = re.match(r"^demo-(\d+)-(one|two)-dc-", g)
    topo = f"{m.group(2)}-dc" if m else None
    release = None
    tb = read_or_none(os.path.join(cdir, "03-tarballs.txt")) or ""
    r = re.search(r"dse-(6\.[89]\.\d+|5\.1\.\d+)", tb)
    if r:
        release = r.group(1)
    subnet = None
    for f in sorted(glob.glob(os.path.join(cdir, "*-views-n*.txt"))):
        s = re.search(r"^U[NJ]\s+(\d+\.\d+\.\d+)\.1\d+\s", read(f), re.M)
        if s:
            subnet = s.group(1)
            break
    # the VM size: the one whose host memory check (HOST_MIN_MB) the checks of step 4 (04, 04b) or of step 5 before the
    # VMs (05a) asked for, from the MEMORY line at the end of their files; a run from before that line (its files do not
    # have it) ran one-dc with the large VMs and two-dc with the small ones
    size = {"one-dc": "large", "two-dc": "small"}.get(topo)
    found = [z for f in sorted(glob.glob(os.path.join(glob.escape(cdir), "04*-host-free*.txt")))
             + sorted(glob.glob(os.path.join(glob.escape(cdir), "05a-host-free*.txt")))
             for v in [MEM_VERDICT.search(read(f))] if v
             for t, z in VM_SIZES if t == topo and host_min_mb(t, z) == int(v.group(1))]
    if found:
        size = found[0]
    vm, tools = VM_SIZES.get((topo, size), (None, None))
    return {"release": release, "topology": topo, "nodes": NODES_OF.get(topo), "prefix": None,
            "subnet": subnet, "lab": None, "layout": None, "vm_size": size, "vm_mb": vm, "tools_mb": tools}


# ---------------------------------------------------------------------------------------------------------------------
# summary

def identity(r):
    """The check a record is the result of: recorded again in the same step, it begins a new attempt"""
    k = r["kind"]
    if k in ("step", "rerun", "kept", "run-end", "kernel-log"):
        return None
    if k == "block":
        return ("block", r.get("name"), r.get("event"))
    name = r.get("name") or ""
    if k == "mem":
        name = re.sub(r"b$", "", name)
    return (k, name)


def problem_of(r):
    k, n = r["kind"], r.get("name") or ""
    who = f"{k} {n}".strip()
    if k == "mem":
        why = [w for w, ok in (("MEMORY LOW", r.get("memory_ok")), ("CONTAINERS RUNNING", r.get("containers_ok")))
               if not ok]
        return f"{who}: {', '.join(why)}"
    if k in ("play", "cr") and not r.get("finished"):
        return f"{who}: NO RECAP, the playbook did not finish"
    if k in ("play", "cr") and r.get("failed_hosts"):
        return f"{who}: FAILED or UNREACHABLE: {' '.join(r['failed_hosts'])}"
    if k in ("cr", "canary-final"):
        if r.get("result") is None:
            return f"{who}: no report"
        bad = [f"{c}={v}" for c, v in (r.get("totals") or {}).items()
               if v and (c.endswith("failures") or c in ("wrong_reads", "cas_wrong"))]
        if r.get("result") == "GREEN" or canary_ok(r.get("result"), r.get("problems") or []):
            return f"{who}: " + (", ".join(bad) if bad else "cr stopped")
        return f"{who}: RESULT {r.get('result')}: {'; '.join(r.get('problems') or [])}"
    if k == "run-start":
        return f"{who}: " + ("MISSING in the HCD 2.0 tarball: " + ", ".join(r.get("missing") or [])
                             if r.get("missing") else "no layout or no sha256 of the two tarballs")
    if k == "vpn":
        found = [f"{w} {' '.join(r.get(w) or [])}" for w in ("interfaces", "connections", "processes") if r.get(w)]
        return f"vpn: VPN ON ({'; '.join(found)})"
    if k == "subnet":
        return f"subnet {r.get('subnet')}: {r.get('state')}" + (f" by {' '.join(r['used_by'])}" if r.get("used_by")
                                                               else "")
    if k == "check-host":
        return f"{who}: exit {r.get('exit')}, {r.get('fail_lines')} FAIL line(s)" + (
            f": {'; '.join(r['fails'])}" if r.get("fails") else "")
    if k == "daemon":
        return f"{who}: no main class on node(s) " + " ".join(x for x, v in r.get("nodes", {}).items() if not v)
    if k == "compat":
        return f"{who}: no compatibility mode on node(s) " + " ".join(
            f"{x} ({v.get('product')})" for x, v in r.get("nodes", {}).items() if not node_mode(v))
    if k == "net":
        bad = [f"node {x}: {v}" for x, v in r.get("nodes", {}).items() if v != "200"]
        if r.get("tools") != "200":
            bad.append(f"tools: {r.get('tools')}")
        return f"net: NETWORK DOWN ({', '.join(bad)})"
    if k == "views":
        return f"{who}: " + "; ".join(f"node {x} ({v['product']}) {v['un']} UN, DN {' '.join(v['dn'])}"
                                      for x, v in r.get("nodes", {}).items() if v["dn"] or v["un"] != len(r["nodes"]))
    if k == "oom":
        return f"{who}: " + ", ".join(f"node {x}: {v}" for x, v in r.get("nodes", {}).items() if v != 0)
    if k == "gates":
        if not r.get("gates"):
            return f"{who}: no gate file"
        return f"{who}: " + ", ".join(f"{g['gate']} {g['result']}" for g in r["gates"] if g["result"] != "GREEN")
    if k == "preflight":
        return f"{who}: not READY everywhere"
    if k == "statics":
        bad = [f"{c['phase']}: " + (", ".join(f"{s} {v}" for s, v in c["verdicts"].items()
                                              if v in ("WRONG_RESULT", "ERROR"))
                                    if c.get("result") is not None else "no STATICS RESULT line")
               for c in r.get("checks") or []
               if c.get("result") is None or {"WRONG_RESULT", "ERROR"} & set(c["verdicts"].values())]
        return f"{who}: " + "; ".join(bad)
    if k == "kernel-log":
        if not r.get("saved"):
            return f"kernel log {n} NOT SAVED, after a failed request or a stall in this step"
        return f"kernel log {n} saved: a failed request or a stall in this step"
    if k == "block":
        return f"block {n}: {r.get('event')}"
    return f"{who}: not as expected"


# the records a finished playbook leads to, from the lab's captures: missing, the data of the step is incomplete
DERIVED = {"dse-preflight.yml": "preflight", "upgrade-cluster.yml": "gates", "drop-compat.yml": "gates",
           "canary-stop.yml": "canary-final"}


def split_attempts(recs):
    """The records of one step, in the order of their times, split into its attempts (lists of records), as
    the summary's steps describe them (above); the report of the skill lab-demo-report labels each record with its
    attempt"""
    attempts, cur, seen = [], [], set()
    for r in recs:
        if r["kind"] == "kernel-log" and not cur and attempts:
            attempts[-1].append(r)  # the kernel log saved right after a block died: the same attempt
            continue
        ident = identity(r)
        begun = any(x["kind"] not in ("rerun", "step", "kept") for x in cur)
        if cur and (r["kind"] == "rerun" or (r["kind"] == "step" and begun) or (ident and ident in seen)):
            attempts.append(cur)
            cur, seen = [], set()
        cur.append(r)
        if ident:
            seen.add(ident)
        if r["kind"] == "kernel-log" or (r["kind"] == "block" and r.get("event") == "died"):
            attempts.append(cur)
            cur, seen = [], set()
    if cur:
        attempts.append(cur)
    return attempts


def attempts_of(recs):
    out = []
    for a in split_attempts(recs):
        problems = [problem_of(r) for r in a
                    if r.get("ok") is False or r["kind"] == "kernel-log"
                    or (r["kind"] == "block" and r.get("event") == "died")]
        started = {(r["name"], r["attempt"]) for r in a if r["kind"] == "block" and r["event"] == "started"}
        ended = {(r["name"], r["attempt"]) for r in a if r["kind"] == "block" and r["event"] in ("finished", "died")}
        missing = [f"{r['name']}: no {DERIVED[r['playbook']]} data (the lab's captures)" for r in a
                   if r["kind"] == "play" and r.get("finished") and r.get("playbook") in DERIVED
                   and not any(x["kind"] == DERIVED[r["playbook"]] and x.get("name") == r["name"] for x in a)]
        unfinished = [f"block {n} (attempt {t}): no end recorded" for n, t in sorted(started - ended, key=str)]
        status = "red" if problems else ("incomplete" if missing or unfinished else "green")
        out.append({"status": status, "start": a[0]["time"], "end": a[-1]["time"], "records": len(a),
                    "problems": problems + missing + unfinished})
    return out


def node_state(n):
    p = n.get("product")
    if p == "cc5" and node_mode(n):
        return f"cc5/{node_mode(n)}"
    return p or "unknown"


def usable_records(records, run_dir):
    """The run's tag, the records validate accepts (it reports the others) in the order of their times (a long
    block's records and the foreground's can interleave; stable for equal times), and the number left out"""
    run = next((r.get("run") for r in records if isinstance(r, dict) and isinstance(r.get("run"), str)
                and RUN_TAG.match(r["run"])), os.path.basename(os.path.normpath(run_dir)))
    good = []
    for i, r in enumerate(records, 1):
        p = []
        validate_record(r, i, run, p)
        if not p:
            good.append(r)
    return run, sorted(good, key=lambda r: r["time"]), len(records) - len(good)


def records_by_step(recs):
    """{step: [records]} of usable records: a record without a step (net, vpn or rerun on their own) belongs to the
    step of the next record with one, else of the one before; the run-end record to none"""
    steps_of = [r.get("step") for r in recs]
    nxt = None
    for i in range(len(recs) - 1, -1, -1):
        if steps_of[i] is None and recs[i]["kind"] != "run-end":
            steps_of[i] = nxt
        elif steps_of[i] is not None:
            nxt = steps_of[i]
    prev = None
    for i, r in enumerate(recs):
        if steps_of[i] is None and r["kind"] != "run-end":
            steps_of[i] = prev
        elif steps_of[i] is not None:
            prev = steps_of[i]
    by_step = {}
    for s, r in zip(steps_of, recs):
        if s is not None:
            by_step.setdefault(s, []).append(r)
    return by_step


def summarize(records, run_dir, captures):
    run, recs, skipped = usable_records(records, run_dir)
    sources = {r.get("source") for r in recs}
    by_step = records_by_step(recs)

    starts = [r for r in recs if r["kind"] == "run-start"]
    settings = {k: v for k, v in starts[-1].items() if k not in ("schema", "time", "run", "step", "kind", "source",
                                                                  "file", "ok", "run_dir")} if starts else {}
    if starts and "vm_size" not in settings:
        # a run recorded before the VM size was an input: the size its topology and VM memory are
        settings["vm_size"] = next((z for (t, z), (vm, _) in VM_SIZES.items()
                                    if t == settings.get("topology") and vm == settings.get("vm_mb")), None)
    recorded_dir = starts[-1].get("run_dir") if starts else None
    ends = [r for r in recs if r["kind"] == "run-end"]
    start = settings.get("start") or (ends[-1].get("start") if ends else None)
    end = ends[-1].get("end") if ends else None
    captures = captures or settings.get("captures")
    if recorded_dir and os.path.isdir(recorded_dir):
        run_dir = recorded_dir

    problems = [f"{skipped} record(s) left out, not valid (see validate)"] if skipped else []
    # the times of a copy of the run that did not keep its files' times (from-outputs) are not the run's: most records
    # then lie outside the run's start and end; no durations, and the attempts follow the order of the file names
    dated = [r for r in recs if r["kind"] != "run-end"]
    lo = start and datetime.datetime.strptime(start, "%Y-%m-%dT%H:%M:%SZ") - datetime.timedelta(minutes=2)
    hi = end and datetime.datetime.strptime(end, "%Y-%m-%dT%H:%M:%SZ") + datetime.timedelta(minutes=10)
    outside = [r for r in dated if lo and hi
               and not lo <= datetime.datetime.strptime(r["time"], "%Y-%m-%dT%H:%M:%SZ") <= hi]
    same = len(dated) > 5 and len({r["time"] for r in dated}) == 1
    times_kept = not (dated and (len(outside) * 2 > len(dated) or same))
    # the attempts can then be split by chance (by file names) when the run had reruns, kernel logs or died blocks
    order_unknown = not times_kept and any(r["kind"] in ("kept", "kernel-log") or (r["kind"] == "block"
                                                                                     and r.get("event") == "died")
                                           for r in recs)
    if not times_kept:
        problems.append("the records' times are not the run's (its files were copied without their times): no "
                        "durations; the attempts and the gates follow the file names"
                        + ("; with reruns, kernel logs or died blocks, the attempts cannot be told apart"
                           if order_unknown else ""))
    steps = {}
    for s in range(3, 11):
        rs = by_step.get(s, [])
        if not rs:
            steps[str(s)] = {"status": "not run", "start": None, "end": None, "duration_s": None, "attempts": []}
            continue
        att = attempts_of(rs)
        steps[str(s)] = {"status": att[-1]["status"], "start": rs[0]["time"] if times_kept else None,
                         "end": rs[-1]["time"] if times_kept else None,
                         "duration_s": seconds_between(rs[0]["time"], rs[-1]["time"]) if times_kept else None,
                         "attempts": att}

    def last(kind, rs):
        x = [r for r in rs if r["kind"] == kind]
        return x[-1] if x else None

    checkpoints = {}
    for s in sorted(by_step):
        rs = by_step[s]
        v, d, c, o = last("views", rs), last("daemon", rs), last("compat", rs), last("oom", rs)
        if not v and not c:
            continue
        nodes = {}
        for src in (v, c):
            for n, x in (src or {}).get("nodes", {}).items():
                nodes.setdefault(n, {})
                for key in ("product", "un", "dn", "internode", "storage"):
                    if key in x and (x[key] is not None or key not in nodes[n]):
                        nodes[n][key] = x[key]
        for n, x in (d or {}).get("nodes", {}).items():
            nodes.setdefault(n, {})["main_class"] = x
        for n, x in (o or {}).get("nodes", {}).items():
            nodes.setdefault(n, {})["oom_kills"] = x
        for n in nodes:
            nodes[n]["state"] = node_state(nodes[n])
        states = {x["state"] for x in nodes.values()}
        order = sorted(nodes.items(), key=lambda kv: int(kv[0]) if kv[0].isdigit() else 0)
        checkpoints[str(s)] = {"state": states.pop() if len(states) == 1 else "mixed", "nodes": dict(order)}

    counts = {}
    for s in sorted(by_step):
        c = last("counts", by_step[s])
        if c:
            counts[str(s)] = c["tables"]
    unchanged = None
    if counts:
        keyed = {s: {(t["table"], t["consistency"], t["through"]): t["rows"] for t in ts} for s, ts in counts.items()}
        first_s = min(keyed, key=int)
        unchanged = all(k == keyed[first_s] for k in keyed.values())
        if not unchanged:
            for s, k in keyed.items():
                if k != keyed[first_s] and s in steps:
                    # rows lost or gained: the step is red, whatever its records said
                    last_att = steps[s]["attempts"][-1]
                    last_att["problems"].append(f"counts differ from step {first_s}")
                    last_att["status"] = steps[s]["status"] = "red"
    for s in range(3, 11):
        if steps[str(s)]["attempts"]:
            problems.extend(f"step {s}: {p}" for p in steps[str(s)]["attempts"][-1]["problems"])

    pf = last("preflight", recs)
    final = last("canary-final", recs)
    canary_fields = ("canary_run", "state", "since", "totals", "coordinators", "result", "problems", "marks", "notes")
    canary = {"final": {k: final.get(k) for k in ("report",) + canary_fields} if final else None,
              "reports": [{"step": r.get("step"), "name": r.get("name"), "report": r.get("report"),
                           "result": r.get("result"), "since": r.get("since"), "totals": r.get("totals"),
                           "problems": r.get("problems"), "marks": r.get("marks")} for r in recs if r["kind"] == "cr"]}
    gates = {}
    for r in recs:
        if r["kind"] == "gates":
            # a later record of the same capture directory holds every gate file of the earlier one (a rerun): it
            # replaces them; one of another directory (DSE 5.1: the first node's upgrade, captures <tag>-first) adds
            # its gates before them; a record without gates replaces them, as before
            here = {os.path.dirname(g.get("file") or "") for g in r["gates"]}
            kept = [g for g in gates.get(r["phase"], []) if os.path.dirname(g.get("file") or "") not in here]
            gates[r["phase"]] = kept + r["gates"] if r["gates"] else r["gates"]
            if r.get("upgraded"):
                gates["upgraded"] = r["upgraded"]

    reruns = []
    for s in sorted(by_step):
        rs = by_step[s]
        kept = [{"file": r["file"], "kept_as": r["kept_as"]} for r in rs if r["kind"] == "kept"]
        n = len([r for r in rs if r["kind"] == "rerun"])
        if kept or n:
            reruns.append({"step": s, "reruns": n, "kept": kept})

    files = {"run_dir": os.path.abspath(run_dir), "captures_dir": os.path.abspath(captures) if captures else None,
             "run": sorted(f for f in os.listdir(run_dir) if os.path.isfile(os.path.join(run_dir, f))),
             "captures": {}, "missing": []}
    if captures and os.path.isdir(captures):
        cr_ = files["captures"]
        rd, pd = os.path.join(captures, run), os.path.join(captures, run + "-preflight")
        for key, p in (("canary_events", os.path.join(rd, "canary-events.jsonl")),
                       ("canary_status", os.path.join(rd, "canary-status.json")),
                       ("aggregate_json", os.path.join(pd, "aggregate.json")),
                       ("aggregate_txt", os.path.join(pd, "aggregate.txt"))):
            if os.path.exists(p):
                cr_[key] = rel(p, captures)
            else:
                files["missing"].append(rel(p, captures))
        cr_["canary_reports"] = [rel(p, captures) for p in sorted(glob.glob(os.path.join(rd, "canary-report-*.txt")))]
        cr_["gates"] = [rel(p, captures) for ph in ("upgrade", "drop") for p in gate_files(captures, run, ph)]
        cr_["preflight_json"] = [rel(p, captures) for p in sorted(glob.glob(os.path.join(pd, "preflight-*.json")))]
        if os.path.isdir(os.path.join(captures, run + "-repair")):
            cr_["repair_dir"] = run + "-repair"
        if not cr_["preflight_json"]:
            files["missing"].append(rel(os.path.join(pd, "preflight-*.json"), captures))
        # DSE 5.1 runs: the captures of the first node's upgrade, the mixed checks and the rollback (step 7)
        if str(settings.get("release") or "").startswith("5.1."):
            for suffix in ("-first", "-mixed", "-rollback"):
                if os.path.isdir(os.path.join(captures, run + suffix)):
                    cr_[suffix[1:] + "_dir"] = run + suffix
                else:
                    files["missing"].append(run + suffix + "/")
            cr_["gates"] = [rel(p, captures) for p in gate_files(captures, run + "-first", "upgrade")] + cr_["gates"]
    else:
        files["missing"].append(f"the lab's captures directory ({captures or 'not known'})")
    problems.extend(f"missing: {m}" for m in files["missing"])

    # incomplete first when the times are lost and the run had reruns, kernel logs or died blocks (its attempts are
    # not known); then red: a step is red; incomplete: a step is not green (not run, a block without its end, data
    # missing) or a file of the lab is missing; green: steps 3 to 9 green and every file there
    ran = [steps[str(s)]["status"] for s in range(3, 10)]
    status = "incomplete" if order_unknown else "red" if "red" in ran else (
        "green" if all(x == "green" for x in ran) and not files["missing"] and not skipped else "incomplete")
    return {"schema": SUMMARY_SCHEMA, "generated": now(), "run": run,
            "source": sources.pop() if len(sources) == 1 else "mixed", "status": status,
            "settings": settings, "start": start, "end": end, "duration_s": seconds_between(start, end),
            "steps": steps, "checkpoints": checkpoints, "counts": {"steps": counts, "unchanged": unchanged},
            "preflight": {"nodes": pf["nodes"], "aggregate": pf["aggregate"], "ok": pf["ok"]} if pf else None,
            "canary": canary, "gates": gates, "reruns": reruns, "files": files, "problems": problems}


def summary_path_of(jsonl):
    d, b = os.path.split(jsonl)
    return os.path.join(d, "summary-from-outputs.json" if b == "run-from-outputs.jsonl" else "summary.json")


def write_summary_file(sp, s):
    """Writes a summary, pretty-printed, through a temporary file renamed over it"""
    tmp = sp + ".tmp"
    with open(tmp, "w", encoding="utf-8") as f:
        json.dump(s, f, indent=2, ensure_ascii=False)
        f.write("\n")
    os.replace(tmp, sp)


def write_records_file(jsonl, recs):
    """Writes records to a file of their own (never the live run.jsonl), through a temporary file renamed over it"""
    tmp = jsonl + ".tmp"
    if os.path.exists(tmp):
        os.remove(tmp)
    append(tmp, recs)
    os.replace(tmp, jsonl)


def write_summary(jsonl, captures=None):
    recs, _ = load_records(jsonl)
    s = summarize(recs, os.path.dirname(os.path.abspath(jsonl)), captures)
    sp = summary_path_of(jsonl)
    write_summary_file(sp, s)
    return sp


# ---------------------------------------------------------------------------------------------------------------------
# validation

S, I, B, L, D = str, int, bool, list, dict
COMMON = {"schema": S, "time": S, "run": S, "kind": S, "source": S}
PLAY_FIELDS = {"name": S, "file": S, "playbook": (S, None), "started": (S, None), "hosts": D, "host_lines": I,
               "failed_hosts": L, "finished": B, "ok": B}
CANARY_FIELDS = {"canary_run": (S, None), "state": (S, None), "since": (S, None), "totals": D, "coordinators": D,
                 "result": (S, None), "problems": L, "marks": L, "notes": L}
KINDS = {
    "step": {},
    "rerun": {},
    "run-start": {"run_dir": (S, None), "release": (S, None), "topology": (S, None), "nodes": (I, None),
                  "vm_prefix": (S, None),
                  "subnet": (S, None), "lab_commit": (S, None), "layout": (S, None), "vm_mb": (I, None),
                  "tools_mb": (I, None), "captures": (S, None), "start": (S, None), "file": S, "tarballs": D,
                  "missing": L, "ok": B},
    "run-end": {"start": (S, None), "end": (S, None), "duration_s": (I, None)},
    "block": {"name": S, "event": S, "attempt": I, "exit": (I, None), "rerun": B},
    "mem": {"name": S, "file": S, "available_mb": I, "total_mb": I, "minimum_mb": I, "memory_ok": B,
            "containers": (D, None), "containers_first_look": (D, None), "containers_ok": B, "ok": B},
    "net": {"nodes": D, "tools": (S, None), "ok": B},
    "vpn": {"interfaces": L, "connections": L, "processes": L, "ok": B},
    "subnet": {"subnet": (S, None), "state": S, "network": (S, None), "used_by": L, "ok": B},
    "check-host": {"name": S, "file": S, "exit": (I, None), "fail_lines": I, "fails": L, "ok": B},
    "views": {"name": S, "file": S, "nodes": D, "ok": B},
    "daemon": {"name": S, "file": S, "nodes": D, "ok": B},
    "compat": {"name": S, "file": S, "nodes": D, "ok": B},
    "oom": {"name": S, "file": S, "nodes": D, "ok": B},
    "play": PLAY_FIELDS,
    "cr": dict(PLAY_FIELDS, report=(S, None), **CANARY_FIELDS),
    "canary-final": dict({"name": S, "report": (S, None), "ok": B}, **CANARY_FIELDS),
    "counts": {"name": S, "file": S, "tables": L},
    "preflight": {"name": S, "dir": S, "nodes": D, "aggregate": (D, None), "ok": B},
    "gates": {"name": S, "phase": S, "gates": L, "ok": B},
    "statics": {"name": S, "checks": L, "ok": B},
    "repair": {"name": S, "file": S, "nodes": D},
    "kernel-log": {"name": S, "file": S, "lines": I, "oom_lines": I, "saved": B},
    "kept": {"file": S, "kept_as": S},
}
EVENTS = ("started", "finished", "died", "unfinished")
STATIC_VERDICTS = ("MATCH", "DIGEST_MISMATCH", "WRONG_RESULT", "ERROR", "NO_TRACE")
SUMMARY = {"schema": S, "generated": S, "run": S, "source": S, "status": S, "settings": D, "start": (S, None),
           "end": (S, None), "duration_s": (I, None), "steps": D, "checkpoints": D, "counts": D,
           "preflight": (D, None), "canary": D, "gates": D, "reruns": L, "files": D, "problems": L}


def type_ok(v, t):
    ts = t if isinstance(t, tuple) else (t,)
    for x in ts:
        if x is None and v is None:
            return True
        if x is None:
            continue
        if x is bool:
            if isinstance(v, bool):
                return True
        elif x is int:
            if isinstance(v, int) and not isinstance(v, bool):
                return True
        elif isinstance(v, x):
            return True
    return False


def check_fields(obj, spec, where, problems):
    for k, t in spec.items():
        if k not in obj:
            problems.append(f"{where}: no field {k}")
        elif not type_ok(obj[k], t):
            problems.append(f"{where}: {k} is {type(obj[k]).__name__} {json.dumps(obj[k])[:40]}")


def check_nodes(nodes, where, problems, value):
    for k, v in nodes.items():
        if not re.match(r"^\d+$", k):
            problems.append(f"{where}: node key {k!r} is not a node number")
        elif not value(v):
            problems.append(f"{where}: node {k}: unexpected value {json.dumps(v)[:60]}")


def validate_record(r, i, run, problems):
    where = f"run.jsonl record {i}"
    if not isinstance(r, dict):
        problems.append(f"{where}: not an object")
        return
    check_fields(r, COMMON, where, problems)
    if "step" in r and not type_ok(r["step"], (I, None)):
        problems.append(f"{where}: step is not a number or null")
    elif isinstance(r.get("step"), int) and not 3 <= r["step"] <= 10:
        problems.append(f"{where}: step {r['step']} is not one of the skill's steps 3 to 10")
    if r.get("schema") != SCHEMA:
        problems.append(f"{where}: schema {r.get('schema')!r}, not {SCHEMA}")
    if isinstance(r.get("time"), str) and not ISO.match(r["time"]):
        problems.append(f"{where}: time {r['time']!r} is not UTC ISO 8601 with Z")
    if r.get("run") != run:
        problems.append(f"{where}: run {r.get('run')!r}, not {run}")
    if r.get("source") not in ("live", "outputs"):
        problems.append(f"{where}: source {r.get('source')!r}")
    k = r.get("kind")
    if k not in KINDS:
        problems.append(f"{where}: unknown kind {k!r}")
        return
    where = f"{where} ({k}{' ' + r['name'] if isinstance(r.get('name'), str) else ''})"
    check_fields(r, KINDS[k], where, problems)
    if k == "step" and not isinstance(r.get("step"), int):
        problems.append(f"{where}: a step record without its step")
    if k == "block" and r.get("event") not in EVENTS:
        problems.append(f"{where}: event {r.get('event')!r}")
    nodes = r.get("nodes") if isinstance(r.get("nodes"), dict) else {}
    if k == "views":
        check_nodes(nodes, where, problems, lambda v: isinstance(v, dict) and isinstance(v.get("product"), str)
                    and type_ok(v.get("un"), I) and isinstance(v.get("dn"), list))
    elif k == "daemon":
        check_nodes(nodes, where, problems, lambda v: v is None or isinstance(v, str))
    elif k == "compat":
        check_nodes(nodes, where, problems, lambda v: isinstance(v, dict) and isinstance(v.get("product"), str))
    elif k == "oom":
        check_nodes(nodes, where, problems, lambda v: v is None or type_ok(v, I))
    elif k == "net":
        check_nodes(nodes, where, problems, lambda v: isinstance(v, str))
    elif k == "counts":
        for t in r.get("tables") or []:
            if not (isinstance(t, dict) and isinstance(t.get("table"), str) and type_ok(t.get("rows"), I)):
                problems.append(f"{where}: table entry {json.dumps(t)[:60]}")
    elif k == "gates":
        if r.get("phase") not in ("upgrade", "drop"):
            problems.append(f"{where}: phase {r.get('phase')!r}")
        if not type_ok(r.get("upgraded"), (L, None)):
            problems.append(f"{where}: upgraded is not a list")
        for g in r.get("gates") or []:
            if not (isinstance(g, dict) and isinstance(g.get("gate"), str) and isinstance(g.get("file"), str)
                    and type_ok(g.get("result"), (S, None)) and isinstance(g.get("problems"), list)
                    and isinstance(g.get("totals"), dict)):
                problems.append(f"{where}: gate entry {json.dumps(g)[:60]}")
    elif k == "statics":
        for c in r.get("checks") or []:
            if not (isinstance(c, dict) and isinstance(c.get("phase"), str) and isinstance(c.get("file"), str)
                    and type_ok(c.get("mix"), (S, None)) and type_ok(c.get("result"), (S, None))
                    and isinstance(c.get("verdicts"), dict)
                    and all(v in STATIC_VERDICTS for v in c["verdicts"].values())):
                problems.append(f"{where}: check entry {json.dumps(c)[:60]}")
    elif k == "run-start":
        # vm_size is checked here, not in KINDS, whose fields every record must have: the records of earlier runs
        # have no vm_size
        if "vm_size" in r and r["vm_size"] not in ("small", "large", None):
            problems.append(f"{where}: vm_size {json.dumps(r['vm_size'])[:40]}, not small or large")
        if "internode_tls" in r and r["internode_tls"] not in ("none", "all", None):
            problems.append(f"{where}: internode_tls {json.dumps(r['internode_tls'])[:40]}, not none or all")
        tb = r.get("tarballs") if isinstance(r.get("tarballs"), dict) else {}
        for key, v in tb.items():
            if key not in ("dse", "hcd") or not (isinstance(v, dict) and isinstance(v.get("name"), str)
                                                 and "/" not in v["name"]
                                                 and re.match(r"^[0-9a-f]{64}$", str(v.get("sha256")))):
                problems.append(f"{where}: tarball entry {key}: {json.dumps(v)[:60]}")
    elif k == "repair":
        check_nodes(nodes, where, problems, lambda v: isinstance(v, dict) and isinstance(v.get("seconds"), list)
                    and type_ok(v.get("commands"), (I, None)))
    elif k == "preflight":
        check_nodes(nodes, where, problems, lambda v: isinstance(v, dict) and type_ok(v.get("result"), (S, None))
                    and type_ok(v.get("exit"), (I, None)) and all(type_ok(v.get(c), I)
                                                                 for c in ("blocking", "warnings", "notes"))
                    and isinstance(v.get("codes"), dict) and isinstance(v.get("file"), str))
        ag = r.get("aggregate")
        if isinstance(ag, dict) and not (type_ok(ag.get("result"), (S, None)) and type_ok(ag.get("exit"), (I, None))
                                         and type_ok(ag.get("reports_read"), (I, None))
                                         and isinstance(ag.get("findings"), list)
                                         and isinstance(ag.get("warnings_by_code"), dict)
                                         and isinstance(ag.get("file"), str)):
            problems.append(f"{where}: aggregate {json.dumps(ag)[:60]}")
    if k in ("cr", "canary-final"):
        for c, v in (r.get("totals") or {}).items():
            if not type_ok(v, I):
                problems.append(f"{where}: totals {c} is not a number")
        coords = r.get("coordinators") if isinstance(r.get("coordinators"), dict) else {}
        check_nodes(coords, where, problems, lambda v: isinstance(v, dict) and isinstance(v.get("host"), str)
                    and isinstance(v.get("up"), bool))
    if k == "play" or k == "cr":
        for h, v in (r.get("hosts") or {}).items():
            if not (isinstance(v, dict) and all(type_ok(x, I) for x in v.values())):
                problems.append(f"{where}: recap of {h}")


def validate(jsonl):
    problems = []
    if not os.path.exists(jsonl):
        return [f"no {jsonl}"], 0
    recs, bad = load_records(jsonl)
    problems.extend(f"{os.path.basename(jsonl)} {b}" for b in bad)
    run = os.path.basename(os.path.dirname(os.path.abspath(jsonl)))
    runs = {r.get("run") for r in recs if isinstance(r, dict)}
    if len(runs) == 1 and RUN_TAG.match(next(iter(runs)) or ""):
        run = next(iter(runs))
    if not RUN_TAG.match(run):
        problems.append(f"run tag {run!r} is not demo-<digits>-<topology>-<UTC time>")
    for i, r in enumerate(recs, 1):
        validate_record(r, i, run, problems)
    if not any(isinstance(r, dict) and r.get("kind") == "run-start" for r in recs):
        problems.append("no run-start record")
    # every long block that started has its end recorded (the live recording)
    started = {(r.get("name"), r.get("attempt")) for r in recs
               if isinstance(r, dict) and r.get("kind") == "block" and r.get("event") == "started"}
    ended = {(r.get("name"), r.get("attempt")) for r in recs if isinstance(r, dict) and r.get("kind") == "block"
             and r.get("event") in ("finished", "died", "unfinished")}
    for name, att in sorted(started - ended, key=str):
        problems.append(f"block {name} (attempt {att}) started, but no end is recorded")
    log = os.path.join(os.path.dirname(os.path.abspath(jsonl)), "run-data.log")
    if os.path.exists(log) and os.path.getsize(log) and os.path.basename(jsonl) == "run.jsonl":
        n = len([x for x in read(log).splitlines() if re.match(r"^\d{4}-", x)])
        problems.append(f"{n} recording(s) failed, see {log}" if n else f"{log} is not empty")
    sp = summary_path_of(jsonl)
    if not os.path.exists(sp):
        problems.append(f"no {os.path.basename(sp)}")
    else:
        try:
            s = json.loads(read(sp))
        except ValueError as e:
            problems.append(f"{os.path.basename(sp)}: not JSON ({e})")
            s = None
        if isinstance(s, dict):
            check_fields(s, SUMMARY, os.path.basename(sp), problems)
            if os.stat(sp).st_mtime_ns < os.stat(jsonl).st_mtime_ns:
                problems.append(f"{os.path.basename(sp)} is older than {os.path.basename(jsonl)}: write it again")
            if isinstance(s.get("steps"), dict) and sorted(s["steps"], key=str) != sorted(str(x) for x in range(3, 11)):
                problems.append(f"{os.path.basename(sp)}: steps {sorted(s['steps'])}, not 3 to 10")
            if s.get("schema") != SUMMARY_SCHEMA:
                problems.append(f"{os.path.basename(sp)}: schema {s.get('schema')!r}")
            if s.get("run") != run:
                problems.append(f"{os.path.basename(sp)}: run {s.get('run')!r}, not {run}")
            for st, v in (s.get("steps") or {}).items():
                if not (isinstance(v, dict) and v.get("status") in ("green", "red", "incomplete", "not run")
                        and isinstance(v.get("attempts"), list)):
                    problems.append(f"{os.path.basename(sp)}: step {st}")
        elif s is not None:
            problems.append(f"{os.path.basename(sp)}: not an object")
    return problems, len(recs)


def report_validation(problems, n):
    if problems:
        for p in problems:
            print(p)
        print(f"run data: {len(problems)} problem(s): stop")
        return 1
    print(f"run data: ok ({n} records)")
    return 0


# ---------------------------------------------------------------------------------------------------------------------
# commands

def cmd_finish(a):
    cdir, jsonl = a.dir, os.path.join(a.dir, "run.jsonl")
    if not os.path.exists(os.path.join(cdir, "00-start.txt")):
        print(f"run data: no {cdir}/00-start.txt (step 3 did not run): stop")
        return 1
    try:
        start = iso_of_utc_line(read_or_none(os.path.join(cdir, "00-start.txt")))
        end = iso_of_utc_line(read_or_none(os.path.join(cdir, "99-end.txt")))
        ctx = {"run": a.run, "source": "live"}

        def recorded(recs):
            # once; again only when the last one had no end and the run's end file now exists
            ends = [r for r in recs if isinstance(r, dict) and r.get("kind") == "run-end"]
            return bool(ends) and (ends[-1].get("end") is not None or end is None)
        append(jsonl, [make(ctx, "run-end", {"start": start, "end": end, "duration_s": seconds_between(start, end)},
                            int(a.step) if a.step not in (None, "") else None)], recorded)
        sp = write_summary(jsonl, a.captures)
    except Exception as e:  # a summary that cannot be written is a problem to report, not a traceback
        print(f"run data: summary failed ({e!r}): stop")
        return 1
    print(f"summary: {sp}")
    return report_validation(*validate(jsonl))


def cmd_summary(a):
    try:
        print(f"summary: {write_summary(a.jsonl, a.captures)}")
    except Exception as e:
        print(f"run data: summary failed ({e!r}): stop")
        return 1
    return 0


def cmd_validate(a):
    p = a.path
    if os.path.isdir(p):
        p = os.path.join(p, "run.jsonl")
    return report_validation(*validate(p))


def cmd_from_outputs(a):
    cdir = os.path.abspath(a.run_dir)
    if not os.path.isdir(cdir):
        print(f"from-outputs: no directory {cdir}: stop")
        return 1
    if not os.path.exists(os.path.join(cdir, "00-start.txt")):
        print(f"from-outputs: {cdir} has no 00-start.txt, not the outputs of a run: stop")
        return 1
    out = os.path.abspath(a.out or cdir)
    os.makedirs(out, exist_ok=True)
    ctx, recs = outputs_records(cdir, a.captures_dir)
    jsonl = os.path.join(out, "run.jsonl")
    # run.jsonl only when no live recording can write to it: in the run's own directory, once the run is over; and
    # only when it is new or was written by from-outputs (checked and rewritten under the lock the recording takes)
    if os.path.realpath(out) == os.path.realpath(cdir) and not os.path.exists(os.path.join(cdir, "99-end.txt")):
        jsonl = os.path.join(out, "run-from-outputs.jsonl")
    else:
        fd = os.open(jsonl, os.O_RDWR | os.O_CREAT, 0o644)
        try:
            fcntl.flock(fd, fcntl.LOCK_EX)
            old, bad = load_records(jsonl)
            if bad or any(not isinstance(r, dict) or r.get("source") != "outputs" for r in old):
                jsonl = os.path.join(out, "run-from-outputs.jsonl")
            else:
                os.ftruncate(fd, 0)
                os.lseek(fd, 0, os.SEEK_SET)
                data = "".join(json.dumps(r, separators=(",", ":"), ensure_ascii=False) + "\n"
                               for r in recs).encode("utf-8")
                while data:
                    data = data[os.write(fd, data):]
        finally:
            os.close(fd)
    if jsonl.endswith("run-from-outputs.jsonl"):
        write_records_file(jsonl, recs)
    s = summarize(recs, cdir, os.path.abspath(a.captures_dir))
    sp = summary_path_of(jsonl)
    write_summary_file(sp, s)
    print(f"run data from outputs: {len(recs)} records in {jsonl}; summary in {sp}")
    if not ctx["captures"]:
        print(f"the lab's captures directory {a.captures_dir} is missing: no preflight, gate or canary data")
    return 0


def main(argv):
    p = argparse.ArgumentParser(prog="run-data.py", description=__doc__.split("\n")[0])
    sub = p.add_subparsers(dest="cmd", required=True)
    r = sub.add_parser("record")
    r.add_argument("--dir", required=True)
    r.add_argument("--run", required=True)
    r.add_argument("--step")
    r.add_argument("--captures")
    r.add_argument("kind")
    for o in ("name", "file", "min", "exit", "event", "report", "playbook", "started", "args", "text", "release",
              "topology", "prefix", "subnet", "lab", "layout", "vm-size", "internode-tls", "saved", "kept-as",
              "time"):
        r.add_argument("--" + o)
    for o in ("nodes", "vm-mb", "tools-mb"):
        r.add_argument("--" + o, type=int)
    f = sub.add_parser("finish")
    f.add_argument("--dir", required=True)
    f.add_argument("--run", required=True)
    f.add_argument("--step")
    f.add_argument("--captures")
    s = sub.add_parser("summary")
    s.add_argument("jsonl")
    s.add_argument("--captures")
    v = sub.add_parser("validate")
    v.add_argument("path")
    o = sub.add_parser("from-outputs")
    o.add_argument("run_dir")
    o.add_argument("captures_dir")
    o.add_argument("--out")
    a = p.parse_args(argv)
    if a.cmd == "record":
        try:
            return cmd_record(a)
        except Exception:  # noqa: BLE001 (record never fails)
            return 0
    return {"finish": cmd_finish, "summary": cmd_summary, "validate": cmd_validate,
            "from-outputs": cmd_from_outputs}[a.cmd](a)


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
