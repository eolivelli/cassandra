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

"""The visual report of one run of the skill lab-dse-hcd-upgrade: a directory of static HTML pages.

Python 3.10 or later, standard library only. It reads the run data of the sibling skill (run-data.py, imported, not
copied: its parsers, its schema and its summary) and writes nothing but the report, and the rebuilt run data of a run
that has no run.jsonl.

Subcommands:

  build <run dir C> [--captures D] [--force]
      writes C/report/: index.html, step-03.html … step-10.html and about.html. The data: C/run.jsonl when it exists
      (left as it is), else the run data rebuilt from the run's files by run-data.py's from-outputs parsers into
      C/run-from-outputs.jsonl and C/summary-from-outputs.json (never C/run.jsonl); the summary is computed again by
      run-data.py (the same function as step 10's rundata), with the captures directory used here. D is the lab's
      captures directory (the parent of <tag>, <tag>-preflight, <tag>-repair); by default the captures/ directory of
      the lab of this checkout when it holds the run's tag, else the one the run's start record names when it holds
      it, else this checkout's (the run then lacks them). A C/report that exists is refused, unless --force, which
      keeps it as C/report.old-<n> (the three latest are kept, older ones removed; so are the temporary directories of
      builds that were killed). Prints one line, "report: <C>/report/index.html, <n> pages, run <status>", or a
      line ending in "stop" (exit status 1).
  check <run dir C, or its report directory>
      checks a report: every page parses (its tags balance), every link inside the report and every link to a raw file
      resolves, no link and no CSS url() or @import leaves the machine, every step 3 to 10 has a page linked from
      index.html, and no page's text or attribute values say None, NaN or undefined. Prints "report check: ok (<n>
      pages, <m> links)", or each problem on a line and then "report check: <k> problem(s): stop" (exit status 1).
  selftest
      runs the script's own cases (the masking of secrets, the times, the VM size line, the checks of a page); prints
      "report self-test: ok (<n> cases)", or each failed case and a line ending in "stop".

The pages are self-contained: inline CSS and inline SVG, no JavaScript, no font or file from the network; they open from
file:// on a machine without network. They link to the run's raw files by relative paths (into C and into the captures
directory), and copy none of them: they show the parsed values, the long blocks' command files and the lines the blocks
printed, with anything that looks like a password masked.
"""

import argparse
import datetime
import glob
import html
import html.parser
import importlib.util
import json
import os
import re
import shutil
import sys
import urllib.parse

GENERATOR = "lab-demo-report/1"
HERE = os.path.dirname(os.path.abspath(__file__))
MAIN_SKILL = os.path.join(HERE, "..", "lab-dse-hcd-upgrade")
CHECKOUT_CAPTURES = os.path.normpath(os.path.join(HERE, "..", "..", "..", "docs", "dse-to-cc5", "lab", "captures"))
STEPS = list(range(3, 11))
PAGES = ["index.html"] + [f"step-{s:02d}.html" for s in STEPS] + ["about.html"]


def load_run_data():
    path = os.path.join(MAIN_SKILL, "run-data.py")
    spec = importlib.util.spec_from_file_location("lab_run_data", path)
    mod = importlib.util.module_from_spec(spec)
    sys.dont_write_bytecode = True  # no __pycache__ in the other skill's directory
    spec.loader.exec_module(mod)
    return mod


# ---------------------------------------------------------------------------------------------------------------------
# what each step does (from the skill's SKILL.md, in plain words)

STEP_TITLES = {
    3: "The two tarballs",
    4: "Destroy the current lab; host checks",
    5: "The DSE cluster",
    6: "Before the first node (runbook section 1)",
    7: "The upgrade (runbook section 3), under the canary",
    8: "HCD 2.0 verified",
    9: "Finalize: the switch to UPGRADING (runbook section 5)",
    10: "Report",
}
STEP_TEXT = {
    3: "Checks the DSE tarball and the HCD 2.0 tarball before anything is destroyed: their sha256, and the files the "
       "lab installs and the runbook runs from the HCD 2.0 tarball. It records the run's start time.",
    4: "Checks the host's VPNs, destroys every VM of this checkout's lab, then checks that the lab's subnet is free, "
       "runs the lab's host check, and checks the free memory and that no container runs.",
    5: "Creates the VMs and deploys a DSE cluster, then checks the ring, OOM kills, network and memory. Then it loads "
       "the data set and counts every table at ALL: every later count must give the same.",
    6: "The runbook's preparation: the preflight inspection on every DSE node and its aggregate, the quick check of "
       "the build and the DSE schema version, then NodeSync off and the full repair, node by node.",
    7: "Starts the canary, which writes and reads through every node all the time, then upgrades every node in place "
       "to HCD 2.0 with storage_compatibility_mode DSE_6_8 or DSE_6_9 (the mode of the DSE release), one at a time, "
       "each followed by a gate (the ring, the counts at ALL and the canary). Since the static column digest check "
       "exists, a run also reads, before the first node and in each gate, selections of some static columns through "
       "both products (a digest mismatch is reported, not judged).",
    8: "Checks the cluster on HCD 2.0: every node runs it and sees every node UN, its main class, its compatibility "
       "mode (DSE_6_8 or DSE_6_9), the row counts as in step 5, the canary since the upgrade began, and OOM kills.",
    9: "Restarts every node with storage_compatibility_mode: UPGRADING, one at a time, each gated, then a full repair "
       "and the check that each node filled the permissions index by itself: there is no way back to DSE, nor to the "
       "mode of the DSE release, after it. The final checks stop the canary and count the rows again.",
    10: "Records the run's end, writes the summary of the run data and checks it, then builds and checks this report; "
        "then the collector reports to the user.",
}
STEP_SHORT = {3: "The two tarballs", 4: "Destroy, host checks", 5: "The DSE cluster", 6: "Before the first node",
              7: "The upgrade", 8: "HCD 2.0 verified", 9: "The switch to UPGRADING", 10: "Report"}
# a run from DSE 5.1 (its release 5.1.<n>): the steps whose text differs (step 9 is STEP_TEXT's)
STEP_TEXT_DSE51 = {
    6: "The runbook's preparation for DSE 5.1: Thrift off and every sstable at big me, node by node, then the "
       "preflight inspection on every DSE node and its aggregate, the quick check of the build and the DSE schema "
       "version, then the full repair, node by node.",
    7: "Starts the canary, which writes and reads through every node all the time, then upgrades the first node in "
       "place to HCD 2.0 with storage_compatibility_mode DSE_5_1, checks the mixed cluster (reads and writes through "
       "both products, conditional updates, counters, batches, the refusals of the mode), rolls that node back to "
       "DSE 5.1, then upgrades every node, one at a time, each followed by a gate (the ring, the counts at ALL and the "
       "canary).",
    8: "Checks the cluster on HCD 2.0: every node runs it and sees every node UN, its main class, its compatibility "
       "mode DSE_5_1, the row counts as in step 5, the canary since the upgrade began, and OOM kills.",
}
# a run of one setting that ended with the switch to HCD_1 (its checkpoint of step 9 records HCD_1): its text of step 9
STEP_TEXT_HCD1 = {
    9: "Restarts every node with storage_compatibility_mode: HCD_1, one at a time, each gated, then a full repair and "
       "the check that each node filled the permissions index by itself: there is no way back to DSE after it. The "
       "final checks stop the canary and count the rows again.",
}
# a run made with a build of two settings, whose compatstatus printed "Internode compatibility mode" (internode mode
# DSE_6 with storage mode HCD_1, or DSE_5_1 with DSE_5_1, and NONE at the end): its texts of steps 7 to 9 and its
# expected states
STEP_TEXT_TWO_SETTINGS = {
    7: "Starts the canary, which writes and reads through every node all the time, then upgrades every node in place "
       "to HCD 2.0 with internode_compatibility_mode: DSE_6, one at a time, each followed by a gate (the ring, the "
       "counts at ALL and the canary). Since the static column digest check exists, a run also reads, before the "
       "first node and in each gate, selections of some static columns through both products (a digest mismatch is "
       "reported, not judged).",
    8: "Checks the cluster on HCD 2.0: every node runs it and sees every node UN, its main class, its compatibility "
       "mode DSE_6, the row counts as in step 5, the canary since the upgrade began, and OOM kills.",
    9: "Restarts every node with internode_compatibility_mode: NONE, one at a time, each gated, then a full repair and "
       "the rebuild of the permissions index: there is no way back to DSE after it. The final checks stop the canary "
       "and count the rows again.",
}
STEP_TEXT_DSE51_TWO_SETTINGS = {
    7: "Starts the canary, which writes and reads through every node all the time, then upgrades the first node in "
       "place to HCD 2.0 with internode_compatibility_mode and storage_compatibility_mode DSE_5_1, checks the mixed "
       "cluster (reads and writes through both products, conditional updates, counters, batches, the refusals of the "
       "mode), rolls that node back to DSE 5.1, then upgrades every node, one at a time, each followed by a gate (the "
       "ring, the counts at ALL and the canary).",
    8: "Checks the cluster on HCD 2.0: every node runs it and sees every node UN, its main class, its compatibility "
       "modes DSE_5_1, the row counts as in step 5, the canary since the upgrade began, and OOM kills.",
    9: "Restarts every node with internode_compatibility_mode: NONE and storage_compatibility_mode: HCD_1, one at a "
       "time, each gated, then a full repair and the rebuild of the permissions index: there is no way back to DSE "
       "after it. The final checks stop the canary and count the rows again.",
}
EXPECTED_STORAGE_DSE51_TWO_SETTINGS = {"8": "DSE_5_1", "9": "HCD_1"}
MODE_STATES = ("cc5/DSE_6_8", "cc5/DSE_6_9", "cc5/DSE_5_1", "cc5/DSE_6")
OUT_OF_MODE_STATES = ("cc5/UPGRADING", "cc5/HCD_1", "cc5/NONE")


def source_mode(run):
    """The source family of the run's DSE release: DSE_5_1 for DSE 5.1 (its release 5.1.<n>, or, when the release
    was not recorded, its tag demo-51<n>-…), DSE_6 otherwise"""
    release = str((getattr(run, "settings", None) or {}).get("release") or "")
    if release:
        return "DSE_5_1" if release.startswith("5.1.") else "DSE_6"
    return "DSE_5_1" if str(getattr(run, "tag", "") or "").startswith("demo-51") else "DSE_6"


def storage_mode(run):
    """The storage mode of the run's DSE release (DSE_6_8, DSE_6_9 or DSE_5_1; from its tag demo-<digits>-… when the
    release was not recorded), None when neither says"""
    release = str((getattr(run, "settings", None) or {}).get("release") or "")
    digits = release.replace(".", "")[:2] if release else str(getattr(run, "tag", "") or "")[5:7]
    return {"68": "DSE_6_8", "69": "DSE_6_9", "51": "DSE_5_1"}.get(digits)


def two_settings(run):
    """Whether the run's compatibility records come from a build that printed "Internode compatibility mode" (a node
    of a checkpoint has an internode mode)"""
    cps = (getattr(run, "summary", None) or {}).get("checkpoints") or {}
    return any(x.get("internode") for c in cps.values() for x in ((c or {}).get("nodes") or {}).values()
               if isinstance(x, dict))


def end_mode(run):
    """The mode every node runs after step 9: NONE for a run of two settings (its internode mode), HCD_1 for a run of
    one setting whose checkpoint of step 9 records HCD_1 (the earlier end of the upgrade), UPGRADING otherwise"""
    if two_settings(run):
        return "NONE"
    cps = (getattr(run, "summary", None) or {}).get("checkpoints") or {}
    nodes = ((cps.get("9") or {}).get("nodes") or {}).values()
    return "HCD_1" if any(isinstance(x, dict) and x.get("storage") == "HCD_1" for x in nodes) else "UPGRADING"


def step_title(run, s, titles=None):
    """The title of step s (STEP_SHORT's with titles=STEP_SHORT): step 9 names the run's end, HCD_1 for the runs that
    ended in HCD_1 or NONE (the earlier end of the upgrade, as their reports named it)"""
    title = (titles or STEP_TITLES)[s]
    return title.replace("UPGRADING", "HCD_1") if s == 9 and end_mode(run) != "UPGRADING" else title


def step_text(run, s):
    dse51 = source_mode(run) == "DSE_5_1"
    if two_settings(run):
        texts = STEP_TEXT_DSE51_TWO_SETTINGS if dse51 else STEP_TEXT_TWO_SETTINGS
        if s in texts:
            return texts[s]
    if s in STEP_TEXT_HCD1 and end_mode(run) == "HCD_1":
        return STEP_TEXT_HCD1[s]
    return STEP_TEXT_DSE51.get(s, STEP_TEXT[s]) if dse51 else STEP_TEXT[s]


def mode_label(run):
    """The mode of step 8 as the run's checkpoints name it"""
    if two_settings(run):
        return source_mode(run)
    return storage_mode(run) or "DSE_6_8 or DSE_6_9"


def expected_state(run):
    """{checkpoint: the state every node must be in}; no entry for step 8 when the release is not known"""
    if two_settings(run):
        return {"5": "dse", "8": f"cc5/{source_mode(run)}", "9": "cc5/NONE"}
    mode = storage_mode(run)
    return {"5": "dse", "9": f"cc5/{end_mode(run)}", **({"8": f"cc5/{mode}"} if mode else {})}


def expected_storage(run):
    """{checkpoint: the storage mode every node must show besides its state}: DSE 5.1 runs of two settings only"""
    return EXPECTED_STORAGE_DSE51_TWO_SETTINGS if two_settings(run) and source_mode(run) == "DSE_5_1" else {}


def checkpoint_labels(run):
    return {"5": ("After step 5", "DSE"), "8": ("After step 8", f"HCD 2.0, {mode_label(run)}"),
            "9": ("After step 9", "HCD 2.0, " + end_mode(run))}


DSE51_PART = re.compile(r"^\*\*With DSE 5\.1\*\*", re.M)


def split_dse51(step_text):
    """The text of a step of SKILL.md without and with its DSE 5.1 part (from the paragraph that starts with
    '**With DSE 5.1**' to the end of the step; '' when it has none)"""
    m = DSE51_PART.search(step_text)
    return (step_text, "") if not m else (step_text[:m.start()], step_text[m.start():])


# the blocks of DSE 6's part of a step that a DSE 5.1 run runs too (the canary's start, the rerun of the upgrade)
SHARED_BLOCKS = re.compile(r"\blong (07-canary|07-upgrade-rerun)\b")


def skill_blocks(mode="DSE_6"):
    """{step: [shell blocks]} as the skill of this checkout writes them (its ``` blocks under '## Step <n>'): for a run
    of mode DSE_6 the blocks before a step's DSE 5.1 part; for DSE_5_1, where the step has one, the blocks of that
    part, after those of the other part it runs too (SHARED_BLOCKS)"""
    try:
        with open(os.path.join(MAIN_SKILL, "SKILL.md"), encoding="utf-8") as f:
            text = f.read()
    except OSError:
        return {}
    out = {}
    for m in re.finditer(r"^## Step (\d+) [^\n]*\n(.*?)(?=^## |\Z)", text, re.M | re.S):
        common, dse51 = split_dse51(m.group(2))
        blocks = re.findall(r"^```\n(.*?)^```", common, re.M | re.S)
        if mode == "DSE_5_1" and dse51:
            blocks = [b for b in blocks if SHARED_BLOCKS.search(b)] + re.findall(r"^```\n(.*?)^```", dse51, re.M | re.S)
        out[int(m.group(1))] = blocks
    return out


# ---------------------------------------------------------------------------------------------------------------------
# small helpers

def esc(x):
    """Every value from the data goes through here"""
    return html.escape("" if x is None else str(x), quote=True)


def vm_text(st):
    """The VMs of the settings: the VM size (small or large; none when the run data does not give it) and their
    memory (none when not recorded)"""
    sizes = None
    if st.get("vm_mb") is not None or st.get("tools_mb") is not None:
        mb = [f"{val(st.get(k))} MB" if st.get(k) is not None else val(None) for k in ("vm_mb", "tools_mb")]
        sizes = f"node VMs {mb[0]}, tools VM {mb[1]}"
    if st.get("vm_size"):
        return f"{st['vm_size']}: {sizes}" if sizes else st["vm_size"]
    return sizes or val(None)


def val(x, missing="not recorded"):
    if x is None or x == "":
        return missing
    if isinstance(x, bool):
        return "yes" if x else "no"
    if isinstance(x, int):
        return f"{x:,}"
    if isinstance(x, float):
        if x != x:  # NaN
            return missing
        return f"{x:,.1f}"
    return str(x)


def epoch(iso):
    """'2026-10-25T20:10:48Z' (a fraction of a second and an offset are accepted, the fraction dropped) -> seconds"""
    m = re.match(r"^(\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d)(?:\.\d+)?(Z|[+-]\d\d:\d\d)?$", iso or "") \
        if isinstance(iso, str) else None
    if not m:
        return None
    try:
        return datetime.datetime.fromisoformat(m.group(1) + ("+00:00" if m.group(2) in (None, "Z")
                                                             else m.group(2))).timestamp()
    except ValueError:
        return None


def hms(t):
    return datetime.datetime.fromtimestamp(t, datetime.timezone.utc).strftime("%H:%M:%S")


def hm(t):
    return datetime.datetime.fromtimestamp(t, datetime.timezone.utc).strftime("%H:%M")


def clock(iso):
    t = epoch(iso)
    return hms(t) if t is not None else "not recorded"


def stamp(iso):
    t = epoch(iso)
    if t is None:
        return "not recorded"
    return datetime.datetime.fromtimestamp(t, datetime.timezone.utc).strftime("%Y-%m-%d %H:%M:%S UTC")


def dur(s):
    if s is None:
        return "not recorded"
    s = int(round(s))
    if s < 60:
        return f"{s} s"
    if s < 3600:
        return f"{s // 60} min {s % 60:02d} s"
    return f"{s // 3600} h {(s % 3600) // 60:02d} min"


def short_dur(s):
    s = int(round(s))
    return f"{s} s" if s < 60 else f"{s // 60}m {s % 60:02d}s"


SECRET_KEY = r"(?:\w*(?:password|passwd|secret)\w*|(?:auth|access|api|bearer)_?token)"
SECRET_VALUE = r"(?:\"[^\"]*\"|'[^']*'|[^\s,\"']+)"


def mask(text):
    """The lines a block printed or ran, with anything that looks like a secret masked: the value of a key=value or
    key: value whose key names a password, a secret or an auth token, and the value of --password, -pw, and the -p
    of a cqlsh or dsetool command"""
    text = re.sub(rf"(?i)\b({SECRET_KEY}[\"']?)(\s*[:=]\s*)(?!Not defined)({SECRET_VALUE})", r"\1\2(masked)", text)
    text = re.sub(rf"(?i)(--password\s+|--passwd\s+|-pw\s+)({SECRET_VALUE})", r"\1(masked)", text)
    # -p of cqlsh and dsetool (their password), in the same command, before or after -u; not nodetool's -p (the JMX
    # port, its password is -pw), nor the -p of another command on the line
    gap = r"""(?:"[^"\n]*"|'[^'\n]*'|[^;&|\n"'])*?"""  # quoted strings, or anything but a command separator
    return re.sub(rf"(?im)(\b(?:cqlsh|dsetool)\b{gap}\s-p\s+)({SECRET_VALUE})", r"\1(masked)", text)


MASK_CASES = [  # (text, masked): the self-test of mask
    ("cqlsh -u dseadmin -p s3cret host", "cqlsh -u dseadmin -p (masked) host"),
    ("x password=abc, y", "x password=(masked), y"),
    ('keystore_password: "a b c" next', "keystore_password: (masked) next"),
    ("nodetool --password 'p w' status", "nodetool --password (masked) status"),
    ("auth_token=xyz", "auth_token=(masked)"),
    ("Graphics Password:  Not defined", "Graphics Password:  Not defined"),
    ("Assert the DSE keystore password is set", "Assert the DSE keystore password is set"),
    ("num_tokens: 16", "num_tokens: 16"),
    ("Tokens: 16", "Tokens: 16"),
    ("mkdir -p $C", "mkdir -p $C"),
    ('"password": "abc", "user": "x"', '"password": (masked), "user": "x"'),
    ("cqlsh -p s3cret -u cassandra host", "cqlsh -p (masked) -u cassandra host"),
    ("jmx_password=a;b next", "jmx_password=(masked) next"),
    ("dsetool -u admin -p pw status", "dsetool -u admin -p (masked) status"),
    ('cqlsh -e "select 1; " -u x -p pw', 'cqlsh -e "select 1; " -u x -p (masked)'),
    ("nodetool -h 127.0.0.1 -p 7199 status", "nodetool -h 127.0.0.1 -p 7199 status"),
    ("nodetool flush && mkdir -p /x", "nodetool flush && mkdir -p /x"),
    ("cqlsh -e 'x' host; ssh -p 2222 h", "cqlsh -e 'x' host; ssh -p 2222 h"),
    ("nodetool -u admin -pw secret1 status", "nodetool -u admin -pw (masked) status"),
]


def read_text(path, limit=400):
    try:
        with open(path, encoding="utf-8", errors="replace") as f:
            lines = f.read().splitlines()
    except OSError:
        return None
    more = len(lines) - limit
    text = "\n".join(lines[:limit])
    if more > 0:
        text += f"\n… {more} more line(s) in the file"
    return mask(text)


def nice_step(span, candidates):
    for c in candidates:
        if span / c <= 9:
            return c
    return candidates[-1]


def nice_ticks(vmax, n=5):
    if vmax <= 0:
        return [0, 1]
    raw = vmax / n
    mag = 10 ** len(str(int(raw))) / 10 if raw >= 1 else 1
    for m in (1, 2, 2.5, 5, 10):
        step = m * mag
        if vmax / step <= n:
            break
    step = max(1, int(step))
    top = step * (int(vmax / step) + (0 if vmax % step == 0 else 1))
    return list(range(0, int(top) + 1, step))


# ---------------------------------------------------------------------------------------------------------------------
# icons and chips (status is never shown by colour alone: an icon and a word come with it)

ICON = {
    "good": '<svg class="ic" viewBox="0 0 16 16" aria-hidden="true"><circle cx="8" cy="8" r="7.2"/>'
            '<path d="M4.6 8.3l2.3 2.3 4.6-4.9" fill="none" stroke-width="1.9"/></svg>',
    "bad": '<svg class="ic" viewBox="0 0 16 16" aria-hidden="true"><circle cx="8" cy="8" r="7.2"/>'
           '<path d="M5.3 5.3l5.4 5.4M10.7 5.3l-5.4 5.4" fill="none" stroke-width="1.9"/></svg>',
    "warn": '<svg class="ic" viewBox="0 0 16 16" aria-hidden="true"><circle cx="8" cy="8" r="7.2"/>'
            '<path d="M8 4v5.2M8 11.2v.9" fill="none" stroke-width="1.9"/></svg>',
    "none": '<svg class="ic" viewBox="0 0 16 16" aria-hidden="true"><circle cx="8" cy="8" r="7.2"/>'
            '<path d="M4.8 8h6.4" fill="none" stroke-width="1.9"/></svg>',
    "info": '<svg class="ic" viewBox="0 0 16 16" aria-hidden="true"><circle cx="8" cy="8" r="7.2"/>'
            '<path d="M8 7v4.6M8 4.4v.9" fill="none" stroke-width="1.9"/></svg>',
}
TONE = {"green": "good", "ok": "good", "GREEN": "good", "READY": "good", "unchanged": "good",
        "red": "bad", "not ok": "bad", "RED": "bad", "died": "bad", "BLOCKED": "bad", "NOT READY": "bad",
        "changed": "bad",
        "incomplete": "warn", "unfinished": "warn", "no end": "warn",
        "not run": "none", "not recorded": "none", "info": "info"}


def chip(label, tone=None, big=False):
    tone = tone or TONE.get(label, "info")
    return (f'<span class="chip t-{tone}{" big" if big else ""}">{ICON[tone]}'
            f'<span>{esc(label)}</span></span>')


# ---------------------------------------------------------------------------------------------------------------------
# the run: its records, summary and the lab's own files

class Run:
    def __init__(self, rd, cdir, captures_arg):
        self.rd = rd
        self.dir = os.path.abspath(cdir)
        self.tag = os.path.basename(os.path.normpath(self.dir))
        self.report_dir = os.path.join(self.dir, "report")
        live = os.path.join(self.dir, "run.jsonl")
        records = None
        start_captures = None
        self.bad_lines = []
        if os.path.exists(live):
            records, self.bad_lines = rd.load_records(live)
            self.data_file = "run.jsonl"
            for r in records:
                if isinstance(r, dict) and r.get("kind") == "run-start" and isinstance(r.get("captures"), str):
                    start_captures = r["captures"]
        self.captures, self.captures_how = self.pick_captures(captures_arg, start_captures)
        if records is None:
            _, records = rd.outputs_records(self.dir, self.captures)
            self.data_file = "run-from-outputs.jsonl"
            self.write_from_outputs(records)
        self.records = records
        self.summary = rd.summarize(records, self.dir, self.captures)
        self.run, self.recs, self.skipped = rd.usable_records(records, self.dir)
        self.by_step = rd.records_by_step(self.recs)
        # the summary's source is "mixed" when no record is usable: then none
        self.source = (self.summary.get("source") or "outputs") if self.recs else "none"
        self.problems = list(self.summary.get("problems") or []) + (
            [f"{self.data_file}: {len(self.bad_lines)} line(s) not JSON, left out (a line half written, or a broken "
             f"file): {'; '.join(self.bad_lines[:3])}"] if self.bad_lines else [])
        self.settings = self.summary.get("settings") or {}
        self.status = self.summary.get("status") or "incomplete"
        steps = self.summary.get("steps") or {}
        self.times_kept = any((steps.get(str(s)) or {}).get("start") for s in STEPS)
        self.files = sorted(f for f in os.listdir(self.dir) if os.path.isfile(os.path.join(self.dir, f)))
        self.cap_run = os.path.join(self.captures, self.tag) if self.captures else None
        self.cap_found = bool(self.captures) and any(os.path.isdir(os.path.join(self.captures, self.tag + x))
                                                     for x in ("", "-preflight", "-repair"))
        self.load_canary()

    def pick_captures(self, arg, from_start):
        if arg:
            return os.path.abspath(arg), "given with --captures"

        def holds(d):
            return d and os.path.isdir(d) and any(os.path.isdir(os.path.join(d, self.tag + x))
                                                  for x in ("", "-preflight", "-repair"))
        if holds(CHECKOUT_CAPTURES):
            return CHECKOUT_CAPTURES, "the captures directory of this checkout's lab, which holds the run's tag"
        if holds(from_start):
            return os.path.abspath(from_start), "the captures directory the run's start record names"
        if os.path.isdir(CHECKOUT_CAPTURES):
            return CHECKOUT_CAPTURES, "the captures directory of this checkout's lab; it does not hold the run's tag"
        return None, "none found (no captures directory in this checkout)"

    def write_from_outputs(self, records):
        rd = self.rd
        jsonl = os.path.join(self.dir, "run-from-outputs.jsonl")
        rd.write_records_file(jsonl, records)
        rd.write_summary_file(rd.summary_path_of(jsonl), rd.summarize(records, self.dir, self.captures))

    def load_canary(self):
        rd = self.rd
        self.events, self.status_json, self.reports = [], None, []
        if not self.cap_run or not os.path.isdir(self.cap_run):
            return
        ev = os.path.join(self.cap_run, "canary-events.jsonl")
        if os.path.exists(ev):
            with open(ev, encoding="utf-8", errors="replace") as f:
                for line in f:
                    try:
                        e = json.loads(line)
                    except ValueError:
                        continue
                    if isinstance(e, dict) and epoch(e.get("time")) is not None:
                        self.events.append(e)
        st = os.path.join(self.cap_run, "canary-status.json")
        if os.path.exists(st):
            try:
                with open(st, encoding="utf-8") as f:
                    self.status_json = json.load(f)
            except (OSError, ValueError):
                self.status_json = None
        # DSE 5.1 runs: the gates of the first node's upgrade are in <tag>-first
        first = self.cap_run + "-first"
        for f in sorted(glob.glob(os.path.join(glob.escape(self.cap_run), "canary-*.txt"))) + \
                sorted(glob.glob(os.path.join(glob.escape(first), "canary-*.txt"))):
            text = rd.read_or_none(f) or ""
            t = rd.parse_canary_times(text)
            t.update({"file": os.path.relpath(f, self.captures), "report": rd.parse_canary_report(text)})
            self.reports.append(t)

    def in_order(self, recs):
        """The records as they are, or, when the files lost their times (the file names order them), each long
        block's start put before its end"""
        if self.times_kept:
            return list(recs)
        pos = {}
        for i, r in enumerate(recs):
            if r.get("kind") == "block":
                pos.setdefault((r.get("name"), r.get("attempt")), i)
        key = [pos[(r.get("name"), r.get("attempt"))] - 0.5 if r.get("kind") == "block" and r.get("event") == "started"
               else i for i, r in enumerate(recs)]
        return [r for _, r in sorted(zip(key, recs), key=lambda kr: kr[0])]

    def t(self, iso):
        """A record's time as a clock, or "not kept" when the run's files lost their times (a copy's times)"""
        return clock(iso) if self.times_kept else "not kept"

    # links, relative to the report directory
    def link_run(self, name):
        return "../" + urllib.parse.quote(name)

    def link_cap(self, relpath):
        if not self.captures:
            return None
        p = os.path.join(self.captures, relpath)
        return urllib.parse.quote(os.path.relpath(p, self.report_dir))

    def cap_exists(self, relpath):
        return bool(self.captures) and os.path.exists(os.path.join(self.captures, relpath))


# ---------------------------------------------------------------------------------------------------------------------
# the page frame

CSS = """
:root{--bg:#f6f6f3;--card:#ffffff;--ink:#121211;--ink2:#4f4e4a;--muted:#6b6a65;--line:#e2e1dc;--line2:#efeee9;
--good:#0ca30c;--good-ink:#0b6b12;--good-bg:#e8f5e6;--bad:#d03b3b;--bad-ink:#a3242a;--bad-bg:#fbeaea;
--warn:#e09a00;--warn-ink:#7d5200;--warn-bg:#fdf3dc;--none:#8b8a84;--none-ink:#55544f;--none-bg:#eeede8;
--info:#2a78d6;--info-ink:#1c5cab;--info-bg:#e7f0fb;--s1:#2a78d6;--dse:#2a78d6;--d6:#6250d6;--nonem:#1baf7a;
--down:#eb6834;--schema:#d55181;--grid:#e9e8e3;--code:#f3f2ee;--focus:#1c5cab}
@media (prefers-color-scheme:dark){:root{--bg:#121211;--card:#1b1b1a;--ink:#f0efec;--ink2:#c3c2b7;--muted:#9a998f;
--line:#34332f;--line2:#282725;--good:#22b322;--good-ink:#7fdc7a;--good-bg:#173019;--bad:#e05252;--bad-ink:#f39a9a;
--bad-bg:#3a1c1c;--warn:#fab219;--warn-ink:#f7cf73;--warn-bg:#3a2e12;--none:#8b8a84;--none-ink:#c3c2b7;
--none-bg:#2a2a28;--info:#3987e5;--info-ink:#8dbbf1;--info-bg:#17273b;--s1:#3987e5;--dse:#3987e5;--d6:#9085e9;
--nonem:#199e70;--down:#d95926;--schema:#e87ba4;--grid:#2b2a28;--code:#222220;--focus:#8dbbf1}}
*{box-sizing:border-box}
html{-webkit-text-size-adjust:100%}
body{margin:0;background:var(--bg);color:var(--ink);font:15px/1.5 system-ui,-apple-system,"Segoe UI",Roboto,
"Helvetica Neue",Arial,sans-serif}
a{color:var(--info-ink)}
a:focus-visible{outline:2px solid var(--focus);outline-offset:2px}
header.top{background:var(--card);border-bottom:1px solid var(--line)}
.wrap{max-width:1160px;margin:0 auto;padding:0 24px}
header.top .wrap{display:flex;flex-wrap:wrap;align-items:baseline;gap:6px 20px;padding-top:14px;padding-bottom:12px}
.brand{font-weight:650;letter-spacing:.01em}
.brand small{display:block;font-weight:400;color:var(--muted);font-size:12.5px;font-family:ui-monospace,
"SFMono-Regular",Menlo,Consolas,monospace}
nav.pages{display:flex;flex-wrap:wrap;gap:2px 4px;font-size:13.5px}
nav.pages a{padding:3px 8px;border-radius:6px;text-decoration:none;color:var(--ink2)}
nav.pages a:hover{background:var(--line2)}
nav.pages a[aria-current]{background:var(--info-bg);color:var(--info-ink);font-weight:600}
main{padding:24px 0 48px}
h1{font-size:26px;line-height:1.25;margin:0 0 6px;font-weight:680;letter-spacing:-.01em}
h2{font-size:19px;margin:36px 0 12px;font-weight:650;letter-spacing:-.005em}
h3{font-size:15.5px;margin:22px 0 8px;font-weight:650}
p{margin:0 0 10px}
.lede{color:var(--ink2);max-width:80ch;font-size:15.5px}
.muted{color:var(--muted)}
.card{background:var(--card);border:1px solid var(--line);border-radius:10px;padding:18px 20px;margin:0 0 16px}
.banner{display:grid;grid-template-columns:minmax(220px,300px) 1fr;gap:18px 28px;align-items:start}
.banner .verdict{display:flex;flex-direction:column;gap:10px}
.banner .verdict p{margin:0;color:var(--ink2);font-size:14px}
.facts{display:grid;grid-template-columns:repeat(auto-fill,minmax(150px,1fr));gap:12px 22px;margin:0}
.facts div{min-width:0}
.facts dt{font-size:12px;text-transform:uppercase;letter-spacing:.06em;color:var(--muted);margin:0}
.facts dd{margin:2px 0 0;font-weight:560;overflow-wrap:anywhere}
.chip{display:inline-flex;align-items:center;gap:5px;padding:1px 9px 1px 6px;border-radius:999px;font-size:13px;
font-weight:600;white-space:nowrap;border:1px solid transparent;line-height:1.6}
.chip .ic{width:15px;height:15px;flex:none}
.chip.big{font-size:17px;padding:5px 14px 5px 10px;gap:8px}
.chip.big .ic{width:22px;height:22px}
.t-good{background:var(--good-bg);color:var(--good-ink);border-color:color-mix(in srgb,var(--good) 35%,transparent)}
.t-bad{background:var(--bad-bg);color:var(--bad-ink);border-color:color-mix(in srgb,var(--bad) 40%,transparent)}
.t-warn{background:var(--warn-bg);color:var(--warn-ink);border-color:color-mix(in srgb,var(--warn) 45%,transparent)}
.t-none{background:var(--none-bg);color:var(--none-ink);border-color:var(--line)}
.t-info{background:var(--info-bg);color:var(--info-ink);border-color:color-mix(in srgb,var(--info) 30%,transparent)}
.t-good .ic circle{fill:var(--good)}.t-bad .ic circle{fill:var(--bad)}.t-warn .ic circle{fill:var(--warn)}
.t-none .ic circle{fill:var(--none)}.t-info .ic circle{fill:var(--info)}
.ic path{stroke:#fff;stroke-linecap:round;stroke-linejoin:round}
.t-warn .ic path{stroke:#2b1d00}
ul.problems{margin:6px 0 0;padding-left:20px}
ul.problems li{margin:2px 0;overflow-wrap:anywhere}
.steps{display:grid;grid-template-columns:repeat(auto-fill,minmax(205px,1fr));gap:10px}
.step{display:block;text-decoration:none;color:inherit;background:var(--card);border:1px solid var(--line);
border-left-width:5px;border-radius:9px;padding:10px 12px}
.step:hover{border-color:var(--info)}
.step.t-good{border-left-color:var(--good)}.step.t-bad{border-left-color:var(--bad)}
.step.t-warn{border-left-color:var(--warn)}.step.t-none{border-left-color:var(--none)}
.step .n{font-size:12px;color:var(--muted);text-transform:uppercase;letter-spacing:.06em}
.step .ttl{font-weight:600;margin:1px 0 6px;line-height:1.3}
.step .meta{font-size:12.5px;color:var(--muted);margin-top:6px}
.tablewrap{overflow-x:auto;border:1px solid var(--line);border-radius:9px;background:var(--card)}
table{border-collapse:collapse;width:100%;font-size:13.5px}
th,td{text-align:left;padding:7px 10px;border-bottom:1px solid var(--line2);vertical-align:top}
th{font-size:12px;text-transform:uppercase;letter-spacing:.05em;color:var(--muted);font-weight:600;
background:color-mix(in srgb,var(--card) 70%,var(--bg))}
tr:last-child td{border-bottom:0}
td.num,th.num{text-align:right;font-variant-numeric:tabular-nums}
td.obs{overflow-wrap:anywhere;min-width:260px}
.mono{font-family:ui-monospace,"SFMono-Regular",Menlo,Consolas,monospace;font-size:12.5px}
.matrix td{min-width:190px}
.cell{border-left:4px solid var(--line);padding-left:9px}
.cell.k-dse{border-left-color:var(--dse)}.cell.k-d6{border-left-color:var(--d6)}
.cell.k-none{border-left-color:var(--nonem)}
.cell b{font-weight:640}
.cell .sub{color:var(--ink2);font-size:12.5px}
.chg{color:var(--bad-ink);font-weight:650}
.flow{display:flex;flex-wrap:wrap;align-items:stretch;gap:8px;margin:6px 0 14px;padding:0;list-style:none}
.flow li{display:flex;align-items:center;gap:8px}
.flow .gate{display:block;text-decoration:none;color:inherit;border:1px solid var(--line);background:var(--card);
border-radius:9px;padding:7px 10px;min-width:150px}
.flow .gate:hover{border-color:var(--info)}
.flow .gate .g{font-weight:600;font-size:13.5px;display:block;margin:4px 0 0}
.flow .gate .w{font-size:12px;color:var(--muted)}
.flow .arrow{color:var(--muted);font-size:18px}
.chartwrap{overflow-x:auto}
.chart{width:100%;min-width:760px;height:auto;display:block}
.chart text{fill:var(--ink2);font-size:12px;font-family:system-ui,-apple-system,"Segoe UI",Roboto,Arial,sans-serif}
.chart .lbl{fill:var(--ink);font-weight:600}
.chart .sm{font-size:11px;fill:var(--muted)}
.chart .axis{stroke:var(--muted);stroke-width:1}
.chart .grid{stroke:var(--grid);stroke-width:1}
.chart .lane{fill:var(--line2)}
.chart .b-good{fill:var(--good)}.chart .b-bad{fill:var(--bad)}.chart .b-warn{fill:var(--warn)}
.chart .b-none{fill:var(--none)}.chart .b-info{fill:var(--info)}
.chart .b-block{fill:var(--s1)}
.chart .line{fill:none;stroke:var(--s1);stroke-width:2}
.chart .area{fill:var(--s1);opacity:.12}
.chart .pt{fill:var(--s1);stroke:var(--card);stroke-width:2}
.chart .down{fill:var(--down)}
.chart .downtxt{fill:#fff;font-size:11px;font-weight:600}
.chart .schema{fill:var(--schema);stroke:var(--card);stroke-width:1.5}
.chart .bar{fill:var(--s1)}
.chart .gk{stroke:#fff;stroke-width:1.8;fill:none;stroke-linecap:round}
.chart .nofail{fill:var(--none);opacity:.5}
.legend{display:flex;flex-wrap:wrap;gap:6px 18px;font-size:12.5px;color:var(--ink2);margin:8px 0 0}
.legend span{display:inline-flex;align-items:center;gap:6px}
.sw{display:inline-block;width:14px;height:10px;border-radius:3px}
.note{border-left:4px solid var(--warn);background:var(--warn-bg);color:var(--ink);padding:9px 12px;
border-radius:6px;margin:8px 0 14px;font-size:14px}
.note.info{border-left-color:var(--info);background:var(--info-bg)}
pre{background:var(--code);border:1px solid var(--line);border-radius:8px;padding:10px 12px;overflow-x:auto;
font-size:12.5px;line-height:1.45;margin:6px 0 12px;white-space:pre-wrap;overflow-wrap:anywhere}
details{margin:6px 0 10px}
summary{cursor:pointer;font-weight:600;font-size:14px}
summary .muted{font-weight:400}
.files{columns:2 340px;column-gap:28px;margin:6px 0;padding-left:18px;font-size:13.5px}
.files li{break-inside:avoid;margin:1px 0;overflow-wrap:anywhere}
.pager{display:flex;justify-content:space-between;gap:12px;margin-top:36px;font-size:14px}
.split{display:grid;grid-template-columns:1fr 1fr;gap:16px;align-items:start}
.nowrap{white-space:nowrap}
footer{color:var(--muted);font-size:12.5px;border-top:1px solid var(--line);padding:14px 0 30px}
@media (max-width:760px){.wrap{padding:0 16px}.banner{grid-template-columns:1fr}.split{grid-template-columns:1fr}
h1{font-size:22px}}
"""


def nav(active):
    items = [("index.html", "Overview")] + [(f"step-{s:02d}.html", f"Step {s}") for s in STEPS] + \
        [("about.html", "About")]
    out = []
    for href, label in items:
        cur = ' aria-current="page"' if href == active else ""
        out.append(f'<a href="{href}"{cur}>{esc(label)}</a>')
    return '<nav class="pages" aria-label="Report pages">' + "".join(out) + "</nav>"


def frame(run, active, title, body):
    return (f'<!doctype html>\n<html lang="en"><head><meta charset="utf-8">'
            f'<meta name="viewport" content="width=device-width, initial-scale=1">'
            f'<meta name="color-scheme" content="light dark">'
            f'<meta name="generator" content="{esc(GENERATOR)}">'
            f'<title>{esc(title)} · {esc(run.tag)}</title><style>{CSS}</style></head><body>'
            f'<header class="top"><div class="wrap"><div class="brand">Lab demo run report'
            f'<small>{esc(run.tag)}</small></div>{nav(active)}</div></header>'
            f'<main><div class="wrap">{body}</div></main>'
            f'<footer><div class="wrap">Generated by report.py ({esc(GENERATOR)}) from {esc(run.data_file)} '
            f'(run data {esc(run.rd.SCHEMA)}, summary {esc(run.rd.SUMMARY_SCHEMA)}) at {esc(stamp(now()))}. '
            f'Static page: no script, no network.</div></footer></body></html>\n')


def now():
    return datetime.datetime.now(datetime.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def table(head, rows, cls=""):
    """head: [(label, css class)], rows: [[html cells]] (already escaped)"""
    th = "".join(f'<th scope="col" class="{c}">{esc(h)}</th>' for h, c in head)
    trs = "".join("<tr>" + "".join(f'<td class="{head[i][1]}">{c}</td>' for i, c in enumerate(r)) + "</tr>"
                  for r in rows)
    return f'<div class="tablewrap"><table class="{cls}"><thead><tr>{th}</tr></thead><tbody>{trs}</tbody></table></div>'


def raw_link(href, label, exists=True):
    if not href or not exists:
        return f'<span class="mono">{esc(label)}</span> <span class="muted">(missing)</span>'
    return f'<a class="mono" href="{esc(href)}">{esc(label)}</a>'


# ---------------------------------------------------------------------------------------------------------------------
# what each record says, for the checks tables

def nodes_txt(nodes, fmt):
    if not nodes:
        return "no node"
    keys = sorted(nodes, key=lambda k: int(k) if str(k).isdigit() else 0)
    return "; ".join(f"node {k}: {fmt(nodes[k])}" for k in keys)


def totals_txt(t, keys=("writes", "reads", "write_failures", "read_failures", "wrong_reads", "cas_writes",
                        "cas_failures", "cas_wrong", "coordinator_unavailable")):
    t = t or {}
    parts = [f"{k}={val(t[k])}" for k in keys if k in t]
    return ", ".join(parts) if parts else "no totals"


def describe(r):
    """(check, observed text, verdict) of one record; verdict: ok, not ok, info"""
    k, name = r.get("kind"), r.get("name") or ""
    verdict = "ok" if r.get("ok") is True else "not ok" if r.get("ok") is False else "info"
    if k == "step":
        return "step begins", f"step {val(r.get('step'))}", "info"
    if k == "run-start":
        tb = r.get("tarballs") or {}
        return ("run start", f"DSE {val(r.get('release'))}, {val(r.get('topology'))}, {val(r.get('nodes'))} nodes, "
                f"layout {val(r.get('layout'))}; tarballs {val((tb.get('dse') or {}).get('name'))} and "
                f"{val((tb.get('hcd') or {}).get('name'))}"
                + (f"; MISSING: {', '.join(map(str, r.get('missing')))}" if r.get("missing") else ""), verdict)
    if k == "run-end":
        return "run end", f"start {stamp(r.get('start'))}, end {stamp(r.get('end'))}, " \
                          f"duration {dur(r.get('duration_s'))}", "info"
    if k == "block":
        ev = r.get("event")
        txt = f"{val(ev)} (attempt {val(r.get('attempt'))})"
        if ev == "finished":
            txt += f", exit={val(r.get('exit'))} (the status of its last command: judged by its lines)"
        v = "not ok" if ev == "died" else "info"
        return f"long block {name}", txt, v
    if k == "mem":
        c = r.get("containers") or {}
        ctxt = (f"containers {val(c.get('docker'))} docker, {val(c.get('podman'))} podman"
                + (f", {val(c.get('conmon'))} conmon" if c.get("conmon") is not None else "")) if c else \
            "no containers line"
        return (f"memory {name}", f"available {val(r.get('available_mb'))} MB of {val(r.get('total_mb'))} MB "
                f"(minimum {val(r.get('minimum_mb'))}); {ctxt}", verdict)
    if k == "net":
        return "network", nodes_txt(r.get("nodes"), val) + f"; tools: {val(r.get('tools'))}", verdict
    if k == "vpn":
        found = [f"{w}: {' '.join(map(str, r.get(w) or []))}" for w in ("interfaces", "connections", "processes")
                 if r.get(w)]
        return "VPNs", "; ".join(found) if found else "none found", verdict
    if k == "subnet":
        return "subnet", f"{val(r.get('subnet'))}: {val(r.get('state'))}" + (
            f" ({r.get('network')})" if r.get("network") else "") + (
            f", used by {' '.join(map(str, r.get('used_by')))}" if r.get("used_by") else ""), verdict
    if k == "check-host":
        return "host check", f"exit {val(r.get('exit'))}, {val(r.get('fail_lines'))} FAIL line(s)" + (
            ": " + "; ".join(map(str, r.get("fails"))) if r.get("fails") else ""), verdict
    if k == "views":
        return f"ring views {name}", nodes_txt(r.get("nodes"), lambda v: (
            f"{val(v.get('product'))}, {val(v.get('un'))} UN" + (f", DN {' '.join(map(str, v.get('dn')))}"
                                                                 if v.get("dn") else ""))), verdict
    if k == "daemon":
        return f"main classes {name}", nodes_txt(r.get("nodes"), lambda v: val(v, "none found")), verdict
    if k == "compat":
        return f"compatibility modes {name}", nodes_txt(r.get("nodes"), lambda v: (
            f"internode {val(v.get('internode'))}, storage {val(v.get('storage'))}" if v.get("internode")
            else f"storage {v['storage']}" if v.get("storage") else val(v.get("product")))), verdict
    if k == "oom":
        return f"OOM kills {name}", nodes_txt(r.get("nodes"), lambda v: val(v, "ssh failed")), verdict
    if k == "play":
        bad = r.get("failed_hosts") or []
        return (f"playbook {name}", f"{val(r.get('playbook'), 'playbook not known')}: "
                f"{val(r.get('host_lines'))} recap host line(s); "
                + (f"FAILED or UNREACHABLE: {' '.join(map(str, bad))}" if bad else
                   "no failed or unreachable host" if r.get("finished") else "NO RECAP: it did not finish"), verdict)
    if k == "cr":
        since = r.get("since") or "the start"
        return (f"canary report {name}", f"RESULT {val(r.get('result'), 'none')}, counted since {since}"
                + (f": {'; '.join(map(str, r.get('problems')))}" if r.get("problems") else "")
                + "; " + totals_txt(r.get("totals"), ("writes", "reads", "write_failures", "read_failures",
                                                      "wrong_reads"))
                + (f"; marked {', '.join(map(str, r.get('marks')))}" if r.get("marks") else ""), verdict)
    if k == "canary-final":
        return (f"final canary report {name}", f"RESULT {val(r.get('result'), 'none')}"
                + (f": {'; '.join(map(str, r.get('problems')))}" if r.get("problems") else "")
                + f"; {totals_txt(r.get('totals'))}", verdict)
    if k == "counts":
        ts = r.get("tables") or []
        return (f"row counts {name}", f"{len(ts)} table(s), {val(sum(t.get('rows') or 0 for t in ts))} rows in all"
                + (f" at {ts[0].get('consistency')}" if ts and ts[0].get("consistency") else ""), "info")
    if k == "preflight":
        ag = r.get("aggregate") or {}
        return (f"preflight {name}", nodes_txt(r.get("nodes"), lambda v: (
            f"{val(v.get('result'))}, exit {val(v.get('exit'))}"))
                + f"; aggregate {val(ag.get('result'))}, exit {val(ag.get('exit'))}, "
                  f"{val(ag.get('reports_read'))} report(s) read", verdict)
    if k == "statics":
        out = []
        for c in r.get("checks") or []:
            vs = list((c.get("verdicts") or {}).values())
            counts = ", ".join(f"{vs.count(v)} {v}" for v in ("WRONG_RESULT", "ERROR", "DIGEST_MISMATCH", "NO_TRACE",
                                                               "MATCH") if vs.count(v))
            out.append(f"{val(c.get('phase'))} ({val(c.get('mix'))}): "
                       + (counts if c.get("result") is not None else "no STATICS RESULT line"))
        return f"static column digests {name}", "; ".join(out) or "no check file", verdict
    if k == "gates":
        gs = r.get("gates") or []
        res = ", ".join(f"{g.get('gate')} {val(g.get('result'), 'no result')}" for g in gs)
        return f"gates {name} ({val(r.get('phase'))})", res or "no gate file", verdict
    if k == "repair":
        return f"repair {name}", nodes_txt(r.get("nodes"), lambda v: (
            (f"{val(v.get('commands'))} command(s), " if v.get("commands") is not None else "")
            + " + ".join(short_dur(x) for x in v.get("seconds") or []))), "info"
    if k == "kernel-log":
        return (f"kernel log {name}", f"saved {val(r.get('saved'))}: {val(r.get('lines'))} line(s), "
                f"{val(r.get('oom_lines'))} OOM line(s); saved after a failed request or a stall", "not ok")
    if k == "rerun":
        return "rerun", "this block keeps the earlier outputs as *.failed-<n>.*", "info"
    if k == "kept":
        return "kept file", f"{val(r.get('file'))} kept as {val(r.get('kept_as'))}", "info"
    return k or "record", "", verdict


# ---------------------------------------------------------------------------------------------------------------------
# charts

class Scale:
    def __init__(self, t0, t1, x0, x1):
        self.t0, self.t1, self.x0, self.x1 = t0, max(t1, t0 + 1), x0, x1

    def __call__(self, t):
        return self.x0 + (t - self.t0) / (self.t1 - self.t0) * (self.x1 - self.x0)


def time_axis(sc, y_top, y_bottom, label="time (UTC)"):
    span = sc.t1 - sc.t0
    step = nice_step(span, [30, 60, 120, 300, 600, 900, 1800, 3600, 7200, 14400])
    first = (int(sc.t0) // step + 1) * step
    out = [f'<line class="axis" x1="{sc.x0:.1f}" y1="{y_bottom}" x2="{sc.x1:.1f}" y2="{y_bottom}"/>']
    t = first
    while t < sc.t1:
        x = sc(t)
        out.append(f'<line class="grid" x1="{x:.1f}" y1="{y_top}" x2="{x:.1f}" y2="{y_bottom}"/>')
        out.append(f'<line class="axis" x1="{x:.1f}" y1="{y_bottom}" x2="{x:.1f}" y2="{y_bottom + 4}"/>')
        out.append(f'<text x="{x:.1f}" y="{y_bottom + 17}" text-anchor="middle">{esc(hm(t) if step >= 60 else hms(t))}'
                   f'</text>')
        t += step
    out.append(f'<text class="sm" x="{sc.x1:.1f}" y="{y_bottom + 32}" text-anchor="end">{esc(label)}</text>')
    return "".join(out)


def svg(width, height, body, label):
    """A chart; below a laptop's width it keeps a readable size and scrolls sideways in its box"""
    return (f'<div class="chartwrap"><svg class="chart" viewBox="0 0 {width} {height}" role="img" '
            f'aria-label="{esc(label)}" xmlns="http://www.w3.org/2000/svg">{body}</svg></div>')


TONE_BAR = {"green": "b-good", "red": "b-bad", "incomplete": "b-warn", "not run": "b-none"}


def block_spans(run, step):
    """[(name, attempt, start, end, event, exit)] of the long blocks of a step, from their records"""
    spans = {}
    for r in run.by_step.get(step, []):
        if r.get("kind") != "block":
            continue
        key = (r.get("name"), r.get("attempt"))
        sp = spans.setdefault(key, {"start": None, "end": None, "event": None, "exit": None})
        if r.get("event") == "started":
            sp["start"] = r.get("time")
        else:
            sp["end"], sp["event"], sp["exit"] = r.get("time"), r.get("event"), r.get("exit")
    return [(n, a, v["start"], v["end"], v["event"] or "no end", v["exit"]) for (n, a), v in spans.items()]


def gantt(run):
    steps = run.summary.get("steps") or {}
    rows = []
    for s in STEPS:
        st = steps.get(str(s)) or {}
        rows.append(("step", s, st))
        for sp in sorted(block_spans(run, s), key=lambda x: (epoch(x[2]) or 0, str(x[0]))):
            rows.append(("block", s, sp))
    times = [epoch(run.summary.get("start")), epoch(run.summary.get("end"))]
    for kind, s, x in rows:
        if kind == "step":
            times += [epoch(x.get("start")), epoch(x.get("end"))]
            for a in x.get("attempts") or []:
                times += [epoch(a.get("start")), epoch(a.get("end"))]
        else:
            times += [epoch(x[2]), epoch(x[3])]
    times = [t for t in times if t is not None]
    if not times:
        return '<p class="muted">No times recorded.</p>'
    W, L, R, RH, TOP = 1100, 250, 120, 24, 8
    sc = Scale(min(times), max(times), L, W - R)
    H = TOP + RH * len(rows) + 44
    out = []
    for i, (kind, s, x) in enumerate(rows):
        y = TOP + i * RH
        if i % 2 == 0:
            out.append(f'<rect class="lane" x="0" y="{y}" width="{W}" height="{RH}" opacity=".45"/>')
        if kind == "step":
            st = x.get("status") or "not run"
            out.append(f'<text class="lbl" x="8" y="{y + 16}">{esc(f"Step {s}")}</text>'
                       f'<text class="sm" x="62" y="{y + 16}">{esc(step_title(run, s, STEP_SHORT))}</text>')
            atts = x.get("attempts") or []
            if not atts or epoch(x.get("start")) is None:
                out.append(f'<text class="sm" x="{L}" y="{y + 16}">{esc(st)}</text>')
                continue
            for j, a in enumerate(atts):
                a0, a1 = epoch(a.get("start")), epoch(a.get("end"))
                if a0 is None:
                    continue
                x0, x1 = sc(a0), sc(a1 if a1 is not None else a0)
                w = max(3.0, x1 - x0)
                tip = f"Step {s}, attempt {j + 1} of {len(atts)}: {a.get('status')}, {clock(a.get('start'))} to " \
                      f"{clock(a.get('end'))} ({dur((a1 or a0) - a0)})"
                out.append(f'<rect class="{TONE_BAR.get(a.get("status"), "b-none")}" x="{x0:.1f}" y="{y + 4}" '
                           f'width="{w:.1f}" height="{RH - 8}" rx="3"><title>{esc(tip)}</title></rect>')
            end = epoch(x.get("end")) or epoch(x.get("start"))
            label = f"{'✓' if st == 'green' else '✕' if st == 'red' else '!'} {dur(x.get('duration_s'))}"
            if len(atts) > 1:
                label += f", {len(atts)} attempts"
            out.append(f'<text class="sm" x="{sc(end) + 6:.1f}" y="{y + 16}">{esc(label)}</text>')
        else:
            name, att, a0, a1, ev, ex = x
            out.append(f'<text x="22" y="{y + 16}" class="sm">{esc(f"long block {name}")}'
                       f'{esc(f" (attempt {att})" if att and att > 1 else "")}</text>')
            t0 = epoch(a0)
            if t0 is None:
                continue
            t1 = epoch(a1)
            cls = "b-bad" if ev == "died" else "b-warn" if t1 is None else "b-block"
            x0 = sc(t0)
            x1 = sc(t1) if t1 is not None else sc.x1
            tip = f"{name}: started {clock(a0)}, {ev} {clock(a1) if a1 else ''}" + (
                f" after {dur(t1 - t0)}" if t1 is not None else "") + (f", exit={ex}" if ex is not None else "")
            out.append(f'<rect class="{cls}" x="{x0:.1f}" y="{y + 7}" width="{max(3.0, x1 - x0):.1f}" '
                       f'height="{RH - 14}" rx="2"><title>{esc(tip)}</title></rect>')
            tail = ev if ev != "finished" else short_dur(t1 - t0)
            out.append(f'<text class="sm" x="{x1 + 6:.1f}" y="{y + 16}">{esc(tail)}</text>')
    out.insert(0, time_axis(sc, TOP, TOP + RH * len(rows)))
    legend = ('<div class="legend"><span><i class="sw" style="background:var(--good)"></i>step attempt green</span>'
              '<span><i class="sw" style="background:var(--bad)"></i>red (or a long block that died)</span>'
              '<span><i class="sw" style="background:var(--warn)"></i>incomplete (or no end recorded)</span>'
              '<span><i class="sw" style="background:var(--s1)"></i>long block, start to end</span>'
              '<span>hover a bar for its times</span></div>')
    return svg(W, H, "".join(out), "Timeline of the steps and long blocks") + legend


def order_only(run):
    steps = run.summary.get("steps") or {}
    rows = []
    for s in STEPS:
        st = steps.get(str(s)) or {}
        blocks = sorted({str(n) for n, *_ in block_spans(run, s)})
        rows.append([f'<a href="step-{s:02d}.html">Step {s}</a>', esc(step_title(run, s)),
                     chip(st.get("status") or "not run"), esc(val(len(st.get("attempts") or []))),
                     esc(", ".join(blocks) or "none")])
    return table([("Step", ""), ("What", ""), ("Status", ""), ("Attempts", "num"), ("Long blocks", "mono")], rows)


def canary_chart(run):
    """The canary over time: its writes (from the marks of its reports), each coordinator's down intervals, the
    schema events, the gates and the failures of each gate's interval. None when there is no time to show"""
    ev = sorted(run.events, key=lambda e: epoch(e["time"]))
    stj = run.status_json if isinstance(run.status_json, dict) else {}
    run_id = stj.get("run_id") or next((e.get("run_id") for e in ev if e.get("kind") == "start"), None)
    times = [epoch(e["time"]) for e in ev]
    times += [epoch(stj.get("started")), epoch(stj.get("updated"))]
    pts = {}
    if epoch(stj.get("started")) is not None:
        pts[epoch(stj["started"])] = 0
    for rep in run.reports:
        for m in rep["marks"]:
            if run_id and m["run"] != run_id:
                continue
            t = epoch(m["time"])
            if t is not None:
                pts[t] = m["writes"]
    tot = stj.get("totals") if isinstance(stj.get("totals"), dict) else {}
    if epoch(stj.get("updated")) is not None and isinstance(tot.get("writes"), int):
        pts[epoch(stj["updated"])] = tot["writes"]
    times += list(pts)
    gates = []
    for phase in ("upgrade", "drop"):
        for g in (run.summary.get("gates") or {}).get(phase) or []:
            rep = next((r for r in run.reports if r["file"] == g.get("file")), None)
            if rep and epoch(rep["last_status"]) is not None:
                gates.append((g, rep))
                times += [epoch(rep["last_status"]), epoch(rep["since_time"])]
    times = [t for t in times if t is not None]
    if len(times) < 2:
        return None
    coords = []
    for e in ev:
        c = e.get("coordinator")
        if c and e.get("kind") in ("coordinator_down", "coordinator_up") and c not in coords:
            coords.append(c)
    for c in sorted((stj.get("coordinators") or {}) if isinstance(stj.get("coordinators"), dict) else {}):
        if c not in coords:
            coords.append(c)
    coords.sort()
    W, L, R = 1100, 170, 30
    PT, PH = 14, 170
    sc = Scale(min(times), max(times), L, W - R)
    out = []
    # writes, cumulative
    vmax = max(pts.values()) if pts else 0
    ticks = nice_ticks(vmax)
    top = ticks[-1] or 1

    def y_of(v):
        return PT + PH - v / top * PH
    for tv in ticks:
        y = y_of(tv)
        out.append(f'<line class="grid" x1="{L}" y1="{y:.1f}" x2="{W - R}" y2="{y:.1f}"/>'
                   f'<text x="{L - 8}" y="{y + 4:.1f}" text-anchor="end">{esc(val(tv))}</text>')
    out.append(f'<text class="lbl" x="8" y="{PT + 12}">Writes</text>'
               f'<text class="sm" x="8" y="{PT + 28}">since the canary\'s</text>'
               f'<text class="sm" x="8" y="{PT + 42}">start (count)</text>')
    if pts:
        seq = sorted(pts.items())
        line = " ".join(f"{sc(t):.1f},{y_of(v):.1f}" for t, v in seq)
        area = f"{sc(seq[0][0]):.1f},{y_of(0):.1f} " + line + f" {sc(seq[-1][0]):.1f},{y_of(0):.1f}"
        out.append(f'<polygon class="area" points="{area}"/><polyline class="line" points="{line}"/>')
        for t, v in seq:
            out.append(f'<circle class="pt" cx="{sc(t):.1f}" cy="{y_of(v):.1f}" r="4">'
                       f'<title>{esc(f"{hms(t)} UTC: {val(v)} writes since the start")}</title></circle>')
    else:
        out.append(f'<text class="sm" x="{L + 8}" y="{PT + PH / 2:.0f}">no counter readings in the reports</text>')
    out.append(f'<line class="axis" x1="{L}" y1="{PT + PH}" x2="{W - R}" y2="{PT + PH}"/>')
    # lanes
    LH = 26
    y = PT + PH + 18
    lanes_top = y

    def lane(label, sub=None):
        nonlocal y
        out.append(f'<rect class="lane" x="{L}" y="{y}" width="{W - R - L}" height="{LH - 4}" rx="3" opacity=".7"/>')
        out.append(f'<text class="lbl" x="8" y="{y + 15}">{esc(label)}</text>')
        if sub:
            out.append(f'<text class="sm" x="{L - 8}" y="{y + 15}" text-anchor="end">{esc(sub)}</text>')
        y0 = y
        y += LH
        return y0
    end_t = max(times)
    for c in coords:
        y0 = lane(c.replace(".lab", ""), "down")
        down_at = None
        for e in ev:
            if e.get("coordinator") != c:
                continue
            if e.get("kind") == "coordinator_down":
                down_at = epoch(e["time"])
            elif e.get("kind") == "coordinator_up" and down_at is not None:
                t1 = epoch(e["time"])
                x0, x1 = sc(down_at), sc(t1)
                tip = f"{c} unavailable as a coordinator from {hms(down_at)} to {hms(t1)} UTC ({dur(t1 - down_at)})"
                out.append(f'<rect class="down" x="{x0:.1f}" y="{y0 + 2}" width="{max(3.0, x1 - x0):.1f}" '
                           f'height="{LH - 8}" rx="3"><title>{esc(tip)}</title></rect>')
                if x1 - x0 > 46:
                    out.append(f'<text class="downtxt" x="{(x0 + x1) / 2:.1f}" y="{y0 + 15}" text-anchor="middle">'
                               f'{esc(short_dur(t1 - down_at))}</text>')
                down_at = None
        if down_at is not None:
            x0 = sc(down_at)
            out.append(f'<rect class="down" x="{x0:.1f}" y="{y0 + 2}" width="{max(3.0, sc(end_t) - x0):.1f}" '
                       f'height="{LH - 8}" rx="3" opacity=".6"><title>'
                       f'{esc(f"{c} down from {hms(down_at)} UTC, no up event after it")}</title></rect>')
    schema_ev = [e for e in ev if "schema" in str(e.get("kind"))]
    if schema_ev:
        y0 = lane("Schema", "events")
        for e in schema_ev:
            x = sc(epoch(e["time"]))
            cy = y0 + (LH - 4) / 2
            tip = f"{hms(epoch(e['time']))} UTC: {str(e.get('kind')).replace('_', ' ')}" + (
                f" on {e.get('coordinator')}" if e.get("coordinator") else "") + (
                f", schema {e.get('schema')}" if e.get("schema") else "") + (
                f", release {e.get('release')}" if e.get("release") else "")
            out.append(f'<path class="schema" d="M{x:.1f} {cy - 7:.1f}l7 7-7 7-7-7z"><title>{esc(tip)}</title></path>')
    def fails_of(t):
        return sum(v for kk, v in (t or {}).items() if isinstance(v, int) and not isinstance(v, bool)
                   and (kk.endswith("failures") or kk in ("wrong_reads", "cas_wrong")))
    if gates:
        y0 = lane("Gates", "result")
        for g, rep in gates:
            x = sc(epoch(rep["last_status"]))
            cy = y0 + (LH - 4) / 2
            good = g.get("result") == "GREEN"
            mark = (f'<path class="gk" d="M{x - 3.6:.1f} {cy + .2:.1f}l2.4 2.5 4.8-5"/>' if good else
                    f'<path class="gk" d="M{x - 3:.1f} {cy - 3:.1f}l6 6m0-6l-6 6"/>')
            tip = f"gate {g.get('gate')}: {val(g.get('result'), 'no result')} at {hms(epoch(rep['last_status']))} UTC"
            out.append(f'<g><title>{esc(tip)}</title><circle class="{"b-good" if good else "b-bad"}" cx="{x:.1f}" '
                       f'cy="{cy:.1f}" r="8"/>{mark}</g>')
        y0 = lane("Failures", "per gate")
        for g, rep in gates:
            t1 = epoch(rep["last_status"])
            t0 = epoch(rep["since_time"]) or t1
            t = g.get("totals") or {}
            fails = fails_of(t)
            x0, x1 = sc(t0), sc(t1)
            tip = f"gate {g.get('gate')}, {hms(t0)} to {hms(t1)} UTC: {fails} failure(s) or wrong read(s); " \
                  f"{val(t.get('writes'))} writes, {val(t.get('coordinator_unavailable'))} coordinator unavailable"
            out.append(f'<rect class="{"b-bad" if fails else "nofail"}" x="{x0:.1f}" y="{y0 + 5}" '
                       f'width="{max(3.0, x1 - x0):.1f}" height="{LH - 14}" rx="2"><title>{esc(tip)}</title></rect>')
            if fails:
                out.append(f'<text class="downtxt" x="{(x0 + x1) / 2:.1f}" y="{y0 + 14}" text-anchor="middle">'
                           f'{esc(val(fails))}</text>')
    out.insert(0, time_axis(sc, PT, y - 4 if y > lanes_top else PT + PH))
    H = y + 40
    legend = ('<div class="legend"><span><i class="sw" style="background:var(--s1)"></i>writes since the canary\'s '
              'start (cumulative; a point per counter reading)</span>'
              '<span><i class="sw" style="background:var(--down)"></i>coordinator unavailable</span>'
              '<span><i class="sw" style="background:var(--schema);transform:rotate(45deg);width:10px"></i>'
              'schema event</span>'
              '<span><i class="sw" style="background:var(--good);border-radius:50%;width:12px;height:12px"></i>gate '
              'GREEN (check) / <i class="sw" style="background:var(--bad);border-radius:50%;width:12px;height:12px">'
              '</i> RED (cross)</span>'
              '<span><i class="sw" style="background:var(--none);opacity:.5"></i>gate interval without failure, '
              '<i class="sw" style="background:var(--bad)"></i> with failures (count shown)</span></div>')
    if gates:
        total = sum(fails_of(g.get("totals")) for g, _ in gates)
        legend += (f'<p class="muted" style="margin-top:8px">Failures and wrong reads in the {len(gates)} gate '
                   f'intervals: {esc(val(total))} in all. Hover a mark or a band for its times and counts.</p>')
    return svg(W, H, "".join(out), "The canary over time") + legend


def coordinator_bars(final):
    coords = (final or {}).get("coordinators") or {}
    if not coords:
        return ""
    keys = sorted(coords, key=lambda k: int(k) if str(k).isdigit() else 0)
    vmax = max([c.get("writes") or 0 for c in coords.values()] + [1])
    ticks = nice_ticks(vmax, 4)
    top = ticks[-1] or 1
    W, L, R, RH = 1100, 130, 400, 30
    H = 16 + RH * len(keys) + 40
    out = []
    x_of = lambda v: L + v / top * (W - L - R)  # noqa: E731
    for tv in ticks:
        x = x_of(tv)
        out.append(f'<line class="grid" x1="{x:.1f}" y1="10" x2="{x:.1f}" y2="{16 + RH * len(keys)}"/>'
                   f'<text x="{x:.1f}" y="{16 + RH * len(keys) + 17}" text-anchor="middle">{esc(val(tv))}</text>')
    for i, k in enumerate(keys):
        c = coords[k]
        y = 16 + i * RH
        w = c.get("writes") or 0
        fails = sum(v for kk, v in c.items() if isinstance(v, int) and not isinstance(v, bool)
                    and (kk.endswith("failures") or kk in ("wrong_reads", "cas_wrong")))
        out.append(f'<text class="lbl" x="8" y="{y + 15}">{esc(str(c.get("host") or k).replace(".lab", ""))}</text>')
        out.append(f'<rect class="bar" x="{L}" y="{y + 4}" width="{max(2.0, x_of(w) - L):.1f}" height="{RH - 12}" '
                   f'rx="3"><title>{esc(str(c.get("host") or k) + ": " + val(w) + " writes")}</title></rect>')
        out.append(f'<text x="{x_of(w) + 8:.1f}" y="{y + 15}">{esc(val(w))} writes · '
                   f'{esc(val(fails))} failure(s) · {esc(val(c.get("coordinator_unavailable")))} unavailable · '
                   f'{esc(val(c.get("product"), ""))} {esc(val(c.get("release"), ""))}</text>')
    out.append(f'<text class="sm" x="{W - R:.0f}" y="{16 + RH * len(keys) + 32}" text-anchor="end">writes through '
               f'each coordinator (count)</text>')
    return svg(W, H, "".join(out), "Writes per coordinator, whole canary run")


# ---------------------------------------------------------------------------------------------------------------------
# index.html

def banner(run):
    s, st = run.summary, run.settings
    label = {"green": "GREEN", "red": "RED", "incomplete": "INCOMPLETE"}.get(run.status, run.status.upper())
    why = {"green": "Every step from 3 to 9 is as expected, and every file of the lab is there.",
           "red": "At least one step is not as expected (red): see the problems.",
           "incomplete": "The run data is not complete: a step did not run or has no end, or files are missing. "
                         "See the problems."}.get(run.status, "")
    tb = st.get("tarballs") or {}
    facts = [("DSE release", val(st.get("release"))), ("Topology", val(st.get("topology"))),
             ("Nodes", val(st.get("nodes"))), ("VM size", vm_text(st)),
             *([("Internode TLS", "all")] if st.get("internode_tls") == "all" else []),
             ("HCD layout", val(st.get("layout"))),
             ("HCD 2.0 tarball", val((tb.get("hcd") or {}).get("name"))),
             ("Start", stamp(s.get("start"))), ("End", stamp(s.get("end"))), ("Duration", dur(s.get("duration_s"))),
             ("VM prefix, subnet", f"{val(st.get('vm_prefix'))}, {val(st.get('subnet'))}"),
             ("Lab commit", val((st.get("lab_commit") or "")[:7] or None)),
             ("Run data", f"{run.data_file} ({val(s.get('source'))})"),
             ("Lab captures", "found" if run.cap_found else "not found: see About")]
    fx = "".join(f"<div><dt>{esc(a)}</dt><dd>{esc(b)}</dd></div>" for a, b in facts)
    probs = run.problems
    plist = ("<ul class=\"problems\">" + "".join(f"<li>{esc(p)}</li>" for p in probs) + "</ul>") if probs else \
        '<p class="muted">No problem.</p>'
    return (f'<section class="card banner" aria-label="Overview"><div class="verdict">'
            f'<div>{chip("Run " + label, TONE.get(run.status, "warn"), big=True)}</div><p>{esc(why)}</p></div>'
            f'<dl class="facts">{fx}</dl></section>'
            f'<section class="card"><h3 style="margin-top:0">Problems ({len(probs)})</h3>{plist}</section>')


def step_cards(run):
    steps = run.summary.get("steps") or {}
    out = []
    for s in STEPS:
        st = steps.get(str(s)) or {}
        status = st.get("status") or "not run"
        atts = st.get("attempts") or []
        meta = []
        if st.get("duration_s") is not None:
            meta.append(dur(st["duration_s"]))
        meta.append(f"{len(atts)} attempt(s)")
        tone = TONE.get(status, "none")
        out.append(f'<a class="step t-{tone}" href="step-{s:02d}.html"><div class="n">Step {s}</div>'
                   f'<div class="ttl">{esc(step_title(run, s))}</div>{chip(status)}'
                   f'<div class="meta">{esc(" · ".join(meta))}</div></a>')
    return '<div class="steps">' + "".join(out) + "</div>"


def node_kind(state):
    if state == "dse":
        return "k-dse"
    if state in MODE_STATES:
        return "k-d6"
    if state in OUT_OF_MODE_STATES:
        return "k-none"
    return ""


def state_name(state):
    """'cc5/DSE_6_9' -> 'HCD 2.0 with DSE_6_9', 'dse' -> 'DSE'"""
    prod, _, mode = str(state).partition("/")
    return product_name(prod) + (f" with {mode}" if mode else "")


def product_name(p):
    return {"dse": "DSE", "cc5": "HCD 2.0", "none": "no product running"}.get(p, val(p, "unknown"))


def node_matrix(run):
    cps = run.summary.get("checkpoints") or {}
    cols = [c for c in ("5", "8", "9")] + sorted(c for c in cps if c not in ("5", "8", "9"))
    nodes = sorted({n for c in cps.values() for n in (c.get("nodes") or {})},
                   key=lambda k: int(k) if str(k).isdigit() else 0)
    if not nodes:
        return '<p class="muted">No node state was recorded (no ring view or compatibility modes).</p>'
    total = len(nodes)
    head = [("Node", "")]
    for c in cols:
        lab, exp = checkpoint_labels(run).get(c, (f"After step {c}", ""))
        head.append((f"{lab} (expected: {exp})" if exp else lab, ""))
    rows = []
    for n in nodes:
        row = [f'<b>node {esc(n)}</b>']
        for c in cols:
            x = ((cps.get(c) or {}).get("nodes") or {}).get(n)
            if not x:
                row.append(f'<div class="cell">{chip("not recorded")}</div>')
                continue
            want = expected_state(run).get(c)
            # DSE 5.1 runs of two settings: the storage mode too (DSE_5_1 after step 8, HCD_1 after step 9)
            want_storage = expected_storage(run).get(c)
            bad = (want is not None and x.get("state") != want) or x.get("un") != total or bool(x.get("dn")) \
                or x.get("oom_kills") not in (0, None) \
                or (want_storage is not None and x.get("storage") != want_storage)
            lines = [f'<b>{esc(product_name(x.get("product")))}</b>'
                     + (f' · internode <b>{esc(x.get("internode"))}</b>' if x.get("internode")
                        else f' · storage <b>{esc(x.get("storage"))}</b>' if x.get("storage") else "")]
            if x.get("internode") and x.get("storage"):
                lines.append(f'<span class="sub">storage {esc(x.get("storage"))}</span>')
            ring = f"{val(x.get('un'))} UN" if x.get("un") is not None else "ring not recorded"
            if x.get("dn"):
                ring += f", DN {' '.join(map(str, x['dn']))}"
            lines.append(f'<span class="sub">{esc(ring)}</span>')
            if x.get("main_class"):
                lines.append(f'<span class="sub mono">{esc(str(x["main_class"]).rsplit(".", 1)[-1])}</span>')
            lines.append(f'<span class="sub">OOM kills {esc(val(x.get("oom_kills")))}</span>')
            if want_storage is not None and x.get("storage") != want_storage:
                lines.append(f'<span class="chg">storage {esc(val(x.get("storage")))}, '
                             f'expected {esc(want_storage)}</span>')
            if want is not None and x.get("state") != want:
                lines.append(f'<span class="chg">{esc(state_name(x.get("state")))}, expected '
                             f'{esc(state_name(want))}</span>')
            lines.append(chip("not ok") if bad else chip("OOM kills not recorded", "none")
                         if x.get("oom_kills") is None else chip("ok"))
            row.append(f'<div class="cell {node_kind(x.get("state"))}">' + "<br>".join(lines) + "</div>")
        rows.append(row)
    legend = ('<div class="legend"><span><i class="sw" style="background:var(--dse)"></i>DSE</span>'
              f'<span><i class="sw" style="background:var(--d6)"></i>HCD 2.0 with {esc(mode_label(run))}</span>'
              '<span><i class="sw" style="background:var(--nonem)"></i>HCD 2.0 with '
              f'{esc(end_mode(run))}</span>'
              f'<span>ok: the expected product and mode, {total} UN, no DN, no OOM kill</span></div>')
    return table(head, rows, "matrix") + legend


def counts_table(run):
    c = run.summary.get("counts") or {}
    steps = c.get("steps") or {}
    if not steps:
        return '<p class="muted">No row count was recorded.</p>'
    cols = sorted(steps, key=int)
    keys = []
    for s in cols:
        for t in steps[s]:
            k = (t.get("table"), t.get("consistency"), t.get("through"))
            if k not in keys:
                keys.append(k)
    first = {(t.get("table"), t.get("consistency"), t.get("through")): t.get("rows") for t in steps[cols[0]]}
    head = [("Table", "mono"), ("Read at", "")] + [(f"Step {s}", "num") for s in cols]
    rows = []
    for k in keys:
        row = [esc(k[0]), esc(val(k[1], "")) + (f' <span class="muted">through {esc(k[2])}</span>' if k[2] else "")]
        for s in cols:
            v = next((t.get("rows") for t in steps[s] if (t.get("table"), t.get("consistency"), t.get("through"))
                      == k), None)
            if v is None:
                row.append('<span class="muted">not counted</span>')
            elif s != cols[0] and first.get(k) is None:
                row.append(esc(val(v)) + f' <span class="muted">(not counted in step {esc(cols[0])})</span>')
            elif s != cols[0] and v != first.get(k):
                d = v - (first.get(k) or 0)
                row.append(f'<span class="chg">{esc(val(v))} (changed, {d:+,})</span>')
            else:
                row.append(esc(val(v)) + (' <span class="muted">=</span>' if s != cols[0] else ""))
        rows.append(row)
    un = c.get("unchanged")
    verdict = chip("unchanged") if un else chip("changed") if un is False else chip("not recorded")
    return (f'<p>Every count compared with step {esc(cols[0])}: {verdict}'
            f' <span class="muted">(= the same as step {esc(cols[0])})</span></p>' + table(head, rows))


def canary_section(run):
    final = (run.summary.get("canary") or {}).get("final")
    out = []
    if final:
        res = final.get("result")
        tone = "good" if res == "GREEN" else "bad"
        probs = final.get("problems") or []
        planned = probs and all(re.match(r"^coordinator \S+ was unavailable", p) for p in probs)
        out.append(f'<p>Final report {chip(val(res, "no result"), tone)}'
                   + (' <span class="muted">RED only for the coordinators unavailable during the planned '
                      'restarts, which the skill accepts</span>' if res == "RED" and planned else "") + "</p>")
        if probs:
            out.append('<ul class="problems">' + "".join(f"<li>{esc(p)}</li>" for p in probs) + "</ul>")
        t = final.get("totals") or {}
        rows = []
        for k in ("writes", "reads", "cas_writes", "serial_reads", "write_failures", "read_failures", "wrong_reads",
                  "cas_failures", "cas_wrong", "coordinator_unavailable"):
            if k in t:
                bad = t[k] and (k.endswith("failures") or k in ("wrong_reads", "cas_wrong"))
                rows.append([f'<span class="mono">{esc(k)}</span>',
                             (f'<span class="chg">{esc(val(t[k]))}</span>' if bad else esc(val(t[k])))])
        if rows:
            out.append('<div class="split"><div>' + table([("Final totals, since the canary's start", ""),
                                                            ("Count", "num")], rows)
                       + '</div><div class="card" style="margin:0"><h3 style="margin-top:0">Report</h3>'
                       + "<p>" + raw_link(run.link_cap(final.get("report")) if final.get("report") else None,
                                          final.get("report") or "final report",
                                          run.cap_exists(final.get("report") or "")) + "</p>"
                       + (f'<p class="muted">Marks: {esc(", ".join(map(str, final.get("marks") or [])) or "none")}'
                          f'</p>')
                       + "".join(f'<p class="muted">Note: {esc(n)}</p>' for n in final.get("notes") or [])
                       + "</div></div>")
    else:
        out.append('<p class="muted">No final canary report was recorded.</p>')
    chart = canary_chart(run)
    out.append("<h3>Over time</h3>")
    if chart:
        out.append(chart)
        if run.events:
            rows = [[esc(clock(e.get("time"))), esc(str(e.get("kind")).replace("_", " ")),
                     esc(val(e.get("coordinator"), "")), f'<span class="mono">{esc(val(e.get("schema"), ""))}</span>']
                    for e in sorted(run.events, key=lambda e: epoch(e["time"]))]
            out.append('<details><summary>The canary\'s events as a table '
                       f'<span class="muted">({len(rows)}, from canary-events.jsonl)</span></summary>'
                       + table([("Time (UTC)", "mono"), ("Event", ""), ("Coordinator", ""), ("Schema", "")], rows)
                       + "</details>")
    else:
        out.append('<p class="muted">The captures hold no canary events or status with times '
                   '(canary-events.jsonl, canary-status.json).</p>')
    bars = coordinator_bars(final)
    if bars:
        out.append("<h3>Per coordinator, whole run</h3>" + bars)
    return "".join(out)


def gates_section(run, phases=("upgrade", "drop")):
    g = run.summary.get("gates") or {}
    out = []
    names = {"upgrade": "The upgrade (step 7): before the first node, then after each node",
             "drop": f"The switch to {'UPGRADING' if end_mode(run) == 'UPGRADING' else 'HCD_1'} (step 9): before, "
                     "after each node, then final"}
    for phase in phases:
        gs = g.get(phase)
        out.append(f"<h3>{esc(names[phase])}</h3>")
        if not gs:
            out.append(f'<p>{chip("not recorded")} <span class="muted">no gate file of this phase in the '
                       f'captures</span></p>')
            continue
        items = []
        for i, x in enumerate(gs):
            res = x.get("result")
            t = x.get("totals") or {}
            href = run.link_cap(x.get("file")) if run.cap_exists(x.get("file") or "") else None
            body = (f'{chip(val(res, "no result"), "good" if res == "GREEN" else "bad")}'
                    f'<span class="g">{esc(x.get("gate"))}</span>'
                    f'<span class="w">{esc(val(t.get("writes")))} writes in its interval</span>')
            tag = (f'<a class="gate" href="{esc(href)}">{body}</a>' if href else f'<span class="gate">{body}</span>')
            items.append(f"<li>{tag}" + ('<span class="arrow" aria-hidden="true">→</span>' if i < len(gs) - 1
                                          else "") + "</li>")
        out.append('<ol class="flow">' + "".join(items) + "</ol>")
        bad = [x for x in gs if x.get("result") != "GREEN"]
        for x in bad:
            why = "; ".join(map(str, x.get("problems") or [])) or "no result"
            out.append(f'<p class="chg">{esc(x.get("gate"))}: {esc(why)}</p>')
    if g.get("upgraded") and "upgrade" in phases:
        out.append(f'<p class="muted">Upgraded: {esc(", ".join(map(str, g["upgraded"])))}</p>')
    return "".join(out)


def preflight_section(run):
    pf = run.summary.get("preflight")
    if not pf:
        return '<p class="muted">No preflight report was recorded (the captures hold none for this run).</p>'
    rows = []
    for n in sorted(pf.get("nodes") or {}, key=lambda k: int(k) if str(k).isdigit() else 0):
        x = pf["nodes"][n]
        res = x.get("result")
        codes = x.get("codes") or {}
        ctext = "; ".join(f"{sev}: {', '.join(map(str, c))}" for sev, c in codes.items())
        rows.append([f"node {esc(n)}<br><span class=\"muted mono nowrap\">{esc(x.get('hostname'))}</span>",
                     esc(val(x.get("address"))), f"{esc(val(x.get('data_center')))} / {esc(val(x.get('rack')))}",
                     esc(val(x.get("dse_version"))),
                     chip(val(res, "no result"), TONE.get(res, "bad")), esc(val(x.get("exit"))),
                     esc(val(x.get("blocking"))), esc(val(x.get("warnings"))), esc(val(x.get("notes"))),
                     f'<span class="mono">{esc(ctext or "none")}</span>',
                     raw_link(run.link_cap(x.get("file")), "JSON", run.cap_exists(x.get("file") or ""))])
    out = [table([("Node", ""), ("Address", "mono"), ("DC / rack", ""), ("DSE", ""), ("Result", ""), ("Exit", "num"),
                  ("Blocking", "num"), ("Warnings", "num"), ("Notes", "num"), ("Codes", "obs"), ("Report", "")],
                 rows)]
    ag = pf.get("aggregate")
    if ag:
        wb = ag.get("warnings_by_code") or {}
        res = chip(val(ag.get("result"), "no result"), TONE.get(ag.get("result"), "bad"))
        out.append(f'<p style="margin-top:12px">Aggregate {res} '
                   f'exit {esc(val(ag.get("exit")))}, {esc(val(ag.get("reports_read")))} report(s) read; '
                   f'findings: {esc(", ".join(map(str, ag.get("findings") or [])) or "none")}; '
                   f'warnings by code: {esc("; ".join(f"{k} on {len(v)} node(s)" for k, v in wb.items()) or "none")}. '
                   + raw_link(run.link_cap(ag.get("file")), "aggregate.json", run.cap_exists(ag.get("file") or ""))
                   + "</p>")
    else:
        out.append(f'<p style="margin-top:12px">Aggregate {chip("not recorded")}</p>')
    return "".join(out)


def index_page(run):
    rel = run.settings.get("release")
    b = [f'<h1>Lab demo run: DSE{esc(" " + rel if rel else "")} to HCD 2.0</h1>'
         f'<p class="lede">What the run of the skill lab-dse-hcd-upgrade did, step by step, and the state of the '
         f'cluster at each checkpoint. The steps\' pages hold every check with its observed value.</p>',
         banner(run),
         '<h2 id="steps">Steps</h2>', step_cards(run),
         '<h2 id="timeline">Timeline</h2>']
    if run.times_kept:
        b.append('<div class="card">' + gantt(run) + "</div>")
    else:
        b.append('<div class="note">The times of this run\'s files were lost (a copy, such as a zip, that did not '
                 'keep them): the timeline shows the order of the steps only. The canary\'s own times, below, are '
                 'kept.</div>' + order_only(run))
    b += ['<h2 id="nodes">Node states</h2>',
          '<p class="lede">Each node at the checkpoints (after steps 5, 8 and 9, and after any other step that read '
          'the ring or the modes): the product it runs, its compatibility mode, how many nodes it sees UN, '
          'its main class and its OOM kills.</p>', node_matrix(run),
          '<h2 id="counts">Row counts</h2>', counts_table(run),
          '<h2 id="canary">Canary</h2>',
          '<p class="lede">The canary writes and reads through every node all the time from step 7 on, conditional '
          'updates included, and stops at the end of step 9.</p>',
          '<div class="card">' + canary_section(run) + "</div>",
          '<h2 id="gates">Gates</h2>', gates_section(run),
          '<h2 id="preflight">Preflight</h2>', preflight_section(run)]
    return frame(run, "index.html", "Overview", "".join(b))


# ---------------------------------------------------------------------------------------------------------------------
# step pages

CAPTURE_RULES = [  # (step, regex on the path relative to the captures directory, after the run's tag)
    (6, r"^-preflight/"), (6, r"^-repair/"), (7, r"^-first/"), (7, r"^-mixed/"), (7, r"^-rollback/"),
    (7, r"^/canary-preflight\.txt$"), (7, r"^/canary-after-(?!none-)"), (7, r"^/upgrade-"), (7, r"^/hints-"),
    (7, r"^/logs-after-(?!none-)"), (7, r"^/verify-after-(?!none-)"), (7, r"^/static-digest-"),
    (9, r"^/canary-dc-preflight\.txt$"), (9, r"^/canary-after-none-"), (9, r"^/canary-final\.txt$"),
    (9, r"^/canary-report-final\.txt$"), (9, r"^/refusals\.txt$"), (9, r"^/repair-"), (9, r"^/resource-role-"),
    (9, r"^/verify-after-none-"), (9, r"^/logs-after-none-"), (9, r"^/canary-events\.jsonl$"),
    (9, r"^/canary-status\.json$"),
]


def capture_files(run):
    """{step: [paths relative to the captures directory]}, and the ones of no step"""
    out, other = {}, []
    if not run.captures:
        return out, other
    cr_steps = {}
    for r in run.recs:
        if r.get("kind") == "cr" and r.get("report"):
            cr_steps[r["report"]] = r.get("step")
    # DSE 5.1 runs: the first node's upgrade, the mixed checks and the rollback of step 7 have tags of their own
    for suffix in ("", "-preflight", "-repair", "-first", "-mixed", "-rollback"):
        d = os.path.join(run.captures, run.tag + suffix)
        if not os.path.isdir(d):
            continue
        for f in sorted(os.listdir(d)):
            relp = f"{run.tag}{suffix}/{f}"
            rest = relp[len(run.tag):]
            step = cr_steps.get(relp)
            if step is None:
                step = next((s for s, rx in CAPTURE_RULES if re.search(rx, rest)), None)
            if step is None:
                other.append(relp)
            else:
                out.setdefault(step, []).append(relp)
    return out, other


def run_files_of(run, step):
    out = []
    for f in run.files:
        m = re.match(r"^(\d\d)", f)
        if not m:
            continue
        n = int(m.group(1))
        if n == step or (step == 3 and n == 0) or (step == 9 and n == 99):
            out.append(f)
    return out


def recap_tables(run, recs):
    out = []
    for r in recs:
        if r.get("kind") not in ("play", "cr") or not r.get("hosts"):
            continue
        rows = []
        for h in sorted(r["hosts"]):
            v = r["hosts"][h]
            bad = v.get("failed") or v.get("unreachable")
            rows.append([f'<span class="mono">{esc(h)}</span>'] + [
                (f'<span class="chg">{esc(val(v.get(k)))}</span>' if k in ("failed", "unreachable") and v.get(k)
                 else esc(val(v.get(k)))) for k in ("ok", "changed", "unreachable", "failed", "skipped", "rescued",
                                                    "ignored")] + [chip("not ok" if bad else "ok")])
        out.append(f'<h3 class="mono">{esc(r.get("name"))} <span class="muted">· '
                   f'{esc(val(r.get("playbook"), "playbook not known"))} · {esc(run.t(r.get("time")))}</span></h3>'
                   + table([("Host", ""), ("ok", "num"), ("changed", "num"), ("unreachable", "num"), ("failed", "num"),
                            ("skipped", "num"), ("rescued", "num"), ("ignored", "num"), ("Recap", "")], rows))
    return "".join(out)


def step_page(run, s, caps, blocks_of_skill):
    st = (run.summary.get("steps") or {}).get(str(s)) or {}
    status = st.get("status") or "not run"
    recs = run.by_step.get(s, [])
    b = [f'<p class="muted"><a href="index.html">Overview</a> › Step {s}</p>',
         f'<h1>Step {s} — {esc(step_title(run, s))}</h1>',
         f'<p>{chip(status, big=True)} <span class="muted">&nbsp;'
         f'{esc(dur(st.get("duration_s")) if st.get("duration_s") is not None else "duration not recorded")}'
         f' · {len(st.get("attempts") or [])} attempt(s) · {len(recs)} record(s)</span></p>',
         f'<p class="lede">{esc(step_text(run, s))}</p>']
    if not recs:
        why = "the run data of a run rebuilt from its files has no step 10 record" if s == 10 and \
            run.source != "live" else "no record of this step"
        b.append(f'<div class="note">This step did not run, or left nothing in the run data ({esc(why)}).</div>')
    if not run.times_kept and recs:
        b.append('<div class="note">The times of this run\'s files were lost (a copy that did not keep them): the '
                 'records follow the order of the file names, and their times are not shown.</div>')
    # attempts
    atts = st.get("attempts") or []
    if atts:
        b.append("<h2>Attempts</h2>")
        rows = [[esc(val(i + 1)), chip(a.get("status") or "not run"), esc(run.t(a.get("start"))),
                 esc(run.t(a.get("end"))), esc(val(a.get("records"))),
                 ("<ul class=\"problems\">" + "".join(f"<li>{esc(p)}</li>" for p in a.get("problems")) + "</ul>")
                 if a.get("problems") else '<span class="muted">none</span>'] for i, a in enumerate(atts)]
        b.append(table([("#", "num"), ("Status", ""), ("Start", "mono"), ("End", "mono"), ("Records", "num"),
                        ("Problems", "obs")], rows))
        if len(atts) > 1:
            b.append('<p class="muted">The step\'s status is that of its last attempt. A new attempt begins at a '
                     'rerun, after a long block that died or a kernel log, or when a check is recorded again (a b '
                     'check such as 04b counts as its check).</p>')
    # long blocks
    names = sorted({f[:-len("-block.sh")] for f in run.files if re.match(rf"^{s:02d}.*-block\.sh$", f)}
                   | {str(n) for n, *_ in block_spans(run, s)})
    if names:
        b.append("<h2>Long blocks</h2>")
    spans = block_spans(run, s)
    for name in names:
        mine = sorted([x for x in spans if x[0] == name], key=lambda x: x[1] or 0)
        b.append(f'<h3 class="mono">{esc(name)}</h3>')
        if mine:
            rows = []
            for n, a, t0, t1, ev, ex in mine:
                d = (epoch(t1) - epoch(t0)) if epoch(t0) is not None and epoch(t1) is not None else None
                rows.append([esc(val(a)), esc(run.t(t0)), esc(run.t(t1)), chip(ev, TONE.get(ev, "info")),
                             esc(val(ex, "none")), esc(dur(d) if d is not None and run.times_kept else "not recorded")])
            b.append(table([("Attempt", "num"), ("Started", "mono"), ("Ended", "mono"), ("End", ""),
                            ("Exit", "num"), ("Took", "")], rows))
        for f in sorted(x for x in run.files if x.startswith(name + "-block.") and x.endswith(".sh")):
            text = read_text(os.path.join(run.dir, f))
            kept = ".failed-" in f
            b.append(f'<details{"" if kept else " open"}><summary>Commands run '
                     f'<span class="muted">({esc(f)}{", a kept earlier attempt" if kept else ""})</span></summary>'
                     f'<pre>{esc(text or "(empty)")}</pre></details>')
        for f in sorted(x for x in run.files if x.startswith(name + "-block.") and x.endswith(".txt")):
            text = read_text(os.path.join(run.dir, f))
            b.append(f'<details><summary>Lines it printed <span class="muted">({esc(f)})</span></summary>'
                     f'<pre>{esc(text or "(empty)")}</pre></details>')
    sk = blocks_of_skill.get(s) or []
    if sk:
        b.append('<details><summary>The skill\'s blocks for this step <span class="muted">(as SKILL.md of this '
                 'checkout writes them, which may be newer than the run)</span></summary>'
                 + "".join(f"<pre>{esc(mask(x.rstrip()))}</pre>" for x in sk) + "</details>")
    # checks
    if recs:
        att_of = {}
        for i, a in enumerate(run.rd.split_attempts(recs), 1):
            for r in a:
                att_of[id(r)] = i
        rows = []
        for r in run.in_order(recs):
            check, obs, verdict = describe(r)
            rows.append([esc(run.t(r.get("time"))), esc(val(att_of.get(id(r)))), esc(check),
                         f'<span class="obs">{esc(obs)}</span>', chip(verdict)])
        b.append("<h2>Checks</h2>"
                 '<p class="muted">Every record of the step, in the order of its times: what was checked, what was '
                 'observed, and the verdict as the skill judges it (info: recorded, not judged).</p>'
                 + table([("Time (UTC)", "mono"), ("Attempt", "num"), ("Check", ""), ("Observed", "obs"),
                          ("Verdict", "")], rows))
    # memory, network, OOM
    mem = [r for r in recs if r.get("kind") == "mem"]
    net = [r for r in recs if r.get("kind") == "net"]
    oom = [r for r in recs if r.get("kind") == "oom"]
    kl = [r for r in recs if r.get("kind") == "kernel-log"]
    if mem or net or oom or kl:
        b.append("<h2>Memory, network and OOM</h2>")
    if mem:
        rows = []
        for r in mem:
            c = r.get("containers") or {}
            rows.append([f'<span class="mono">{esc(r.get("name"))}</span>', esc(val(r.get("available_mb"))),
                         esc(val(r.get("total_mb"))), esc(val(r.get("minimum_mb"))), chip("ok" if r.get("memory_ok")
                                                                                      else "not ok"),
                         esc(f"{val(c.get('docker'))} / {val(c.get('podman'))}" if c else "no line"),
                         chip("ok" if r.get("containers_ok") else "not ok"),
                         raw_link(run.link_run(r.get("file") or ""), r.get("file") or "file",
                                  bool(r.get("file")) and os.path.exists(os.path.join(run.dir, r.get("file"))))])
        b.append("<h3>Host memory</h3>" + table(
            [("Check", ""), ("Available MB", "num"), ("Total MB", "num"), ("Minimum MB", "num"), ("Memory", ""),
             ("Containers docker / podman", "num"), ("Containers", ""), ("File", "")], rows))
    if net:
        keys = sorted({k for r in net for k in (r.get("nodes") or {})}, key=lambda k: int(k) if k.isdigit() else 0)
        rows = [[esc(run.t(r.get("time")))] + [esc(val((r.get("nodes") or {}).get(k), "no answer")) for k in keys]
                + [esc(val(r.get("tools"), "no answer")), chip("ok" if r.get("ok") else "not ok")] for r in net]
        b.append("<h3>Network <span class=\"muted\">(each VM to the package mirrors, HTTP status)</span></h3>" + table(
            [("Time (UTC)", "mono")] + [(f"node {k}", "num") for k in keys] + [("tools", "num"), ("Result", "")],
            rows))
    if oom:
        keys = sorted({k for r in oom for k in (r.get("nodes") or {})}, key=lambda k: int(k) if k.isdigit() else 0)
        rows = [[f'<span class="mono">{esc(r.get("name"))}</span>']
                + [esc(val((r.get("nodes") or {}).get(k), "ssh failed")) for k in keys]
                + [chip("ok" if r.get("ok") else "not ok")] for r in oom]
        b.append("<h3>Kernel OOM kills per node</h3>" + table(
            [("Check", "")] + [(f"node {k}", "num") for k in keys] + [("Result", "")], rows))
    if kl:
        rows = [[f'<span class="mono">{esc(r.get("name"))}</span>', esc(val(r.get("lines"))),
                 esc(val(r.get("oom_lines"))), esc(val(r.get("saved"))),
                 raw_link(run.link_run(r.get("file") or ""), r.get("file") or "file",
                          os.path.exists(os.path.join(run.dir, r.get("file") or "-")))] for r in kl]
        b.append("<h3>Host kernel logs saved after a failure or a stall</h3>" + table(
            [("Name", ""), ("Lines", "num"), ("OOM lines", "num"), ("Saved", ""), ("File", "")], rows))
    # step extras
    if s == 6 and any(r.get("kind") == "preflight" for r in recs):
        b.append("<h2>Preflight</h2>" + preflight_section(run))
    if s in (7, 9) and any(r.get("kind") == "gates" for r in recs):
        b.append("<h2>Gates</h2>" + gates_section(run, ("upgrade",) if s == 7 else ("drop",)))
    cnt = [r for r in recs if r.get("kind") == "counts"]
    if cnt:
        rows = [[f'<span class="mono">{esc(t.get("table"))}</span>', esc(val(t.get("rows"))),
                 esc(val(t.get("consistency"), "")), esc(val(t.get("through"), ""))]
                for t in cnt[-1].get("tables") or []]
        b.append("<h2>Row counts</h2>" + table([("Table", ""), ("Rows", "num"), ("Consistency", ""),
                                                 ("Through", "")], rows)
                 + '<p class="muted">Compared across the steps on the <a href="index.html#counts">overview</a>.</p>')
    # recaps
    rec = recap_tables(run, recs)
    if rec:
        b.append("<h2>Playbook recaps per host</h2>" + rec)
    # raw files
    files = run_files_of(run, s)
    capf = caps.get(s, [])
    b.append("<h2>Raw files</h2>")
    if files:
        b.append(f'<h3>In the run\'s directory <span class="muted">({len(files)})</span></h3><ul class="files">'
                 + "".join(f"<li>{raw_link(run.link_run(f), f)}</li>" for f in files) + "</ul>")
    else:
        b.append('<p class="muted">No file of this step in the run\'s directory.</p>')
    for d in sorted({f.split("/", 1)[0] for f in capf}):
        mine = [f for f in capf if f.split("/", 1)[0] == d]
        b.append(f'<h3>In the lab\'s captures, <span class="mono">{esc(d)}/</span> <span class="muted">({len(mine)})'
                 f'</span></h3><ul class="files">'
                 + "".join(f"<li>{raw_link(run.link_cap(f), f.split('/', 1)[-1])}</li>" for f in mine) + "</ul>")
    prev_ = (f'<a href="step-{s - 1:02d}.html">← Step {s - 1}</a>' if s > 3
             else '<a href="index.html">← Overview</a>')
    next_ = f'<a href="step-{s + 1:02d}.html">Step {s + 1} →</a>' if s < 10 else '<a href="about.html">About →</a>'
    b.append(f'<nav class="pager" aria-label="Previous and next">{prev_}{next_}</nav>')
    return frame(run, f"step-{s:02d}.html", f"Step {s}", "".join(b))


# ---------------------------------------------------------------------------------------------------------------------
# about.html

def about_page(run, other_caps):
    rd = run.rd
    tb = run.settings.get("tarballs") or {}
    srcs = [
        (run.data_file, "the run data, one record per line (" + (
            "recorded live by the helpers while the run went" if run.source == "live" else
            "rebuilt by run-data.py's from-outputs parsers from the run's text files, as this run has no run.jsonl; "
            "summary-from-outputs.json beside it" if run.data_file != "run.jsonl" else
            "rebuilt by run-data.py's from-outputs from the run's text files" if run.source == "outputs" else
            "no usable record" if run.source == "none" else
            "recorded live, with records rebuilt from the run's files") + ")", run.link_run(run.data_file)),
        ("the summary", "computed again from the run data by run-data.py (the same function as step 10's rundata), "
                        "with the captures directory below", None),
        ("canary-events.jsonl", "the canary's events: coordinators down and up, schema versions seen",
         run.link_cap(f"{run.tag}/canary-events.jsonl") if run.cap_exists(f"{run.tag}/canary-events.jsonl") else None),
        ("canary-status.json", "the canary's last status: totals per coordinator and per writer and reader pair",
         run.link_cap(f"{run.tag}/canary-status.json") if run.cap_exists(f"{run.tag}/canary-status.json") else None),
        ("canary-*.txt", "the canary's reports and gate files: results, totals, and the marks with their times "
                         "and counters (the points of the writes chart)", None),
        ("preflight-*.json, aggregate.json", "the preflight reports per node and their aggregate", None),
    ]
    rows = [[f'<span class="mono">{esc(a)}</span>', esc(b), raw_link(c, "open", True) if c else
             '<span class="muted">see the steps\' pages</span>'] for a, b, c in srcs]
    body = ['<h1>About this report</h1>',
            '<p class="lede">A static report of one run of the skill lab-dse-hcd-upgrade, built by the skill '
            'lab-demo-report from the run\'s data. Generate it again at will: it changes nothing of the run.</p>',
            "<h2>Data sources</h2>", table([("Source", ""), ("What it gives", ""), ("Link", "")], rows),
            "<h2>Versions</h2>",
            table([("What", ""), ("Version", "mono")],
                  [[esc("run data schema"), esc(rd.SCHEMA)], [esc("summary schema"), esc(rd.SUMMARY_SCHEMA)],
                   [esc("generator"), esc(GENERATOR)],
                   [esc("records"), esc(f"{len(run.records)} read, {len(run.recs)} used, {run.skipped} left out "
                                        "(not valid for run-data.py's validate)")]]),
            "<h2>Directories</h2>",
            table([("What", ""), ("Path", "mono")],
                  [[esc("run directory"), esc(run.dir)],
                   [esc("captures directory"), esc(val(run.captures, "none")) + f'<br><span class="muted">'
                    f'{esc(run.captures_how)}</span>'],
                   [esc("this report"), esc(run.report_dir)]]),
            "<h2>Tarballs</h2>",
            table([("Tarball", ""), ("Name", "mono"), ("sha256", "mono")],
                  [[esc(k.upper()), esc(val((tb.get(k) or {}).get("name"))),
                    esc(val((tb.get(k) or {}).get("sha256")))] for k in ("dse", "hcd")]),
            "<h2>Legend</h2>",
            '<p>' + " ".join([chip("green"), chip("red"), chip("incomplete"), chip("not run"), chip("ok"),
                              chip("not ok"), chip("info")]) + '</p>'
            '<p class="muted">A status always comes with an icon and a word, never with a colour alone. A run is green '
            'when steps 3 to 9 are green and every file of the lab is there; red when a step is red; incomplete '
            'otherwise. A step\'s status is that of its last attempt.</p>',
            "<h2>Rules</h2>",
            '<ul class="problems"><li>The report copies no file: it links to the raw files by relative paths, so it '
            'keeps working only beside the run directory and the captures it was made from.</li>'
            '<li>No password, no system.log and no tarball content is shown; a long block\'s command file and printed '
            'lines are shown with anything that looks like a password masked.</li>'
            '<li>Never edit or commit the generated files; build them again instead (--force keeps the old one as '
            'report.old-&lt;n&gt;, the three latest).</li></ul>']
    if other_caps:
        body.append(f'<h2>Other files of the captures <span class="muted">({len(other_caps)})</span></h2>'
                    '<ul class="files">' + "".join(f"<li>{raw_link(run.link_cap(f), f)}</li>" for f in other_caps)
                    + "</ul>")
    body.append('<nav class="pager" aria-label="Previous and next"><a href="step-10.html">← Step 10</a>'
                '<a href="index.html">Overview →</a></nav>')
    return frame(run, "about.html", "About", "".join(body))


# ---------------------------------------------------------------------------------------------------------------------
# build

KEEP_OLD = 3


def remove_leftovers(cdir):
    """The temporary directories of builds that were killed (their process is gone)"""
    for x in os.listdir(cdir):
        m = re.match(r"^\.report\.tmp-(\d+)$", x)
        if not m or int(m.group(1)) == os.getpid():
            continue
        try:
            os.kill(int(m.group(1)), 0)
            continue  # that build still runs
        except ProcessLookupError:
            shutil.rmtree(os.path.join(cdir, x), ignore_errors=True)
        except OSError:
            continue


def prune_old(cdir):
    """Keeps the KEEP_OLD latest report.old-<n>, removes the older ones (all of them generated by this script)"""
    olds = sorted((int(m.group(1)), x) for m, x in ((re.match(r"^report\.old-(\d+)$", x), x) for x in os.listdir(cdir))
                  if m)
    for _, x in olds[:-KEEP_OLD]:
        shutil.rmtree(os.path.join(cdir, x), ignore_errors=True)


def cmd_build(a):
    cdir = os.path.abspath(a.run_dir)
    if not os.path.isdir(cdir):
        print(f"report: no directory {cdir}: stop")
        return 1
    if not os.path.exists(os.path.join(cdir, "00-start.txt")):
        print(f"report: {cdir} has no 00-start.txt, not the outputs of a run: stop")
        return 1
    if a.captures and not os.path.isdir(a.captures):
        print(f"report: no captures directory {os.path.abspath(a.captures)}: stop")
        return 1
    out = os.path.join(cdir, "report")
    if os.path.lexists(out) and not a.force:
        print(f"report: {out} exists (--force keeps it as report.old-<n> and writes a new one): stop")
        return 1
    tmp = os.path.join(cdir, f".report.tmp-{os.getpid()}")
    try:
        remove_leftovers(cdir)
        rd = load_run_data()
        run = Run(rd, cdir, a.captures)
        caps, other = capture_files(run)
        sk = skill_blocks(source_mode(run))
        os.makedirs(tmp)
        pages = {"index.html": index_page(run), "about.html": about_page(run, other)}
        for s in STEPS:
            pages[f"step-{s:02d}.html"] = step_page(run, s, caps, sk)
        for name, text in pages.items():
            with open(os.path.join(tmp, name), "w", encoding="utf-8") as f:
                f.write(text)
        if os.path.lexists(out):
            n = 1 + max([int(m.group(1)) for m in (re.match(r"^report\.old-(\d+)$", x) for x in os.listdir(cdir))
                         if m] + [0])
            os.rename(out, os.path.join(cdir, f"report.old-{n}"))
        os.rename(tmp, out)
        prune_old(cdir)
    except Exception as e:  # noqa: BLE001 (a line ending in stop, not a traceback)
        shutil.rmtree(tmp, ignore_errors=True)
        print(f"report: failed ({e!r}): stop")
        return 1
    print(f"report: {out}/index.html, {len(pages)} pages, run {run.status}")
    return 0


# ---------------------------------------------------------------------------------------------------------------------
# check

VOID = {"area", "base", "br", "col", "embed", "hr", "img", "input", "link", "meta", "source", "track", "wbr"}


class PageParser(html.parser.HTMLParser):
    def __init__(self):
        super().__init__(convert_charrefs=True)
        self.stack, self.problems, self.links, self.ids, self.text = [], [], [], set(), []
        self.attr_text, self.styles = [], []
        self.skip = 0

    def attributes(self, tag, attrs):
        d = dict(attrs)
        if d.get("id"):
            self.ids.add(d["id"])
        for k, v in attrs:
            if k in ("href", "src", "xlink:href") and v is not None:
                self.links.append((tag, k, v))
            elif k == "style" and v:
                self.styles.append(v)
            elif v:
                self.attr_text.append(v)
        return d

    def handle_starttag(self, tag, attrs):
        d = self.attributes(tag, attrs)
        if tag == "script":
            self.problems.append("a script element")
        if tag == "link" and d.get("rel") == "stylesheet":
            self.problems.append(f"a stylesheet link {d.get('href')}")
        if tag in ("style", "script"):
            self.skip += 1
        if tag not in VOID:
            self.stack.append((tag, self.getpos()[0]))

    def handle_startendtag(self, tag, attrs):
        self.attributes(tag, attrs)

    def handle_endtag(self, tag):
        if tag in VOID:
            return
        if not self.stack:
            self.problems.append(f"line {self.getpos()[0]}: </{tag}> closes nothing")
            return
        top, line = self.stack.pop()
        if top != tag:
            self.problems.append(f"line {self.getpos()[0]}: </{tag}> closes <{top}> of line {line}")
            # resynchronise: drop to the matching tag when there is one
            for i in range(len(self.stack) - 1, -1, -1):
                if self.stack[i][0] == tag:
                    del self.stack[i:]
                    break
        if tag in ("style", "script"):
            self.skip -= 1

    def handle_data(self, data):
        if not self.skip:
            self.text.append(data)
        elif self.stack and self.stack[-1][0] == "style":
            self.styles.append(data)


def page_problems(name, pp):
    """The problems of one parsed page on its own: unbalanced tags, a script or a stylesheet link, None, NaN or
    undefined in its text or attribute values, a CSS url() or @import that leaves the report"""
    out = []
    if pp.stack:
        out.append(f"{name}: unclosed " + ", ".join(f"<{t}> of line {n}" for t, n in pp.stack[:5]))
    out.extend(f"{name}: {x}" for x in pp.problems)
    for where, verb, text in (("text", "says", " ".join(pp.text)), ("attributes", "say", " ".join(pp.attr_text))):
        for word in ("None", "NaN", "undefined"):
            hits = [m.start() for m in re.finditer(rf"(?<![\w-]){word}(?![\w-])", text)]
            if hits:
                around = text[max(0, hits[0] - 40):hits[0] + 40]
                out.append(f"{name}: the {where} {verb} {word} {len(hits)} time(s), first: …{around!r}…")
    css = " ".join(pp.styles)
    for m in re.finditer(r"(?i)@import|url\(\s*['\"]?(?!data:|#)[a-z][a-z0-9+.-]*:", css):
        out.append(f"{name}: the CSS loads from outside the report: {css[m.start():m.start() + 60]!r}")
    return out


def cmd_check(a):
    p = os.path.abspath(a.path)
    rdir = p if os.path.exists(os.path.join(p, "index.html")) and not os.path.isdir(os.path.join(p, "report")) \
        else os.path.join(p, "report")
    problems = []
    if not os.path.isdir(rdir):
        print(f"report check: no report directory {rdir}: stop")
        return 1
    pages = sorted(f for f in os.listdir(rdir) if f.endswith(".html"))
    parsed = {}
    for name in pages:
        pp = PageParser()
        try:
            with open(os.path.join(rdir, name), encoding="utf-8") as f:
                pp.feed(f.read())
            pp.close()
        except (OSError, UnicodeDecodeError) as e:
            problems.append(f"{name}: cannot be read ({e})")
            continue
        problems.extend(page_problems(name, pp))
        parsed[name] = pp
    for s in STEPS:
        if f"step-{s:02d}.html" not in parsed:
            problems.append(f"no page for step {s} (step-{s:02d}.html)")
    for name in ("index.html", "about.html"):
        if name not in parsed:
            problems.append(f"no {name}")
    if "index.html" in parsed:
        hrefs = {h for _, _, h in parsed["index.html"].links}
        for s in STEPS:
            if f"step-{s:02d}.html" not in hrefs:
                problems.append(f"index.html: no link to step-{s:02d}.html")
    nlinks = 0
    for name, pp in parsed.items():
        for tag, attr, href in pp.links:
            nlinks += 1
            u = urllib.parse.urlsplit(href)
            if u.scheme or u.netloc or href.startswith("//"):
                problems.append(f"{name}: {tag} {attr} leaves the report: {href}")
                continue
            path = urllib.parse.unquote(u.path)
            if not path:
                target = name
            else:
                target_abs = os.path.normpath(os.path.join(rdir, path))
                if not os.path.exists(target_abs):
                    problems.append(f"{name}: link to {href} does not resolve")
                    continue
                target = os.path.relpath(target_abs, rdir)
            if u.fragment and target in parsed and u.fragment not in parsed[target].ids:
                problems.append(f"{name}: link to {href}: no id {u.fragment} in {target}")
    if problems:
        for x in problems:
            print(x)
        print(f"report check: {len(problems)} problem(s): stop")
        return 1
    print(f"report check: ok ({len(parsed)} pages, {nlinks} links)")
    return 0


def cmd_selftest(_):
    bad = []
    for text, want in MASK_CASES:
        if mask(text) != want:
            bad.append(f"mask {text!r}: {mask(text)!r}, not {want!r}")
    epochs = [("2026-10-25T20:10:48Z", 1792959048), ("2026-10-25T20:10:48.1234567Z", 1792959048),
              ("2026-10-25T22:10:48+02:00", 1792959048), ("not a time", None), (None, None)]
    for text, want in epochs:
        if epoch(text) != want:
            bad.append(f"epoch {text!r}: {epoch(text)!r}, not {want!r}")
    pages = [('<p title="None">x</p>', "attributes say None"), ("<p>NaN</p>", "text says NaN"),
             ("<div><p>x</div>", "closes"), ("<div>", "unclosed"), ("<script></script>", "script"),
             ("<style>a{background:url(http://x/y.png)}</style>", "CSS loads"),
             ("<style>@import 'x.css';</style>", "CSS loads"),
             ('<p style="background:url(https://x)">x</p>', "CSS loads"),
             ("<style>a{background:url(data:image/png;base64,AA)}</style>", None),
             ('<p title="NONE">ok, no Nonesuch</p>', None)]
    vms = [({"vm_size": "small", "vm_mb": 2048, "tools_mb": 1024}, "small: node VMs 2,048 MB, tools VM 1,024 MB"),
           ({"vm_mb": 4096, "tools_mb": 2048}, "node VMs 4,096 MB, tools VM 2,048 MB"),
           ({"vm_size": "small"}, "small"), ({}, "not recorded"),
           ({"vm_mb": 2048}, "node VMs 2,048 MB, tools VM not recorded")]
    for st, want in vms:
        if vm_text(st) != want:
            bad.append(f"vm_text {st!r}: {vm_text(st)!r}, not {want!r}")
    for page, want in pages:
        pp = PageParser()
        pp.feed(page)
        pp.close()
        found = page_problems("case", pp)
        if (want is None) != (not found) or (want and not any(want in x for x in found)):
            bad.append(f"check of {page!r}: {found}")
    class FakeRun:
        def __init__(self, release, tag, internode=None, storage9=None):
            self.settings, self.tag = {"release": release} if release else {}, tag
            # a run of two settings: a checkpoint node with its internode mode; storage9: the storage mode its
            # checkpoint of step 9 records
            cps = {"8": {"nodes": {"1": {"product": "cc5", "internode": internode}}}} if internode else {}
            if storage9:
                cps["9"] = {"nodes": {"1": {"product": "cc5", "storage": storage9}}}
            self.summary = {"checkpoints": cps} if cps else {}
    # (release, tag, internode mode of a checkpoint), (family, state 8, label 8, state 9, step 7 text)
    # (release, tag, internode mode of a checkpoint, storage mode of checkpoint 9), (family, state 8, label 8,
    # state 9, step 7 text, label 9, title 9)
    up = "Finalize: the switch to UPGRADING (runbook section 5)"
    h1 = "Finalize: the switch to HCD_1 (runbook section 5)"
    modes = [(("5.1.51", "demo-5151-one-dc-20261117T064526Z", None, None),
              ("DSE_5_1", "cc5/DSE_5_1", "HCD 2.0, DSE_5_1", "cc5/UPGRADING", STEP_TEXT_DSE51[7],
               "HCD 2.0, UPGRADING", up)),
             (("6.9.26", "demo-6926-one-dc-20261025T093526Z", None, "UPGRADING"),
              ("DSE_6", "cc5/DSE_6_9", "HCD 2.0, DSE_6_9", "cc5/UPGRADING", STEP_TEXT[7], "HCD 2.0, UPGRADING", up)),
             (("6.9.26", "demo-6926-one-dc-20261025T093526Z", None, "HCD_1"),
              ("DSE_6", "cc5/DSE_6_9", "HCD 2.0, DSE_6_9", "cc5/HCD_1", STEP_TEXT[7], "HCD 2.0, HCD_1", h1)),
             (("5.1.51", "demo-5151-one-dc-20261117T064526Z", None, "HCD_1"),
              ("DSE_5_1", "cc5/DSE_5_1", "HCD 2.0, DSE_5_1", "cc5/HCD_1", STEP_TEXT_DSE51[7], "HCD 2.0, HCD_1", h1)),
             ((None, "demo-5151-one-dc-20261117T064526Z", None, None),
              ("DSE_5_1", "cc5/DSE_5_1", "HCD 2.0, DSE_5_1", "cc5/UPGRADING", STEP_TEXT_DSE51[7],
               "HCD 2.0, UPGRADING", up)),
             ((None, "demo-6865-two-dc-20261015T080000Z", None, None),
              ("DSE_6", "cc5/DSE_6_8", "HCD 2.0, DSE_6_8", "cc5/UPGRADING", STEP_TEXT[7], "HCD 2.0, UPGRADING", up)),
             ((None, "demo-x-one-dc-20261015T080000Z", None, None),
              ("DSE_6", None, "HCD 2.0, DSE_6_8 or DSE_6_9", "cc5/UPGRADING", STEP_TEXT[7], "HCD 2.0, UPGRADING", up)),
             (("6.9.26", "demo-6926-one-dc-20261025T093526Z", "DSE_6", None),
              ("DSE_6", "cc5/DSE_6", "HCD 2.0, DSE_6", "cc5/NONE", STEP_TEXT_TWO_SETTINGS[7], "HCD 2.0, NONE", h1)),
             (("5.1.51", "demo-5151-one-dc-20261117T064526Z", "DSE_5_1", "HCD_1"),
              ("DSE_5_1", "cc5/DSE_5_1", "HCD 2.0, DSE_5_1", "cc5/NONE", STEP_TEXT_DSE51_TWO_SETTINGS[7],
               "HCD 2.0, NONE", h1))]
    for (release, tag, internode, storage9), exp in modes:
        fr = FakeRun(release, tag, internode, storage9)
        got = (source_mode(fr), expected_state(fr).get("8"), checkpoint_labels(fr)["8"][1], expected_state(fr)["9"],
               step_text(fr, 7), checkpoint_labels(fr)["9"][1], step_title(fr, 9))
        if got != exp:
            bad.append(f"mode of {release!r} {tag!r} {internode!r} {storage9!r}: {got}, not {exp}")
    nines = [(FakeRun("5.1.51", "demo-5151-x"), STEP_TEXT[9]), (FakeRun("6.8.65", "demo-6865-x"), STEP_TEXT[9]),
             (FakeRun("6.8.65", "demo-6865-x", None, "UPGRADING"), STEP_TEXT[9]),
             (FakeRun("6.8.65", "demo-6865-x", None, "HCD_1"), STEP_TEXT_HCD1[9]),
             (FakeRun("5.1.51", "demo-5151-x", None, "HCD_1"), STEP_TEXT_HCD1[9]),
             (FakeRun("6.9.26", "demo-6926-x", "DSE_6"), STEP_TEXT_TWO_SETTINGS[9]),
             (FakeRun("5.1.51", "demo-5151-x", "DSE_5_1"), STEP_TEXT_DSE51_TWO_SETTINGS[9])]
    for fr, want in nines:
        if step_text(fr, 9) != want:
            bad.append(f"step 9 text of {fr.settings} {fr.tag}: {step_text(fr, 9)!r}")
    kinds = [("cc5/DSE_6_8", "k-d6"), ("cc5/DSE_6_9", "k-d6"), ("cc5/DSE_5_1", "k-d6"), ("cc5/DSE_6", "k-d6"),
             ("cc5/UPGRADING", "k-none"), ("cc5/HCD_1", "k-none"), ("cc5/NONE", "k-none"), ("dse", "k-dse"),
             ("cc5", "")]
    for state, want in kinds:
        if node_kind(state) != want:
            bad.append(f"node_kind {state!r}: {node_kind(state)!r}, not {want!r}")
    rd = load_run_data()
    compats = [("node 1: Storage compatibility mode : DSE_6_9", {"product": "cc5", "storage": "DSE_6_9"},
                "cc5/DSE_6_9"),
               ("node 1: Storage compatibility mode : UPGRADING", {"product": "cc5", "storage": "UPGRADING"},
                "cc5/UPGRADING"),
               ("node 1: Storage compatibility mode : HCD_1", {"product": "cc5", "storage": "HCD_1"}, "cc5/HCD_1"),
               ("node 1: Internode compatibility mode : DSE_6;Storage compatibility mode : HCD_1",
                {"product": "cc5", "storage": "HCD_1", "internode": "DSE_6"}, "cc5/DSE_6"),
               ("node 1: dse", {"product": "dse", "storage": None}, "dse")]
    for text, want, state in compats:
        got = rd.parse_compat(text)
        if got != {"nodes": {"1": want}, "ok": want["product"] == "cc5"} or rd.node_state(want) != state:
            bad.append(f"parse_compat {text!r}: {got}, state {rd.node_state(want)!r}, not {want} and {state!r}")
    splits = [("a\n```\nx\n```\n**With DSE 5.1** b\n```\ny\n```\n", (["x\n"], ["y\n"])),
              ("a\n```\nx\n```\n", (["x\n"], []))]
    for text, want in splits:
        common, dse51 = split_dse51(text)
        got = tuple(re.findall(r"^```\n(.*?)^```", part, re.M | re.S) for part in (common, dse51))
        if got != want:
            bad.append(f"split_dse51 {text!r}: {got}, not {want}")
    real = []
    b6, b51 = skill_blocks("DSE_6"), skill_blocks("DSE_5_1")
    if not (b6 and b51):
        bad.append(f"skill blocks: {os.path.join(MAIN_SKILL, 'SKILL.md')} not read")
    else:
        real = [("DSE_5_1 step 7 has the canary's start", any("long 07-canary" in b for b in b51.get(7, []))),
                ("DSE_5_1 step 7 has the first node alone", any("long 07a-upgrade" in b for b in b51.get(7, []))),
                ("DSE_5_1 step 6 has no m1-prepare.yml", not any("m1-prepare.yml" in b for b in b51.get(6, []))),
                ("DSE_6 step 6 has m1-prepare.yml", any("m1-prepare.yml" in b for b in b6.get(6, []))),
                ("DSE_6 step 7 has no DSE 5.1 block", not any("07a-" in b or "07b-" in b for b in b6.get(7, []))),
                ("DSE_5_1 step 5 is DSE 6's", b51.get(5) == b6.get(5))]
        bad.extend(f"skill blocks: not true that {what}" for what, ok in real if not ok)
    n = len(MASK_CASES) + len(epochs) + len(vms) + len(pages) + len(modes) + len(nines) + len(kinds) + len(compats) \
        + len(splits) + len(real)
    for x in bad:
        print(x)
    print(f"report self-test: {len(bad)} problem(s) in {n} cases: stop" if bad else f"report self-test: ok ({n} cases)")
    return 1 if bad else 0


def main(argv):
    p = argparse.ArgumentParser(prog="report.py", description=__doc__.split("\n")[0])
    sub = p.add_subparsers(dest="cmd", required=True)
    b = sub.add_parser("build")
    b.add_argument("run_dir")
    b.add_argument("--captures")
    b.add_argument("--force", action="store_true")
    c = sub.add_parser("check")
    c.add_argument("path")
    sub.add_parser("selftest")
    a = p.parse_args(argv)
    return {"build": cmd_build, "check": cmd_check, "selftest": cmd_selftest}[a.cmd](a)


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
