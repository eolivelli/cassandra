---
name: lab-demo-report
description: Use when the user asks for the visual report of a run of the lab demo (the skill lab-dse-hcd-upgrade), or to build it again for a run that already happened. Takes the run's output directory ($HOME/lab-demo/<run tag>) and, optionally, the lab's captures directory; writes a directory of static HTML pages beside the run's files, and checks it. Runs no VM and changes nothing of the run.
metadata:
  argument-hint: "[run directory or run tag] [captures directory]"
---

# Lab demo report: one run, as HTML pages

This skill turns the data of one run of the skill `lab-dse-hcd-upgrade` into a visual report: `<run directory>/report/`,
a directory of static HTML pages that open in any browser, without network:

* `index.html`: the run's status (green, red or incomplete), its settings and problems, a timeline of the steps, the
  state of each node at each checkpoint, the row counts, the canary, the gates and the preflight;
* `step-03.html` to `step-10.html`: one page per step of the run, with every check and its observed value, and links
  to the raw output files;
* `about.html`: the data sources and the versions.

It can be run again at will, on any run that is over or still going: it only reads the run's files (and, for a run
without `run.jsonl`, rebuilds its run data into `run-from-outputs.jsonl` and `summary-from-outputs.json` beside them).
A report built before is kept as `report.old-<n>` (the three latest are kept).

The rules:

* **Run the command as written, and copy its output.** Write no HTML, JSON or report text yourself, and never edit the
  generated files (`report/`, `report.old-<n>/`, `run-from-outputs.jsonl`, `summary-from-outputs.json`): when
  something is wrong, build the report again.
* **Stop on anything unexpected.** If the output is not the expected lines, stop and tell the user the lines you saw.
  Do not retry or improvise.
* **Commit nothing.** The report stays in the run's directory, outside git. Never add it, or anything of a run, to git.
* **Asking the user.** Where this skill says to ask the user, use `ask_followup_question` when your tools have it; else
  stop and ask in your reply.

## Step 1 — Inputs

Take them from the user's prompt:

| Input | Default | Notes |
|---|---|---|
| Run directory | none, required | the absolute path of the run's output directory, `$HOME/lab-demo/<run tag>`; a run tag alone (`demo-<digits>-<topology>-<UTC time>`) means `$HOME/lab-demo/<run tag>` |
| Captures directory | the lab's `captures/` of this checkout when it holds the run's tag, else the one the run's data names | only when the user names one: the directory that holds `<run tag>/`, `<run tag>-preflight/` and `<run tag>-repair/` (for a run copied from another machine) |

When the user gives no run, list the latest runs (the newest first) and ask the user which one; never pick one yourself:
```
ls -1dt $HOME/lab-demo/demo-*/ 2>/dev/null | head -5
```

## Step 2 — Build and check

From the repository root (the directory that holds `.bob/`). Replace `<run directory>` with the absolute path of step
1, twice. Short: a few seconds.
```
python3 .bob/skills/lab-demo-report/report.py build <run directory> --force && python3 .bob/skills/lab-demo-report/report.py check <run directory>
```
With a captures directory from the user, add `--captures <captures directory>` after `--force` (the check needs
nothing more):
```
python3 .bob/skills/lab-demo-report/report.py build <run directory> --force --captures <captures directory> && python3 .bob/skills/lab-demo-report/report.py check <run directory>
```

Expected, two lines:
* `report: <run directory>/report/index.html, 10 pages, run <status>`, where `<status>` is `green`, `red` or
  `incomplete`: the status of the run, not of this skill (a red or incomplete run is reported, not a stop);
* `report check: ok (10 pages, <n> links)`.

A line ending in `stop`, a Python error, or any other line: stop. `report: … has no 00-start.txt, not the outputs of a
run: stop` or `report: no directory …: stop`: the run directory is wrong; ask the user for the right one. `report
check: <n> problem(s): stop` after the lines of the problems: the report was built but is broken; copy the lines into
the report to the user.

`--force` keeps a report built before as `report.old-<n>` and writes a new one (the three latest old ones are kept).

## Step 3 — Report

Give the user, copied from the output:

* the `report:` line (the path of `index.html` and the run's status) and the `report check:` line;
* that the report opens in a browser from that path (`file://…/index.html`), without network;
* on a stop: the lines you saw.

Do not describe the run from memory or from the pages: the report is the description.
