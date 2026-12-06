# Q65 — DSE source for an sstable writer of big `me` in HCD 2.0

**Status: READY (2026-11-03).** Q65 has **source reading and file copying only: no lab work, no build, no DDL.** Do
not start, stop, rebuild or destroy the lab, and do not build anything.

**Why Q65 matters.** DSE 5.1.51 writes only big `me`, reads big up to `m*`, and refuses to start when it finds an
`nb`, `oa` or trie sstable (A64 Q64.7). HCD 2.0 reads `me` but writes big `nb` or `oa`, or BTI. So a node rolled back
from HCD 2.0 to DSE 5.1 during the rolling upgrade would not start with what it wrote while on HCD 2.0. The owner
decided (plan decision 3ed) that HCD 2.0 gets a writer of big `me`, the only way to keep the rollback possible during
the upgrade, and that copying DSE code is allowed for it. Rollback after the whole cluster runs HCD 2.0 is out of
scope. Q65 finds the DSE code that writes `me` (or converts newer sstables to it) and copies those files, unchanged, to
a branch of their own, where we read them.

### Rules for Q65 (read them before you start)

1. Read `collect/README.md` and Q64's "Where to read, and how to cite" first: the trees, `$BDP`, the check of the
   `6.8.65` commit and the citation forms are the same (`bdp@5.1.51:<path>:<lines>`, `bdp@6.8.65:<path>:<lines>`,
   `bdp/<path>:<lines>` for 6.9.26). Read the tags without checking out anything in either tree. `6.9.26` means the
   released build in `bdp/`, commit `0c77b67`, not the full clone's tag `6.9.26` (another commit, A59's header).
2. **Two outputs, kept apart.**
   * The **answer file** `docs/dse-to-cc5/collect/answers/A65-me-writer-sources.md` on branch `dse-to-cc5`: facts in
     words, as in Q64. Rules 2 to 7 of Q64 apply to it (no DSE code, not even short; log texts with `<x>`
     placeholders; never skip a question; "same as Apache" needs evidence; the form each question asks; hints may be
     off), and so does Q64's final check (see "How to answer").
   * The **copied files**, unchanged, on a separate orphan branch, `dse-me-writer-sources`, of
     github.com/eolivelli/cassandra (a private repository), made in group C. Never on `dse-to-cc5`, never in the
     answer file, never merged, never the head of a pull request, never pushed to any other remote or branch, and
     never part of the `dse6-pr-sync` skill's port.
3. No absolute paths of your machine, no credentials, no internal URLs, no customer names in the answer file and in
   `FILES.md` (group C). The copied files stay byte-identical to the DSE trees, comments included.
4. **What Q65 changes in the standing rules**, for Q65 only:
   * `collect/README.md` section 1 says we "must not receive, DSE code", and `AGENTS.md` says "Never commit anything
     from the DSE tree": for group C's branch only, you copy DSE files and commit them there. The answer file still
     receives no DSE code. README section 1's rule on third-party files (a non-Apache licence and not DSE's own code)
     still applies to the copy: skip them, and list each skip in `FILES.md`.
   * `AGENTS.md` ("Where to write, what to commit") says to commit only files under `docs/dse-to-cc5/collect/answers/`,
     one commit per answer file: on `dse-to-cc5` you commit only the A65 file, twice (after group B and after group
     C); on the branch `dse-me-writer-sources` you make one commit holding the copy.
   * `AGENTS.md` ("How to answer") says that a citation without the `bdp/` prefix is invalid: the forms of rule 1 are
     valid in Q65, as in Q64.
   * `AGENTS.md` says that a restarted task whose answer file already exists must stop and report: follow the restart
     lines of "How to answer" instead.

## A. What DSE has (Q65.1–Q65.4)

### Q65.1 — A tool that rewrites sstables to an older format in DSE 6

1. Does DSE 6.8.65 have a tool that rewrites DSE 6 sstables to a format DSE 5.1 reads (we think it is called
   `sstabledowngrade`)? Its script (path in the tree and in the package), its main class, its options, and the sstable
   version(s) it writes (`mc`, `md`, `me`, other).
2. The same for DSE 6.9.26: present or absent, and the files of the tool that differ from 6.8.65. Compare each file by
   its blob id, from the repository root: `git -C "$BDP" rev-parse 6.8.65:<path>` and
   `git -C bdp rev-parse HEAD:<path>`; equal ids mean the same content.
3. How it works, as numbered steps: offline or online, in place or into a new directory, snapshot first or not, what it
   does with the files it replaced, with the transaction log, with secondary index sstables.
4. What it refuses or drops: any table, column type, option or data it cannot write in the older format (with the
   message), and what it does with deletion times or TTLs the older format cannot hold.

* Hints (names may be off: search by concept and report the real name): `sstabledowngrade`, `StandaloneDowngrader`,
  `Downgrader`, `SSTableDowngrader`, `LegacyBigFormat`, `tools/bin`, `resources/cassandra/tools/bin`.
* Why we ask: a DSE tool that writes `me` from newer sstables is the closest model for our writer, and its limits are
  the limits we must check too.

### Q65.2 — Other DSE 6 code that writes big `m*`

Does any other DSE 6.8.65 or 6.9.26 code write big `mc`, `md` or `me` sstables (streaming to a DSE 5.1 peer during the
5.1 to 6 upgrade, a writer chosen by a setting or a system property, a test helper)? For each one: the class, what
chooses the older version, and the components it writes. If none, say so with the searches.

* Hints (names may be off: search by concept and report the real name): `BigFormat`, `BigVersion`, `current_version`,
  `latestVersion`, `SSTableFormat.Type`, `writer`, `streaming`.

### Q65.3 — The DSE 5.1.51 write path of a big `me` sstable

1. For each component DSE 5.1.51 writes (`Data.db`, `Index.db`, `Summary.db`, `Filter.db`, `CompressionInfo.db`,
   `Statistics.db`, `Digest.crc32`, `CRC.db`, `TOC.txt`), the class and method that write it, with `bdp@5.1.51:` file
   and lines (A64 Q64.8 gives the components and the statistics layout: do not repeat them, cite them).
2. The classes that serialize rows, cells, range tombstones, the row index of a partition, the serialization header
   and the deletion times into those files.
3. Every DSE-only change those classes have (a field, a flag, a component, an encryption or compression hook). The
   baseline is Apache Cassandra 3.11.3 (the base of DSE 5.1, A64 Q64.2), not the head of `cassandra-3.11`. If you can,
   read it in a public clone made outside both DSE trees and outside this repository, from the repository root:
   `git clone -q --depth 1 --branch cassandra-3.11.3 https://github.com/apache/cassandra.git ../apache-3.11.3`
   and check it with `git -C ../apache-3.11.3 describe --tags`, which must print `cassandra-3.11.3`. Compare file by
   file (Apache's paths start with `src/java/` where DSE 5.1's start with `dse-db/src/java/`). At the end, run the same
   check again and only then delete the clone with `rm -rf ../apache-3.11.3`. If you cannot, report only the changes
   DSE marks as its own (entries of `CHANGES-DSE.txt` or another DSE change log, `DB-` ticket numbers in comments), and
   say in the Notes that the comparison was limited to them.

* Hints (names may be off: search by concept and report the real name): `BigTableWriter`, `SSTableWriter`,
  `RowIndexEntry`, `ColumnIndex`, `IndexHelper`, `IndexSummaryBuilder`, `CompressedSequentialWriter`,
  `CompressionMetadata.Writer`, `ChecksumWriter`, `MetadataSerializer`, `StatsMetadata`, `SerializationHeader`,
  `UnfilteredSerializer`, `BloomFilterSerializer`, `SSTableTxnWriter`.

### Q65.4 — Files DSE 5.1.51 does not know

A64 already answers the transaction logs (Q64.10, Q64.13) and the start refused on an `nb`, `oa` or trie sstable
(Q64.7): cite those answers, do not answer them again. Answer only these, as numbered steps (at startup, and when a
table is opened), and say for each one: ignored, warning (the text), or refused start (the text):

1. A file in a table directory whose name parses as a component of a `me` sstable that DSE 5.1 does not know (for
   example a name of the form `me-1-big-SAI+aa+<x>.db`). Does the start check that reads `.db` file names refuse it?
2. A `TOC.txt` that lists a component DSE 5.1 does not know.

* Hints (names may be off: search by concept and report the real name): `Component.parse`, `Descriptor.fromFilename`,
  `SSTable.componentsFor`, `discoverComponentsFor`, `Directories.SSTableLister`, `StartupChecks.checkSSTablesFormat`.
* Why we ask: after a rollback a DSE 5.1 node finds whatever HCD 2.0 left in the data directories (SAI files among
  them).

## B. Test data (Q65.5)

### Q65.5 — DSE tests and test sstables of version `me`

List the DSE 5.1.51 tests that write or read `me` sstables (legacy sstable tests, tool tests), and the directories of
test sstables of version `me` (and DSE-only test data, such as sstables written by DSE 5.1 with DSE features), with the
number of files in each and their total size. Same for the tests of the tool of Q65.1 at 6.8.65.

## C. Copy the files (Q65.6)

### Q65.6 — The branch `dse-me-writer-sources`

Run each block below **from the repository root**, in the order given, as one command each. Every block starts with the
same line, which sets the paths again (your shell may forget them between commands); `$WT` is the copy's worktree, a
sibling directory of the repository, and `$L` the list of files to copy, outside both. If your full clone of
`riptano/bdp` is not at `$HOME/dev/bdp` (Q64's "Where to read"), change `BDP=` to its path in every block. **Stop and
report** when a block prints something its "Expected" line does not allow. Never `cd`, and never use `--force` in any
git command; the one exception is `git branch -D` in C7.

**C1. Checks.**
```
ROOT=$(git rev-parse --show-toplevel); WT=$(dirname "$ROOT")/me-writer-sources; L=$WT.list; BDP=$HOME/dev/bdp
git -C "$ROOT" branch --show-current; git -C "$ROOT/bdp" log -1 --format=%h --abbrev=7
git -C "$BDP" rev-parse '6.8.65^{commit}'; git -C "$ROOT" branch --list dse-me-writer-sources
git -C "$ROOT" ls-remote <remote> refs/heads/dse-me-writer-sources; ls -d "$WT" "$L" "$WT.skipped" 2>/dev/null
echo checks-done
```
`<remote>` is the name `git remote -v` shows for github.com/eolivelli/cassandra. Expected: `dse-to-cc5`, `0c77b67`,
`4a7b9ebba46f7a58048ebd13f501b06c5bebaeb5`, then only `checks-done`. If the branch exists (locally or on the remote),
or `$WT`, `$L` or `$WT.skipped` exists, stop and report, with the commit the `ls-remote` line printed if it printed
one (the copy may already be pushed, and the owner may then ask you to write only the Q65.6 section): the owner decides
what to do with them; do not delete them.

**C2. The list of files.** `$L` holds one line per file, `<tag> <path in the DSE tree>`, with `<tag>` one of `5.1.51`,
`6.8.65`, `6.9.26`. Put in it:
* every DSE source, script or test file you cited in Q65.1 to Q65.5, at the tag you cited;
* every file under these 5.1.51 directories, subdirectories included (A64 found the fork in `dse-db/`; if a directory
  is elsewhere, use the real path), where `...` is `dse-db/src/java/org/apache/cassandra`: `.../io/sstable/`,
  `.../io/compress/`, `.../io/util/`, `.../db/rows/`, `.../db/lifecycle/`, `.../utils/obs/`;
* the 5.1.51 files `.../db/SerializationHeader.java`, `.../db/ColumnIndex.java`, `.../db/RowIndexEntry.java`,
  `.../db/DeletionTime.java`, and the bloom filter files of `.../utils/` (block below);
* every file of the tool of Q65.1 at 6.8.65 and, for the files that differ (Q65.1 item 2), at 6.9.26;
* the test sstables of Q65.5.

No jars, no executables, no native libraries. One file:
```
ROOT=$(git rev-parse --show-toplevel); WT=$(dirname "$ROOT")/me-writer-sources; L=$WT.list; BDP=$HOME/dev/bdp
echo '<tag> <path>' >> "$L"
```
A directory at 5.1.51:
```
ROOT=$(git rev-parse --show-toplevel); WT=$(dirname "$ROOT")/me-writer-sources; L=$WT.list; BDP=$HOME/dev/bdp
git -C "$BDP" ls-tree -r --name-only 5.1.51 -- <directory>/ | sed 's/^/5.1.51 /' >> "$L"; wc -l < "$L"
```
A directory at 6.9.26:
```
ROOT=$(git rev-parse --show-toplevel); WT=$(dirname "$ROOT")/me-writer-sources; L=$WT.list; BDP=$HOME/dev/bdp
git -C "$ROOT/bdp" ls-tree -r --name-only HEAD -- <directory>/ | sed 's/^/6.9.26 /' >> "$L"; wc -l < "$L"
```
The bloom filter files:
```
ROOT=$(git rev-parse --show-toplevel); WT=$(dirname "$ROOT")/me-writer-sources; L=$WT.list; BDP=$HOME/dev/bdp
git -C "$BDP" ls-tree --name-only 5.1.51 -- dse-db/src/java/org/apache/cassandra/utils/ |
  grep -E '/(BloomFilter[^/]*|FilterFactory)\.java$' | sed 's/^/5.1.51 /' >> "$L"; wc -l < "$L"
```
Each of the last three blocks prints a count that must have grown. Then the size and licence checks:
```
ROOT=$(git rev-parse --show-toplevel); WT=$(dirname "$ROOT")/me-writer-sources; L=$WT.list; BDP=$HOME/dev/bdp
LC_ALL=C sort -u -o "$L" "$L"; while read t p; do
  if [ "$t" = 6.9.26 ]; then r="$ROOT/bdp"; v=HEAD; else r="$BDP"; v="$t"; fi
  z=$(git -C "$r" cat-file -s "$v:$p") || { echo "MISSING $t $p"; continue; }
  [ "$z" -le 1048576 ] || echo "BIG $t $p $z"
  case "$p" in *.db|*.crc32|*.adler32|*.sha1|*-TOC.txt) continue;; esac
  git -C "$r" show "$v:$p" | head -30 | grep -qE 'Licensed to the Apache Software Foundation|Copyright DataStax' ||
  echo "CHECK $t $p"; done < "$L"; echo list-checked
```
Expected: only `list-checked`, or `BIG`, `CHECK` and `MISSING` lines for you to settle before going on. A `MISSING`
line is a wrong tag or path in `$L`: fix it. A `BIG` file (over 1 MB) is not copied. A `CHECK` file has neither the
Apache header nor a DataStax copyright in its first 30 lines: read its header; if it is third-party (a non-Apache
licence and not DSE's own code) it is not copied; if it is DSE's own or Apache, keep it. Move each file that is not
copied from `$L` to `$WT.skipped`, one line each, `<tag> <path> third-party, skipped` or
`<tag> <path> over 1 MB, skipped`, and run the block again: it must print only the `CHECK` lines of the files you
decided to keep, then `list-checked`.

**C3. The worktree and the copy.**
```
ROOT=$(git rev-parse --show-toplevel); WT=$(dirname "$ROOT")/me-writer-sources; L=$WT.list; BDP=$HOME/dev/bdp
LC_ALL=C sort -u -o "$L" "$L"; wc -l < "$L"
git -C "$ROOT" -c submodule.recurse=false worktree add -q --no-checkout --detach "$WT" HEAD
git -C "$WT" -c submodule.recurse=false switch -q --orphan dse-me-writer-sources; ls -A "$WT"
while read t p; do mkdir -p "$WT/$t/$(dirname "$p")"
  if [ "$t" = 6.9.26 ]; then git -C "$ROOT/bdp" show "HEAD:$p"; else git -C "$BDP" show "$t:$p"; fi > "$WT/$t/$p" ||
  echo "FAILED $t $p"; done < "$L"; echo copy-done
```
Expected: a number above zero (the files in the list), `.git`, then only `copy-done`.

**C4. `FILES.md`.**
```
ROOT=$(git rev-parse --show-toplevel); WT=$(dirname "$ROOT")/me-writer-sources; L=$WT.list; BDP=$HOME/dev/bdp
{ echo '# DSE sources for the me writer (Q65)'; echo
  echo "* 5.1.51: tag 5.1.51, commit $(git -C "$BDP" rev-parse '5.1.51^{commit}')"
  echo "* 6.8.65: tag 6.8.65, commit $(git -C "$BDP" rev-parse '6.8.65^{commit}')"
  echo "* 6.9.26: commit $(git -C "$ROOT/bdp" log -1 --format=%h --abbrev=7) of the released build (no tag there)"; echo
  echo '| tag | path | lines | bytes | blob |'; echo '|---|---|---|---|---|'
  while read t p; do f="$WT/$t/$p"; n=$(wc -l < "$f"); [ ! -s "$f" ] || grep -Iq . "$f" || n=-
    echo "| $t | $p | $n | $(wc -c < "$f") | $(git hash-object --no-filters "$f") |"; done < "$L"
  [ -s "$WT.skipped" ] && { echo; echo '## Skipped'; echo; sed 's/^/* /' "$WT.skipped"; }; } > "$WT/FILES.md"
grep -nE '/home/|/Users/|\$HOME|\$BDP|https?://' "$WT/FILES.md"; echo files-md-done
```
Expected: only `files-md-done`. `FILES.md` does not list itself; the lines column is `-` for a binary file.

**C5. Stage and check.**
```
ROOT=$(git rev-parse --show-toplevel); WT=$(dirname "$ROOT")/me-writer-sources; L=$WT.list; BDP=$HOME/dev/bdp
git -C "$WT" add -A; git -C "$WT" branch --show-current; git -C "$WT" status --short --ignored | grep -v '^A '
git -C "$WT" diff --cached --name-only | grep -vE '^(5\.1\.51|6\.8\.65|6\.9\.26)/|^FILES\.md$'
P='password|secret|\.pcap$|\.jar$|\.jks$|keystore|truststore|\.pem$|\.key$|\.p12$|\.so$|\.dll$|\.exe$'
git -C "$WT" diff --cached --name-only | grep -iE "$P"; awk -F' [|] ' '$4+0 > 1048576' "$WT/FILES.md"
while read t p; do if [ "$t" = 6.9.26 ]; then b=$(git -C "$ROOT/bdp" rev-parse "HEAD:$p")
  else b=$(git -C "$BDP" rev-parse "$t:$p"); fi; [ "$b" = "$(git -C "$WT" rev-parse ":$t/$p")" ] ||
  echo "CHANGED $t $p"; done < "$L"; echo staged-done
git -C "$WT" grep --cached -nIiE 'BEGIN .*PRIVATE KEY|password *[:=]' | cut -c1-160
```
Expected: `dse-me-writer-sources`, then only `staged-done`. Then the last command's hits: look at each one. A test
default (the user `cassandra` with the password `cassandra`, a value a test sets on purpose) is fine; anything that
looks like a real credential (a private key, a password that is not a test value): stop and report, and do not
commit.

**C6. Commit and push**, as separate commands, only after C5 matched its expected lines:
```
ROOT=$(git rev-parse --show-toplevel); WT=$(dirname "$ROOT")/me-writer-sources
git -C "$WT" commit -qm "DSE sources for the me writer (Q65)" && git -C "$WT" rev-list --count HEAD
```
```
ROOT=$(git rev-parse --show-toplevel); WT=$(dirname "$ROOT")/me-writer-sources
git -C "$WT" push -q <remote> dse-me-writer-sources:refs/heads/dse-me-writer-sources
git -C "$WT" rev-parse HEAD; git -C "$ROOT" ls-remote <remote> refs/heads/dse-me-writer-sources
```
Expected: `1` (an orphan root commit); then the same commit twice. If the push is refused, stop and report.

**C7. Clean up.**
```
ROOT=$(git rev-parse --show-toplevel); WT=$(dirname "$ROOT")/me-writer-sources; L=$WT.list
git -C "$WT" ls-files | cut -d/ -f1 | LC_ALL=C sort | uniq -c; git -C "$WT" ls-files | wc -l
git -C "$WT" ls-files -z | sed -z "s|^|$WT/|" | xargs -0 cat | wc -c
git -C "$ROOT" worktree remove "$WT" && rm -f "$L" "$WT.skipped"; git -C "$ROOT" branch -D dse-me-writer-sources
git -C "$ROOT" branch --show-current
```
Expected: the number of files per tag (and `1 FILES.md`), the total number of files, the total size in bytes (write
them in the answer), then `Deleted branch dse-me-writer-sources` (the branch is on the remote) and `dse-to-cc5`. If
`worktree remove` refuses, stop and report.

In the answer, Q65.6 gives: the branch name, its commit, the number of files per tag, the total number of files and
the total size (C7), and the skipped files.

## How to answer

* The answer file `docs/dse-to-cc5/collect/answers/A65-me-writer-sources.md` starts with the header block of
  `collect/ANSWER-TEMPLATE.md`: questionnaire `Q65-me-writer-sources.md`; DSE version inspected `5.1.51` (tag `5.1.51`,
  commit `db2fde380b9f3b3d471f4f0b36b7f437d8bbb0ba`); secondary versions `6.8.65` (tag `6.8.65`, commit
  `4a7b9ebba46f7a58048ebd13f501b06c5bebaeb5`, full clone) and `6.9.26` (commit `0c77b67`, in `bdp/`); comparison
  baseline Apache Cassandra 3.11.3 (Q65.3 item 3, or "DSE-marked changes only"); Completeness
  `n answered / 6 total, k UNANSWERED`. Then one section per question, titled as here (`### Q65.1 — …`), in the
  template's form (Answer, Evidence, Confidence, Notes).
* **Order:** groups A and B, then their commit; then group C, then the second commit.
* **Commit lines**, from the repository root. First check that `git branch --show-current` prints `dse-to-cc5` (if
  not, stop and report), and run the final check below. After group B:
  ```
  git add docs/dse-to-cc5/collect/answers/A65-me-writer-sources.md && git commit -m "A65: Q65.1–Q65.5"
  ```
  Then, as a separate command, the check of what the push would send:
  ```
  git log --name-only --format= <remote>/dse-to-cc5..HEAD
  ```
  It must list only `docs/dse-to-cc5/collect/answers/A65-me-writer-sources.md`: if it lists anything else, stop and
  report, and do not push. Only then, as a separate command:
  ```
  git push <remote> HEAD:dse-to-cc5
  ```
  After group C, the same three commands with the message `A65: Q65.1–Q65.6` (set the Completeness row first). If the
  push is refused, run `git -c submodule.recurse=false pull --rebase`, run the check again, and push again only if it
  still lists only the A65 file.
  Commit only the A65 file; never commit `docs/dse-to-cc5/lab` or anything from either DSE tree; never push to
  `dse-to-cc5-integration`.
* **Final check**, before every commit: Q64's final check (its `P` pattern and its two searches, with the same rules
  for the hits), run on `docs/dse-to-cc5/collect/answers/A65-me-writer-sources.md`.
* **If your session stops in the middle**, start again with, from the repository root:
  ```
  git checkout -- docs/dse-to-cc5/collect/answers/ 2>/dev/null; git clean -n docs/dse-to-cc5/collect/answers/
  git -c submodule.recurse=false pull --ff-only
  git log -1 --format=%s -- docs/dse-to-cc5/collect/answers/A65-me-writer-sources.md
  ```
  The first line drops what an interrupted session changed and did not commit, and lists the new files it left: if it
  lists `A65-me-writer-sources.md`, delete that file with `rm`; if it lists any other file, stop and report. If the
  pull refuses to fast-forward, run `git -c submodule.recurse=false pull --rebase`, then the check of the commit lines
  (`git log --name-only --format= <remote>/dse-to-cc5..HEAD`), and `git push <remote> HEAD:dse-to-cc5` only if it
  lists only the A65 file. The last line prints: nothing, start at group A; `A65: Q65.1–Q65.5`, go on
  with group C, whose C1 stops you if a copy was already started; `A65: Q65.1–Q65.6`, Q65 is done. Never rewrite a
  section that is already committed, except for the fixes of the final check.
