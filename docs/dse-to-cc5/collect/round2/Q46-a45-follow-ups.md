# Q46 — A45 follow-ups: four short source questions

**Status: READY (2026-10-07).** A45 and A43-v2 are reviewed (`collect/REVIEW-ROUND3.md`, section "A45 (and A43-v2)";
its last part lists these questions). Q46 has **source questions only: no lab work and no DDL.** Do not start, stop or
rebuild the lab. Q44 (the next lab round) comes after Q46.

**Host memory.** Q46 has no lab work, so the host memory rule of `AGENTS.md` (section "The lab host") does not apply
to it: no `free -m`.

**Why Q46 matters.** Q46.0 removes the DSE code left in A45 and fixes the errata of the review. Q46.1 confirms the
hint window and the TLS setting in 6.8.65. Q46.2 finds the first 6.9 release that has the TLS setting (the runbook's
configuration rule). Q46.3 is the next step on the schema-pull rate, which is still not explained.

### Rules for Q46 (read them before you start)

1. Read, do not infer: every answer gives the DSE file and line you read. If you cannot find something, write
   `UNANSWERED` and the files you searched.
2. **No DSE code, not even short.** Not a line, not an expression, not a comparison (`a < b`, `x >= y`, `x == y`), not
   an assignment (`x = 0`, `flag=true`), not a call with or without arguments (`f(x)`, `f()`), not an array access
   (`a[i]`). Names alone are fine (class, method, field, setting, constant). Describe what the code does in words.
3. **Log texts are allowed:** write each placeholder as `<x>`, never `{}`. Example: `Got schema migration response
   from <x>`.
4. Every output asked for is pasted as printed, by the commands given here. Never retype it, never shorten it, never
   leave lines out.
5. Answer in exactly the form each question asks. No extra paragraphs.
6. No drafting text ("Actually", "Wait", "let me re-read").
7. DSE citations start with `bdp/` (your DSE 6.9.26 tree) or `bdp-6.8.65/` (the 6.8.65 tree of Q45.1).

### How to answer

* Q46.0 goes in a new file, `docs/dse-to-cc5/collect/answers/A45-v2-a43-follow-ups.md` (A45 is reviewed, so
  `AGENTS.md` forbids editing it). It also carries two corrections of A43-v2 (rows 19 and 20 of
  Step 3). Q46.1 to Q46.3 go in a new file,
  `docs/dse-to-cc5/collect/answers/A46-a45-follow-ups.md`.
* A46 starts with the header block of `collect/ANSWER-TEMPLATE.md`: questionnaire `Q46-a45-follow-ups.md`; DSE version
  `6.9.26` with its tag and DSE commit; secondary version `6.8.65` (tag `6.8.65`, commit `4a7b9ebba4`); comparison
  baseline n/a; Completeness `3 answered / 3 total (Q46.1–Q46.3), k UNANSWERED` (k is the number of UNANSWERED). Then
  one section per question, titled as here (`### Q46.1 — …`), then `**Confidence.**`.
* **Your session may stop in the middle.** So commit and push after every question (lines below). When you start
  again, run from the repository root:
  ```
  git checkout -- docs/dse-to-cc5/collect/answers/ 2>/dev/null; git clean -n docs/dse-to-cc5/collect/answers/
  git pull
  git log -1 --format=%s -- docs/dse-to-cc5/collect/answers/A45-v2-a43-follow-ups.md docs/dse-to-cc5/collect/answers/A46-a45-follow-ups.md
  ```
  The first line drops what an interrupted session changed and did not commit, and lists the new files it left. If
  it lists `A45-v2-a43-follow-ups.md` or `A46-a45-follow-ups.md`, delete that file with `rm`; if it lists any other
  file, stop and report. The last line prints the last question you committed:
  * nothing: start at Q46.0;
  * `A45-v2: Q46.0`: go on with Q46.1;
  * `A46: Q46.1` or `A46: Q46.2`: go on with the next question;
  * `A46: Q46.3`: do the end step (Completeness, final check, final commit);
  * `A46: final`: Q46 is done.

  Write again the question that was interrupted. Never rewrite a section that is already committed, except for the
  fixes of the final check. (The `AGENTS.md` rule "if the answer file already exists, stop and report" is for a task
  that starts again from the beginning. In Q46 the files are meant to grow question by question.)

**Order:** Q46.0, Q46.1, Q46.2, Q46.3.

**Commit lines**, from the repository root (the directory that holds `AGENTS.md`):
* after Q46.0:
  `git add docs/dse-to-cc5/collect/answers/A45-v2-a43-follow-ups.md && git commit -m "A45-v2: Q46.0" && git push`
* after each of Q46.1 to Q46.3 (write the number in place of `N`):
  `git add docs/dse-to-cc5/collect/answers/A46-a45-follow-ups.md && git commit -m "A46: Q46.N" && git push`
* at the end: set the Completeness row of the A46 header, run the final check below, fix what it finds, then:
  ```
  git add docs/dse-to-cc5/collect/answers/A46-a45-follow-ups.md docs/dse-to-cc5/collect/answers/A45-v2-a43-follow-ups.md
  git commit -m "A46: final" && git push
  ```

**Final check**, for each of the two files (`P` holds the pattern; the `<x>` placeholders are not counted as hits;
paste the block as it is):
```
P='[{}]|;$|public |private |return |import |new | = | == | != | < | > |`[^`|]*[<>=!][^`|]*`|\w\([^)]*\)|\w=\w|\[[0-9a-z]+\]'
sed 's/<x>/X/g' docs/dse-to-cc5/collect/answers/A46-a45-follow-ups.md | grep -nE "$P"
sed 's/<x>/X/g' docs/dse-to-cc5/collect/answers/A45-v2-a43-follow-ups.md | grep -nE "$P"
grep -o TODO-Q46 docs/dse-to-cc5/collect/answers/A45-v2-a43-follow-ups.md | wc -l
```
Look at every hit. Rewrite it in words if it is DSE code. Keep it only if it is one of these: the English word "new"
in a sentence; a setting written as in its own file: `prefer_local=true` in `cassandra-rackdc.properties` (a `cassandra.yaml` setting is
written `name: value`, never `name=value`); a log text in which
every placeholder is written `<x>` (a `{` left in a log text is a hit to fix); a line of the outputs pasted by Q46.0
Step 2, Q46.1 or Q46.2; a markdown link `[text](path)`. The last line must print `0`.

### Q46.0 — A45-v2: remove the DSE code from A45 and fix the errata

No new facts, except the three items of Step 4 marked "read the source again". All steps run from the repository root,
in one terminal. The A45 and A43 line numbers below are those of the committed files, which do not change.

**Step 1.** Check whether Q46.0 was committed in an earlier session:
```
V=docs/dse-to-cc5/collect/answers/A45-v2-a43-follow-ups.md
git log --oneline -1 -- $V | grep -q . && echo "DONE: skip to Q46.1" || { rm -f $V; echo "OK: go to Step 2"; }
```

**Step 2.** Create the file with two outputs. Paste this block as it is:
~~~
V=docs/dse-to-cc5/collect/answers/A45-v2-a43-follow-ups.md
cat > $V <<'EOF'
# Answers to Q45 — A43 follow-ups (version 2: corrections asked by Q46.0)

| | |
|---|---|
| Questionnaire | `Q45-a43-follow-ups.md` (version 2, asked by Q46.0 of `Q46-a45-follow-ups.md`) |
| DSE version inspected | `6.9.26` (tag `6.9.26`, commit `0c77b67`) |
| Collector | bob |
EOF
printf '| Date | %s |\n' "$(date -u +%F)" >> $V
cat >> $V <<'EOF'
| Completeness | Q46.0 corrections only |

Only what changes is listed here. Everything else in `A45-a43-follow-ups.md` and `A43-v2-multi-dc-collection.md`
stands.

### Q45.8 item 1 — replaces the pasted output and its caption (A45 lines 224–241; the table after it stands)

The caption "declarations and test files excluded" is withdrawn. Output of the same search, file, line and name only:

EOF
echo '```' >> $V; grep -rn -o -E 'scheduleSchemaPull|schedulePullRequest|submitPullRequest' bdp/ --include='*.java' >> $V; echo '```' >> $V
printf '\n### Q45.1 item 2 — the branch list, as printed (replaces A45 line 42)\n\n' >> $V
echo '```' >> $V; git -C $HOME/dev/bdp branch -a | grep -E '6\.8' >> $V; echo '```' >> $V
grep -c 'StorageService.java' $V; grep -c '6.8.65' $V
~~~
Expected: the first number is at least `3`, the second at least `1`. Otherwise stop and report.

**Step 3.** Add the table of rewrites. Paste this block as it is:
~~~
V=docs/dse-to-cc5/collect/answers/A45-v2-a43-follow-ups.md
cat >> $V <<'EOF'

### The code, rewritten in words

| # | Line | A45 or A43-v2 place | What is removed | New text (words only, with file:line) |
|---|---|---|---|---|
| 0 | A45 84 | Q45.1 item 5, row (c) | the call with its argument | TODO-Q46 |
| 1 | A45 106 | Q45.2 row (a) | the comparison with `DSE_697` | TODO-Q46 |
| 2 | A45 107 | Q45.2 row (b) | the comparison with `DSE_697` | TODO-Q46 |
| 3 | A45 108 | Q45.2 row (c) | the comparison with `DSE_697` | TODO-Q46 |
| 4 | A45 109 | Q45.2 row (d) | the comparison with `DSE_697` | TODO-Q46 |
| 5 | A45 132 | Q45.3 item 1 | the call of the inbound check with its argument, and the assignment of the address | TODO-Q46 |
| 6 | A45 134 | Q45.3 item 2 | the call of the channel check with its argument | TODO-Q46 |
| 7 | A45 144 | Q45.4 item 1 | the call chain with its argument | TODO-Q46 |
| 8 | A45 150 | Q45.4 row (a) | the field `preferLocal` written as an assignment (keep `prefer_local=false`) | TODO-Q46 |
| 9 | A45 152 | Q45.4 row (c) | the equality test | TODO-Q46 |
| 10 | A45 153 | Q45.4 row (d) | the field `preferLocal` written as an assignment | TODO-Q46 |
| 11 | A45 192 | Q45.6 item 1, check 3 | the comparison and the assignments | TODO-Q46 |
| 12 | A45 193 | Q45.6 item 1, check 4 | the formula and the assignment | TODO-Q46 |
| 13 | A45 196 | Q45.6 item 2 | the assignments and the comparisons with true or false | TODO-Q46 |
| 14 | A45 202 | Q45.6 item 5 | the setting written as an assignment (write "with the setting `hint_window_persistent_enabled` true") | TODO-Q46 |
| 15 | A45 210 | Q45.7 item 1 | the call chain | TODO-Q46 |
| 16 | A45 274 | Q45.9 item 2 | the call and the assignment | TODO-Q46 |
| 17 | A45 290 | Q45.10 item 2 | the call that writes the id | TODO-Q46 |
| 18 | A45 319 | Q45.12 item 2 | the array access | TODO-Q46 |
| 19 | A43-v2 row 22 | Q43.03.1 (A43 line 198) | nothing: the row left out a case | the same sentence plus the case where a data center is not yet known, as A43 line 198 says: TODO-Q46 |
| 20 | A43-v2 row 32 | Q43.10.5 (A43 line 644) | nothing: the row described A43 line 642 | the rewrite of A43 line 644, in words: TODO-Q46 |

### Q45.1 item 0

The sentence "not present" was in Q43.04.6 and Q43.08.7, not in the A43 header.

### Q45.3 item 3, Q45.8 item 4, Q45.9 item 3: the log texts (read the source again)

| Item | Level | Text, with `<x>` for each placeholder | file:line |
|---|---|---|---|
| Q45.3 item 3 | TODO-Q46 | TODO-Q46 | TODO-Q46 |
| Q45.8 item 4, first text | TODO-Q46 | TODO-Q46 | TODO-Q46 |
| Q45.8 item 4, second text | TODO-Q46 | TODO-Q46 | TODO-Q46 |
| Q45.9 item 3 | TODO-Q46 | TODO-Q46 | TODO-Q46 |

### Q45.4 item 3

The answer is "A14 Q14.07 was wrong". The sentence after it ("neither was complete") is withdrawn.

### Q45.5 item 2 (read the source again)

| Method asked | Exists in DSE 6.9.26? | If not: the method that does the same, and its class | file:line |
|---|---|---|---|
| `NodeInfo.setInternalIP` | TODO-Q46 | TODO-Q46 | TODO-Q46 |
| `getPreferredIP` | TODO-Q46 | TODO-Q46 | TODO-Q46 |

### Q45.5 item 3

The sentence about which class serves `system.peers` and the `nodes/peers` files is withdrawn. The column facts stand.

### Q45.8 item 3

Withdrawn: it rests on a statement about the upgraded nodes (their `SCHEMA` version rises every round) that is wrong.

### Q45.12 item 1 (read the source again)

| The table option or setting that sets the delay | file:line |
|---|---|
| TODO-Q46 | TODO-Q46 |
EOF
grep -o TODO-Q46 $V | wc -l
~~~
Expected: `41`. Otherwise stop and report.

**Step 4.** Open `docs/dse-to-cc5/collect/answers/A45-v2-a43-follow-ups.md` in your editor and replace every
`TODO-Q46`:
* Rows 0–18: read the A45 line named in column "Line". Write the same fact in words only, with the file:line A45
  gives.
  Example for row 1: "for a peer with no stored version, DSE uses the default version, which counts as `DSE_697` or
  later, so it chooses `storage_port`; `bdp/…/MessagingService.java:1220-1225`".
* Rows 19 and 20: read the A43 line named. Write it in words only.
* The log texts: read the DSE source again for each one. Your earlier texts are in
  `git show 7749cc452c:docs/dse-to-cc5/collect/answers/A45-a43-follow-ups.md` (Q45.3, Q45.8 and Q45.9), but the
  file:line must come from the source. Write every placeholder as `<x>`.
* Q45.5 item 2 and Q45.12 item 1: read the source again; write `not found` in a cell if you cannot find it.

Then run the final check on this file, fix what it finds, and commit with the Q46.0 line.

### Q46.1 — DSE 6.8.65: four settings, pasted

Run these two lines from the repository root and paste their output (write `(empty)` for a line that prints nothing):
```
git -C $HOME/dev/bdp-6.8.65 grep -n -o -E 'hint_window_persistent_enabled|max_hint_window_in_ms|internode_compression' -- dse-db/src/java/org/apache/cassandra/config/Config.java
git -C $HOME/dev/bdp-6.8.65 grep -l enable_legacy_ssl_storage_port -- dse-db/src/java
```
If the first line says "cannot change to" or "No such file": run `ls $HOME/dev/bdp-6.8.65` and paste its output,
write `UNANSWERED (path)` and go to Q46.2.

Then one table:

| Question | Answer | file:line |
|---|---|---|
| The default of `hint_window_persistent_enabled` in 6.8.65, in words (or "the setting does not exist") | | |
| The default of `max_hint_window_in_ms` in 6.8.65, in words | | |

### Q46.2 — Which DSE 6.9 releases have `enable_legacy_ssl_storage_port`

Run this line and paste its output. It prints one line per tag, in version order, with three numbers of DSE source
files: those that name the setting; those that name `DSE_697` (the 6.9.7 version constant); those that name
`ssl_storage_port` (every 6.9 tag has it: if this third number is `0`, the tag or the path is wrong; stop and report):
```
for t in $(git -C $HOME/dev/bdp tag -l --sort=v:refname '6.9.*' | grep -v rc); do echo "$t $(git -C $HOME/dev/bdp grep -l enable_legacy_ssl_storage_port $t -- dse-db/src/java | wc -l) $(git -C $HOME/dev/bdp grep -l DSE_697 $t -- dse-db/src/java | wc -l) $(git -C $HOME/dev/bdp grep -l ssl_storage_port $t -- dse-db/src/java | wc -l)"; done
```
Then write one line: "first 6.9 tag whose first number is above 0: `<tag>`" (or "none").

### Q46.3 — Does DSE log why it pulls the schema

`MigrationManager.scheduleSchemaPull` (`bdp/dse-db/src/java/org/apache/cassandra/schema/MigrationManager.java:69`)
receives a reason. Answer in this form; write `n/a` in the "If yes" rows when the first answer is no:

| Question | Answer |
|---|---|
| Is the reason written to a log? | yes / no, file:line |
| If yes: the log level | |
| If yes: the logger's class | |
| If yes: the text, with `<x>` for each placeholder | |
| If yes: logged on every call, or only when a pull is scheduled? | |
| Every `logback.xml` in `bdp/` outside test directories: its path, and whether that level is enabled for that class | one line per file |
