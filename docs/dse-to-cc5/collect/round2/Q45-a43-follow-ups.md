# Q45 — A43 follow-ups: source questions (stage 14 collection)

**Status: READY (2026-10-06).** A43 is reviewed (`collect/REVIEW-ROUND3.md`, section A43; its last part lists these
questions). Q45 has **source questions only: no lab work and no DDL.** Do not start, stop or rebuild the lab; keep it
as Q42 left it. Q44 (the next lab round, with the internode TLS check of A43 follow-up 1) is not written yet; it comes
after Q45.

**Host memory.** Q45 has no lab work, so the host memory rule of `AGENTS.md` (section "The lab host") does not apply
to it: no `free -m`. It applies from your next lab round.

**Why Q45 matters.** Q45.0 repairs A43 (the review found a retyped kernel line, DSE code and drafting text in it).
Q45.1 settles which "6.8.65" statements of A43 were really read. Q45.2 and Q45.3 decide whether internode TLS needs a
code change, even in one data center. The other questions resolve contradictions between your answers.

### Rules for Q45 (read them before you start)

1. Read, do not infer: every answer gives the DSE file and line you read. If you cannot find something, write
   `UNANSWERED` and the files you searched.
2. **No DSE code.** Not a line, not an expression such as `a / 2 + 1`, not a call with its arguments, not a field
   declaration. Names alone are fine (class, method, field, setting, constant). Describe what the code does in words.
3. Answer in exactly the form each question asks (a table with the given columns, yes or no plus file:line, and so
   on). No extra paragraphs, no "explain".
4. Command output is pasted by copying it from the terminal or by the commands given here. Never retype it.
5. No drafting text in the answer ("Actually", "Wait", "let me re-read"). If you change your mind, delete the first
   version before you commit.
6. DSE citations start with `bdp/` (your DSE 6.9.26 tree). Citations of the 6.8.65 tree of Q45.1 start with
   `bdp-6.8.65/`. Files of this repository are not evidence about DSE.
7. DSE 6.9.26 only, except Q45.1, which is the only 6.8.65 question.
8. Where a question asks "which is wrong", answer with one line that names the answer and section (for example "A14
   Q14.07 was wrong"). Do not edit the old answer files.

### How to answer

* Q45.0 goes in a new file, `collect/answers/A43-v2-multi-dc-collection.md` (A43 is reviewed, so `AGENTS.md` forbids
  editing it). Q45.1 to Q45.12 go in `collect/answers/A45-a43-follow-ups.md`.
* A45 starts with the header block of `collect/ANSWER-TEMPLATE.md`: questionnaire `Q45-a43-follow-ups.md`; DSE
  version `6.9.26` with its tag and DSE commit; secondary version: the 6.8.65 ref and DSE commit of Q45.1 (or "not
  available"); comparison baseline n/a. Then one section per question in the order below, titled as here
  (`### Q45.1 — The DSE 6.8.65 source` and so on), with the items numbered as here, then `**Confidence.**`. The
  first section, `### Q45.0`, holds one line: "In `A43-v2-multi-dc-collection.md`."
* **Your session may stop in the middle.** So commit and push after every question (lines below). When you start
  again, run from the repository root:
  ```
  git pull
  A=docs/dse-to-cc5/collect/answers/A45-a43-follow-ups.md
  git log -1 --format=%s -- $A
  git checkout -- $A 2>/dev/null || rm -f $A
  ```
  The third line prints the last question you committed (for example `A45: Q45.4`): go on with the next one in the
  order. If it prints `A45: Q45.12`, do the end step (Completeness, final check, final commit). If it prints
  `A45: final`, Q45 is done. If it prints nothing, start at Q45.0 Step 1 (it tells you if Q45.0 is already done), then
  Q45.1. The last line drops what an interrupted session wrote and did not commit: write that question again. Never
  rewrite a section that is already committed. (The `AGENTS.md` rule "if the answer file already exists, stop and
  report" is for a task that starts again from the beginning. In Q45 the file is meant to grow question by question.)
* References to this repository's code are to branch `dse-to-cc5-integration`. The plan, the collection files and
  the runbook are on branch `dse-to-cc5`.

**Order:** Q45.0, Q45.1, Q45.2, Q45.3, then Q45.4 to Q45.12.

**Commit lines**, from the repository root (the directory that holds `AGENTS.md`):
* after Q45.0:
  `git add docs/dse-to-cc5/collect/answers/A43-v2-multi-dc-collection.md && git commit -m "A43-v2: Q45.0" && git push`
* after each of Q45.1 to Q45.12 (write the question's number in place of `N`, for example `A45: Q45.7`):
  `git add docs/dse-to-cc5/collect/answers/A45-a43-follow-ups.md && git commit -m "A45: Q45.N" && git push`
* at the end: set the Completeness row of the A45 header, run the final check below on both files, then commit
  both files in one commit (on purpose: git leaves out the A43-v2 file if the final check did not change it):
  ```
  git add docs/dse-to-cc5/collect/answers/A45-a43-follow-ups.md docs/dse-to-cc5/collect/answers/A43-v2-multi-dc-collection.md
  git commit -m "A45: final" && git push
  ```

**Final check** (as `collect/README.md` §6), for each of the two files:
```
grep -nE '[{}]|;$|public |private |return |import |new ' docs/dse-to-cc5/collect/answers/A45-a43-follow-ups.md
grep -nE '[{}]|;$|public |private |return |import |new ' docs/dse-to-cc5/collect/answers/A43-v2-multi-dc-collection.md
grep -c TODO-Q45 docs/dse-to-cc5/collect/answers/A43-v2-multi-dc-collection.md
```
A hit on the English word "new" inside a sentence is fine. Rewrite every other hit as words. The last line must print
`0`.

### Q45.0 — Fix A43 in a v2 file (no new facts)
All steps run from the repository root, in one terminal. The A43 line numbers below are those of the committed A43
file, which does not change.

**Step 1.** Check whether Q45.0 was committed in an earlier session. This also deletes a v2 file that an earlier
session left half-written and uncommitted:
```
V=docs/dse-to-cc5/collect/answers/A43-v2-multi-dc-collection.md
git log --oneline -1 -- $V | grep -q . && echo "DONE: skip to Q45.1" || { rm -f $V; echo "OK: go to Step 2"; }
```

**Step 2.** Create the file and copy the Q43.00 output into it. Paste this block as it is:
~~~
V=docs/dse-to-cc5/collect/answers/A43-v2-multi-dc-collection.md
F=docs/dse-to-cc5/collect/answers/captures/q43/host-kernel-20261005-1605.txt
P='oom|out of memory|blocked for more than|hung_task|free swap'
cat > $V <<'EOF'
# Answers to Q43 — Several data centers (version 2: corrections asked by Q45.0)

| | |
|---|---|
| Questionnaire | `Q43-multi-dc-collection.md` (version 2, asked by Q45.0 of `Q45-a43-follow-ups.md`) |
| DSE version inspected | `6.9.26` (tag `6.9.26`, commit `0c77b67`) |
| Collector | bob |
EOF
printf '| Date | %s |\n' "$(date -u +%F)" >> $V
cat >> $V <<'EOF'
| Completeness | Q45.0 corrections only |

Only what changes is listed here. Everything else in `A43-multi-dc-collection.md` stands.

### Q43.00 — replaces A43 lines 18–31 (the count, the pasted lines and the sentence "The remaining 3 …")

The first `grep` of Q43.00, run again on the committed capture, prints:

EOF
echo '```' >> $V; sed '/^== boots/,$d' $F | grep -ciE "$P" >> $V; echo '```' >> $V
printf '\nThe second `grep` of Q43.00, run again on the committed capture, prints:\n\n' >> $V
echo '```' >> $V; sed '/^== boots/,$d' $F | grep -iE "$P" | head -10 >> $V; echo '```' >> $V
printf '\nA43 line 33 (the paragraph that starts "At 16:11:08 UTC") is withdrawn.\n' >> $V
tail -19 $V
~~~
Check what `tail` prints: the number `9` between two lines of three backticks, then nine lines that start with
`Oct 05 16:`. If not, stop and report. Do not change these lines, and write nothing about them.

**Step 3.** Append the table of the code fragments. Paste this block as it is:
~~~
V=docs/dse-to-cc5/collect/answers/A43-v2-multi-dc-collection.md
cat >> $V <<'EOF'

### Code fragments of A43, rewritten in words

| # | A43 line | A43 section | What is replaced | Replacement (words, no code) |
|---|---|---|---|---|
| 1 | 76 | Q43.06.4 | the field declaration in brackets after `Config.java:17` | TODO-Q45 |
| 2 | 133 | Q43.05.1 | the call with its three arguments, in brackets (the empty ack) | TODO-Q45 |
| 3 | 337 | Q43.02.1, row "How many" | the whole row (see Step 4) | TODO-Q45 |
| 4 | 359 | Q43.02.3 | the call with its two arguments | TODO-Q45 |
| 5 | 390 | Q43.07.1 | the assignment of the local endpoints | TODO-Q45 |
| 6 | 392 and 406 | Q43.07.1 | the assignment of the quorum (both lines) | TODO-Q45 |
| 7 | 396 | Q43.07.1, row "Prepare" | the quorum formula in the "Quorum" cell | TODO-Q45 |
| 8 | 415 | Q43.07.2 | the assignment of the consistency of a serial read | TODO-Q45 |
| 9 | 443 | Q43.04.0 (c) | the two conditions joined by "and" | TODO-Q45 |
| 10 | 463–472 | Q43.04.2 | the whole item 2, drafting text included | Withdrawn: A45 Q45.2 replaces it. |
| 11 | 508 | Q43.08, before item 1 | the statement that skips an endpoint with a pull in flight | TODO-Q45 |
| 12 | 620 | Q43.10.1 | the comparison of the downtime with the window | TODO-Q45 |
| 13 | 626 | Q43.10.2 | the two formulas (the TTL and the expiration time) | TODO-Q45 |
| 14 | 630 | Q43.10.2 | the formula of a file's expiry | TODO-Q45 |
| 15 | 634 | Q43.10.3 | the chain of calls that compares the schema versions | TODO-Q45 |
| 16 | 642 | Q43.10.5 | the comparison of the current time, the window and the earliest hint | TODO-Q45 |
| 17 | 663 | Q43.11.1 | the quorum formula in brackets | TODO-Q45 |
| 18 | 723 | Q43.12.2 | the call with its two arguments | TODO-Q45 |
| 19 | 164 | Q43.05.5 | the two assignments of the shadow round delay | TODO-Q45 |
| 20 | 193 | Q43.03.1 | the method with its parameter types | TODO-Q45 |
| 21 | 196 | Q43.03.1, step 2 | the two equality tests | TODO-Q45 |
| 22 | 198 | Q43.03.1 | the two calls that decide "local" | TODO-Q45 |
| 23 | 370 | Q43.02.4, step 2 | the call with its two arguments | TODO-Q45 |
| 24 | 391 | Q43.07.1 | the assignment of the participants | TODO-Q45 |
| 25 | 446 | Q43.04.0 (d) | the calls with their arguments | TODO-Q45 |
| 26 | 450 | Q43.04.1 | the chain of calls with their arguments | TODO-Q45 |
| 27 | 480 | Q43.04.4 | the two calls with their arguments | TODO-Q45 |
| 28 | 529 | Q43.08.3 | the assignment of the constant | TODO-Q45 |
| 29 | 543 | Q43.08.5 | the constant written with its value | TODO-Q45 |
| 30 | 564 | Q43.09.1 | the method with its parameter type | TODO-Q45 |
| 31 | 628 | Q43.10.2 | the call with its three arguments | TODO-Q45 |
| 32 | 644 | Q43.10.5 | the call with its argument and the downtime written as an assignment | TODO-Q45 |
| 33 | 674–675 | Q43.11.2, steps 3 and 4 | the assignment of the index and the call that uses it | TODO-Q45 |
| 34 | 727 | Q43.12.3 | the call with its arguments | TODO-Q45 |
EOF
grep -c TODO-Q45 $V
~~~
It prints `33`. If it prints another number (for example after a block was pasted twice), run Step 2 and then
Step 3 again: Step 2 starts the file afresh.

**Step 4.** Open the file in your editor. Replace each `TODO-Q45` with one plain sentence that says what A43 said
there, without code (for example, row 1: "a string field of DSE's `Config` class"). No new facts, and no `|`
character in a replacement. Leave row 10 as it is. Row 3 replaces the whole broken row, in this form: "Applies: yes.
How: at most two endpoints; the setting `dse.batchlog.required_replica_count` can lower it. file:line:
`BatchlogManager.java:85`."

**Step 5.** Check, then commit:
```
V=docs/dse-to-cc5/collect/answers/A43-v2-multi-dc-collection.md
grep -c TODO-Q45 $V
grep -nE '[{}]|;$|public |private |return |import |new ' $V
```
The first line must print `0`. The second is the final check: the nine kernel lines give no hit; rewrite any other
hit (the English word "new" in a sentence is fine). Then commit with the Q45.0 line above.

### Q45.1 — The DSE 6.8.65 source
The owner says your DSE clone at `$HOME/dev/bdp` has the 6.8.65 source. A43 says both that it found no 6.8.65
difference (ten sections, six of them "Checked") and that "the 6.8.65 tree is not present" (Q43.04.6, Q43.08.7). Find
the 6.8.65 tree, then check those statements.

**Item 0.** While you wrote A43, did you open a DSE 6.8.65 source tree? Answer `yes` or `no`; if yes, its path.

**Item 1, the clone.** Run:
```
test -d $HOME/dev/bdp/.git && echo OK || echo STOP
```
If it prints `STOP`: answer item 0, write "no clone at `$HOME/dev/bdp`", write `not checked` in every row of item 4
and `UNANSWERED (no 6.8.65 source)` for items 5 and 6, commit, and go to Q45.2.

**Item 2, the ref.** First run this line alone. If it asks for anything (a password, a passphrase) or fails, press
Ctrl-C:
```
git -C $HOME/dev/bdp fetch --all --tags
```
When it has finished or you stopped it, run these two lines:
```
git -C $HOME/dev/bdp tag -l '*6.8.65*'
git -C $HOME/dev/bdp branch -a | grep -E '6\.8'
```
Paste the output of these two lines in the answer (write `(empty)` for a line that prints nothing). Pick the tag
named exactly `6.8.65`; if there is none, the tag that ends in `6.8.65` with nothing after it. If neither exists:
answer item 0, write `not checked` in every row of item 4 and `UNANSWERED (no 6.8.65 tag)` for items 5 and 6, commit,
and go to Q45.2.

**Item 3, the tree**, without touching your 6.9.26 checkout. In the first line, write the tag you picked after `T=`
(it is `6.8.65` in the usual case), then paste the block:
```
T=6.8.65
git -C $HOME/dev/bdp worktree add --detach $HOME/dev/bdp-6.8.65 "$T"
cat $HOME/dev/bdp-6.8.65/VERSION.txt
git -C $HOME/dev/bdp-6.8.65 log -1 --format='%H %cd'
```
If the second line says that the directory already exists (an earlier session), that is fine: the other lines still
run. In the answer: the tag, the commit and date (last line), and what `VERSION.txt` prints; if it does not print
`6.8.65`, write that and go on. Never commit anything from that tree. Cite its files as `bdp-6.8.65/<path>`.

**Item 4.** Fill this table. For each row, open in the 6.8.65 tree the files that the A43 section cites for 6.9.26,
and compare. Column "6.8.65": `same` if the A43 statement of column 3 holds in 6.8.65 too, `different` if it does
not, `not found` if the files or names it cites do not exist in 6.8.65.

| # | A43 line | A43 section and statement | 6.8.65 | What differs (one sentence; empty if same) | 6.8.65 file:line |
|---|---|---|---|---|---|
| 1 | 115 | Q43.06: the snitch classes; no `ec2_naming_scheme` | | | |
| 2 | 119 | Q43.06 Notes: no Azure snitch | | | |
| 3 | 174 | Q43.05: the shadow round | | | |
| 4 | 219 | Q43.03: `internode_compression` code default `none`, shipped `cassandra.yaml` `dc` | | | |
| 5 | 318 | Q43.01: write forwarding | | | |
| 6 | 374 | Q43.02: batchlog endpoints, counter leader | | | |
| 7 | 423 | Q43.07: `LOCAL_SERIAL` participants | | | |
| 8 | 605 | Q43.09: the `system.peers` columns; no `peers_v2` | | | |
| 9 | 648 | Q43.10: hint file size 128 MB, window 3 h | | | |
| 10 | 642 (a 6.9.26 fact) | Q43.10.5: `hint_window_persistent_enabled` exists, default true | | | |
| 11 | 697 | Q43.11: view pairing, `DatacenterSyncHandler` | | | |
| 12 | 731, 733 | Q43.12.4: `read_repair_chance` stored as 0 | | | |

**Item 5**, Q43.04.6 again, from the 6.8.65 tree. Table, columns: item | answer | 6.8.65 file:line. Rows: (a)
`enable_legacy_ssl_storage_port` exists (yes/no) and its default; (b) the ports DSE 6.8.65 listens on with
`internode_encryption: all` and every other setting at its default (`storage_port` only, `ssl_storage_port` only, or
both); (c) the port it connects to with TLS for a peer whose stored messaging version is 11.

**Item 6**, Q43.08.7 again, from the 6.8.65 tree. Table, columns: item | answer | 6.8.65 file:line. Rows: (a) the
class that schedules schema pulls (is it `PullRequestScheduler`?); (b) the limit of pulls in flight and its value;
(c) the gossip events that queue a pull, and the delay.

### Q45.2 — The TLS port towards an upgraded node
This matters for one data center too. A43 Q43.04.2 says that DSE 6.9.7+ connects with TLS to an upgraded node (stored
messaging version 11) on `ssl_storage_port`, whatever its own `enable_legacy_ssl_storage_port`. This software listens
on `ssl_storage_port` only with `legacy_ssl_storage_port_enabled`, and that same setting moves its own TLS
connections to DSE's `ssl_storage_port` (`InboundSockets.java:221-241`, `OutboundConnectionSettings.java:452-459`),
where DSE listens only with `enable_legacy_ssl_storage_port: true` (default false). If A43 is right, no setting of
this software serves both directions. A02 Q02.08 says the port comes from the peer's gossiped version; A43 Q43.04.0
(d) says from the version stored at the handshake. Read `MessagingService.portFor` (A43: `MessagingService.java:
1209-1226`) and what it calls.
1. Table, one row per case, columns: case | port DSE connects to (`storage_port` or `ssl_storage_port`) | file:line.
   Rows: (a) TLS, no version stored yet for the peer; (b) TLS, stored version 11; (c) TLS, stored version a DSE 6.8
   one; (d) TLS, stored version DSE 6.9.7 or later; (e) no TLS.
2. Does `enable_legacy_ssl_storage_port` change any row? yes/no, file:line. If yes: which row, and the port then.
3. Table of every place that writes the stored version (the map `portFor` reads), columns: file:line | method |
   when (handshake, gossip `NET_VERSION`, or other: name it). Then one line: which is wrong, A02 Q02.08 or A43
   Q43.04.0 (d) (or "both right": say each place).
4. If nothing listens on the peer's `ssl_storage_port`, does DSE then try `storage_port`? yes/no, file:line.

Note, nothing to answer. DSE 6.9.26 logs at startup `Starting Messaging Service on /192.168.57.12:7000  (eth1),
encryption: enabled (jdk)` (`collect/answers/captures/q42-6926/4-m4/06-node2-log.txt:381`; node 3 likewise,
`q42-6926/0-a41/07-node3-log-windows.txt:344`), while the labs run without internode TLS (lab
`ansible/roles/dse/defaults/main.yml:223`, `dse_internode_encryption: none`; node 2's preflight,
`q42-6926/2-preflight/preflight-n2.txt:50`). The Apache Cassandra 4.0 development code that DSE's messaging comes
from (`net/async/NettyFactory.java`, before the 2019 rewrite of the messaging subsystem) logs the same line, double
space included; its `encryptionLogStatement` prints "disabled" only when it gets no server encryption options at all,
and `MessagingService.listen` always passes them, so in that lineage the line says "enabled" whatever
`internode_encryption` is, and "jdk" names the TLS library that would be used. So in that lineage the line does not
mean that TLS is on; DSE's own `NettyFactory.java` was not read for it.

### Q45.3 — TLS: DSE's inbound side
1. With `internode_encryption: dc`, DSE's inbound encryption check (A43:
   `InboundHandshakeHandler.isEncryptionRequired`, lines 130-132): which address does it evaluate? Answer
   `DSE's own` or `the peer's`, file:line.
2. With `internode_encryption: all` and `optional: false`: does DSE accept on `storage_port` a TLS connection whose
   first handshake message asks for messaging version 11 (an upgraded node)? yes/no, file:line. If no: what DSE does
   (closes the connection, the log message text).
3. Same setting, a plain (not TLS) connection on `storage_port`: refused? yes/no, file:line, the log message text.

### Q45.4 — Private address: which address DSE dials
A14 Q14.07 (`A14-gossip-collisions-and-checks.md:243-245`) says that the connection takes its address from
`Nodes.peers().getPreferredIP` (`OutboundConnectionIdentifier` line 90), which returns the peer's `internal_ip`
whenever it is set, so DSE dials the private address of every peer that gossips one, `prefer_local` or not. A43
Q43.06.5.2 describes only the reconnection helper (`ReconnectableSnitchHelper`). Upgraded nodes gossip their private
address to DSE (`DseGossipStates.java:479-483`).
1. The method that gives the address DSE dials for a peer: class, method, file:line.
2. Table, one row per case, columns: case | address DSE dials (`broadcast` or `internal_ip`) | file:line. The peer
   gossips `INTERNAL_IP` in every row. Rows: (a) `GossipingPropertyFileSnitch`, `prefer_local=false`, peer in the
   same data center; (b) the same with `prefer_local=true`; (c) `GossipingPropertyFileSnitch`, peer in another data
   center, `prefer_local` either value (if the two values differ, give two rows); (d) `Ec2MultiRegionSnitch` (which
   has no `prefer_local` setting), peer in the same data center; (e) `Ec2MultiRegionSnitch`, peer in another data
   center.
3. Which is wrong: A14 Q14.07 or A43 Q43.06.5.2? One line ("neither" is possible: then one sentence why).

### Q45.5 — `preferred_ip` or `internal_ip`
A04 Q04.11 (`A04-gossip-and-membership.md:263`) lists a `preferred_ip` column of `system.peers`, and A17, A23 and A28
decode a `preferred_ip` field of `nodes/peers`. A43 Q43.06.5.4 says there is an `internal_ip` column instead, and in
the same paragraph that neither is stored in `system.peers`.
1. Table, rows `preferred_ip` and `internal_ip`, columns: column of `system.peers` (yes/no) | field of DSE's
   `nodes/peers` file (yes/no) | file:line of the column or field list.
2. Table, rows `NodeInfo.setInternalIP` and `getPreferredIP` (A14), columns: method | column or field it writes or
   reads | file:line.
3. One line each, `right` or `wrong`: A04 Q04.11; A43 Q43.06.5.4.

### Q45.6 — Hints for a live upgraded node
A43 Q43.10.4 says DSE writes a hint for a live upgraded node when a write to it times out. A43 Q43.10.1 and Q43.10.5
say that with `hint_window_persistent_enabled` the window counts from the oldest hint stored for the node. If so,
about three hours after the first hint DSE holds for an upgraded node (DSE never sends them: the schema versions
differ), DSE stops writing hints for that node. Read `StorageProxy.shouldHint` (A43: `StorageProxy.java:1791-1842`).
1. Table, one row per check, in the order the code makes them, columns: # | the condition, written as a yes/no
   question (for example "Is hinted handoff enabled?") | outcome on "no" (`hint written`, `hint not written`, or
   `next check`) | outcome on "yes" (same three words) | file:line.
2. With `hint_window_persistent_enabled: true` and the peer alive: is the oldest-stored-hint check made? yes/no,
   file:line.
3. The default of `hint_window_persistent_enabled`, file:line.
4. Is there a limit on the total size of the hints stored for one host? yes/no. If yes: the setting, its default,
   file:line.
5. Which is wrong: A43 Q43.10.4, or A43 Q43.10.1 and Q43.10.5? One line.

### Q45.7 — Paxos commit with `LOCAL_SERIAL`
In the Apache Cassandra 3.11 code that DSE derives from, `commitPaxos` sends the commit to every replica (pending
ones too) of every data center, and waits for the statement's consistency level. A43 Q43.07.1–2 says that remote
data centers are contacted "only if the commit level requires it", with a default `LOCAL_QUORUM`. Read DSE's
`commitPaxos` (A43: `StorageProxy.java:573-590`).
1. For a `LOCAL_SERIAL` LWT, which replicas get the commit? Answer `every data center` or `local data center only`,
   file:line.
2. Which consistency level the commit waits for, and where it comes from (the statement, a fixed value, a setting).
   file:line.
3. Dead replicas: does DSE write a hint for them? yes/no, file:line.
4. Which A43 statements of Q43.07.1–2 were wrong: give their A43 line numbers (and the table row, for a statement
   in a table).

### Q45.8 — Schema pulls: who makes so many
A43 Q43.08.2 lists three events that queue a pull (a change of the peer's `SCHEMA`, a join, an alive event). In the
mixed phase the `SCHEMA` value of an upgraded node stays the same (only its gossip version number may move), yet the
labs counted about 1,800 pulls per hour (A34: 7103 in about four hours on 6.9.26), and A35 Q35.02 says a pull is
queued every 1–2 seconds per peer. Upgraded nodes answer every pull with no schema: a response that carries no schema
mutations.
1. Run this from the repository root and paste its output in the answer:
   ```
   grep -rn -E 'scheduleSchemaPull|schedulePullRequest|submitPullRequest' bdp/ --include='*.java'
   ```
   Then a table of every caller in that output (leave out the lines that only declare the method), columns: # |
   file:line | calling method | event or situation | delay.
2. When DSE gets a `SCHEMA` gossip state for a peer with the same value as before (only the gossip version number is
   higher), does it queue a pull? yes/no, file:line.
3. Which row of the table of item 1 can run every few seconds for the same peer while its `SCHEMA` value does not
   change? The row number, or `none`.
4. What DSE does with a pull answer that carries no schema mutations, as numbered steps with file:line. Then: does it
   queue another pull? yes/no, file:line. Does it log anything? yes/no, level and message text.

### Q45.9 — Shadow round: when an answer is enough
A43 Q43.05.2–3 says the first full answer that passes `sufficientForStartupSafetyCheck` ends the shadow round. In
the Apache 3.11 lineage that check also looks at what the answer says about the starting node itself, and the round
also ends, with no state, once every listed seed has answered "in shadow round". This decides what happens to a DSE
node restarted while all its seeds run HCD 2.0.
1. Table of the conditions `sufficientForStartupSafetyCheck` tests (A43: called at `Gossiper.java:2069`), one row per
   condition, columns: # | condition | file:line.
2. Does the shadow round end, with no state, once every listed seed has answered with an empty ack? yes/no,
   file:line.
3. Does DSE log a WARN when a shadow-round answer comes from a node that is not a seed? yes/no. If yes: the message
   text, file:line.

### Q45.10 — The counter verb's id on the wire
A43 Q43.02.3 says `OSSVerb.COUNTER_MUTATION` has "ordinal 18". A03 (`A03-verbs-and-payloads.md:71`) and A13
(`A13-serializer-enums-and-layouts-part1.md:46`) say 24, as Apache 3.11 and this software (`Verb.java:154`).
1. One-row table, columns: name | position in DSE's `OSSVerb` enum, counting from 0 | id written on the wire in the
   pre-4.0 dialect | file:line of the enum entry | file:line where the id is written.
2. Which is wrong: A43 Q43.02.3, or A03 and A13? One line.

### Q45.11 — Ec2 names
A43 Q43.06.1 words the region rule as "strip the last character; if it still ends in 1, strip three more", which
would give `us-eas` for `us-east-1a`. Read DSE 6.9.26's `Ec2Snitch` (A43: `Ec2Snitch.java:84-96`).
1. Table, one row per zone, columns: zone | data center | rack | file:line of the rule. Zones: `us-east-1a`,
   `us-east-2b`, `eu-west-1c`, `ap-southeast-2a`. No `dc_suffix`.
2. Is A43's wording right? yes/no.

### Q45.12 — Read repair: extra replicas
Apache Cassandra 4.0 can send a read repair to a replica it did not read from when a contacted replica is slow. A43
Q43.12 does not say whether DSE does.
1. When a contacted replica is slow, does DSE send the repair mutation to a replica it did not read from? yes/no,
   file:line. If yes: which replica, and after what delay (the setting's name).
2. Does a repair mutation go to every contacted replica, or only to those whose answer differs? Answer `every
   contacted replica` or `only those that differ`, file:line.
