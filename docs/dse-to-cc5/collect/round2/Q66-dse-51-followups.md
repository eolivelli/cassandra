# Q66 — DSE 5.1: follow-up questions from the A64 analysis

**Status: READY (2026-11-04).** Q66 has **source questions only: no lab work, no build, no DDL.** Do not start, stop,
rebuild or destroy the lab, and do not build anything. Where a question needs a running DSE 5.1 node to be settled, it
asks only what the source and the packaging decide, and says that the run-time check is a later lab task: do not run
it.

**Why Q66 matters.** A64 answered Q64, the facts about DSE 5.1.51. The engineering side analysed A64 against the DSE 6
compatibility work (patches P00 to P26 of `plan/patches.md`). The owner then decided (plan decisions 3ee and 3ef) that
DSE 5.1 support is a later series of patches, P27 onward, on top of P00 to P26, and that it supports DSE 5.1.51 only.
The analysis proposed this series (the series plan may still renumber or merge them):

* P27: fixtures written by DSE 5.1.51;
* P28: a node-wide mode for a DSE 5.1 source, and one rule that recognises a DSE 5.1 peer;
* P29: start-up checks of the files a DSE 5.1 node must be able to read again;
* P30: reading DSE 5.1's `system.local` and `system.peers` sstables;
* P31: wire details of DSE 5.1 (read limits, repair messages, Thrift reads, the read guard);
* P32: handshake, gossip and TLS with DSE 5.1 nodes;
* P33: access control and non-core features of DSE 5.1;
* P34: a writer of big `me` sstables (Q65 feeds it);
* P35 to P37: the preflight tool for a DSE 5.1 node, its schema and its Paxos rollback;
* a runbook for DSE 5.1 and a lab matrix with real DSE 5.1.51 nodes.

The analysis left gaps in A64 that block parts of that series, and it found places where two A64 answers contradict
each other. Q66 asks only those gaps. Each question says what A64 already found (`Q64.mm` means the section of
`collect/answers/A64-dse-51.md` for question `Q64.mm`; `Q64.mm.n` is item `n` of that section): do not repeat it, cite
it, and answer only what is asked. Where we know how DSE 6 or HCD 2.0 behaves, the question says so, as context; these
are **not** facts about DSE 5.1. Where public Apache Cassandra 3.11 gives a value, the question gives it as "Apache 3.11
(public, to confirm in DSE 5.1)": tell us whether DSE 5.1.51 has the same value or behaviour or another one, with the
DSE file and line.

### Rules for Q66 (read them before you start)

1. Read `collect/README.md` first: its rules apply in full (facts, not code; evidence as `path:lines`; confidence;
   `UNANSWERED` with one sentence saying why), and so do those of `AGENTS.md`, except the four rules (one of the README,
   three of `AGENTS.md`) that rule 10 below replaces for Q66. Rules 2 to 8 of Q64 (`collect/round2/Q64-dse-51.md`,
   section "Rules for Q64") apply to Q66 as written there; the most important ones are repeated here.
2. **No DSE code, not even short.** Not a line, not an expression, not a comparison (`a < b`, `x >= y`, `x == y`), not
   an assignment (`x = 0`, `flag=true`), not a call with or without arguments (`f(x)`, `f()`), not an array access
   (`a[i]`). Names alone are fine (class, method, field, enum constant, setting, system property, table, column, file).
   Values are fine (numbers, strings, ordinals). Describe what the code does in words.
3. **Log texts are allowed:** write each placeholder as `<x>`, never `{}`.
4. **Never skip a question or an item.** If a fact is absent from the DSE 5.1.51 tree, say so: "absent in DSE 5.1",
   with the files and searches that show it. That is an answer, not a gap. If you cannot find something, write
   `UNANSWERED` and the files you searched.
5. Answer in the form each question asks: a table for a layout (README section 4), numbered steps for a behaviour
   (README section 5), the table to fill where a question gives one, short sentences otherwise. No drafting text
   ("Actually", "Wait", "let me re-read").
6. **Hints may be off.** Class and file names in the questions come from A64, from DSE 6.9, from Apache 3.11 or from our
   guesses. Every hint line says "names may be off: search by concept and report the real name". When a name does not
   match, search for what the question says the code does, and report the name DSE 5.1.51 really uses.
7. **No absolute paths of your machine, no credentials, no internal URLs, no customer names** in the answer. The
   commands below name your full clone by `"${BDP:?}"`; in the answer, write only the citation forms of the next
   section.
8. **Do not edit A64.** When a Q66 answer shows that a sentence of A64 is wrong, say so in the A66 answer: name the
   A64 section and item, quote the wrong sentence in a few words, and give the corrected fact. Questions Q66.5 and Q66.7
   ask for this explicitly.
9. **Nothing from a running node.** Where an item says "later lab task", do not try to run it; answer from the source
   and the packaging only.
10. **What Q66 changes in the standing rules**, for Q66 only (Q64's rule 9, without its
    `<repository name>@<tag>` citation form, which Q66 does not need: the fork is in `dse-db/`, Q64.2.1):
    * README section 2 makes DSE 6.9 the primary version: in Q66 the primary version is DSE 5.1.51 (below), and DSE
      6.9.26 and 6.8.65 are secondary, read only where a question asks for them.
    * `AGENTS.md` ("How to answer") says that a citation without the `bdp/` prefix is invalid: in Q66 the form
      `bdp@<tag>:<path>:<lines>` of the next section is valid too.
    * `AGENTS.md` ("Where to write, what to commit") asks for one commit per answer file: in Q66 you commit and push the
      one answer file once per group (below).
    * `AGENTS.md` says that a restarted task whose answer file already exists must stop and report: in Q66 the file is
      meant to grow group by group, so when you start again you follow the restart lines below instead.

### Where to read, and how to cite

The trees are the ones of Q64 ("Where to read, and how to cite"):

* `bdp/`, the shallow clone inside this repository, checked out at commit `0c77b67`, the released DSE 6.9.26 build.
  Cite it as `bdp/<path>:<lines>`. `6.9.26` in Q66 always means this build, not the full clone's tag `6.9.26`, which is
  another commit (`fc0a495`, A59's header).
* the full clone of `riptano/bdp` at `$HOME/dev/bdp`. Run `BDP=$HOME/dev/bdp` in your shell; if the directory is
  elsewhere, set `BDP` to it. Your shell may forget it between commands, so every command of Q66 writes it as
  `"${BDP:?}"`: when `BDP` is not set, the command stops with the error `BDP: parameter null or not set` instead of
  running in the wrong repository. When you see that error, run `BDP=$HOME/dev/bdp` again and repeat the command.

Before the first question, run these three checks from the repository root:
```
git -C bdp log -1 --format=%h --abbrev=7
git -C "${BDP:?}" rev-parse '6.8.65^{commit}'
git -C "${BDP:?}" rev-parse '5.1.51^{commit}'
```
They must print `0c77b67`, `4a7b9ebba46f7a58048ebd13f501b06c5bebaeb5` and `db2fde380b9f3b3d471f4f0b36b7f437d8bbb0ba`
(the commits A64's header recorded). If any line differs, or there is no full clone, stop and report. Read every tag
**without checking out anything**: never check out, fetch or create a worktree in either tree.

**DSE 5.1.51** (tag `5.1.51`) is the primary version of Q66 (decision 3ef: no other 5.1.x release is read). Its
Cassandra fork is the module `dse-db/` and its DSE layer is in `dse-core/` and the other `dse-*` modules (Q64.2). The
commands:

* list files: `git -C "${BDP:?}" ls-tree -r --name-only 5.1.51 | grep '<part of a path>'`;
* search Java files: `git -C "${BDP:?}" grep -n -F '<text>' 5.1.51 -- '*.java'`;
* search every file: `git -C "${BDP:?}" grep -n -F '<text>' 5.1.51`;
* read a file with line numbers: `git -C "${BDP:?}" show 5.1.51:<path> | cat -n`.

`git grep` prints each hit as `5.1.51:<path>:<line>:<text>`; cite it as `bdp@5.1.51:<path>:<lines>`. **DSE 6.8.65** is
read the same way at the tag `6.8.65` and cited as `bdp@6.8.65:<path>:<lines>`. **DSE 6.9.26** is read in `bdp/`, for
example `git -C bdp grep -n -F '<text>' HEAD -- '*.java'` (hits print as `HEAD:<path>:<line>:<text>`), and cited as
`bdp/<path>:<lines>`.

### How to answer

* The answers go in a new file, `docs/dse-to-cc5/collect/answers/A66-dse-51-followups.md`.
* It starts with the header block of `collect/ANSWER-TEMPLATE.md`: questionnaire `Q66-dse-51-followups.md`; DSE version
  inspected `5.1.51` (tag `5.1.51`, commit `db2fde380b9f3b3d471f4f0b36b7f437d8bbb0ba`); secondary versions `6.9.26`
  (the released build, commit `0c77b67`, in `bdp/`) and `6.8.65` (tag `6.8.65`, commit
  `4a7b9ebba46f7a58048ebd13f501b06c5bebaeb5`, in the full clone), read only where a question asks; comparison baseline
  Apache Cassandra `cassandra-3.11` (the values quoted in Q66); Completeness `n answered / 10 total, k UNANSWERED`.
  Then one section per question, titled as here (`### Q66.1 — …`), in the template's form (Answer, Evidence,
  Confidence, Notes).
* **Your session may stop in the middle.** So commit and push after every group (A to C below). When you start again,
  run from the repository root:
  ```
  git checkout -- docs/dse-to-cc5/collect/answers/ 2>/dev/null; git clean -n docs/dse-to-cc5/collect/answers/
  git -c submodule.recurse=false pull --ff-only
  git log -1 --format=%s -- docs/dse-to-cc5/collect/answers/A66-dse-51-followups.md
  ```
  The first line drops what an interrupted session changed and did not commit, and lists the new files it left. If it
  lists `A66-dse-51-followups.md`, delete that file with `rm`; if it lists any other file, stop and report. If the
  pull refuses to fast-forward (a commit of yours was not pushed), run `git -c submodule.recurse=false pull --rebase`,
  then the check and the push of the commit lines below. The last line prints the last group you committed:
  * nothing: start at group A;
  * `A66: Q66.1–Q66.4`: go on with group B (Q66.5);
  * `A66: Q66.1–Q66.7`: go on with group C (Q66.8);
  * `A66: Q66.1–Q66.10`: Q66 is done.

  Never rewrite a section that is already committed, except for the fixes of the final check.
* **Commit lines**, from the repository root, after each group, and only at the end of a group (write the number of the
  group's last question in place of `<n>`: 4, 7, 10). First check that `git branch --show-current` prints `dse-to-cc5`
  (if not, stop and report), and run the final check below. Before the last commit (group C), set the Completeness row
  of the header. Then:
  ```
  git add docs/dse-to-cc5/collect/answers/A66-dse-51-followups.md && git commit -m "A66: Q66.1–Q66.<n>"
  ```
  Then, as a separate command, the check of what the push would send:
  ```
  git log --name-only --format= <remote>/dse-to-cc5..HEAD
  ```
  It must list only `docs/dse-to-cc5/collect/answers/A66-dse-51-followups.md` (once per commit not yet pushed): if it
  lists anything else, stop and report, and do not push. Only then, as a separate command:
  ```
  git push <remote> HEAD:dse-to-cc5
  ```
  `<remote>` is the name `git remote -v` shows for github.com/eolivelli/cassandra. If the push is refused, run
  `git -c submodule.recurse=false pull --rebase`, run the check again, and push again only if it still lists only the
  A66 file. Commit only the A66 file; never commit `docs/dse-to-cc5/lab` or anything from either DSE tree; never push
  to `dse-to-cc5-integration`.
* **Final check**, before every commit. It is Q64's final check, run on the A66 file. `P` holds Q64's pattern, built
  here in two parts so that the lines fit; the first three lines below are **one command** (the first two end with a
  backslash): paste them together. The `<x>` placeholders are not counted as hits. The fourth line is a second command:
  ```
  P='[{}]|;$|public |private |return |import |new | = | == | != | < | > |' && \
  P="$P"'`[^`|]*[<>=!][^`|]*`|\w\([^)]*\)|\w=\w|\[[0-9a-z]+\]' && \
  sed 's/<x>/X/g' docs/dse-to-cc5/collect/answers/A66-dse-51-followups.md | grep -nE "${P:?}"
  grep -nE '/home/|/Users/|\$HOME|\$\{?BDP' docs/dse-to-cc5/collect/answers/A66-dse-51-followups.md
  ```
  Look at every hit of the first search. Rewrite it in words if it is DSE code. Keep it only if it is one of these:
  the English word "new" in a sentence; a setting written as in its own file (`name: value`); a system property written
  as on a command line (`-Dcassandra.start_rpc=true`); a log text in which every placeholder is written `<x>`; a value
  quoted from this questionnaire; a markdown link `[text](path)`. The second search must print nothing: replace each
  hit with a citation form of "Where to read, and how to cite".

**Order:** the groups in order, A to C; inside a group, the questions in order.

---

## A. Node identity and gossip (Q66.1–Q66.4)

### Q66.1 — The DSE columns in the `system.local` and `system.peers` sstables

A64 found that DSE 5.1.51 adds the columns `workload`, `workloads`, `graph`, `dse_version` and `server_id` to the
in-memory definitions of `system.local` and `system.peers` at every start, and that `EndpointStatePersister` writes them
(Q64.15.1, Q64.15.4). Whether the sstables DSE 5.1.51 flushes for those tables name these columns in their serialization
header was not read (Q64.15 Notes); the effect at read time of a system sstable with unknown columns stayed `UNANSWERED`
(Q64.13.2). HCD 2.0 refuses to read an sstable whose header names a column that is neither in the table nor among its
dropped columns, so this decides whether the first HCD 2.0 start on a DSE 5.1 node fails.

1. **The flush.** As numbered steps: when a memtable of `system.local` or `system.peers` is flushed, which column set
   goes into the serialization header (`Statistics.db`) of the new sstable: every column of the in-memory table
   definition, or only the columns some row of that memtable wrote? Give the class and method that build the header
   for the flush. Apache 3.11 (public, to confirm in DSE 5.1): the flush header holds only the columns that the
   memtable's rows used (a collector of the columns of each update).
2. **The writes.** Does `EndpointStatePersister` (or any other writer) write each of the five columns in every case,
   or only some of them in some cases? Fill one row per column; in the last column name the workloads or settings
   under which it is written (Cassandra only, Search, Graph, Analytics, a node that is not multi-instance, so with no
   server id):

   | Column | In the local row | In peer rows | Written as a null (a deletion) when there is no value | Written when |
   |---|---|---|---|---|
   | `workload` | | | | |
   | `workloads` | | | | |
   | `graph` | | | | |
   | `dse_version` | | | | |
   | `server_id` | | | | |
3. **Compaction.** When sstables of these tables are compacted, which column set goes into the header of the result:
   the union of the input headers, the in-memory table definition, or another set? Class and method. Apache 3.11
   (public, to confirm in DSE 5.1): the compaction writers build it from the headers of the input sstables (their
   union).
4. **The order at start.** As numbered steps from the start of the process: when does `DseDaemon` add the five columns,
   compared with the replay of the commit log, the first read of `system.local` (the system keyspace check), and the
   first write by `EndpointStatePersister`? If the commit log is replayed before the columns exist, what happens to a
   logged mutation of `system.local` or `system.peers` that names them (the error text, or skipped, or applied)?
5. **The commit log.** Are the writes of item 2 logged in the commit log (durable writes of the `system` keyspace,
   and the write path the persister uses)? After `nodetool drain` (which `dse cassandra-stop` runs, Q64.66), are
   `system.local` and `system.peers` flushed, and can commit log segments holding such mutations remain on disk?
6. **The tool for the later lab dump.** Which offline tool of DSE 5.1.51 prints the column names of an sstable's
   serialization header (for example `sstablemetadata`, or another), its script path in the tree, its main class, and
   the option and output lines that show the regular and static columns. The dump itself, on the sstables of a real
   DSE 5.1.51 node with and without Search and Graph, is a later lab task.

* Hints (names may be off: search by concept and report the real name): `Memtable`, `FlushRunnable`, `ColumnsCollector`,
  `SerializationHeader`, `SerializationHeader.make`, `CompactionTask`, `DefaultCompactionWriter`,
  `CompactionAwareWriter`, `DseDaemon`, `EndpointStatePersister`, `SystemKeyspace.checkHealth`, `CommitLog.recover`,
  `SSTableMetadataViewer`, `sstablemetadata`.
* Why we ask: P30 reads these sstables on the first HCD 2.0 start and must know whether the five columns are in their
  headers; P27's fixtures must hold them if they are; the preflight for a 5.1 node (P35) checks it before the first
  node is upgraded.

### Q66.2 — The `RELEASE_VERSION` string of a DSE 5.1.51 node

A64 derived `3.11.3.5151` from the build rule of `dse-db/build.gradle` (the base `3.11.3` and the DSE version without
dots) and from test strings of other releases (`3.11.3.5118`, `3.11.3.5113`), with MEDIUM confidence (Q64.2.2; Q64.3
rates the same form HIGH, from the same evidence).
It also noted that `gradle/version.gradle:9` sets a version too, and that it did not find which assignment wins for the
jar (Q64.2 Notes). The string a running node gossips is a later lab task; here we ask what the build decides.

1. **The two assignments.** As numbered steps, in the order Gradle evaluates them: where `gradle/version.gradle` is
   applied (which file applies it, and to which projects), where `dse-db/build.gradle` sets its own version, and which
   value the project `dse-db` has when its resources are processed. Give the files and lines. If the files do not
   decide it without a build, say so (`UNANSWERED` with the reason) and give both candidate values for 5.1.51.
2. **The resource file.** Q64.2.2 found that the resource processing of `dse-db/build.gradle` fills `CassandraVersion`
   in `dse-db/src/resources/org/apache/cassandra/config/version.properties` with the project version. Only this is
   asked: is that value taken when the task runs (after every build file was evaluated) or when `dse-db/build.gradle`
   is evaluated (before a later assignment could change it)? File and line.
3. **The packaged jar.** The file name of the Cassandra fork's jar in the packages and the tarball of 5.1.51 (as the
   packaging lists name it), and whether that name carries the version.
4. **Other places that show the string.** Search the 5.1.51 tree, the 6.8.65 tree and `bdp/` for a release string of
   the form `3.11.3.5` followed by digits:
   ```
   git -C "${BDP:?}" grep -n -E '3\.11\.3\.5[0-9]+' 5.1.51
   git -C "${BDP:?}" grep -n -E '3\.11\.3\.5[0-9]+' 6.8.65
   git -C bdp grep -n -E '3\.11\.3\.5[0-9]+' HEAD
   ```
   Do not paste the matched lines (they can hold code): for each hit give the file, the line, the version string and
   the kind of file (a test, test data, a constant, a document). If a command prints more than 30 hits, list the first
   30 and give the count.
5. **How DSE 6 reads it.** Q64.42 (its table, row 3, and item 1.2) already covers the serial echo constant and the
   minimum-version users of `ProductVersion`: do not repeat them. Does any **other** code of 6.8.65 or 6.9.26 parse or
   compare a `3.11.3.<x>` release string (for example the upgrade check or the version barrier)? Name each and what it
   decides, or say "none" with the searches.

* Hints (names may be off: search by concept and report the real name): `gradle/version.gradle`, `build.gradle`,
  `settings.gradle`, `processResources`, `expand`, `filter`, `ReplaceTokens`, `version.properties`, `debian/*.install`,
  `redhat/dse.spec`, `gradle/dist.gradle`, `ProductVersion`, `SERIAL_ECHO_VERSION_51`.
* Why we ask: the rule that recognises a DSE 5.1 peer (P28) matches its `RELEASE_VERSION`, and P32 seeds the dialect
  of saved peers from it; the preflight (P35) checks the release of each node. A wrong form makes HCD 2.0 treat a 5.1
  node as a plain Apache 3.11 peer.

### Q66.3 — DSE 5.1.51 reading the DSE gossip state that HCD 2.0 publishes

A64 described the JSON of `DSE_GOSSIP_STATE` (ordinal 9, `X_11_PADDING`), its fields and types (`active` is a JSON
boolean), and how `EndpointStateTracker` reads a peer's state (Q64.49.1, Q64.49.2). It found that unknown keys are left
in the map and never read (Q64.49.2.3), and, by reading `DseVersionNotifier` and the persister together, that a peer
with no state at all counts as DSE 4.8.0 in the cluster minimum (Q64.49.2.2, MEDIUM), which locks `DseRoleManager` and
`DigestTokensManager` (Q64.57.5).

For context (HCD 2.0, not DSE 5.1): in DSE 6 compatibility mode an HCD 2.0 node publishes in ordinal 9 a JSON object
with the keys `cluster_name` (string), `dse_version` (string, `6.8.1` by default), `graph` (boolean false), `workload`
(string `Cassandra`), `workloads` (string `Cassandra`), `active` (the **string** `"true"`, not a boolean) and
`partitioner_name` (string). With the system property `cassandra.internode_compatibility_mode.dse_version` set to
`none` it publishes no ordinal 9 at all.

1. **`active` as a string.** As numbered steps: how `EndpointStateTracker` (or the class that reads it) turns the
   `active` field into a value. What happens when the field is the JSON string `"true"`: read as true, read as false,
   or an exception? If an exception: its class, where it is caught, the log text and level, and whether the other
   fields of the same state (`workloads`, `graph`, `dse_version`) are still recorded for that event. Same for `graph`
   written as a string. (A missing `health` reads as 0, Q64.49.2.4: do not repeat it.)
2. **A peer with no `DSE_GOSSIP_STATE`.** Confirm or correct Q64.49.2.2 as numbered steps, from the gossip event to the
   cluster minimum: what the workload lookup returns for such a peer (a) when `system.peers` has no row for it, and
   (b) when `system.peers` still holds the row written while that node ran DSE 5.1.51, with `dse_version` `5.1.51` and
   its workloads. In case (b), does `DseVersionNotifier` use the saved `dse_version` of `system.peers`, and what clears
   it? Give the version each case counts.
3. **A `dse_version` that does not parse.** HCD 2.0 does not send one on purpose; we ask in case of a wrong setting.
   What happens when the field holds a string that is not a version (for example an empty string, or `abc`): the
   exception or log text and level, how often it is logged, and the version the peer counts as.
4. **Log noise.** List every log line at info level or above that DSE 5.1.51 writes when it processes the state of
   the context paragraph, with how often (once, once per event, once per gossip round).

The behaviour with a real HCD 2.0 node publishing `6.8.1`, and with `none`, is a later lab task.

* Hints (names may be off: search by concept and report the real name): `EndpointStateTracker.updateState`,
  `DseState`, `DseState.getActiveStatus`, `DseVersionNotifier`, `EndpointStatePersister.getWorkloads`,
  `JsonUtils`, `jackson`, `ClassCastException`.
* Why we ask: P32 decides what HCD 2.0 publishes in ordinal 9 to DSE 5.1 nodes (the `dse_version` rule, the type of
  `active`) and whether the value `none` of that property must be refused for a 5.1 source; P28 shares the rule.

### Q66.4 — Gossip: does DSE 5.1.51 fire its listeners for states it already has?

A64 described the gossip messages, the application states and what DSE 5.1.51 does with an unknown ordinal (Q64.33,
Q64.48, Q64.50.1), but not how it applies a received endpoint state. With DSE 6.8.65 the DSE 6 work observed that when
every gossip round from an HCD 2.0 node carried all of that node's states, the DSE node handled `STATUS` as new each
time ("state jump to NORMAL"), updated its topology for `DC` and `RACK`, asked for a schema pull and rewrote its
`system.peers` row, about every 1.3 seconds. An HCD 2.0 node sends all its own states in every answer to a digest, to
any peer it does not identify as a DSE node (CASSANDRA-19983 behaviour); P12 sends only the requested states to DSE 6
nodes. Apache 3.11 (public, to confirm in DSE 5.1): in Apache 3.11.3, the base of DSE 5.1 (Q64.2.2),
`Gossiper.applyNewStates` stores every received state and calls the change listeners for each of them, whether or not
the local copy already had that value at that version. From Apache 3.11.5 (CASSANDRA-15097, "Avoid updating unchanged
gossip states") it calls them only for the states whose version is above the local copy's. DSE 5.1.51 carries selected
later Apache changes (Q64.2.3), so it may have either behaviour.

1. **Applying a received state.** As numbered steps, from the receipt of a `GOSSIP_DIGEST_ACK` or `GOSSIP_DIGEST_ACK2`
   to the listeners: how DSE 5.1.51 compares the received generation and maximum version with its own copy, which
   states it stores, and for which states it calls the change listeners: every state in the message, or only those
   whose version is above the version of its local copy. Also say whether DSE 5.1.51 has CASSANDRA-15097: search
   `git -C "${BDP:?}" grep -n -F '15097' 5.1.51 -- dse-db/CHANGES.txt`, and give the line if there is one (the code of
   `applyNewStates` decides, not the change log: give both).
2. **Sending.** Which states DSE 5.1.51 puts in its answer to a digest: only those above the version the digest asks
   for, or all of them; and when it sends the whole state (no local copy, an older generation).
3. **The listeners.** Fill the table for a change notification that carries a value equal to the one already held (the
   same text), for each state an HCD 2.0 node publishes. One row per listener that reacts; "nothing" is a valid answer.

   | State | Listener (class) | What it does with an unchanged value | Log text and level | Writes to a table |
   |---|---|---|---|---|
   | `STATUS` (NORMAL) | | | | |
   | `DC`, `RACK` | | | | |
   | `SCHEMA` | | | | |
   | `RELEASE_VERSION` | | | | |
   | `NET_VERSION` | | | | |
   | `HOST_ID`, `TOKENS` | | | | |
   | `RPC_ADDRESS`, `RPC_READY` | | | | |
   | `LOAD`, `SEVERITY` | | | | |
   | `INTERNAL_IP` | | | | |
   | `X_11_PADDING` (ordinal 9) | | | | |
   | `X1` to `X6` (ordinals 15 to 20, where HCD 2.0 sends states of its own) | | | | |
   | any other ordinal from 0 to 24 that has a listener | | | | |

4. **The result.** In one or two sentences: on these facts, does a DSE 5.1.51 node do work for every gossip round from
   a peer that sends all its states, and which work?

Confirming it with an HCD 2.0 node in the lab is a later lab task.

* Hints (names may be off: search by concept and report the real name): `Gossiper.applyStateLocally`,
  `Gossiper.applyNewStates`, `CASSANDRA-15097`, `doOnChangeNotifications`, `GossipDigestAckVerbHandler`,
  `GossipDigestAck2VerbHandler`, `Gossiper.examineGossiper`, `getStateForVersionBiggerThan`, `StorageService.onChange`,
  `handleStateNormal`, `EndpointStateTracker`, `DseDelegateSnitch`, `MigrationManager.scheduleSchemaPull`,
  `SystemKeyspace.updatePeerInfo`.
* Why we ask: P32 decides whether HCD 2.0 must send only the requested states to DSE 5.1 nodes too, as P12 does for
  DSE 6 nodes; today the rule that does it does not see a 5.1 node as a DSE node.

## B. Schema, repair and Thrift (Q66.5–Q66.7)

### Q66.5 — Schema pull and push between DSE 5.1.51 and a newer peer

A64 says two different things about whether DSE 5.1.51 exchanges schema with a newer peer:

* Q64.35.4.3, the Notes of Q64.35, and Q64.45.3.3: DSE 5.1 pulls from and pushes to a peer only when the peer's stored
  raw messaging version is exactly 10 or 11, so it never does with a DSE 6 peer that gossips 1024 or 1536 (or with an
  HCD 2.0 peer that gossips 12).
* Q64.37.4.1: the answer of the handshake is stored as the peer's version, and the paragraph "For the Why-we-ask
  question" of Q64.54 (just before its Evidence) says a DSE 5.1 node pushes schema to an HCD peer that answers 11 and
  pulls from it.
* A third sentence, Q64.57.3, says "a DSE 6 peer announces messaging version 10 or 11 (Q64.37)", while Q64.35 and
  Q64.45 say it gossips 1024 or 1536.

For context (not DSE 5.1): an HCD 2.0 node in DSE 6 compatibility mode gossips `NET_VERSION` 12, and answers a first
message of 11 with 11. When it dials a node it does not yet know as a DSE node (a DSE 5.1 node, today), its first
message is a 4.0-style probe (a version of 12 or more in bits 8 to 15); DSE 5.1 answers it with 11 and closes (Q64.38),
and HCD 2.0 then reconnects with a first message of 11 and, after the answer 11, sends 11 as its own version in the
third message. DSE 6.9.26 gossips 1536 and echoes 11; DSE 6.8.65 gossips 1024 and answers 1024.

1. **Every writer of the stored version.** List every place in DSE 5.1.51 that stores a peer's messaging version
   (`MessagingService.setVersion` and any other), with: the class and method, the value it stores (the gossiped
   `NET_VERSION`, the answer to the first message, the version in the peer's third message, other), and when it runs
   (each gossip change of `NET_VERSION`, each outbound connection, each inbound connection, each restart of the peer).
2. **The value over time.** For a peer that behaves like the HCD 2.0 node of the context paragraph, give the raw value
   DSE 5.1.51 holds, and whether a schema pull and a schema push to that peer are allowed, at each point:

   | Point | Raw value held | Pull allowed | Push allowed |
   |---|---|---|---|
   | after its first gossip, before any connection | | | |
   | after DSE 5.1.51 opened an outbound connection to it (first message 11, answer 11) | | | |
   | after it dialled DSE 5.1.51 with a 4.0-style first message, got 11, and closed with no third message | | | |
   | after it dialled DSE 5.1.51 again with a first message of 11 and sent 11 in its third message | | | |
   | after a later gossip round that carries the same `NET_VERSION` 12 (see Q66.4) | | | |
   | after it restarted | | | |

   Then the same table for a peer that gossips 1536 and echoes 11 (DSE 6.9.26), only for the rows whose answer differs.
3. **Which A64 sentences were wrong.** On these facts, say which of the A64 sentences quoted above are wrong, and give
   the corrected statement for each (rule 8).

* Hints (names may be off: search by concept and report the real name): `MessagingService.setVersion`,
  `getRawVersion`, `knowsVersion`, `StorageService.updateNetVersion`, `OutboundTcpConnection.connect`,
  `IncomingTcpConnection.receiveMessages`, `MigrationManager.shouldPullSchemaFrom`, `MigrationManager.announce`.
* Why we ask: P14 (one of P00 to P26, unchanged) refuses schema exchange with pre-4.0 peers on the HCD 2.0 side; the
  5.1 series must test that refusal with DSE 5.1 peers (in P32, or where the series plan puts it). Those tests and the
  runbook's "no schema change during the upgrade" rule must know whether, and when, DSE 5.1.51 pulls from and pushes
  to HCD 2.0 nodes. P32 decides which `NET_VERSION` HCD 2.0 gossips to them.

### Q66.6 — A DSE 5.1.51 repair coordinator whose replica refuses or drops the prepare

A64 found that repair messages travel on the verb `REPAIR_MESSAGE` (id 32), that the coordinator sends a
`PREPARE_MESSAGE` to every live neighbour and waits up to one hour for the replies, and the failure texts of the prepare
(Q64.58 Part 2.6.1). It also found the failure reply format: `INTERNAL_RESPONSE` with the parameter `FAIL`, sent when
the request carried `CAL_BAC` (Q64.30.3). HCD 2.0 has no verb with id 32: today it closes the whole inbound connection
from that DSE 5.1 node, losing every message in flight on it. P31 is to answer with a failure reply instead.

1. **The flag.** Does the coordinator's `PREPARE_MESSAGE` carry the parameter `CAL_BAC` (a callback that handles
   failures)? Fill one row per repair message type that DSE 5.1.51 sends, with or without a reply expected:

   | Type | Sent by (coordinator or participant) | Expects a reply | Carries `CAL_BAC` | Callback class |
   |---|---|---|---|---|
   | `PREPARE_MESSAGE` | | | | |
   | `VALIDATION_REQUEST` | | | | |
   | `SYNC_REQUEST` | | | | |
   | `SNAPSHOT` | | | | |
   | `ANTICOMPACTION_REQUEST` | | | | |
   | `CLEANUP` | | | | |
   | `VALIDATION_COMPLETE` | | | | |
   | `SYNC_COMPLETE` | | | | |
   | any other type DSE 5.1.51 sends | | | | |

2. **A failure reply to the prepare.** As numbered steps, from the receipt of an `INTERNAL_RESPONSE` with `FAIL` for the
   prepare: which callback method runs, when the coordinator stops waiting (at once, or after all replies, or after the
   hour), the log text and level, what `nodetool repair` prints and its exit status, and what the coordinator then sends
   to the neighbours that did prepare (a cleanup, nothing). What must the failure reply carry for this to work: the
   message id of the request, a payload, any parameter besides `FAIL`?
3. **No reply, connection closed.** As numbered steps: when the replica closes the connection and never replies, how
   long the coordinator waits before it fails the repair (the expiry of the callback at the request timeout, the hour
   of the prepare, other), whether the callback's failure method runs on expiry, and the log texts.
4. **The parent session on the other neighbours.** After items 2 and 3, does a parent repair session stay registered
   on the DSE 5.1 neighbours that answered the prepare, and until when (a cleanup message, a timeout, never until
   restart)?

* Hints (names may be off: search by concept and report the real name): `ActiveRepairService.prepareForRepair`,
  `IAsyncCallbackWithFailure`, `onFailure`, `ResponseVerbHandler`, `MessagingService.sendRR`, `ExpiringMap`,
  `CallbackInfo`, `RepairRunnable`, `RepairSession`, `MessageIn.isFailureResponse`, `removeParentRepairSession`.
* Why we ask: P31 sizes the failure reply HCD 2.0 sends to a repair message from a DSE 5.1 node (needed or not, and
  for which types), and the runbook's "no repair from a DSE 5.1 node during the upgrade" rule names what the operator
  sees when one is run.

### Q66.7 — Thrift: the packaged `cassandra.yaml` and Thrift reads inside DSE

A64 contradicts itself on `start_rpc`. Q64.5.2 says it is true in `resources/cassandra/conf/cassandra.yaml:672`.
Q64.56.1.1 says "the shipped `cassandra.yaml` sets `start_rpc: false`", citing `dse-db/conf/cassandra.yaml:668-669`.
Q64.4.2 says the packaged `cassandra.yaml` is `resources/cassandra/conf/cassandra.yaml`, installed by
`debian/dse-libcassandra.install`. Q64.9 (its last bullet, step 6) says "The default in the 5.1.51 `cassandra.yaml` is
`disk_failure_policy: stop`", citing `dse-db/conf/cassandra.yaml` too. A64 also found that Thrift reads carry the flag
0x02, the Thrift row filter, the expression kind `THRIFT_DYN_EXPR` and the limit kinds 2 and 3 (Q64.32, Q64.34), and
that DSE file system tables are defined through Thrift classes (Q64.56.1.6).

1. **The two yaml files.** Run, from the repository root, and paste the output between two lines of three backticks:
   ```
   git -C "${BDP:?}" show 5.1.51:resources/cassandra/conf/cassandra.yaml | grep -n -E '^(start_rpc|rpc_port):'
   git -C "${BDP:?}" show 5.1.51:resources/cassandra/conf/cassandra.yaml | grep -n -E '^disk_failure_policy:'
   git -C "${BDP:?}" show 5.1.51:dse-db/conf/cassandra.yaml | grep -n -E '^(start_rpc|rpc_port):'
   git -C "${BDP:?}" show 5.1.51:dse-db/conf/cassandra.yaml | grep -n -E '^disk_failure_policy:'
   ```
   If a command prints nothing for a key, say that the key is absent or commented out in that file (look at the file
   around the place where the key would be).
2. **Which file is installed.** For the deb package, the rpm package and the tarball: which of the two files becomes the
   installed `cassandra.yaml`. Read the packaging lists and the build task `copyCassandraResources` of `dse-core` (it
   copies files from `dse-db/conf` into `resources/cassandra/conf`): list every file that task copies, and say whether
   it can overwrite `resources/cassandra/conf/cassandra.yaml`.
3. **Which A64 sentences were wrong.** On items 1 and 2, say which of the sentences of Q64.5.2, Q64.56.1.1 and Q64.9
   quoted above are wrong, and give the corrected value of `start_rpc` and `disk_failure_policy` in the installed file
   (rule 8).
4. **Other ways Thrift starts.** Any script, `jvm.options` line, `dse.yaml` key or DSE code that starts the Thrift
   server or sets `-Dcassandra.start_rpc=true` (for example for the DSE file system, Hadoop or Hive): the file and
   line, and the condition.
5. **How an operator sees it.** The `nodetool` command that reports whether Thrift runs, and the JMX metric or attribute
   that counts connected Thrift clients (its full name), in DSE 5.1.51.
6. **Thrift reads inside DSE.** List every caller outside the Thrift server classes (`thrift` package of `dse-db`) that
   builds a read command with the Thrift flag, a Thrift limit kind (2 or 3), the Thrift row filter or a
   `THRIFT_DYN_EXPR` expression. One row per caller: the class, the DSE feature (file system, Hive, Search, Spark,
   other), whether it runs on a node whose only workload is Cassandra, and whether the read goes to other replicas
   through the coordinator path or stays on the local node. If there is none, say so with the searches.

* Hints (names may be off: search by concept and report the real name): `start_rpc`, `cassandra.start_rpc`,
  `copyCassandraResources`, `debian/dse-libcassandra.install`, `redhat/dse.spec`, `gradle/dist.gradle`,
  `ThriftServer`, `startRPCServer`, `statusthrift`, `connectedThriftClients`, `isForThrift`, `DataLimits.thriftLimits`,
  `superColumnCountingLimits`, `RowFilter.forThrift`, `CassandraFileSystemThriftStore`, `CassandraServer`.
* Why we ask: the preflight for a 5.1 node (P35) blocks on Thrift being on, and must read the right default; P31
  decides whether HCD 2.0 must refuse Thrift-flagged reads arriving from DSE 5.1 coordinators or whether the runbook can
  keep them off.

## C. Access control, TLS and clients (Q66.8–Q66.10)

### Q66.8 — How DSE 5.1.51 stores row-level access control in the schema

A64 found that row-level access control keeps the restricted column in the table extension `DSE_RLACA` of
`system_schema.tables` (and of views), that row grants are rows of `system_auth.role_permissions` under resources of the
form `rows/COLUMN/` followed by the wrapped data resource (example `rows/user_id/data/ks1/t1`, Q64.20, its table, row
7), and the settings that turn it on (Q64.21). We doubt the second part: DSE's row grant has the form
`GRANT ... ON '<filtering data>' ROWS IN <table>`, so that part may be the filtering value of the grant, not the
column name (HCD 2.0's DSE 6 check reads it as the target of the grant). `extensions` is a frozen map of text to blob
(Q64.24). The bytes of the extension value were not read.

1. **The `rows/` resource.** Is the second part of a `rows/` resource the restricted column name or the filtering value
   given in the grant? Give the grammar rule of the row grant and the class that builds the resource name, with an
   example from DSE 5.1.51 tests if there is one. If Q64.20 row 7 is wrong, correct it (rule 8).
2. **The extension value.** The exact key name in the `extensions` map, and the layout of the blob value as a README
   section 4 table (for example: the column name in UTF-8 with no length, or a length-prefixed string, or a version byte
   first). If DSE 5.1.51 test data or tests show a value, give it as hex with the column name it stands for.
3. **Writers and readers.** As numbered steps: what `RESTRICT ROWS` writes into the table's extensions (and into the
   extensions of the table's views, if anything), what `UNRESTRICT ROWS` does (removes the key, writes an empty value,
   other), and which class reads the value back.
4. **Versions.** A64 and DSE 6 name a row-level access control "version 2" that needs DSE 5.1.21 or later (Q64.5.3,
   Q64.42.1.2). What does version 2 change: the extension value, the grant resources, the internode expression
   (`RLACExpression`), or something else? Give the version DSE 5.1.51 writes.
5. **Other extensions.** Every other key DSE 5.1.51 writes into the `extensions` of `system_schema.tables` or
   `system_schema.views`: the key, the writer, what it means, and its value layout if short.
6. **Offline detection.** Is the presence of the `DSE_RLACA` key in a table's `extensions` enough to say that the
   table has row-level access control, or does DSE 5.1.51 also need the setting of Q64.21 and `rows/` grants for it to
   be in force? Answer as the code decides it.

* Hints (names may be off: search by concept and report the real name): `DSE_RLACA`, `RowLevelAccessControlAuthorizer`,
  `RestrictRowsStatement`, `UnRestrictRowsStatement`, `RLACExpression`, `TableParams.extensions`, `ViewMetadata`,
  `RLAC_VERSION`, `allow_row_level_security`.
* Why we ask: P33 extends P16, which refuses an upgrade while row-level access control is in use, to DSE 5.1; the
  offline schema inspection of the preflight (P36) must find it in `system_schema` sstables without a running node.

### Q66.9 — TLS: what DSE 5.1.51's source and packaging decide

A64 found that DSE 5.1.51 runs only on Java 8 update 40 or later, that internode TLS uses `ssl_storage_port` with no
optional or legacy-port setting, that the code never sets the enabled TLS protocol versions (the JVM decides), the
option defaults and the shipped yaml values, and that the cipher suites in the yaml are a comment (Q64.4.1, Q64.41). The
protocols and suites a real DSE 5.1.51 node negotiates with HCD 2.0 on JDK 17 depend on the JDKs and are a later lab
task. For context (not DSE 5.1): HCD 2.0 runs on JDK 11, 17 or 22 (JDK 17 in this project); JDK 11 from 11.0.11 and
JDK 17 disable TLS 1.0 and 1.1 by default.

1. **Settings outside the Java code.** Does any file of the 5.1.51 packages or tarball set TLS protocols, cipher suites
   or security properties for the JVM: `jvm.options`, `cassandra-env.sh`, `dse-env.sh`, `dse.in.sh`, `bin/dse`, the init
   script, a shipped `java.security` file or override, `-Djdk.tls.*`, `-Dhttps.protocols`? File and line of each, or
   "none" with the searches.
2. **The TLS engine.** For internode connections and for the native transport (client) connections: the JDK TLS engine
   or OpenSSL (netty-tcnative)? The class and line that choose it, any setting that switches it, and whether the
   packages ship netty-tcnative or another native TLS library (list the jar names).
3. **The Java runtime.** Do the packages or the tarball ship a Java runtime, or require one installed? Give the package
   dependency lines (deb `Depends`, rpm `Requires`) about Java.
4. **The DSE drivers' TLS inside DSE.** Do DSE components that connect as clients to the native transport (for example
   `cqlsh`, `dsetool`, the Spark connector) set TLS protocols of their own? File and line, or "none".

* Hints (names may be off: search by concept and report the real name): `EncryptionOptions`, `SSLFactory`,
  `SslContextBuilder`, `SslProvider`, `OpenSsl`, `netty-tcnative`, `jvm.options`, `cassandra-env.sh`, `java.security`,
  `jdk.tls.disabledAlgorithms`, `debian/control`, `redhat/dse.spec`, `cqlshrc`, `ssl_version`.
* Why we ask: P32 handles TLS with DSE 5.1 nodes and the runbook must tell the operator which TLS settings make a DSE
  5.1.51 node on Java 8 and an HCD 2.0 node on JDK 17 agree; the lab matrix tests the result.

### Q66.10 — Clients: what DSE 5.1.51's source decides for drivers in a mixed cluster

A64 found that DSE 5.1.51 accepts native protocol V3, V4 (the default), V5 with the beta flag and `DSE_V1`, its
`STARTUP` options, its continuous paging flags and cancel message, and how it refuses an unsupported version (Q64.63).
It found the fields of the paging state sent to clients, with a boolean `inclusive` only from the DSE protocol version,
and that the reader tells the layouts apart by size (Q64.32.6). For context (not DSE 5.1): HCD 2.0 has no DSE protocol
versions (it accepts V3, V4, V5 and V6 as a beta). DSE 5.1.51's V5 is a beta (`v5-beta`), which needs the `USE_BETA`
flag (its framing is item 2), so V4 is the newest version both accept for sure. How real drivers behave when some
coordinators offer `DSE_V1` and others do not is a later lab task; here we ask what the DSE 5.1.51 server decides.

1. **The paging state at V4.** Q64.32.6 gives the fields; do not repeat them. Only these: how the row mark is encoded
   at V4 (the clustering serialized at which messaging version, or another form); as numbered steps, how DSE 5.1.51
   decides which layout a paging state it receives has (the size test); and what it does with a paging state it cannot
   decode (error text and code).
2. **V5.** Is the frame format of DSE 5.1.51's `v5-beta` the same as for V4 (the frame header of Q64.63 Part 2), or
   does it use another framing? File and line.
3. **Unknown `STARTUP` options.** What DSE 5.1.51 does with a `STARTUP` message that carries options it does not know
   (newer drivers send `DRIVER_NAME`, `DRIVER_VERSION`, `CLIENT_ID`, `APPLICATION_NAME`): ignored, logged, or refused
   (error text).
4. **The native port of other nodes.** Does DSE 5.1.51 publish or read a per-node native transport port (a gossip
   state, a `system.peers` column, a `dse.yaml` key), or do drivers have to assume the same port on every node? Same for
   `native_transport_port_ssl`, if the setting exists in 5.1.51.
5. **Events to drivers about other nodes.** Which native protocol events (`TOPOLOGY_CHANGE`, `STATUS_CHANGE`,
   `SCHEMA_CHANGE`) DSE 5.1.51 sends about a peer, and what in that peer's gossip state triggers each (for example
   `RPC_READY`, `STATUS`), so that we know what an HCD 2.0 peer must gossip for drivers connected to DSE 5.1 nodes to
   use it.
6. **Continuous paging and other replicas.** When a continuous paging query runs on a DSE 5.1.51 coordinator and some
   replicas are other nodes, which internode verbs and which `DataLimits` kinds does it send them (ordinary `READ` or
   `RANGE_SLICE` with a limit kind of Q64.32.4, or something else)?
7. **Drivers inside DSE.** The driver libraries and versions DSE 5.1.51 bundles or depends on for its own clients
   (`cqlsh`'s Python driver, the Java driver used by DSE components), as the build files name them, and the protocol
   version each pins, if it pins one.

* Hints (names may be off: search by concept and report the real name): `PagingState`, `RowMark`,
  `PagingState.deserialize`, `StartupMessage`, `Event.TopologyChange`, `Event.StatusChange`, `Server.EventNotifier`,
  `RPC_READY`, `ContinuousPagingService`, `ContinuousPageWriter`, `native_transport_port_ssl`, `cassandra-driver-core`,
  `dse-java-driver`, `pylib/cqlshlib`, `lib/cassandra-driver-internal-only`.
* Why we ask: the runbook for DSE 5.1 tells the operator how drivers must be configured during the mixed phase (the
  protocol version, continuous paging), and the lab matrix checks it; P32 decides what an HCD 2.0 node gossips so that
  drivers connected to DSE 5.1 nodes see it.
