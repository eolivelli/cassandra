# Q67 — DSE 5.1: the hints files a rolled-back node must deliver

**Status: READY (2026-11-06).** Q67 has **source questions only: no lab work, no build, no DDL.** Do not start, stop,
rebuild or destroy the lab, and do not build anything. Where a question needs a running DSE 5.1 node to be settled, it
asks only what the source decides, and says that the run-time check is a later lab task: do not run it.

**Why Q67 matters.** DSE 5.1 support is a later series of patches, P27 onward, on top of P00 to P26 (plan decisions
3ee and 3ef: DSE 5.1.51 only). A node upgraded from DSE 5.1.51 to HCD 2.0 must be able to go back to DSE 5.1.51 during
the upgrade, keeping what it wrote (decisions 3ed and 3ef). The owner decided (decision 3ei) that HCD 2.0 writes, while
it runs in its DSE 5.1 mode, its hints files in the format DSE 5.1.51 reads: hints version 1, the Apache 3.0 and 3.11
format, so that a node rolled back to DSE 5.1.51 delivers the hints it stored while it ran HCD 2.0. The writer is patch
P38 of `plan/patches.md`. A64 already read DSE 5.1.51's hints files and their delivery (`collect/answers/A64-dse-51.md`,
Q64.13 item 4, Q64.27 and Q64.28): the descriptor and entry layouts, the companions `.crc32` and `-Statistics.hints`,
the messaging version of the mutations (11, or 10 with `cassandra.force_3_0_protocol_version`), compression, a file of
an unknown version, the delivery and its conditions. Q67 asks only what the writer still needs: whether DSE 5.1.51
changed anything of Apache Cassandra 3.11.3 on that path, and what it does with what HCD 2.0 may put in such a file.

For context (not DSE 5.1): HCD 2.0 serializes a hint as the creation time (a long), the `gc_grace_seconds` of the hint
(an unsigned vint) and the mutation; it writes the same descriptor and entry framing as A64 Q64.27 item 1 gives, the
`.crc32` companion as hexadecimal text and the `-Statistics.hints` companion as one long. HCD 2.0 will write the
mutations at messaging version 11, and will send the hints of such a file to a DSE 5.1 node at 11 as stored, and to an
HCD 2.0 node decoded and encoded again at its own version. Those are **not** facts about DSE 5.1.

Each question says what A64 already found (`Q64.mm` means the section of `collect/answers/A64-dse-51.md` for question
`Q64.mm`; `Q64.mm.n` is item `n` of that section): do not repeat it, cite it, and answer only what is asked. Where
public Apache Cassandra 3.11 gives a value, the question gives it as "Apache 3.11 (public, to confirm in DSE 5.1)": tell
us whether DSE 5.1.51 has the same value or behaviour or another one, with the DSE file and line.

### Rules for Q67 (read them before you start)

1. Read `collect/README.md` first: its rules apply in full (facts, not code; evidence as `path:lines`; confidence;
   `UNANSWERED` with one sentence saying why), and so do those of `AGENTS.md`, except the four rules (one of the README,
   three of `AGENTS.md`) that rule 10 below replaces for Q67. Rules 2 to 8 of Q64 (`collect/round2/Q64-dse-51.md`,
   section "Rules for Q64") apply to Q67 as written there; the most important ones are repeated here.
2. **No DSE code, not even short.** Not a line, not an expression, not a comparison (`a < b`, `x >= y`, `x == y`), not
   an assignment (`x = 0`, `flag=true`), not a call with or without arguments (`f(x)`, `f()`), not an array access
   (`a[i]`). Names alone are fine (class, method, field, enum constant, setting, system property, table, column, file).
   Values are fine (numbers, strings, ordinals). Describe what the code does in words. This holds for the comparison
   with Apache Cassandra too: describe each difference in words, never as a diff.
3. **Log texts are allowed:** write each placeholder as `<x>`, never `{}`.
4. **Never skip a question or an item.** If a fact is absent from the DSE 5.1.51 tree, say so: "absent in DSE 5.1",
   with the files and searches that show it. That is an answer, not a gap. If you cannot find something, write
   `UNANSWERED` and the files you searched.
5. Answer in the form each question asks: a table for a layout (README section 4), numbered steps for a behaviour
   (README section 5), the table to fill where a question gives one, short sentences otherwise. No drafting text
   ("Actually", "Wait", "let me re-read").
6. **Hints may be off.** Class and file names in the questions come from A64, from Apache 3.11 or from our guesses.
   Every hint line says "names may be off: search by concept and report the real name". When a name does not match,
   search for what the question says the code does, and report the name DSE 5.1.51 really uses.
7. **No absolute paths of your machine, no credentials, no internal URLs, no customer names** in the answer. The
   commands below name your full clone by `"${BDP:?}"`; in the answer, write only the citation forms of the next
   section.
8. **Do not edit A64.** When a Q67 answer shows that a sentence of A64 is wrong, say so in the A67 answer: name the
   A64 section and item, quote the wrong sentence in a few words, and give the corrected fact.
9. **Nothing from a running node.** Where an item says "later lab task", do not try to run it; answer from the source
   only.
10. **What Q67 changes in the standing rules**, for Q67 only:
    * README section 2 makes DSE 6.9 the primary version: in Q67 the only version read is DSE 5.1.51 (below); DSE 6.9
      and 6.8 are not read.
    * `AGENTS.md` ("How to answer") says that a citation without the `bdp/` prefix is invalid: in Q67 the forms
      `bdp@5.1.51:<path>:<lines>` and `apache@3.11.3:<path>:<lines>` of the next section are valid.
    * `AGENTS.md` ("Where to write, what to commit") asks for one commit per answer file: in Q67 you commit and push the
      one answer file once per group (below).
    * `AGENTS.md` says that a restarted task whose answer file already exists must stop and report: in Q67 the file is
      meant to grow group by group, so when you start again you follow the restart lines below instead.

### Where to read, and how to cite

* The full clone of `riptano/bdp` at `$HOME/dev/bdp`, as in Q64 and Q66. Run `BDP=$HOME/dev/bdp` in your shell; if the
  directory is elsewhere, set `BDP` to it. Your shell may forget it between commands, so every command of Q67 writes it
  as `"${BDP:?}"`: when `BDP` is not set, the command stops with the error `BDP: parameter null or not set` instead of
  running in the wrong repository. When you see that error, run `BDP=$HOME/dev/bdp` again and repeat the command.
* **DSE 5.1.51** (tag `5.1.51`) is the only DSE version of Q67. Its Cassandra fork is the module `dse-db/` (Q64.2).
  Read the tag **without checking out anything**: never check out, fetch or create a worktree in the DSE tree. The
  commands:
  * list files: `git -C "${BDP:?}" ls-tree -r --name-only 5.1.51 | grep '<part of a path>'`;
  * search Java files: `git -C "${BDP:?}" grep -n -F '<text>' 5.1.51 -- '*.java'`;
  * read a file with line numbers: `git -C "${BDP:?}" show 5.1.51:<path> | cat -n`.

  `git grep` prints each hit as `5.1.51:<path>:<line>:<text>`; cite it as `bdp@5.1.51:<path>:<lines>`.
* **Apache Cassandra 3.11.3**, the base of DSE 5.1 (Q64.2), not the head of `cassandra-3.11`: a public clone made
  outside the DSE tree and outside this repository, from the repository root:
  ```
  git clone -q --depth 1 --branch cassandra-3.11.3 https://github.com/apache/cassandra.git ../apache-3.11.3
  ```
  Cite it as `apache@3.11.3:<path>:<lines>`. Apache's paths start with `src/java/` where DSE 5.1's start with
  `dse-db/src/java/`. If the clone cannot be made, answer Q67.1 and Q67.2 from the changes DSE marks as its own
  (entries of `CHANGES-DSE.txt` or another DSE change log, `DB-` ticket numbers in comments) and say in their Notes that
  the comparison was limited to them. If `../apache-3.11.3` already exists (a session started again), run the check
  below on it: if it prints `cassandra-3.11.3`, use it as it is; otherwise remove it with `rm -rf ../apache-3.11.3` and
  clone again.
* **Comparing a file.** Equal blob ids mean the same content. For a file at `<p>` under `org/apache/cassandra/`:
  ```
  git -C "${BDP:?}" rev-parse "5.1.51:dse-db/src/java/org/apache/cassandra/<p>"
  git -C ../apache-3.11.3 rev-parse "HEAD:src/java/org/apache/cassandra/<p>"
  ```
  When the ids differ, read both files and describe each difference in words (rule 2).

Before the first question, run these checks from the repository root:
```
git -C "${BDP:?}" rev-parse '5.1.51^{commit}'
git -C ../apache-3.11.3 describe --tags
```
They must print `db2fde380b9f3b3d471f4f0b36b7f437d8bbb0ba` (the commit A64's header recorded) and `cassandra-3.11.3`.
If the first differs, or there is no full clone, stop and report. If the second fails, follow the fallback above. At the
end of group B, run the second check again and only then delete the clone with `rm -rf ../apache-3.11.3`.

### How to answer

* The answers go in a new file, `docs/dse-to-cc5/collect/answers/A67-dse51-hints.md`.
* It starts with the header block of `collect/ANSWER-TEMPLATE.md`: questionnaire `Q67-dse51-hints.md`; DSE version
  inspected `5.1.51` (tag `5.1.51`, commit `db2fde380b9f3b3d471f4f0b36b7f437d8bbb0ba`); secondary version: none;
  comparison baseline Apache Cassandra 3.11.3 (tag `cassandra-3.11.3`, or "DSE-marked changes only" if the clone could
  not be made); Completeness `n answered / 7 total, k UNANSWERED`. Then one section per question, titled as here
  (`### Q67.1 — …`), in the template's form (Answer, Evidence, Confidence, Notes).
* **Your session may stop in the middle.** So commit and push after each group (A and B below). When you start again,
  run from the repository root:
  ```
  git checkout -- docs/dse-to-cc5/collect/answers/ 2>/dev/null; git clean -n docs/dse-to-cc5/collect/answers/
  git -c submodule.recurse=false pull --ff-only
  git log -1 --format=%s -- docs/dse-to-cc5/collect/answers/A67-dse51-hints.md
  ```
  The first line drops what an interrupted session changed and did not commit, and lists the new files it left. If it
  lists `A67-dse51-hints.md`, delete that file with `rm`; if it lists any other file, stop and report. If the pull
  refuses to fast-forward (a commit of yours was not pushed), run `git -c submodule.recurse=false pull --rebase`, then
  the check and the push of the commit lines below. The last line prints the last group you committed:
  * nothing: start at group A;
  * `A67: Q67.1–Q67.3`: go on with group B (Q67.4);
  * `A67: Q67.1–Q67.7`: Q67 is done.

  Never rewrite a section that is already committed, except for the fixes of the final check.
* **Commit lines**, from the repository root, after each group, and only at the end of a group (write the number of the
  group's last question in place of `<n>`: 3, 7). First check that `git branch --show-current` prints `dse-to-cc5` (if
  not, stop and report), and run the final check below. Before the last commit (group B), set the Completeness row of
  the header. Then:
  ```
  git add docs/dse-to-cc5/collect/answers/A67-dse51-hints.md && git commit -m "A67: Q67.1–Q67.<n>"
  ```
  Then, as a separate command, the check of what the push would send:
  ```
  git log --name-only --format= <remote>/dse-to-cc5..HEAD
  ```
  It must list only `docs/dse-to-cc5/collect/answers/A67-dse51-hints.md` (once per commit not yet pushed): if it lists
  anything else, stop and report, and do not push. Only then, as a separate command:
  ```
  git push <remote> HEAD:dse-to-cc5
  ```
  `<remote>` is the name `git remote -v` shows for github.com/eolivelli/cassandra. If the push is refused, run
  `git -c submodule.recurse=false pull --rebase`, run the check again, and push again only if it still lists only the
  A67 file. Commit only the A67 file; never commit `docs/dse-to-cc5/lab`, anything from the DSE tree or anything from
  the Apache clone; never push to `dse-to-cc5-integration`.
* **Final check**, before every commit. It is Q64's final check, run on the A67 file. `P` holds Q64's pattern, built
  here in two parts so that the lines fit; the first three lines below are **one command** (the first two end with a
  backslash): paste them together. The `<x>` placeholders are not counted as hits. The fourth line is a second command:
  ```
  P='[{}]|;$|public |private |return |import |new | = | == | != | < | > |' && \
  P="$P"'`[^`|]*[<>=!][^`|]*`|\w\([^)]*\)|\w=\w|\[[0-9a-z]+\]' && \
  sed 's/<x>/X/g' docs/dse-to-cc5/collect/answers/A67-dse51-hints.md | grep -nE "${P:?}"
  grep -nE '/home/|/Users/|\$HOME|\$\{?BDP|\.\./apache' docs/dse-to-cc5/collect/answers/A67-dse51-hints.md
  ```
  Look at every hit of the first search. Rewrite it in words if it is DSE code. Keep it only if it is one of these:
  the English word "new" in a sentence; a setting written as in its own file (`name: value`); a system property written
  as on a command line (`-Dcassandra.force_3_0_protocol_version=true`); a log text in which every placeholder is written
  `<x>`; a value quoted from this questionnaire; a markdown link `[text](path)`. The second search must print nothing:
  replace each hit with a citation form of "Where to read, and how to cite".

**Order:** the groups in order, A then B; inside a group, the questions in order.

---

## A. The hints path against Apache Cassandra 3.11.3 (Q67.1–Q67.3)

### Q67.1 — The hints package and the hint path, file by file

A64 read the hints files and their delivery (Q64.27, Q64.28) but did not compare them with Apache (Q64.27 Notes: "not
compared with Apache source"). HCD 2.0 writes what Apache 3.11.3 writes; what DSE 5.1.51 changed is what the writer
must follow.

1. **The hints package.** For every Java file under `dse-db/src/java/org/apache/cassandra/hints/` at the tag `5.1.51`,
   and every file of `src/java/org/apache/cassandra/hints/` of Apache 3.11.3 that DSE 5.1.51 does not have, fill one
   row:

   | File | In DSE 5.1.51 | In Apache 3.11.3 | Blob ids equal | What differs, in words (or "same") |
   |---|---|---|---|---|

2. **The files outside the package on the path of a hint.** The same table for these files (paths under
   `org/apache/cassandra/`), and any other file you find that writes or reads a hint, a hints file or the mutation in
   it: `db/Mutation.java`, `db/partitions/PartitionUpdate.java`, `db/rows/UnfilteredRowIteratorSerializer.java`,
   `db/rows/UnfilteredSerializer.java`, `db/rows/Cell.java` (or the class that holds the cell serializer),
   `db/rows/BufferCell.java`, `db/SerializationHeader.java`, `db/DeletionTime.java`, `db/LivenessInfo.java`,
   `db/Columns.java`, `db/rows/EncodingStats.java`, `db/filter/ColumnFilter.java`, `net/MessagingService.java` (the
   version constants and `FORCE_3_0_PROTOCOL_VERSION` only), `service/StorageProxy.java` (the methods that create and
   submit a hint only), `db/HintedHandOffManager.java`, `io/util/ChecksummedDataInput.java` and any other checksummed
   input of the hints reader. For a large file, describe only the differences on the hint path and say which methods
   you compared.
3. **DSE layers.** Any class outside `dse-db/` (for example under `dse-core/`) that writes, reads, sends, receives,
   filters or deletes hints, or changes the hints settings at start: the class, what it does, file and line; or "none"
   with the searches.

* Hints (names may be off: search by concept and report the real name): `HintsService`, `HintsWriter`,
  `CompressedHintsWriter`, `EncryptedHintsWriter`, `HintsBuffer`, `HintsBufferPool`, `HintsDescriptor`, `HintsReader`,
  `HintsCatalog`, `HintsStore`, `HintsDispatcher`, `HintsDispatchExecutor`, `HintsDispatchTrigger`, `HintMessage`,
  `EncodedHintMessage`, `HintVerbHandler`, `HintResponse`, `HintsWriteExecutor`, `HintsCleanupTrigger`,
  `hints_directory`.
* Why we ask: P38 writes the files of Q64.27 as Apache 3.11.3 writes them; every DSE change on that path is a change
  P38 must make or a test it must add.

### Q67.2 — A mutation at messaging versions 10 and 11

A64 found that DSE 5.1.51 serializes the mutations of a version-1 hints file at messaging version 11, or 10 when the
system property `cassandra.force_3_0_protocol_version` is true (Q64.27.2). HCD 2.0 will write them at 11. In the HCD 2.0
fork the two versions differ only in the serialization of `ColumnFilter`, which no mutation carries; we need the same
fact for DSE 5.1.51.

1. **Branches on the version.** On the serialization of a mutation (the mutation, each partition update, its header,
   its rows, cells, range tombstone markers and deletion times), list every place whose behaviour depends on the
   messaging version in a way that tells 10 and 11 apart: file, line, and what changes, in words. "None" with the
   searches if there is none. Apache 3.11 (public, to confirm in DSE 5.1): none on that path.
2. **The read of a hints file.** A64 found that the messaging version of a version-1 file is a function of its
   version and of the reading node's `cassandra.force_3_0_protocol_version` (Q64.27.2, the Notes of Q64.26), and the
   rule by which the sender chooses between the stored bytes and a hint decoded and encoded again (Q64.28.1.2): do not
   repeat them. Only this: whether any reader of a hint (the dispatcher, the reader of the file, a tool) decodes it at
   another version than that function gives (the peer's version, the current version), and where each of the two
   versions the dispatcher's choice compares comes from (the descriptor, the stored peer version, the property).
3. **The version a DSE 5.1.51 node holds for an HCD 2.0 peer.** A66 found that the stored version of an HCD 2.0 peer
   flips between 12 and 11 (Q66.5): which of the stored versions the hints dispatcher uses, and, for each, which form
   of item 2 a hint of a version-1 file takes. Whether the HCD 2.0 node accepts each is ours to check: only what DSE
   sends.

* Hints (names may be off: search by concept and report the real name): `MessagingService.VERSION_30`,
  `MessagingService.VERSION_3014`, `MessagingService.current_version`, `FORCE_3_0_PROTOCOL_VERSION`,
  `HintsDescriptor.messagingVersion`, `HintsDispatcher`, `Mutation.MutationSerializer`,
  `PartitionUpdate.PartitionUpdateSerializer`, `UnfilteredRowIteratorSerializer`, `MessagingService.getVersion`.
* Why we ask: P38 writes at 11 on the ground that 10 and 11 give a mutation the same bytes, and sends the stored bytes
  to a DSE 5.1 node at 11.

### Q67.3 — Deletion times and expiration in the mutation of a hint

For context (not DSE 5.1): HCD 2.0 writes, toward a pre-4.0 reader, the local deletion time of a deletion as a delta
from the minimum of the partition's header, and a live deletion of a complex column (written for every complex column of
a row that has a complex deletion; a live row deletion is not written, only flagged absent) as the delta that decodes to
`Integer.MAX_VALUE`, which Apache 3.x reads as live (plan decision 3eh). It never writes a local deletion or expiration
time past 2038 toward such a reader.

1. **The encoding.** As a table: how DSE 5.1.51 reads, in the messaging serialization of a mutation, each of these
   values: the timestamp of a deletion, the local deletion time of a deletion, the TTL and the local expiration time of
   a cell and of a row's liveness, and the minimums of the header they are relative to (field, type, delta from which
   minimum, size). Apache 3.11 (public, to confirm in DSE 5.1): unsigned vints, deltas from the minimums of
   `EncodingStats`, written in the header for messaging.
2. **A live deletion.** Which decoded local deletion time DSE 5.1.51 takes as live, for a row deletion, a complex
   column deletion and a partition deletion, and what it does with a complex column deletion that is not live but has
   no other effect (stored, ignored); file and line. Apache 3.11 (public, to confirm in DSE 5.1): live only for
   `Integer.MAX_VALUE` as the local deletion time and `Long.MIN_VALUE` as the timestamp.
3. **Past 2038.** What DSE 5.1.51 does when a decoded local deletion or expiration time is negative or above
   `Integer.MAX_VALUE`, at the receiver of a hint and in the reader of a hints file: refused (the error text), capped,
   or taken as it is. Any setting or system property about it (for example an expiration overflow policy), and its
   default.
4. **The hint's own expiry.** As numbered steps: how DSE 5.1.51 decides, when it reads a hints file and when it
   receives a hint, that a hint is too old to apply (the creation time, the `gc_grace_seconds` of the hint, the tables'
   `gc_grace_seconds`, `max_hint_window_in_ms`), and what it does with such a hint (dropped, logged, acknowledged).

* Hints (names may be off: search by concept and report the real name): `SerializationHeader.readDeletionTime`,
  `SerializationHeader.readLocalDeletionTime`, `SerializationHeader.readTTL`, `EncodingStats`, `DeletionTime.isLive`,
  `LivenessInfo`, `Cell.Serializer`, `ExpirationDateOverflowHandling`, `cassandra.expiration_date_overflow_policy`,
  `Hint.isLive`, `HintsReader`, `HintVerbHandler`.
* Why we ask: P38 must write deletion times DSE 5.1.51 reads as HCD 2.0 meant them, and decide what to do with a hint
  it cannot express.

---

## B. Parameters, files and what DSE 5.1.51 cannot place (Q67.4–Q67.7)

### Q67.4 — The parameters of the descriptor

A64 found the keys `compression` and `encryption` of the descriptor's JSON map, the compressed block format, the refusal
of a descriptor with both, and that the writer of 5.1.51 never encrypts (Q64.27.3).

1. **Keys.** What DSE 5.1.51 does with a key of the map other than `compression` and `encryption` (ignored, logged,
   refused); and with an empty map.
2. **Compression.** The keys of the `compression` map it reads (Apache 3.11, public, to confirm in DSE 5.1: `class_name`
   and `parameters`); A64 found how a short compressor class name resolves for `CompressionInfo.db` (Q64.9): only
   whether the hints path resolves it the same way, or another way (file and line); which compressor classes of the
   5.1.51 tree can be named there; the parameters each of `LZ4Compressor`, `SnappyCompressor` and `DeflateCompressor`
   reads, with their defaults; and what happens, as numbered steps, when the class cannot be loaded or a parameter is
   unknown (the text, and whether the file is skipped, kept or deleted).
3. **Encryption.** Only this: is a descriptor without the `encryption` key read as an unencrypted file whatever the
   node's encryption settings (`dse.yaml`'s `system_info_encryption`, `transparent_data_encryption_options` of
   `cassandra.yaml`)? File and line. (Encryption itself is out of scope.)

* Hints (names may be off: search by concept and report the real name): `HintsDescriptor.createCompressionConfig`,
  `HintsDescriptor.createEncryption`, `ParameterizedClass`, `CompressionParams.createCompressor`, `ICompressor`,
  `LZ4Compressor`, `SnappyCompressor`, `DeflateCompressor`, `EncryptionContext`, `system_info_encryption`.
* Why we ask: P38 refuses, in the DSE 5.1 mode, a `hints_compression` DSE 5.1.51 cannot read, and must write the class
  name in the form it resolves.

### Q67.5 — File names, checksums and companions

A64 gave the three file names, the descriptor and entry layouts and their CRCs, and left the page alignment of the file
`UNANSWERED` (Q64.27.1).

1. **The name and the descriptor.** Is the version in the file name compared with the version in the descriptor, and
   the host id and timestamp of the name with the descriptor's? What happens when they differ? What does the catalog do
   at start with a file of the hints directory that does not match the name pattern (left, deleted, logged)?
2. **The `.crc32` companion.** The exact text form DSE 5.1.51 writes and reads (hexadecimal or decimal, case, leading
   zeros, sign of the 32-bit value, a line end or not); when it is read (at start, at dispatch, never); and, as
   numbered steps, what a missing companion or a value that does not match the file does.
3. **The `-Statistics.hints` companion.** When it is read and what the count is used for; whether a count that does not
   match the hints in the file matters.
4. **Padding and size.** Does the writer pad the file (to a page or a block) or leave bytes after the last entry, and
   does the reader accept bytes after the last entry (zeros, or a partial entry)? The largest file and the largest hint
   the reader accepts, if it checks any.
5. **Order.** In which order the files of one host are dispatched (by the timestamp of the name, of the descriptor, or
   another order), and whether a timestamp in the future matters.

* Hints (names may be off: search by concept and report the real name): `HintsDescriptor.isHintFileName`,
  `HintsDescriptor.readFromFile`, `HintsCatalog.load`, `HintsStore`, `HintsWriter.writeChecksum`,
  `HintsReader.open`, `HintsDescriptor.loadStatsComponent`, `ChecksummedDataInput`, `max_hints_file_size_in_mb`.
* Why we ask: P38 writes each of these files with HCD 2.0's code, unchanged, unless DSE 5.1.51 reads one of them
  differently from Apache.

### Q67.6 — Files and hints DSE 5.1.51 cannot place

A64 found that a file of a host id no longer mapped to an address is rewritten for the current replicas (Q64.28.2.4),
that a file of a version other than 1 stays on disk and is never sent, the later effects `UNANSWERED` (Q64.27.4), and
that the receiver of a hint of an unknown table skips it and acknowledges it (Q64.28.1.3). HCD 2.0 has replicated
system tables and columns that DSE 5.1.51 does not have, and a node may hold a file whose target is not, or no longer,
a member of the cluster.

1. **The host id.** A64 found what happens to the files of a host removed from the ring (the excise deletes them,
   Q64.28.2.3) and of a host id no longer mapped to an address at dispatch (Q64.28.2.4): do not repeat them. Only, as
   numbered steps, at start and at dispatch: a file whose host id never was a member of the cluster, and a file whose
   host id is the node's own host id.
2. **An unexpected version.** Item 4 of Q64.27, its `UNANSWERED` part: after the dispatch task rethrows, what happens
   to the dispatch thread, to the other files of the same host, and to the files of other hosts? Is anything logged,
   and at which level?
3. **A hint of an unknown table, read from a file.** As numbered steps: what the sender does when it decodes, from a
   file, a hint whose table id the node does not know (skipped with a log line, the file abandoned, the rest of the file
   read). Is the answer different when the stored bytes are sent without decoding (A64 Q64.28.1.2)?
4. **A hint naming an unknown column.** A mutation of a known table that names a column the table does not have, and
   that is not among its dropped columns: what DSE 5.1.51 does with it when it reads it from a file and when it receives
   it (applied without the column, the hint skipped, an error; the text; acknowledged or not). And a column that is
   among the dropped columns: are its cells skipped?
5. **A damaged entry.** As numbered steps: an entry whose size CRC or hint CRC does not match, in the middle of a file:
   the rest of the file, the file itself (kept, deleted, moved aside), the log line.

* Hints (names may be off: search by concept and report the real name): `HintsCatalog`, `HintsService.excise`,
  `HintsDispatchExecutor.convert`, `HintsReader.HintsIterator`, `HintsReader.BuffersIterator`,
  `UnknownColumnFamilyException`, `UnknownColumnException`, `Columns.Serializer.deserialize`, `HintVerbHandler`,
  `ChecksumMismatchException`, `disk_failure_policy`.
* Why we ask: a node rolled back to DSE 5.1.51 may hold hints that only HCD 2.0 can apply; P38 and the rollback check
  (P37) must know whether DSE 5.1.51 skips them, keeps them or fails on them.

### Q67.7 — The dispatch conditions

A64 found that a file is dispatched only when its peer is alive in the failure detector, the store is not in its
back-off after a failed dispatch, and the schema version of the peer in gossip equals the local one (Q64.28.2.2). An
HCD 2.0 node gossips a schema version different from the DSE 5.1 nodes' (it never takes their schema, and they never
take its).

1. **The schema check.** The exact comparison, as numbered steps: which values are compared (the gossiped `SCHEMA` of
   the peer, the local schema version, another value), when (at each trigger, at each page), and whether any setting or
   system property turns it off. What is logged when a file is held back for that reason, and at which level.
2. **Afterwards.** When the schema versions become equal later, is the file offered again by the next trigger (its
   period), or does it need an event (a restart, a gossip change)?
3. **Liveness.** Is the target's liveness taken from the failure detector only, or also from its native transport or
   another state an HCD 2.0 node might gossip differently?

* Hints (names may be off: search by concept and report the real name): `HintsDispatchTrigger`,
  `HintsDispatchTrigger.isReady`, `Gossiper.getSchemaVersion`, `Schema.getVersion`, `FailureDetector.isAlive`,
  `HintsStore.isLive`, `hints_flush_period_in_ms`.
* Why we ask: after a rollback, the hints for an HCD 2.0 target wait until the schema versions match; the rollback check
  (P37) warns about them, and the runbook waits for their delivery before the rollback.
