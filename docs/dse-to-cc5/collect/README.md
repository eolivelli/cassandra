# Instructions for the collector

You have read access to the private DataStax Enterprise (DSE) source tree (`riptano/bdp`).
We do not. We are making the open-source-based `main-5.0` code line able to run in the same
cluster as DSE 6.9 nodes during a rolling upgrade. To do that we need **facts** about DSE 6.9:
constants, on-wire layouts, on-disk layouts, behaviours. We do **not** need, and must not
receive, DSE code.

Read this file completely before opening any questionnaire.

## 1. What you may and may not share

You MAY share:

* Names: class names, method names, enum constant names, file paths inside the DSE repository,
  configuration keys, system property names, table and column names, verb names, log messages.
* Values: numeric constants, enum ordinals, version strings, default values, sizes, magic numbers.
* Layouts: the order, type, size and meaning of fields in a message or a file, described as a
  table (see §4).
* Behaviour: what the code does in a given situation, described in plain sentences
  ("if the peer's max version is below 256 the node selects the OSS serializer and uses version 11").
* Test names and what they verify (not their code).
* Hex dumps captured from a running DSE node (network captures, file headers), if you can run one.

You MUST NOT share:

* Source code, in any language, of any length. Not a method, not a line, not a regular
  expression, not a comment. If a question can only be answered by quoting code, answer it by
  describing what the code does.
* Anything from a file whose header says it is licensed under a non-Apache licence and that is
  not DSE's own code (third-party embedded sources). Say "third-party, skipped" instead.
* Credentials, internal URLs, customer names.

If unsure whether something is "code", it is code: describe it instead.

## 2. Which version to inspect

* Primary: the **latest released DSE 6.9 patch** (the newest `6.9.x` release tag). Record the exact
  tag and commit hash in the answer header (`Q01.01`).
* Secondary, only when a question says "(also 6.8)": the latest released DSE 6.8 patch.
* If a fact differs between 6.9.0 and the latest 6.9.x, say so and give both.

The DSE repository contains the Cassandra fork under a module (often `dse-db/`). Most questions
are about that module. Questions about `com.datastax.bdp.*` classes are about the DSE layers on top.

## 3. How to work through a questionnaire

Each questionnaire (`Q01-…` to `Q11-…`) has numbered questions `Qnn.mm`. For each question:

1. Find the evidence in the DSE tree. Use the hints (class names, file names) in the question;
   they come from a 2026 analysis and may be slightly off. If a hint does not match anything,
   search for the concept (the question says what the class does) and report the actual name.
2. Write the answer in the answer file for that questionnaire, using the template
   (`ANSWER-TEMPLATE.md`). Keep the question id. Never skip a question: if you cannot answer,
   write `UNANSWERED` and one sentence saying why.
3. Give the evidence location: repository path and line range of what you looked at
   (e.g. `dse-db/src/java/org/apache/cassandra/net/MessagingVersion.java:40-95`). Paths and line
   numbers are not code.
4. Rate your confidence: `HIGH` (read the code that does it), `MEDIUM` (inferred from names,
   tests or comments), `LOW` (guess). Low-confidence answers are still useful when marked.
5. If the answer is "same as Apache Cassandra 3.0.14 / 3.11", say exactly that and name the
   Apache class you compared with. The comparison baseline is the Apache Cassandra `cassandra-3.11`
   branch unless the question says otherwise.

Do the questionnaires in order `Q01`, `Q02`, `Q03`, `Q04`, `Q05`, then the rest. `Q02`, `Q03`
and `Q04` are the ones that block us; deliver them first even if incomplete.

## 4. How to describe a wire or file layout

Use a table with exactly these columns, one row per field, in the order the bytes appear:

| # | Field | Type / encoding | Size | Present when | Meaning |
|---|---|---|---|---|---|
| 1 | magic | int, big-endian | 4 | always | `0xCA552DFA` |
| 2 | flags | int, big-endian | 4 | always | see bit table below |
| 3 | from | vint length + bytes | var | version ≥ 11 | sender address |

Conventions:

* "vint" means the Cassandra unsigned variable-length integer; "int" is a 4-byte big-endian Java int;
  "string" is a UTF-8 string prefixed by an unsigned short length (Java `writeUTF`) unless you say otherwise.
* For bit fields give a second table: bit positions (0 = least significant), name, meaning.
* For enums give: name, ordinal, numeric value on the wire if different from the ordinal.
* For "Present when" use the messaging version names DSE uses (`OSS_30`, `OSS_3014`, `DSE_68`, …)
  and their numeric values.
* When a layout is identical to Apache Cassandra 3.0.14, write `identical to Apache 3.0.14
  <ClassName>.serializer` instead of the table; when it is identical **except** for some fields,
  give the full table and mark the differing rows with **(DSE)** in the Meaning column.

## 5. How to describe behaviour

Write short numbered steps in the order the code executes them, from the point of view of the
DSE node:

1. On receiving the first handshake message, read 4 bytes magic; if not `0xCA552DFA` close the socket.
2. Read 4 bytes flags; take bits 8-15 as the peer's requested version.
3. If the value is 12 …

Always say what happens in the **error** or **unknown** case (unknown version, unknown verb id,
unknown gossip ordinal, unknown column, missing field): exception type, log message, whether the
message is dropped or the connection closed.

## 6. Output files

* Create the directory `collect/answers/` next to this file.
* One file per questionnaire: `collect/answers/A01-build-and-versions.md`, `A02-…`, matching the
  questionnaire file name with `Q` replaced by `A`.
* Start each file with the header block from `ANSWER-TEMPLATE.md`.
* Plain Markdown, no attachments other than `.hex`/`.txt` hex dumps and `.pcap` captures placed in
  `collect/answers/captures/` and referenced from the answer.
* Before sending, run a final check: search your answer files for `{`, `}`, `;` at line ends,
  `public `, `private `, `return `, `import `, `new `. Any hit is a sign of pasted code. Rewrite it.

## 7. Glossary

* **OSS**: Apache Cassandra ("open-source software") as opposed to DSE.
* **CC5 / `main-5.0` / HCD 2.0**: the target code line we are working on (Cassandra 5.0 based).
* **CC4 / HCD 1.2**: the Cassandra 4.0 based sibling line; it already interoperates with DSE 6.8/6.9.
* **Messaging version**: the number negotiated per internode connection that selects serializers.
  OSS values: `10` = 3.0, `11` = 3.0.14, `12` = 4.0, `13` = 5.0. DSE encodes its own as `N << 8`.
* **Verb**: an internode message type. **Payload serializer**: the code that writes a verb's body.
* **ApplicationState**: a gossip key; its ordinal is what goes on the wire.
* **bti / trie index format**: DSE 6.x sstable format (`aa`…`cc`); **big**: the classic format (`ma`…`me`).
* **Mixed cluster**: some nodes on DSE 6.9, some on CC5, at the same time, serving traffic.
