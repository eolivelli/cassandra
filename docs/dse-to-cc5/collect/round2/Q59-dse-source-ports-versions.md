# Q59 — DSE's storage port, its YAML loader and its versions map (five source questions)

**Status: READY (2026-10-19).** Q59 has **source questions only: no lab work and no DDL.** Do not start, stop,
rebuild or destroy the lab.

**Host memory.** Q59 has no lab work, so the host memory rule of `AGENTS.md` (section "The lab host") does not apply
to it: no `free -m`.

**Why Q59 matters.** From 2026-10-19 the upgrade owner's team runs DSE on its own machines for the questions a running
node can answer (decision 3bv). The first runs, `collect/local/L01-dse-storage-port.md`, showed the same on DSE 6.9.26
and on DSE 6.8.65, with no internode TLS:

* a node started with `-Dcassandra.storage_port=7010` and `storage_port: 7000` in `cassandra.yaml` listens on 7010
  (`Starting Messaging Service on /127.0.0.1:7010`), while its `Node configuration` line still prints
  `storage_port=7000`, and its `debug.log` has `Fetching property -Dcassandra.storage_port=7010 default=7000`;
* a node dials its seed on its own `storage_port`: with `storage_port: 7020` it dialed `/127.0.0.1:7020` (`Creating
  messaging pool to /127.0.0.1 (connecting on /127.0.0.1:7020)`), so a node whose port differs from the others' cannot
  join them (`Unable to gossip with any peers`), and two nodes with the same option join;
* `storage_port: 07000`, quoted or not, starts the node on 3584, `storage_port: 0x1B62`, quoted or not, on 7010, and
  `storage_port: "7020"` on 7020.

Q59 asks DSE's code for the reasons behind these results and for what a run cannot show (DSE's start scripts, where
DSE publishes its port, its YAML library), and for the questions about DSE's versions map left open by A53 follow-up 3
and A58 follow-up 13 (`collect/REVIEW-ROUND3.md`, "A53" and "A58"); A58 follow-up 10's runtime part is answered by L01,
its DSE-source part is Q59.2 and Q59.3.

### Rules for Q59 (read them before you start)

1. Read, do not infer: every answer gives the DSE file and line you read. If you cannot find something, search further;
   if you still cannot, write `UNANSWERED` and the files you searched.
2. **No DSE code, not even short.** Not a line, not an expression, not a comparison (`a < b`, `x >= y`, `x == y`), not
   an assignment (`x = 0`, `flag=true`), not a call with or without arguments (`f(x)`, `f()`), not an array access
   (`a[i]`). Names alone are fine (class, method, field, setting, constant, system property, build dependency). Describe
   what the code does in words.
3. **Log texts are allowed:** write each placeholder as `<x>`, never `{}`.
4. Every output asked for is pasted as printed, by the commands given here. Never retype it, never shorten it, never
   leave lines out.
5. Answer in exactly the form each question asks. No extra paragraphs.
6. No drafting text ("Actually", "Wait", "let me re-read").
7. DSE 6.9.26 citations start with `bdp/` (your DSE tree, tag `6.9.26`, commit `0c77b67`). DSE 6.8.65 is read from the
   same tree, without checking out anything (never check out another commit in `bdp/`, and Q59 creates no worktree):
   * search: `git -C bdp grep -n -F '<text>' 6.8.65 -- '*.java'`;
   * read a file with line numbers: `git -C bdp show 6.8.65:<path> | cat -n`.

   Its citations start with `bdp@6.8.65:` and the path in the tree, for example
   `bdp@6.8.65:dse-db/src/java/org/apache/cassandra/net/MessagingService.java:1107`. The prefix says that the file was
   read at the tag, not in a worktree; A45 cited the same commit (`4a7b9ebba46f7a58048ebd13f501b06c5bebaeb5`) as
   `bdp-6.8.65/`, the worktree it created, so a citation of Q59 and one of A45 with the same path name the same file.

### How to answer

* The answers go in a new file, `docs/dse-to-cc5/collect/answers/A59-dse-source-ports-versions.md`.
* It starts with the header block of `collect/ANSWER-TEMPLATE.md`: questionnaire `Q59-dse-source-ports-versions.md`;
  DSE version `6.9.26` (tag `6.9.26`, commit `0c77b67`); secondary version `6.8.65` (tag `6.8.65`, commit as Q59.1
  prints it); comparison baseline n/a (source questions only); Completeness `5 answered / 5 total (Q59.1–Q59.5), k
  UNANSWERED` (k is the number of UNANSWERED). Then one section per question, titled as here (`### Q59.1 — …`), then
  `**Confidence.**` (one line: `HIGH`, `MEDIUM` or `LOW`, and why).
* **Your session may stop in the middle.** So commit and push after every question (lines below). When you start
  again, run from the repository root:
  ```
  git checkout -- docs/dse-to-cc5/collect/answers/ 2>/dev/null; git clean -n docs/dse-to-cc5/collect/answers/
  git -c submodule.recurse=false pull
  git log -1 --format=%s -- docs/dse-to-cc5/collect/answers/A59-dse-source-ports-versions.md
  ```
  The first line drops what an interrupted session changed and did not commit, and lists the new files it left. If it
  lists `A59-dse-source-ports-versions.md`, delete that file with `rm`; if it lists any other file, stop and report.
  The last line prints the last question you committed:
  * nothing: start at Q59.1;
  * `A59: Q59.1` to `A59: Q59.4`: go on with the next question;
  * `A59: Q59.5`: do the end step (Completeness, final check, final commit);
  * `A59: final`: Q59 is done.

  Write again the question that was interrupted. Never rewrite a section that is already committed, except for the
  fixes of the final check. (The `AGENTS.md` rule "if the answer file already exists, stop and report" is for a task
  that starts again from the beginning. In Q59 the file is meant to grow question by question.)

**Order:** Q59.1, Q59.2, Q59.3, Q59.4, Q59.5.

**Commit lines**, from the repository root (the directory that holds `AGENTS.md`):
* after each of Q59.1 to Q59.5 (write the number in place of `N`):
  `git add docs/dse-to-cc5/collect/answers/A59-dse-source-ports-versions.md && git commit -m "A59: Q59.N" && git push`
* at the end: set the Completeness row of the header, run the final check below, fix what it finds, then:
  `git add docs/dse-to-cc5/collect/answers/A59-dse-source-ports-versions.md && git commit -m "A59: final" && git push`

Never add or commit `docs/dse-to-cc5/lab` if `git status` shows it as modified.

**Final check** (`P` holds the pattern; the `<x>` placeholders are not counted as hits; paste the block as it is):
```
P='[{}]|;$|public |private |return |import |new | = | == | != | < | > |`[^`|]*[<>=!][^`|]*`|\w\([^)]*\)|\w=\w|\[[0-9a-z]+\]'
sed 's/<x>/X/g' docs/dse-to-cc5/collect/answers/A59-dse-source-ports-versions.md | grep -nE "$P"
```
Look at every hit. Rewrite it in words if it is DSE code. Keep it only if it is one of these: the English word "new"
in a sentence; a setting written as in its own file (a `cassandra.yaml` setting is written `name: value`, never
`name=value`); a system property written as on a command line (`-Dcassandra.storage_port=7010`); a log text in which
every placeholder is written `<x>` (a `{` left in a log text is a hit to fix); a line of the output pasted by Q59.1;
a value quoted from this questionnaire's preamble (`storage_port=7000`); a markdown link `[text](path)`.

### Q59.1 — Where the code is

Run this from the repository root and paste its output between two lines of three backticks. It prints the commit of
your DSE tree and the commit of the tag `6.8.65`, then, for each text, the files and lines where it appears (tests
left out), first in DSE 6.9.26 (`bdp/…`), then in DSE 6.8.65 (`6.8.65:…`), then the build files that name SnakeYAML:
```
git -C bdp log -1 --format=%h --abbrev=7; git -C bdp rev-parse '6.8.65^{commit}'
for p in 'Node configuration:' 'Starting Messaging Service on' 'Listening on storage port' 'Creating messaging pool to' 'Unable to connect to' 'Failed to receive echo reply' 'due to dead state' 'Clearing interval times' 'Fetching property' 'cassandra.storage_port' 'cassandra.ssl_storage_port' 'getStoragePort' 'getSSLStoragePort' 'PropertyConfiguration' 'DseConfigurationLoader' 'cassandra.config.loader' 'updateNetVersion' 'NET_VERSION' 'setVersion' 'resetVersion' 'getStateForVersionBiggerThan'; do
  echo "== $p"; grep -rn -o --include='*.java' -F "$p" bdp/ | grep -v '/test/'; git -C bdp grep -n -o -F "$p" 6.8.65 -- '*.java' | grep -v '/test/'
done
echo "== snakeyaml"; grep -rn -i -F 'snakeyaml' --include='*.gradle' --include='*.gradle.kts' --include='*.toml' --include='*.xml' --include='*.properties' bdp/ | grep -v '/test/'
git -C bdp grep -n -i -F 'snakeyaml' 6.8.65 -- '*.gradle' '*.gradle.kts' '*.toml' '*.xml' '*.properties' | grep -v '/test/'
```
Expected: the first line `0c77b67` and the second `4a7b9ebba46f7a58048ebd13f501b06c5bebaeb5` (the commit A45
recorded); if either differs, stop and report.

The first eight patterns are log texts. For those the logs of L01 and A52, and A53 Q53.1's search, name a file and line,
and under each of them the output is expected to have a line naming that file at that line or up to five lines below it
(the text can sit below the start of the statement), each with its directory before it:

| Pattern | DSE 6.9.26 | DSE 6.8.65 |
|---|---|---|
| `Node configuration:` | `Config.java:726` | `Config.java:716` |
| `Starting Messaging Service on` | `NettyFactory.java:142` | `NettyFactory.java:138` |
| `Listening on storage port` | `MessagingService.java:594` | none expected (not logged in L01) |
| `Creating messaging pool to` | `MessagingService.java:1155` | `MessagingService.java:1107` |
| `Unable to connect to` | `OutboundMessagingConnection.java:509` | `OutboundMessagingConnection.java:482` |
| `Failed to receive echo reply` | `Gossiper.java:1282` (A53 Q53.1) | not known |
| `due to dead state` | `Gossiper.java:1368` (A53 Q53.1) | not known |
| `Clearing interval times` | `Gossiper.java:1201` (A52's captures) | not known |

If one of these prints nothing where a line is expected, or its file differs or its line is not within those five
lines, do not stop: under the output write one line per such pattern and version, `<pattern>, <version>: UNANSWERED
(not found)` or `<pattern>, <version>: found at <file:line> instead`, and answer the other questions; a pattern not
found makes Q59.1 count as UNANSWERED in the Completeness row. The other patterns are names to search: for them an
empty result is an answer, not a stop; write `<pattern>, <version>: none` under the output.

### Q59.2 — `storage_port` and `-Dcassandra.storage_port`

L01 showed both releases listening on `-Dcassandra.storage_port` over `storage_port` of `cassandra.yaml`, printing the
file's value in `Node configuration:`, logging `Fetching property -Dcassandra.storage_port=<x> default=<x>`, and dialing
a seed on their own port. Give the code behind it, and what a run cannot show.

| Question | DSE 6.9.26 (in words) | file:line | DSE 6.8.65 (in words, or "same") | file:line |
|---|---|---|---|---|
| Where the port the node listens on for internode messages is set from the system property `cassandra.storage_port`, with `storage_port` of `cassandra.yaml` as its default (the code that logs `Fetching property <x> default=<x>`, not its logger), and why `Node configuration:` prints the file's value (is it printed before the property is read, or does the property never replace the setting) | | | | |
| The same for `ssl_storage_port` and `cassandra.ssl_storage_port` (not run in L01, which had no internode TLS): where each is read, and which one wins when both are set | | | | |
| Where the port a node dials towards a peer without internode TLS is chosen, and whether anything known about the peer (gossip, `system.peers`, other) can change it from the node's own port | | | | |
| What `encryption: enabled (jdk)` in `Starting Messaging Service on <x>` names, on a node whose `internode_encryption` is `none` (L01: DSE 6.9.26 logs it with `security level NONE`, DSE 6.8.65 logs `encryption: disabled`) | | | | |
| Which `Starting Messaging Service on <x>` lines a node writes at one start with internode TLS, and in which order: with `internode_encryption: all`, and with `dc` or `rack` (one per socket it opens, `ssl_storage_port`'s and `storage_port`'s?); DSE 6.9.26 with `enable_legacy_ssl_storage_port` on and off | | | | |
| Does anything in DSE's start scripts or shipped configuration set `-Dcassandra.storage_port` or `-Dcassandra.ssl_storage_port`? Search the files of `bdp/` that become `bin/`, `resources/cassandra/conf/` and `resources/dse/conf/` in a DSE installation, `dse-db/conf/`, `dse-env.sh`, `cassandra-env.sh` and `jvm*.options` (give their paths in `bdp/`). List each place, or "none" | | | | |
| Does DSE write the port it listens on anywhere a peer or a tool can read it (gossip, `system.local`, `system.peers`, JMX, other)? | | | | |

### Q59.3 — The YAML loader

L01 showed, on both releases, `07000` and `'07000'` read as 3584, `0x1B62` and `'0x1B62'` as 7010, and `"7020"` as
7020. Give the code that makes it so.

| Question | DSE 6.9.26 (in words) | file:line | DSE 6.8.65 (in words, or "same") | file:line |
|---|---|---|---|---|
| Which class loads `cassandra.yaml` (the class the system property `cassandra.config.loader` names on a DSE node, or the default when none is named), and which YAML library and version it uses, as DSE's build files declare the dependency (for example `dse-db/build.gradle`; give the file and line of the declaration) | | | | |
| How an integer setting such as `storage_port` is read from the file (the YAML library's typed reading of the setting, DSE's own code, other), and what makes a quoted value go through the same reading as an unquoted one | | | | |

### Q59.4 — Who writes DSE's versions map, and when gossip changes it

"The versions map" is the per-peer messaging version that decides, among other things, the port of each connection
attempt (A53 Q53.2, A45 Q45.2). A53 Q53.2 named two writers, the inbound and the outbound handshake. A45 Q45.2 item 3,
A19 Q19.04 (e) and Q19.06 item 2, and A48 Q48.3.1 rows 2 and 4 also name `StorageService.updateNetVersion`, on a peer's
gossiped `NET_VERSION` (A45: `StorageService.java:2933-2944`; A19: 2934-2945; A48: 2899, 2939 and 3846). A19 names
`MessagingService.setVersion` as the method that writes an entry (Q19.04) and `MessagingService.resetVersion`, called
from `Gossiper.removeEndpoint`, as the one that removes it (Q19.06 item 1).

| Question | DSE 6.9.26 (in words) | file:line | DSE 6.8.65 (in words, or "same") | file:line |
|---|---|---|---|---|
| Every caller of `MessagingService.setVersion` and of `MessagingService.resetVersion`, and any other place that writes or removes a peer's entry in the versions map: list each, with what triggers it | | | | |
| `updateNetVersion`: from which gossip callbacks it is called (`onJoin`, `onChange`, `onAlive`, `onRestart`, other), and what it stores | | | | |
| (a) Does `onChange` skip `NET_VERSION` (or every state but the status states) for an endpoint in a dead state such as `hibernate` or `shutdown`? yes/no | | | | |
| (b) Does `onRestart` store the `NET_VERSION` of the peer's previous state, at a generation change? yes/no | | | | |
| (c) Within one generation, does gossip leave out of the states it sends an unchanged `NET_VERSION` once the receiver's digest advertises a version at or above it; and at a generation change, does it send the whole state? A38 Q38.03 says the first, without the generation (`getStateForVersionBiggerThan`, `Gossiper.java:1115`): confirm or correct it | | | | |
| Does marking a peer down, convicting it (`markDead`, `convict`) or removing it change its entry in the versions map? | | | | |

### Q59.5 — The rest of A53's follow-up 3

| Question | Answer (in words, DSE 6.9.26) | file:line |
|---|---|---|
| Which listener closes the outbound pool towards a peer at its generation change when the new state is a dead state (A52: node 1 towards node 5, 20:48:29.0, right after `Clearing interval times <x> due to generation change` and the `due to dead state` line, a second before `Creating messaging pool to <x>`). The A44 review inferred, from the Apache lineage, that `markDead` convicts the peer and `onDead` drops its pool, against A53 Q53.4 (which says that neither touches the pool): confirm or refute it | | |
| (i) On a node that sees a peer restart on DSE 6.9.26 (A52: node 1 for node 5, between 20:48:28.2 and 20:48:30.0): what can store a version below `DSE_697` for that peer, besides a handshake from it | | |
| (ii) On a node just restarted on DSE 6.9.26 (A52, the first rollback: node 5 for node 3, which did not restart, after node 5's start, 20:08:02.678): what can store 12 for a peer that did not restart; in particular, does an inbound handshake at 12 on `ssl_storage_port` store it | | |
| What sets the 11 s between two echo attempts (`Failed to receive echo reply from <x>`): the constant or setting, its name and value, and how 11 s comes out of it | | |

Then one line, from Q59.4 and Q59.5 only: "A peer's entry in a DSE 6.9.26 node's versions map changes when: [each
trigger, in words]", with the file:line each rests on.
