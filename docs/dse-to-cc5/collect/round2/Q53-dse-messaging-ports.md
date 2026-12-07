# Q53 — DSE 6.9.26: which port a node dials after a peer restarts (five source questions)

**Status: READY (2026-10-12).** A52 is reviewed (`collect/REVIEW-ROUND3.md`, section "A52", follow-up 3). Q53 has
**source questions only: no lab work and no DDL.** Do not start, stop, rebuild or destroy the lab. Q51's cluster may
stay as it is.

**Host memory.** Q53 has no lab work, so the host memory rule of `AGENTS.md` (section "The lab host") does not apply
to it: no `free -m`.

**Why Q53 matters.** After a rollback to DSE 6.9.26 with internode TLS and DSE's legacy port off, one DSE node kept
dialing the rolled-back node on its `ssl_storage_port` (7001), where it does not listen, until it was restarted. The
logs of A52 suggest when DSE picks 7001 or 7000 and what can make it change, but only DSE's code can say it. Q53 asks
for that code's behaviour, in words, with file and line.

### Rules for Q53 (read them before you start)

1. Read, do not infer: every answer gives the DSE file and line you read. If you cannot find something, write
   `UNANSWERED` and the files you searched.
2. **No DSE code, not even short.** Not a line, not an expression, not a comparison (`a < b`, `x >= y`, `x == y`), not
   an assignment (`x = 0`, `flag=true`), not a call with or without arguments (`f(x)`, `f()`), not an array access
   (`a[i]`). Names alone are fine (class, method, field, setting, constant). Describe what the code does in words.
3. **Log texts are allowed:** write each placeholder as `<x>`, never `{}`. Example: `Creating messaging pool to <x>
   (connecting on <x>)`.
4. Every output asked for is pasted as printed, by the commands given here. Never retype it, never shorten it, never
   leave lines out.
5. Answer in exactly the form each question asks. No extra paragraphs.
6. No drafting text ("Actually", "Wait", "let me re-read").
7. DSE citations start with `bdp/` (your DSE 6.9.26 tree, tag `6.9.26`, commit `0c77b67`).

### How to answer

* The answers go in a new file, `docs/dse-to-cc5/collect/answers/A53-dse-messaging-ports.md`.
* It starts with the header block of `collect/ANSWER-TEMPLATE.md`: questionnaire `Q53-dse-messaging-ports.md`; DSE
  version `6.9.26` (tag `6.9.26`, commit `0c77b67`); secondary version n/a; comparison baseline n/a; Completeness
  `5 answered / 5 total (Q53.1–Q53.5), k UNANSWERED` (k is the number of UNANSWERED). Then one section per question,
  titled as here (`### Q53.1 — …`), then `**Confidence.**` (one line: `HIGH`, `MEDIUM` or `LOW`, and why).
* **Your session may stop in the middle.** So commit and push after every question (lines below). When you start
  again, run from the repository root:
  ```
  git checkout -- docs/dse-to-cc5/collect/answers/ 2>/dev/null; git clean -n docs/dse-to-cc5/collect/answers/
  git pull
  git log -1 --format=%s -- docs/dse-to-cc5/collect/answers/A53-dse-messaging-ports.md
  ```
  The first line drops what an interrupted session changed and did not commit, and lists the new files it left. If it
  lists `A53-dse-messaging-ports.md`, delete that file with `rm`; if it lists any other file, stop and report. The last
  line prints the last question you committed:
  * nothing: start at Q53.1;
  * `A53: Q53.1` to `A53: Q53.4`: go on with the next question;
  * `A53: Q53.5`: do the end step (Completeness, final check, final commit);
  * `A53: final`: Q53 is done.

  Write again the question that was interrupted. Never rewrite a section that is already committed, except for the
  fixes of the final check. (The `AGENTS.md` rule "if the answer file already exists, stop and report" is for a task
  that starts again from the beginning. In Q53 the file is meant to grow question by question.)

**Order:** Q53.1, Q53.2, Q53.3, Q53.4, Q53.5.

**Commit lines**, from the repository root (the directory that holds `AGENTS.md`):
* after each of Q53.1 to Q53.5 (write the number in place of `N`):
  `git add docs/dse-to-cc5/collect/answers/A53-dse-messaging-ports.md && git commit -m "A53: Q53.N" && git push`
* at the end: set the Completeness row of the header, run the final check below, fix what it finds, then:
  `git add docs/dse-to-cc5/collect/answers/A53-dse-messaging-ports.md && git commit -m "A53: final" && git push`

**Final check** (`P` holds the pattern; the `<x>` placeholders are not counted as hits; paste the block as it is):
```
P='[{}]|;$|public |private |return |import |new | = | == | != | < | > |`[^`|]*[<>=!][^`|]*`|\w\([^)]*\)|\w=\w|\[[0-9a-z]+\]'
sed 's/<x>/X/g' docs/dse-to-cc5/collect/answers/A53-dse-messaging-ports.md | grep -nE "$P"
```
Look at every hit. Rewrite it in words if it is DSE code. Keep it only if it is one of these: the English word "new"
in a sentence; a setting written as in its own file (a `cassandra.yaml` setting is written `name: value`, never
`name=value`); a log text in which every placeholder is written `<x>` (a `{` left in a log text is a hit to fix); a
line of the output pasted by Q53.1; a value quoted from the lab's logs (`dse(6)`); a markdown link `[text](path)`.

**The setting the questions are about.** `internode_encryption: dc` (Q53.2 asks where `rack` or `all` differ),
`enable_legacy_ssl_storage_port: false` on every DSE node, `storage_port: 7000`, `ssl_storage_port: 7001`. "The peer"
is another node of the cluster, of another data center, that was restarted (it may have run another product before,
on the same address).

### Q53.1 — Where the log lines come from

Run this from the repository root and paste its output between two lines of three backticks. It prints the commit of
your DSE tree, then, for each log text, the file and line where it is written and the text alone (no source line):
```
git -C bdp log -1 --format=%h --abbrev=7; for p in 'Creating messaging pool to' 'with a different port for secure communication' 'Forcing conviction of' 'due to dead state' 'Sending messages to' 'Failed to receive echo reply' 'too many failed echo attempts' 'Pending echos did not reach'; do echo "== $p"; grep -rn -o --include='*.java' -F "$p" bdp/ | grep -v '/test/'; done
```
Expected: the first line `0c77b67`, then under each pattern, in this order, a line naming this file at that line or up
to five lines below it (the lab's logs name them; the text can sit below the start of the statement):
`MessagingService.java:1155`, `OutboundMessagingConnection.java:456`, `FailureDetector.java:329`, `Gossiper.java:1368`,
`StorageService.java:1039`, `Gossiper.java:1282`, `Gossiper.java:1286`, `Gossiper.java:2369`, each with its directory
before it. If the first line is not `0c77b67`, stop and report. If a pattern prints nothing, or its file differs or its
line is not within those five lines, do not stop: under the output write one line per such pattern,
`<pattern>: UNANSWERED (not found)` or `<pattern>: found at <file:line> instead`, and answer the other questions; a
pattern not found makes Q53.1 count as UNANSWERED in the Completeness row.

### Q53.2 — The port of a new outbound connection

The log line `Creating messaging pool to <x> (connecting on <x>)` (Q53.1). Answer in this form:

| Question | Answer (in words) | file:line |
|---|---|---|
| What decides whether a new pool towards the peer connects on `storage_port` or on `ssl_storage_port`: every input it reads (settings, what is known about the peer: its messaging version, its DSE version from gossip, its data center, a cache, other) | | |
| The rule, for the setting above, towards a peer of another data center: when `ssl_storage_port`, when `storage_port` | | |
| Where each input about the peer comes from (a handshake from the peer, a handshake to it, gossip, `system.peers`, other), and when it is set | | |
| When each input about the peer is cleared or reset (the peer marked down, convicted, its generation changes, removed, never) | | |
| Is the port chosen once, when the pool is created, or again at each connection attempt? | | |
| Where `internode_encryption: rack` or `all` change the rule | | |

### Q53.3 — `changing connectionId to <x> with id <x> from <x> to <x> via (<x>,<x>), with a different port for secure communication, because peer version is <x>`

The lab's logs show this line moving connections both ways: to `storage_port` with `because peer version is dse(6)`,
and to `ssl_storage_port` with `because peer version is 12` (node 2 towards node 5, 20:48:28, right after node 5's
restart on DSE). In the answer, write the text as it is in the source, each placeholder as `<x>`.

| Question | Answer (in words) | file:line |
|---|---|---|
| The condition that makes DSE log this line and change the port | | |
| When the condition is checked: at each connection attempt, on an established connection, or both | | |
| What can make the condition true for a peer whose pool connects on `ssl_storage_port` (for example a connection received from the peer, a gossip state, a timer) | | |
| Is an established, working connection ever moved to the other port? | | |
| Which peer versions move a connection to `ssl_storage_port`, and which to `storage_port`; what the values `12` and `dse(6)` stand for | | |
| Where the peer version in this line comes from, and what sets it to `12` for a peer that was just restarted on DSE 6.9.26 | | |

### Q53.4 — The peer marked down, and the connections at gossip settle

| Question | Answer (in words) | file:line |
|---|---|---|
| `Forcing conviction of <x>` and `Not marking <x> alive due to dead state`: what each does to the outbound pool towards the peer (closed, destroyed and created again later, kept) | | |
| After that, what creates the pool again, and which port rule of Q53.2 applies then | | |
| `Sending messages to <x>` at a node's start: which peers it is logged for (every known peer, only those marked alive, only seeds, other) | | |
| What it does to the connections towards that peer | | |
| `Pending echos did not reach 0 after <x> tries, forcing. <x> outstanding echos`: what it does with the peers whose echo is outstanding (are they left out of `Sending messages to`?) | | |
| Is a peer left out of `Sending messages to` when its echo reply failed, or when gossip says it restarted (`has restarted, now UP`) but it was never marked `is now UP`? | | |

### Q53.5 — Echoes, and whether a node gets out of it by itself

| Question | Answer (in words) | file:line |
|---|---|---|
| `Failed to receive echo reply from <x>`: which node sends the echo, which waits for the reply, and the time between two attempts (the constant or setting, its name and value) | | |
| `Resetting connection pool to <x>, too many failed echo attempts: <x>.  This usually indicates a network issue.`: the threshold (name and value), on which node it runs (the one sending the echo, or the other) | | |
| What the reset does to the pools of that node towards the peer, and which port rule of Q53.2 applies to the new pool | | |
| After a first reset, do the attempts and the resets go on (how often), or stop | | |
| Does the reset on one node close the connections that the other node holds, or only its own | | |

Then one line, from the answers above only: "A DSE node whose pool towards the peer connects on the peer's
`ssl_storage_port`, while the peer listens on `storage_port` only, moves to `storage_port` by itself when: [the condition, in words]"
(or "never, until it or the peer restarts"), with the file:line it rests on.
