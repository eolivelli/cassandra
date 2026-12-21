<!--
Copyright IBM Corp.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
-->

# Mock test suite of the fork-pr-sync skill

For maintainers of `fork-pr-sync.sh`. This suite is not part of the skill: the skill never runs it.

It runs `fork-pr-sync.sh plan` and `apply` and checks the resulting branches, PRs, titles and descriptions. **It
never contacts GitHub.** Instead, per scenario:

- two local bare repositories, `github.com/eolivelli/cassandra.git` and `github.com/datastax/cassandra.git` under a
  temporary directory, stand in for the fork and datastax/cassandra (their paths pass the script's remote URL
  check), and a throwaway checkout has them as its `eolivelli` and `origin` remotes (`FPS_REPO_DIR`);
- `fakegh.py` stands in for `gh` (`FPS_GH`), backed by a JSON state file: the fork PRs, the datastax PRs, SAML
  blocking. It accepts only the subcommands, flags and `--json` fields the script uses and fails like gh on anything
  else;
- every command gets an environment built from a whitelist: a `PATH` with only the fake `gh` and links to the local
  tools, its own `HOME`, no user or system git configuration, the C locale.

Every `plan` is checked to be read-only (no ref moved in either bare repository, no write call of gh, no change of
the fake state), every `apply` to leave the fork untouched. `t_no_merge_text` checks that the script text holds no
command or flag that merges, closes, reviews, comments, deletes or forces, and calls only `gh pr view`, `pr list`,
`pr create` and `pr edit`. `t_force_lease` moves the upstream branch from a `pre-push` hook to check that the lease
refuses the push.

## Running

From the root of the checkout:

```bash
python3 -I .bob/skills/fork-pr-sync/test/test.py [--keep] [t_new t_stops ...]
```

It takes about a minute and ends with `PASS: <k> check(s) in <s> scenario(s)` (exit code 0) or `FAIL: …` with the
failed checks and crashed scenarios (exit code 1). `--keep` keeps the temporary directory.

Requires Python 3.7 or newer (standard library only), git 2.29 or newer, jq, bash 4.4 or newer and GNU coreutils.
