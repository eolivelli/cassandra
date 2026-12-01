# Prompt for Bob

Replace `<COUNT>` with the number of merged PRs to collect (first run: 30, second run: 200).

```
Collect PR review data for the reviewer-hints library.

1. Go to your checkout of the cassandra repository. Make sure it has a remote for
   https://github.com/eolivelli/cassandra (add it as `eolivelli` if missing).
   Run `git fetch eolivelli reviewer-hints` and `git checkout -B reviewer-hints eolivelli/reviewer-hints`.
   The working tree must be clean before you start.
2. Check the prerequisites: `jq --version` works, and `gh api repos/datastax/cassandra -q .full_name`
   prints `datastax/cassandra`. If it fails with a SAML error, stop and report: the gh token must be
   SSO-authorized for the datastax organization.
3. Delete the previous data with `git rm -rq reviewer-hints/source-data`, then from the repository
   root run `COUNT=<COUNT> reviewer-hints/collect/collect.sh`
   (other defaults: REPO=datastax/cassandra, BASE="main main-5.0 main-4.0",
   OUT=reviewer-hints/source-data). It makes about 6 API calls per PR and retries transient GitHub
   errors (502, timeouts) by itself.
   If it still stops (rate limit, network), run the same command again, without deleting anything:
   it keeps the PR selection and the files already fetched, and resumes. Give up after three
   failed runs and report the errors. Do not change the script, and do not commit partial data.
4. Check the result:
   - `jq length reviewer-hints/source-data/merged-prs.json` prints <COUNT>;
   - `ls reviewer-hints/source-data/prs | wc -l` prints <COUNT>;
   - every `reviewer-hints/source-data/prs/*/` holds the six files pr.json, reviews.json,
     review-comments.json, conversation.json, commits.json, threads.json, each valid JSON
     (`jq empty <file>`);
   - `reviewer-hints/source-data/logins.tsv` is not empty.
5. Commit only `reviewer-hints/source-data/` with the message
   `reviewer-hints: review data of the last <COUNT> merged PRs`
   and push with `git push eolivelli reviewer-hints`. Push only to the eolivelli remote,
   never to origin or any other remote.
6. Reply with the pushed commit SHA, the PR number range and the merge date range covered,
   the PR count per base branch (`jq -r '.[].baseRefName' reviewer-hints/source-data/merged-prs.json | sort | uniq -c`),
   and the content of logins.tsv.
```

## main-4.0 history (PR list from git)

`main-4.0-prs.txt` lists the PR numbers in the first-parent commit titles of `origin/main-4.0` since
2024-12-01 (main-4.0 was called `main` before November 2026, so its PRs cannot be selected by base).
Regenerate it with:
`git log --first-parent origin/main-4.0 --since=2024-12-01 --format=%s | grep -o '(#[0-9]*)$' | tr -d '(#)' | sort -n | uniq`

```
Collect PR review data of the main-4.0 history for the reviewer-hints library.

1. Go to your checkout of the cassandra repository. Run `git fetch eolivelli reviewer-hints` and
   `git checkout -B reviewer-hints eolivelli/reviewer-hints`. `git status --short` must print nothing.
2. Check the prerequisites: `jq --version` works, and `gh api repos/datastax/cassandra -q .full_name`
   prints `datastax/cassandra` (if SAML fails, stop and report).
3. From the repository root run
   `PR_LIST=reviewer-hints/collect/main-4.0-prs.txt OUT=reviewer-hints/source-data-main-4.0 reviewer-hints/collect/collect.sh`
   It fetches about 430 PRs, 6 API calls each, and retries transient GitHub errors by itself.
   Numbers that are not PRs of datastax/cassandra are skipped with a message; that is expected.
   If it stops (rate limit, network), run the same command again without deleting anything: it
   resumes. Give up after three failed runs and report the errors. Do not change the script, and
   do not touch reviewer-hints/source-data/.
4. Check the result:
   - `jq length reviewer-hints/source-data-main-4.0/merged-prs.json` equals
     `ls reviewer-hints/source-data-main-4.0/prs | wc -l`, and is above 350;
   - every `reviewer-hints/source-data-main-4.0/prs/*/` holds the six files pr.json, reviews.json,
     review-comments.json, conversation.json, commits.json, threads.json, each valid JSON
     (`jq empty <file>`);
   - `reviewer-hints/source-data-main-4.0/logins.tsv` is not empty.
5. Commit only `reviewer-hints/source-data-main-4.0/` with the message
   `reviewer-hints: review data of the main-4.0 PRs since 2024-12`
   and push with `git push eolivelli reviewer-hints`. Push only to the eolivelli remote.
6. Reply with the pushed commit SHA, the number of PRs collected and skipped, the merge date range,
   the PR count per base branch (`jq -r '.[].baseRefName' reviewer-hints/source-data-main-4.0/merged-prs.json | sort | uniq -c`),
   and the content of logins.tsv.
```
