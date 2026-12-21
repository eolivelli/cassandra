#!/usr/bin/env python3
#
# Copyright IBM Corp.
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
# http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.
#

# Mock test suite of the fork-pr-sync skill (see README.md). It runs fork-pr-sync.sh against two local bare
# repositories and a fake gh (fakegh.py). It never contacts GitHub: the PATH of every command holds only the fake gh
# and links to the local tools, HOME is a temporary directory, and no user or system git configuration is read.
#
# Usage, from the root of the checkout:
#   python3 -I .bob/skills/fork-pr-sync/test/test.py [--keep] [scenario ...]
# Exit code 0 when every check passes, 1 otherwise.

import argparse
import json
import os
import shutil
import subprocess
import sys
import tempfile
import traceback

HERE = os.path.dirname(os.path.abspath(__file__))
SCRIPT = os.path.join(os.path.dirname(HERE), 'fork-pr-sync.sh')
FAKE = os.path.join(HERE, 'fakegh.py')
TOOLS = ['bash', 'sh', 'git', 'jq', 'awk', 'cat', 'cmp', 'cut', 'dirname', 'grep', 'head', 'mktemp', 'rm', 'sed',
         'sha256sum', 'sleep', 'sort', 'tail', 'tr', 'wc', 'env']
WHO = {'GIT_AUTHOR_NAME': 'Dev', 'GIT_AUTHOR_EMAIL': 'dev@ibm.com', 'GIT_COMMITTER_NAME': 'Dev',
       'GIT_COMMITTER_EMAIL': 'dev@ibm.com'}
# Never in the script: the commands and flags that would merge, close, review, comment, delete or force.
FORBIDDEN = ['pr merge', 'pr close', 'pr review', 'pr comment', '/merge', '--delete', 'push --force ', 'push -f',
             '--admin']

FAILS = []
CHECKS = [0]


def check(cond, msg):
    CHECKS[0] += 1
    if not cond:
        FAILS.append(msg)
    return cond


class Env:
    """Two bare repositories (github.com/eolivelli/cassandra.git, github.com/datastax/cassandra.git), a checkout with
    the remotes eolivelli and origin, a dev clone that makes the commits, and the fake gh state."""

    def __init__(self, root, name):
        self.dir = os.path.join(root, name)
        self.fork = os.path.join(self.dir, 'github.com', 'eolivelli', 'cassandra.git')
        self.up = os.path.join(self.dir, 'github.com', 'datastax', 'cassandra.git')
        self.co = os.path.join(self.dir, 'checkout')
        self.dev = os.path.join(self.dir, 'dev')
        self.state = os.path.join(self.dir, 'state.json')
        self.log = os.path.join(self.dir, 'gh.log')
        bin_dir = os.path.join(self.dir, 'bin')
        home = os.path.join(self.dir, 'home')
        for d in (bin_dir, home, os.path.join(self.dir, 'tmp')):
            os.makedirs(d)
        for t in TOOLS:
            p = shutil.which(t)
            if not p:
                raise RuntimeError('%s is required' % t)
            os.symlink(p, os.path.join(bin_dir, t))
        self.gh = os.path.join(bin_dir, 'gh')
        with open(self.gh, 'w') as f:
            f.write('#!%s\nexec %s -I %s "$@"\n' % (shutil.which('bash'), sys.executable, FAKE))
        os.chmod(self.gh, 0o755)
        gitconfig = os.path.join(self.dir, 'gitconfig')
        open(gitconfig, 'w').close()
        self.env = dict(WHO, PATH=bin_dir, HOME=home, GIT_CONFIG_GLOBAL=gitconfig, GIT_CONFIG_NOSYSTEM='1',
                        GIT_TERMINAL_PROMPT='0', LC_ALL='C', LANG='C', TMPDIR=os.path.join(self.dir, 'tmp'),
                        MOCK_STATE=self.state, MOCK_FORK=self.fork, MOCK_UPSTREAM=self.up, MOCK_LOG=self.log,
                        FPS_REPO_DIR=self.co, FPS_GH=self.gh, FPS_SETTLE_TRIES='1')
        for b in (self.fork, self.up):
            self.git('init', '-q', '--bare', '-b', 'main', b)
        self.git('init', '-q', '-b', 'main', self.dev)
        self.git('-C', self.dev, 'remote', 'add', 'fork', self.fork)
        self.git('-C', self.dev, 'remote', 'add', 'up', self.up)
        for i in range(3):
            self.commit('main', 'main %d' % i)
        self.git('-C', self.dev, 'push', '-q', 'up', 'main')
        self.git('-C', self.dev, 'push', '-q', 'fork', 'main')
        self.git('init', '-q', '-b', 'main', self.co)
        self.git('-C', self.co, 'remote', 'add', 'eolivelli', self.fork)
        self.git('-C', self.co, 'remote', 'add', 'origin', self.up)
        self.s = {'fork': {'prs': []}, 'upstream': {'prs': []}}
        self.save()

    def git(self, *a, check=True):
        r = subprocess.run(['git'] + list(a), capture_output=True, text=True, env=self.env)
        if check and r.returncode:
            raise RuntimeError('git %s failed: %s' % (' '.join(a), r.stderr))
        return r.stdout.strip()

    def save(self):
        with open(self.state, 'w') as f:
            json.dump(self.s, f)

    def load(self):
        with open(self.state) as f:
            self.s = json.load(f)
        return self.s

    def commit(self, branch, msg, start=None):
        """A commit on branch in the dev clone (created at start when given); returns its sha."""
        if start:
            self.git('-C', self.dev, 'checkout', '-q', '-B', branch, start)
        elif self.git('-C', self.dev, 'symbolic-ref', '--short', 'HEAD') != branch:
            self.git('-C', self.dev, 'checkout', '-q', branch)
        path = os.path.join(self.dev, branch.replace('/', '_') + '.txt')
        with open(path, 'a') as f:
            f.write(msg + '\n')
        self.git('-C', self.dev, 'add', '-A')
        self.git('-C', self.dev, 'commit', '-q', '-m', msg)
        return self.git('-C', self.dev, 'rev-parse', 'HEAD')

    def push_fork(self, branch, force=False):
        self.git('-C', self.dev, 'push', '-q', 'fork', ('+' if force else '') + branch + ':' + branch)

    def feature(self, branch, n=2, start='main', number=10, **pr):
        """A fork branch with n commits from start, pushed, and its open fork PR against main."""
        for i in range(n):
            self.commit(branch, 'Change %d of %s' % (i, branch), start if i == 0 else None)
        self.push_fork(branch)
        p = {'number': number, 'head': branch, 'base': 'main', 'state': 'OPEN', 'draft': False,
             'title': 'A change', 'body': 'What it does.\n\nHow it is tested.'}
        p.update(pr)
        self.s['fork']['prs'].append(p)
        self.save()
        return self.sha(self.fork, branch)

    def sha(self, repo, branch):
        return self.git('--git-dir', repo, 'rev-parse', '--verify', '-q', 'refs/heads/' + branch, check=False) or None

    def refs(self):
        return [self.git('--git-dir', r, 'for-each-ref', '--format=%(refname) %(objectname)') for r in (self.fork,
                                                                                                        self.up)]

    def calls(self):
        if not os.path.exists(self.log):
            return []
        with open(self.log) as f:
            return [json.loads(x) for x in f]

    def run(self, *a):
        r = subprocess.run(['bash', SCRIPT] + list(a), capture_output=True, text=True, env=self.env, timeout=120)
        return r.returncode, r.stdout + r.stderr

    def plan(self, n=10, *extra, expect_rc=0):
        """Runs plan and checks it is read-only: no ref moved, no gh write call, no state change."""
        before = (self.refs(), json.dumps(self.load(), sort_keys=True), len(self.calls()))
        rc, out = self.run('plan', str(n), *extra)
        writes = [c for c in self.calls()[before[2]:] if c[:2] in (['pr', 'create'], ['pr', 'edit'])]
        check(self.refs() == before[0], 'plan moved a ref:\n' + out)
        check(not writes, 'plan called gh to write: %s' % writes)
        check(json.dumps(self.load(), sort_keys=True) == before[1], 'plan changed the gh state')
        check(rc == expect_rc, 'plan %s %s: exit %d, expected %d:\n%s' % (n, extra, rc, expect_rc, out))
        return out

    def apply(self, n, consent, *extra):
        fork_refs = self.refs()[0]
        rc, out = self.run('apply', str(n), '--consent', consent, *extra)
        check(self.refs()[0] == fork_refs, 'apply changed the fork:\n' + out)
        return rc, out

    def up_prs(self, head):
        return [p for p in self.load()['upstream']['prs'] if p['head'] == head]


def line(out, prefix):
    for x in out.splitlines():
        if x.startswith(prefix):
            return x[len(prefix):]
    return None


def consent(out):
    return line(out, 'CONSENT=')


def counts(c):
    return c.split(': ', 1)[1] if c else None


def expect_stop(e, n, text, *extra):
    before = e.refs()
    out = e.plan(n, *extra, expect_rc=1)
    check(out.startswith('STOP: ') and text in out, 'expected STOP with "%s":\n%s' % (text, out))
    check(consent(out) is None, 'a STOP has no CONSENT:\n' + out)
    check(e.refs() == before, 'a STOP moved a ref')


# ── scenarios ────────────────────────────────────────────────────────────────────────────────────────────────────

def t_new(e):
    head = e.feature('HCD-1-new', body='Line one.\n\nLine two.\n')
    out = e.plan()
    check('STATE=NEW' in out, 'NEW expected:\n' + out)
    check(counts(consent(out)) == '0 force-push(es), 0 base change(s), 0 description rewrite(s), 1 new PR(s) on '
          'datastax/cassandra', 'NEW consent:\n' + out)
    check(consent(out).startswith('yes, run sync plan %s: ' % line(out, 'PLAN_ID=')), 'consent names the plan id')
    check('TITLE=A change' in out and 'Line two.' in out, 'NEW shows the texts:\n' + out)
    rc, res = e.apply(10, consent(out))
    check(rc == 0 and 'MATCH=yes' in res, 'NEW apply:\n' + res)
    check(e.sha(e.up, 'HCD-1-new') == head, 'NEW pushed the head')
    prs = e.up_prs('HCD-1-new')
    check(len(prs) == 1 and prs[0]['base'] == 'main' and not prs[0]['draft'], 'NEW PR: %s' % prs)
    check(prs and prs[0]['title'] == 'A change' and prs[0]['body'] == 'Line one.\n\nLine two.\n',
          'NEW texts verbatim: %s' % prs)
    out = e.plan()
    check('PLAN=EMPTY' in out and consent(out) is None and 'texts same' in out, 'in sync:\n' + out)
    rc, res = e.apply(10, 'yes')
    check(rc == 1 and 'REFUSED' in res, 'a wrong consent is refused even with nothing to do:\n' + res)


def t_new_draft(e):
    e.feature('cndb-2-draft', draft=True)
    rc, res = e.apply(10, consent(e.plan()))
    prs = e.up_prs('cndb-2-draft')
    check(rc == 0 and prs and prs[0]['draft'], 'a draft fork PR gives a draft upstream PR:\n' + res)


def sync_new(e, branch, **pr):
    e.feature(branch, **pr)
    rc, res = e.apply(10, consent(e.plan()))
    check(rc == 0, 'initial sync:\n' + res)


def t_fast_forward(e):
    sync_new(e, 'HCD-3-ff')
    calls = len(e.calls())
    e.commit('HCD-3-ff', 'review fix')
    e.push_fork('HCD-3-ff')
    out = e.plan()
    check('PUSH_FAST_FORWARD' in out and 'TITLE=unchanged' in out and 'DESCRIPTION=unchanged' in out, 'FF:\n' + out)
    check(counts(consent(out)) == '0 force-push(es), 0 base change(s), 0 description rewrite(s), 0 new PR(s) on '
          'datastax/cassandra', 'FF consent:\n' + out)
    rc, res = e.apply(10, consent(out))
    check(rc == 0 and e.sha(e.up, 'HCD-3-ff') == e.sha(e.fork, 'HCD-3-ff'), 'FF apply:\n' + res)
    check(not [c for c in e.calls()[calls:] if c[:2] in (['pr', 'create'], ['pr', 'edit'])], 'FF writes no text')


def t_force_lease(e):
    sync_new(e, 'HCD-4-rw', number=10)
    e.commit('HCD-4-rw', 'rewritten', 'main')
    e.push_fork('HCD-4-rw', force=True)
    out = e.plan()
    check('PUSH_FORCE_WITH_LEASE' in out and counts(consent(out)).startswith('1 force-push(es)'), 'force:\n' + out)
    rc, res = e.apply(10, consent(out))
    check(rc == 0 and e.sha(e.up, 'HCD-4-rw') == e.sha(e.fork, 'HCD-4-rw'), 'force apply:\n' + res)
    # Lease failure: the upstream branch moves after the plan was recomputed, right before the push.
    e.commit('HCD-4-rw', 'rewritten again', 'main')
    e.push_fork('HCD-4-rw', force=True)
    other = e.commit('elsewhere', 'someone else', 'main')
    e.git('-C', e.dev, 'push', '-q', 'up', 'elsewhere')
    hook = os.path.join(e.co, '.git', 'hooks', 'pre-push')
    with open(hook, 'w') as f:
        f.write('#!/bin/sh\ngit --git-dir "%s" update-ref refs/heads/HCD-4-rw %s\n' % (e.up, other))
    os.chmod(hook, 0o755)
    out = e.plan()
    calls = len(e.calls())
    rc, res = e.apply(10, consent(out))
    check(rc == 4 and 'FAILED: push with lease' in res and 'DONE: nothing' in res, 'lease failure:\n' + res)
    check(e.sha(e.up, 'HCD-4-rw') == other, 'the lease kept the upstream branch')
    check(not [c for c in e.calls()[calls:] if c[:2] in (['pr', 'create'], ['pr', 'edit'])], 'nothing after a fail')


def t_text_rewrite(e):
    sync_new(e, 'HCD-5-texts')
    e.load()
    e.s['fork']['prs'][0]['body'] = 'A new description.'
    e.save()
    out = e.plan()
    check('PR_TEXT_REWRITE' in out and '(description)' in out and 'TITLE=unchanged' in out
          and 'A new description.' in out, 'rewrite:\n' + out)
    check(counts(consent(out)) == '0 force-push(es), 0 base change(s), 1 description rewrite(s), 0 new PR(s) on '
          'datastax/cassandra', 'rewrite consent:\n' + out)
    rc, res = e.apply(10, consent(out))
    prs = e.up_prs('HCD-5-texts')
    check(rc == 0 and prs[0]['body'] == 'A new description.', 'rewrite apply:\n' + res)
    e.load()
    e.s['fork']['prs'][0]['title'] = 'A better title'
    e.save()
    out = e.plan()
    check('(title)' in out and 'TITLE=A better title' in out and 'DESCRIPTION=unchanged' in out,
          'title rewrite:\n' + out)


def t_older_main(e):
    old = e.git('-C', e.dev, 'rev-parse', 'main~2')
    e.feature('HCD-6-old-main', n=1, start=old)
    out = e.plan()
    check('STATE=NEW' in out and '(1 commit(s) on main %s)' % old[:10] in out, 'older main:\n' + out)
    rc, res = e.apply(10, consent(out))
    check(rc == 0 and 'MATCH=yes' in res, 'older main apply:\n' + res)


def t_free_form(e):
    e.feature('review-fixes/some-feature')
    expect_stop(e, 10, 'does not start with CNDB-<number> or HCD-<number>')
    for name in ('feature/HCD-1', 'HCD-x', 'hcd', 'CNDB-', 'HCDX-12-y'):
        expect_stop(e, 10, 'does not start with CNDB-<number> or HCD-<number>', '--branch', name)
    out = e.plan(10, '--branch', 'cndb-123/some-feature')
    check('UPSTREAM_BRANCH=cndb-123/some-feature' in out and 'STATE=NEW' in out, 'ticket name:\n' + out)
    rc, res = e.apply(10, consent(out), '--branch', 'cndb-123/some-feature')
    check(rc == 0 and e.up_prs('cndb-123/some-feature') and e.sha(e.up, 'review-fixes/some-feature') is None,
          'free-form apply:\n' + res)


def t_branch_override(e):
    e.feature('local-name')
    out = e.plan(10, '--branch', 'HCD-7-public')
    check('UPSTREAM_BRANCH=HCD-7-public' in out and 'STATE=NEW' in out, '--branch:\n' + out)
    before = e.refs()
    rc, res = e.apply(10, consent(out))
    check(rc == 1 and res.startswith('STOP: ') and e.refs() == before, 'apply without --branch stops:\n' + res)
    rc, res = e.apply(10, consent(out), '--branch', 'HCD-70-other')
    check(rc == 1 and 'REFUSED' in res and e.refs() == before, 'apply with another --branch is another plan:\n' + res)


def t_branch_override_apply(e):
    e.feature('local-name')
    out = e.plan(10, '--branch', 'HCD-7-public')
    rc, res = e.apply(10, consent(out), '--branch', 'HCD-7-public')
    check(rc == 0 and e.up_prs('HCD-7-public') and e.sha(e.up, 'local-name') is None, '--branch apply:\n' + res)
    check('PLAN=EMPTY' in e.plan(10, '--branch', 'HCD-7-public'), '--branch in sync')


def t_stops(e):
    e.feature('HCD-8-stop')
    e.s['fork']['prs'][0]['state'] = 'CLOSED'
    e.save()
    expect_stop(e, 10, 'is CLOSED, not open')
    e.s['fork']['prs'][0].update(state='OPEN', base='other')
    e.save()
    expect_stop(e, 10, 'has base other, not main')
    e.s['fork']['prs'][0]['base'] = 'main'
    e.save()
    expect_stop(e, 99, 'has no PR #99')
    for name in ('eolivelli-thing', 'x/DSE-to-cc5-y'):
        expect_stop(e, 10, 'names the fork', '--branch', name)
    for name in ('main', 'main-4.0', 'hcd-1.2-release', 'cc-5', 'ds-trunk', 'MAIN'):
        expect_stop(e, 10, 'is protected', '--branch', name)
    expect_stop(e, 10, 'not a plain branch name', '--branch', '-x')
    for key, val, text in (('title', 'Port of eolivelli work', 'the title of eolivelli/cassandra#10, line 1'),
                           ('body', 'Ok.\nGenerated with a tool', 'the description of eolivelli/cassandra#10, line 2'),
                           ('body', 'Fixes #12.', 'bare PR or issue reference'),
                           ('body', 'Notes in dse-to-cc5 branch', 'holds "dse-to-cc5"'),
                           ('body', 'Generated\nwith a tool', 'across a line break')):
        e.load()
        old = e.s['fork']['prs'][0][key]
        e.s['fork']['prs'][0][key] = val
        e.save()
        expect_stop(e, 10, text)
        e.s['fork']['prs'][0][key] = old
        e.save()
    e.s['fork']['prs'][0]['body'] = 'See datastax/cassandra#12.'
    e.save()
    check('STATE=NEW' in e.plan(), 'a qualified datastax reference is fine')
    e.s['fork']['prs'][0]['gh_commits'] = []
    e.save()
    expect_stop(e, 10, 'GitHub lists 0 commit(s)')


def t_stop_commit_message(e):
    e.feature('HCD-9-msg')
    e.commit('HCD-9-msg', 'Fix\n\nCo-authored-by: Someone <s@example.com>')
    e.push_fork('HCD-9-msg')
    expect_stop(e, 10, 'the message of commit')


def t_stop_merge_commit(e):
    e.feature('HCD-10-merged', n=1)
    e.commit('side', 'side work', 'main')
    e.git('-C', e.dev, 'checkout', '-q', 'HCD-10-merged')
    e.git('-C', e.dev, 'merge', '-q', '--no-ff', '-m', 'Merge side', 'side')
    e.push_fork('HCD-10-merged')
    expect_stop(e, 10, 'holds the merge commit')


def t_stop_upstream(e):
    e.feature('HCD-11-exists')
    e.git('-C', e.dev, 'push', '-q', 'up', 'main:HCD-11-exists')
    expect_stop(e, 10, 'has a branch HCD-11-exists at')
    e.s['upstream']['prs'].append({'number': 500, 'head': 'HCD-11-exists', 'base': 'main', 'state': 'CLOSED',
                                   'title': 't', 'body': ''})
    e.save()
    expect_stop(e, 10, 'is closed without merge')
    e.s['upstream']['prs'][0].update(state='MERGED', merge_commit='ab' * 20)
    e.save()
    out = e.plan()
    check('STATE=MERGED' in out and 'merged as ' + 'ab' * 20 in out and 'PLAN=EMPTY' in out, 'merged:\n' + out)
    e.s['upstream']['prs'].append({'number': 501, 'head': 'HCD-11-exists', 'base': 'other', 'state': 'OPEN',
                                   'title': 't', 'body': ''})
    e.save()
    expect_stop(e, 10, 'never changes a base')


def t_stale_consent(e):
    e.feature('HCD-12-stale')
    out = e.plan()
    before = e.refs()
    rc, res = e.apply(10, consent(out).replace('1 new PR', '2 new PR'))
    check(rc == 1 and 'REFUSED' in res and e.refs() == before, 'a wrong consent is refused:\n' + res)
    e.commit('HCD-12-stale', 'one more')
    e.push_fork('HCD-12-stale')
    before = e.refs()
    rc, res = e.apply(10, consent(out))
    check(rc == 1 and 'REFUSED' in res and e.refs() == before and not e.up_prs('HCD-12-stale'), 'a stale consent:\n' + res)


def t_saml(e):
    e.feature('HCD-13-saml')
    e.s['saml'] = True
    e.save()
    out = e.plan(expect_rc=3)
    check('SAML' in out and 'https://github.com/orgs/datastax/sso' in out, 'SAML:\n' + out)


def t_remote_check(e):
    e.feature('HCD-14-remote')
    e.git('-C', e.co, 'remote', 'set-url', '--push', 'origin', e.fork)
    out = e.plan(expect_rc=3)
    check("git remote 'origin' must point to datastax/cassandra" in out, 'push URL checked:\n' + out)


def t_no_merge_text(_e):
    with open(SCRIPT) as f:
        text = f.read()
    for w in FORBIDDEN:
        check(w not in text, 'the script contains "%s"' % w)
    check('gh pr' not in text.replace('"$GH" pr', ''), 'gh is only called through $GH')
    calls = [c.strip() for c in text.split('"$GH" ')[1:]]
    kinds = sorted({' '.join(c.split()[:2]) for c in calls})
    check(kinds == ['pr create', 'pr edit', 'pr list', 'pr view'], 'gh subcommands: %s' % kinds)
    check(text.count('push --porcelain') == 2 and text.count('--force-with-lease=') == 1, 'two pushes, one lease')


SCENARIOS = [t_new, t_new_draft, t_fast_forward, t_force_lease, t_text_rewrite, t_older_main, t_free_form,
             t_branch_override, t_branch_override_apply, t_stops, t_stop_commit_message, t_stop_merge_commit,
             t_stop_upstream, t_stale_consent, t_saml, t_remote_check, t_no_merge_text]


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument('--keep', action='store_true')
    ap.add_argument('names', nargs='*')
    a = ap.parse_args()
    root = tempfile.mkdtemp(prefix='fork-pr-sync-test-')
    crashed = []
    todo = [s for s in SCENARIOS if not a.names or s.__name__ in a.names]
    try:
        for s in todo:
            n = len(FAILS)
            try:
                s(Env(root, s.__name__))
            except Exception:
                crashed.append(s.__name__ + ': ' + traceback.format_exc())
            print('%s %s' % ('ok  ' if len(FAILS) == n else 'FAIL', s.__name__))
    finally:
        if a.keep:
            print('kept ' + root)
        else:
            shutil.rmtree(root, ignore_errors=True)
    if FAILS or crashed:
        print('FAIL: %d failed check(s), %d crashed scenario(s)' % (len(FAILS), len(crashed)))
        for x in FAILS + crashed:
            print('- ' + x)
        sys.exit(1)
    print('PASS: %d check(s) in %d scenario(s)' % (CHECKS[0], len(todo)))


main()
