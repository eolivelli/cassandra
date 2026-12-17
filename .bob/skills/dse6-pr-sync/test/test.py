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

# Mock test suite of the dse6-pr-sync Bob skill (see README.md). It runs pr-sync-status.sh and the plan scripts it
# writes against two local bare repositories and a fake gh and curl (fakegh.py). It never contacts GitHub: the PATH
# of every command holds only the fakes and links to the local tools it needs (no real gh or curl), HOME is a
# temporary directory, and the user's and the system's git configuration are not read.
#
# Usage, from the root of the checkout:
#   python3 -I .bob/skills/dse6-pr-sync/test/test.py [--keep | --work-dir DIR] [scenario ...]
# Exit code 0 when every check passes, 1 otherwise. Python 3.7+ standard library only; needs git 2.28+, jq, bash 4.3+
# and GNU coreutils and findutils.

import argparse
import json
import os
import re
import shlex
import shutil
import subprocess
import sys
import tempfile
import traceback

HERE = os.path.dirname(os.path.abspath(__file__))
SCRIPT = os.path.join(os.path.dirname(HERE), 'pr-sync-status.sh')
FAKE = os.path.join(HERE, 'fakegh.py')
AUTH = 'enrico.olivelli@ibm.com'
# Another author at ibm.com (a reviewer), with the domain in capitals: it passes the author check.
IBM2 = 'reviewer@IBM.com'
OTHER = 'someone@example.com'
EMPTY_TREE = '4b825dc642cb6eb9a060e54bf8d69288fbee4904'
REMOTE_CHECK = 'remote_check eolivelli "$EOLIVELLI_REPO"\nremote_check origin "$ORIGIN_REPO"\n'
# Local tools linked into the PATH of every command: what the script, the plan scripts, git and the fakes run.
TOOLS = ['bash', 'sh', 'git', 'jq', 'awk', 'basename', 'cat', 'chmod', 'cp', 'cut', 'date', 'dirname', 'env', 'expr',
         'find', 'grep', 'head', 'id', 'ls', 'mkdir', 'mktemp', 'mv', 'od', 'paste', 'readlink', 'rm', 'sed', 'sleep',
         'sort', 'tail', 'tee', 'touch', 'tr', 'true', 'false', 'uname', 'uniq', 'wc', 'xargs']
REQUIRED_TOOLS = ['bash', 'sh', 'git', 'jq', 'awk', 'cat', 'cut', 'date', 'dirname', 'find', 'grep', 'head', 'mkdir',
                  'mktemp', 'paste', 'rm', 'sed', 'sort', 'tail', 'tr', 'wc']
WRITE_CALLS = (['gh', 'pr', 'create'], ['gh', 'pr', 'edit'], ['gh', 'pr', 'comment'], ['gh', 'label', 'create'],
               ['gh', 'pr', 'ready'])
# The branch layout of 2026-11-18: the series targets the feature branch; the integration branch has a PR on main.
FEAT = 'HCD-608-dse-to-hcd2-feat'
# The layout of 2026-12-17 (the script's FEAT_RETIRED=yes): the feature branch is retired, the series targets main.
# The scenarios of the feature layout run a copy of the script with the constant emptied (Env(layout='feat'), the
# default); those of the main layout run it as it is (Env(layout='main')).
RETIRED_LINE = 'FEAT_RETIRED=yes\n'
INTEG = 'HCD-608-integration'

FAILS = []
CRASHES = []
# The plan files a scenario changed on purpose (edit_plan): run_plan passes their new hash as the plan id.
EDITED = set()
# Every section of REFERENCE.md that an output of the script or of a plan script named (t_skill_files checks them).
ANCHORS = set()
ANCHOR_RE = re.compile(r'REFERENCE\.md#([A-Za-z0-9_-]+)')
CHECKS = [0]
ROOT = ''
TOOLS_DIR = ''
BASE_ENV = {}


class SetupError(RuntimeError):
    pass


def need(cond, msg):
    if not cond:
        raise SetupError(msg)


def read(path):
    with open(path) as f:
        return f.read()


def write(path, text):
    with open(path, 'w') as f:
        f.write(text)


def build_env(root):
    """The environment of every command, from a whitelist: PATH with the linked tools only, its own HOME, no git
    configuration but the repositories' own, no prompts, C locale."""
    tools = os.path.join(root, 'tools')
    os.makedirs(tools)
    for t in TOOLS:
        p = shutil.which(t)
        if p:
            os.symlink(p, os.path.join(tools, t))
        elif t in REQUIRED_TOOLS:
            raise SetupError('%s is required but not found in PATH' % t)
    gitconfig = os.path.join(root, 'gitconfig')
    write(gitconfig, '')
    home = os.path.join(root, 'home')
    os.makedirs(home)
    env = {'PATH': tools, 'HOME': home, 'GIT_CONFIG_GLOBAL': gitconfig, 'GIT_CONFIG_NOSYSTEM': '1',
           'GIT_TERMINAL_PROMPT': '0', 'LC_ALL': 'C', 'LANG': 'C', 'TMPDIR': os.path.join(root, 'tmp')}
    os.makedirs(env['TMPDIR'])
    return tools, env


def sh(*a, cwd=None, check=True, env=None):
    r = subprocess.run(list(a), cwd=cwd, capture_output=True, text=True, env=env or BASE_ENV, timeout=300)
    if check and r.returncode:
        raise SetupError('%s failed: %s %s' % (' '.join(a), r.stdout, r.stderr))
    return r.stdout.strip()


class Env:
    """One scenario: the two bare repositories, a work repository to make commits, the checkout the skill runs in,
    the fake gh and curl and their state."""

    def __init__(self, name, layout='feat', feat_on_fork=True):
        """layout 'feat': the layout of 2026-11-18 (the feature branch on eolivelli at main, the script's FEAT_RETIRED
        emptied); 'main': the layout of 2026-12-17 (the script as it is; the retired feature branch on eolivelli at
        main only with feat_on_fork, never on datastax)."""
        self.layout = layout
        self.t = os.path.join(ROOT, name)
        os.makedirs(self.t)
        self.eol = os.path.join(self.t, 'eol.git')
        self.ori = os.path.join(self.t, 'origin.git')
        self.w = os.path.join(self.t, 'work')
        self.repo = os.path.join(self.t, 'repo')
        self.home = os.path.join(self.t, 'home')
        self.bin = os.path.join(self.t, 'bin')
        self.calls = os.path.join(self.t, 'calls.log')
        os.makedirs(self.home)
        os.makedirs(self.bin)
        for b in (self.eol, self.ori):
            sh('git', 'init', '-q', '--bare', '-b', 'main', b)
        sh('git', 'init', '-q', '-b', 'main', self.w)
        self.g('remote', 'add', 'eol', self.eol)
        self.g('remote', 'add', 'ori', self.ori)
        self.g('config', 'user.email', AUTH)
        self.g('config', 'user.name', 'Enrico Olivelli')
        self.commit('base.txt', 'base\n', 'base')
        self.g('push', '-q', 'eol', 'main')
        self.g('push', '-q', 'ori', 'main')
        # The layout since the rename of 2026-11-14: main (HCD 2.0, the former main-5.0) and main-4.0 (HCD 1.2, the
        # former main), here a history unrelated to main; no branch main-5.0.
        self.line40 = self.g('commit-tree', EMPTY_TREE, '-m', 'the HCD 1.2 line')
        self.g('push', '-q', 'eol', '%s:refs/heads/main-4.0' % self.line40)
        self.g('push', '-q', 'ori', '%s:refs/heads/main-4.0' % self.line40)
        # The feature branch, created on eolivelli at main (the skill creates it on datastax at the same commit); in the
        # main layout the fork may still have the retired branch.
        if layout == 'feat' or feat_on_fork:
            self.g('push', '-q', 'eol', 'main:refs/heads/' + FEAT)
        sh('git', 'init', '-q', '-b', 'work-checkout', self.repo)
        for k, v in (('eolivelli', self.eol), ('origin', self.ori)):
            sh('git', '-C', self.repo, 'remote', 'add', k, v)
        sh('git', '-C', self.repo, 'config', 'user.email', AUTH)
        sh('git', '-C', self.repo, 'config', 'user.name', 'Enrico Olivelli')
        sh('git', '-C', self.repo, 'commit', '-q', '--allow-empty', '-m', 'the checkout the skill runs in')
        d = os.path.join(self.repo, '.bob/skills/dse6-pr-sync')
        os.makedirs(d)
        s = read(SCRIPT)
        need(s.count(REMOTE_CHECK) == 1, 'the remote checks of pr-sync-status.sh are not where the suite expects')
        need(s.count('\n' + RETIRED_LINE) == 1, 'the FEAT_RETIRED constant is not where the suite expects')
        if layout == 'feat':
            s = s.replace('\n' + RETIRED_LINE, '\nFEAT_RETIRED=""\n')
        # The copy the scenarios run: the remotes are local paths, so the check of their GitHub URLs is left out.
        self.script = os.path.join(d, 'pr-sync-status.sh')
        write(self.script, s.replace(REMOTE_CHECK, ': remote checks left out by the mock tests\n'))
        self.script_unpatched = os.path.join(d, 'pr-sync-status-unpatched.sh')
        write(self.script_unpatched, s)
        for tool in ('gh', 'curl'):
            p = os.path.join(self.bin, tool)
            write(p, '#!/bin/sh\nexec %s -I %s %s "$@"\n' % (shlex.quote(sys.executable), shlex.quote(FAKE), tool))
            os.chmod(p, 0o755)
        self.state = os.path.join(self.t, 'state.json')
        self.st = {'login': 'eolivelli', 'saml': False,
                   'eol': {'prs': [], 'labels': ['dse6-split', 'dse6-ported-to-origin']},
                   'origin': {'prs': [], 'labels': ['dse-to-hcd2']}}
        self.save()
        for tool in ('gh', 'curl'):
            need(shutil.which(tool, path=self.env()['PATH']) == os.path.join(self.bin, tool),
                 '%s does not resolve to the fake one' % tool)

    def save(self):
        write(self.state, json.dumps(self.st, indent=1))

    def load(self):
        self.st = json.loads(read(self.state))
        return self.st

    def eol_pr(self, n):
        return [p for p in self.st['eol']['prs'] if p['number'] == n][0]

    def g(self, *a):
        return sh('git', '-C', self.w, *a)

    def commit(self, f, content, msg, author=AUTH):
        write(os.path.join(self.w, f), content)
        self.g('add', f)
        self.g('commit', '-q', '--author', 'X <%s>' % author, '-m', msg)
        return self.g('rev-parse', 'HEAD')

    def branch(self, name, base, files, author=AUTH, trailer=''):
        self.g('checkout', '-q', '-B', name, base)
        for f in files:
            self.commit(f, f + ' of ' + name + '\n', 'commit %s %s%s' % (name, f, trailer), author)
        self.g('push', '-q', '-f', 'eol', '%s:refs/heads/%s' % (name, name))
        return self.g('rev-parse', 'HEAD')

    def checkout_remote(self, local, remote, branch):
        """The work repository on a fresh copy of <remote>/<branch>."""
        self.g('fetch', '-q', remote)
        self.g('checkout', '-q', '-B', local, '%s/%s' % (remote, branch))

    def eolpr(self, n, head, base, labels=('dse6-split',), body='', draft=True, title=None):
        self.load()
        self.st['eol']['prs'].append({'number': n, 'head': head, 'base': base, 'title': title or 'title of ' + head,
                                      'labels': list(labels), 'draft': draft, 'body': body})
        self.save()

    def oripr(self, n, head, base, state='open', labels=(), title=None, author='eolivelli'):
        self.load()
        sha = sh('git', '-C', self.eol, 'rev-parse', 'refs/heads/' + head)
        self.g('fetch', '-q', 'eol')
        self.g('push', '-q', '-f', 'ori', '%s:refs/heads/%s' % (sha, head))
        sh('git', '-C', self.ori, 'update-ref', 'refs/pull/%d/head' % n, sha)
        self.st['origin']['prs'].append({'number': n, 'head': head, 'base': base, 'state': state,
                                         'title': title or 'title of ' + head, 'labels': list(labels),
                                         'author': author, 'head_sha': sha})
        self.save()

    def env(self, **kw):
        e = dict(BASE_ENV)
        e.update(PATH=self.bin + os.pathsep + TOOLS_DIR, HOME=self.home, MOCK_STATE=self.state, MOCK_EOL=self.eol,
                 MOCK_ORIGIN=self.ori, MOCK_LOG=self.calls)
        e.update(kw)
        return e

    def snapshot(self):
        refs = sh('git', '-C', self.eol, 'for-each-ref') + '\n' + sh('git', '-C', self.ori, 'for-each-ref')
        n = len(read(self.calls).splitlines()) if os.path.exists(self.calls) else 0
        return refs, n, read(self.state)

    def run(self, *args, script=None, compact=False):
        """Runs the status script; checks that it wrote nothing (no write call of gh, no ref moved, no state change).
        With --verbose (the full output, which the scenarios read), unless compact (the default output)."""
        refs, n, state = self.snapshot()
        extra = [] if compact or '--verbose' in args else ['--verbose']
        r = subprocess.run(['bash', script or self.script] + list(args) + extra, cwd=self.repo, capture_output=True,
                           text=True, env=self.env(), timeout=300)
        refs2, _, state2 = self.snapshot()
        ANCHORS.update(ANCHOR_RE.findall(r.stdout + r.stderr))
        if re.search(r'^CONSENT=yes, run sync plan ', r.stdout, re.M):
            check_consent(self, r.stdout)
        elif re.search(r'^CONSENT=yes, merge ', r.stdout, re.M):
            check_merge_consent(self, r.stdout)
        new = [json.loads(x) for x in (read(self.calls).splitlines()[n:] if os.path.exists(self.calls) else [])]
        writes = [c for c in new if any(c[:len(w)] == w for w in WRITE_CALLS)
                  or (c[:2] == ['gh', 'api'] and '--method' in c) or 'mutation' in ' '.join(c)]
        # The fake curl counts its calls in the state: that is the only change allowed.
        st1, st2 = json.loads(state), json.loads(state2)
        st1.pop('curl_calls', None)
        st2.pop('curl_calls', None)
        check('read-only: %s' % (' '.join(args) or 'status'), not writes and refs == refs2 and st1 == st2,
              'writes: %s; refs changed: %s' % (writes, refs != refs2))
        return r.returncode, r.stdout, r.stderr

    def plan_path(self, out):
        m = re.search(r'^RUN=bash (\S+) [0-9a-f]{8}$', out, re.M)
        need(m is not None, 'no RUN line in:\n' + out)
        return m.group(1)

    def plan_id(self, out):
        m = re.search(r'^RUN=bash \S+ ([0-9a-f]{8})$', out, re.M)
        need(m is not None, 'no RUN line in:\n' + out)
        return m.group(1)

    def run_plan(self, out, verbose=True, plan_id=None, **kw):
        """Runs the plan script of the RUN line with its plan id (with the new hash of a plan that edit_plan changed),
        with --verbose unless verbose is False."""
        path = self.plan_path(out)
        if plan_id is None:
            plan_id = self.plan_id(out)
            if path in EDITED:
                plan_id = sh('git', 'hash-object', '--no-filters', '--', path)[:8]
        r = subprocess.run(['bash', path, plan_id] + (['--verbose'] if verbose else []), cwd=self.repo,
                           capture_output=True, text=True, env=self.env(**kw), timeout=300)
        ANCHORS.update(ANCHOR_RE.findall(r.stdout + r.stderr))
        return r.returncode, r.stdout + r.stderr

    def ref(self, repo, b):
        return sh('git', '-C', repo, 'rev-parse', '--verify', '-q', 'refs/heads/' + b, check=False) or None

    def opr(self, head):
        self.load()
        for x in self.st['origin']['prs']:
            if x['head'] == head and x['state'] == 'open':
                return x
        return None

    def squash_merge(self, n, delete_branch=False, into=FEAT):
        """Squash-merges origin PR n into the origin branch <into> (the feature branch, as the teammates do)."""
        self.load()
        x = [p for p in self.st['origin']['prs'] if p['number'] == n][0]
        sha = self.ref(self.ori, x['head'])
        self.checkout_remote('tmpmerge', 'ori', into)
        self.g('merge', '-q', '--squash', sha)
        # committed by GitHub, as a squash merge on GitHub is
        sh('git', '-C', self.w, 'commit', '-q', '-m', 'squash of #%d' % n,
           env=dict(BASE_ENV, GIT_COMMITTER_NAME='GitHub', GIT_COMMITTER_EMAIL='noreply@github.com'))
        mc = self.g('rev-parse', 'HEAD')
        self.g('push', '-q', 'ori', 'tmpmerge:refs/heads/' + into)
        sh('git', '-C', self.ori, 'update-ref', 'refs/pull/%d/head' % n, sha)
        self.load()
        x = [p for p in self.st['origin']['prs'] if p['number'] == n][0]
        x.update(state='merged', merged_at='2026-10-29T10:00:00Z', head_sha=sha, merge_commit=mc)
        self.save()
        if delete_branch:
            self.g('push', '-q', 'ori', ':refs/heads/' + x['head'])
        return mc


def check(name, cond, detail=''):
    CHECKS[0] += 1
    print(('  PASS ' if cond else '  FAIL ') + name)
    if not cond:
        FAILS.append(name)
        if detail:
            print('    ' + detail.replace('\n', '\n    '))


def nexts(out):
    return dict(re.findall(r'^#(\d+) .*\n(?:    .*\n)*?    NEXT    (\S+?):', out, re.M))


def plan_writes(path):
    """The writes of a sync plan file, counted from its commands (after its header), by kind, as the short consent
    counts them."""
    lines = read(path).split('\n')
    start = next(i for i, x in enumerate(lines) if x.startswith('STEP='))
    c = dict.fromkeys(('of', 'obase', 'otext', 'onew', 'fill', 'opush', 'olabel', 'ef', 'ebase', 'epush', 'enew',
                       'elabel', 'create'), 0)
    for x in lines[start:]:
        x = x.strip()
        if x.startswith('opush '):
            n = x.count('--force-with-lease=')
            c['of'] += n
            c['opush'] += 0 if n else 1
        elif x.startswith('git -C "$REPO" push ') and ' eolivelli ' in x:
            n = x.count('--force-with-lease=')
            c['ef'] += n
            c['epush'] += 0 if n else 1
        elif 'ogh pr create ' in x:
            c['onew'] += 1
            if '--head ' + FEAT + ' ' not in x:
                c['opush'] -= 1  # the push of a PORT goes with its new PR
        elif x.startswith('ogh pr edit '):
            if ' --base ' in x:
                c['obase'] += 1
            elif ' --add-label ' in x:
                c['olabel'] += 1
            elif x.startswith('ogh pr edit "$M" '):
                c['fill'] += 1
            elif ' --title ' in x:
                c['otext'] += 1
            else:
                raise SetupError('unknown origin edit in the plan: ' + x)
        elif x.startswith('gh pr edit ') and '--repo eolivelli/cassandra' in x:
            if ' --base ' in x:
                c['ebase'] += 1
            elif ' --add-label ' in x:
                c['elabel'] += 1
        elif 'gh pr create --repo eolivelli/cassandra' in x:
            c['enew'] += 1
        elif x.startswith('gh label create '):
            c['create'] += 1
    return c


def check_consent(e, out):
    """The short consent of a sync plan says exactly the writes of its plan file, and its not touched PRs those of the
    long text; its plan id is the RUN line's and the hash of the plan file."""
    m = re.search(r'^CONSENT=yes, run sync plan ([0-9a-f]{8}): (.*)$', out, re.M)
    path = e.plan_path(out)
    c = plan_writes(path)
    want = '%d force-push(es), %d base change(s), %d description rewrite(s), %d new PR(s)' % (
        c['of'], c['obase'], c['otext'], c['onew'])
    want += ', %d description fill(s)' % c['fill'] if c['fill'] else ''
    want += ', %d push(es) without force' % c['opush'] if c['opush'] else ''
    want += ', %d label(s)' % c['olabel'] if c['olabel'] else ''
    want += ' on datastax/cassandra'
    parts = [t % c[k] for t, k in (('%d force-push(es)', 'ef'), ('%d base change(s)', 'ebase'),
                                    ('%d push(es) without force', 'epush'), ('%d new PR(s)', 'enew'),
                                    ('%d label(s) and link comment(s)', 'elabel')) if c[k]]
    if c['create']:
        parts.append('the label dse6-ported-to-origin created')
    if parts:
        want += '; ' + ', '.join(parts) + ' on eolivelli/cassandra'
    detail = out if 'CONSENT_DETAIL=' in out else compact_file(out, 'plan.txt')
    d = re.search(r'^CONSENT_DETAIL=.*; not touched: (.*)\. Proceed\? \(yes / no\)$', detail, re.M)
    untouched = d.group(1).split(', ') if d else []
    if untouched:
        want += '; %d not touched (STOP, OWNER or SKIP)' % len(untouched)
        above = len([x for x in untouched if 'above the rebased' in x])
        want += ', %d of them left on old commits above a rebased stack' % above if above else ''
    check('the short consent says the writes of its plan file', m is not None and m.group(2) == want
          and m.group(1) == sh('git', 'hash-object', '--no-filters', '--', path)[:8] == e.plan_id(out),
          'consent: %s\nwanted:  %s' % (m and m.group(2), want))


def check_merge_consent(e, out):
    """The short consent of a merge plan: the PR, its head, the plan id, the reasons for caution of the long text."""
    m = re.search(r'^CONSENT=(.*)$', out, re.M).group(1)
    n = re.search(r'^MERGE_PR=#(\d+) ', out, re.M).group(1)
    sha = re.search(r'^HEAD_SHA=([0-9a-f]{40})$', out, re.M).group(1)
    detail = out if 'CONSENT_DETAIL=' in out else compact_file(out, 'plan.txt')
    d = re.search(r'^CONSENT_DETAIL=Merge plan \S+( DESPITE [^:]*)?: ', detail, re.M)
    want = 'yes, merge #%s at %s into %s as plan %s%s' % (n, sha[:10], FEAT, e.plan_id(out), (d and d.group(1)) or '')
    if re.search(r'^DRAFT=yes', out, re.M):
        want += '; marking it ready for review first'
    want += '; then fast-forward eolivelli %s to the squash' % FEAT
    check('the short merge consent', d is not None and m == want, 'consent: %s\nwanted:  %s' % (m, want))


def compact_file(out, name):
    """A file of the run directory that a compact output names (RUN_DIR=, or the path in PLAN=READY or MERGE=READY)."""
    m = re.search(r'^RUN_DIR=(\S+)', out, re.M) or re.search(r'in (\S+)/plan\.txt\)$', out, re.M)
    need(m is not None, 'no run directory in:\n' + out)
    return read(os.path.join(m.group(1), name))


def consent(out):
    """The long text of the consent (CONSENT_DETAIL, printed with --verbose), which names every write."""
    m = re.search(r'^CONSENT_DETAIL=(.*)$', out, re.M)
    return m.group(1) if m else ''


def series(e, with_p05=False):
    """P00 (ported by hand as #2733, without the origin label), P01 -> P02 -> {P04, P06}, and P05 on P02."""
    e.branch('dse6/p00-dtest-instance-stop', 'main', ['f00'])
    e.branch('dse6/p01-fixtures', 'main', ['f01a', 'f01b'])
    e.branch('dse6/p02-flag', 'dse6/p01-fixtures', ['f02'])
    e.branch('dse6/p04-nodes-import', 'dse6/p02-flag', ['f04'])
    e.branch('dse6/p06-auth-index', 'dse6/p02-flag', ['f06'])
    e.eolpr(75, 'dse6/p00-dtest-instance-stop', FEAT, ('dse6-split', 'dse6-ported-to-origin'))
    e.eolpr(77, 'dse6/p01-fixtures', FEAT, body='Part of the series; see #75 and #78.')
    e.eolpr(78, 'dse6/p02-flag', 'dse6/p01-fixtures')
    e.eolpr(80, 'dse6/p04-nodes-import', 'dse6/p02-flag')
    e.eolpr(82, 'dse6/p06-auth-index', 'dse6/p02-flag', draft=False)
    if with_p05:
        e.branch('dse6/p05-startup-checks', 'dse6/p02-flag', ['f05'])
        e.eolpr(81, 'dse6/p05-startup-checks', 'dse6/p02-flag')
    e.oripr(2733, 'dse6/p00-dtest-instance-stop', FEAT, title='title of dse6/p00-dtest-instance-stop')


def mirrored(e, branches):
    return all(e.ref(e.eol, b) == e.ref(e.ori, b) and e.ref(e.eol, b) for b in branches)


def full_port(e):
    rc, out, err = e.run('--plan')
    need(rc == 0, 'the plan failed:\n' + out + err)
    rc, log = e.run_plan(out)
    need(rc == 0, 'the plan script failed:\n' + log)
    return out, log


def edit_plan(path, old, new, regex=False):
    s = read(path)
    if regex:
        s2, n = re.subn(old, new, s, flags=re.M)
    else:
        n = s.count(old)
        s2 = s.replace(old, new)
    need(n == 1, 'the plan edit matched %d times: %s' % (n, old))
    write(path, s2)
    EDITED.add(path)


# ── scenarios ────────────────────────────────────────────────────────────────

def t_full_port():
    print('full port of a stack of three levels plus a sibling, in one plan')
    e = Env('full_port')
    series(e)
    rc, out, err = e.run()
    n = nexts(out)
    check('status: #75 ORIGIN_LABEL, others PORT+LABEL',
          n == {'75': 'ORIGIN_LABEL', '77': 'PORT+LABEL', '78': 'PORT+LABEL', '80': 'PORT+LABEL', '82': 'PORT+LABEL'},
          out + err)
    order = re.findall(r'^#(\d+) ', out, re.M)
    check('status in topological order', order == ['75', '77', '78', '80', '82'], str(order))
    rc, out, err = e.run('--plan')
    check('plan READY', rc == 0 and 'PLAN=READY' in out, out + err)
    c = consent(out)
    check('consent counts', 'port 4' in c and 'add label dse-to-hcd2 to 1' in c and 'label 4 eolivelli' in c
          and 'no force-push' in c and 'create the label' not in c, c)
    rc, log = e.run_plan(out)
    check('plan ran to PLAN_DONE', rc == 0 and 'PLAN_DONE' in log, log)
    br = ['dse6/p01-fixtures', 'dse6/p02-flag', 'dse6/p04-nodes-import', 'dse6/p06-auth-index']
    check('origin branches equal eolivelli', mirrored(e, br))
    bases = {b: (e.opr(b) or {}).get('base') for b in br}
    check('origin bases mirror the stack', bases == {
        'dse6/p01-fixtures': FEAT, 'dse6/p02-flag': 'dse6/p01-fixtures',
        'dse6/p04-nodes-import': 'dse6/p02-flag', 'dse6/p06-auth-index': 'dse6/p02-flag'}, str(bases))
    check('drafts give drafts, the ready #82 a ready PR',
          [e.opr(b)['draft'] for b in br] == [True, True, True, False], str([e.opr(b)['draft'] for b in br]))
    check('origin PRs have the label dse-to-hcd2', all(e.opr(b)['labels'] == ['dse-to-hcd2'] for b in br))
    check('#2733 got the label dse-to-hcd2', 'dse-to-hcd2' in e.opr('dse6/p00-dtest-instance-stop')['labels'])
    body = e.opr('dse6/p01-fixtures')['body']
    check('body references translated: #75 to its origin PR, #78 (ported by the same plan) filled in at the end',
          body.strip() == 'Part of the series; see #2733 and #%d.' % e.opr('dse6/p02-flag')['number']
          and 'then write the numbers of the origin PRs this plan opens into the description(s) of the 1 origin PR(s)'
          ' it opens for #77' in c,
          body + '\n' + c)
    st = e.load()
    eolp = {p['number']: p for p in st['eol']['prs']}
    check('eolivelli PRs labelled and commented once',
          all('dse6-ported-to-origin' in eolp[k]['labels'] and len(eolp[k].get('comments', [])) == 1
              for k in (77, 78, 80, 82)), json.dumps(eolp, indent=0)[:2000])
    url = 'https://github.com/datastax/cassandra/pull/%d' % e.opr('dse6/p02-flag')['number']
    check('the comment has the origin URL', eolp[78]['comments'][0] == 'Ported to datastax/cassandra: ' + url,
          str(eolp[78].get('comments')))
    rc, out, err = e.run()
    check('rerun: all DONE', set(nexts(out).values()) == {'DONE'}, out + err)
    rc, out, err = e.run('--plan')
    check('rerun: PLAN=EMPTY', rc == 0 and 'PLAN=EMPTY' in out, out)
    rc, out, err = e.run('--json')
    j = json.loads(out)
    check('--json: the feature branch first, then the PRs in topological order with their fields',
          j[0]['kind'] == 'feature' and j[0]['next'] == 'DONE' and j[0]['branch'] == FEAT
          and [x['number'] for x in j[1:]] == [75, 77, 78, 80, 82]
          and all(x['kind'] == 'pr' and x['next'] == 'DONE' and x['origin_pr']['labelled'] for x in j[1:]), out[:1500])


def t_check_single():
    print('--check of single PRs')
    e = Env('check_single')
    series(e)
    rc, out, err = e.run('--check', '80')
    check('--check 80 WAITs for #78',
          rc == 0 and re.search(r'^NEXT=WAIT: its lower PR #78', out, re.M) and 'RUN=' not in out, out + err)
    rc, out, err = e.run('--check', '77')
    check('--check 77 PORT+LABEL with a plan of one PR', rc == 0 and 'NEXT=PORT+LABEL' in out and 'RUN=' in out
          and 'AUTHOR_CHECK=OK (2 commit(s)' in out, out + err)
    rc, log = e.run_plan(out)
    check('the plan of --check 77 ran', rc == 0 and e.opr('dse6/p01-fixtures') is not None, log)
    rc, out, err = e.run('--check', '78')
    check('--check 78 now PORT+LABEL on base dse6/p01-fixtures',
          'NEXT=PORT+LABEL' in out and 'ORIGIN_BASE=dse6/p01-fixtures' in out, out + err)
    rc, out, err = e.run('--check', '75')
    check('--check 75 ORIGIN_LABEL', 'NEXT=ORIGIN_LABEL' in out and 'ORIGIN_LABEL=no' in out, out + err)


def t_restack():
    print('RESTACK after the rewrite of a middle branch and of its uppers; then UPDATE')
    e = Env('restack')
    series(e)
    full_port(e)
    old02 = e.ref(e.eol, 'dse6/p02-flag')
    e.checkout_remote('x', 'eol', 'dse6/p02-flag')
    e.g('commit', '-q', '--amend', '-m', 'commit p02 reworded')
    new02 = e.g('rev-parse', 'HEAD')
    e.g('push', '-q', '-f', 'eol', 'x:refs/heads/dse6/p02-flag')
    for b in ('dse6/p04-nodes-import', 'dse6/p06-auth-index'):
        e.g('checkout', '-q', '-B', 'y', 'eol/' + b)
        e.g('rebase', '-q', '--onto', new02, old02)
        e.g('push', '-q', '-f', 'eol', 'y:refs/heads/' + b)
    rc, out, err = e.run()
    check('status: 78/80/82 RESTACK',
          nexts(out) == {'75': 'DONE', '77': 'DONE', '78': 'RESTACK', '80': 'RESTACK', '82': 'RESTACK'}, out + err)
    rc, out, err = e.run('--plan')
    c = consent(out)
    check('the consent lists the 3 force-pushes', '3 force-push(es) with lease: origin dse6/p02-flag, '
          'origin dse6/p04-nodes-import, origin dse6/p06-auth-index' in c, c)
    rc, log = e.run_plan(out)
    check('plan ran', rc == 0 and 'PLAN_DONE' in log, log)
    check('origin mirrors eolivelli', mirrored(e, ['dse6/p02-flag', 'dse6/p04-nodes-import', 'dse6/p06-auth-index']))
    rc, out, err = e.run()
    check('rerun: all DONE', set(nexts(out).values()) == {'DONE'}, out)
    e.checkout_remote('z', 'eol', 'dse6/p06-auth-index')
    e.commit('f06b', 'more\n', 'review fix p06')
    e.g('push', '-q', 'eol', 'z:refs/heads/dse6/p06-auth-index')
    rc, out, err = e.run('--plan')
    check('UPDATE for a fast-forward, no force', nexts(out).get('82') == 'UPDATE' and 'no force-push' in out, out + err)
    rc, log = e.run_plan(out)
    check('UPDATE ran', rc == 0 and mirrored(e, ['dse6/p06-auth-index']), log)


def t_base_change():
    print('base change: P05 moves from P02 to P04')
    e = Env('base_change')
    series(e, with_p05=True)
    full_port(e)
    check('P05 ported on P02', e.opr('dse6/p05-startup-checks')['base'] == 'dse6/p02-flag')
    e.checkout_remote('y', 'eol', 'dse6/p05-startup-checks')
    e.g('rebase', '-q', '--onto', 'eol/dse6/p04-nodes-import', 'eol/dse6/p02-flag')
    e.g('push', '-q', '-f', 'eol', 'y:refs/heads/dse6/p05-startup-checks')
    e.load()
    e.eol_pr(81)['base'] = 'dse6/p04-nodes-import'
    e.save()
    rc, out, err = e.run()
    check('status: 81 RESTACK+BASE', nexts(out).get('81') == 'RESTACK+BASE', out + err)
    rc, out, err = e.run('--check', '81')
    check('--check 81 offers the plan', 'NEXT=RESTACK+BASE' in out and 'RUN=' in out, out + err)
    rc, log = e.run_plan(out)
    check('plan ran', rc == 0 and 'PLAN_DONE' in log, log)
    check('origin P05 mirrors eolivelli and has base P04', mirrored(e, ['dse6/p05-startup-checks'])
          and e.opr('dse6/p05-startup-checks')['base'] == 'dse6/p04-nodes-import')
    rc, out, err = e.run()
    check('rerun: all DONE', set(nexts(out).values()) == {'DONE'}, out)


def t_retarget():
    print('RETARGET of the stack above a bottom PR squash-merged on origin')
    e = Env('retarget')
    series(e)
    full_port(e)
    e.branch('dse6/p07-view-sstables', 'dse6/p02-flag', ['f07'])
    e.eolpr(83, 'dse6/p07-view-sstables', 'dse6/p02-flag')
    mc = e.squash_merge(e.opr('dse6/p01-fixtures')['number'])
    eol_feat_before = e.ref(e.eol, FEAT)
    rc, out, err = e.run()
    check('status: 77 DONE, 78/80/82 RETARGET, 83 RETARGET+PORT+LABEL', nexts(out) == {
        '75': 'DONE', '77': 'DONE', '78': 'RETARGET', '80': 'RETARGET', '82': 'RETARGET',
        '83': 'RETARGET+PORT+LABEL'}, out + err)
    rc, out, err = e.run('--check', '80')
    check('--check 80 WAITs for the first PR #78', 'NEXT=WAIT: it moves with the RETARGET of #78' in out, out + err)
    rc, out, err = e.run('--plan')
    c = consent(out)
    check('consent: retarget 1 stack, force-pushes on both repositories, fast-forward of the feature branch',
          'retarget 1 stack(s) onto %s (4 PR(s)' % FEAT in c and 'eolivelli dse6/p02-flag' in c
          and 'origin dse6/p06-auth-index' in c and "fast-forward eolivelli %s to origin's" % FEAT in c
          and 'fast-forward eolivelli main' not in c, c)
    rc, log = e.run_plan(out)
    check('plan ran', rc == 0 and 'PLAN_DONE' in log, log)
    br = ['dse6/p02-flag', 'dse6/p04-nodes-import', 'dse6/p06-auth-index', 'dse6/p07-view-sstables']
    check('origin and eolivelli equal for the whole stack', mirrored(e, br))
    check('eolivelli feature branch fast-forwarded to origin\'s', e.ref(e.eol, FEAT) == e.ref(e.ori, FEAT)
          and e.ref(e.eol, FEAT) != eol_feat_before and e.ref(e.eol, 'main') == e.ref(e.ori, 'main'))
    p02 = e.ref(e.ori, 'dse6/p02-flag')
    check('P02 sits on the squash commit with only its own commit',
          sh('git', '-C', e.ori, 'rev-parse', p02 + '~1') == mc
          and sh('git', '-C', e.ori, 'log', '--format=%s', p02 + '~1..' + p02) == 'commit dse6/p02-flag f02')
    check('P04 has its own commit on the rebased P02',
          sh('git', '-C', e.ori, 'rev-parse', e.ref(e.ori, 'dse6/p04-nodes-import') + '~1') == p02)
    st = e.load()
    check('P02 has base the feature branch on both repositories',
          e.opr('dse6/p02-flag')['base'] == FEAT and e.eol_pr(78)['base'] == FEAT)
    p07 = e.opr('dse6/p07-view-sstables')
    check('P07 ported with base P02 and the label', p07['base'] == 'dse6/p02-flag' and p07['labels'] == ['dse-to-hcd2'],
          str(p07) + str(st['eol']['prs'][-1]))
    rc, out, err = e.run()
    check('rerun: all DONE', set(nexts(out).values()) == {'DONE'}, out + err)


def t_retarget_conflict():
    print('RETARGET with a rebase conflict: nothing written')
    e = Env('retarget_conflict')
    series(e)
    full_port(e)
    e.squash_merge(e.opr('dse6/p01-fixtures')['number'])
    e.checkout_remote('c', 'ori', FEAT)
    e.commit('f04', 'conflicting\n', 'someone else touches f04')
    e.g('push', '-q', 'ori', 'c:refs/heads/' + FEAT)
    branches = ('main', FEAT, 'dse6/p02-flag', 'dse6/p04-nodes-import', 'dse6/p06-auth-index')
    before = {(r, b): e.ref(r, b) for r in (e.eol, e.ori) for b in branches}
    st_before = json.dumps(e.load())
    rc, out, err = e.run('--plan')
    check('plan READY with RETARGET', 'PLAN=READY' in out and nexts(out).get('78') == 'RETARGET', out + err)
    rc, log = e.run_plan(out)
    check('plan stopped on REBASE_CONFLICT', rc == 1 and 'REBASE_CONFLICT' in log and 'PLAN_STOPPED' in log, log)
    after = {(r, b): e.ref(r, b) for r in (e.eol, e.ori) for b in branches}
    check('no ref moved on either repository', before == after)
    check('no PR changed', st_before == json.dumps(e.load()))
    wts = sh('git', '-C', e.repo, 'worktree', 'list')
    check('temporary worktree removed', 'rebase-' not in wts, wts)


def t_lease():
    print('leases: a branch moved between the plan and its run')
    e = Env('lease')
    series(e)
    full_port(e)
    e.checkout_remote('x', 'eol', 'dse6/p02-flag')
    e.g('commit', '-q', '--amend', '-m', 'p02 v2')
    e.g('push', '-q', '-f', 'eol', 'x:refs/heads/dse6/p02-flag')
    rc, out, err = e.run('--plan')
    n = nexts(out)
    check('plan: 78 RESTACK, 80/82 OWNER (not restacked on eolivelli)',
          n.get('78') == 'RESTACK' and n.get('80') == 'OWNER' and n.get('82') == 'OWNER', out + err)
    check('the consent names the PRs not touched', 'not touched: #80 OWNER, #82 OWNER' in out, out)
    e.checkout_remote('m', 'ori', 'dse6/p02-flag')
    e.commit('zz', 'z\n', 'moved on origin')
    e.g('push', '-q', 'ori', 'm:refs/heads/dse6/p02-flag')
    moved = e.ref(e.ori, 'dse6/p02-flag')
    rc, log = e.run_plan(out)
    check('plan stopped with LEASE in the preflight',
          rc == 1 and 'STEP_FAIL 0. preflight: LEASE: origin dse6/p02-flag' in log, log)
    check('origin P02 untouched', e.ref(e.ori, 'dse6/p02-flag') == moved)
    # The lease of the force-push itself: the preflight check of that branch is taken out of the plan.
    rc, out, err = e.run('--plan')
    check('a new plan sees the origin branch as RESTACK', nexts(out).get('78') == 'RESTACK', out + err)
    plan = e.plan_path(out)
    edit_plan(plan, 'expect_ref origin dse6/p02-flag ', ': expect_ref origin dse6/p02-flag ')
    e.checkout_remote('m', 'ori', 'dse6/p02-flag')
    e.commit('zz2', 'z\n', 'moved again')
    e.g('push', '-q', 'ori', 'm:refs/heads/dse6/p02-flag')
    moved = e.ref(e.ori, 'dse6/p02-flag')
    rc, log = e.run_plan(out)
    check('the force-with-lease is refused, the RESTACK step fails',
          rc == 1 and re.search(r'STEP_FAIL \d+\. #78 RESTACK', log) and '(stale info)' in log, log)
    check('origin P02 untouched by the force-push', e.ref(e.ori, 'dse6/p02-flag') == moved)


def t_bad_author():
    print('a bad author in a middle PR: the PRs above it are skipped, the others proceed')
    e = Env('bad_author')
    e.branch('dse6/p00-dtest-instance-stop', 'main', ['f00'])
    e.branch('dse6/p01-fixtures', 'main', ['f01a'])
    e.branch('dse6/p02-flag', 'dse6/p01-fixtures', ['f02'], author=OTHER)
    e.branch('dse6/p04-nodes-import', 'dse6/p02-flag', ['f04'])
    e.branch('dse6/p06-auth-index', 'dse6/p02-flag', ['f06'])
    e.eolpr(75, 'dse6/p00-dtest-instance-stop', FEAT)
    e.eolpr(77, 'dse6/p01-fixtures', FEAT)
    e.eolpr(78, 'dse6/p02-flag', 'dse6/p01-fixtures')
    e.eolpr(80, 'dse6/p04-nodes-import', 'dse6/p02-flag')
    e.eolpr(82, 'dse6/p06-auth-index', 'dse6/p02-flag')
    rc, out, err = e.run('--plan')
    check('78 STOP, 80/82 SKIP, 75/77 PORT', nexts(out) == {
        '75': 'PORT+LABEL', '77': 'PORT+LABEL', '78': 'STOP', '80': 'SKIP', '82': 'SKIP'}, out + err)
    check('consent: port 2, the PRs not touched listed',
          'port 2' in out and 'not touched: #78 STOP, #80 SKIP, #82 SKIP' in out, out)
    rc, log = e.run_plan(out)
    check('plan ran', rc == 0, log)
    check('only P00 and P01 on origin', e.ref(e.ori, 'dse6/p01-fixtures')
          and e.ref(e.ori, 'dse6/p00-dtest-instance-stop') and not e.ref(e.ori, 'dse6/p02-flag'))
    rc, out, err = e.run('--check', '78')
    check('--check 78 exits 1 with BAD AUTHORS', rc == 1 and 'AUTHOR_CHECK=BAD' in out and OTHER in out, out + err)


def t_author_variants():
    print('author check: a co-author, and git and GitHub listing different commits')
    e = Env('author_variants')
    e.branch('dse6/p01-fixtures', 'main', ['f01'], trailer='\n\nCo-authored-by: Someone <%s>' % OTHER)
    e.branch('dse6/p02-flag', 'main', ['f02a', 'f02b'])
    e.eolpr(77, 'dse6/p01-fixtures', FEAT)
    e.eolpr(78, 'dse6/p02-flag', FEAT)
    e.load()
    e.eol_pr(78)['gh_drop_commit'] = True
    e.save()
    rc, out, err = e.run()
    check('77 STOP for the co-author, 78 STOP for the mismatch', nexts(out) == {'77': 'STOP', '78': 'STOP'}
          and 'co-author Someone <%s>' % OTHER in out and 'MISMATCH' in out, out + err)


def t_author_pages():
    print('author check: the commits of a PR read in more than one page')
    e = Env('author_pages')
    e.branch('dse6/p01-fixtures', 'main', ['f01a', 'f01b', 'f01c', 'f01d', 'f01e'])
    e.eolpr(77, 'dse6/p01-fixtures', FEAT)
    e.load()
    e.st['commits_page'] = 2
    e.save()
    rc, out, err = e.run('--check', '77')
    paged = [c for c in map(json.loads, read(e.calls).splitlines()) if c[:3] == ['gh', 'api', 'graphql']]
    check('--check 77: OK with its five commits, read in three pages', rc == 0
          and 'AUTHOR_CHECK=OK (5 commit(s), every author email at ibm.com, no co-authors)' in out
          and 'MISMATCH' not in out and paged and all('--paginate' in c for c in paged), out + err)
    e.load()
    e.st['commits_fail_page'] = 2
    e.save()
    rc, out, err = e.run('--check', '77')
    check('a page that fails: exit code 3, the commits of the first page not used', rc == 3
          and 'ERROR: cannot read the commits of eolivelli/cassandra#77' in err and 'AUTHOR_CHECK' not in out,
          out + err)
    e.load()
    del e.st['commits_fail_page']
    e.eol_pr(77)['gh_total'] = 7
    e.save()
    rc, out, err = e.run()
    check('GitHub lists fewer commits than it counts: STOP', nexts(out) == {'77': 'STOP'}
          and 'GitHub lists 5 of the 7 commits of #77' in out, out + err)


def t_ibm_authors():
    print('author check: commits by two authors at ibm.com in a middle PR: OK, the PRs above it are ported too')
    e = Env('ibm_authors')
    e.branch('dse6/p01-fixtures', 'main', ['f01a'])
    e.branch('dse6/p02-flag', 'dse6/p01-fixtures', ['f02'])
    e.commit('f02b', 'x\n', 'a reviewer commit', author=IBM2)
    e.commit('f02c', 'y\n', 'another reviewer commit', author=IBM2)
    e.g('push', '-q', '-f', 'eol', 'dse6/p02-flag:refs/heads/dse6/p02-flag')
    e.branch('dse6/p04-nodes-import', 'dse6/p02-flag', ['f04'], author=IBM2)
    e.branch('dse6/p06-auth-index', 'dse6/p02-flag', ['f06'])
    e.eolpr(77, 'dse6/p01-fixtures', FEAT)
    e.eolpr(78, 'dse6/p02-flag', 'dse6/p01-fixtures')
    e.eolpr(80, 'dse6/p04-nodes-import', 'dse6/p02-flag')
    e.eolpr(82, 'dse6/p06-auth-index', 'dse6/p02-flag')
    rc, out, err = e.run('--check', '78')
    check('--check 78: OK with its three commits by two authors at ibm.com', rc == 0
          and 'AUTHOR_CHECK=OK (3 commit(s), every author email at ibm.com, no co-authors)' in out
          and '  %s  ' % IBM2 in out and '  %s  ' % AUTH in out and 'BAD AUTHORS' not in out, out + err)
    rc, out, err = e.run('--plan')
    check('all PORT+LABEL, nothing skipped', nexts(out) == {
        '77': 'PORT+LABEL', '78': 'PORT+LABEL', '80': 'PORT+LABEL', '82': 'PORT+LABEL'}, out + err)
    check('table: author OK for 78 and 80',
          re.search(r'^#78 .*\n    branch  .*\n    author  OK \(3 commit\(s\)\)', out, re.M) is not None
          and re.search(r'^#80 .*\n    branch  .*\n    author  OK \(1 commit\(s\)\)', out, re.M) is not None, out)
    rc, log = e.run_plan(out)
    check('plan ran, every branch on origin with its authors', rc == 0 and mirrored(
        e, ['dse6/p01-fixtures', 'dse6/p02-flag', 'dse6/p04-nodes-import', 'dse6/p06-auth-index']), log)
    who = sh('git', '-C', e.ori, 'log', '--reverse', '--format=%ae', 'dse6/p01-fixtures..dse6/p02-flag')
    check('origin P02 keeps its authors', who.split('\n') == [AUTH, IBM2, IBM2], who)


def t_author_lookalikes():
    print('author check: addresses not at ibm.com, look-alike domains, an empty email, co-authors at ibm.com: STOP')
    e = Env('author_lookalikes')
    bad = [('dse6/p01-fixtures', 77, OTHER), ('dse6/p02-flag', 78, 'x@us.ibm.com'),
           ('dse6/p03-x', 79, 'x@ibm.com.example.org'), ('dse6/p04-nodes-import', 80, 'x@notibm.com'),
           ('dse6/p05-startup-checks', 81, 'x.ibm.com@example.com'), ('dse6/p06-auth-index', 82, ''),
           ('dse6/p10-a', 86, 'x@IBM.COM.example.org'), ('dse6/p10-b', 87, 'x@IBM.com.'),
           ('dse6/p10-c', 88, '@ibm.com'), ('dse6/p10-d', 89, 'a@b@ibm.com'), ('dse6/p10-e', 90, 'a b@ibm.com'),
           ('dse6/p10-f', 91, 'a\tb@ibm.com')]
    for head, n, email in bad:
        e.branch(head, 'main', ['f%d' % n])
        e.commit('g%d' % n, 'x\n', 'second commit of ' + head, author=email)
        e.g('push', '-q', '-f', 'eol', '%s:refs/heads/%s' % (head, head))
        e.eolpr(n, head, FEAT)
    # A tab inside an author email at ibm.com, followed by a co-author not at ibm.com: the fields do not shift.
    e.branch('dse6/p10-g', 'main', ['f92'], author='x@ibm.com\t\tz', trailer='\n\nCo-authored-by: S <%s>' % OTHER)
    e.eolpr(92, 'dse6/p10-g', FEAT)
    # A co-author at ibm.com on a commit by an author at ibm.com.
    e.branch('dse6/p07-view-sstables', 'main', ['f83'], trailer='\n\nCo-authored-by: Reviewer <%s>' % IBM2)
    e.eolpr(83, 'dse6/p07-view-sstables', FEAT)
    # Above a STOP, a PR by the owner only: SKIP.
    e.branch('dse6/p08-above', 'dse6/p02-flag', ['f84'])
    e.eolpr(84, 'dse6/p08-above', 'dse6/p02-flag')
    # A good PR next to them is still ported.
    e.branch('dse6/p09-good', 'main', ['f85'])
    e.eolpr(85, 'dse6/p09-good', FEAT)
    rc, out, err = e.run('--plan')
    n = nexts(out)
    check('every bad address and the co-author STOP, the PR above SKIP, the good one PORT', n == {
        '77': 'STOP', '78': 'STOP', '79': 'STOP', '80': 'STOP', '81': 'STOP', '82': 'STOP', '83': 'STOP',
        '84': 'SKIP', '85': 'PORT+LABEL', '86': 'STOP', '87': 'STOP', '88': 'STOP', '89': 'STOP', '90': 'STOP',
        '91': 'STOP', '92': 'STOP'}, out + err)
    for head, num, email in bad:
        shown = email.replace('\t', '<TAB>') or '(no email)'
        check('#%d: BAD AUTHORS names %s on both sides' % (num, shown),
              'BAD AUTHORS: git: %s; GitHub: %s' % (shown, shown) in out, out)
    check('#83: the co-author named on both sides',
          'BAD AUTHORS: git: %s co-author Reviewer <%s>; GitHub: %s co-author %s' % (AUTH, IBM2, AUTH, IBM2) in out,
          out)
    check('#92: the tab shown, the co-author not hidden',
          'BAD AUTHORS: git: x@ibm.com<TAB><TAB>z co-author S <%s>; GitHub: x@ibm.com<TAB><TAB>z co-author %s'
          % (OTHER, OTHER) in out, out)
    rc, log = e.run_plan(out)
    check('plan ran: only the good PR on origin', rc == 0 and e.ref(e.ori, 'dse6/p09-good')
          and not any(e.ref(e.ori, h) for h, _, _ in bad) and not e.ref(e.ori, 'dse6/p07-view-sstables')
          and not e.ref(e.ori, 'dse6/p08-above'), log)
    rc, out, err = e.run('--check', '78')
    check('--check 78 exits 1: AUTHOR_CHECK=BAD naming x@us.ibm.com', rc == 1
          and 'AUTHOR_CHECK=BAD (2 commit(s), every author email at ibm.com, no co-authors)' in out
          and 'x@us.ibm.com' in out, out + err)


def t_author_github_side():
    print('author check, GitHub side alone: GitHub lists no email, no author, two, another one, a newline')
    e = Env('author_github_side')
    cases = [(77, [[None]], '(no email)'), (78, [[]], '(no email)'),
             (79, [[AUTH, IBM2]], '%s co-author %s' % (AUTH, IBM2)), (80, [[OTHER]], OTHER),
             (81, [[AUTH + '\n']], AUTH + '<LF>'), (82, [[AUTH, None]], '%s co-author (no email)' % AUTH)]
    for n, gh, _ in cases:
        head = 'dse6/p%02d-gh' % n
        e.branch(head, 'main', ['f%d' % n])
        e.eolpr(n, head, FEAT)
        e.load()
        e.eol_pr(n)['gh_authors'] = gh
        e.save()
    # The git side alone: a tab in the git email while GitHub lists a clean one.
    e.branch('dse6/p83-git', 'main', ['f83'], author='x@ibm.com\tz')
    e.eolpr(83, 'dse6/p83-git', FEAT)
    e.load()
    e.eol_pr(83)['gh_authors'] = [[AUTH]]
    e.save()
    e.branch('dse6/p84-good', 'main', ['f84'], author=IBM2)
    e.eolpr(84, 'dse6/p84-good', FEAT)
    rc, out, err = e.run()
    n = nexts(out)
    check('every case STOP, the good one PORT', n == {
        '77': 'STOP', '78': 'STOP', '79': 'STOP', '80': 'STOP', '81': 'STOP', '82': 'STOP', '83': 'STOP',
        '84': 'PORT+LABEL'}, out + err)
    for num, _, shown in cases:
        check('#%d: BAD AUTHORS on the GitHub side only: %s' % (num, shown),
              'BAD AUTHORS: git: none; GitHub: %s ' % shown in out, out)
    check('#83: BAD AUTHORS on the git side only', 'BAD AUTHORS: git: x@ibm.com<TAB>z; GitHub: none' in out, out)


def t_author_email_re():
    print('the author email pattern: the same answer from awk, jq and bash, in the C and the C.UTF-8 locales')
    script = read(SCRIPT)
    re_line = re.search(r'^AUTHOR_LOCAL_CHARS="(.*)"$', script, re.M).group(1)
    pat = re.search(r'^AUTHOR_EMAIL_RE="(.*)"$', script, re.M).group(1)
    pat = pat.replace('$AUTHOR_LOCAL_CHARS', re_line).replace('\\$', '$')
    good = ['enrico.olivelli@ibm.com', 'a.reviewer@IBM.com', 'x_y-z+1%2@iBm.CoM']
    bad = ['', '@ibm.com', 'a@b@ibm.com', 'a b@ibm.com', 'a\tb@ibm.com', 'x@us.ibm.com', 'x@ibm.com.example.org',
           'x@IBM.COM.example.org', 'x@IBM.com.', 'x@notibm.com', 'x.ibm.com@example.com', 'x@ibm.com ',
           'a\u00a0b@ibm.com', 'a\u200bb@ibm.com', 'a\x7fb@ibm.com', 'a\x01b@ibm.com', "o'x@ibm.com",
           'x@\u0130bm.com', 'x@\u0131bm.com', 'x@\uff49bm.com', '\u00e9@ibm.com', 'x<y>@ibm.com', 'x,y@ibm.com']
    awk_p = 'BEGIN { print (ENVIRON["E"] ~ ENVIRON["R"]) ? "yes" : "no" }'
    bash_p = 'if [[ $E =~ $R ]]; then echo yes; else echo no; fi'
    # As the script tests a GitHub email: its tabs and newlines shown first.
    jq_p = '$e | gsub("\\t"; "<TAB>") | gsub("\\n"; "<LF>") | if test($r) then "yes" else "no" end'
    for loc in ('C', 'C.UTF-8'):
        for email in good + bad:
            want = 'yes' if email in good else 'no'
            env = dict(BASE_ENV, LC_ALL=loc, LANG=loc, E=email, R=pat)
            got = [sh('awk', awk_p, env=env), sh('bash', '-c', bash_p, env=env),
                   sh('jq', '-rn', '--arg', 'e', email, '--arg', 'r', pat, jq_p, env=env)]
            check('%s %r: %s from awk, bash and jq' % (loc, email, want), got == [want] * 3, str(got))
    env = dict(BASE_ENV, E='x@ibm.com\n', R=pat)
    check('jq: a final newline fails', sh('jq', '-rn', '--arg', 'e', 'x@ibm.com\n', '--arg', 'r', pat, jq_p, env=env)
          == 'no')


def t_retarget_ibm_authors():
    print('RETARGET of a stack with commits by another author at ibm.com: authors kept, committed by the owner')
    e = Env('retarget_ibm_authors')
    series(e)
    e.checkout_remote('x', 'eol', 'dse6/p02-flag')
    e.commit('f02r', 'r\n', 'a reviewer commit on P02', author=IBM2)
    e.g('push', '-q', '-f', 'eol', 'x:refs/heads/dse6/p02-flag')
    for b in ('dse6/p04-nodes-import', 'dse6/p06-auth-index'):
        e.checkout_remote('y', 'eol', b)
        e.g('rebase', '-q', '--onto', 'eol/dse6/p02-flag', e.ref(e.eol, 'dse6/p02-flag') + '~1')
        e.commit('r' + b[5:8], 'r\n', 'a reviewer commit on ' + b, author=IBM2)
        e.g('push', '-q', '-f', 'eol', 'y:refs/heads/' + b)
    full_port(e)
    rc, out, err = e.run()
    check('ported: all DONE', set(nexts(out).values()) == {'DONE'}, out + err)
    e.squash_merge(e.opr('dse6/p01-fixtures')['number'])
    sh('git', '-C', e.repo, 'config', 'user.email', OTHER)
    sh('git', '-C', e.repo, 'config', 'user.name', 'Someone')
    branches = ('dse6/p02-flag', 'dse6/p04-nodes-import', 'dse6/p06-auth-index')
    before = {(r, b): e.ref(r, b) for r in (e.eol, e.ori) for b in branches}
    # Each guard of the rebase, by a plan changed on purpose: REBASE_BAD, nothing written.
    for what, old, new, want in [
            ('an author changed', 'rebase --quiet --onto',
             'rebase --quiet --exec "git commit --amend --quiet --no-edit --author=\'Z <z@ibm.com>\'" --onto',
             'differ from the original ones'),
            ('another committer', r'^export GIT_COMMITTER_NAME=.*$',
             'export GIT_COMMITTER_NAME=Someone GIT_COMMITTER_EMAIL=%s' % AUTH, 'have committer Someone <'),
            ('an author pattern that refuses the reviewer', r"^AUTHOR_EMAIL_RE=.*$",
             "AUTHOR_EMAIL_RE='^enrico[.]olivelli@ibm[.]com$'", "has author '%s', not an email at ibm.com" % IBM2)]:
        rc, out, err = e.run('--plan')
        edit_plan(e.plan_path(out), old, new, regex=old.startswith('^'))
        rc, log = e.run_plan(out)
        check('REBASE_BAD for %s, nothing written' % what, rc == 1 and 'REBASE_BAD' in log and want in log
              and before == {(r, b): e.ref(r, b) for r in (e.eol, e.ori) for b in branches}, log)
    rc, out, err = e.run('--plan')
    check('78/80/82 RETARGET', all(nexts(out).get(k) == 'RETARGET' for k in ('78', '80', '82')), out + err)
    # The environment cannot change the identity of the rebases either.
    rc, log = e.run_plan(out, GIT_COMMITTER_NAME='Someone', GIT_COMMITTER_EMAIL=OTHER, GIT_AUTHOR_NAME='Z',
                         GIT_AUTHOR_EMAIL=OTHER, GIT_AUTHOR_DATE='2001-01-01T00:00:00Z')
    check('plan ran, every rebase REBASE_OK', rc == 0 and log.count('REBASE_OK') == 3 and mirrored(
        e, ['dse6/p02-flag', 'dse6/p04-nodes-import', 'dse6/p06-auth-index']), log)
    p02 = sh('git', '-C', e.ori, 'log', '--reverse', '--format=%an <%ae>|%cn <%ce>|%s', FEAT + '..dse6/p02-flag')
    own = 'Enrico Olivelli <%s>' % AUTH
    check('P02 rebased: each commit keeps its author, all committed by the owner',
          p02.split('\n') == ['X <%s>|%s|commit dse6/p02-flag f02' % (AUTH, own),
                              'X <%s>|%s|a reviewer commit on P02' % (IBM2, own)], p02)
    p04 = sh('git', '-C', e.ori, 'log', '--reverse', '--format=%ae|%cn <%ce>', 'dse6/p02-flag..dse6/p04-nodes-import')
    check('P04 rebased: its reviewer commit keeps its author', p04.split('\n') == [
        '%s|%s' % (AUTH, own), '%s|%s' % (IBM2, own)], p04)
    rc, out, err = e.run()
    check('rerun: all DONE', set(nexts(out).values()) == {'DONE'}, out + err)


def t_saml():
    print('gh blocked by SAML on datastax: reads through curl, writes blocked')
    e = Env('saml')
    series(e)
    e.load()
    e.st['saml'] = True
    e.save()
    rc, out, err = e.run()
    check('status through curl', rc == 0 and 'origin read via: curl' in out and 'WARNING: ORIGIN_API=curl' in err,
          out + err)
    check('the PORT texts say BLOCKED now', 'BLOCKED now' in out, out)
    check('the feature branch row: FEAT_CREATE, BLOCKED now', feat_next(out) == 'FEAT_CREATE'
          and re.search(r'^    NEXT    FEAT_CREATE: .*BLOCKED now', out, re.M) is not None, out)
    rc, out, err = e.run('--plan')
    check('plan BLOCKED, exit 1, no RUN, the SSO URL given', rc == 1 and 'PLAN=BLOCKED' in out and 'RUN=' not in out
          and 'https://github.com/orgs/datastax/sso?authorization_request=MOCK' in out, out + err)
    rc, out, err = e.run('--plan', compact=True)
    check('compact: the READ_ONLY line with the SSO URL near the top, then PLAN=BLOCKED', rc == 1
          and re.search(r'^READ_ONLY: gh cannot write to datastax/cassandra \(SAML\): .*authorization_request=MOCK '
                        r'\(see REFERENCE\.md#saml\)$', out, re.M) is not None
          and out.index('READ_ONLY: ') < out.index('PLAN=BLOCKED'), out + err)
    rc, out, err = e.run('--check', '75')
    check('--check 75 (a write to origin) is STOP', rc == 1 and 'NEXT=STOP: ORIGIN_LABEL is blocked' in out, out + err)
    e.load()
    e.st['saml_no_url'] = True
    e.save()
    rc, out, err = e.run('--plan')
    check('without an SSO URL in the error: "see gh auth status"', rc == 1 and 'first: see gh auth status' in out,
          out + err)
    e.load()
    e.st['saml'] = False
    e.save()
    full_port(e)
    e.load()
    e.eol_pr(80)['labels'] = ['dse6-split']
    e.st['saml'] = True
    e.save()
    rc, out, err = e.run('--check', '80')
    check('--check 80: LABEL works in curl mode', rc == 0 and 'NEXT=LABEL' in out and 'RUN=' in out
          and 'link comment is already there' in out, out + err)
    rc, log = e.run_plan(out)
    check('the label plan ran', rc == 0, log)
    e.load()
    check('the eolivelli label is back', 'dse6-ported-to-origin' in e.eol_pr(80)['labels'])
    e.load()
    e.st['rate_exhausted'] = True
    e.save()
    rc, out, err = e.run()
    check('REST budget used up: exit 3, the time to retry', rc == 3 and 'is used up until' in err, out + err)


def t_label_missing():
    print('the label dse-to-hcd2 missing on datastax: STOP, never created')
    e = Env('label_missing')
    series(e)
    e.load()
    e.st['origin']['labels'] = []
    e.save()
    rc, out, err = e.run('--plan')
    n = nexts(out)
    steps = re.findall(r'^  \d+\. (\S+ \S+)', out, re.M)
    check('ORIGIN_LABEL_MISSING, PORT and ORIGIN_LABEL PRs STOP, the others SKIP; only the feature branch is created',
          'ORIGIN_LABEL_MISSING' in out and n == {'75': 'STOP', '77': 'STOP', '78': 'SKIP', '80': 'SKIP', '82': 'SKIP'}
          and steps == [FEAT + ' FEAT_CREATE:'], out + err)
    calls = read(e.calls) if os.path.exists(e.calls) else ''
    check('the label was not created', e.load()['origin']['labels'] == [] and '"label", "create"' not in calls)
    rc, out, err = e.run('--plan', compact=True)
    lines = out.splitlines()
    check('compact: ORIGIN_LABEL_MISSING and the two STOP rows before the groups, with their sections',
          re.search(r'^ORIGIN_LABEL_MISSING: .* \(see REFERENCE\.md#stop-label\)$', out, re.M) is not None
          and len([x for x in lines if x.startswith('STOP #') and x.endswith('(see REFERENCE.md#stop-label)')]) == 2
          and re.search(r'^SKIP 3 \(above #77, STOP; see REFERENCE\.md#skip\): #78 #80 #82$', out, re.M) is not None
          and out.index('ORIGIN_LABEL_MISSING') < out.index('STOP #75') < out.index('SKIP 3'), out + err)


def t_eol_label_created():
    print('the label dse6-ported-to-origin missing on eolivelli: the plan creates it, said in the consent')
    e = Env('eol_label_created')
    series(e)
    e.load()
    e.st['eol']['labels'] = ['dse6-split']
    e.save()
    rc, out, err = e.run('--plan')
    step = re.search(r'^  \d+\. create the label dse6-ported-to-origin', out, re.M)
    check('a step and the consent create the label',
          step and 'create the label dse6-ported-to-origin on eolivelli/cassandra' in consent(out), out + err)
    rc, log = e.run_plan(out)
    labels = e.load()['eol']['labels']
    check('plan ran, the label exists and is on the PRs',
          rc == 0 and 'dse6-ported-to-origin' in labels and 'dse6-ported-to-origin' in e.eol_pr(78)['labels'], log)


def t_retarget_partial():
    print('RETARGET when GitHub already gave the origin PR base the feature branch (origin lower branch deleted)')
    e = Env('retarget_partial')
    series(e)
    full_port(e)
    e.squash_merge(e.opr('dse6/p01-fixtures')['number'], delete_branch=True)
    e.load()
    for p in e.st['origin']['prs']:
        if p['head'] == 'dse6/p02-flag':
            p['base'] = FEAT
    e.save()
    rc, out, err = e.run('--plan')
    check('78 RETARGET, no origin base step', nexts(out).get('78') == 'RETARGET' and 'give origin PR' not in out,
          out + err)
    rc, log = e.run_plan(out)
    check('plan ran and mirrors',
          rc == 0 and mirrored(e, ['dse6/p02-flag', 'dse6/p04-nodes-import', 'dse6/p06-auth-index']), log)


def t_fork_origin():
    print('an origin PR matched by title with its head on a fork: only that PR stops')
    e = Env('fork_origin')
    series(e)
    e.load()
    e.st['origin']['prs'].append({'number': 8888, 'head': 'feature-x', 'base': 'dse6/p02-flag', 'state': 'open',
                                  'title': 'title of dse6/p06-auth-index', 'labels': [], 'author': 'eolivelli',
                                  'head_repo': 'someone/cassandra', 'head_sha': 'f' * 40})
    e.save()
    rc, out, err = e.run('--plan')
    n = nexts(out)
    check('82 STOP (not a dse6/* branch), the others proceed', rc == 0 and n.get('82') == 'STOP'
          and n.get('80') == 'PORT+LABEL' and 'PLAN=READY' in out, out + err)


def t_closed_origin():
    print('an origin PR closed without merge: STOP')
    e = Env('closed_origin')
    series(e)
    e.oripr(9500, 'dse6/p01-fixtures', FEAT, state='closed')
    rc, out, err = e.run()
    n = nexts(out)
    check('77 STOP, 78 STOP (its lower origin PR is closed), the PRs above SKIP', n.get('77') == 'STOP'
          and 'closed without merge' in out and n.get('78') == 'STOP' and n.get('80') == 'SKIP', out + err)


def t_create_fails():
    print('gh pr create fails after the push: one STEP_FAIL, then a new plan finishes')
    e = Env('create_fails')
    series(e)
    rc, out, err = e.run('--plan')
    rc, log = e.run_plan(out, MOCK_FAIL_CREATE='dse6/p02-flag')
    check('plan stopped at the PORT of #78, reported once', rc == 1 and re.search(r'STEP_FAIL \d+\. #78 PORT', log)
          and log.count('STEP_FAIL') == 1 and log.count('PLAN_STOPPED') == 1, log)
    cache = os.path.join(e.home, '.cache/dse6-pr-sync')
    check('the body file was removed', not [f for f in os.listdir(cache) if f.startswith('body-')])
    rc, out, err = e.run()
    check('status: 78 PORT again (its branch already pushed)', nexts(out).get('78') == 'PORT+LABEL', out + err)
    rc, out, err = e.run('--plan')
    rc, log = e.run_plan(out)
    check('a new plan finished', rc == 0 and mirrored(e, ['dse6/p02-flag', 'dse6/p04-nodes-import']), log)


def t_rerun_plan():
    print('a plan runs only once; an expired plan does not run; no comment twice')
    e = Env('rerun_plan')
    series(e)
    rc, out, err = e.run('--plan')
    rc, log = e.run_plan(out)
    st1 = json.dumps(e.load())
    rc, log = e.run_plan(out)
    check('second run refused, nothing changed', rc == 1 and 'PLAN_ALREADY_RUN' in log and json.dumps(e.load()) == st1,
          log)
    e.load()
    e.eol_pr(80)['labels'] = ['dse6-split']
    e.save()
    rc, out, err = e.run('--plan')
    edit_plan(e.plan_path(out), r'^CREATED=\d+$', 'CREATED=1', regex=True)
    rc, log = e.run_plan(out)
    check('expired plan refused', rc == 1 and 'PLAN_EXPIRED' in log, log)
    rc, out, err = e.run('--plan')
    rc, log = e.run_plan(out)
    p80 = e.load() and e.eol_pr(80)
    check('label-only plan: no second comment',
          rc == 0 and len(p80['comments']) == 1 and 'dse6-ported-to-origin' in p80['labels'], log + str(p80))
    e.load()
    e.eol_pr(82)['labels'] = ['dse6-split']
    e.eol_pr(82)['comments'] = []
    e.save()
    rc, out, err = e.run('--plan')
    url = 'https://github.com/datastax/cassandra/pull/%d' % e.opr('dse6/p06-auth-index')['number']
    e.load()
    e.eol_pr(82)['comments'] = ['Ported to datastax/cassandra: ' + url]
    e.save()
    rc, log = e.run_plan(out)
    p82 = e.load() and e.eol_pr(82)
    check('a comment posted meanwhile is not posted twice',
          rc == 0 and len(p82['comments']) == 1 and 'already there' in log, log)


def t_half_retarget():
    print('RETARGET stopped between the eolivelli push and the eolivelli base change; committer identity')
    e = Env('half_retarget')
    series(e)
    full_port(e)
    e.squash_merge(e.opr('dse6/p01-fixtures')['number'])
    sh('git', '-C', e.repo, 'config', 'user.email', OTHER)
    rc, out, err = e.run('--plan')
    rc, log = e.run_plan(out, MOCK_FAIL_EDIT_BASE='eolivelli/cassandra:78')
    check('plan stopped at the eolivelli base step',
          rc == 1 and re.search(r'STEP_FAIL \d+\. #78 RETARGET: give eolivelli PR #78 base', log), log)
    rc, out, err = e.run()
    n = nexts(out)
    check('status: 78 OWNER with the gh pr edit command, 80/82 SKIP', n.get('78') == 'OWNER'
          and 'gh pr edit 78 --repo eolivelli/cassandra --base %s\n' % FEAT in out and n.get('80') == 'SKIP', out + err)
    rc, out, err = e.run(compact=True)
    check('compact: the OWNER row with its section and the owner command, the PRs above it on one SKIP line',
          re.search(r'^OWNER #78: .* \(see REFERENCE\.md#owner\)\n  owner command \(the owner\'s, never run\): gh pr '
                    r'edit 78 --repo eolivelli/cassandra --base %s$' % FEAT, out, re.M) is not None
          and re.search(r'^SKIP 2 \(above #78, OWNER; see REFERENCE\.md#skip\): #80 #82$', out, re.M) is not None,
          out + err)
    e.load()
    e.eol_pr(78)['base'] = FEAT
    e.save()
    rc, out, err = e.run('--plan')
    n = nexts(out)
    check('after the owner command: 78 RESTACK+BASE, 80/82 RESTACK',
          n.get('78') == 'RESTACK+BASE' and n.get('80') == 'RESTACK' and n.get('82') == 'RESTACK', out + err)
    rc, log = e.run_plan(out)
    check('plan ran, mirrored',
          rc == 0 and mirrored(e, ['dse6/p02-flag', 'dse6/p04-nodes-import', 'dse6/p06-auth-index']), log)
    who = sh('git', '-C', e.ori, 'log', '--format=%ae %ce', FEAT + '..dse6/p04-nodes-import')
    check('rebased commits: the required author and committer, whatever the checkout configures',
          set(who.split('\n')) == {AUTH + ' ' + AUTH}, who)


def t_two_stacks():
    print('two RETARGET stacks in one plan')
    e = Env('two_stacks')
    series(e)
    e.branch('dse6/p03-dse-local-keyspaces', 'main', ['f03'])
    e.branch('dse6/p05-startup-checks', 'dse6/p03-dse-local-keyspaces', ['f05'])
    e.eolpr(79, 'dse6/p03-dse-local-keyspaces', FEAT)
    e.eolpr(81, 'dse6/p05-startup-checks', 'dse6/p03-dse-local-keyspaces')
    full_port(e)
    e.squash_merge(e.opr('dse6/p01-fixtures')['number'])
    e.squash_merge(e.opr('dse6/p03-dse-local-keyspaces')['number'])
    rc, out, err = e.run('--plan')
    n = nexts(out)
    check('78 and 81 first PRs of a RETARGET, 80 in the stack',
          n.get('78') == 'RETARGET' and n.get('81') == 'RETARGET' and n.get('80') == 'RETARGET', out + err)
    steps = re.findall(r'^  (\d+)\. (#\d+ \S+)', out, re.M)
    check('both rebases come before any push', [x[1] for x in steps[:2]] == ['#78 RETARGET:', '#81 RETARGET:'],
          str(steps))
    rc, log = e.run_plan(out)
    check('plan ran, both stacks mirrored on the feature branch',
          rc == 0 and mirrored(e, ['dse6/p02-flag', 'dse6/p04-nodes-import', 'dse6/p05-startup-checks'])
          and e.opr('dse6/p05-startup-checks')['base'] == FEAT, log)
    rc, out, err = e.run()
    check('rerun: all DONE', set(nexts(out).values()) == {'DONE'}, out)


def t_cycle():
    print('a cycle of bases: STOP for those PRs, the others proceed')
    e = Env('cycle')
    e.branch('dse6/a', 'main', ['fa'])
    e.branch('dse6/b', 'dse6/a', ['fb'])
    e.eolpr(90, 'dse6/a', 'dse6/b')
    e.eolpr(91, 'dse6/b', 'dse6/a')
    e.branch('dse6/c', 'main', ['fc'])
    e.eolpr(92, 'dse6/c', FEAT)
    rc, out, err = e.run('--plan')
    check('90/91 STOP, 92 PORT', nexts(out) == {'90': 'STOP', '91': 'STOP', '92': 'PORT+LABEL'} and 'cycle' in out,
          out + err)


def t_stop_in_stack():
    print('a STOP inside a RETARGET stack: the consent says the owner restacks it')
    e = Env('stop_in_stack')
    series(e)
    full_port(e)
    e.load()
    for p in e.st['origin']['prs']:
        if p['head'] == 'dse6/p06-auth-index':
            p['author'] = 'someoneelse'
    e.save()
    e.squash_merge(e.opr('dse6/p01-fixtures')['number'])
    rc, out, err = e.run('--plan')
    check('82 STOP, the consent warns', nexts(out).get('82') == 'STOP'
          and '#82 STOP (above the rebased #78: the owner restacks it after this plan)' in out, out + err)


def t_merged_commits():
    print('a PR still holding the commits of a merged origin PR: OWNER, nothing pushed')
    e = Env('merged_commits')
    series(e)
    full_port(e)
    e.squash_merge(e.opr('dse6/p01-fixtures')['number'])
    e.load()
    e.eol_pr(78)['base'] = FEAT
    e.save()
    rc, out, err = e.run('--plan')
    check('78 OWNER (merged commits), the PRs above it SKIP', nexts(out).get('78') == 'OWNER'
          and 'already merged' in out and nexts(out).get('80') == 'SKIP', out + err)


def t_guards():
    print('guards: the remote URL check, gh not logged in, a usage error')
    e = Env('guards')
    series(e)
    rc, out, err = e.run(script=e.script_unpatched)
    check('remotes that are not the GitHub repositories: exit 3', rc == 3
          and 'expected github.com/eolivelli/cassandra' in err, out + err)
    e.load()
    e.st['auth_fail'] = True
    e.save()
    rc, out, err = e.run()
    check('gh not logged in: exit 3', rc == 3 and 'gh is not logged in' in err, out + err)
    rc, out, err = e.run('--bogus')
    check('usage error: exit 2', rc == 2 and 'Usage:' in err, out + err)


PREVIEW = 'dse-to-hcd-server-side-preview'
PREVIEW_PR = 97
P22_PR = 96


def build_preview(e, tops, email=AUTH):
    """The preview branch on eolivelli: main plus a merge of each stack top (eolivelli heads)."""
    e.checkout_remote('preview', 'eol', 'main')
    for t in tops:
        e.g('-c', 'user.email=' + email, 'merge', '-q', '--no-ff', '-m', 'preview: merge ' + t, 'eol/' + t)
    e.g('push', '-q', '-f', 'eol', 'preview:refs/heads/' + PREVIEW)
    return e.g('rev-parse', 'HEAD')


def preview_series(e, with_p05=False):
    """series() plus the preview PR #97 (P04 and P06 merged) and P22 #96 stacked on it: a lower number than the
    preview, so that only the bases put it after the preview."""
    series(e, with_p05=with_p05)
    build_preview(e, ['dse6/p04-nodes-import', 'dse6/p06-auth-index'])
    e.eolpr(PREVIEW_PR, PREVIEW, FEAT, title='HCD-608: [PREVIEW] the server-side stacks merged')
    e.branch('dse6/p22-preflight', 'preview', ['f22'])
    e.eolpr(P22_PR, 'dse6/p22-preflight', PREVIEW)


def set_origin(e, head, **kw):
    e.load()
    for p in e.st['origin']['prs']:
        if p['head'] == head:
            p.update(kw)
    e.save()


def t_preview():
    print('the preview branch: ported, rebuilt and restacked, a PR stacked on it, a RETARGET that leaves it alone')
    e = Env('preview')
    preview_series(e)
    rc, out, err = e.run('--plan')
    n = nexts(out)
    check('preview and P22 PORT+LABEL with the rest', n.get('97') == 'PORT+LABEL' and n.get('96') == 'PORT+LABEL'
          and n.get('78') == 'PORT+LABEL', out + err)
    order = re.findall(r'^#(\d+) ', out, re.M)
    check('P22 (#96) after the preview (#97), by base', order.index('96') > order.index('97'), str(order))
    rc, log = e.run_plan(out)
    check('plan ran', rc == 0 and 'PLAN_DONE' in log, log)
    check('origin preview and P22 mirror eolivelli', mirrored(e, [PREVIEW, 'dse6/p22-preflight']))
    check('origin bases: preview on the feature branch, P22 on the preview', e.opr(PREVIEW)['base'] == FEAT
          and e.opr('dse6/p22-preflight')['base'] == PREVIEW)
    # The owner rewrites P02, restacks P04 and P06, rebuilds the preview and restacks P22 on eolivelli.
    old02 = e.ref(e.eol, 'dse6/p02-flag')
    old_preview = e.ref(e.eol, PREVIEW)
    e.checkout_remote('x', 'eol', 'dse6/p02-flag')
    e.g('commit', '-q', '--amend', '-m', 'commit p02 reworded')
    new02 = e.g('rev-parse', 'HEAD')
    e.g('push', '-q', '-f', 'eol', 'x:refs/heads/dse6/p02-flag')
    for b in ('dse6/p04-nodes-import', 'dse6/p06-auth-index'):
        e.g('checkout', '-q', '-B', 'y', 'eol/' + b)
        e.g('rebase', '-q', '--onto', new02, old02)
        e.g('push', '-q', '-f', 'eol', 'y:refs/heads/' + b)
    new_preview = build_preview(e, ['dse6/p04-nodes-import', 'dse6/p06-auth-index'])
    e.checkout_remote('p22', 'eol', 'dse6/p22-preflight')
    e.g('rebase', '-q', '--onto', new_preview, old_preview)
    e.g('push', '-q', '-f', 'eol', 'p22:refs/heads/dse6/p22-preflight')
    rc, out, err = e.run('--check', '96')
    check('--check of P22 WAITs for the preview', re.search(r'^NEXT=WAIT: its lower PR #97', out, re.M) is not None,
          out + err)
    rc, out, err = e.run('--plan')
    n = nexts(out)
    check('after the rebuild: preview and P22 RESTACK', n.get('97') == 'RESTACK' and n.get('96') == 'RESTACK'
          and n.get('80') == 'RESTACK', out + err)
    check('the consent lists the force-push of the preview', 'origin ' + PREVIEW in consent(out), consent(out))
    rc, log = e.run_plan(out)
    check('plan ran, all mirrored', rc == 0 and mirrored(e, [PREVIEW, 'dse6/p22-preflight', 'dse6/p02-flag']), log)
    # The bottom of the chain merged on origin: the RETARGET leaves the preview and P22 alone.
    e.squash_merge(e.opr('dse6/p01-fixtures')['number'])
    before = (e.ref(e.eol, PREVIEW), e.ref(e.ori, PREVIEW), e.ref(e.ori, 'dse6/p22-preflight'))
    rc, out, err = e.run('--plan')
    n = nexts(out)
    check('RETARGET of P02 and its stack; preview and P22 DONE', n.get('78') == 'RETARGET'
          and n.get('97') == 'DONE' and n.get('96') == 'DONE', out + err)
    rc, log = e.run_plan(out)
    check('plan ran; the preview and P22 untouched on both repositories', rc == 0 and before == (
        e.ref(e.eol, PREVIEW), e.ref(e.ori, PREVIEW), e.ref(e.ori, 'dse6/p22-preflight')), log)
    # The owner changes the base of P22 on eolivelli without rebasing it: its commits hold the preview's merges.
    e.load()
    e.eol_pr(P22_PR)['base'] = FEAT
    e.save()
    rc, out, err = e.run()
    check('P22 off the preview without a rebase: STOP (merge commits)', nexts(out).get('96') == 'STOP'
          and 'merge commit(s) among its own commits' in out, out + err)
    # Then the owner rebases it: the skill mirrors the base change.
    e.checkout_remote('p22', 'eol', 'dse6/p22-preflight')
    e.g('rebase', '-q', '--onto', 'eol/' + FEAT, 'eol/' + PREVIEW)
    e.g('push', '-q', '-f', 'eol', 'p22:refs/heads/dse6/p22-preflight')
    rc, out, err = e.run('--plan')
    check('P22 off the preview: RESTACK+BASE', nexts(out).get('96') == 'RESTACK+BASE', out + err)
    rc, log = e.run_plan(out)
    check('plan ran, origin P22 has base the feature branch', rc == 0 and mirrored(e, ['dse6/p22-preflight'])
          and e.opr('dse6/p22-preflight')['base'] == FEAT, log)


def t_preview_guards():
    print('the preview branch: never merged, no PR it merges stacked on it, no retarget onto it by someone else')
    e = Env('preview_guards')
    preview_series(e, with_p05=True)
    full_port(e)
    # A PR merged into the preview retargeted onto it on origin, while the preview was rebuilt: the preview is not
    # pushed (GitHub would mark that PR as merged).
    set_origin(e, 'dse6/p06-auth-index', base=PREVIEW)
    old_preview = e.ref(e.eol, PREVIEW)
    e.checkout_remote('preview', 'eol', PREVIEW)
    e.commit('fpreview', 'x\n', 'preview: one more change')
    e.g('push', '-q', 'eol', 'preview:refs/heads/' + PREVIEW)
    rc, out, err = e.run('--plan')
    n = nexts(out)
    check('82 STOP (retargeted onto the preview), the preview STOP naming #82, P22 not touched', n.get('82') == 'STOP'
          and 'retargeted there by someone else' in out and n.get('97') == 'STOP' and 'PR(s) #82, merged into' in out
          and n.get('96') in ('SKIP', 'OWNER'), out + err)
    check('nothing to push for the preview', PREVIEW not in '\n'.join(re.findall(r'^  \d+\. .*$', out, re.M)), out)
    # Restore: 82 back on P02, the preview back to what origin has.
    set_origin(e, 'dse6/p06-auth-index', base='dse6/p02-flag')
    e.g('push', '-q', '-f', 'eol', '%s:refs/heads/%s' % (old_preview, PREVIEW))
    # A PR not merged into the preview retargeted onto it on origin by someone else.
    set_origin(e, 'dse6/p05-startup-checks', base=PREVIEW)
    rc, out, err = e.run()
    check('81 STOP: someone else retargeted it onto the preview', nexts(out).get('81') == 'STOP'
          and 'never held the preview' in out, out + err)
    set_origin(e, 'dse6/p05-startup-checks', base='dse6/p02-flag')
    # The preview PR must be a draft, with the title prefix, on the feature branch.
    for field, value, text in (('draft', False, 'must be a draft'), ('title', 'title of the preview', 'title'),
                               ('base', 'dse6/p01-fixtures', 'must have base %s;' % FEAT)):
        e.load()
        saved = e.eol_pr(PREVIEW_PR)[field]
        e.eol_pr(PREVIEW_PR)[field] = value
        e.save()
        rc, out, err = e.run()
        check('preview PR with %s %r: STOP' % (field, value), nexts(out).get('97') == 'STOP' and text in out, out + err)
        e.load()
        e.eol_pr(PREVIEW_PR)[field] = saved
        e.save()
    # A merge commit of the preview by another author at ibm.com: no author problem.
    build_preview(e, ['dse6/p04-nodes-import', 'dse6/p06-auth-index'], email=IBM2)
    rc, out, err = e.run()
    check('a preview merge by another author at ibm.com: author OK', nexts(out).get('97') != 'STOP'
          and re.search(r'^#97 .*\n    branch  .*\n    author  OK ', out, re.M) is not None, out + err)
    # A merge commit of the preview by another address.
    build_preview(e, ['dse6/p04-nodes-import', 'dse6/p06-auth-index'], email=OTHER)
    rc, out, err = e.run()
    check('a preview merge by another address: STOP (BAD AUTHORS)', nexts(out).get('97') == 'STOP'
          and 'BAD AUTHORS' in out and OTHER in out, out + err)
    e.g('push', '-q', '-f', 'eol', '%s:refs/heads/%s' % (old_preview, PREVIEW))
    # The preview shown merged on origin: nothing is synced.
    e.load()
    e.eol_pr(80)['labels'] = ['dse6-split']
    e.save()
    set_origin(e, PREVIEW, state='merged', merged_at='2026-10-29T10:00:00Z', head_sha=e.ref(e.ori, PREVIEW))
    rc, out, err = e.run('--plan')
    n = nexts(out)
    check('the preview shown merged: STOP for it, for P22 and for every PR with an action', n.get('97') == 'STOP'
          and 'the preview is never merged' in out and n.get('96') == 'STOP'
          and 'its base is the preview branch' in out and n.get('80') == 'STOP' and 'PLAN=EMPTY' in out, out + err)


# The DSE 5.1 stack as on eolivelli: P27 on the top of the preflight stack (here P22, stacked on the preview), each
# next one on the previous; PR numbers out of P order, so that only the bases order them.
DSE51 = ['dse51/p27-fixtures', 'dse51/p28-mode', 'dse51/p29-startup']
DSE51_PRS = ['114', '112', '113']
# PRs that are never synced: a head with another prefix, a near miss of a prefix, a dse51 PR on an unknown base.
STOPPED = {'130': 'branch foo/x is neither a dse6/..., dse51/... branch nor ' + PREVIEW,
           '131': 'branch dse61/x is neither a dse6/..., dse51/... branch nor ' + PREVIEW,
           '132': "unexpected base 'foo/x' on eolivelli/cassandra (expected %s, dse6/..., dse51/... or %s; main for the"
                  " integration PR)" % (FEAT, PREVIEW)}


def dse51_series(e):
    """preview_series() plus the DSE 5.1 stack on P22 (#96), and the PRs of STOPPED."""
    preview_series(e)
    lower = 'dse6/p22-preflight'
    for n, b in zip(DSE51_PRS, DSE51):
        e.branch(b, lower, ['f' + b[6:9]])
        e.eolpr(int(n), b, lower, title='HCD-608: DSE 5.1 compatibility, split %s' % b[6:9].upper(),
                body='DSE 5.1 series; see #96.')
        lower = b
    e.branch('foo/x', 'main', ['ffoo'])
    e.eolpr(130, 'foo/x', FEAT)
    e.branch('dse61/x', 'main', ['fdse61'])
    e.eolpr(131, 'dse61/x', FEAT)
    e.branch('dse51/p99-on-foo', 'foo/x', ['fp99'])
    e.eolpr(132, 'dse51/p99-on-foo', 'foo/x')


def rest_of(e, out, err, what):
    """Checks that the PRs of STOPPED are STOP with their reason and pushed nowhere; returns nexts() without them."""
    n = nexts(out)
    got = {k: n.pop(k, None) for k in STOPPED}
    check('%s: the PRs on foo/x, dse61/x and the dse51 PR on base foo/x STOP' % what,
          all(got[k] == 'STOP' and txt in out for k, txt in STOPPED.items())
          and not any(e.ref(e.ori, b) for b in ('foo/x', 'dse61/x', 'dse51/p99-on-foo')), str(got) + out + err)
    return n


def preview_refs(e):
    return e.ref(e.eol, PREVIEW), e.ref(e.ori, PREVIEW)


def restack_eol(e, branches, old, new):
    """The owner restacks the branches on eolivelli, each onto the new head of the one below it."""
    for b in branches:
        prev = e.ref(e.eol, b)
        e.g('checkout', '-q', '-B', 'y', 'eol/' + b)
        e.g('rebase', '-q', '--onto', new, old)
        e.g('push', '-q', '-f', 'eol', 'y:refs/heads/' + b)
        old, new = prev, e.g('rev-parse', 'HEAD')


def t_dse51():
    print('the DSE 5.1 stack (dse51/*) on the preflight stack above the preview: port, update, restack, OWNER, BASE')
    e = Env('dse51')
    dse51_series(e)
    rc, out, err = e.run('--plan')
    n = rest_of(e, out, err, 'first plan')
    check('dse51 PRs PORT+LABEL like the dse6 ones', set(n.values()) == {'PORT+LABEL', 'ORIGIN_LABEL'}
          and all(n.get(k) == 'PORT+LABEL' for k in DSE51_PRS), out + err)
    check('dse51 PRs: author OK (their commits fetched, no MISMATCH)',
          len(re.findall(r'^#11[234] .*\n(?:    .*\n)*?    author  OK ', out, re.M)) == 3, out)
    order = re.findall(r'^#(\d+) ', out, re.M)
    check('order by base: preview, P22, then P27 (#114), P28 (#112), P29 (#113)',
          order.index('97') < order.index('96') < order.index('114') < order.index('112') < order.index('113'),
          str(order))
    rc, log = e.run_plan(out)
    check('plan ran', rc == 0 and 'PLAN_DONE' in log, log)
    check('origin dse51 branches mirror eolivelli', mirrored(e, DSE51))
    bases = [(e.opr(b) or {}).get('base') for b in DSE51]
    check('origin bases: P27 on the dse6 PR, each next one on the previous dse51 branch',
          bases == ['dse6/p22-preflight'] + DSE51[:2], str(bases))
    p28 = e.opr('dse51/p28-mode')
    check('origin PR like a dse6 one: same title, body references rewritten, label, draft',
          p28['title'] == 'HCD-608: DSE 5.1 compatibility, split P28' and p28['labels'] == ['dse-to-hcd2']
          and p28['draft']
          and p28['body'].strip() == 'DSE 5.1 series; see #%d.' % e.opr('dse6/p22-preflight')['number'], str(p28))
    rc, out, err = e.run()
    n = rest_of(e, out, err, 'rerun')
    check('rerun: all DONE', set(n.values()) == {'DONE'}, out + err)
    pv = preview_refs(e)
    # A fast-forward of the top of the stack.
    e.checkout_remote('z', 'eol', 'dse51/p29-startup')
    e.commit('fp29b', 'more\n', 'review fix p29')
    e.g('push', '-q', 'eol', 'z:refs/heads/dse51/p29-startup')
    rc, out, err = e.run('--plan')
    n = rest_of(e, out, err, 'UPDATE')
    check('P29 UPDATE, no force', n.get('113') == 'UPDATE' and 'no force-push' in out, out + err)
    rc, log = e.run_plan(out)
    check('UPDATE ran, the preview untouched', rc == 0 and mirrored(e, DSE51) and preview_refs(e) == pv, log)
    # The dse6 base rewritten on eolivelli, the dse51 stack not restacked yet: OWNER, the PRs above it SKIP.
    old22 = e.ref(e.eol, 'dse6/p22-preflight')
    e.checkout_remote('x', 'eol', 'dse6/p22-preflight')
    e.g('commit', '-q', '--amend', '-m', 'commit p22 reworded')
    new22 = e.g('rev-parse', 'HEAD')
    e.g('push', '-q', '-f', 'eol', 'x:refs/heads/dse6/p22-preflight')
    rc, out, err = e.run()
    n = rest_of(e, out, err, 'P22 rewritten')
    check('P22 RESTACK, P27 OWNER (does not contain its base), P28 and P29 SKIP', n.get('96') == 'RESTACK'
          and n.get('114') == 'OWNER' and 'does not contain the head %s of its base dse6/p22-preflight' % new22[:10]
          in out and n.get('112') == 'SKIP' and n.get('113') == 'SKIP', out + err)
    check('the owner steps of P27: rebase it onto eolivelli/dse6/p22-preflight',
          'git rebase --onto eolivelli/dse6/p22-preflight <old tip of dse6/p22-preflight> dse51/p27-fixtures' in out,
          out)
    # The owner restacks the dse51 stack on eolivelli: all of it follows.
    restack_eol(e, DSE51, old22, new22)
    rc, out, err = e.run('--check', '112')
    check('--check of P28 WAITs for P27', re.search(r'^NEXT=WAIT: its lower PR #114', out, re.M) is not None,
          out + err)
    rc, out, err = e.run('--plan')
    n = rest_of(e, out, err, 'dse51 restacked')
    check('after the restack: P22, P27, P28, P29 RESTACK, the preview DONE',
          all(n.get(k) == 'RESTACK' for k in ['96'] + DSE51_PRS) and n.get('97') == 'DONE', out + err)
    check('the consent lists the force-pushes of the dse51 branches',
          all('origin ' + b in consent(out) for b in DSE51), consent(out))
    rc, log = e.run_plan(out)
    check('plan ran, all mirrored, the preview untouched',
          rc == 0 and mirrored(e, ['dse6/p22-preflight'] + DSE51) and preview_refs(e) == pv, log)
    # The owner moves the preview forward: P22 and the dse51 stack wait until they are restacked on it.
    old_preview = e.ref(e.eol, PREVIEW)
    e.checkout_remote('preview', 'eol', PREVIEW)
    e.commit('fpreview', 'x\n', 'preview: one more change')
    e.g('push', '-q', 'eol', 'preview:refs/heads/' + PREVIEW)
    new_preview = e.ref(e.eol, PREVIEW)
    rc, out, err = e.run()
    n = rest_of(e, out, err, 'preview moved forward')
    check('preview moved forward: preview UPDATE, P22 OWNER, the dse51 PRs SKIP', n.get('97') == 'UPDATE'
          and n.get('96') == 'OWNER' and all(n.get(k) == 'SKIP' for k in DSE51_PRS), out + err)
    restack_eol(e, ['dse6/p22-preflight'] + DSE51, old_preview, new_preview)
    rc, out, err = e.run('--plan')
    n = rest_of(e, out, err, 'restacked on the preview moved forward')
    check('restacked on the preview moved forward: preview UPDATE, P22 and the dse51 PRs RESTACK',
          n.get('97') == 'UPDATE' and all(n.get(k) == 'RESTACK' for k in ['96'] + DSE51_PRS), out + err)
    rc, log = e.run_plan(out)
    check('plan ran, all mirrored', rc == 0 and mirrored(e, [PREVIEW, 'dse6/p22-preflight'] + DSE51), log)
    # The owner rebuilds the preview from main: P22 still holds the old preview's merges, a STOP until restacked.
    old_preview = e.ref(e.eol, PREVIEW)
    new_preview = build_preview(e, ['dse6/p06-auth-index', 'dse6/p04-nodes-import'])
    rc, out, err = e.run()
    n = rest_of(e, out, err, 'preview rebuilt')
    check('preview rebuilt: preview RESTACK, P22 STOP (the old merges), the dse51 PRs SKIP', n.get('97') == 'RESTACK'
          and n.get('96') == 'STOP' and '#96 has 2 merge commit(s) among its own commits' in out
          and all(n.get(k) == 'SKIP' for k in DSE51_PRS), out + err)
    restack_eol(e, ['dse6/p22-preflight'] + DSE51, old_preview, new_preview)
    rc, out, err = e.run('--plan')
    n = rest_of(e, out, err, 'restacked on the rebuilt preview')
    check('restacked on the rebuilt preview: all RESTACK',
          all(n.get(k) == 'RESTACK' for k in ['97', '96'] + DSE51_PRS), out + err)
    rc, log = e.run_plan(out)
    check('plan ran, all mirrored', rc == 0 and mirrored(e, [PREVIEW, 'dse6/p22-preflight'] + DSE51), log)
    # The owner moves P29 from P28 to P27 on eolivelli: the skill mirrors the base change.
    e.checkout_remote('y', 'eol', 'dse51/p29-startup')
    e.g('rebase', '-q', '--onto', 'eol/dse51/p27-fixtures', 'eol/dse51/p28-mode')
    e.g('push', '-q', '-f', 'eol', 'y:refs/heads/dse51/p29-startup')
    e.load()
    e.eol_pr(113)['base'] = 'dse51/p27-fixtures'
    e.save()
    rc, out, err = e.run('--plan')
    n = rest_of(e, out, err, 'P29 moved')
    check('P29 moved onto P27: RESTACK+BASE', n.get('113') == 'RESTACK+BASE', out + err)
    rc, log = e.run_plan(out)
    check('plan ran, origin P29 has base P27', rc == 0 and mirrored(e, ['dse51/p29-startup'])
          and e.opr('dse51/p29-startup')['base'] == 'dse51/p27-fixtures', log)
    # The bottom of the server-side chain merged on origin: the RETARGET does not go through the preview.
    e.squash_merge(e.opr('dse6/p01-fixtures')['number'])
    before = [(e.ref(e.eol, b), e.ref(e.ori, b), (e.opr(b) or {}).get('base')) for b in DSE51]
    rc, out, err = e.run('--plan')
    n = rest_of(e, out, err, 'P01 merged')
    check('RETARGET of P02 and its stack; the dse51 PRs DONE', n.get('78') == 'RETARGET'
          and all(n.get(k) == 'DONE' for k in DSE51_PRS), out + err)
    rc, log = e.run_plan(out)
    after = [(e.ref(e.eol, b), e.ref(e.ori, b), (e.opr(b) or {}).get('base')) for b in DSE51]
    check('plan ran; the dse51 branches and bases untouched on both repositories', rc == 0 and before == after, log)
    rc, out, err = e.run()
    n = rest_of(e, out, err, 'last rerun')
    check('rerun: all DONE', set(n.values()) == {'DONE'}, out + err)


def t_dse51_merged_commits():
    print('a dse51 PR moved to the feature branch on eolivelli while it holds the commits of a merged dse51 origin PR:'
          ' OWNER')
    e = Env('dse51_merged_commits')
    e.branch('dse51/p27-fixtures', 'main', ['f27'])
    e.branch('dse51/p28-mode', 'dse51/p27-fixtures', ['f28'])
    e.eolpr(114, 'dse51/p27-fixtures', FEAT)
    e.eolpr(112, 'dse51/p28-mode', 'dse51/p27-fixtures')
    full_port(e)
    e.squash_merge(e.opr('dse51/p27-fixtures')['number'])
    # The owner closes the eolivelli PR of P27 and gives P28 base the feature branch without rebasing it.
    e.load()
    e.eol_pr(114)['state'] = 'CLOSED'
    e.eol_pr(112)['base'] = FEAT
    e.save()
    rc, out, err = e.run('--plan')
    check('P28 OWNER: it still holds the commits of the merged origin PR of P27', nexts(out) == {'112': 'OWNER'}
          and 'still holds the commits of the origin PR' in out and '(dse51/p27-fixtures)' in out
          and not re.search(r'^  \d+\. #', out, re.M), out + err)


# The documentation patch: a root on the feature branch opened after the whole series, with the highest number, no
# lower PR and no upper one; refreshed by a force-push of one rebuilt commit, and never rebased by the skill.
DOCS = 'dse6/p39-operator-docs'
DOCS_PR = '139'


def t_docs_root():
    print('a late root PR on the feature branch (the documentation patch): ported alone, refreshed by a force-push,'
          ' never retargeted')
    e = Env('docs_root')
    dse51_series(e)
    full_port(e)
    rc, out, err = e.run()
    n = rest_of(e, out, err, 'series synced')
    check('the series synced: all DONE', set(n.values()) == {'DONE'}, out + err)
    e.branch(DOCS, 'main', ['docs.md'])
    e.eolpr(int(DOCS_PR), DOCS, FEAT, title='HCD-608: [P39] DSE compatibility: operator documentation',
            body='Documentation only; see #96 and #114.')
    rc, out, err = e.run('--plan')
    n = rest_of(e, out, err, 'documentation PR opened')
    check('only the documentation PR has an action, PORT+LABEL; the others DONE', n.pop(DOCS_PR, None) == 'PORT+LABEL'
          and set(n.values()) == {'DONE'}, out + err)
    check('its row: base the feature branch, a draft, author OK with its one commit',
          re.search(r'^#%s .*\n    branch  %s \(\w+\)  base %s  draft\n    author  OK \(1 commit\(s\)\)'
                    % (DOCS_PR, DOCS, FEAT), out, re.M) is not None, out)
    c = consent(out)
    check('the consent: port 1 (#%s), no force-push' % DOCS_PR,
          'port 1 ' in c and '#' + DOCS_PR in c and 'no force-push' in c, c)
    rc, log = e.run_plan(out)
    p = e.opr(DOCS) or {}
    check('plan ran: the origin PR on the feature branch, a draft, labelled, same title, body references rewritten',
          rc == 0 and mirrored(e, [DOCS]) and p.get('base') == FEAT and p.get('draft')
          and p.get('labels') == ['dse-to-hcd2'] and p.get('title') == e.eol_pr(int(DOCS_PR))['title']
          and 'see #%d and #%d.' % (e.opr('dse6/p22-preflight')['number'], e.opr(DSE51[0])['number'])
          in p.get('body', ''), log + str(p))
    check('the eolivelli PR labelled dse6-ported-to-origin',
          'dse6-ported-to-origin' in e.eol_pr(int(DOCS_PR))['labels'])
    rc, out, err = e.run('--check', DOCS_PR)
    check('--check %s: DONE, base the feature branch, no lower PR' % DOCS_PR,
          rc == 0 and 'NEXT=DONE' in out and 'ORIGIN_BASE=' + FEAT in out and 'LOWER=' not in out, out + err)
    # The documents changed at their source: the one commit rebuilt on the same base and force-pushed on eolivelli.
    old = e.ref(e.eol, DOCS)
    others = origin_refs_but(e, DOCS)
    e.checkout_remote('d', 'eol', DOCS)
    write(os.path.join(e.w, 'docs.md'), 'docs refreshed\n')
    e.g('add', 'docs.md')
    e.g('commit', '-q', '--amend', '-m', 'commit %s docs.md, refreshed' % DOCS)
    e.g('push', '-q', '-f', 'eol', 'd:refs/heads/' + DOCS)
    rc, out, err = e.run('--plan')
    n = rest_of(e, out, err, 'documentation refreshed')
    check('refreshed: the documentation PR RESTACK, the others DONE', n.pop(DOCS_PR, None) == 'RESTACK'
          and set(n.values()) == {'DONE'}, out + err)
    check('the consent: one force-push, of origin %s' % DOCS,
          '; 1 force-push(es) with lease: origin %s;' % DOCS in consent(out), consent(out))
    rc, log = e.run_plan(out)
    check('plan ran: origin follows the refreshed head, base the feature branch, no other origin ref moved',
          rc == 0 and mirrored(e, [DOCS]) and e.ref(e.ori, DOCS) != old and e.opr(DOCS)['base'] == FEAT
          and origin_refs_but(e, DOCS) == others, log)
    # The feature branch moves on origin (P01 squash-merged): the RETARGET of the stack above P01 leaves the
    # documentation PR alone.
    e.squash_merge(e.opr('dse6/p01-fixtures')['number'])
    before = (e.ref(e.eol, DOCS), e.ref(e.ori, DOCS), e.opr(DOCS)['base'], e.eol_pr(int(DOCS_PR))['base'])
    rc, out, err = e.run('--plan')
    n = rest_of(e, out, err, 'P01 merged')
    check('P01 merged: P02 RETARGET, the documentation PR DONE', n.get('78') == 'RETARGET' and n.get(DOCS_PR) == 'DONE',
          out + err)
    rc, log = e.run_plan(out)
    e.load()
    after = (e.ref(e.eol, DOCS), e.ref(e.ori, DOCS), e.opr(DOCS)['base'], e.eol_pr(int(DOCS_PR))['base'])
    check('plan ran; the documentation branch and bases untouched on both repositories', rc == 0 and before == after,
          log + str(before) + str(after))
    rc, out, err = e.run()
    n = rest_of(e, out, err, 'after the RETARGET')
    check('rerun: all DONE, the documentation PR on the older feature branch included, author OK with its one commit',
          set(n.values()) == {'DONE'} and re.search(r'^#%s .*\n    branch  .*\n    author  OK \(1 commit\(s\)\)'
                                                    % DOCS_PR, out, re.M) is not None, out + err)
    # The rare rebase: the feature branch gained a change to the documents' paths, so the commit is rebuilt on it.
    others = origin_refs_but(e, DOCS)
    old_base = sh('git', '-C', e.eol, 'rev-parse', 'refs/heads/%s^' % DOCS)
    new_feat = e.ref(e.eol, FEAT)
    check('the RETARGET moved eolivelli\'s feature branch to origin\'s, past the documentation PR\'s base',
          new_feat == e.ref(e.ori, FEAT) and new_feat != old_base, '%s %s' % (new_feat, old_base))
    e.checkout_remote('d', 'eol', FEAT)
    e.commit('docs.md', 'docs rebuilt on the newer feature branch\n', 'commit %s docs.md, rebuilt' % DOCS)
    e.g('push', '-q', '-f', 'eol', 'd:refs/heads/' + DOCS)
    check('the rebuilt commit sits on the newer feature branch',
          sh('git', '-C', e.eol, 'rev-parse', 'refs/heads/%s^' % DOCS) == new_feat)
    rc, out, err = e.run('--plan')
    n = rest_of(e, out, err, 'documentation rebuilt on the newer feature branch')
    check('rebuilt on the newer feature branch: the documentation PR RESTACK alone, author OK with its one commit',
          n.pop(DOCS_PR, None) == 'RESTACK' and set(n.values()) == {'DONE'}
          and re.search(r'^#%s .*\n    branch  .*  base %s  draft\n    author  OK \(1 commit\(s\)\)' % (DOCS_PR, FEAT),
                        out, re.M) is not None, out + err)
    rc, log = e.run_plan(out)
    check('plan ran: origin on the rebuilt head, base the feature branch, no other origin ref moved',
          rc == 0 and mirrored(e, [DOCS]) and e.opr(DOCS)['base'] == FEAT and origin_refs_but(e, DOCS) == others, log)
    rc, out, err = e.run()
    n = rest_of(e, out, err, 'last rerun')
    check('rerun: all DONE', set(n.values()) == {'DONE'}, out + err)


def origin_refs_but(e, branch):
    """The refs of the origin repository but the branch's own."""
    return [x for x in sh('git', '-C', e.ori, 'for-each-ref', '--format=%(refname) %(objectname)').splitlines()
            if x.split()[0] != 'refs/heads/' + branch]


RENAMED = 'but main-5.0 was renamed main on both repositories on 2026-11-14 (and the former main to main-4.0)'


def old_layout_text(*where):
    return 'the branch main-5.0 exists on %s, %s: this is the old branch layout' % (' and '.join(where), RENAMED)


def t_old_layout():
    print('the old layout: a branch main-5.0 pushed back on either repository, or on both: nothing is planned')
    e = Env('old_layout')
    series(e)
    e.branch('dse6/p08-on-p04', 'dse6/p04-nodes-import', ['f08'])
    e.eolpr(84, 'dse6/p08-on-p04', 'dse6/p04-nodes-import')
    full_port(e)
    # P02 rewritten on eolivelli, P04 and P06 not restacked: P02 RESTACK, P04 and P06 OWNER, P08 on P04 SKIP, P00 and
    # P01 DONE.
    e.checkout_remote('x', 'eol', 'dse6/p02-flag')
    e.g('commit', '-q', '--amend', '-m', 'p02 v2')
    e.g('push', '-q', '-f', 'eol', 'x:refs/heads/dse6/p02-flag')
    normal = {'75': 'DONE', '77': 'DONE', '78': 'RESTACK', '80': 'OWNER', '82': 'OWNER', '84': 'SKIP'}
    rc, out, err = e.run()
    check('new layout: 78 RESTACK, 80/82 OWNER, no OLD_LAYOUT line', nexts(out) == normal and 'OLD_LAYOUT' not in out,
          out + err)
    stale = e.ref(e.eol, 'main')
    eol_at = 'eolivelli/cassandra (at %s)' % stale[:10]
    ori_at = 'datastax/cassandra (at %s)' % stale[:10]
    for what, repos, where in (('eolivelli', (e.eol,), (eol_at,)), ('datastax', (e.ori,), (ori_at,)),
                               ('both', (e.eol, e.ori), (eol_at, ori_at))):
        for r in repos:
            sh('git', '-C', r, 'update-ref', 'refs/heads/main-5.0', stale)
        txt = old_layout_text(*where)
        rc, out, err = e.run()
        n = nexts(out)
        check('main-5.0 on %s: 78 and the OWNER PRs 80/82 STOP, 84 SKIP on a STOP, 75/77 still DONE, no owner line'
              % what, rc == 0 and n == {'75': 'DONE', '77': 'DONE', '78': 'STOP', '80': 'STOP', '82': 'STOP',
                                        '84': 'SKIP'} and out.count('NEXT    STOP: ' + txt) == 3
              and 'NEXT    SKIP: its lower PR #80 (dse6/p04-nodes-import) is STOP:' in out
              and '    owner   ' not in out, out + err)
        check('main-5.0 on %s: the OLD_LAYOUT line' % what, re.search(r'^OLD_LAYOUT: ' + re.escape(txt), out, re.M)
              is not None, out)
        rc, out2, err = e.run(compact=True)
        check('main-5.0 on %s, compact: the OLD_LAYOUT line before the STOP rows, which name the section' % what,
              re.search(r'^OLD_LAYOUT: ' + re.escape(txt), out2, re.M) is not None
              and out2.index('OLD_LAYOUT: ') < out2.index('STOP #78')
              and out2.count('(see REFERENCE.md#stop-old-layout)') == 3, out2 + err)
        rc, out, err = e.run('--plan')
        check('main-5.0 on %s: --plan is PLAN=EMPTY with the OLD_LAYOUT line' % what, rc == 0
              and 'PLAN=EMPTY' in out and 'RUN=' not in out and 'OLD_LAYOUT: ' + txt in out, out + err)
        rc, out, err = e.run('--check', '78')
        check('main-5.0 on %s: --check 78 exits 1, NEXT=STOP, the OLD_LAYOUT line, no plan' % what, rc == 1
              and 'NEXT=STOP: ' + txt in out and 'OLD_LAYOUT: ' + txt in out and 'PLAN=' not in out, out + err)
        rc, out, err = e.run('--check', '80')
        check('main-5.0 on %s: --check 80 STOP without the owner steps' % what, rc == 1 and 'NEXT=STOP: ' + txt in out
              and 'OWNER_' not in out, out + err)
        rc, out, err = e.run('--json')
        j = {x['number']: x for x in json.loads(out)}
        check('main-5.0 on %s: --json STOP, owner fields cleared, OLD_LAYOUT on stderr' % what,
              j[78]['next'] == 'STOP' and j[80]['next'] == 'STOP' and j[80]['owner_steps'] is None
              and j[75]['next'] == 'DONE' and 'OLD_LAYOUT: ' + txt in err and 'OLD_LAYOUT' not in out, out + err)
        for r in repos:
            sh('git', '-C', r, 'update-ref', '-d', 'refs/heads/main-5.0')
    # A main-5.0 of a stale clone with a commit of its own pushed back, and #77 still with base main-5.0 on it.
    e.checkout_remote('stale', 'eol', 'main')
    own = e.commit('stale.txt', 'stale\n', 'a commit of the stale clone')
    e.g('push', '-q', 'eol', 'stale:refs/heads/main-5.0')
    e.load()
    e.eol_pr(77)['base'] = 'main-5.0'
    e.save()
    rc, out, err = e.run()
    n = nexts(out)
    check('main-5.0 with a commit of its own and #77 on it: 77 STOP (its base), the PRs above SKIP, OLD_LAYOUT',
          rc == 0 and n == {'75': 'DONE', '77': 'STOP', '78': 'SKIP', '80': 'SKIP', '82': 'SKIP', '84': 'SKIP'}
          and 'NEXT    STOP: its base on eolivelli/cassandra is main-5.0, ' + RENAMED in out
          and 'OLD_LAYOUT: ' + old_layout_text('eolivelli/cassandra (at %s)' % own[:10]) in out, out + err)
    e.load()
    e.eol_pr(77)['base'] = FEAT
    e.save()
    sh('git', '-C', e.eol, 'update-ref', '-d', 'refs/heads/main-5.0')
    tracking = sh('git', '-C', e.repo, 'for-each-ref', '--format=%(refname)', 'refs/remotes/')
    check('main-5.0 never fetched', 'main-5.0' not in tracking, tracking)
    rc, out, err = e.run()
    check('main-5.0 removed: back to RESTACK and OWNER', nexts(out) == normal and 'OLD_LAYOUT' not in out, out + err)
    # The full old layout on eolivelli: main-5.0 there and no main: exit 3, saying so.
    sh('git', '-C', e.eol, 'update-ref', 'refs/heads/main-5.0', stale)
    sh('git', '-C', e.eol, 'update-ref', '-d', 'refs/heads/main')
    rc, out, err = e.run()
    check('main-5.0 and no main on eolivelli: exit 3, the old layout named',
          rc == 3 and 'ERROR: eolivelli has no branch main. Also: ' + old_layout_text(eol_at) in err, out + err)
    # The feature branch's row a STOP for its PRs (its origin PR by someone else) after a merge: with main-5.0 back,
    # its branch steps do not run either.
    e2 = Env('old_layout_feat')
    series(e2)
    full_port(e2)
    e2.squash_merge(e2.opr('dse6/p01-fixtures')['number'])
    e2.load()
    e2.st['origin']['prs'].append({'number': 9900, 'head': FEAT, 'base': 'main', 'state': 'open', 'title': 'theirs',
                                   'labels': [], 'author': 'someoneelse', 'head_sha': e2.ref(e2.ori, FEAT)})
    e2.save()
    e2.g('push', '-q', 'eol', 'main:refs/heads/main-5.0')
    rc, out, err = e2.run('--plan')
    check('main-5.0 with the feature row a STOP for its PRs: PLAN=EMPTY, no FEAT_FF', rc == 0 and 'PLAN=EMPTY' in out
          and feat_next(out) == 'STOP' and 'OLD_LAYOUT: ' in out, out + err)


def t_old_bases():
    print('bases main-5.0 and main-4.0, on eolivelli and on origin: STOP for that PR, SKIP above it')
    e = Env('old_bases')
    series(e)
    for base, txt in (('main-5.0', 'its base on eolivelli/cassandra is main-5.0, ' + RENAMED
                       + ': this is the old branch layout, so nothing is planned against it'),
                      ('main-4.0', 'its base on eolivelli/cassandra is main-4.0, the HCD 1.2 line: this skill never'
                       ' targets it')):
        e.load()
        e.eol_pr(77)['base'] = base
        e.save()
        rc, out, err = e.run('--plan')
        n = nexts(out)
        check('eolivelli #77 on %s: STOP, 78/80/82 SKIP, 75 still planned' % base, n == {
            '75': 'ORIGIN_LABEL', '77': 'STOP', '78': 'SKIP', '80': 'SKIP', '82': 'SKIP'} and txt in out
            and 'OLD_LAYOUT' not in out, out + err)
        steps = re.findall(r'^  \d+\. (#\d+) ', out, re.M)
        check('eolivelli #77 on %s: the plan holds only #75' % base, set(steps) == {'#75'}, str(steps))
    e.load()
    e.eol_pr(77)['base'] = FEAT
    e.save()
    full_port(e)
    for base, txt in (('main-5.0', 'has base main-5.0 on datastax/cassandra, ' + RENAMED
                       + ': this is the old branch layout, so nothing is planned against it'),
                      ('main-4.0', 'has base main-4.0 on datastax/cassandra, the HCD 1.2 line: this skill never'
                       ' targets it, nor changes such a PR')):
        set_origin(e, 'dse6/p02-flag', base=base)
        rc, out, err = e.run('--plan')
        n = nexts(out)
        check('origin PR of #78 on %s: STOP, 80/82 SKIP, PLAN=EMPTY' % base, n == {
            '75': 'DONE', '77': 'DONE', '78': 'STOP', '80': 'SKIP', '82': 'SKIP'} and txt in out
            and 'PLAN=EMPTY' in out, out + err)
    set_origin(e, 'dse6/p02-flag', base='dse6/p01-fixtures')
    rc, out, err = e.run()
    check('bases back: all DONE', set(nexts(out).values()) == {'DONE'}, out + err)


def t_merged_before_rename():
    print('a lower origin PR merged into main-5.0 before the rename (GitHub keeps that base): merged into main, then'
          ' onto the feature branch')
    e = Env('merged_before_rename')
    series(e)
    full_port(e)
    num = e.opr('dse6/p01-fixtures')['number']
    mc = e.squash_merge(num, into='main')
    # Its merge commit not in the history of origin main (a local commit, so that the ancestry test runs).
    side = e.ref(e.ori, 'dse6/p06-auth-index')
    set_origin(e, 'dse6/p01-fixtures', base='main-5.0', merge_commit=side)
    rc, out, err = e.run('--plan')
    check('merge commit not in origin main: 78 STOP, 80/82 SKIP, PLAN=EMPTY', nexts(out) == {
        '75': 'DONE', '77': 'DONE', '78': 'STOP', '80': 'SKIP', '82': 'SKIP'}
        and 'the origin PR #%d of dse6/p01-fixtures is merged into main-5.0, but its merge commit %s is not in the'
        ' history of origin main' % (num, side) in out and 'PLAN=EMPTY' in out, out + err)
    # Its merge commit not in the local repository, or none at all.
    for missing, shown in (('a' * 40, 'a' * 40), (None, '(none)')):
        set_origin(e, 'dse6/p01-fixtures', merge_commit=missing)
        rc, out, err = e.run('--plan')
        check('merge commit %s: 78 STOP, 80/82 SKIP' % shown, nexts(out).get('78') == 'STOP'
              and nexts(out).get('80') == 'SKIP' and 'is merged into main-5.0, but its merge commit %s is not in the'
              ' history of origin main' % shown in out and 'PLAN=EMPTY' in out, out + err)
    set_origin(e, 'dse6/p01-fixtures', merge_commit=mc)
    # Merged into main, which the feature branch (cut before) lacks: the owner rebases the feature branch first.
    rc, out, err = e.run('--plan')
    check('merged into main, not in the feature branch: 78 STOP, 80/82 SKIP', nexts(out) == {
        '75': 'DONE', '77': 'DONE', '78': 'STOP', '80': 'SKIP', '82': 'SKIP'}
        and 'is not in the history of %s: the owner rebases the feature branch onto main first' % FEAT in out
        and 'PLAN=EMPTY' in out, out + err)
    # The merged-commits guard sees it: #78 given base the feature branch on eolivelli while it holds P01's commits.
    e.load()
    e.eol_pr(78)['base'] = FEAT
    e.save()
    rc, out, err = e.run('--plan')
    check('78 on the feature branch with the commits of the merged P01: OWNER', nexts(out).get('78') == 'OWNER'
          and 'already merged' in out and nexts(out).get('80') == 'SKIP', out + err)
    e.load()
    e.eol_pr(78)['base'] = 'dse6/p01-fixtures'
    e.save()
    # The owner moves the eolivelli feature branch onto the newer main (no merge in it yet): the skill pushes it to
    # origin (a fast-forward to a commit of main) and rebases the stack onto it.
    e.g('fetch', '-q', 'ori')
    e.g('push', '-q', 'eol', 'ori/main:refs/heads/' + FEAT)
    rc, out, err = e.run('--plan')
    c = consent(out)
    check('merged into main-5.0 before the rename, feature branch moved onto main: FEAT_PUSH and RETARGET of 78/80/82',
          nexts(out) == {'75': 'DONE', '77': 'DONE', '78': 'RETARGET', '80': 'RETARGET', '82': 'RETARGET'}
          and re.search(r'^FEATURE %s .*\n(    .*\n)*?    NEXT    FEAT_PUSH:' % FEAT, out, re.M) is not None
          and 'retarget 1 stack(s) onto %s (3 PR(s)' % FEAT in c
          and "fast-forward origin %s to eolivelli's" % FEAT in c, out + err)
    rc, log = e.run_plan(out)
    check('plan ran, mirrored, P02 on the feature branch on both repositories, on the merge', rc == 0
          and 'PLAN_DONE' in log and mirrored(e, ['dse6/p02-flag', 'dse6/p04-nodes-import', 'dse6/p06-auth-index'])
          and e.opr('dse6/p02-flag')['base'] == FEAT and e.eol_pr(78)['base'] == FEAT
          and e.ref(e.ori, FEAT) == e.ref(e.ori, 'main') == mc
          and sh('git', '-C', e.ori, 'rev-parse', e.ref(e.ori, 'dse6/p02-flag') + '~1') == mc, log)
    rc, out, err = e.run()
    check('rerun: all DONE', set(nexts(out).values()) == {'DONE'}, out + err)


def t_stale_clone():
    print('a clone made before the rename: stale main and main-5.0 refs, local main and main-5.0 branches')
    e = Env('stale_clone')
    series(e)
    main = e.ref(e.eol, 'main')

    def git_repo(*a):
        return sh('git', '-C', e.repo, *a)
    # Before the rename main was the HCD 1.2 line and main-5.0 the HCD 2.0 one.
    git_repo('fetch', '-q', 'eolivelli', 'main-4.0:refs/remotes/eolivelli/main-4.0',
             'main:refs/remotes/eolivelli/main-5.0')
    git_repo('update-ref', 'refs/remotes/origin/main-5.0', main)
    for r in ('eolivelli', 'origin'):
        git_repo('update-ref', 'refs/remotes/%s/main' % r, e.line40)
    git_repo('branch', 'main', e.line40)
    git_repo('branch', 'main-5.0', main)
    for b in ('main', 'main-5.0'):
        git_repo('config', 'branch.%s.remote' % b, 'origin')
        git_repo('config', 'branch.%s.merge' % b, 'refs/heads/' + b)
    stale_refs = 'refs/heads/main refs/heads/main-5.0 refs/remotes/eolivelli/main-5.0 refs/remotes/origin/main-5.0'

    def stale():
        return git_repo('for-each-ref', '--format=%(refname) %(objectname)', *stale_refs.split())
    before = stale()
    rc, out, err = e.run()
    check('stale clone: the same status as a fresh one, no OLD_LAYOUT', rc == 0 and nexts(out) == {
        '75': 'ORIGIN_LABEL', '77': 'PORT+LABEL', '78': 'PORT+LABEL', '80': 'PORT+LABEL', '82': 'PORT+LABEL'}
        and 'OLD_LAYOUT' not in out + err, out + err)
    check('stale clone: eolivelli/main and origin/main now hold the new main',
          git_repo('rev-parse', 'refs/remotes/eolivelli/main', 'refs/remotes/origin/main') == main + '\n' + main)
    full_port(e)
    e.squash_merge(e.opr('dse6/p01-fixtures')['number'])
    rc, out, err = e.run('--plan')
    check('stale clone: RETARGET onto the feature branch', nexts(out).get('78') == 'RETARGET'
          and 'retarget 1 stack(s) onto %s (3 PR(s)' % FEAT in consent(out), out + err)
    rc, log = e.run_plan(out)
    check('stale clone: plan ran, mirrored, the eolivelli feature branch fast-forwarded', rc == 0
          and 'PLAN_DONE' in log and mirrored(e, ['dse6/p02-flag', 'dse6/p04-nodes-import', 'dse6/p06-auth-index'])
          and e.ref(e.eol, FEAT) == e.ref(e.ori, FEAT) and e.ref(e.eol, 'main-4.0') == e.line40, log)
    rc, out, err = e.run()
    check('stale clone: rerun all DONE', set(nexts(out).values()) == {'DONE'}, out + err)
    check('stale clone: the stale refs and local branches untouched, the checkout still on its branch',
          stale() == before and git_repo('symbolic-ref', '--short', 'HEAD') == 'work-checkout', stale())

def feat_next(out):
    """The NEXT of the feature branch's row of the status table, or None."""
    m = re.search(r'^FEATURE %s .*\n(?:    .*\n)*?    NEXT    (\S+?):' % FEAT, out, re.M)
    return m.group(1) if m else None


def step_no(out, text):
    """The number of the first plan step whose line contains text, or None."""
    for no, line in re.findall(r'^  (\d+)\. (.*)$', out, re.M):
        if text in line:
            return int(no)
    return None


def t_layout_bases():
    print('the layout of 2026-11-18: origin PRs on main moved to the feature branch by a base change, no close')
    e = Env('layout_bases')
    series(e)
    build_preview(e, ['dse6/p04-nodes-import', 'dse6/p06-auth-index'])
    e.eolpr(PREVIEW_PR, PREVIEW, FEAT, title='HCD-608: [PREVIEW] the server-side stacks merged')
    e.branch(DOCS, 'main', ['docs.md'])
    e.eolpr(int(DOCS_PR), DOCS, FEAT, title='HCD-608: [P39] DSE compatibility: operator documentation')
    # Ported before the layout: P01, the preview and P39 on main on origin (their eolivelli PRs already moved).
    for n, head, nf in ((9101, 'dse6/p01-fixtures', 77), (9102, PREVIEW, PREVIEW_PR), (9103, DOCS, int(DOCS_PR))):
        e.oripr(n, head, 'main', labels=('dse-to-hcd2',), title=e.eol_pr(nf)['title'])
    e.load()
    for n in (77, PREVIEW_PR, int(DOCS_PR)):
        e.eol_pr(n)['labels'].append('dse6-ported-to-origin')
    # The same (empty) description on both sides: only the bases are this scenario's (BODY: t_body_with_restack).
    e.eol_pr(77)['body'] = ''
    e.save()
    rc, out, err = e.run('--plan')
    n = nexts(out)
    check('the three origin PRs on main: BASE; the others PORT', n.get('77') == 'BASE'
          and n.get(str(PREVIEW_PR)) == 'BASE' and n.get(DOCS_PR) == 'BASE' and n.get('78') == 'PORT+LABEL'
          and feat_next(out) == 'FEAT_CREATE', out + err)
    c = consent(out)
    check('the consent: the branch created, 3 origin PRs moved from main by a base change',
          'create the branch %s on datastax/cassandra' % FEAT in c
          and 'move 3 origin PR(s) from main to %s (a base change, no close)' % FEAT in c and 'no force-push' in c, c)
    check('the feature branch is created before the first base change',
          step_no(out, 'FEAT_CREATE') is not None
          and step_no(out, 'FEAT_CREATE') < step_no(out, 'BASE: change the base'), out)
    rc, log = e.run_plan(out)
    check('plan ran', rc == 0 and 'PLAN_DONE' in log, log)
    st = e.load()
    got = {x['number']: (x['state'], x['base']) for x in st['origin']['prs'] if x['number'] in (9101, 9102, 9103)}
    heads = [x['head'] for x in st['origin']['prs']]
    check('the same origin PRs, open, now on the feature branch; no PR closed or opened again for them',
          got == {9101: ('open', FEAT), 9102: ('open', FEAT), 9103: ('open', FEAT)}
          and all(heads.count(h) == 1 for h in ('dse6/p01-fixtures', PREVIEW, DOCS)), str(got))
    check('the origin feature branch at the commit eolivelli has, a commit of main',
          e.ref(e.ori, FEAT) == e.ref(e.eol, FEAT) == e.ref(e.ori, 'main'))
    rc, out, err = e.run()
    check('rerun: all DONE, the feature branch too', set(nexts(out).values()) == {'DONE'} and feat_next(out) == 'DONE',
          out + err)
    # A PR of the series still on main on eolivelli: the owner retargets it there first.
    e.load()
    e.eol_pr(int(DOCS_PR))['base'] = 'main'
    e.save()
    rc, out, err = e.run('--plan')
    check('a series PR on main on eolivelli: OWNER with the retarget command, nothing planned for it',
          nexts(out).get(DOCS_PR) == 'OWNER'
          and 'gh pr edit %s --repo eolivelli/cassandra --base %s\n' % (DOCS_PR, FEAT) in out
          and 'PLAN=EMPTY' in out, out + err)
    e.load()
    e.eol_pr(int(DOCS_PR))['base'] = FEAT
    e.save()
    # A PR with base the integration branch: STOP.
    e.branch(INTEG, 'main', ['fint'])
    e.branch('dse6/p50-on-integration', INTEG, ['f50'])
    e.eolpr(150, 'dse6/p50-on-integration', INTEG)
    rc, out, err = e.run('--plan')
    check('a PR with base the integration branch: STOP, never pushed', nexts(out).get('150') == 'STOP'
          and "unexpected base '%s'" % INTEG in out and not e.ref(e.ori, 'dse6/p50-on-integration'), out + err)


def t_feat_direction():
    print('the feature branch: created from eolivelli, then origin leads; the refusals; a rebase with --feat-leader')
    e = Env('feat_direction')
    series(e)
    full_port(e)
    check('created on origin at the commit eolivelli has', e.ref(e.ori, FEAT) == e.ref(e.eol, FEAT))
    # A new PR on the feature branch, not ported yet: it needs the origin feature branch.
    e.branch('dse6/p03-dse-local-keyspaces', 'main', ['f03'])
    e.eolpr(79, 'dse6/p03-dse-local-keyspaces', FEAT)
    # Eolivelli gets a commit of its own on the feature branch: never pushed from there.
    base_feat = e.ref(e.eol, FEAT)
    e.checkout_remote('f', 'eol', FEAT)
    e.commit('fown', 'own\n', 'a commit made on eolivelli')
    e.g('push', '-q', 'eol', 'f:refs/heads/' + FEAT)
    rc, out, err = e.run('--plan')
    check('eolivelli ahead with its own commit: the feature branch STOP, the new PR on it SKIP, nothing planned',
          feat_next(out) == 'STOP' and 'this skill never pushes them from eolivelli/cassandra' in out
          and nexts(out).get('79') == 'SKIP' and 'it waits: the feature branch %s is STOP' % FEAT in out
          and 'PLAN=EMPTY' in out, out + err)
    # The owner moves the eolivelli feature branch onto a newer main instead (no merge yet): eolivelli may lead.
    e.checkout_remote('m', 'ori', 'main')
    e.commit('fmain1', 'main moves\n', 'a commit of main', author=OTHER)
    e.g('push', '-q', 'ori', 'm:refs/heads/main')
    e.g('push', '-q', 'eol', 'm:refs/heads/main')
    e.g('push', '-q', '-f', 'eol', 'm:refs/heads/' + FEAT)
    rc, out, err = e.run('--plan')
    check('eolivelli moved onto a newer main: FEAT_PUSH (no force), the new PR ported onto it in the same plan',
          feat_next(out) == 'FEAT_PUSH' and nexts(out).get('79') == 'PORT+LABEL'
          and "fast-forward origin %s to eolivelli's" % FEAT in consent(out) and 'no force-push' in consent(out),
          out + err)
    rc, log = e.run_plan(out)
    check('plan ran: origin fast-forwarded, P03 on it', rc == 0 and e.ref(e.ori, FEAT) == e.ref(e.ori, 'main')
          and (e.opr('dse6/p03-dse-local-keyspaces') or {}).get('base') == FEAT, log)
    # --feat-leader without a divergence: refused.
    rc, out, err = e.run('--plan', '--feat-leader', 'eolivelli')
    check('--feat-leader with nothing diverged: the feature branch STOP', feat_next(out) == 'STOP'
          and 'has not diverged' in out, out + err)
    rc, out, err = e.run('--check', '79', '--feat-leader', 'origin')
    check('--feat-leader with --check: usage error', rc == 2 and 'Usage:' in err, out + err)
    # A merge on origin (P00), and the owner rebases eolivelli's feature branch onto a newer main without it.
    mc = e.squash_merge(2733)
    e.checkout_remote('m', 'ori', 'main')
    e.commit('fmain2', 'main moves again\n', 'another commit of main', author=OTHER)
    e.g('push', '-q', 'ori', 'm:refs/heads/main')
    e.g('push', '-q', 'eol', 'm:refs/heads/main')
    e.g('push', '-q', '-f', 'eol', 'm:refs/heads/' + FEAT)
    origin_feat = e.ref(e.ori, FEAT)
    rc, out, err = e.run('--plan')
    check('diverged without --feat-leader: STOP naming the option', feat_next(out) == 'STOP'
          and '--feat-leader eolivelli or origin' in out and e.ref(e.ori, FEAT) == origin_feat, out + err)
    rc, out, err = e.run('--plan', '--feat-leader', 'eolivelli')
    check('--feat-leader eolivelli, but the merge is missing there: STOP', feat_next(out) == 'STOP'
          and 'a merge on one side is missing on the other' in out, out + err)
    # Done right: the merge replayed onto the newer main on eolivelli.
    e.g('cherry-pick', mc)
    e.g('push', '-q', '-f', 'eol', 'm:refs/heads/' + FEAT)
    rebased = e.ref(e.eol, FEAT)
    e.branch('dse6/p08-new', 'main', ['f08n'])
    e.eolpr(84, 'dse6/p08-new', FEAT)
    rc, out, err = e.run('--plan', '--feat-leader', 'eolivelli')
    c = consent(out)
    check('--feat-leader eolivelli on a real rebase: FEAT_FORCE_ORIGIN with lease; a PR needing it waits',
          (feat_next(out) or '').startswith('FEAT_FORCE_ORIGIN')
          and '1 force-push(es) with lease: origin %s (rebased, eolivelli leads)' % FEAT in c
          and nexts(out).get('84') == 'SKIP' and 'this plan force-pushes the rebased' in out, out + err)
    rc, log = e.run_plan(out)
    check('plan ran: origin feature branch on the rebased commit', rc == 0 and e.ref(e.ori, FEAT) == rebased, log)
    rc, out, err = e.run('--plan')
    check('then, without the option: the feature branch DONE, the waiting PR ported',
          feat_next(out) == 'DONE' and nexts(out).get('84') == 'PORT+LABEL', out + err)
    full_port(e)
    # The other way: the owner rebases the feature branch on origin, onto a newer main, and says origin leads.
    e.checkout_remote('m', 'ori', 'main')
    e.commit('fmain3', 'main moves a third time\n', 'a third commit of main', author=OTHER)
    e.g('push', '-q', 'ori', 'm:refs/heads/main')
    e.g('cherry-pick', mc)
    e.g('push', '-q', '-f', 'ori', 'm:refs/heads/' + FEAT)
    rebased = e.ref(e.ori, FEAT)
    rc, out, err = e.run('--plan', '--feat-leader', 'origin')
    check('--feat-leader origin: FEAT_FORCE_EOL with lease', feat_next(out) == 'FEAT_FORCE_EOL'
          and 'eolivelli %s (rebased, origin leads)' % FEAT in consent(out), out + err)
    rc, log = e.run_plan(out)
    check('plan ran: eolivelli feature branch on origin\'s rebased commit', rc == 0 and e.ref(e.eol, FEAT) == rebased,
          log)
    # A merge on origin after that: eolivelli follows by fast-forward.
    e.squash_merge(e.opr('dse6/p08-new')['number'])
    rc, out, err = e.run('--plan')
    check('a merge on origin: FEAT_FF of eolivelli', (feat_next(out) or '').startswith('FEAT_FF'), out + err)
    rc, log = e.run_plan(out)
    check('plan ran: eolivelli equals origin', rc == 0 and e.ref(e.eol, FEAT) == e.ref(e.ori, FEAT), log)


def t_feat_create_guards():
    print('the feature branch: missing on eolivelli, or not a commit of origin main: STOP, nothing created')
    e = Env('feat_create_guards')
    series(e)
    e.g('push', '-q', 'eol', ':refs/heads/' + FEAT)
    rc, out, err = e.run('--plan')
    check('missing on eolivelli: STOP; the PRs on it STOP (no base) or SKIP; nothing created',
          feat_next(out) == 'STOP' and 'does not exist on eolivelli/cassandra' in out
          and nexts(out).get('77') == 'STOP' and not e.ref(e.ori, FEAT), out + err)
    rc, out, err = e.run('--plan', compact=True)
    check('compact: the feature branch\'s STOP with its text and section',
          re.search(r'^FEATURE %s: STOP: .*does not exist on eolivelli/cassandra.* \(see REFERENCE\.md#stop-feature\)$'
                    % FEAT, out, re.M) is not None, out + err)
    e.checkout_remote('f', 'eol', 'main')
    e.commit('fown', 'own\n', 'not on main')
    e.g('push', '-q', 'eol', 'f:refs/heads/' + FEAT)
    rc, out, err = e.run('--plan')
    check('not a commit of origin main: STOP, the PRs on it SKIP, never created on origin',
          feat_next(out) == 'STOP' and 'would publish new commits' in out and nexts(out).get('77') == 'SKIP'
          and 'PLAN=EMPTY' not in out and not re.search(r'^  \d+\. .*(FEAT_CREATE|#77 PORT)', out, re.M), out + err)
    rc, out2, err = e.run('--plan', compact=True)
    check('compact: #77 waits for the feature branch; the PRs above it grouped under what #77 waits for',
          re.search(r'^SKIP 1 \(it waits: the feature branch %s is STOP \(its row\); see REFERENCE\.md#skip\): #77$'
                    % FEAT, out2, re.M) is not None
          and re.search(r'^SKIP 3 \(above #77, which waits: the feature branch %s is STOP \(its row\); '
                        r'see REFERENCE\.md#skip\): #78 #80 #82$' % FEAT, out2, re.M) is not None, out2 + err)
    rc, log = e.run_plan(out)
    check('the plan of the other PRs ran; no feature branch on origin', rc == 0 and not e.ref(e.ori, FEAT), log)


def t_feat_pr():
    print('the feature branch\'s PR against main: not possible while level with main, opened after the first merge')
    e = Env('feat_pr')
    series(e)
    full_port(e)
    rc, out, err = e.run()
    check('level with main: DONE, not yet possible, no PR', feat_next(out) == 'DONE'
          and 'not yet possible, level with main' in out, out + err)
    st = e.load()
    check('no PR of the feature branch on either repository', not [x for x in st['eol']['prs'] if x['head'] == FEAT]
          and not [x for x in st['origin']['prs'] if x['head'] == FEAT])
    # main moves on origin (eolivelli main left behind), then the first merge into the feature branch.
    e.checkout_remote('m', 'ori', 'main')
    e.commit('fmain', 'main moves\n', 'a commit of main', author=OTHER)
    e.g('push', '-q', 'ori', 'm:refs/heads/main')
    e.squash_merge(e.opr('dse6/p01-fixtures')['number'])
    rc, out, err = e.run('--plan')
    c = consent(out)
    check('after the first merge: FEAT_FF, both PRs opened, eolivelli main fast-forwarded, labels',
          feat_next(out) == 'FEAT_FF+FEAT_ORIGIN_PR+MAIN_FF+FEAT_PR+LABEL' and nexts(out).get('78') == 'RETARGET'
          and 'open the PR of %s against main on datastax/cassandra (draft, label dse-to-hcd2)' % FEAT in c
          and 'open the PR of %s against main on eolivelli/cassandra (draft, label dse6-split)' % FEAT in c
          and 'fast-forward eolivelli main to origin main (no force)' in c, out + err)
    check('the feature branch steps before the RETARGET pushes, its PRs after the PRs',
          step_no(out, 'FEAT_FF') < step_no(out, 'RETARGET: push the rebased branches to eolivelli')
          and step_no(out, 'FEAT_ORIGIN_PR') > step_no(out, '#82'), out)
    rc, log = e.run_plan(out)
    check('plan ran', rc == 0 and 'PLAN_DONE' in log and 'EOLIVELLI_PR_CREATED %s #' % FEAT in log, log)
    st = e.load()
    ep = [x for x in st['eol']['prs'] if x['head'] == FEAT]
    op = [x for x in st['origin']['prs'] if x['head'] == FEAT]
    title = 'HCD-608: DSE 6.8/6.9 and DSE 5.1 to HCD 2.0 in-place upgrade'
    check('eolivelli PR: one, draft, base main, the title, labels dse6-split and dse6-ported-to-origin, link comment',
          len(ep) == 1 and ep[0]['draft'] and ep[0]['base'] == 'main' and ep[0]['title'] == title
          and set(ep[0]['labels']) == {'dse6-split', 'dse6-ported-to-origin'} and op
          and ep[0].get('comments') == ['Ported to datastax/cassandra: https://github.com/datastax/cassandra/pull/%d'
                                        % op[0]['number']], str(ep))
    body = op[0]['body'] if op else ''
    check('origin PR: one, draft, base main, the title, label dse-to-hcd2, a public body',
          len(op) == 1 and op[0]['draft'] and op[0]['base'] == 'main' and op[0]['title'] == title
          and op[0]['labels'] == ['dse-to-hcd2'] and 'HCD-608' in body
          and not re.search(r'eolivelli|dse-to-cc5|#\d|\blab\b|\bBob\b', body), str(op))
    check('eolivelli main and feature branch equal origin\'s', e.ref(e.eol, 'main') == e.ref(e.ori, 'main')
          and e.ref(e.eol, FEAT) == e.ref(e.ori, FEAT))
    rc, out, err = e.run()
    check('rerun: all DONE, the feature row shows both PRs', set(nexts(out).values()) == {'DONE'}
          and feat_next(out) == 'DONE' and 'ahead of main' in out
          and 'PR      eolivelli #%d base main draft; origin #%d open, base main' % (ep[0]['number'], op[0]['number'])
          in out, out + err)


def t_integration():
    print('the integration branch: mirrored with a draft PR on main, force-pushed when regenerated, never retargeted')
    e = Env('integration')
    # A source tree in main, which the integration branch changes (its top-level entries are what it may change).
    os.makedirs(os.path.join(e.w, 'src'))
    e.commit('src/keep', 'source\n', 'a source tree')
    for remote, branch in (('eol', 'main'), ('ori', 'main'), ('eol', FEAT)):
        e.g('push', '-q', '-f', remote, 'main:refs/heads/' + branch)
    series(e)
    full_port(e)
    e.branch(INTEG, 'main', ['src/i1', 'src/i2'])
    e.eolpr(140, INTEG, 'main', title='HCD-608: [INTEGRATION] every patch of the series', body='All of it; see #77.')
    rc, out, err = e.run('--plan')
    check('the integration PR: PORT+LABEL with base main', nexts(out).get('140') == 'PORT+LABEL'
          and 'open a draft PR with base main and label dse-to-hcd2' in out, out + err)
    rc, log = e.run_plan(out)
    p = e.opr(INTEG) or {}
    check('plan ran: origin PR on main, draft, label, same title, body references rewritten', rc == 0
          and mirrored(e, [INTEG]) and p.get('base') == 'main' and p.get('draft') and p.get('labels') == ['dse-to-hcd2']
          and p.get('title') == 'HCD-608: [INTEGRATION] every patch of the series'
          and 'see #%d.' % e.opr('dse6/p01-fixtures')['number'] in p.get('body', ''), log + str(p))
    # Regenerated: a new history, force-pushed on eolivelli.
    e.branch(INTEG, 'main', ['src/i1', 'src/i3'])
    rc, out, err = e.run('--plan')
    check('regenerated: RESTACK with a lease', nexts(out).get('140') == 'RESTACK'
          and '1 force-push(es) with lease: origin %s' % INTEG in consent(out), out + err)
    rc, log = e.run_plan(out)
    check('plan ran, mirrored', rc == 0 and mirrored(e, [INTEG]), log)
    # A lower PR of the series merged: the RETARGET leaves the integration branch alone.
    e.squash_merge(e.opr('dse6/p01-fixtures')['number'])
    before = (e.ref(e.eol, INTEG), e.ref(e.ori, INTEG), e.opr(INTEG)['base'])
    rc, out, err = e.run('--plan')
    check('P01 merged: P02 RETARGET, the integration PR DONE', nexts(out).get('78') == 'RETARGET'
          and nexts(out).get('140') == 'DONE', out + err)
    rc, log = e.run_plan(out)
    check('plan ran, the integration branch and its base untouched', rc == 0
          and before == (e.ref(e.eol, INTEG), e.ref(e.ori, INTEG), e.opr(INTEG)['base']), log)
    # Its guards: never retargeted, a draft, never merged, none of the project's own files.
    for what, change, text in (
            ('origin base changed', lambda: set_origin(e, INTEG, base=FEAT), 'it is never retargeted'),
            ('not a draft', lambda: e.load() and (e.eol_pr(140).update(draft=False), e.save()), 'must be a draft'),
            ('origin PR merged', lambda: set_origin(e, INTEG, state='merged', merged_at='2026-11-18T10:00:00Z',
                                                    head_sha=e.ref(e.ori, INTEG)), 'it is never merged')):
        st = e.load()
        change()
        rc, out, err = e.run('--plan')
        check('integration PR, %s: STOP' % what, nexts(out).get('140') == 'STOP' and text in out, out + err)
        e.st = st
        e.save()
    e.checkout_remote('i', 'eol', INTEG)
    os.makedirs(os.path.join(e.w, '.bob/skills/x'))
    e.commit('.bob/skills/x/SKILL.md', 'private\n', 'a private file')
    e.g('push', '-q', 'eol', 'i:refs/heads/' + INTEG)
    pushed = e.ref(e.ori, INTEG)
    rc, out, err = e.run('--plan')
    check('a project file in the integration branch: STOP, not pushed', nexts(out).get('140') == 'STOP'
          and 'the integration branch changes .bob/skills/x/SKILL.md' in out, out + err)
    if 'RUN=' in out:
        e.run_plan(out)
    check('origin integration branch unchanged', e.ref(e.ori, INTEG) == pushed)
    clean = sh('git', '-C', e.eol, 'rev-parse', 'refs/heads/%s~1' % INTEG)
    for what, path in (('a file at the top level not in main', 'AGENTS.md'),
                       ('a plan note of the project', 'docs/dse-to-cc5/plan/notes.md'),
                       ('the lab submodule', 'docs/dse-to-cc5/lab')):
        e.g('fetch', '-q', 'eol')
        e.g('checkout', '-q', '-B', 'i', clean)
        if path.endswith('lab'):
            e.g('update-index', '--add', '--cacheinfo', '160000,%s,%s' % (clean, path))
            e.g('commit', '-q', '-m', 'a submodule')
        else:
            os.makedirs(os.path.dirname(os.path.join(e.w, path)), exist_ok=True)
            e.commit(path, 'private\n', 'a private file')
        e.g('push', '-q', '-f', 'eol', 'i:refs/heads/' + INTEG)
        rc, out, err = e.run('--plan')
        check('%s in the integration branch: STOP' % what, nexts(out).get('140') == 'STOP'
              and 'the integration branch changes %s' % path in out, out + err)
    # A reader document is fine.
    e.g('checkout', '-q', '-B', 'i', clean)
    os.makedirs(os.path.join(e.w, 'docs/dse-to-cc5'), exist_ok=True)
    e.commit('docs/dse-to-cc5/RUNBOOK.md', 'the runbook\n', 'the runbook')
    e.g('push', '-q', '-f', 'eol', 'i:refs/heads/' + INTEG)
    rc, out, err = e.run('--plan')
    check('a reader document in the integration branch: UPDATE', nexts(out).get('140') == 'UPDATE', out + err)


def t_private_guard():
    print('the dse-to-cc5* branches never go to datastax/cassandra: STOP, and the plan script refuses them')
    e = Env('private_guard')
    series(e)
    e.branch('dse-to-cc5-integration', 'main', ['p1'])
    e.eolpr(160, 'dse-to-cc5-integration', FEAT)
    e.branch('dse6/p60-on-private', 'dse-to-cc5-integration', ['p60'])
    e.eolpr(161, 'dse6/p60-on-private', 'dse-to-cc5-integration')
    e.branch('dse6/p62-body', 'main', ['f62'])
    e.eolpr(162, 'dse6/p62-body', FEAT, body='Tested on `dse-to-cc5-integration` first.')
    rc, out, err = e.run('--plan')
    n = nexts(out)
    check('a PR with head or base dse-to-cc5*, or a body naming one: STOP, said so; the others planned',
          n.get('160') == 'STOP' and n.get('161') == 'STOP' and n.get('162') == 'STOP'
          and "head dse-to-cc5-integration is one of the project's own branches" in out
          and "base dse-to-cc5-integration is one of the project's own branches" in out
          and "its title or body names one of the project's own branches" in out
          and n.get('77') == 'PORT+LABEL', out + err)
    rc, log = e.run_plan(out)
    private = [x for x in sh('git', '-C', e.ori, 'for-each-ref', '--format=%(refname)').splitlines()
               if 'dse-to-cc5' in x]
    check('plan ran; no dse-to-cc5* ref on origin, no origin PR on one', rc == 0 and not private
          and not [x for x in e.load()['origin']['prs'] if 'dse-to-cc5' in x['head'] + x['base']], log)
    # The plan script's own guard: a push and a PR naming such a branch fail before anything is written.
    e.branch('dse6/p07-view-sstables', 'dse6/p02-flag', ['f07'])
    for body in ('Built on `eolivelli/dse-to-cc5-integration`.', 'See origin/dse-to-cc5-split-fixes',
                 'https://github.com/eolivelli/cassandra/tree/dse-to-cc5-integration', 'From the branch dse-to-cc5.'):
        e.load()
        e.eol_pr(162)['body'] = body
        e.save()
        rc, out, err = e.run('--plan')
        check('a body naming a project branch as %r: STOP' % body, nexts(out).get('162') == 'STOP', out + err)
    # A long body with the name in its first line (no early exit of a pipe may hide it).
    e.load()
    e.eol_pr(162)['body'] = 'Tested on dse-to-cc5-integration.\n' + 'x' * 300000
    e.save()
    rc, out, err = e.run('--plan')
    check('a long body naming a project branch in its first line: STOP', nexts(out).get('162') == 'STOP', out + err)
    # A commit message that names one.
    e.branch('dse6/p63-message', 'main', ['f63'], trailer='\n\nTested on dse-to-cc5-integration first.')
    e.eolpr(163, 'dse6/p63-message', FEAT)
    rc, out, err = e.run('--plan')
    check('a commit message naming a project branch: STOP', nexts(out).get('163') == 'STOP'
          and 'a commit message of #163 names one of the project\'s own branches' in out, out + err)
    e.eolpr(83, 'dse6/p07-view-sstables', 'dse6/p02-flag', body='The documents are under docs/dse-to-cc5/ already.')
    rc, out, err = e.run('--plan')
    check('a body naming the documents\' path only: PORT', nexts(out).get('83') == 'PORT+LABEL', out + err)
    # The body changed after the plan was made: the plan script checks it again (its lease) before anything of #83 is
    # written.
    e.load()
    e.eol_pr(83)['body'] = 'Now built from dse-to-cc5-integration.'
    e.save()
    prs = len(e.load()['origin']['prs'])
    rc, log = e.run_plan(out)
    check('the plan script refuses a body changed after the plan, before the push of #83', rc == 1
          and re.search(r'STEP_FAIL \d+\. #83 PORT: .*LEASE: the title or the description of eolivelli/cassandra#83 '
                        r'changed since the plan was made', log) is not None
          and len(e.load()['origin']['prs']) == prs and e.ref(e.ori, 'dse6/p07-view-sstables') is None, log)
    e.load()
    e.eol_pr(83)['body'] = 'The documents are under docs/dse-to-cc5/ already.'
    e.save()
    for what, old, new in (('push', ':refs/heads/dse6/p07-view-sstables', ':refs/heads/dse-to-cc5-x'),
                           ('PR base', '--base dse6/p02-flag ', '--base dse-to-cc5 ')):
        rc, out, err = e.run('--plan')
        edit_plan(e.plan_path(out), old, new)
        prs = len(e.load()['origin']['prs'])
        rc, log = e.run_plan(out)
        private = [x for x in sh('git', '-C', e.ori, 'for-each-ref', '--format=%(refname)').splitlines()
                   if 'dse-to-cc5' in x]
        check('the plan script refuses a %s to a dse-to-cc5* branch' % what, rc == 1
              and re.search(r'STEP_FAIL \d+\. #83 PORT: ', log) is not None
              and re.search(r'^(STEP_FAIL .*: )?PRIVATE: dse-to-cc5', log, re.M) is not None and not private
              and len(e.load()['origin']['prs']) == prs, log)
    # The refusal inside the $(...) of gh pr create, compact: one STEP_FAIL with the reason, not two.
    rc, out, err = e.run('--plan')
    edit_plan(e.plan_path(out), '--base dse6/p02-flag ', '--base dse-to-cc5 ')
    rc, log = e.run_plan(out, verbose=False)
    lines = log.splitlines()
    check('compact: the refusal inside a subshell reported once, with its reason and section', rc == 1
          and len(lines) == 3 and re.match(r'STEP_FAIL \d+\. #83 PORT: .*: PRIVATE: dse-to-cc5 is one of the '
                                           r'project\'s own branches .*\(see REFERENCE\.md#step-fail-private\)$',
                                           lines[1])
          is not None and lines[2].startswith('PLAN_STOPPED '), log)


def t_feat_pr_stop():
    print('the feature branch\'s PR on datastax by someone else: its row STOP, the branch still followed by the plan')
    e = Env('feat_pr_stop')
    series(e)
    full_port(e)
    e.squash_merge(e.opr('dse6/p01-fixtures')['number'])
    e.load()
    e.st['origin']['prs'].append({'number': 9900, 'head': FEAT, 'base': 'main', 'state': 'open', 'title': 'theirs',
                                  'labels': [], 'author': 'someoneelse', 'head_sha': e.ref(e.ori, FEAT)})
    e.save()
    rc, out, err = e.run('--plan')
    c = consent(out)
    check('row STOP for its PR, the stack RETARGET, the fast-forward of the branch in the plan',
          feat_next(out) == 'STOP' and 'is by someoneelse' in out and nexts(out).get('78') == 'RETARGET'
          and "fast-forward eolivelli %s to origin's" % FEAT in c
          and 'not touched: the PRs of %s against main STOP' % FEAT in c and 'FEAT_PR' not in out.split('PLAN=')[1],
          out + err)
    rc, log = e.run_plan(out)
    check('plan ran: eolivelli follows origin, the stack on the feature branch (its PR by someone else)', rc == 0
          and e.ref(e.eol, FEAT) == e.ref(e.ori, FEAT) and e.load() and e.eol_pr(78)['base'] == FEAT, log)


def t_feat_main_ahead():
    print('eolivelli main with a commit of its own: the feature branch\'s eolivelli PR cannot be opened, the rest'
          ' goes on')
    e = Env('feat_main_ahead')
    series(e)
    full_port(e)
    e.checkout_remote('m', 'eol', 'main')
    e.commit('fmine', 'mine\n', 'a commit on eolivelli main only')
    e.g('push', '-q', 'eol', 'm:refs/heads/main')
    e.squash_merge(e.opr('dse6/p01-fixtures')['number'])
    rc, out, err = e.run('--plan')
    plan = out.split('PLAN=')[1] if 'PLAN=' in out else ''
    check('row STOP for its eolivelli PR, FEAT_FF kept, the stack RETARGET, no PR step of the row',
          feat_next(out) == 'STOP' and 'cannot be opened: eolivelli main has commits that origin main lacks' in out
          and 'still run in a sync all' in out and nexts(out).get('78') == 'RETARGET' and 'FEAT_FF' in plan
          and 'FEAT_PR' not in plan and 'FEAT_ORIGIN_PR' not in plan, out + err)
    rc, log = e.run_plan(out)
    e.load()
    check('plan ran to the end: the stack on the feature branch on both repositories', rc == 0 and 'PLAN_DONE' in log
          and e.ref(e.eol, FEAT) == e.ref(e.ori, FEAT) and e.eol_pr(78)['base'] == FEAT
          and e.opr('dse6/p02-flag')['base'] == FEAT, log)


def t_feat_rebase_stale():
    print('after a rebase of the feature branch, a PR on it still holding the old squash: OWNER; a force-only consent')
    e = Env('feat_rebase_stale')
    series(e)
    full_port(e)
    mc = e.squash_merge(e.opr('dse6/p01-fixtures')['number'])
    full_port(e)
    check('P02 on the feature branch, on the squash', e.load() and e.eol_pr(78)['base'] == FEAT
          and sh('git', '-C', e.ori, 'rev-parse', e.ref(e.ori, 'dse6/p02-flag') + '~1') == mc)
    # main moves; the owner rebases the feature branch onto it on eolivelli (the squash replayed) and says so.
    e.checkout_remote('m', 'ori', 'main')
    e.commit('fmain', 'main moves\n', 'a commit of main', author=OTHER)
    e.g('push', '-q', 'ori', 'm:refs/heads/main')
    e.g('push', '-q', 'eol', 'm:refs/heads/main')
    e.g('cherry-pick', mc)
    e.g('push', '-q', '-f', 'eol', 'm:refs/heads/' + FEAT)
    rc, out, err = e.run('--plan', '--feat-leader', 'eolivelli')
    c = consent(out)
    check('the force alone, its consent whole; P02 OWNER (it holds the old squash)',
          feat_next(out) == 'FEAT_FORCE_ORIGIN' and nexts(out).get('78') == 'OWNER'
          and 'is already in %s under another SHA' % FEAT in out
          and re.match(r'Run sync plan \S+ on no PR and the feature branch %s: force-push eolivelli\'s rebased %s '
                       r'\w+ to datastax/cassandra \(eolivelli leads\); 1 force-push\(es\) with lease: origin %s '
                       r'\(rebased, eolivelli leads\); not touched: #78 OWNER' % (FEAT, FEAT, FEAT), c) is not None, c)
    rc, log = e.run_plan(out)
    rc2, out, err = e.run()
    check('plan ran; P02 still OWNER until the owner restacks it, with the owner steps', rc == 0
          and e.ref(e.ori, FEAT) == e.ref(e.eol, FEAT) and nexts(out).get('78') == 'OWNER'
          and 'git rebase --onto eolivelli/%s' % FEAT in out, log + out)


def t_integration_main():
    print('the integration branch built on a newer origin main than eolivelli\'s: STOP, then MAIN_FF, then PORT')
    e = Env('integration_main')
    series(e)
    full_port(e)
    # main moves twice on origin only; the integration branch is built on the first of the two commits.
    e.checkout_remote('m', 'ori', 'main')
    c1 = e.commit('fmain1', 'one\n', 'a commit of main', author=OTHER)
    e.commit('fmain2', 'two\n', 'another commit of main', author=OTHER)
    e.g('push', '-q', 'ori', 'm:refs/heads/main')
    e.g('checkout', '-q', '-B', 'i', c1)
    e.commit('base.txt', 'integration\n', 'every patch')
    e.g('push', '-q', '-f', 'eol', 'i:refs/heads/' + INTEG)
    e.eolpr(140, INTEG, 'main', title='HCD-608: [INTEGRATION] every patch of the series')
    # The feature branch's origin PR by someone else: its row stops for its PRs, the main step must still run.
    e.load()
    e.st['origin']['prs'].append({'number': 9900, 'head': FEAT, 'base': 'main', 'state': 'open', 'title': 'theirs',
                                  'labels': [], 'author': 'someoneelse', 'head_sha': e.ref(e.ori, FEAT)})
    e.save()
    rc, out, err = e.run('--plan')
    check('built on a newer main (not the newest): the integration PR STOP saying so, MAIN_FF in the plan',
          nexts(out).get('140') == 'STOP' and 'eolivelli main is behind origin main, on which the integration branch'
          in out and feat_next(out) == 'STOP' and step_no(out, 'MAIN_FF') is not None
          and 'fast-forward eolivelli main to origin main (no force)' in consent(out), out + err)
    rc, log = e.run_plan(out)
    check('plan ran: eolivelli main equals origin main', rc == 0 and e.ref(e.eol, 'main') == e.ref(e.ori, 'main'), log)
    rc, out, err = e.run('--plan')
    check('then the integration PR is ported, author OK with its one commit', nexts(out).get('140') == 'PORT+LABEL'
          and re.search(r'^#140 .*\n    branch  .*\n    author  OK \(1 commit\(s\)\)', out, re.M) is not None,
          out + err)


def t_preview_after_merge():
    print('a single-commit PR merged into the preview squash-merged into the feature branch: the preview stays synced')
    e = Env('preview_after_merge')
    series(e)
    build_preview(e, ['dse6/p00-dtest-instance-stop', 'dse6/p04-nodes-import', 'dse6/p06-auth-index'])
    e.eolpr(PREVIEW_PR, PREVIEW, FEAT, title='HCD-608: [PREVIEW] the server-side stacks merged')
    e.branch('dse6/p22-preflight', 'preview', ['f22'])
    e.eolpr(P22_PR, 'dse6/p22-preflight', PREVIEW)
    full_port(e)
    e.squash_merge(2733)
    rc, out, err = e.run('--plan')
    n = nexts(out)
    check('the preview and P22 not stopped by the squash of P00 (the preview is rebuilt, not rebased)',
          n.get(str(PREVIEW_PR)) not in ('OWNER', 'STOP', 'SKIP')
          and n.get(str(P22_PR)) not in ('OWNER', 'STOP', 'SKIP'),
          out + err)
    rc, log = e.run_plan(out)
    rc2, out, err = e.run()
    n = nexts(out)
    check('after the plan: the preview and P22 DONE', rc == 0 and n.get(str(PREVIEW_PR)) == 'DONE'
          and n.get(str(P22_PR)) == 'DONE', log + out)


def t_merged_into_parent():
    print('an origin PR merged into its parent branch, not the feature branch: no RESTACK of the parent; the re-land')
    e = Env('merged_into_parent')
    series(e)
    e.branch('dse6/p07-view-sstables', 'dse6/p04-nodes-import', ['f07'])
    e.eolpr(83, 'dse6/p07-view-sstables', 'dse6/p04-nodes-import')
    full_port(e)
    p02 = e.ref(e.eol, 'dse6/p02-flag')
    p04 = e.ref(e.eol, 'dse6/p04-nodes-import')
    n04 = e.opr('dse6/p04-nodes-import')['number']
    # P04's origin PR merged while its base was its parent's branch, the branch deleted; GitHub retargets the PR above
    mc = e.squash_merge(n04, delete_branch=True, into='dse6/p02-flag')
    set_origin(e, 'dse6/p07-view-sstables', base='dse6/p02-flag')
    rc, out, err = e.run('--plan')
    n = nexts(out)
    check('78 STOP: its origin branch holds the merge of a PR merged into it, so no RESTACK', n.get('78') == 'STOP'
          and 'a force-push would drop' in out and '#%d (dse6/p04-nodes-import)' % n04 in out, out + err)
    check('80 STOP (merged into its parent branch, its squash in no feature branch), 83 STOP, 82 SKIP, 77 DONE',
          n.get('80') == 'STOP' and 'is merged into dse6/p02-flag, not %s: its squash is in no feature branch' % FEAT
          in out and n.get('83') == 'STOP' and n.get('77') == 'DONE' and n.get('82') == 'SKIP', out + err)
    check('nothing to run: PLAN=EMPTY', 'PLAN=EMPTY' in out and not re.search(r'^RUN=bash ', out, re.M), out + err)
    check('origin dse6/p02-flag still holds the merge', e.ref(e.ori, 'dse6/p02-flag') == mc)

    # The re-land on eolivelli: P04 under a new branch with a new fork PR, which keeps the old title, the PR above
    # retargeted to it, the old fork PR closed (its branch kept). Origin dse6/p02-flag still holds the merge.
    e.g('fetch', '-q', 'eol')
    e.g('push', '-q', 'eol', '%s:refs/heads/dse6/p04b-nodes-import' % p04)
    e.eolpr(90, 'dse6/p04b-nodes-import', 'dse6/p02-flag', title='title of dse6/p04-nodes-import')
    e.load()
    e.eol_pr(80)['state'] = 'CLOSED'
    e.eol_pr(83)['base'] = 'dse6/p04b-nodes-import'
    e.save()
    rc, out, err = e.run('--plan')
    n = nexts(out)
    check('re-landed, the merge still on origin: 78 STOP (found on origin, the fork PR closed), 90 and 83 SKIP',
          '80' not in n and n.get('78') == 'STOP' and 'a force-push would drop' in out and n.get('90') == 'SKIP'
          and n.get('83') == 'SKIP' and 'PLAN=EMPTY' in out, out + err)

    # The owner drops the merge from origin dse6/p02-flag (back at the eolivelli head).
    e.g('push', '-q', '-f', 'ori', '%s:refs/heads/dse6/p02-flag' % p02)
    rc, out, err = e.run('--plan')
    n = nexts(out)
    check('then: the closed fork PR absent, the parent DONE, the new PR (old title) PORT+LABEL, the PR above BASE',
          '80' not in n and n.get('78') == 'DONE' and n.get('90') == 'PORT+LABEL' and n.get('83') == 'BASE'
          and n.get('82') == 'DONE' and 'STOP' not in n.values(), out + err)
    rc, log = e.run_plan(out)
    check('the plan ran', rc == 0 and 'PLAN_DONE' in log, log)
    o90 = e.opr('dse6/p04b-nodes-import')
    check('P04 re-landed on origin with base P02 and the label, the PR above on it',
          o90 is not None and o90['base'] == 'dse6/p02-flag' and o90['labels'] == ['dse-to-hcd2']
          and e.opr('dse6/p07-view-sstables')['base'] == 'dse6/p04b-nodes-import'
          and e.ref(e.ori, 'dse6/p04b-nodes-import') == p04, str(o90))
    rc, out, err = e.run()
    check('rerun: all DONE', set(nexts(out).values()) == {'DONE'} and '80' not in nexts(out), out + err)


def t_merged_into_parent_retarget():
    print('a RETARGET of a stack whose parent branch holds the merge of a PR merged into it: STOP, nothing pushed')
    e = Env('merged_into_parent_retarget')
    series(e)
    full_port(e)
    n04 = e.opr('dse6/p04-nodes-import')['number']
    mc = e.squash_merge(n04, delete_branch=True, into='dse6/p02-flag')
    e.load()
    e.eol_pr(80)['state'] = 'CLOSED'
    e.save()
    e.squash_merge(e.opr('dse6/p01-fixtures')['number'])
    rc, out, err = e.run('--plan')
    n = nexts(out)
    check('78 STOP instead of RETARGET (the merge of P04 in origin dse6/p02-flag), 82 SKIP', n.get('78') == 'STOP'
          and 'a force-push would drop' in out and '#%d (dse6/p04-nodes-import)' % n04 in out
          and n.get('82') == 'SKIP' and 'RETARGET' not in n.values(), out + err)
    if re.search(r'^RUN=bash ', out, re.M):
        rc, log = e.run_plan(out)
        check('the plan of the rest ran', rc == 0 and 'PLAN_DONE' in log, log)
    check('origin dse6/p02-flag still holds the merge', e.ref(e.ori, 'dse6/p02-flag') == mc)


def watch_heads_in_bases(e):
    """A hook of the origin repository: after every push, an open origin PR whose head is in its base (which GitHub
    would mark merged, or show without commits) is written to the returned file. Run by hand, it checks the state after
    the last base change too."""
    found = os.path.join(e.t, 'heads-in-bases.txt')
    hook = os.path.join(e.ori, 'hooks', 'post-receive')
    write(hook, '#!%s -I\n' % sys.executable + '''import json, subprocess
with open(%r, 'a') as f:
    f.write('push\\n')
st = json.load(open(%r))
def sha(b):
    r = subprocess.run(['git', 'rev-parse', '--verify', '-q', 'refs/heads/' + b], capture_output=True, text=True)
    return r.stdout.strip()
for p in st['origin']['prs']:
    h, b = sha(p['head']), sha(p['base'])
    if p['state'] == 'open' and h and b and not subprocess.run(['git', 'merge-base', '--is-ancestor', h, b]).returncode:
        with open(%r, 'a') as f:
            f.write('#%%d %%s in %%s\\n' %% (p['number'], p['head'], p['base']))
''' % (found + '.pushes', e.state, found))
    os.chmod(hook, 0o755)
    return found


def t_move_to_bottom():
    print('a PR moved from the middle of a stack to its bottom: the bases change before a push puts a head in a base')
    e = Env('move_to_bottom')
    # the preview, a lower PR number on the feature branch, merges the top: it holds the moved PR and is synced first
    p04 = e.branch('dse6/p04-nodes-import', 'main', ['f04a', 'f04b'])
    p05 = e.branch('dse6/p05-startup-checks', 'dse6/p04-nodes-import', ['f05'])
    p03 = e.branch('dse6/p03b-dse-local-keyspaces', 'dse6/p05-startup-checks', ['f03'])
    e.branch('dse6/p06-auth-index', 'dse6/p03b-dse-local-keyspaces', ['f06'])
    e.eolpr(80, 'dse6/p04-nodes-import', FEAT)
    e.eolpr(81, 'dse6/p05-startup-checks', 'dse6/p04-nodes-import')
    e.eolpr(137, 'dse6/p03b-dse-local-keyspaces', 'dse6/p05-startup-checks')
    e.eolpr(82, 'dse6/p06-auth-index', 'dse6/p03b-dse-local-keyspaces')
    build_preview(e, ['dse6/p06-auth-index'])
    e.eolpr(PREVIEW_PR, PREVIEW, FEAT, title='HCD-608: [PREVIEW] the server-side stacks merged')
    full_port(e)
    # The owner moves P03 to the bottom on eolivelli: FEAT <- P03 <- P04 <- P05 <- P06, then the three bases.
    feat = e.ref(e.eol, FEAT)
    restack_eol(e, ['dse6/p03b-dse-local-keyspaces'], p05, feat)
    restack_eol(e, ['dse6/p04-nodes-import', 'dse6/p05-startup-checks'], feat,
                e.ref(e.eol, 'dse6/p03b-dse-local-keyspaces'))
    restack_eol(e, ['dse6/p06-auth-index'], p03, e.ref(e.eol, 'dse6/p05-startup-checks'))
    e.load()
    e.eol_pr(137)['base'] = FEAT
    e.eol_pr(80)['base'] = 'dse6/p03b-dse-local-keyspaces'
    e.eol_pr(82)['base'] = 'dse6/p05-startup-checks'
    e.save()
    build_preview(e, ['dse6/p06-auth-index'])
    in_p04 = subprocess.run(['git', '-C', e.eol, 'merge-base', '--is-ancestor', 'dse6/p03b-dse-local-keyspaces',
                             'dse6/p04-nodes-import'], env=BASE_ENV).returncode == 0
    check('the move is ready on eolivelli: P03 on the feature branch, under the new P04',
          e.ref(e.eol, 'dse6/p04-nodes-import') != p04 and in_p04
          and sh('git', '-C', e.eol, 'rev-parse', 'dse6/p03b-dse-local-keyspaces~1') == feat)
    rc, out, err = e.run('--plan')
    n = nexts(out)
    check('status: 137, 80 and 82 RESTACK+BASE, 81 and the preview RESTACK, no STOP', n == {
        '137': 'RESTACK+BASE', '80': 'RESTACK+BASE', '81': 'RESTACK', '82': 'RESTACK+BASE',
        str(PREVIEW_PR): 'RESTACK'}, out + err)
    s137r, s137b = step_no(out, '#137 RESTACK'), step_no(out, '#137 BASE')
    s80r, s80b = step_no(out, '#80 RESTACK'), step_no(out, '#80 BASE')
    s81, s82r, s82b = step_no(out, '#81 RESTACK'), step_no(out, '#82 RESTACK'), step_no(out, '#82 BASE')
    spv = step_no(out, '#%d RESTACK' % PREVIEW_PR)
    check('the plan order: P03 pushed and given the feature branch before its old base P05, which holds it, is pushed'
          ' (the preview, which holds it too but is no PR\'s base, first)',
          None not in (spv, s137r, s137b, s80r, s80b, s81, s82r, s82b)
          and spv < s137r < s137b < s80r < s80b < s81 < s82r < s82b, out)
    c = consent(out)
    check('the consent: restack 5, change the base of 3, 5 force-pushes',
          'restack 5' in c and 'change the base of 3' in c and '5 force-push(es) with lease' in c, c)
    found = watch_heads_in_bases(e)
    rc, log = e.run_plan(out)
    check('plan ran', rc == 0 and 'PLAN_DONE' in log, log)
    sh(os.path.join(e.ori, 'hooks', 'post-receive'), cwd=e.ori)
    pushes = len(read(found + '.pushes').splitlines()) if os.path.exists(found + '.pushes') else 0
    check('no origin PR had its head in its base after any of the 5 pushes, nor after the last base change',
          pushes == 6 and not os.path.exists(found),
          '%d run(s); %s' % (pushes, read(found) if os.path.exists(found) else ''))
    branches = ['dse6/p03b-dse-local-keyspaces', 'dse6/p04-nodes-import', 'dse6/p05-startup-checks',
                'dse6/p06-auth-index']
    check('origin mirrors eolivelli, with the new bases', mirrored(e, branches + [PREVIEW])
          and [e.opr(b)['base'] for b in branches] == [FEAT, 'dse6/p03b-dse-local-keyspaces',
                                                         'dse6/p04-nodes-import', 'dse6/p05-startup-checks'],
          str([e.opr(b) for b in branches]))
    rc, out, err = e.run()
    check('rerun: all DONE', set(nexts(out).values()) == {'DONE'}, out + err)
    # The watch itself: the push the plan avoids (P05, which holds P03, while P03's PR is still on P05) is caught.
    set_origin(e, 'dse6/p03b-dse-local-keyspaces', base='dse6/p05-startup-checks')
    e.checkout_remote('z', 'ori', 'dse6/p05-startup-checks')
    e.commit('f05b', 'more\n', 'more of p05')
    e.g('push', '-q', 'ori', 'z:refs/heads/dse6/p05-startup-checks')
    check('the watch catches a head pushed into its base', os.path.exists(found)
          and '#%d dse6/p03b-dse-local-keyspaces in dse6/p05-startup-checks' % opr_n_of(e, branches[0]) in read(found))


def opr_n_of(e, head):
    return [p for p in e.load()['origin']['prs'] if p['head'] == head][0]['number']


def approve(e, head, user='teammate', state='APPROVED', sha=None):
    """Adds a review to the open origin PR of head (by default an approval at its current head)."""
    e.load()
    x = [p for p in e.st['origin']['prs'] if p['head'] == head and p['state'] == 'open'][0]
    x.setdefault('reviews', []).append({'user': user, 'state': state, 'commit_id': sha or e.ref(e.ori, head)})
    e.save()


def set_checks(e, sha, runs=(), statuses=()):
    """The check runs ((name, status, conclusion)) and commit statuses ((context, state)) of a commit on origin."""
    e.load()
    e.st['origin'].setdefault('checks', {})[sha] = [{'name': n, 'status': s, 'conclusion': c} for n, s, c in runs]
    e.st['origin'].setdefault('statuses', {})[sha] = [{'context': n, 'state': s} for n, s in statuses]
    e.save()


GREEN = ([('ci/build', 'completed', 'success')], [('ci/sonar', 'success')])


def merge_setup(e, extra=None):
    """The series ported; P01 (#77, a draft) approved at its head with green checks."""
    series(e)
    if extra:
        extra(e)
    full_port(e)
    approve(e, 'dse6/p01-fixtures')
    set_checks(e, e.ref(e.ori, 'dse6/p01-fixtures'), *GREEN)


def squash_body(out):
    m = re.search(r'^SQUASH_BODY_BEGIN\n(.*?)\n?SQUASH_BODY_END$', out, re.M | re.S)
    return m.group(1) if m else None


def merges(e):
    return e.load()['origin'].get('merges', [])


def opr_n(e, n):
    e.load()
    return [p for p in e.st['origin']['prs'] if p['number'] == n][0]


def t_merge_happy():
    print('--merge: a draft origin PR marked ready, squash-merged with the agreed message; the fork follows')
    e = Env('merge_happy')
    merge_setup(e)
    head = 'dse6/p01-fixtures'
    m = e.opr(head)['number']
    m78 = e.opr('dse6/p02-flag')['number']
    # The same description on both PRs (on origin with CRLF line ends, as an edit in GitHub's page leaves them; the
    # comparison ignores them), so that the PR is in sync. A Co-authored-by line could not be in it (the guard of the
    # texts written on datastax/cassandra refuses it): the trailers of a message file are dropped in
    # t_merge_old_approval.
    text = ('## Summary\r\n\r\nThe test fixtures of the series.\r\n'
            'Signed-off-by: X <x@example.com>\r\n\r\n'
            '## Details\r\n\r\nNot in the squash.\r\n')
    set_origin(e, head, body=text)
    e.load()
    e.eol_pr(77)['body'] = text.replace('\r\n', '\n')
    e.save()
    feat0 = e.ref(e.ori, FEAT)
    sha = e.ref(e.ori, head)
    subject = 'title of %s (#%d)' % (head, m)
    rc, out, err = e.run('--merge', '77')
    c = consent(out)
    check('--merge 77: READY, a plan, the consent with every fact', rc == 0 and 'MERGE=READY' in out
          and re.search(r'^RUN=bash ', out, re.M) is not None
          and c.startswith('Merge plan ') and 'DESPITE' not in c
          and 'squash-merge origin PR #%d (eolivelli #77, "title of %s") into %s on datastax/cassandra'
          % (m, head, FEAT) in c and 'pinned to the head %s of %s' % (sha[:10], head) in c
          and 'approved at the head commit by teammate; no changes requested, no unresolved review thread' in c
          and 'checks green (2)' in c and 'mark it ready for review first (it is a draft)' in c
          and 'squash commit subject "%s"' % subject in c
          and 'the PRs stacked on %s (#78) are not rebased by this plan' % head in c and c.endswith('(yes / no)'),
          out + err)
    check('the squash body is the summary section of the description, without trailers',
          squash_body(out) == 'The test fixtures of the series.', repr(squash_body(out)))
    check('the plan marks the draft ready before the merge', step_no(out, 'is a draft: mark it ready') is not None
          and step_no(out, 'is a draft: mark it ready') < step_no(out, 'squash-merge origin PR'), out)
    # The default (compact) output: the facts, no step, the short consent bound to the plan file; that plan is run.
    rc, out, err = e.run('--merge', '77', compact=True)
    pid = e.plan_id(out)
    check('--merge 77, compact: the short consent names the PR, the head and the plan id (the plan file\'s hash)',
          rc == 0 and re.search(r'^CONSENT=(.*)$', out, re.M).group(1)
          == 'yes, merge #77 at %s into %s as plan %s; marking it ready for review first; then fast-forward ' \
             'eolivelli %s to the squash' % (sha[:10], FEAT, pid, FEAT)
          and pid == sh('git', 'hash-object', '--no-filters', '--', e.plan_path(out))[:8]
          and squash_body(out) == 'The test fixtures of the series.' and not re.search(r'^  \d+\. ', out, re.M)
          and 'CONSENT_DETAIL=' not in out and 'squash-merge origin PR #%d' % m in compact_file(out, 'plan.txt'),
          out + err)
    rc, log = e.run_plan(out, verbose=False)
    check('the merge plan ran', rc == 0 and 'PLAN_DONE' in log and 'SQUASH_OK' in log and 'FEAT_FF_OK' in log, log)
    check('the merge plan, compact: the lines of the merge and the end only, no STEP line',
          not re.search(r'^STEP', log, re.M) and len(log.splitlines()) <= 10 and 'MERGE_DONE #77' in log, log)
    mg = merges(e)
    check('one squash, with the agreed subject and body, no trailer',
          len(mg) == 1 and mg[0]['message'] == subject + '\n\nThe test fixtures of the series.', str(mg))
    squash = e.ref(e.ori, FEAT)
    check('origin feature branch: the squash, on the previous head, with the tree of the PR head',
          squash == mg[0]['sha'] and sh('git', '-C', e.ori, 'rev-parse', squash + '^') == feat0
          and sh('git', '-C', e.ori, 'rev-parse', squash + '^{tree}') == sh('git', '-C', e.ori, 'rev-parse',
                                                                             sha + '^{tree}'))
    check('the fork feature branch fast-forwarded to the squash', e.ref(e.eol, FEAT) == squash)
    p = opr_n(e, m)
    check('origin PR merged, no longer a draft', p['state'] == 'merged' and p['draft'] is False, str(p))
    calls = [json.loads(x) for x in read(e.calls).splitlines()]
    puts = [x for x in calls if x[:2] == ['gh', 'api'] and '--method' in x]
    check('one PUT merge: squash, pinned to the head', len(puts) == 1 and 'merge_method=squash' in puts[0]
          and 'sha=' + sha in puts[0] and 'repos/datastax/cassandra/pulls/%d/merge' % m in puts[0], str(puts))
    check('the child reported, retargeted by GitHub; the restack said',
          'HEAD_BRANCH_DELETED %s' % head in log and 'CHILD #%d base %s: retargeted by GitHub' % (m78, FEAT) in log
          and 'RESTACK_NEEDED: the PRs stacked on %s (#78)' % head in log
          and opr_n(e, m78)['base'] == FEAT, log)
    rc, out, err = e.run()
    n = nexts(out)
    check('next status: the merged PR DONE, the stack above RETARGET, no STOP',
          n == {'75': 'DONE', '77': 'DONE', '78': 'RETARGET', '80': 'RETARGET', '82': 'RETARGET'}
          and feat_next(out) not in (None, 'STOP'), out + err)
    full_port(e)
    rc, out, err = e.run()
    check('after the sync plan: all DONE', set(nexts(out).values()) == {'DONE'} and feat_next(out) == 'DONE',
          out + err)
    feat_pr = [x for x in e.load()['eol']['prs'] if x['head'] == FEAT][0]['number']
    rc, out, err = e.run('--merge', str(feat_pr))
    check('--merge of the feature branch PR: refused', rc == 1 and 'MERGE=REFUSED: #%d is the PR of the feature branch'
          % feat_pr in out and 'RUN=' not in out, out + err)
    rc, out, err = e.run('--merge', '77')
    check('--merge of the merged PR: refused', rc == 1 and 'is already merged' in out, out + err)


def t_merge_refusals():
    print('--merge refusals: a stacked PR, the integration PR, no approval, conflicts, not synced, SAML, usage')
    e = Env('merge_refusals')

    def integ(e):
        e.branch(INTEG, 'main', ['fint'])
        e.eolpr(140, INTEG, 'main', title='HCD-608: integration')
    merge_setup(e, integ)
    approve(e, 'dse6/p02-flag')

    def refused(args, text, rc_expected=1):
        rc, out, err = e.run(*args)
        check('--merge %s refused: %s' % (' '.join(args[1:]), text), rc == rc_expected and text in out + err
              and 'RUN=' not in out and 'CONSENT=' not in out, out + err)
    refused(('--merge', '78'), 'has base dse6/p01-fixtures, its parent\'s branch, not %s: merge its parent first (#77'
            % FEAT)
    refused(('--merge', '140'), 'is the integration PR (%s): it is never merged' % INTEG)
    refused(('--merge', '999'), 'is not an open dse6-split PR')
    refused(('--merge', 'x'), 'Usage:', 2)
    refused(('--merge', '77', '--feat-leader', 'origin'), 'Usage:', 2)
    refused(('--merge', '77', '--merge-message', os.path.join(e.t, 'missing.txt')), 'cannot read the message file', 2)
    refused(('--merge', '75'), 'has no approving review')
    approve(e, 'dse6/p00-dtest-instance-stop', user='eolivelli')
    refused(('--merge', '75'), 'has no approving review')
    set_origin(e, 'dse6/p01-fixtures', mergeable=False)
    refused(('--merge', '77'), 'has conflicts with %s' % FEAT)
    set_origin(e, 'dse6/p01-fixtures', mergeable=None)
    refused(('--merge', '77'), 'GitHub has not computed yet')
    set_origin(e, 'dse6/p01-fixtures', mergeable=True)
    set_origin(e, 'dse6/p01-fixtures', draft=False)
    for state, text in (('behind', 'is behind %s (GitHub: behind)' % FEAT), ('blocked', 'mergeable state blocked')):
        set_origin(e, 'dse6/p01-fixtures', mergeable_state=state)
        refused(('--merge', '77'), text)
    set_origin(e, 'dse6/p01-fixtures', mergeable_state='clean', draft=True)
    # The origin PR on main: never merged into main.
    set_origin(e, 'dse6/p01-fixtures', base='main')
    refused(('--merge', '77'), 'origin PR #%d has base main: this skill never merges into main'
            % e.opr('dse6/p01-fixtures')['number'])
    set_origin(e, 'dse6/p01-fixtures', base=FEAT)
    # Not synced: a new commit on eolivelli.
    old = e.ref(e.eol, 'dse6/p01-fixtures')
    e.checkout_remote('x', 'eol', 'dse6/p01-fixtures')
    e.commit('f01c', 'more\n', 'review fix p01')
    e.g('push', '-q', 'eol', 'x:refs/heads/dse6/p01-fixtures')
    refused(('--merge', '77'), '#77 is not fully synced (NEXT UPDATE')
    e.g('push', '-q', '-f', 'eol', '%s:refs/heads/dse6/p01-fixtures' % old)
    # The feature branches differ: a merge on origin the fork does not have yet.
    e.checkout_remote('f', 'ori', FEAT)
    e.commit('other', 'x\n', 'squash of another PR')
    e.g('push', '-q', 'ori', 'f:refs/heads/' + FEAT)
    refused(('--merge', '77'), '%s differs on the two repositories' % FEAT)
    e.load()
    e.st['saml'] = True
    e.save()
    refused(('--merge', '77'), 'MERGE=REFUSED: gh cannot read or write datastax/cassandra (SAML)')
    check('nothing was merged', merges(e) == [] and all(p['state'] == 'open' for p in e.load()['origin']['prs']))


def t_merge_old_approval():
    print('--merge: an approval at an older commit, changes requested, an open thread; the owner\'s message file')
    e = Env('merge_old_approval')
    series(e)
    full_port(e)
    head = 'dse6/p00-dtest-instance-stop'
    old = e.ref(e.ori, head)
    approve(e, head, user='alice', sha=old)
    e.checkout_remote('x', 'eol', head)
    e.commit('f00b', 'more\n', 'review fix p00')
    e.g('push', '-q', 'eol', 'x:refs/heads/' + head)
    full_port(e)
    approve(e, head, user='bob', state='CHANGES_REQUESTED')
    set_origin(e, head, threads=[{'isResolved': True}, {'isResolved': False}])
    msg = os.path.join(e.t, 'msg.txt')
    write(msg, 'HCD-608: stop the DSE dtest instances cleanly\n\nWhy: the dtests leave nodes behind.\n\n'
          'Co-authored-by: X <x@example.com>\nSigned-off-by: Y <y@example.com>\n')
    rc, out, err = e.run('--merge', '75', '--merge-message', msg)
    c = consent(out)
    check('the consent says every reason for caution', rc == 0 and c.startswith('Merge plan ') and
          ' DESPITE the approval is only at an older commit, changes requested, 1 unresolved review thread(s): ' in c
          and 'NOT approved at the head commit: approved only at an older commit (alice at %s)' % old[:10] in c
          and 'changes requested by bob, not dismissed; 1 unresolved review thread(s)' in c
          and 'no checks reported on the head' in c and 'mark it ready' not in c
          and 'squash commit subject "HCD-608: stop the DSE dtest instances cleanly"' in c
          and 'no PR is stacked on %s' % head in c, out + err)
    check('the body from the file, without trailers', squash_body(out) == 'Why: the dtests leave nodes behind.',
          repr(squash_body(out)))
    rc, out2, err = e.run('--merge', '75', '--merge-message', msg, compact=True)
    check('compact: the short consent keeps the reasons for caution', rc == 0
          and re.search(r'^CONSENT=(.*)$', out2, re.M).group(1)
          == 'yes, merge #75 at %s into %s as plan %s DESPITE the approval is only at an older commit, changes ' \
             'requested, 1 unresolved review thread(s); then fast-forward eolivelli %s to the squash' % (
                 e.ref(e.ori, head)[:10], FEAT, e.plan_id(out2), FEAT), out2 + err)
    check('no ready step for a ready PR', step_no(out, 'mark it ready') is None, out)
    rc, log = e.run_plan(out)
    mg = merges(e)
    check('after the yes: merged with the message of the file', rc == 0 and 'PLAN_DONE' in log and len(mg) == 1
          and mg[0]['message'] == 'HCD-608: stop the DSE dtest instances cleanly\n\nWhy: the dtests leave nodes behind.'
          and e.ref(e.eol, FEAT) == e.ref(e.ori, FEAT) == mg[0]['sha'] and 'RESTACK_NEEDED' not in log, log)
    calls = read(e.calls)
    check('no gh pr ready call', '"pr", "ready"' not in calls)


def t_merge_checks():
    print('--merge: failing, pending and missing checks in the consent; a merge after the yes despite failing checks')
    e = Env('merge_checks')
    merge_setup(e)
    head = 'dse6/p01-fixtures'
    sha = e.ref(e.ori, head)
    set_checks(e, sha, [('ci/build', 'completed', 'success'), ('ci/unit', 'completed', 'failure')],
               [('ci/sonar', 'pending')])
    rc, out, err = e.run('--merge', '77')
    c = consent(out)
    check('failing checks: said in the consent', rc == 0 and ' DESPITE failing checks: ' in c
          and 'checks FAILING (ci/unit)' in c, out + err)
    failing_out = out
    set_checks(e, sha, [('ci/unit', 'in_progress', None)], [('ci/sonar', 'pending')])
    rc, out, err = e.run('--merge', '77')
    c = consent(out)
    check('pending checks: said in the consent', rc == 0 and ' DESPITE pending checks: ' in c
          and 'checks PENDING (ci/sonar, ci/unit)' in c, out + err)
    set_checks(e, sha)
    rc, out, err = e.run('--merge', '77')
    c = consent(out)
    check('no checks: said in the consent', rc == 0 and 'DESPITE' not in c and 'no checks reported on the head' in c,
          out + err)
    set_checks(e, sha, [('ci/build', 'completed', 'success'), ('ci/unit', 'completed', 'failure')],
               [('ci/sonar', 'pending')])
    rc, out, err = e.run('--merge', '77')
    rc, log = e.run_plan(out)
    check('the plan of the failing checks merges after the yes', rc == 0 and 'PLAN_DONE' in log and len(merges(e)) == 1,
          log)
    rc, log = e.run_plan(failing_out)
    check('an older merge plan of the same PR does not run again',
          rc == 1 and 'LEASE' in log and len(merges(e)) == 1, log)


def t_merge_head_moved():
    print('--merge: a review, a push before the plan runs (lease), a push right before the merge (pinned merge fails)')
    e = Env('merge_head_moved')
    merge_setup(e)
    head = 'dse6/p01-fixtures'
    m = e.opr(head)['number']
    sha = e.ref(e.ori, head)
    feat0 = e.ref(e.ori, FEAT)

    def unchanged(what, log):
        p = opr_n(e, m)
        check('%s: nothing merged, both feature branches unchanged' % what, merges(e) == [] and p['state'] == 'open'
              and e.ref(e.ori, FEAT) == feat0 and e.ref(e.eol, FEAT) == feat0, log)
    rc, out, err = e.run('--merge', '77')
    approve(e, head, user='carol', state='CHANGES_REQUESTED')
    rc, log = e.run_plan(out)
    check('a review after the consent: the preflight stops (LEASE)', rc == 1
          and 'STEP_FAIL 0. preflight: LEASE: the state, reviews, review threads or checks of datastax/cassandra#%d' % m
          in log, log)
    unchanged('review', log)
    check('still a draft', opr_n(e, m)['draft'] is True)
    e.load()
    [p for p in e.st['origin']['prs'] if p['number'] == m][0]['reviews'].pop()
    e.save()
    rc, out, err = e.run('--merge', '77')
    e.checkout_remote('mv', 'ori', head)
    e.commit('zz', 'z\n', 'pushed on origin')
    e.g('push', '-q', 'ori', 'mv:refs/heads/' + head)
    rc, log = e.run_plan(out)
    check('a push after the consent: the preflight stops (LEASE)', rc == 1
          and 'STEP_FAIL 0. preflight: LEASE: origin %s is at' % head in log, log)
    unchanged('push', log)
    e.g('push', '-q', '-f', 'ori', '%s:refs/heads/%s' % (sha, head))
    rc, out, err = e.run('--merge', '77')
    check('the merge plan again', rc == 0 and 'MERGE=READY' in out, out + err)
    rc, log = e.run_plan(out, MOCK_PUSH_BEFORE_MERGE='1')
    check('a push right before the merge: the merge pinned to the head is refused, clearly',
          rc == 1 and re.search(r'^STEP_FAIL \d+\. squash-merge origin PR #%d .*: MERGE_REFUSED: GitHub did not '
                                r'merge datastax/cassandra#%d: gh: Head branch was modified\..*Nothing was merged\.$'
                                % (m, m), log, re.M) is not None
          and 'PLAN_STOPPED' in log and 'SQUASH_OK' not in log, log)
    unchanged('race', log)


def t_merge_verify_mismatch():
    print('--merge: the squash is not what was agreed: STOP, no fast-forward of the fork')
    e = Env('merge_verify_mismatch')
    merge_setup(e)
    feat0 = e.ref(e.ori, FEAT)
    e.load()
    e.st['origin']['merge_tamper'] = 'tree'
    e.save()
    rc, out, err = e.run('--merge', '77')
    rc, log = e.run_plan(out)
    check('the verification stops the plan and says what to tell the owner', rc == 1
          and re.search(r'^STEP_FAIL \d+\. verify the squash: .*MERGE_VERIFY: the tree of the squash differs from the '
                        r'tree of the PR head .*eolivelli %s was not fast-forwarded; tell the owner\.$' % FEAT,
                        log, re.M) is not None and 'PLAN_STOPPED' in log, log)
    check('the fork feature branch not moved, no step after the verification',
          e.ref(e.eol, FEAT) == feat0 and e.ref(e.ori, FEAT) != feat0 and 'FEAT_FF_OK' not in log
          and 'CHILD' not in log and 'MERGE_DONE' not in log, log)


def t_merge_authors():
    print('--merge of a PR with commits by two authors at ibm.com: the consent says the squash credits the gh user '
          'alone; attribution lines added by GitHub stop the plan')
    e = Env('merge_authors')

    def reviewer_commit(e):
        """A commit by IBM2 on P01, and the branches above it rebased on eolivelli."""
        olds = {b: e.ref(e.eol, b) for b in ('dse6/p01-fixtures', 'dse6/p02-flag')}
        e.checkout_remote('x', 'eol', 'dse6/p01-fixtures')
        e.commit('f01r', 'r\n', 'a reviewer commit on P01', author=IBM2)
        e.g('push', '-q', '-f', 'eol', 'x:refs/heads/dse6/p01-fixtures')
        for b, base in (('dse6/p02-flag', 'dse6/p01-fixtures'), ('dse6/p04-nodes-import', 'dse6/p02-flag'),
                        ('dse6/p06-auth-index', 'dse6/p02-flag')):
            e.checkout_remote('y', 'eol', b)
            e.g('rebase', '-q', '--onto', 'eol/' + base, olds[base])
            e.g('push', '-q', '-f', 'eol', 'y:refs/heads/' + b)
    merge_setup(e, extra=reviewer_commit)
    feat0 = e.ref(e.ori, FEAT)
    rc, out, err = e.run('--merge', '77')
    check('MERGE=READY naming both authors, DESPITE the gh user alone', rc == 0
          and '\nAUTHORS=%s, %s (the squash is authored by the gh user eolivelli alone' % (AUTH, IBM2.lower()) in out
          and re.search(r'^CONSENT=yes, merge #77 .* DESPITE commits by 2 authors, the squash by eolivelli alone',
                        out, re.M) is not None, out + err)
    check_merge_consent(e, out)
    e.load()
    e.st['origin']['merge_coauthors'] = ['Reviewer <%s>' % IBM2]
    e.save()
    rc, log = e.run_plan(out)
    check('GitHub adding a Co-authored-by line: MERGE_VERIFY, the fork not fast-forwarded', rc == 1
          and 'MERGE_VERIFY: the squash message has 1 attribution line(s)' in log and e.ref(e.eol, FEAT) == feat0
          and e.ref(e.ori, FEAT) != feat0 and 'MERGE_DONE' not in log, log)


def t_merge_children():
    print('--merge: the head branch kept (no auto-delete): the children keep their base, the next sync retargets them')
    e = Env('merge_children')

    def p03(e):
        e.branch('dse6/p03-other', 'dse6/p01-fixtures', ['f03'])
        e.eolpr(79, 'dse6/p03-other', 'dse6/p01-fixtures')
    merge_setup(e, p03)
    e.load()
    e.st['origin']['delete_branch_on_merge'] = False
    e.save()
    head = 'dse6/p01-fixtures'
    kids = [e.opr(b)['number'] for b in ('dse6/p02-flag', 'dse6/p03-other')]
    rc, out, err = e.run('--merge', '77')
    check('the children in the check and in the consent', rc == 0 and 'CHILDREN=origin PR(s) with base %s: #%d #%d;'
          ' eolivelli PR(s) stacked on it: #78 #79' % (head, kids[0], kids[1]) in out
          and 'the PRs stacked on %s (#78 #79)' % head in consent(out), out + err)
    rc, log = e.run_plan(out)
    check('merged; the branch kept; each child reported with its base unchanged', rc == 0 and 'PLAN_DONE' in log
          and 'HEAD_BRANCH_KEPT %s' % head in log
          and all('CHILD #%d OPEN %s: not retargeted (yet)' % (k, head) in log for k in kids)
          and 'RESTACK_NEEDED: the PRs stacked on %s (#78 #79)' % head in log, log)
    rc, out, err = e.run()
    n = nexts(out)
    check('next status: the stacks above RETARGET, no STOP', n == {
        '75': 'DONE', '77': 'DONE', '78': 'RETARGET', '79': 'RETARGET', '80': 'RETARGET', '82': 'RETARGET'}, out + err)
    full_port(e)
    check('after the sync plan: the children on the feature branch on origin',
          all(opr_n(e, k)['base'] == FEAT for k in kids))
    rc, out, err = e.run()
    check('rerun: all DONE', set(nexts(out).values()) == {'DONE'}, out + err)


# ── titles and descriptions on datastax/cassandra (BODY) ─────────────────────────────────────────────────────────────

def add_closed_fork_pr(e, n, head, origin=None):
    """A fork PR of the series closed on eolivelli (its branch gone), and, with origin, its origin PR merged."""
    e.load()
    e.st['eol']['prs'].append({'number': n, 'head': head, 'base': FEAT, 'title': 'title of ' + head, 'draft': True,
                               'labels': ['dse6-split', 'dse6-ported-to-origin'], 'state': 'CLOSED', 'body': ''})
    if origin:
        e.st['origin']['prs'].append({'number': origin, 'head': head, 'base': FEAT, 'state': 'merged',
                                      'title': 'title of ' + head, 'labels': ['dse-to-hcd2'], 'author': 'eolivelli',
                                      'head_sha': e.ref(e.ori, 'main'), 'merged_at': '2026-11-01T10:00:00Z'})
    e.save()


def set_fork(e, n, **kw):
    e.load()
    e.eol_pr(n).update(kw)
    e.save()


def text_edits(e):
    return e.load()['origin'].get('text_edits', [])


def guard_words():
    """The words of the guard list of the script (PUBLIC_DENY_RE), as plain words: each alternative, its optional
    parts both left out and taken (one spelling of each class), its grouped context dropped."""
    s = read(SCRIPT)
    rx = ''.join(re.findall(r"^PUBLIC_DENY_RE\+?='([^']*)'", s, re.M))
    alts, depth, cur = [], 0, ''
    for ch in rx:
        if ch == '|' and depth == 0:
            alts.append(cur)
            cur = ''
            continue
        depth += {'(': 1, ')': -1}.get(ch, 0)
        cur += ch
    alts.append(cur)
    words = []
    for a in alts:
        a = re.sub(r'\([^)]*\)', '', a).replace('[[:space:]]+', ' ')
        for opt in ('', '-', ' '):
            w = re.sub(r'\[[^]]*\]\?', opt, a)
            w = re.sub(r'(.)\?', r'\1' if opt else '', w)
            for v in (w, w.upper(), w.title()):
                if v and v not in words:
                    words.append(v)
    need(len(words) >= 18 and all(re.fullmatch(r'[A-Za-z -]+', w) for w in words), 'guard words not parsed: %s' % words)
    return words


def t_body_refresh():
    print('BODY: the origin title and description follow the fork, translated; idempotent; CRLF; merged PRs left alone')
    e = Env('body_refresh')
    series(e)
    full_port(e)
    m = {n: e.opr(b)['number'] for n, b in ((77, 'dse6/p01-fixtures'), (78, 'dse6/p02-flag'),
                                            (80, 'dse6/p04-nodes-import'), (82, 'dse6/p06-auth-index'))}
    edits0 = list(text_edits(e))
    add_closed_fork_pr(e, 79, 'dse6/p03-old', origin=2738)
    # A new PR on P02 that is a STOP (bad author): never ported in this plan, so a reference to it is "a later PR".
    e.branch('dse6/p05-startup-checks', 'dse6/p02-flag', ['f05'], author=OTHER)
    e.eolpr(81, 'dse6/p05-startup-checks', 'dse6/p02-flag')
    # A new PR on P02 that this plan ports: a reference to it gets its number once it is opened.
    e.branch('dse6/p07-view-sstables', 'dse6/p02-flag', ['f07'])
    e.eolpr(83, 'dse6/p07-view-sstables', 'dse6/p02-flag', body='Beside the PR #85.')
    e.branch('dse6/p09-sai-pin', 'dse6/p02-flag', ['f09'])
    e.eolpr(85, 'dse6/p09-sai-pin', 'dse6/p02-flag')
    body80 = ('Was #79, now merged (datastax/cassandra#2738, ported from #79). Above it: the PR #81.\n'
              'See eolivelli/cassandra#078, https://github.com/eolivelli/cassandra/pull/77/files and'
              ' [the base](https://github.com/eolivelli/cassandra/tree/dse6/p02-flag/src) (fork PR #78).\n'
              'Gone: [a branch](https://github.com/eolivelli/cassandra/tree/dse6/p99-gone); compare'
              ' https://github.com/eolivelli/cassandra/compare/main...dse6/p02-flag.\n')
    set_fork(e, 80, body=body80)
    set_fork(e, 82, title='HCD-608: [P06] a new title', body='#83 follows; base #78.')
    # A merged origin PR: its fork PR's new description is never copied.
    set_origin(e, 'dse6/p00-dtest-instance-stop', state='merged', merged_at='2026-11-01T10:00:00Z',
               head_sha=e.ref(e.ori, 'dse6/p00-dtest-instance-stop'))
    set_fork(e, 75, body='Changed on the fork after the merge.')
    rc, out, err = e.run()
    n = nexts(out)
    check('status: BODY for the two changed PRs, PORT for the new one; the merged #75 and #81 not BODY',
          n.get('80') == 'BODY' and n.get('82') == 'BODY' and n.get('83') == 'PORT+LABEL' and n.get('75') == 'DONE'
          and n.get('85') == 'PORT+LABEL'
          and n.get('81') == 'STOP' and n.get('77') == 'DONE' and n.get('78') == 'DONE'
          and 'BODY: the description of origin PR #%d differs' % m[80] in out
          and 'BODY: the title and the description of origin PR #%d differ' % m[82] in out, out + err)
    rc, out, err = e.run('--body-diff')
    check('--body-diff: the diff of each, the title of #82, the text of the PORT, the summary', rc == 0
          and 'BODY_DIFF #80 -> datastax/cassandra#%d (the description)' % m[80] in out
          and '+Was #2738, now merged (datastax/cassandra#2738). Above it: a later PR.' in out
          and 'BODY_DIFF #82 -> datastax/cassandra#%d (the title and the description)' % m[82] in out
          and '  TITLE now: title of dse6/p06-auth-index\n  TITLE new: HCD-608: [P06] a new title' in out
          and '+#<origin PR of #83, opened by the plan> follows; base #%d.' % m[78] in out
          and 'BODY_PORT #83 (a new origin PR)\n  TITLE new: title of dse6/p07-view-sstables\n'
          'Beside the PR #<origin PR of #85, opened by the plan>.\nBODY_PORT_END #83' in out
          and 'BODY_DIFF_SUMMARY: 2 origin PR(s) to rewrite (#%d #%d); 0 refused (none); 2 PR(s) to port'
          % (m[80], m[82]) in out, out + err)
    rc, out, err = e.run('--plan')
    c = consent(out)
    check('plan: the BODY steps last, after the PORT; the consent counts the descriptions, after the pushes', rc == 0
          and step_no(out, '#80 BODY') > step_no(out, '#83 PORT')
          and step_no(out, '#82 BODY') > step_no(out, '#83 LABEL')
          and '; no force-push; then rewrite the description and the title of 2 existing origin PR(s) from their'
          ' eolivelli PR(s)' in c
          and '#%d, #%d (with the number(s) of the origin PR(s) of #83)' % (m[80], m[82]) in c
          and 'into the description(s) of the 1 origin PR(s) it opens for #83' in c
          and step_no(out, '#83 PORT (end)') > step_no(out, '#85 PORT'), out + err)
    rc, log = e.run_plan(out)
    m83 = (e.opr('dse6/p07-view-sstables') or {}).get('number')
    m85 = (e.opr('dse6/p09-sai-pin') or {}).get('number')
    o80, o82 = e.opr('dse6/p04-nodes-import'), e.opr('dse6/p06-auth-index')
    want80 = ('Was #2738, now merged (datastax/cassandra#2738). Above it: a later PR.\n'
              'See #%d, https://github.com/datastax/cassandra/pull/%d/files and'
              ' [the base](https://github.com/datastax/cassandra/tree/dse6/p02-flag/src) (#%d).\n'
              'Gone: a branch; compare https://github.com/datastax/cassandra/compare/main...dse6/p02-flag.\n'
              % (m[78], m[77], m[78]))
    check('plan ran: the descriptions translated, the number of #83 filled in, nothing of eolivelli', rc == 0
          and 'PLAN_DONE' in log and o80['body'] == want80
          and o82['title'] == 'HCD-608: [P06] a new title' and o82['body'] == '#%d follows; base #%d.\n' % (m83, m[78])
          and e.opr('dse6/p07-view-sstables')['body'] == 'Beside the PR #%d.\n' % m85
          and text_edits(e) == edits0 + [m[80], m[82], m83]
          and not [p for p in e.load()['origin']['prs'] if 'eolivelli' in p['title'] + p.get('body', '')],
          log + json.dumps([o80, o82]))
    check('the merged origin PR untouched', [p for p in e.load()['origin']['prs'] if p['number'] == 2733][0]
          .get('body', '') == '', str(e.load()['origin']['prs'][0]))
    rc, out, err = e.run()
    n = nexts(out)
    check('rerun: DONE (idempotent)', n.get('80') == 'DONE' and n.get('82') == 'DONE' and n.get('83') == 'DONE',
          out + err)
    rc, out, err = e.run('--plan')
    check('rerun: PLAN=EMPTY', 'PLAN=EMPTY' in out, out + err)
    # A title alone, checked and planned for one PR.
    set_fork(e, 77, title='HCD-608: [P01] the fixtures')
    rc, out, err = e.run('--check', '77')
    check('--check of a title-only change: BODY, a plan of one step', rc == 0 and 'NEXT=BODY: ' in out
          and 'BODY: the title of origin PR #%d differs' % m[77] in out
          and step_no(out, '#77 BODY: rewrite the title of origin PR') is not None
          and 'rewrite the description and the title of 1 existing origin PR(s)' in consent(out)
          and consent(out).startswith('Run sync plan ') and 'no push, no base change, no label; no force-push' in
          consent(out), out + err)
    rc, log = e.run_plan(out)
    check('the title rewritten', rc == 0 and e.opr('dse6/p01-fixtures')['title'] == 'HCD-608: [P01] the fixtures', log)
    # A --check reads only its chain: a PR named in the text and found on origin by its title only is still translated.
    e.branch('dse6/p10-other', 'main', ['f10o'])
    e.branch('dse6/p10-codec', 'main', ['f10'])
    e.eolpr(86, 'dse6/p10-codec', FEAT)
    e.oripr(9500, 'dse6/p10-other', FEAT, labels=('dse-to-hcd2',), title='title of dse6/p10-codec')
    set_fork(e, 77, body='See #86.')
    rc, out, err = e.run('--check', '77')
    rc, log = e.run_plan(out)
    check('--check: a reference matched by title translated', rc == 0
          and e.opr('dse6/p01-fixtures')['body'] == 'See #9500.\n', out + log)
    # GitHub keeps what its web page sends: CRLF, blanks at the ends of lines, blank lines at the end.
    set_origin(e, 'dse6/p04-nodes-import', body=want80.replace('\n', ' \r\n') + '\r\n\r\n', title='  ' + o80['title'])
    rc, out, err = e.run()
    check('CRLF and trailing blanks: no BODY', nexts(out).get('80') == 'DONE', out + err)
    # The plan reads both texts again before it writes (its leases), and checks the file it writes.
    for what in ('origin', 'fork', 'public', 'private', 'split'):
        set_fork(e, 80, body='Changed again (%s).' % what)
        rc, out, err = e.run('--plan')
        if what == 'origin':
            set_origin(e, 'dse6/p04-nodes-import', body='Edited on GitHub meanwhile.')
            want = (r'LEASE: the state, author, head repository, title or description of datastax/cassandra#%d '
                    r'changed' % m[80])
        elif what == 'fork':
            set_fork(e, 80, body='Edited on the fork meanwhile.')
            want = r'LEASE: the title or the description of eolivelli/cassandra#80 changed'
        else:
            text = [f for f in os.listdir(os.path.join(e.home, '.cache/dse6-pr-sync')) if f.endswith('-80-final.md')]
            need(len(text) == 1, 'no text file of #80: %s' % text)
            with open(os.path.join(e.home, '.cache/dse6-pr-sync', text[0]), 'a') as f:
                f.write({'public': 'From eolivelli/main.\n', 'private': 'From dse-to-cc5-integration.\n',
                         'split': 'x generated\nwith y\n'}[what])
            want = r'PRIVATE: the title or the body' if what == 'private' else r'PUBLIC: the title or the body holds'
        before = e.opr('dse6/p04-nodes-import')['body']
        rc, log = e.run_plan(out)
        check('the plan stops before it writes the text (%s)' % what, rc == 1
              and re.search(r'STEP_FAIL \d+\. #80 BODY: .*: ' + want, log) is not None
              and e.opr('dse6/p04-nodes-import')['body'] == before, log)
    # Read through curl (SAML): BODY is blocked like any write to datastax/cassandra.
    e.load()
    e.st['saml'] = True
    e.save()
    rc, out, err = e.run('--plan')
    check('SAML: BODY BLOCKED now, PLAN=BLOCKED',
          re.search(r'^#80 .*\n(?:    .*\n)*?    NEXT    BODY: .*BLOCKED now', out, re.M) is not None
          and 'PLAN=BLOCKED' in out, out + err)


def t_body_guard():
    print('BODY guard: a text naming the fork, a private branch, a word of the guard list or a fork PR is refused')
    e = Env('body_guard')
    series(e)
    # A PR whose origin PR was closed without merge (a STOP itself), and a new PR not ported yet (a bad author).
    e.branch('dse6/p08-closed', 'main', ['f08'])
    e.eolpr(84, 'dse6/p08-closed', FEAT, labels=('dse6-split', 'dse6-ported-to-origin'))
    full_port(e)
    e.oripr(2744, 'dse6/p08-closed', FEAT, state='closed', labels=('dse-to-hcd2',), title='title of dse6/p08-closed')
    e.branch('dse6/p05-startup-checks', 'dse6/p02-flag', ['f05'], author=OTHER)
    e.eolpr(81, 'dse6/p05-startup-checks', 'dse6/p02-flag')
    add_closed_fork_pr(e, 70, 'dse6/p70-never')
    add_closed_fork_pr(e, 79, 'dse6/p03-old', origin=2738)
    before = json.dumps(e.load()['origin']['prs'])
    edits0 = list(text_edits(e))
    # #78 has #80 and #82 above it: they are left as they are (DONE).
    set_fork(e, 78, body='Built on eolivelli/main.')
    rc, out, err = e.run('--plan')
    n = nexts(out)
    check('the fork named in the prose of #78: STOP naming the line, the PRs above as they were, nothing planned',
          n.get('78') == 'STOP' and n.get('80') == 'DONE' and n.get('82') == 'DONE' and 'PLAN=EMPTY' in out
          and 'its title or body holds "eolivelli", never written to datastax/cassandra, in the line "Built on'
          ' eolivelli/main."' in out, out + err)
    rc, out, err = e.run('--body-diff')
    check('--body-diff: refused, no diff', 'BODY_REFUSED #78: ' in out and 'BODY_DIFF #' not in out
          and '; 1 refused (#78);' in out, out + err)
    # A PR above the refused one with a new text of its own: it waits too (no BODY above a STOP).
    set_fork(e, 80, body='A new text of P04.')
    rc, out, err = e.run('--plan')
    check('a new text above a STOP: no BODY, nothing planned', nexts(out).get('80') == 'DONE' and 'PLAN=EMPTY' in out,
          out + err)
    set_fork(e, 80, body='')
    cases = [
        ('Tested on `dse-to-cc5-integration`.', "names one of the project's own branches (dse-to-cc5*)"),
        ('See https://github.com/eolivelli/cassandra/tree/dse-to-cc5-integration for it.',
         "names one of the project's own branches (dse-to-cc5*)"),
        ('Ported from #77 by hand.', '"ported from" a fork PR'),
        ('As the fork PR says.', 'the words "fork PR"'),
        ('Closes #46.', '#46 is not a pull request of eolivelli/cassandra'),
        ('Replaces #70.', '#70 is closed on eolivelli/cassandra, and its origin PR is none, not merged'),
        ('After #84.', 'the origin PR #2744 of #84 is closed without merge'),
        ('See #123456789012.', '#123456789012 is not a pull request number'),
        ('The old PR, #79, is closed now.', 'it says that the fork PR #79 is closed, but on datastax/cassandra #2738'
         ' is a merged PR'),
        ('Closed: #79.', 'it says that the fork PR #79 is closed'),
        ('https://github.com/eolivelli/cassandra/pull/79 is closed.', 'it says that the fork PR #79 is closed'),
        ('Same as PR#77.', 'a PR number glued to a word or a number (PR#77)'),
        ('See #80#77.', 'a PR number glued to a word or a number (#80#77)'),
        ('See <https://github.com/eolivelli/cassandra/tree/dse6/p99-gone> for it.',
         'a link to the fork that cannot be moved to datastax/cassandra'),
        ('[gone]: https://github.com/eolivelli/cassandra/tree/dse6/p99-gone',
         'a link to the fork that cannot be moved to datastax/cassandra'),
        ('x generated\nwith y', 'across a line break, never written to datastax/cassandra'),
        ('See https://github.com/eolivelli/cassandra/pull/81 for it.',
         'a link to #81, which has no PR on datastax/cassandra yet (write #81 instead)'),
        ('See https://github.com/eolivelli/cassandra/tree/dse6/p99-gone for it.',
         'a link to the fork that cannot be moved to datastax/cassandra'),
        ('Comment: https://github.com/eolivelli/cassandra/pull/77#issuecomment-1', 'holds "eolivelli"'),
    ] + [('x %s y' % w, 'never written to datastax/cassandra') for w in guard_words()]
    for body, why in cases:
        set_fork(e, 78, body=body)
        rc, out, err = e.run()
        check('refused: %r' % body, nexts(out).get('78') == 'STOP' and why in out, out + err)
    set_fork(e, 78, title='HCD-608: [P02] from eolivelli', body='')
    rc, out, err = e.run()
    check('a title naming the fork: STOP',
          nexts(out).get('78') == 'STOP' and 'its title or body holds "eolivelli"' in out, out + err)
    set_fork(e, 78, title='x' * 257, body='')
    rc, out, err = e.run()
    check('a title longer than GitHub keeps: STOP', nexts(out).get('78') == 'STOP'
          and 'its title, translated, may have up to 257 characters, more than GitHub keeps (256)' in out, out + err)
    set_fork(e, 78, title='title of dse6/p02-flag', body='x' * 65537)
    rc, out, err = e.run()
    check('a description longer than GitHub keeps: STOP', nexts(out).get('78') == 'STOP'
          and 'its description, translated, may have up to 65537 characters, more than GitHub keeps (65536)' in out,
          out + err)
    # Measured with the longest number "the PR #81" can become once #81 is on origin, not with "a later PR".
    set_fork(e, 78, body='x' * (65536 - len('See a later PR.')) + 'See the PR #81.')
    rc, out, err = e.run()
    check('a description that a filled-in number would make too long: STOP', nexts(out).get('78') == 'STOP'
          and 'may have up to %d characters' % (65536 - len('See a later PR.') + len('See the PR #999999999.')) in out,
          out + err)
    # Words that merely contain one of the list are fine; so is the path of the reader documents.
    set_fork(e, 78, body='The dllm file and docs/dse-to-cc5/RUNBOOK.md, a smaller fork. Once #80 is closed, more.')
    rc, out, err = e.run()
    check('no refusal for words that only contain one of the list, the documents path, an open PR said closed',
          nexts(out).get('78') == 'BODY', out + err)
    # A plan while #78 is refused: the other PR's text is written, #78's is not.
    set_fork(e, 78, body='Built on eolivelli/main.')
    set_fork(e, 77, body='Part of the series, reworded.')
    rc, out, err = e.run('--plan')
    rc, log = e.run_plan(out)
    st = e.load()
    o78 = [p for p in st['origin']['prs'] if p['head'] == 'dse6/p02-flag'][0]
    check('a plan with #78 refused: only #77 rewritten', rc == 0 and nexts(out).get('78') == 'STOP'
          and text_edits(e) == edits0 + [e.opr('dse6/p01-fixtures')['number']]
          and o78['body'] == json.loads(before)[[p['head'] for p in json.loads(before)].index('dse6/p02-flag')]['body']
          and 'eolivelli' not in o78['body'], log + out)
    # A PORT is refused the same way, before anything is pushed.
    e.branch('dse6/p07-view-sstables', 'dse6/p02-flag', ['f07'])
    e.eolpr(83, 'dse6/p07-view-sstables', 'dse6/p02-flag', body='x %s y' % guard_words()[-1])
    set_fork(e, 78, body='')
    rc, out, err = e.run('--plan')
    check('a PORT whose text is refused: STOP, never pushed', nexts(out).get('83') == 'STOP'
          and 'never written to datastax/cassandra' in out and '#83 PORT' not in out, out + err)


def t_body_foreign():
    print('BODY never writes an origin PR of someone else: its changed text is a STOP')
    e = Env('body_foreign')
    series(e)
    full_port(e)
    set_origin(e, 'dse6/p06-auth-index', author='someone')
    rc, out, err = e.run()
    check('the same text: DONE', nexts(out).get('82') == 'DONE', out + err)
    set_fork(e, 82, body='A new text.')
    edits0 = list(text_edits(e))
    rc, out, err = e.run('--plan')
    check('a new text on the fork: STOP, said so, nothing planned', nexts(out).get('82') == 'STOP'
          and 'is by someone with its head on datastax/cassandra, and its title or description no longer matches #82'
          in out and 'PLAN=EMPTY' in out and text_edits(e) == edits0, out + err)
    # Its text names a PR this plan ports, and matches with "a later PR": never rewritten, not even with the number.
    e.branch('dse6/p07-view-sstables', 'dse6/p02-flag', ['f07'])
    e.eolpr(83, 'dse6/p07-view-sstables', 'dse6/p02-flag')
    set_fork(e, 82, body='#83 follows.')
    set_origin(e, 'dse6/p06-auth-index', body='a later PR follows.')
    rc, out, err = e.run('--plan')
    check('a mark in the text of another user\'s PR: no BODY for it', nexts(out).get('82') == 'DONE'
          and nexts(out).get('83') == 'PORT+LABEL' and '#82 BODY' not in out, out + err)
    rc, log = e.run_plan(out)
    rc, out, err = e.run()
    check('then, its text differing: STOP', rc == 0 and nexts(out).get('82') == 'STOP' and text_edits(e) == edits0
          and e.opr('dse6/p06-auth-index')['body'] == 'a later PR follows.', log + out + err)


def t_body_with_restack():
    print('BODY with RESTACK and BASE in one plan: the texts last; the integration PR too; the feature PR never')
    e = Env('body_with_restack')
    # A source tree in main, which the integration branch changes (as in t_integration).
    os.makedirs(os.path.join(e.w, 'src'))
    e.commit('src/keep', 'source\n', 'a source tree')
    for remote, branch in (('eol', 'main'), ('ori', 'main'), ('eol', FEAT)):
        e.g('push', '-q', '-f', remote, 'main:refs/heads/' + branch)
    series(e, with_p05=True)
    e.branch(INTEG, 'main', ['src/i1'])
    e.eolpr(140, INTEG, 'main', title='HCD-608: [INTEGRATION] every patch', body='All of it; see #77.')
    full_port(e)
    # P05 moved from P02 to P04 with a new description; P02 with a new description only; the integration PR too.
    e.checkout_remote('y', 'eol', 'dse6/p05-startup-checks')
    e.g('rebase', '-q', '--onto', 'eol/dse6/p04-nodes-import', 'eol/dse6/p02-flag')
    e.g('push', '-q', '-f', 'eol', 'y:refs/heads/dse6/p05-startup-checks')
    set_fork(e, 81, base='dse6/p04-nodes-import', body='Now on #80.')
    set_fork(e, 78, body='The flag; below #80 and #81.')
    set_fork(e, 140, body='All of it; see #77 and #81.')
    edits0 = list(text_edits(e))
    rc, out, err = e.run('--plan')
    n = nexts(out)
    m = {k: e.opr(b)['number'] for k, b in ((78, 'dse6/p02-flag'), (80, 'dse6/p04-nodes-import'),
                                           (81, 'dse6/p05-startup-checks'), (77, 'dse6/p01-fixtures'), (140, INTEG))}
    last_other = max(step_no(out, '#81 RESTACK'), step_no(out, '#81 BASE'))
    check('status: #81 RESTACK+BASE+BODY, #78 BODY, the integration PR BODY; the BODY steps after every push and'
          ' base change', n.get('81') == 'RESTACK+BASE+BODY' and n.get('78') == 'BODY' and n.get('140') == 'BODY'
          and min(step_no(out, '#78 BODY'), step_no(out, '#81 BODY'), step_no(out, '#140 BODY')) > last_other
          and 'rewrite the description and the title of 3 existing origin PR(s)' in consent(out), out + err)
    rc, log = e.run_plan(out)
    check('plan ran: bases, heads and texts', rc == 0 and 'PLAN_DONE' in log
          and e.opr('dse6/p05-startup-checks')['base'] == 'dse6/p04-nodes-import'
          and mirrored(e, ['dse6/p05-startup-checks'])
          and e.opr('dse6/p05-startup-checks')['body'] == 'Now on #%d.\n' % m[80]
          and e.opr('dse6/p02-flag')['body'] == 'The flag; below #%d and #%d.\n' % (m[80], m[81])
          and e.opr(INTEG)['body'] == 'All of it; see #%d and #%d.\n' % (m[77], m[81])
          and sorted(text_edits(e)[len(edits0):]) == sorted([m[78], m[81], m[140]]), log)
    rc, out, err = e.run()
    check('rerun: all DONE', set(nexts(out).values()) == {'DONE'}, out + err)
    # P01 merged: the feature branch gets its PRs against main; their texts are never synced from the fork.
    e.squash_merge(m[77], delete_branch=True)
    full_port(e)
    rc, out, err = e.run()
    feat_pr = [x for x in e.load()['eol']['prs'] if x['head'] == FEAT][0]['number']
    set_fork(e, feat_pr, title='HCD-608: changed on the fork', body='Changed on the fork; see #78.')
    edits = list(text_edits(e))
    rc, out, err = e.run('--plan')
    check('the feature branch PR: its text never copied', feat_next(out) == 'DONE' and 'PLAN=EMPTY' in out
          and set(nexts(out).values()) <= {'DONE'} and text_edits(e) == edits, out + err)


def t_merge_message_guard():
    print('--merge: a squash message naming the fork, a private branch or a word of the guard list is refused')
    e = Env('merge_message_guard')
    merge_setup(e)
    msg = os.path.join(e.t, 'msg.txt')
    for text, why in (('HCD-608: fixtures\n\nAs on eolivelli/main.\n', 'holds "eolivelli"'),
                      ('HCD-608: fixtures from dse-to-cc5-integration\n\nWhy.\n',
                       "names one of the project's own branches"),
                      ('HCD-608: fixtures\n\nx %s y\n' % guard_words()[1], 'holds "%s"' % guard_words()[1])):
        write(msg, text)
        rc, out, err = e.run('--merge', '77', '--merge-message', msg)
        check('message refused: %s' % why, rc == 1 and 'MERGE=REFUSED: the squash message %s' % why in out
              and 'RUN=' not in out, out + err)
    write(msg, 'HCD-608: fixtures\n\nWhy.\n\nCo-authored-by: X <x@example.com>\n')
    rc, out, err = e.run('--merge', '77', '--merge-message', msg)
    check('a trailer is dropped, not refused', rc == 0 and 'MERGE=READY' in out and squash_body(out) == 'Why.',
          out + err)
    # The default message comes from the origin PR: an origin text that differs from the fork's is synced first.
    set_origin(e, 'dse6/p01-fixtures', body='Fixtures; see eolivelli/cassandra#75.')
    rc, out, err = e.run('--merge', '77')
    check('an origin description not in sync (it names the fork): refused, sync first', rc == 1
          and 'MERGE=REFUSED: #77 is not fully synced (NEXT BODY' in out and merges(e) == [], out + err)


# ── the compact output, the plan id, the skill's files ──────────────────────

SKILL_DIR = os.path.dirname(HERE)
# The bounds of the compact summary of a plan of 40 PRs (the run directory's path included, which is long here).
COMPACT_MAX_LINES = 12
COMPACT_MAX_BYTES = 3000
SKILL_MAX_LINES = 200
SKILL_MAX_BYTES = 8192


def big_series(e, k=40):
    """A stack of k PRs, #200 on the feature branch, each next one on the previous, each naming the one below."""
    prev = 'main'
    for i in range(k):
        b = 'dse6/p%03d-big' % (100 + i)
        e.branch(b, prev, ['g%03d' % i])
        e.eolpr(200 + i, b, FEAT if i == 0 else prev, body='Stacked on #%d.' % (199 + i) if i else 'The bottom.')
        prev = b
    return ['dse6/p%03d-big' % (100 + i) for i in range(k)]


def bounded(name, out, lines=COMPACT_MAX_LINES, size=COMPACT_MAX_BYTES):
    n, b = len(out.splitlines()), len(out.encode())
    check('%s: compact stdout within %d lines and %d bytes (%d lines, %d bytes)' % (name, lines, size, n, b),
          n <= lines and b <= size, out)


def short_consent(e, out):
    """The short consent and its plan id, which must be the RUN line's and the plan file's hash."""
    m = re.search(r'^CONSENT=yes, run sync plan ([0-9a-f]{8}): (.*)$', out, re.M)
    need(m is not None, 'no short consent in:\n' + out)
    check('the plan id of the consent is the RUN line\'s and the hash of the plan file',
          m.group(1) == e.plan_id(out) == sh('git', 'hash-object', '--no-filters', '--', e.plan_path(out))[:8], out)
    return m.group(2)


def t_compact_series():
    print('compact output: a stack of 40 PRs ported, then restacked with every description changed')
    e = Env('compact_series')
    br = big_series(e)
    nums = ' '.join('#%d' % (200 + i) for i in range(40))
    rc, out, err = e.run('--plan', compact=True)
    bounded('port of 40', out)
    check('the PRs grouped by NEXT on one line, the plan, no table, no step, no progress line', rc == 0
          and re.search(r'^PORT\+LABEL 40: %s$' % nums, out, re.M) is not None and 'PLAN=READY (' in out
          and '    NEXT    ' not in out and not re.search(r'^  \d+\. ', out, re.M) and 'Checking #' not in err
          and 'CONSENT_DETAIL=' not in out, out + err)
    c = short_consent(e, out)
    check('the short consent counts the writes', c == '0 force-push(es), 0 base change(s), 0 description rewrite(s), '
          '40 new PR(s), 39 description fill(s), 1 push(es) without force on datastax/cassandra; 40 label(s) and link '
          'comment(s) on '
          'eolivelli/cassandra', c)
    st, pl, tx = (compact_file(out, f) for f in ('status.txt', 'plan.txt', 'texts.txt'))
    check('status.txt: the full table of the 40 PRs', st.count('    NEXT    PORT+LABEL: ') == 40
          and '#239  title of dse6/p139-big' in st, st[:3000])
    check('plan.txt: every step, the long consent, the short one and the RUN line', '#239 PORT: push' in pl
          and re.search(r'^CONSENT_DETAIL=Run sync plan .* port 40 ', pl, re.M) is not None
          and ('CONSENT=yes, run sync plan ' + e.plan_id(out)) in pl and e.plan_path(out) in pl, pl[-3000:])
    check('texts.txt: the text of every new PR', tx.count('BODY_PORT_END #') == 40 and 'BODY_PORT #239 ' in tx,
          tx[-2000:])
    rc, log = e.run_plan(out, verbose=False)
    lines = log.splitlines()
    check('the plan, compact: two lines, the new PRs named in the last one', rc == 0 and len(lines) == 2
          and lines[0].startswith('PLAN ') and lines[1].startswith('PLAN_DONE ')
          and len(re.findall(r' #2\d\d=datastax/cassandra#\d+', lines[1])) == 40 and ' log: ' in lines[1], log)
    full = read(lines[1].rsplit(' log: ', 1)[1]) if ' log: ' in lines[-1] else ''
    check('the plan\'s log has every step and every new PR', full.count('STEP_OK ') == full.count('STEP ') > 40
          and 'ORIGIN_PR_CREATED #239 ' in full, full[-2000:])
    check('all ported', mirrored(e, br))
    rc, out, err = e.run(compact=True)
    check('status, compact: DONE as a count', rc == 0 and re.search(r'^DONE 40$', out, re.M) is not None
          and len(out.splitlines()) <= 5, out + err)
    # Every branch rewritten (the bottom one amended, the others restacked) and every description changed.
    e.checkout_remote('x', 'eol', br[0])
    e.g('commit', '-q', '--amend', '-m', 'the bottom, reworded')
    e.g('push', '-q', '-f', 'eol', 'x:refs/heads/' + br[0])
    for i in range(1, 40):
        old_below = sh('git', '-C', e.ori, 'rev-parse', 'refs/heads/' + br[i - 1])
        e.checkout_remote('y', 'eol', br[i])
        e.g('rebase', '-q', '--onto', 'eol/' + br[i - 1], old_below)
        e.g('push', '-q', '-f', 'eol', 'y:refs/heads/' + br[i])
    e.load()
    for i in range(40):
        e.eol_pr(200 + i)['body'] += '\n\nReworded.'
    e.save()
    rc, out, err = e.run('--plan', compact=True)
    bounded('restack of 40 with 40 descriptions', out)
    check('one group line, the texts on one line', re.search(r'^RESTACK\+BODY 40: %s$' % nums, out, re.M) is not None
          and re.search(r'^TEXTS 40 \(', out, re.M) is not None
          and re.search(r'^  #200 -> #\d+ \+2/-0; .*; #239 -> #\d+ \+2/-0$', out, re.M) is not None, out + err)
    c = short_consent(e, out)
    check('the short consent: 40 force-pushes, 40 rewrites',
          c == '40 force-push(es), 0 base change(s), 40 description rewrite(s), 0 new PR(s) on datastax/cassandra', c)
    check('texts.txt: every diff', compact_file(out, 'texts.txt').count('+Reworded.') == 40)
    rc, out2, err = e.run('--body-diff', compact=True)
    check('--body-diff, compact: the texts lines and the summary, no diff', rc == 0 and '+Reworded.' not in out2
          and 'BODY_DIFF_SUMMARY: 40 origin PR(s) to rewrite' in out2 and len(out2.splitlines()) <= 5
          and 'TEXTS_CHANGES: 80 changed line(s), more than 40' in out2, out2 + err)
    rc, log = e.run_plan(out, verbose=False)
    check('the plan ran, two lines', rc == 0 and len(log.splitlines()) == 2 and 'new PR(s)' not in log, log)
    rc, out, err = e.run(compact=True)
    check('then all DONE', re.search(r'^DONE 40$', out, re.M) is not None, out + err)


def t_plan_id():
    print('the plan id: a plan file changed after the consent, a wrong or missing id; compact runs and STOP rows')
    e = Env('plan_id')
    series(e)
    full_port(e)
    old02 = e.ref(e.eol, 'dse6/p02-flag')
    e.checkout_remote('x', 'eol', 'dse6/p02-flag')
    e.g('commit', '-q', '--amend', '-m', 'commit p02 reworded')
    new02 = e.g('rev-parse', 'HEAD')
    e.g('push', '-q', '-f', 'eol', 'x:refs/heads/dse6/p02-flag')
    for b in ('dse6/p04-nodes-import', 'dse6/p06-auth-index'):
        e.g('checkout', '-q', '-B', 'y', 'eol/' + b)
        e.g('rebase', '-q', '--onto', new02, old02)
        e.g('push', '-q', '-f', 'eol', 'y:refs/heads/' + b)
    rc, out, err = e.run('--plan', compact=True)
    c = short_consent(e, out)
    check('RESTACK of three, compact', re.search(r'^RESTACK 3: #78 #80 #82$', out, re.M) is not None
          and re.search(r'^DONE 2$', out, re.M) is not None and c == '3 force-push(es), 0 base change(s), 0 '
          'description rewrite(s), 0 new PR(s) on datastax/cassandra', out + err)
    path = e.plan_path(out)
    orig = read(path)
    before = e.snapshot()
    write(path, orig + '# a line added after the consent\n')
    rc, log = e.run_plan(out, verbose=False)
    check('a plan file changed after the consent: refused, nothing done', rc == 1
          and re.search(r'^PLAN_CHANGED \S+: this file is plan [0-9a-f]{8} now, not the plan %s of the consent'
                        % e.plan_id(out), log, re.M) is not None and 'REFERENCE.md#plan-changed' in log
          and e.snapshot()[0] == before[0] and e.snapshot()[2] == before[2] and not os.path.exists(path + '.started'),
          log)
    write(path, orig)
    for bad in ('00000000', ''):
        rc, log = e.run_plan(out, verbose=False, plan_id=bad)
        check('the plan id %r: refused' % bad, rc == 1 and 'PLAN_CHANGED' in log
              and not os.path.exists(path + '.started'), log)
    rc, log = e.run_plan(out, verbose=False)
    lines = log.splitlines()
    check('as printed: it runs, two lines', rc == 0 and len(lines) == 2
          and re.match(r'PLAN_DONE \S+: steps 0 to 3 OK; log: \S+/plan-run\.log$', lines[1]) is not None, log)
    check('the log has the steps', 'STEP_OK 3. #82 RESTACK' in read(lines[1].rsplit(' log: ', 1)[1]))
    check('mirrored', mirrored(e, ['dse6/p02-flag', 'dse6/p04-nodes-import', 'dse6/p06-auth-index']))
    # A failing step, compact: three lines, the reason's section named; the command's error in the log.
    e.branch('dse6/p07-view-sstables', 'x', ['f07'])
    e.eolpr(83, 'dse6/p07-view-sstables', 'dse6/p02-flag')
    rc, out, err = e.run('--plan', compact=True)
    rc, log = e.run_plan(out, verbose=False, MOCK_FAIL_CREATE='dse6/p07-view-sstables')
    lines = log.splitlines()
    check('a failing step, compact: STEP_FAIL with its section, PLAN_STOPPED with the log', rc == 1 and len(lines) == 3
          and re.match(r'STEP_FAIL 1\. #83 PORT: .*the command above failed \(exit 1\) '
                       r'\(see REFERENCE\.md#step-fail-command\)$', lines[1]) is not None
          and re.match(r'PLAN_STOPPED \S+: the steps after this one did not run; steps 0 to 0 were done before it; '
                       r'log: (\S+)$', lines[2]) is not None
          and 'something went wrong (mock)' in read(lines[2].rsplit('log: ', 1)[1]), log)
    # A STOP: an author check that fails; the PRs above it grouped as one SKIP line.
    e.checkout_remote('z', 'eol', 'dse6/p02-flag')
    e.commit('f02b', 'x\n', 'not by the owner', author=OTHER)
    e.g('push', '-q', 'eol', 'z:refs/heads/dse6/p02-flag')
    rc, out, err = e.run(compact=True)
    check('status, compact: the STOP with its section, the PRs above it on one SKIP line', rc == 0
          and re.search(r'^STOP #78: the author check failed .* \(see REFERENCE\.md#stop-authors\)$', out, re.M)
          and re.search(r'^SKIP 3 \(above #78, STOP; see REFERENCE\.md#skip\): #80 #82 #83$', out, re.M), out + err)
    rc, out, err = e.run('--check', '78', compact=True)
    check('--check, compact: the section of the STOP', rc == 1
          and re.search(r'^SEE=REFERENCE\.md#stop-authors$', out, re.M) is not None, out + err)
    rc, out, err = e.run('--check', '80', compact=True)
    check('--check of a SKIP, compact: its section', re.search(r'^SEE=REFERENCE\.md#skip$', out, re.M) is not None,
          out + err)


# ── the layout of 2026-12-17: the feature branch retired, the series targets main ──

MAIN_PR = 'dse6/p48-main-patch'
LEFT = 'dse6/p41-leftover'


def retired_row(out):
    """The compact line of the feature branch's row, or None."""
    m = re.search(r'^FEATURE %s: .*$' % FEAT, out, re.M)
    return m.group(0) if m else None


def plan_feat_writes(path):
    """The commands of a plan file that write and name the feature branch (none is ever expected)."""
    return [x for x in read(path).split('\n')
            if FEAT in x and re.match(r'\s*(opush|ogh |gh pr |git -C "\$REPO" push)', x)]


def main_series(e):
    """#269: a root PR on main (a draft); #238: a leftover PR still on the retired feature branch on the fork."""
    e.branch(MAIN_PR, 'main', ['f48'])
    e.eolpr(269, MAIN_PR, 'main', title='HCD-608: [P48] DSE compatibility: a patch against main',
            body='A patch of the series against main.')
    e.branch(LEFT, 'main', ['f41'])
    e.eolpr(238, LEFT, FEAT, title='HCD-608: [P41] DSE compatibility: a leftover')


def t_main_port():
    print('the layout of 2026-12-17: a PR on main ported with base main, followed (UPDATE, RESTACK, BODY), a PR on the'
          ' retired feature branch an OWNER, the feature branch left alone')
    e = Env('main_port', layout='main')
    main_series(e)
    eol_feat = e.ref(e.eol, FEAT)
    rc, out, err = e.run('--plan', compact=True)
    check('compact: the row RETIRED, no STOP; #238 OWNER with the retarget to main; #269 PORT+LABEL',
          rc == 0 and retired_row(out) == 'FEATURE %s: RETIRED (merged into main on 2026-12-17; the series targets'
          ' main)' % FEAT and not re.search(r'^STOP|: STOP', out, re.M)
          and re.search(r'^OWNER #238: its base on eolivelli/cassandra is %s, retired on 2026-12-17 .*retargets it to'
                        r' main .*\(see REFERENCE\.md#owner\)$' % FEAT, out, re.M) is not None
          and '  owner command (the owner\'s, never run): gh pr edit 238 --repo eolivelli/cassandra --base main' in out
          and re.search(r'^PORT\+LABEL 1: #269$', out, re.M) is not None and 'PLAN=READY' in out, out + err)
    rc, out, err = e.run('--plan')
    n = nexts(out)
    check('verbose: the row RETIRED, eolivelli still has it; #269 PORT+LABEL with base main; #238 OWNER',
          feat_next(out) == 'RETIRED' and 'eolivelli/cassandra still has it, at %s' % eol_feat[:10] in out
          and n == {'269': 'PORT+LABEL', '238': 'OWNER'} and 'open a PR there with base main.' in out, out + err)
    path = e.plan_path(out)
    check('the plan: no write naming the feature branch, no force-push, #238 not touched',
          not plan_feat_writes(path) and 'no force-push' in consent(out) and 'not touched: #238 OWNER' in consent(out)
          and FEAT not in consent(out).replace('#238', ''), consent(out))
    rc, log = e.run_plan(out)
    p = e.opr(MAIN_PR) or {}
    check('plan ran: the origin PR on main, a draft, labelled, same title; the fork PR labelled; no feature branch on'
          ' datastax, the fork\'s untouched', rc == 0 and mirrored(e, [MAIN_PR]) and p.get('base') == 'main'
          and p.get('draft') and p.get('labels') == ['dse-to-hcd2'] and p.get('title') == e.eol_pr(269)['title']
          and 'dse6-ported-to-origin' in e.eol_pr(269)['labels'] and not e.ref(e.ori, FEAT)
          and e.ref(e.eol, FEAT) == eol_feat and e.eol_pr(238)['base'] == FEAT, log + str(p))
    rc, out, err = e.run('--plan')
    check('rerun: #269 DONE, #238 OWNER, PLAN=EMPTY', nexts(out) == {'269': 'DONE', '238': 'OWNER'}
          and 'PLAN=EMPTY' in out and feat_next(out) == 'RETIRED', out + err)
    rc, out, err = e.run('--check', '269')
    check('--check 269: DONE, base main', rc == 0 and 'NEXT=DONE' in out and 'ORIGIN_BASE=main' in out
          and 'FEATURE=%s RETIRED' % FEAT in out, out + err)
    # A review fix on the fork: a fast-forward UPDATE.
    e.checkout_remote('x', 'eol', MAIN_PR)
    e.commit('f48b', 'fix\n', 'review fix p48')
    e.g('push', '-q', 'eol', 'x:refs/heads/' + MAIN_PR)
    rc, out, err = e.run('--plan')
    check('fork head moved forward: #269 UPDATE, no force', nexts(out).get('269') == 'UPDATE'
          and 'no force-push' in consent(out), out + err)
    rc, log = e.run_plan(out)
    check('plan ran: origin follows', rc == 0 and mirrored(e, [MAIN_PR]), log)
    # The history rewritten on the fork (same base): a RESTACK, the force named in the consent.
    e.g('commit', '-q', '--amend', '-m', 'review fix p48, reworded')
    e.g('push', '-q', '-f', 'eol', 'x:refs/heads/' + MAIN_PR)
    rc, out, err = e.run('--plan')
    check('fork history rewritten: #269 RESTACK, its force-push with lease in the consent',
          nexts(out).get('269') == 'RESTACK' and '1 force-push(es) with lease: origin %s' % MAIN_PR in consent(out),
          out + err)
    rc, log = e.run_plan(out)
    check('plan ran: origin follows', rc == 0 and mirrored(e, [MAIN_PR]), log)
    # Origin main moves on (merges by others); the owner rebases #269 onto it: first MAIN_FF, then the RESTACK.
    e.checkout_remote('m', 'ori', 'main')
    e.commit('upstream', 'u\n', 'a commit of datastax main', author=OTHER)
    e.g('push', '-q', 'ori', 'm:refs/heads/main')
    rc, out, err = e.run('--plan')
    check('origin main moved, #269 not rebased: DONE, eolivelli main left as it is', nexts(out).get('269') == 'DONE'
          and 'PLAN=EMPTY' in out and feat_next(out) == 'RETIRED', out + err)
    e.g('rebase', '-q', 'm', 'x')
    e.g('push', '-q', '-f', 'eol', 'x:refs/heads/' + MAIN_PR)
    rc, out, err = e.run('--plan')
    check('#269 rebased onto the newer origin main: STOP until eolivelli main follows; the row MAIN_FF alone',
          nexts(out).get('269') == 'STOP' and 'eolivelli main is behind origin main, on which #269 is built' in out
          and feat_next(out) == 'MAIN_FF' and 'and eolivelli main: fast-forward eolivelli main to origin main' in
          consent(out) and step_no(out, 'main MAIN_FF') == 1, out + err)
    rc, cout, err = e.run('--plan', compact=True)
    check('compact: the row says RETIRED and MAIN_FF; the STOP names its section',
          retired_row(cout) == 'FEATURE %s: RETIRED (merged into main on 2026-12-17; the series targets main); MAIN_FF'
          % FEAT and '(see REFERENCE.md#main-layout)' in cout, cout + err)
    rc, log = e.run_plan(out)
    check('plan ran: eolivelli main is origin main', rc == 0 and e.ref(e.eol, 'main') == e.ref(e.ori, 'main'), log)
    rc, out, err = e.run('--plan')
    check('then #269 RESTACK', nexts(out).get('269') == 'RESTACK' and feat_next(out) == 'RETIRED', out + err)
    rc, log = e.run_plan(out)
    check('plan ran: origin follows', rc == 0 and mirrored(e, [MAIN_PR]), log)
    # The description changed on the fork: BODY.
    set_fork(e, 269, body='A patch of the series against main, reworded.')
    rc, out, err = e.run('--plan')
    check('description changed on the fork: #269 BODY', nexts(out).get('269') == 'BODY', out + err)
    rc, log = e.run_plan(out)
    check('plan ran: the origin description rewritten', rc == 0 and e.opr(MAIN_PR)['body'].startswith(
        'A patch of the series against main, reworded.'), log)
    # The owner retargets #238 to main: it is ported like #269.
    set_fork(e, 238, base='main')
    rc, out, err = e.run('--plan')
    check('#238 retargeted to main by the owner: PORT+LABEL with base main, #269 DONE',
          nexts(out) == {'269': 'DONE', '238': 'PORT+LABEL'}, out + err)
    rc, log = e.run_plan(out)
    rc, out, err = e.run('--plan')
    check('plan ran, rerun all DONE, nothing of the feature branch on datastax', rc == 0
          and set(nexts(out).values()) == {'DONE'} and 'PLAN=EMPTY' in out and not e.ref(e.ori, FEAT)
          and e.opr(LEFT)['base'] == 'main', out + err)


def t_main_feat_absent():
    print('the layout of 2026-12-17: the retired feature branch gone from the fork too, or back on datastax')
    e = Env('main_feat_absent', layout='main', feat_on_fork=False)
    e.branch(MAIN_PR, 'main', ['f48'])
    e.eolpr(269, MAIN_PR, 'main')
    rc, out, err = e.run('--plan')
    check('absent on both: the row RETIRED (nothing about the fork), #269 PORT+LABEL, no STOP',
          feat_next(out) == 'RETIRED' and 'still has it' not in out and nexts(out) == {'269': 'PORT+LABEL'}
          and not re.search(r'^STOP|: STOP', out, re.M), out + err)
    rc, cout, err = e.run('--plan', compact=True)
    check('compact: RETIRED, no STOP', retired_row(cout).startswith('FEATURE %s: RETIRED (' % FEAT)
          and not re.search(r'^STOP|: STOP', cout, re.M) and 'PLAN=READY' in cout, cout + err)
    # A branch of that name back on datastax: the row a STOP; the PRs on main still synced; never pushed or forced.
    e.g('push', '-q', 'ori', 'main:refs/heads/' + FEAT)
    back = e.ref(e.ori, FEAT)
    rc, cout, err = e.run('--plan', compact=True)
    check('back on datastax: the row STOP naming its section, #269 still PORT+LABEL',
          re.search(r'^FEATURE %s: STOP: retired on 2026-12-17 .* has a branch %s again, at \w+: .*tell the user\. '
                    r'\(see REFERENCE\.md#stop-feature\)$' % (FEAT, FEAT), cout, re.M) is not None
          and re.search(r'^PORT\+LABEL 1: #269$', cout, re.M) is not None, cout + err)
    rc, out, err = e.run('--plan')
    check('the plan: no write naming the feature branch; the consent says its row is not touched',
          not plan_feat_writes(e.plan_path(out)) and 'not touched: %s STOP' % FEAT in consent(out), consent(out))
    rc, log = e.run_plan(out)
    check('plan ran: #269 on datastax with base main, the branch back there untouched', rc == 0
          and e.opr(MAIN_PR)['base'] == 'main' and e.ref(e.ori, FEAT) == back and not e.ref(e.eol, FEAT), log)


def t_main_retarget():
    print('the layout of 2026-12-17: a lower PR merged into main by the maintainers: its row DONE, the stack above it'
          ' RETARGET onto main, eolivelli main fast-forwarded first')
    e = Env('main_retarget', layout='main')
    e.branch(MAIN_PR, 'main', ['f48'])
    e.branch('dse6/p49-upper', MAIN_PR, ['f49'])
    e.eolpr(269, MAIN_PR, 'main')
    e.eolpr(270, 'dse6/p49-upper', MAIN_PR, body='On top of #269.')
    full_port(e)
    rc, out, err = e.run()
    check('ported: both DONE, the upper on the lower branch on datastax', nexts(out) == {'269': 'DONE', '270': 'DONE'}
          and e.opr('dse6/p49-upper')['base'] == MAIN_PR, out + err)
    # The maintainers merge the lower origin PR into main (and main moves on).
    m = e.opr(MAIN_PR)['number']
    e.squash_merge(m, into='main')
    rc, out, err = e.run('--plan')
    check('merged into main: #269 DONE (closing the fork PR is the owner\'s), #270 RETARGET, the row MAIN_FF',
          nexts(out) == {'269': 'DONE', '270': 'RETARGET'} and 'closing #269 on eolivelli/cassandra is the owner\'s'
          in out and feat_next(out) == 'MAIN_FF' and 'the RETARGET of #270' in out, out + err)
    check('the plan: the rebase, then MAIN_FF before the pushes and base changes; nothing of the feature branch',
          step_no(out, '#270 RETARGET: rebase') == 1 and step_no(out, 'main MAIN_FF') == 2
          and step_no(out, '#270 RETARGET: give eolivelli PR #270 base main') > 2
          and not plan_feat_writes(e.plan_path(out)), out)
    rc, log = e.run_plan(out)
    e.load()
    check('plan ran: eolivelli main is origin main; #270 on main on both repositories, mirrored', rc == 0
          and e.ref(e.eol, 'main') == e.ref(e.ori, 'main') and e.eol_pr(270)['base'] == 'main'
          and e.opr('dse6/p49-upper')['base'] == 'main' and mirrored(e, ['dse6/p49-upper'])
          and sh('git', '-C', e.eol, 'rev-parse', 'refs/heads/dse6/p49-upper^') == e.ref(e.ori, 'main'), log)
    rc, out, err = e.run('--plan')
    check('rerun: all DONE, the row RETIRED, PLAN=EMPTY', set(nexts(out).values()) == {'DONE'}
          and feat_next(out) == 'RETIRED' and 'PLAN=EMPTY' in out, out + err)


def t_main_merged_cleanup():
    print('the layout of 2026-12-17: a PR merged into main by the maintainers, nothing above it: MAIN_FF offered')
    e = Env('main_merged_cleanup', layout='main')
    e.branch(MAIN_PR, 'main', ['f48'])
    e.eolpr(269, MAIN_PR, 'main')
    full_port(e)
    e.squash_merge(e.opr(MAIN_PR)['number'], into='main')
    rc, out, err = e.run('--plan')
    check('merged: #269 DONE, the row MAIN_FF for the merge eolivelli main lacks', nexts(out) == {'269': 'DONE'}
          and feat_next(out) == 'MAIN_FF' and '#269 merged on datastax/cassandra' in out
          and re.search(r'^CONSENT_DETAIL=Run sync plan \S+ on no PR and eolivelli main: fast-forward eolivelli main',
                        out, re.M) is not None, out + err)
    rc, log = e.run_plan(out)
    rc, out, err = e.run('--plan')
    check('plan ran: eolivelli main is origin main; rerun RETIRED, PLAN=EMPTY', rc == 0
          and e.ref(e.eol, 'main') == e.ref(e.ori, 'main') and feat_next(out) == 'RETIRED' and 'PLAN=EMPTY' in out,
          out + err)


def t_main_merged_leftover():
    print('the layout of 2026-12-17: a fork PR still on the retired branch whose origin PR was merged (its merge in'
          ' origin main): DONE, not OWNER; the PR above it RETARGET onto main')
    e = Env('main_merged_leftover', layout='main')
    e.branch('dse6/p45-old', 'main', ['f45'])
    e.branch('dse6/p46-up', 'dse6/p45-old', ['f46'])
    e.eolpr(240, 'dse6/p45-old', FEAT, ('dse6-split', 'dse6-ported-to-origin'))
    e.eolpr(241, 'dse6/p46-up', 'dse6/p45-old', ('dse6-split', 'dse6-ported-to-origin'))
    e.oripr(2900, 'dse6/p45-old', FEAT, labels=('dse-to-hcd2',))
    e.oripr(2901, 'dse6/p46-up', 'dse6/p45-old', labels=('dse-to-hcd2',))
    # Merged into the feature branch, which was merged into main: here the squash lands on origin main directly.
    e.squash_merge(2900, into='main')
    rc, out, err = e.run('--plan')
    check('the merged leftover DONE, the PR above it RETARGET onto main, the row MAIN_FF',
          nexts(out) == {'240': 'DONE', '241': 'RETARGET'} and feat_next(out) == 'MAIN_FF'
          and 'rebase dse6/p46-up onto main' in out, out + err)
    rc, log = e.run_plan(out)
    e.load()
    check('plan ran: #241 on main on both repositories, eolivelli main is origin main', rc == 0
          and e.eol_pr(241)['base'] == 'main' and e.opr('dse6/p46-up')['base'] == 'main'
          and e.ref(e.eol, 'main') == e.ref(e.ori, 'main') and mirrored(e, ['dse6/p46-up']), log)
    rc, out, err = e.run('--plan')
    check('rerun: all DONE, PLAN=EMPTY', set(nexts(out).values()) == {'DONE'} and 'PLAN=EMPTY' in out, out + err)


def t_main_stale():
    print('the layout of 2026-12-17: a PR on main holding a change already in origin main under another SHA: OWNER')
    e = Env('main_stale', layout='main')
    e.branch(MAIN_PR, 'main', ['f48'])
    e.eolpr(269, MAIN_PR, 'main')
    e.checkout_remote('m', 'ori', 'main')
    e.commit('f48', 'f48 of %s\n' % MAIN_PR, 'the same change, landed upstream', author=OTHER)
    e.g('push', '-q', 'ori', 'm:refs/heads/main')
    rc, out, err = e.run('--plan')
    check('#269 OWNER: its commit is already in origin main; nothing planned', nexts(out) == {'269': 'OWNER'}
          and 'whose change is already in origin main under another SHA' in out and 'PLAN=EMPTY' in out, out + err)


def t_main_refusals():
    print('the layout of 2026-12-17: --merge refused for every PR, --feat-leader refused')
    e = Env('main_refusals', layout='main')
    main_series(e)
    e.branch('dse6/p49-upper', MAIN_PR, ['f49'])
    e.eolpr(270, 'dse6/p49-upper', MAIN_PR)
    full_port(e)
    for n, text in (('269', 'has base main, and so does its origin PR once ported: merging into main on'
                            ' datastax/cassandra is done by the repository\'s maintainers, not by this skill'),
                    ('270', 'has base %s: once the PR of that branch is merged into main' % MAIN_PR),
                    ('238', 'has base %s, retired on 2026-12-17' % FEAT)):
        rc, out, err = e.run('--merge', n)
        check('--merge %s refused: %s' % (n, text[:40]), rc == 1 and 'MERGE=REFUSED: #%s %s' % (n, text) in out
              and '(see REFERENCE.md#merge-refused)' in out and 'RUN=' not in out and 'CONSENT=' not in out,
              out + err)
    for args in (('--plan', '--feat-leader', 'eolivelli'), ('--feat-leader', 'origin'),
                 ('--json', '--feat-leader', 'origin')):
        rc, out, err = e.run(*args)
        check('%s refused: the feature branch is retired' % ' '.join(args), rc == 2
              and 'ERROR: --feat-leader refused: the feature branch %s is retired' % FEAT in err
              and 'PLAN=' not in out, out + err)
    check('nothing merged', merges(e) == [] and all(p['state'] == 'open' for p in e.load()['origin']['prs']))


def t_skill_files():
    print('the skill\'s files: SKILL.md short, every section of REFERENCE.md that is named exists')
    skill = read(os.path.join(SKILL_DIR, 'SKILL.md'))
    ref = read(os.path.join(SKILL_DIR, 'REFERENCE.md'))
    script = read(SCRIPT)
    check('SKILL.md within %d lines and %d bytes (%d lines, %d bytes)' % (
        SKILL_MAX_LINES, SKILL_MAX_BYTES, len(skill.splitlines()), len(skill.encode())),
        len(skill.splitlines()) <= SKILL_MAX_LINES and len(skill.encode()) <= SKILL_MAX_BYTES)
    ids = re.findall(r'<a id="([A-Za-z0-9_-]+)"></a>', ref)
    check('the sections of REFERENCE.md have distinct ids', len(ids) == len(set(ids)) and ids,
          str(sorted(x for x in ids if ids.count(x) > 1)))
    m = re.search(r'^row_anchor\(\) \{\n(.*?)\n\}$', script, re.M | re.S)
    need(m is not None, 'row_anchor not found in the script')
    named = set(ANCHOR_RE.findall(script)) | set(re.findall(r'echo ([a-z][a-z-]+)', m.group(1)))
    named |= set(ANCHOR_RE.findall(skill)) | ANCHORS
    missing = sorted(named - set(ids))
    check('every section the script, SKILL.md and the outputs of this run named exists (%d named)' % len(named),
          not missing and len(named) > 20, 'missing: %s' % missing)
    # The section each kind of STOP text names (the texts as the script writes them, shortened).
    fn = m.group(0)
    consts = '\n'.join(x for x in script.split('\n') if re.match(
        r'^(OLD_MAIN_BRANCH|NEVER_BRANCH|ORIGIN_REPO|EOLIVELLI_REPO|FEAT_BRANCH|PREVIEW_BRANCH|INTEG_BRANCH|'
        r'ORIGIN_LABEL|MAIN_BRANCH)=', x)) + '\nTARGET_BRANCH="$MAIN_BRANCH"'
    # (row_anchor of the layout of 2026-12-17: TARGET_BRANCH is main.)
    table = [
        ('STOP', 'line 3 of its description: "#12 is not known" ("see #12")', 'stop-text'),
        ('STOP', 'its title or body holds "x", never written to datastax/cassandra, in the line "x"', 'stop-text'),
        ('STOP', 'branch foo/x is neither a dse6/..., dse51/... branch nor dse-to-hcd-server-side-preview nor '
                 'HCD-608-integration: this skill syncs only those; tell the user.', 'stop-branch-names'),
        ('STOP', "unexpected base 'x' on eolivelli/cassandra (expected HCD-608-dse-to-hcd2-feat, dse6/..., dse51/... "
                 'or dse-to-hcd-server-side-preview; main for the integration PR); tell the user.',
         'stop-branch-names'),
        ('STOP', 'labelled dse6-ported-to-origin but no PR on datastax/cassandra matches its branch or title; tell the '
                 'user.', 'stop-branch-names'),
        ('STOP', 'branch b exists on datastax/cassandra at 1234567890 without a PR, and differs from the head to push; '
                 'tell the user.', 'stop-branch-names'),
        ('STOP', "origin/b..h is not the PR's commits: eolivelli b and origin b differ under it; tell the user.",
         'stop-branch-names'),
        ('STOP', 'the origin PR #1 of b is merged into main-5.0, but its merge commit is not in main', 'stop-stack'),
        ('STOP', 'its base on eolivelli/cassandra is main-5.0, but main-5.0 was renamed main', 'stop-old-layout'),
        ('STOP', 'its base b is not the branch of an open dse6-split PR of eolivelli/cassandra, and has no merged '
                 'origin PR; tell the user.', 'stop-stack'),
        ('STOP', "the commits between the head 1234567890 of the merged origin PR #1 and the head of #2 are not the "
                 "PR's commits (eolivelli b moved after the merge); tell the user.", 'stop-stack'),
        ('STOP', 'origin PR #1 is closed without merge; tell the user.', 'stop-stack'),
        ('STOP', 'origin PR #1 is by someone, not by the gh user eolivelli: this skill changes only its own PRs; '
                 'tell the user.', 'stop-foreign'),
        ('STOP', 'origin PR #1 is merged into dse6/p12-gossip, not HCD-608-dse-to-hcd2-feat: its squash is in no '
                 'feature branch.', 'stop-foreign-squash'),
        ('STOP', 'origin PR #1 is merged into dse6/p12-gossip, not main: its change is not in origin main.',
         'stop-foreign-squash'),
        ('STOP', 'eolivelli main is behind origin main, on which #269 is built, so its eolivelli PR lists main\'s newer '
                 'commits too: the plan fast-forwards eolivelli main first (MAIN_FF); run the sync again after that '
                 'plan.', 'main-layout'),
        ('STOP', 'the origin PR #1 of b is merged into main, but eolivelli main has commits that origin main lacks: a '
                 'RETARGET onto main would leave #2 listing them; tell the user.', 'main-layout'),
        ('OWNER', 'its base on eolivelli/cassandra is HCD-608-dse-to-hcd2-feat, retired on 2026-12-17', 'owner'),
        ('STOP', 'the author check failed (BAD AUTHORS: x); do not port; tell the user.', 'stop-authors'),
        ('STOP', 'origin branch b is at x, its PR #1 says y: GitHub has not caught up (normal for a minute after a '
                 'push); run again in a minute.', 'stop-catching-up'),
        ('STOP', 'the label dse-to-hcd2 does not exist on datastax/cassandra: the owner creates it first',
         'stop-label'),
        ('STOP', 'the preview PR #97 is not a draft on eolivelli/cassandra: it is never to be merged', 'stop-preview'),
        ('STOP', 'the integration PR #132 is not a draft on eolivelli/cassandra', 'stop-integration'),
        ('STOP', "its head dse-to-cc5-x is one of the project's own branches (dse-to-cc5*)", 'stop-private'),
        ('STOP', 'ORIGIN_LABEL is blocked: gh cannot write to datastax/cassandra (SAML).', 'saml'),
        ('STOP', 'something else', 'stop'),
        ('OWNER', 'the owner restacks', 'owner'), ('SKIP', 'its lower PR #1 is STOP', 'skip'),
        ('WAIT', 'its lower PR #1 must be synced first', 'wait')]
    prog = consts + '\n' + fn + '\n' + '\n'.join('row_anchor %s %s' % (shlex.quote(c), shlex.quote(t))
                                                 for c, t, _ in table)
    got = sh('bash', '-c', prog).split('\n')
    bad = ['%s -> %s, not %s' % (t[:60], g, a) for (c, t, a), g in zip(table, got) if g != a]
    check('row_anchor names the right section for each kind of text', not bad and len(got) == len(table),
          '\n'.join(bad))
    check('SKILL.md says never to read the script or the tests',
          'Never read `pr-sync-status.sh` or anything under `test/`' in skill, skill[:1500])


TESTS = [t_full_port, t_check_single, t_restack, t_base_change, t_retarget, t_retarget_conflict, t_lease, t_bad_author,
         t_author_variants, t_author_pages, t_ibm_authors, t_author_lookalikes, t_author_github_side, t_author_email_re,
         t_retarget_ibm_authors, t_saml, t_label_missing, t_eol_label_created, t_retarget_partial, t_fork_origin,
         t_closed_origin, t_create_fails, t_rerun_plan, t_half_retarget, t_two_stacks, t_cycle, t_stop_in_stack,
         t_merged_commits, t_guards, t_preview, t_preview_guards, t_dse51, t_dse51_merged_commits, t_docs_root,
         t_old_layout, t_old_bases, t_merged_before_rename, t_stale_clone, t_layout_bases, t_feat_direction,
         t_feat_create_guards, t_feat_pr, t_feat_pr_stop, t_feat_main_ahead, t_feat_rebase_stale, t_integration,
         t_integration_main, t_preview_after_merge, t_private_guard, t_merged_into_parent,
         t_merged_into_parent_retarget, t_move_to_bottom, t_merge_happy, t_merge_refusals, t_merge_old_approval,
         t_merge_checks, t_merge_head_moved, t_merge_verify_mismatch, t_merge_authors, t_merge_children, t_body_refresh,
         t_body_guard, t_body_foreign, t_body_with_restack, t_merge_message_guard, t_compact_series, t_plan_id,
         t_main_port, t_main_feat_absent, t_main_retarget, t_main_merged_cleanup, t_main_merged_leftover,
         t_main_stale, t_main_refusals, t_skill_files]


def main():
    global ROOT, TOOLS_DIR, BASE_ENV
    names = [t.__name__ for t in TESTS]
    ap = argparse.ArgumentParser(description='Mock test suite of the dse6-pr-sync Bob skill (never contacts GitHub).')
    where = ap.add_mutually_exclusive_group()
    where.add_argument('--work-dir', help='work in this directory, which must be missing or empty (kept)')
    where.add_argument('--keep', action='store_true', help='keep the temporary directory, and print its path')
    ap.add_argument('scenario', nargs='*', help='run only these scenarios: %s' % ' '.join(names))
    args = ap.parse_args()
    unknown = [x for x in args.scenario if x not in names]
    if unknown:
        ap.error('unknown scenario(s): %s' % ' '.join(unknown))
    if args.work_dir:
        ROOT = os.path.abspath(args.work_dir)
        if os.path.exists(ROOT) and (not os.path.isdir(ROOT) or os.listdir(ROOT)):
            ap.error('--work-dir must be missing or an empty directory: %s' % ROOT)
        os.makedirs(ROOT, exist_ok=True)
    else:
        ROOT = tempfile.mkdtemp(prefix='dse6-pr-sync-test-')
    scenarios = 0
    try:
        TOOLS_DIR, BASE_ENV = build_env(ROOT)
        for t in TESTS:
            if args.scenario and t.__name__ not in args.scenario:
                continue
            scenarios += 1
            try:
                t()
            except Exception:
                traceback.print_exc()
                CRASHES.append(t.__name__)
    except SetupError as ex:
        print('FAIL: %s' % ex)
        return 1
    finally:
        if args.work_dir or args.keep:
            print('work directory kept: ' + ROOT)
        else:
            try:
                shutil.rmtree(ROOT)
            except OSError as ex:
                print('WARNING: could not remove the work directory %s: %s' % (ROOT, ex))
    if FAILS or CRASHES:
        print('FAIL: %d of %d check(s) failed, %d of %d scenario(s) crashed: %s' % (
            len(FAILS), CHECKS[0], len(CRASHES), scenarios, '; '.join(FAILS + [c + ' crashed' for c in CRASHES])))
        return 1
    print('PASS: %d check(s) in %d scenario(s)' % (CHECKS[0], scenarios))
    return 0


if __name__ == '__main__':
    sys.exit(main())
