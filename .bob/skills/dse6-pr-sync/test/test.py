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
OTHER = 'someone@example.com'
EMPTY_TREE = '4b825dc642cb6eb9a060e54bf8d69288fbee4904'
REMOTE_CHECK = 'remote_check eolivelli "$EOLIVELLI_REPO"\nremote_check origin "$ORIGIN_REPO"\n'
# Local tools linked into the PATH of every command: what the script, the plan scripts, git and the fakes run.
TOOLS = ['bash', 'sh', 'git', 'jq', 'awk', 'basename', 'cat', 'chmod', 'cp', 'cut', 'date', 'dirname', 'env', 'expr',
         'find', 'grep', 'head', 'id', 'ls', 'mkdir', 'mktemp', 'mv', 'od', 'paste', 'readlink', 'rm', 'sed', 'sleep',
         'sort', 'tail', 'tee', 'touch', 'tr', 'true', 'false', 'uname', 'uniq', 'wc', 'xargs']
REQUIRED_TOOLS = ['bash', 'sh', 'git', 'jq', 'awk', 'cat', 'cut', 'date', 'dirname', 'find', 'grep', 'head', 'mkdir',
                  'mktemp', 'paste', 'rm', 'sed', 'sort', 'tail', 'tr', 'wc']
WRITE_CALLS = (['gh', 'pr', 'create'], ['gh', 'pr', 'edit'], ['gh', 'pr', 'comment'], ['gh', 'label', 'create'])

FAILS = []
CRASHES = []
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

    def __init__(self, name):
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

    def run(self, *args, script=None):
        """Runs the status script; checks that it wrote nothing (no write call of gh, no ref moved, no state change)."""
        refs, n, state = self.snapshot()
        r = subprocess.run(['bash', script or self.script] + list(args), cwd=self.repo, capture_output=True,
                           text=True, env=self.env(), timeout=300)
        refs2, _, state2 = self.snapshot()
        new = [json.loads(x) for x in (read(self.calls).splitlines()[n:] if os.path.exists(self.calls) else [])]
        writes = [c for c in new if any(c[:len(w)] == w for w in WRITE_CALLS)]
        # The fake curl counts its calls in the state: that is the only change allowed.
        st1, st2 = json.loads(state), json.loads(state2)
        st1.pop('curl_calls', None)
        st2.pop('curl_calls', None)
        check('read-only: %s' % (' '.join(args) or 'status'), not writes and refs == refs2 and st1 == st2,
              'writes: %s; refs changed: %s' % (writes, refs != refs2))
        return r.returncode, r.stdout, r.stderr

    def plan_path(self, out):
        m = re.search(r'^RUN=bash (\S+)$', out, re.M)
        need(m is not None, 'no RUN line in:\n' + out)
        return m.group(1)

    def run_plan(self, out, **kw):
        r = subprocess.run(['bash', self.plan_path(out)], cwd=self.repo, capture_output=True, text=True,
                           env=self.env(**kw), timeout=300)
        return r.returncode, r.stdout + r.stderr

    def ref(self, repo, b):
        return sh('git', '-C', repo, 'rev-parse', '--verify', '-q', 'refs/heads/' + b, check=False) or None

    def opr(self, head):
        self.load()
        for x in self.st['origin']['prs']:
            if x['head'] == head and x['state'] == 'open':
                return x
        return None

    def squash_merge(self, n, delete_branch=False):
        """Squash-merges origin PR n into origin main."""
        self.load()
        x = [p for p in self.st['origin']['prs'] if p['number'] == n][0]
        sha = self.ref(self.ori, x['head'])
        self.checkout_remote('tmpmerge', 'ori', 'main')
        self.g('merge', '-q', '--squash', sha)
        self.g('commit', '-q', '-m', 'squash of #%d' % n)
        mc = self.g('rev-parse', 'HEAD')
        self.g('push', '-q', 'ori', 'tmpmerge:refs/heads/main')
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


def consent(out):
    m = re.search(r'^CONSENT=(.*)$', out, re.M)
    return m.group(1) if m else ''


def series(e, with_p05=False):
    """P00 (ported by hand as #2733, without the origin label), P01 -> P02 -> {P04, P06}, and P05 on P02."""
    e.branch('dse6/p00-dtest-instance-stop', 'main', ['f00'])
    e.branch('dse6/p01-fixtures', 'main', ['f01a', 'f01b'])
    e.branch('dse6/p02-flag', 'dse6/p01-fixtures', ['f02'])
    e.branch('dse6/p04-nodes-import', 'dse6/p02-flag', ['f04'])
    e.branch('dse6/p06-auth-index', 'dse6/p02-flag', ['f06'])
    e.eolpr(75, 'dse6/p00-dtest-instance-stop', 'main', ('dse6-split', 'dse6-ported-to-origin'))
    e.eolpr(77, 'dse6/p01-fixtures', 'main', body='Part of the series; see #75 and #78.')
    e.eolpr(78, 'dse6/p02-flag', 'dse6/p01-fixtures')
    e.eolpr(80, 'dse6/p04-nodes-import', 'dse6/p02-flag')
    e.eolpr(82, 'dse6/p06-auth-index', 'dse6/p02-flag', draft=False)
    if with_p05:
        e.branch('dse6/p05-startup-checks', 'dse6/p02-flag', ['f05'])
        e.eolpr(81, 'dse6/p05-startup-checks', 'dse6/p02-flag')
    e.oripr(2733, 'dse6/p00-dtest-instance-stop', 'main', title='title of dse6/p00-dtest-instance-stop')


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
        'dse6/p01-fixtures': 'main', 'dse6/p02-flag': 'dse6/p01-fixtures',
        'dse6/p04-nodes-import': 'dse6/p02-flag', 'dse6/p06-auth-index': 'dse6/p02-flag'}, str(bases))
    check('drafts give drafts, the ready #82 a ready PR',
          [e.opr(b)['draft'] for b in br] == [True, True, True, False], str([e.opr(b)['draft'] for b in br]))
    check('origin PRs have the label dse-to-hcd2', all(e.opr(b)['labels'] == ['dse-to-hcd2'] for b in br))
    check('#2733 got the label dse-to-hcd2', 'dse-to-hcd2' in e.opr('dse6/p00-dtest-instance-stop')['labels'])
    body = e.opr('dse6/p01-fixtures')['body']
    check('body references rewritten', 'eolivelli/cassandra#75 and eolivelli/cassandra#78' in body, body)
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
    check('--json: topological order and fields', [x['number'] for x in j] == [75, 77, 78, 80, 82]
          and all(x['next'] == 'DONE' and x['origin_pr']['labelled'] for x in j), out[:1500])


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
    eol_main_before = e.ref(e.eol, 'main')
    rc, out, err = e.run()
    check('status: 77 DONE, 78/80/82 RETARGET, 83 RETARGET+PORT+LABEL', nexts(out) == {
        '75': 'DONE', '77': 'DONE', '78': 'RETARGET', '80': 'RETARGET', '82': 'RETARGET',
        '83': 'RETARGET+PORT+LABEL'}, out + err)
    rc, out, err = e.run('--check', '80')
    check('--check 80 WAITs for the first PR #78', 'NEXT=WAIT: it moves with the RETARGET of #78' in out, out + err)
    rc, out, err = e.run('--plan')
    c = consent(out)
    check('consent: retarget 1 stack, force-pushes on both repositories, fast-forward of main',
          'retarget 1 stack(s) onto main (4 PR(s)' in c and 'eolivelli dse6/p02-flag' in c
          and 'origin dse6/p06-auth-index' in c and 'fast-forward eolivelli main to origin main (no force)' in c, c)
    rc, log = e.run_plan(out)
    check('plan ran', rc == 0 and 'PLAN_DONE' in log, log)
    br = ['dse6/p02-flag', 'dse6/p04-nodes-import', 'dse6/p06-auth-index', 'dse6/p07-view-sstables']
    check('origin and eolivelli equal for the whole stack', mirrored(e, br))
    check('eolivelli main fast-forwarded to origin main', e.ref(e.eol, 'main') == e.ref(e.ori, 'main')
          and e.ref(e.eol, 'main') != eol_main_before)
    p02 = e.ref(e.ori, 'dse6/p02-flag')
    check('P02 sits on the squash commit with only its own commit',
          sh('git', '-C', e.ori, 'rev-parse', p02 + '~1') == mc
          and sh('git', '-C', e.ori, 'log', '--format=%s', p02 + '~1..' + p02) == 'commit dse6/p02-flag f02')
    check('P04 has its own commit on the rebased P02',
          sh('git', '-C', e.ori, 'rev-parse', e.ref(e.ori, 'dse6/p04-nodes-import') + '~1') == p02)
    st = e.load()
    check('P02 has base main on both repositories',
          e.opr('dse6/p02-flag')['base'] == 'main' and e.eol_pr(78)['base'] == 'main')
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
    e.checkout_remote('c', 'ori', 'main')
    e.commit('f04', 'conflicting\n', 'someone else touches f04')
    e.g('push', '-q', 'ori', 'c:refs/heads/main')
    branches = ('main', 'dse6/p02-flag', 'dse6/p04-nodes-import', 'dse6/p06-auth-index')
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
    e.eolpr(75, 'dse6/p00-dtest-instance-stop', 'main')
    e.eolpr(77, 'dse6/p01-fixtures', 'main')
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
    e.eolpr(77, 'dse6/p01-fixtures', 'main')
    e.eolpr(78, 'dse6/p02-flag', 'main')
    e.load()
    e.eol_pr(78)['gh_drop_commit'] = True
    e.save()
    rc, out, err = e.run()
    check('77 STOP for the co-author, 78 STOP for the mismatch', nexts(out) == {'77': 'STOP', '78': 'STOP'}
          and 'co-author Someone <%s>' % OTHER in out and 'MISMATCH' in out, out + err)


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
    rc, out, err = e.run('--plan')
    check('plan BLOCKED, exit 1, no RUN, the SSO URL given', rc == 1 and 'PLAN=BLOCKED' in out and 'RUN=' not in out
          and 'https://github.com/orgs/datastax/sso?authorization_request=MOCK' in out, out + err)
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
    check('ORIGIN_LABEL_MISSING, PORT and ORIGIN_LABEL PRs STOP, the others SKIP', 'ORIGIN_LABEL_MISSING' in out
          and n == {'75': 'STOP', '77': 'STOP', '78': 'SKIP', '80': 'SKIP', '82': 'SKIP'} and 'PLAN=EMPTY' in out,
          out + err)
    calls = read(e.calls) if os.path.exists(e.calls) else ''
    check('the label was not created', e.load()['origin']['labels'] == [] and '"label", "create"' not in calls)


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
    print('RETARGET when GitHub already gave the origin PR base main (origin lower branch deleted)')
    e = Env('retarget_partial')
    series(e)
    full_port(e)
    e.squash_merge(e.opr('dse6/p01-fixtures')['number'], delete_branch=True)
    e.load()
    for p in e.st['origin']['prs']:
        if p['head'] == 'dse6/p02-flag':
            p['base'] = 'main'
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
    e.oripr(9500, 'dse6/p01-fixtures', 'main', state='closed')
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
          and 'gh pr edit 78 --repo eolivelli/cassandra --base main\n' in out and n.get('80') == 'SKIP', out + err)
    e.load()
    e.eol_pr(78)['base'] = 'main'
    e.save()
    rc, out, err = e.run('--plan')
    n = nexts(out)
    check('after the owner command: 78 RESTACK+BASE, 80/82 RESTACK',
          n.get('78') == 'RESTACK+BASE' and n.get('80') == 'RESTACK' and n.get('82') == 'RESTACK', out + err)
    rc, log = e.run_plan(out)
    check('plan ran, mirrored',
          rc == 0 and mirrored(e, ['dse6/p02-flag', 'dse6/p04-nodes-import', 'dse6/p06-auth-index']), log)
    who = sh('git', '-C', e.ori, 'log', '--format=%ae %ce', 'main..dse6/p04-nodes-import')
    check('rebased commits: the required author and committer, whatever the checkout configures',
          set(who.split('\n')) == {AUTH + ' ' + AUTH}, who)


def t_two_stacks():
    print('two RETARGET stacks in one plan')
    e = Env('two_stacks')
    series(e)
    e.branch('dse6/p03-dse-local-keyspaces', 'main', ['f03'])
    e.branch('dse6/p05-startup-checks', 'dse6/p03-dse-local-keyspaces', ['f05'])
    e.eolpr(79, 'dse6/p03-dse-local-keyspaces', 'main')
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
    check('plan ran, both stacks mirrored on main',
          rc == 0 and mirrored(e, ['dse6/p02-flag', 'dse6/p04-nodes-import', 'dse6/p05-startup-checks'])
          and e.opr('dse6/p05-startup-checks')['base'] == 'main', log)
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
    e.eolpr(92, 'dse6/c', 'main')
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
    e.eol_pr(78)['base'] = 'main'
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
    e.eolpr(PREVIEW_PR, PREVIEW, 'main', title='HCD-608: [PREVIEW] the server-side stacks merged')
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
    check('origin bases: preview on main, P22 on the preview', e.opr(PREVIEW)['base'] == 'main'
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
    e.eol_pr(P22_PR)['base'] = 'main'
    e.save()
    rc, out, err = e.run()
    check('P22 off the preview without a rebase: STOP (merge commits)', nexts(out).get('96') == 'STOP'
          and 'merge commit(s) among its own commits' in out, out + err)
    # Then the owner rebases it: the skill mirrors the base change.
    e.checkout_remote('p22', 'eol', 'dse6/p22-preflight')
    e.g('rebase', '-q', '--onto', 'eol/main', 'eol/' + PREVIEW)
    e.g('push', '-q', '-f', 'eol', 'p22:refs/heads/dse6/p22-preflight')
    rc, out, err = e.run('--plan')
    check('P22 off the preview: RESTACK+BASE', nexts(out).get('96') == 'RESTACK+BASE', out + err)
    rc, log = e.run_plan(out)
    check('plan ran, origin P22 has base main', rc == 0 and mirrored(e, ['dse6/p22-preflight'])
          and e.opr('dse6/p22-preflight')['base'] == 'main', log)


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
    # The preview PR must be a draft, with the title prefix, on main.
    for field, value, text in (('draft', False, 'must be a draft'), ('title', 'title of the preview', 'title'),
                               ('base', 'dse6/p01-fixtures', 'must have base main;')):
        e.load()
        saved = e.eol_pr(PREVIEW_PR)[field]
        e.eol_pr(PREVIEW_PR)[field] = value
        e.save()
        rc, out, err = e.run()
        check('preview PR with %s %r: STOP' % (field, value), nexts(out).get('97') == 'STOP' and text in out, out + err)
        e.load()
        e.eol_pr(PREVIEW_PR)[field] = saved
        e.save()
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
           '132': "unexpected base 'foo/x' on eolivelli/cassandra (expected main, dse6/..., dse51/... or "
                  + PREVIEW}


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
    e.eolpr(130, 'foo/x', 'main')
    e.branch('dse61/x', 'main', ['fdse61'])
    e.eolpr(131, 'dse61/x', 'main')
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
          and p28['draft'] and p28['body'].strip() == 'DSE 5.1 series; see eolivelli/cassandra#96.', str(p28))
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
    print('a dse51 PR moved to main on eolivelli while it holds the commits of a merged dse51 origin PR: OWNER')
    e = Env('dse51_merged_commits')
    e.branch('dse51/p27-fixtures', 'main', ['f27'])
    e.branch('dse51/p28-mode', 'dse51/p27-fixtures', ['f28'])
    e.eolpr(114, 'dse51/p27-fixtures', 'main')
    e.eolpr(112, 'dse51/p28-mode', 'dse51/p27-fixtures')
    full_port(e)
    e.squash_merge(e.opr('dse51/p27-fixtures')['number'])
    # The owner closes the eolivelli PR of P27 and gives P28 base main without rebasing it.
    e.load()
    e.eol_pr(114)['state'] = 'CLOSED'
    e.eol_pr(112)['base'] = 'main'
    e.save()
    rc, out, err = e.run('--plan')
    check('P28 OWNER: it still holds the commits of the merged origin PR of P27', nexts(out) == {'112': 'OWNER'}
          and 'still holds the commits of the origin PR' in out and '(dse51/p27-fixtures)' in out
          and 'PLAN=EMPTY' in out, out + err)


# The documentation patch: a root on main opened after the whole series, with the highest number, no lower PR and no
# upper one; refreshed by a force-push of one rebuilt commit on main, and never rebased by the skill.
DOCS = 'dse6/p39-operator-docs'
DOCS_PR = '139'


def t_docs_root():
    print('a late root PR on main (the documentation patch): ported alone, refreshed by a force-push, never retargeted')
    e = Env('docs_root')
    dse51_series(e)
    full_port(e)
    rc, out, err = e.run()
    n = rest_of(e, out, err, 'series synced')
    check('the series synced: all DONE', set(n.values()) == {'DONE'}, out + err)
    e.branch(DOCS, 'main', ['docs.md'])
    e.eolpr(int(DOCS_PR), DOCS, 'main', title='HCD-608: [P39] DSE compatibility: operator documentation',
            body='Documentation only; see #96 and #114.')
    rc, out, err = e.run('--plan')
    n = rest_of(e, out, err, 'documentation PR opened')
    check('only the documentation PR has an action, PORT+LABEL; the others DONE', n.pop(DOCS_PR, None) == 'PORT+LABEL'
          and set(n.values()) == {'DONE'}, out + err)
    check('its row: base main, a draft, author OK with its one commit',
          re.search(r'^#%s .*\n    branch  %s \(\w+\)  base main  draft\n    author  OK \(1 commit\(s\)\)'
                    % (DOCS_PR, DOCS), out, re.M) is not None, out)
    c = consent(out)
    check('the consent: port 1 (#%s), no force-push' % DOCS_PR,
          'port 1 ' in c and '#' + DOCS_PR in c and 'no force-push' in c, c)
    rc, log = e.run_plan(out)
    p = e.opr(DOCS) or {}
    check('plan ran: the origin PR on main, a draft, labelled, same title, body references rewritten',
          rc == 0 and mirrored(e, [DOCS]) and p.get('base') == 'main' and p.get('draft')
          and p.get('labels') == ['dse-to-hcd2'] and p.get('title') == e.eol_pr(int(DOCS_PR))['title']
          and 'eolivelli/cassandra#96 and eolivelli/cassandra#114' in p.get('body', ''), log + str(p))
    check('the eolivelli PR labelled dse6-ported-to-origin',
          'dse6-ported-to-origin' in e.eol_pr(int(DOCS_PR))['labels'])
    rc, out, err = e.run('--check', DOCS_PR)
    check('--check %s: DONE, base main, no lower PR' % DOCS_PR,
          rc == 0 and 'NEXT=DONE' in out and 'ORIGIN_BASE=main' in out and 'LOWER=' not in out, out + err)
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
    check('plan ran: origin follows the refreshed head, base main, no other origin ref moved',
          rc == 0 and mirrored(e, [DOCS]) and e.ref(e.ori, DOCS) != old and e.opr(DOCS)['base'] == 'main'
          and origin_refs_but(e, DOCS) == others, log)
    # main moves on origin (P01 squash-merged): the RETARGET of the stack above P01 leaves the documentation PR alone.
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
    check('rerun: all DONE, the documentation PR on the older main included, author OK with its one commit',
          set(n.values()) == {'DONE'} and re.search(r'^#%s .*\n    branch  .*\n    author  OK \(1 commit\(s\)\)'
                                                    % DOCS_PR, out, re.M) is not None, out + err)
    # The rare rebase: main gained a change to the documents' paths, so the commit is rebuilt on the newer main.
    others = origin_refs_but(e, DOCS)
    old_base = sh('git', '-C', e.eol, 'rev-parse', 'refs/heads/%s^' % DOCS)
    new_main = e.ref(e.eol, 'main')
    check('the RETARGET moved eolivelli main to origin main, past the documentation PR\'s base',
          new_main == e.ref(e.ori, 'main') and new_main != old_base, '%s %s' % (new_main, old_base))
    e.checkout_remote('d', 'eol', 'main')
    e.commit('docs.md', 'docs rebuilt on the newer main\n', 'commit %s docs.md, on the newer main' % DOCS)
    e.g('push', '-q', '-f', 'eol', 'd:refs/heads/' + DOCS)
    check('the rebuilt commit sits on the newer main',
          sh('git', '-C', e.eol, 'rev-parse', 'refs/heads/%s^' % DOCS) == new_main)
    rc, out, err = e.run('--plan')
    n = rest_of(e, out, err, 'documentation rebuilt on the newer main')
    check('rebuilt on the newer main: the documentation PR RESTACK alone, author OK with its one commit',
          n.pop(DOCS_PR, None) == 'RESTACK' and set(n.values()) == {'DONE'}
          and re.search(r'^#%s .*\n    branch  .*  base main  draft\n    author  OK \(1 commit\(s\)\)' % DOCS_PR, out,
                        re.M) is not None, out + err)
    rc, log = e.run_plan(out)
    check('plan ran: origin on the rebuilt head, base main, no other origin ref moved',
          rc == 0 and mirrored(e, [DOCS]) and e.opr(DOCS)['base'] == 'main' and origin_refs_but(e, DOCS) == others, log)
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
    e.eol_pr(77)['base'] = 'main'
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
    e.eol_pr(77)['base'] = 'main'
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
    print('a lower origin PR merged into main-5.0 before the rename (GitHub keeps that base): merged into main')
    e = Env('merged_before_rename')
    series(e)
    full_port(e)
    num = e.opr('dse6/p01-fixtures')['number']
    mc = e.squash_merge(num)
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
    # The merged-commits guard sees it: #78 given base main on eolivelli while it holds P01's commits.
    e.load()
    e.eol_pr(78)['base'] = 'main'
    e.save()
    rc, out, err = e.run('--plan')
    check('78 on main with the commits of the merged P01: OWNER', nexts(out).get('78') == 'OWNER'
          and 'already merged into main' in out and nexts(out).get('80') == 'SKIP', out + err)
    e.load()
    e.eol_pr(78)['base'] = 'dse6/p01-fixtures'
    e.save()
    rc, out, err = e.run('--plan')
    check('merged into main-5.0 before the rename: RETARGET of 78/80/82 onto main', nexts(out) == {
        '75': 'DONE', '77': 'DONE', '78': 'RETARGET', '80': 'RETARGET', '82': 'RETARGET'}
        and 'retarget 1 stack(s) onto main (3 PR(s)' in consent(out), out + err)
    rc, log = e.run_plan(out)
    check('plan ran, mirrored, P02 on main on both repositories', rc == 0 and 'PLAN_DONE' in log
          and mirrored(e, ['dse6/p02-flag', 'dse6/p04-nodes-import', 'dse6/p06-auth-index'])
          and e.opr('dse6/p02-flag')['base'] == 'main' and e.eol_pr(78)['base'] == 'main'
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
    check('stale clone: RETARGET onto the new main', nexts(out).get('78') == 'RETARGET'
          and 'retarget 1 stack(s) onto main (3 PR(s)' in consent(out), out + err)
    rc, log = e.run_plan(out)
    check('stale clone: plan ran, mirrored, eolivelli main fast-forwarded', rc == 0 and 'PLAN_DONE' in log
          and mirrored(e, ['dse6/p02-flag', 'dse6/p04-nodes-import', 'dse6/p06-auth-index'])
          and e.ref(e.eol, 'main') == e.ref(e.ori, 'main') and e.ref(e.eol, 'main-4.0') == e.line40, log)
    rc, out, err = e.run()
    check('stale clone: rerun all DONE', set(nexts(out).values()) == {'DONE'}, out + err)
    check('stale clone: the stale refs and local branches untouched, the checkout still on its branch',
          stale() == before and git_repo('symbolic-ref', '--short', 'HEAD') == 'work-checkout', stale())


TESTS = [t_full_port, t_check_single, t_restack, t_base_change, t_retarget, t_retarget_conflict, t_lease,
         t_bad_author, t_author_variants, t_saml, t_label_missing, t_eol_label_created, t_retarget_partial,
         t_fork_origin, t_closed_origin, t_create_fails, t_rerun_plan, t_half_retarget, t_two_stacks, t_cycle,
         t_stop_in_stack, t_merged_commits, t_guards, t_preview, t_preview_guards, t_dse51,
         t_dse51_merged_commits, t_docs_root, t_old_layout, t_old_bases, t_merged_before_rename, t_stale_clone]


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
