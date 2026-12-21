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

# Fake gh for the mock tests of fork-pr-sync.sh (see README.md), backed by a JSON state file and two local bare
# repositories that stand in for eolivelli/cassandra and datastax/cassandra. Never contacts GitHub.
#
# Usage: fakegh.py <gh arguments>
# Environment: MOCK_STATE (the state file), MOCK_FORK and MOCK_UPSTREAM (the bare repositories), MOCK_LOG (every
# call is appended to it, one JSON array per line).
#
# It accepts only the subcommands, flags and --json fields the skill uses, and fails like gh on anything else.
#
# State keys: saml (gh cannot reach datastax/cassandra); fork.prs: number, head, base, state (OPEN, CLOSED, MERGED),
# draft, title, body, head_owner (default eolivelli), gh_commits (the commit list GitHub shows, in place of
# <fork base>..<head>); upstream.prs: number, head, base, state (OPEN, CLOSED, MERGED), draft, title, body,
# head_owner (default datastax), head_sha (when the branch is gone), merge_commit.
# Like GitHub, gh pr create refuses a head branch that does not exist or has no commit that its base lacks.

import json
import os
import subprocess
import sys

STATE = os.environ['MOCK_STATE']
FORK = os.environ['MOCK_FORK']
UPSTREAM = os.environ['MOCK_UPSTREAM']
FORK_REPO = 'eolivelli/cassandra'
UPSTREAM_REPO = 'datastax/cassandra'

# The flags of each subcommand (True: no value).
FLAGS = {
    ('pr', 'view'): {'--repo': False, '--json': False},
    ('pr', 'list'): {'--repo': False, '--head': False, '--state': False, '--limit': False, '--json': False},
    ('pr', 'create'): {'--repo': False, '--base': False, '--head': False, '--title': False, '--body-file': False,
                       '--draft': True},
    ('pr', 'edit'): {'--repo': False, '--title': False, '--body-file': False},
}
FIELDS = {'number', 'state', 'isDraft', 'baseRefName', 'headRefName', 'headRefOid', 'headRepositoryOwner', 'title',
          'body', 'url', 'mergeCommit', 'commits'}


def die(msg, code=1):
    sys.stderr.write(msg + '\n')
    sys.exit(code)


def load():
    with open(STATE) as f:
        return json.load(f)


def save(s):
    with open(STATE, 'w') as f:
        json.dump(s, f, indent=1)


def git(repo, *a):
    r = subprocess.run(['git', '--git-dir', repo] + list(a), capture_output=True, text=True)
    return r.stdout.strip() if r.returncode == 0 else None


def branch_sha(repo, b):
    return git(repo, 'rev-parse', '--verify', '-q', 'refs/heads/' + b)


def saml():
    die('GraphQL: Resource protected by organization SAML enforcement. You must grant your OAuth token access to '
        'this organization. (HTTP 403)\nAuthorize in your web browser: '
        'https://github.com/orgs/datastax/sso?authorization_request=MOCK')


def parse(argv):
    key = tuple(argv[:2])
    if key not in FLAGS:
        die('unknown command "%s" for "gh"' % ' '.join(argv[:2]))
    flags = FLAGS[key]
    opts, pos = {}, []
    a = argv[2:]
    i = 0
    while i < len(a):
        if a[i].startswith('--'):
            if a[i] not in flags:
                die('unknown flag: %s' % a[i])
            if flags[a[i]]:
                opts[a[i]] = True
                i += 1
            else:
                if i + 1 >= len(a):
                    die('flag needs an argument: %s' % a[i])
                opts[a[i]] = a[i + 1]
                i += 2
        else:
            pos.append(a[i])
            i += 1
    return key, opts, pos


def fields(opts):
    f = opts['--json'].split(',')
    bad = [x for x in f if x not in FIELDS]
    if bad:
        die('Unknown JSON field: "%s"' % bad[0])
    return f


def fork_obj(p):
    sha = branch_sha(FORK, p['head'])
    if 'gh_commits' in p:
        commits = p['gh_commits']
    else:
        out = git(FORK, 'rev-list', '--reverse', sha, '^refs/heads/' + p['base']) if sha else ''
        commits = out.split() if out else []
    return {'number': p['number'], 'state': p.get('state', 'OPEN'), 'isDraft': p.get('draft', False),
            'baseRefName': p['base'], 'headRefName': p['head'], 'headRefOid': sha or '',
            'headRepositoryOwner': {'login': p.get('head_owner', 'eolivelli')}, 'title': p['title'],
            'body': p.get('body', ''), 'url': 'https://github.com/%s/pull/%d' % (FORK_REPO, p['number']),
            'mergeCommit': None, 'commits': [{'oid': c} for c in commits]}


def up_obj(p):
    sha = branch_sha(UPSTREAM, p['head']) if p['state'] == 'OPEN' else None
    mc = p.get('merge_commit')
    return {'number': p['number'], 'state': p['state'], 'isDraft': p.get('draft', False), 'baseRefName': p['base'],
            'headRefName': p['head'], 'headRefOid': sha or p.get('head_sha', ''),
            'headRepositoryOwner': {'login': p.get('head_owner', 'datastax')}, 'title': p['title'],
            'body': p.get('body', ''), 'url': 'https://github.com/%s/pull/%d' % (UPSTREAM_REPO, p['number']),
            'mergeCommit': {'oid': mc} if mc else None, 'commits': []}


def main():
    argv = sys.argv[1:]
    if os.environ.get('MOCK_LOG'):
        with open(os.environ['MOCK_LOG'], 'a') as f:
            f.write(json.dumps(argv) + '\n')
    key, opts, pos = parse(argv)
    s = load()
    repo = opts.get('--repo')
    if repo not in (FORK_REPO, UPSTREAM_REPO):
        die('fake gh: unexpected repository %s' % repo)
    if repo == UPSTREAM_REPO and s.get('saml'):
        saml()
    if key == ('pr', 'view'):
        if repo != FORK_REPO or len(pos) != 1:
            die('fake gh: pr view is only used on the fork with one number')
        f = fields(opts)
        for p in s['fork']['prs']:
            if p['number'] == int(pos[0]):
                o = fork_obj(p)
                print(json.dumps({k: o[k] for k in f}))
                return
        die('GraphQL: Could not resolve to a PullRequest with the number of %s. (repository.pullRequest)' % pos[0])
    if key == ('pr', 'list'):
        if repo != UPSTREAM_REPO or pos:
            die('fake gh: pr list is only used on datastax/cassandra')
        f = fields(opts)
        st = opts.get('--state', 'open').upper()
        res = []
        for p in s['upstream']['prs']:
            if '--head' in opts and p['head'] != opts['--head']:
                continue
            if st != 'ALL' and p['state'] != st:
                continue
            o = up_obj(p)
            res.append({k: o[k] for k in f})
        print(json.dumps(res[:int(opts.get('--limit', '30'))]))
        return
    if repo != UPSTREAM_REPO:
        die('fake gh: no write is expected on the fork')
    with open(opts['--body-file']) as fh:
        body = fh.read()
    if key == ('pr', 'create'):
        head, base = opts['--head'], opts['--base']
        sha = branch_sha(UPSTREAM, head)
        if not sha:
            die('pull request create failed: GraphQL: Head sha can\'t be blank, Head ref must be a branch')
        if not git(UPSTREAM, 'rev-list', '-n', '1', sha, '^refs/heads/' + base):
            die('pull request create failed: GraphQL: No commits between %s and %s' % (base, head))
        n = max([p['number'] for p in s['upstream']['prs']] + [1000]) + 1
        s['upstream']['prs'].append({'number': n, 'head': head, 'base': base, 'state': 'OPEN',
                                     'draft': bool(opts.get('--draft')), 'title': opts['--title'], 'body': body})
        save(s)
        print('https://github.com/%s/pull/%d' % (UPSTREAM_REPO, n))
        return
    # pr edit
    for p in s['upstream']['prs']:
        if p['number'] == int(pos[0]):
            p['title'] = opts['--title']
            p['body'] = body
            save(s)
            print('https://github.com/%s/pull/%d' % (UPSTREAM_REPO, p['number']))
            return
    die('GraphQL: Could not resolve to a PullRequest with the number of %s.' % pos[0])


main()
