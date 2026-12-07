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

# Fake gh and curl for the mock tests of pr-sync-status.sh (see README.md), backed by a JSON state file and two
# local bare repositories that stand in for eolivelli/cassandra and datastax/cassandra. Never contacts GitHub.
#
# Usage: fakegh.py gh <gh arguments> | fakegh.py curl <curl arguments>
# Environment: MOCK_STATE (the state file), MOCK_EOL and MOCK_ORIGIN (the bare repositories), MOCK_LOG (optional:
# every call is appended to it, one JSON array per line), MOCK_FAIL_CREATE=<branch> (gh pr create fails for that
# head), MOCK_FAIL_EDIT_BASE=<repo>:<n> (gh pr edit --base fails for that PR), MOCK_PUSH_BEFORE_MERGE=1 (a merge
# through the API first sees a commit pushed meanwhile to the PR's head branch, as when someone pushes after the
# consent).
#
# It accepts only the subcommands, flags and --json fields the skill uses, and fails like gh on anything else, so a
# typo in the script does not pass unnoticed. Its --jq filters run with the system jq, while gh runs its own jq
# engine (gojq): a filter that works only in one of them is not caught here.
#
# State file keys: login; saml (gh cannot reach datastax/cassandra), saml_no_url (the SAML error has no SSO URL),
# auth_fail (gh auth status fails), rate_exhausted (the unauthenticated REST budget is used up); eol.prs, eol.labels;
# commits_page (the size of a page of the commits query, default 100), commits_fail_page (the commits query fails in
# place of that page, the first being 1); origin.prs, origin.labels. An eolivelli PR: number, head, base, state (OPEN,
# CLOSED), title, body, draft, labels,
# comments, gh_drop_commit (GitHub lists one commit less than git), gh_total (GitHub's count of the PR's commits, in
# place of the number it lists) and gh_authors (the author emails GitHub lists for
# each commit, oldest first, in place of those of git). An origin PR: number, head, base, state (open,
# merged, closed), title, body, draft, labels, author, head_repo, head_sha, merged_at, merge_commit; for a merge:
# reviews ([{user, state, commit_id}], oldest first), threads ([{isResolved}]), mergeable (true, false or null) and
# mergeable_state (default clean, draft for a draft). Also origin.checks and origin.statuses ({sha: [{name, status,
# conclusion}]}, {sha: [{context, state}]}), origin.delete_branch_on_merge (default true: like a repository with that
# setting, a merge deletes the head branch and GitHub gives the open PRs on it the merged PR's base),
# origin.merge_tamper ("tree": the squash gets a file the PR head lacks), origin.merge_coauthors (lines added to the
# squash message as Co-authored-by trailers, as GitHub may do), origin.merges (every merge done, for the
# checks of the tests), origin.text_edits (the number of every origin PR whose title or body gh pr edit set, in order),
# user_name and user_email (the gh user's identity, the author of a squash).
#
# Like GitHub, gh pr create refuses a PR whose head has no commit that its base lacks ("No commits between"), and the
# merge API refuses a draft, a PR that cannot be merged and a head that is not the sha given (HTTP 409).

import json
import os
import re
import subprocess
import sys
import urllib.parse

STATE = os.environ['MOCK_STATE']
EOL = os.environ['MOCK_EOL']
ORI = os.environ['MOCK_ORIGIN']
ORIGIN_REPO = 'datastax/cassandra'
EOL_REPO = 'eolivelli/cassandra'

# The flags each gh subcommand accepts (True: a flag without value), and the --json fields of each kind of PR.
FLAGS = {
    ('api',): {'--jq': False, '--paginate': True, '--method': False, '--raw-field': False, '--field': False},
    ('auth', 'status'): {'--hostname': False},
    ('label', 'create'): {'--repo': False, '--color': False, '--description': False},
    ('pr', 'list'): {'--repo': False, '--label': False, '--state': False, '--limit': False, '--json': False,
                     '--jq': False, '--head': False},
    ('pr', 'view'): {'--repo': False, '--json': False, '--jq': False},
    ('pr', 'create'): {'--repo': False, '--head': False, '--base': False, '--draft': True, '--title': False,
                       '--body-file': False, '--label': False},
    ('pr', 'edit'): {'--repo': False, '--base': False, '--add-label': False, '--title': False, '--body-file': False},
    ('pr', 'comment'): {'--repo': False, '--body': False},
    ('pr', 'ready'): {'--repo': False},
}
# The flags that may be given more than once (their values are kept as a list).
MULTI = {'--raw-field', '--field'}
# The GraphQL queries the skill sends: the review threads of an origin PR, and the commits of an eolivelli PR in pages.
THREADS_QUERY = ('query($owner: String!, $name: String!, $n: Int!) { repository(owner: $owner, name: $name) {'
                 ' pullRequest(number: $n) { reviewThreads(first: 100) { totalCount nodes { isResolved } } } } }')
COMMITS_QUERY = ('query($owner: String!, $name: String!, $n: Int!, $endCursor: String) {'
                 ' repository(owner: $owner, name: $name) { pullRequest(number: $n) {'
                 ' commits(first: 100, after: $endCursor) { totalCount pageInfo { hasNextPage endCursor }'
                 ' nodes { commit { oid authors(first: 100) { nodes { email } } } } } } } }')
# The commits of a page of COMMITS_QUERY (the state's commits_page makes it smaller, for a short scenario).
COMMITS_PAGE = 100
EOL_FIELDS = {'number', 'title', 'url', 'state', 'isDraft', 'headRefName', 'baseRefName', 'headRefOid', 'labels',
              'body'}
ORIGIN_VIEW_FIELDS = {'number', 'state', 'baseRefName'}
ORIGIN_LIST_FIELDS = {'number', 'headRepositoryOwner'}


def load():
    with open(STATE) as f:
        return json.load(f)


def save(s):
    with open(STATE, 'w') as f:
        json.dump(s, f, indent=1)


def git(repo, *a):
    r = subprocess.run(['git', '-C', repo] + list(a), capture_output=True, text=True)
    return r.stdout.strip() if r.returncode == 0 else None


def branch_sha(repo, b):
    return git(repo, 'rev-parse', '--verify', '-q', 'refs/heads/' + b)


def die(msg, code=1):
    sys.stderr.write(msg + '\n')
    sys.exit(code)


def jqout(obj, flt):
    if flt is None:
        print(json.dumps(obj))
        return
    r = subprocess.run(['jq', '-r', flt], input=json.dumps(obj), capture_output=True, text=True)
    sys.stdout.write(r.stdout)
    if r.returncode:
        die(r.stderr.strip(), r.returncode)


def saml_error(s):
    # Modelled on what gh prints for an organization with SAML single sign-on: the first sentence, then the URL.
    msg = ('gh: Resource protected by organization SAML enforcement. You must grant your OAuth token access to this '
           'organization. (HTTP 403)')
    if not s.get('saml_no_url'):
        msg += '\nAuthorize in your web browser: https://github.com/orgs/datastax/sso?authorization_request=MOCK'
    die(msg)


def pick_fields(obj, spec, allowed):
    fields = spec.split(',')
    bad = [f for f in fields if f not in allowed]
    if bad:
        die('Unknown JSON field: "%s"' % bad[0])
    return {k: v for k, v in obj.items() if k in fields}


# ── eolivelli PRs, as gh returns them ────────────────────────────────────────

def eol_commits(p):
    # NUL between commits and \x01 between fields: an email or a trailer may hold a tab, as GitHub keeps it.
    r = subprocess.run(['git', '-C', EOL, 'log', '-z', '--format=%H%x01%ae%x01%(trailers:key=Co-authored-by,valueonly,'
                        'separator=%x2C)', 'refs/heads/%s..refs/heads/%s' % (p['base'], p['head'])],
                       capture_output=True, text=True)
    res = []
    for rec in reversed([x for x in r.stdout.split('\0') if x] if r.returncode == 0 else []):
        sha, ae, co = rec.split('\x01')
        emails = [ae] + re.findall(r'<([^>]+)>', co)
        res.append({'oid': sha, 'authors': [{'email': e} for e in emails]})
    if p.get('gh_drop_commit') and res:
        res = res[1:]
    # gh_authors: the author emails GitHub lists for each commit, oldest first, in place of git's (null for none).
    for c, emails in zip(res, p.get('gh_authors') or []):
        c['authors'] = [{'email': e} for e in emails]
    return res


def eol_obj(p):
    return {'number': p['number'], 'title': p['title'],
            'url': 'https://github.com/%s/pull/%d' % (EOL_REPO, p['number']),
            'state': p.get('state', 'OPEN'), 'isDraft': p.get('draft', True), 'headRefName': p['head'],
            'baseRefName': p['base'], 'headRefOid': branch_sha(EOL, p['head']),
            'labels': [{'name': x} for x in p.get('labels', [])], 'body': p.get('body', '')}


# ── origin PRs, as the REST API returns them ─────────────────────────────────

def ori_rest(p):
    sha = p.get('head_sha')
    if p['state'] == 'open':
        sha = branch_sha(ORI, p['head']) or sha
    mstate = 'draft' if p.get('draft') else p.get('mergeable_state', 'clean')
    return {'number': p['number'], 'title': p['title'], 'body': p.get('body', ''), 'draft': bool(p.get('draft')),
            'mergeable': p.get('mergeable', True) if p['state'] == 'open' else None,
            'mergeable_state': mstate if p['state'] == 'open' else 'unknown',
            'html_url': 'https://github.com/%s/pull/%d' % (ORIGIN_REPO, p['number']),
            'state': 'open' if p['state'] == 'open' else 'closed', 'merged_at': p.get('merged_at'),
            'base': {'ref': p['base']},
            'head': {'ref': p['head'], 'sha': sha, 'repo': {'full_name': p.get('head_repo', ORIGIN_REPO)}},
            'user': {'login': p.get('author', 'eolivelli')}, 'merge_commit_sha': p.get('merge_commit'),
            'labels': [{'name': x} for x in p.get('labels', [])]}


def rest(path):
    """(HTTP status, body) of a REST path of api.github.com."""
    s = load()
    u = urllib.parse.urlparse(path)
    q = urllib.parse.parse_qs(u.query)
    p = u.path
    if p == 'user':
        return 200, {'login': s['login']}
    if p == 'repos/' + ORIGIN_REPO:
        return 200, {'full_name': ORIGIN_REPO}
    if p == 'repos/%s/pulls' % ORIGIN_REPO:
        if 'head' not in q and 'base' not in q:
            die('fake gh: pulls of %s are only listed by head or by base' % ORIGIN_REPO)
        owner, _, head = q.get('head', [':'])[0].partition(':')
        state = q.get('state', ['open'])[0]
        res = []
        for x in s['origin']['prs']:
            if 'head' in q and (x['head'] != head or x.get('head_repo', ORIGIN_REPO).split('/')[0] != owner):
                continue
            if 'base' in q and x['base'] != q['base'][0]:
                continue
            if state != 'all' and (x['state'] == 'open') != (state == 'open'):
                continue
            res.append(ori_rest(x))
        return 200, res
    m = re.match(r'repos/%s/pulls/(\d+)/reviews$' % ORIGIN_REPO, p)
    if m:
        for x in s['origin']['prs']:
            if x['number'] == int(m.group(1)):
                return 200, [{'user': {'login': r['user']}, 'state': r['state'], 'commit_id': r['commit_id']}
                             for r in x.get('reviews', [])]
        return 404, {'message': 'Not Found'}
    m = re.match(r'repos/%s/commits/([0-9a-f]{40})/(check-runs|status)$' % ORIGIN_REPO, p)
    if m:
        if m.group(2) == 'check-runs':
            runs = s['origin'].get('checks', {}).get(m.group(1), [])
            return 200, {'total_count': len(runs), 'check_runs': runs}
        sts = s['origin'].get('statuses', {}).get(m.group(1), [])
        states = [x['state'] for x in sts]
        comb = ('failure' if any(x in ('failure', 'error') for x in states) else
                'pending' if not states or 'pending' in states else 'success')
        return 200, {'state': comb, 'total_count': len(sts), 'statuses': sts}
    m = re.match(r'repos/%s/pulls/(\d+)$' % ORIGIN_REPO, p)
    if m:
        for x in s['origin']['prs']:
            if x['number'] == int(m.group(1)):
                return 200, ori_rest(x)
        return 404, {'message': 'Not Found'}
    if p == 'search/issues':
        items = [{'number': x['number'], 'title': x['title']} for x in s['origin']['prs']
                 if x.get('author', 'eolivelli') == s['login']]
        return 200, {'total_count': len(items), 'items': items}
    m = re.match(r'repos/(datastax|eolivelli)/cassandra/labels/(.+)$', p)
    if m:
        labels = s['origin']['labels'] if m.group(1) == 'datastax' else s['eol']['labels']
        return (200, {'name': m.group(2)}) if m.group(2) in labels else (404, {'message': 'Not Found'})
    m = re.match(r'repos/%s/issues/(\d+)/comments$' % EOL_REPO, p)
    if m:
        for x in s['eol']['prs']:
            if x['number'] == int(m.group(1)):
                return 200, [{'body': c} for c in x.get('comments', [])]
    return 404, {'message': 'Not Found'}


def log(argv):
    if os.environ.get('MOCK_LOG'):
        with open(os.environ['MOCK_LOG'], 'a') as f:
            f.write(json.dumps(argv) + '\n')


def commit_pages(s, o, fields):
    """Prints the pages of the commits of an eolivelli PR, as gh api graphql does: the first only without --paginate.
    The cursor is not modelled: like gh, the fake walks the pages itself."""
    raw = [f.partition('=')[0] for f in o.get('--raw-field', [])]
    if sorted(raw) != ['name', 'owner', 'query'] or [f.partition('=')[0] for f in o.get('--field', [])] != ['n']:
        die('fake gh: the commits query takes query, owner and name as --raw-field and n as --field')
    if '--method' in o or fields['owner'] + '/' + fields['name'] != EOL_REPO:
        die('fake gh: unexpected GraphQL call: %s' % json.dumps(fields))
    x = [p for p in s['eol']['prs'] if p['number'] == int(fields['n'])]
    if not x:
        die('GraphQL: Could not resolve to a PullRequest with the number of %s. (repository.pullRequest)' % fields['n'])
    nodes = [{'commit': {'oid': c['oid'], 'authors': {'nodes': c['authors']}}} for c in eol_commits(x[0])]
    total = x[0].get('gh_total', len(nodes))
    size = max(1, s.get('commits_page', COMMITS_PAGE))
    for k, i in enumerate(range(0, max(len(nodes), 1), size), 1):
        if k == s.get('commits_fail_page'):
            die('gh: Bad Gateway (HTTP 502)')
        jqout({'data': {'repository': {'pullRequest': {'commits': {
            'totalCount': total, 'pageInfo': {'hasNextPage': i + size < len(nodes), 'endCursor': str(i + size)},
            'nodes': nodes[i:i + size]}}}}}, o.get('--jq'))
        if not o.get('--paginate'):
            break


def graphql(s, fields):
    """(HTTP status, body) of the GraphQL query of the review threads; anything else fails."""
    if fields.get('query') != THREADS_QUERY or set(fields) != {'query', 'owner', 'name', 'n'}:
        die('fake gh: unexpected GraphQL call: %s' % json.dumps(fields))
    if fields['owner'] + '/' + fields['name'] != ORIGIN_REPO:
        die('fake gh: GraphQL on an unexpected repository')
    for x in s['origin']['prs']:
        if x['number'] == int(fields['n']):
            th = x.get('threads', [])
            return 200, {'data': {'repository': {'pullRequest': {'reviewThreads': {
                'totalCount': len(th), 'nodes': [{'isResolved': bool(t['isResolved'])} for t in th]}}}}}
    die('GraphQL: Could not resolve to a PullRequest with the number of %s. (repository.pullRequest)' % fields['n'])


def api_merge(s, path, fields):
    """(HTTP status, body) of PUT repos/datastax/cassandra/pulls/<n>/merge, as GitHub does it for a squash."""
    m = re.match(r'repos/%s/pulls/(\d+)/merge$' % ORIGIN_REPO, path)
    if not m:
        die('fake gh: unexpected PUT %s' % path)
    if set(fields) - {'merge_method', 'sha', 'commit_title', 'commit_message'}:
        die('fake gh: unexpected fields of a merge: %s' % sorted(fields))
    if fields.get('merge_method') != 'squash':
        die('fake gh: a merge method other than squash is not expected: %s' % fields.get('merge_method'))
    x = [p for p in s['origin']['prs'] if p['number'] == int(m.group(1))]
    if not x:
        return 404, {'message': 'Not Found'}
    x = x[0]
    if x['state'] != 'open':
        return 405, {'message': 'Pull Request is not mergeable'}
    if x.get('draft'):
        return 405, {'message': 'Pull Request is still a draft'}
    head = branch_sha(ORI, x['head'])
    if os.environ.get('MOCK_PUSH_BEFORE_MERGE'):
        who = dict(os.environ, GIT_AUTHOR_NAME='Someone', GIT_AUTHOR_EMAIL='someone@example.com',
                   GIT_COMMITTER_NAME='Someone', GIT_COMMITTER_EMAIL='someone@example.com')
        moved = subprocess.run(['git', '-C', ORI, 'commit-tree', head + '^{tree}', '-p', head, '-m',
                                'pushed after the consent'], env=who, capture_output=True, text=True,
                               check=True).stdout.strip()
        subprocess.run(['git', '-C', ORI, 'update-ref', 'refs/heads/' + x['head'], moved, head], check=True)
        head = moved
    if fields.get('sha') != head:
        return 409, {'message': 'Head branch was modified. Review and try the merge again.'}
    if x.get('mergeable', True) is not True or x.get('mergeable_state', 'clean') == 'dirty':
        return 405, {'message': 'Pull Request is not mergeable'}
    base = branch_sha(ORI, x['base'])
    if git(ORI, 'merge-base', '--is-ancestor', base, head) is None:
        die('fake gh: the fake merges only a head that contains its base')
    tree = git(ORI, 'rev-parse', head + '^{tree}')
    if s['origin'].get('merge_tamper') == 'tree':
        idx = os.path.join(os.path.dirname(STATE), 'tamper.index')
        env = dict(os.environ, GIT_INDEX_FILE=idx)
        run = lambda *a, **kw: subprocess.run(['git', '-C', ORI] + list(a), env=env, capture_output=True, text=True,
                                              check=True, **kw).stdout.strip()
        run('read-tree', tree)
        blob = run('hash-object', '-w', '--stdin', input='not in the PR\n')
        run('update-index', '--add', '--cacheinfo', '100644,%s,tampered.txt' % blob)
        tree = run('write-tree')
        os.remove(idx)
    msg = fields.get('commit_title', x['title'] + ' (#%d)' % x['number'])
    if fields.get('commit_message'):
        msg += '\n\n' + fields['commit_message']
    if s['origin'].get('merge_coauthors'):
        msg += '\n\n' + '\n'.join('Co-authored-by: %s' % a for a in s['origin']['merge_coauthors'])
    env = dict(os.environ, GIT_AUTHOR_NAME=s.get('user_name', 'Enrico Olivelli'),
               GIT_AUTHOR_EMAIL=s.get('user_email', 'enrico.olivelli@ibm.com'), GIT_COMMITTER_NAME='GitHub',
               GIT_COMMITTER_EMAIL='noreply@github.com')
    squash = subprocess.run(['git', '-C', ORI, 'commit-tree', tree, '-p', base], input=msg, env=env,
                            capture_output=True, text=True, check=True).stdout.strip()
    subprocess.run(['git', '-C', ORI, 'update-ref', 'refs/heads/' + x['base'], squash, base], check=True)
    subprocess.run(['git', '-C', ORI, 'update-ref', 'refs/pull/%d/head' % x['number'], head], check=True)
    x.update(state='merged', merged_at='2026-11-19T10:00:00Z', head_sha=head, merge_commit=squash)
    s['origin'].setdefault('merges', []).append({'number': x['number'], 'sha': squash, 'message': msg})
    if s['origin'].get('delete_branch_on_merge', True):
        subprocess.run(['git', '-C', ORI, 'update-ref', '-d', 'refs/heads/' + x['head']], check=True)
        for c in s['origin']['prs']:
            if c['state'] == 'open' and c['base'] == x['head']:
                c['base'] = x['base']
    save(s)
    return 200, {'sha': squash, 'merged': True, 'message': 'Pull Request successfully merged'}


# ── curl (unauthenticated REST) ──────────────────────────────────────────────

def curl(args):
    hdr = body = url = None
    i = 0
    while i < len(args):
        a = args[i]
        if a in ('-D', '-o', '-w', '-H', '--max-time'):
            if a == '-D':
                hdr = args[i + 1]
            elif a == '-o':
                body = args[i + 1]
            i += 2
        elif a.startswith('-'):
            i += 1
        else:
            url = a
            i += 1
    prefix = 'https://api.github.com/'
    if not url or not url.startswith(prefix) or not hdr or not body:
        die('fake curl: unexpected call: %s' % ' '.join(args), 2)
    s = load()
    s['curl_calls'] = s.get('curl_calls', 0) + 1
    save(s)
    if s.get('rate_exhausted'):
        code, obj, left = 403, {'message': 'API rate limit exceeded'}, 0
    else:
        code, obj = rest(url[len(prefix):])
        left = max(0, 60 - s['curl_calls'])
    with open(hdr, 'w') as f:
        f.write('HTTP/2 %d\r\nx-ratelimit-remaining: %d\r\nx-ratelimit-reset: 1793300000\r\n\r\n' % (code, left))
    with open(body, 'w') as f:
        f.write(json.dumps(obj))
    sys.stdout.write(str(code))


# ── gh ───────────────────────────────────────────────────────────────────────

def opts(cmd, args):
    allowed = FLAGS[cmd]
    o = {}
    pos = []
    i = 0
    while i < len(args):
        a = args[i]
        if a.startswith('--'):
            if a not in allowed:
                die('unknown flag: %s\n\nUsage:  gh %s [flags]' % (a, ' '.join(cmd)))
            if allowed[a]:
                o[a] = True
                i += 1
            else:
                if i + 1 >= len(args):
                    die('flag needs an argument: %s' % a)
                if a in MULTI:
                    o.setdefault(a, []).append(args[i + 1])
                else:
                    o[a] = args[i + 1]
                i += 2
        else:
            pos.append(a)
            i += 1
    return o, pos


def find(lst, n):
    for x in lst:
        if x['number'] == int(n):
            return x
    die('GraphQL: Could not resolve to a PullRequest with the number of %s. (repository.pullRequest)' % n)


def gh(args):
    s = load()
    if args[:2] == ['auth', 'status']:
        opts(('auth', 'status'), args[2:])
        if s.get('auth_fail'):
            die('You are not logged into any GitHub hosts. To log in, run: gh auth login')
        return
    if args[:1] == ['api']:
        o, pos = opts(('api',), args[1:])
        if len(pos) != 1:
            die('accepts 1 arg(s), received %d' % len(pos))
        fields = {}
        for f in o.get('--raw-field', []) + o.get('--field', []):
            k, eq, v = f.partition('=')
            if not eq:
                die('field "%s" requires a value separated by an \'=\' sign' % f)
            fields[k] = v
        if pos[0] == 'graphql' and fields.get('query') == COMMITS_QUERY:
            commit_pages(s, o, fields)
            return
        elif pos[0] == 'graphql':
            if fields.get('owner') == 'datastax' and s.get('saml'):
                saml_error(s)
            code, obj = graphql(s, fields)
        elif 'datastax' in pos[0] and s.get('saml'):
            saml_error(s)
        elif o.get('--method', 'GET') == 'PUT':
            code, obj = api_merge(s, pos[0], fields)
        elif o.get('--method', 'GET') != 'GET' or fields:
            die('fake gh: unexpected api call: gh %s' % ' '.join(args))
        else:
            code, obj = rest(pos[0])
        if code != 200:
            die('gh: %s (HTTP %d)' % (obj.get('message', 'error'), code))
        jqout(obj, o.get('--jq'))
        return
    if args[:2] == ['label', 'create']:
        o, pos = opts(('label', 'create'), args[2:])
        key = 'origin' if o['--repo'] == ORIGIN_REPO else 'eol'
        if key == 'origin' and s.get('saml'):
            saml_error(s)
        if pos[0] in s[key]['labels']:
            die('label with name "%s" already exists; use `--force` to update its color and description' % pos[0])
        s[key]['labels'].append(pos[0])
        save(s)
        return
    if len(args) < 2 or args[0] != 'pr' or ('pr', args[1]) not in FLAGS:
        die('fake gh: unsupported command: gh %s' % ' '.join(args))
    sub = args[1]
    o, pos = opts(('pr', sub), args[2:])
    repo = o.get('--repo')
    if repo not in (ORIGIN_REPO, EOL_REPO):
        die('fake gh: unexpected --repo %s' % repo)
    ori = repo == ORIGIN_REPO
    if ori and s.get('saml'):
        saml_error(s)
    if sub == 'list':
        if ori:
            res = [{'number': x['number'],
                    'headRepositoryOwner': {'login': x.get('head_repo', ORIGIN_REPO).split('/')[0]}}
                   for x in s['origin']['prs'] if x['head'] == o['--head']]
            res = [pick_fields(r, o['--json'], ORIGIN_LIST_FIELDS) for r in res]
        else:
            if o.get('--state') != 'open':
                die('fake gh: pr list on %s is only expected with --state open' % EOL_REPO)
            res = [pick_fields(eol_obj(x), o['--json'], EOL_FIELDS) for x in s['eol']['prs']
                   if x.get('state', 'OPEN') == 'OPEN' and ('--label' not in o or o['--label'] in x.get('labels', []))
                   and ('--head' not in o or o['--head'] == x['head'])]
        jqout(res, o.get('--jq'))
        return
    if sub == 'view':
        if ori:
            x = find(s['origin']['prs'], pos[0])
            st = {'open': 'OPEN', 'merged': 'MERGED'}.get(x['state'], 'CLOSED')
            obj = pick_fields({'state': st, 'baseRefName': x['base'], 'number': x['number']}, o['--json'],
                              ORIGIN_VIEW_FIELDS)
        else:
            obj = pick_fields(eol_obj(find(s['eol']['prs'], pos[0])), o['--json'], EOL_FIELDS)
        jqout(obj, o.get('--jq'))
        return
    if sub == 'create':
        head = o['--head']
        bare = ORI if ori else EOL
        key = 'origin' if ori else 'eol'
        if os.environ.get('MOCK_FAIL_CREATE') == head:
            die('pull request create failed: GraphQL: something went wrong (mock)')
        if any(x['head'] == head and x.get('state', 'OPEN').lower() == 'open' for x in s[key]['prs']):
            die('a pull request for branch "%s" into branch "%s" already exists' % (head, o['--base']))
        if not branch_sha(bare, head):
            die("pull request create failed: GraphQL: Head sha can't be blank, Head ref must be a branch")
        if not branch_sha(bare, o['--base']):
            die('pull request create failed: GraphQL: Base ref must be a branch')
        if not git(bare, 'rev-list', '-n', '1', 'refs/heads/%s..refs/heads/%s' % (o['--base'], head)):
            die('pull request create failed: GraphQL: No commits between %s and %s (createPullRequest)'
                % (o['--base'], head))
        lab = o.get('--label')
        if lab and lab not in s[key]['labels']:
            die("could not add label: '%s' not found" % lab)
        with open(o['--body-file']) as f:
            body = f.read()
        if ori:
            n = max([9000] + [x['number'] for x in s['origin']['prs']]) + 1
            s['origin']['prs'].append({'number': n, 'title': o['--title'], 'head': head, 'base': o['--base'],
                                       'state': 'open', 'draft': bool(o.get('--draft')),
                                       'labels': [lab] if lab else [], 'body': body, 'author': s['login']})
        else:
            n = max([500] + [x['number'] for x in s['eol']['prs']]) + 1
            s['eol']['prs'].append({'number': n, 'title': o['--title'], 'head': head, 'base': o['--base'],
                                    'state': 'OPEN', 'draft': bool(o.get('--draft')), 'labels': [lab] if lab else [],
                                    'body': body})
        save(s)
        if ori:
            subprocess.run(['git', '-C', ORI, 'update-ref', 'refs/pull/%d/head' % n, branch_sha(ORI, head)],
                           check=True)
        print('https://github.com/%s/pull/%d' % (repo, n))
        return
    if sub == 'edit':
        x = find(s['origin']['prs'] if ori else s['eol']['prs'], pos[0])
        if '--base' in o:
            if os.environ.get('MOCK_FAIL_EDIT_BASE') == '%s:%s' % (repo, pos[0]):
                die('failed to update base (mock)')
            if not branch_sha(ORI if ori else EOL, o['--base']):
                die('GraphQL: Proposed base branch does not exist (updatePullRequest)')
            x['base'] = o['--base']
        if '--title' in o or '--body-file' in o:
            if not ori:
                die('fake gh: a title or body edit is only expected on %s' % ORIGIN_REPO)
            if x['state'] != 'open':
                die('fake gh: the skill never edits the text of a %s PR' % x['state'])
            if '--title' in o:
                x['title'] = o['--title']
            if '--body-file' in o:
                with open(o['--body-file']) as f:
                    x['body'] = f.read()
            s['origin'].setdefault('text_edits', []).append(x['number'])
        if '--add-label' in o:
            labels = s['origin']['labels'] if ori else s['eol']['labels']
            if o['--add-label'] not in labels:
                die("'%s' not found" % o['--add-label'])
            if o['--add-label'] not in x.setdefault('labels', []):
                x['labels'].append(o['--add-label'])
        save(s)
        print('https://github.com/%s/pull/%s' % (repo, pos[0]))
        return
    if sub == 'ready':
        if not ori:
            die('fake gh: pr ready is only expected on %s' % ORIGIN_REPO)
        x = find(s['origin']['prs'], pos[0])
        if x['state'] != 'open':
            die('Pull request %s#%s is closed. Only draft pull requests can be marked as "ready for review"'
                % (repo, pos[0]))
        x['draft'] = False
        save(s)
        print('Pull request %s#%s is marked as "ready for review"' % (repo, pos[0]))
        return
    if sub == 'comment':
        if ori:
            die('fake gh: pr comment is only expected on %s' % EOL_REPO)
        x = find(s['eol']['prs'], pos[0])
        x.setdefault('comments', []).append(o['--body'])
        save(s)
        print('https://github.com/%s/pull/%s#issuecomment-1' % (repo, pos[0]))
        return


if __name__ == '__main__':
    log(sys.argv[1:])
    if len(sys.argv) < 2 or sys.argv[1] not in ('gh', 'curl'):
        die('usage: fakegh.py gh|curl <arguments>', 2)
    if sys.argv[1] == 'curl':
        curl(sys.argv[2:])
    else:
        gh(sys.argv[2:])
