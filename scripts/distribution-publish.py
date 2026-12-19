#!/usr/bin/env python3
"""Promote only successful exact-main manual candidate artifacts. No rebuild."""
import hashlib
import json
import os
import pathlib
import re
import subprocess
import sys
import tempfile
import urllib.request
import zipfile

import distribution as d

REPO = d.REPO
IMAGE = 'ghcr.io/entasislabs/dispositor'


def cmd(*args, **kwargs):
    return subprocess.check_output(args, **kwargs)


def gh(path):
    return json.loads(cmd('gh', 'api', f'repos/{REPO}/{path}'))


def verify_run(run, sha):
    required = dict(event='workflow_dispatch', head_branch='main', head_sha=sha,
                    status='completed', conclusion='success', path='.github/workflows/distribution-candidate.yml')
    if any(run.get(k) != v for k, v in required.items()) or run.get('head_repository', {}).get('full_name') != REPO:
        raise ValueError('Candidate is not a successful manual run from exact main SHA')


def preflight():
    v, sha, run = (os.environ[k] for k in ('VERSION', 'GITHUB_SHA', 'CANDIDATE_RUN'))
    d.validate(v, sha, run)
    if os.environ.get('GITHUB_REF') != 'refs/heads/main' or os.environ.get('GITHUB_REPOSITORY') != REPO:
        raise ValueError('Publication requires official main')
    if cmd('git', 'rev-parse', 'HEAD').decode().strip() != sha or gh('git/ref/heads/main')['object']['sha'] != sha:
        raise ValueError('Main moved; create a candidate for current main')
    verify_run(gh(f'actions/runs/{run}'), sha)
    baseline = gh(f'actions/workflows/linux.yml/runs?branch=main&head_sha={sha}&event=push&status=success')['workflow_runs']
    if not any(r['head_sha'] == sha and r['conclusion'] == 'success' for r in baseline):
        raise ValueError('Exact-main Linux recovery CI must pass before publication')
    return v, sha, run


def fetch_candidate(run, sha, v, root):
    artifacts = gh(f'actions/runs/{run}/artifacts?per_page=100')['artifacts']
    results = {}
    for platform in d.PLATFORMS:
        matches = [a for a in artifacts if a['name'] == f'distribution-{platform}-{sha}' and not a['expired']]
        if len(matches) != 1:
            raise ValueError(f'Missing unique candidate for {platform}')
        a = matches[0]
        archive = root / f'{platform}.zip'
        with archive.open('wb') as f:
            subprocess.run(['gh', 'api', f'repos/{REPO}/actions/artifacts/{a["id"]}/zip'], stdout=f, check=True)
        if a.get('digest') != 'sha256:' + d.digest(archive):
            raise ValueError('Artifact archive digest mismatch')
        directory = root / platform
        directory.mkdir()
        names = {f'dispositor-{v}-{platform}.tar.gz', 'BUILD.txt', 'smoke.json'}
        if platform.startswith('linux'):
            names |= {'image.oci.tar', 'image-manifest.json', 'compose.json', 'compose-inspect.json'}
        with zipfile.ZipFile(archive) as z:
            if set(z.namelist()) != names or len(z.namelist()) != len(names):
                raise ValueError('Unexpected artifact members')
            z.extractall(directory)
        archive.unlink()
        metadata = (directory / 'BUILD.txt').read_text().splitlines()
        if metadata[:4] != [f'version={v}', f'commit={sha}', 'profile=release', f'platform={platform}']:
            raise ValueError('Artifact metadata mismatch')
        results[platform] = directory
    return results


def canonical(obj):
    return (json.dumps(obj, sort_keys=True, indent=2) + '\n').encode()


def sha_bytes(data):
    return hashlib.sha256(data).hexdigest()


def require_equal(actual, expected, label):
    if actual != expected:
        raise ValueError(f'Conflicting immutable content: {label}')


class R2:
    def __init__(self, root):
        endpoint, bucket = (os.environ[k] for k in ('R2_ENDPOINT', 'R2_BUCKET'))
        if not re.fullmatch(r'https://[0-9a-f]{32}\.r2\.cloudflarestorage\.com', endpoint) or not re.fullmatch(r'[a-z0-9][a-z0-9-]{1,61}[a-z0-9]', bucket):
            raise ValueError('Invalid R2 endpoint or bucket')
        self.prefix = ['aws', '--endpoint-url', endpoint, 's3api']
        self.bucket = bucket
        self.scratch = root / 'r2-readback'

    def call(self, action, key, *args):
        return subprocess.run(self.prefix + [action, '--bucket', self.bucket, '--key', key, *args], capture_output=True)

    def get(self, key):
        self.scratch.unlink(missing_ok=True)
        r = self.call('get-object', key, str(self.scratch))
        if r.returncode:
            if b'(NoSuchKey)' in r.stderr:
                return None
            raise RuntimeError(f'R2 read failed for {key}')
        return json.loads(r.stdout)['ETag']

    def put(self, key, path, cache, condition):
        kind = 'application/json' if key.endswith('.json') else 'application/gzip' if key.endswith('.gz') else 'text/plain'
        r = self.call('put-object', key, '--body', str(path), '--content-type', kind,
                      '--cache-control', cache, *condition)
        if r.returncode:
            raise RuntimeError(f'Conditional R2 write failed for {key}; retry same candidate')

    def immutable(self, key, path):
        if self.get(key) is None:
            self.put(key, path, 'public, max-age=31536000, immutable', ['--if-none-match', '*'])
            self.get(key)
        require_equal(d.digest(self.scratch), d.digest(path), key)

    def latest(self, path):
        etag = self.get('latest.json')
        if etag is not None:
            old = json.loads(self.scratch.read_bytes())
            new = json.loads(path.read_bytes())
            if not may_promote(old, new):
                return
            condition = ['--if-match', etag]
        else:
            condition = ['--if-none-match', '*']
        self.put('latest.json', path, 'no-cache, max-age=0, must-revalidate', condition)
        self.get('latest.json')
        require_equal(d.digest(self.scratch), d.digest(path), 'latest.json')


def may_promote(old, new):
    def number(m):
        v = m['version']
        if not re.fullmatch(r'(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)', v):
            raise ValueError('Invalid existing latest version')
        return tuple(map(int, v.split('.')))
    if number(old) > number(new):
        raise ValueError('Refusing latest downgrade')
    if number(old) == number(new):
        require_equal(old, new, 'latest.json')
    return number(old) < number(new)


def raw_image(ref, auth):
    r = subprocess.run(['skopeo', 'inspect', *(['--no-creds'] if auth is None else ['--authfile', str(auth)]), '--raw', f'docker://{ref}'], capture_output=True)
    if r.returncode:
        if b'manifest unknown' in r.stderr.lower() or b'name unknown' in r.stderr.lower():
            return None
        raise RuntimeError('Registry read failed (check package access)')
    return r.stdout


def publish_images(v, candidates, root):
    auth = root / 'registry-auth.json'
    subprocess.run(['skopeo', 'login', '--authfile', str(auth), '--username', os.environ['GITHUB_ACTOR'], '--password-stdin', 'ghcr.io'], input=os.environ['GH_TOKEN'].encode(), check=True)
    refs = {}
    for platform, arch in [('linux-x86_64', 'amd64'), ('linux-arm64', 'arm64')]:
        folder = candidates[platform]
        source = f'oci-archive:{folder / "image.oci.tar"}:dispositor'
        expected = (folder / 'image-manifest.json').read_bytes()
        require_equal(cmd('skopeo', 'inspect', '--raw', source), expected, platform)
        ref = f'{IMAGE}:{v}-{arch}'
        existing = raw_image(ref, auth)
        if existing is None:
            subprocess.run(['skopeo', 'copy', '--preserve-digests', '--dest-authfile', str(auth), source, 'docker://' + ref], check=True)
        require_equal(raw_image(ref, auth), expected, ref)
        refs[arch] = 'sha256:' + sha_bytes(expected)
    # Build index only from already verified digest references; never replace a conflicting tag.
    ref = f'{IMAGE}:{v}'
    existing = raw_image(ref, auth)
    if existing is None:
        subprocess.run(['docker', 'login', 'ghcr.io', '-u', os.environ['GITHUB_ACTOR'], '--password-stdin'], input=os.environ['GH_TOKEN'].encode(), check=True)
        subprocess.run(['docker', 'buildx', 'imagetools', 'create', '-t', ref, *[f'{IMAGE}@{value}' for value in refs.values()]], check=True)
        existing = raw_image(ref, auth)
    descriptors = json.loads(existing)['manifests']
    require_equal(len(descriptors), 2, ref)
    require_equal({entry['platform']['architecture']: entry['digest'] for entry in descriptors if entry['platform']['os'] == 'linux'}, refs, ref)
    immutable = IMAGE + '@sha256:' + sha_bytes(existing)
    # Public customers must be able to fetch both index and architecture manifests without credentials.
    try:
        require_equal(raw_image(immutable, None), existing, 'public image index')
    except RuntimeError as exc:
        raise RuntimeError('GHCR anonymous index unavailable; verify package public visibility and retry the same candidate') from exc
    for arch, digest in refs.items():
        require_equal(raw_image(f'{IMAGE}@{digest}', None), (candidates['linux-x86_64' if arch == 'amd64' else 'linux-arm64'] / 'image-manifest.json').read_bytes(), 'public image manifest')
    for arch, digest in refs.items():
        subprocess.run(['skopeo', 'copy', '--preserve-digests', '--src-no-creds', f'docker://{IMAGE}@{digest}', f'oci:{root / ("public-image-" + arch)}:verified'], check=True)
    return immutable


def public_verify(url, path):
    with urllib.request.urlopen(url, timeout=120) as response:
        require_equal(hashlib.file_digest(response, 'sha256').hexdigest(), d.digest(path), url)


def optional_gh(path):
    # Only an explicit 404 means absence; other failures must abort.
    r = subprocess.run(['gh', 'api', f'repos/{REPO}/{path}'], capture_output=True)
    if r.returncode:
        if b'HTTP 404' in r.stderr:
            return None
        raise RuntimeError('GitHub read failed')
    return json.loads(r.stdout)


def check_latest(v):
    latest = optional_gh('releases/latest')
    if latest is not None:
        tag = latest['tag_name']
        if not tag.startswith('v'):
            raise ValueError('Unexpected existing latest tag')
        # Use the same strict numeric comparison as the optional mirror.
        may_promote({'version': tag[1:]}, {'version': v})
    return latest


class GitHubRelease:
    def __init__(self, v, sha, reservation):
        self.tag = f'v{v}'
        self.v = v
        ref = optional_gh(f'git/ref/tags/{self.tag}')
        if ref is None:
            subprocess.run(['gh', 'api', '-X', 'POST', f'repos/{REPO}/git/refs', '-f', f'ref=refs/tags/{self.tag}', '-f', f'sha={sha}'], check=True)
            ref = gh(f'git/ref/tags/{self.tag}')
        require_equal((ref['object']['type'], ref['object']['sha']), ('commit', sha), 'tag')
        release = self.find()
        if release is None:
            subprocess.run(['gh', 'release', 'create', self.tag, '--repo', REPO, '--verify-tag', '--draft', '--latest=false', '--title', f'Dispositor {v}', '--notes', f'Source commit: {sha}'], check=True)
            release = self.find()
            if release is None:
                raise ValueError('Draft creation not visible')
        self.id = release['id']
        if release['prerelease']:
            raise ValueError('Expected stable release')
        # Reserve exact run and bytes before any registry mutation. Never adopt
        # a populated release without a matching existing reservation.
        if release['assets'] and not any(a['name'] == reservation.name for a in release['assets']):
            raise ValueError('Existing release lacks candidate reservation')
        self.asset(reservation)

    def find(self):
        pages = json.loads(cmd('gh', 'api', '--paginate', '--slurp', f'repos/{REPO}/releases?per_page=100'))
        matches = [r for page in pages for r in page if r['tag_name'] == self.tag]
        if len(matches) > 1:
            raise ValueError('Multiple releases for tag')
        return matches[0] if matches else None

    def read(self):
        return gh(f'releases/{self.id}')

    def asset(self, path):
        release = self.read()
        assets = {a['name']: a for a in release['assets']}
        if path.name not in assets:
            if not release['draft']:
                raise ValueError('Published GitHub release missing assets')
            subprocess.run(['gh', 'release', 'upload', self.tag, str(path), '--repo', REPO], check=True)
        asset = next(a for a in self.read()['assets'] if a['name'] == path.name)
        require_equal(asset.get('digest'), 'sha256:' + d.digest(path), path.name)

    def publish(self, files):
        if {a['name'] for a in self.read()['assets']} - {p.name for p in files}:
            raise ValueError('Unexpected existing GitHub assets')
        for path in files:
            self.asset(path)
        preflight()
        check_latest(self.v)
        if self.read()['draft']:
            subprocess.run(['gh', 'release', 'edit', self.tag, '--repo', REPO, '--draft=false', '--latest=false'], check=True)
        require_equal(self.read()['draft'], False, 'GitHub release visibility')
        for path in files:
            public_verify(f'{d.RELEASE_BASE}/download/{self.tag}/{path.name}', path)
        # Only select Latest after checking all public versioned bytes. GitHub
        # owns the redirect (not a separate, transactionally updated object).
        preflight()
        latest = check_latest(self.v)
        if latest is None or latest['id'] != self.id:
            subprocess.run(['gh', 'release', 'edit', self.tag, '--repo', REPO, '--latest=true'], check=True)
        require_equal(gh('releases/latest')['id'], self.id, 'GitHub latest release')
        public_verify(f'{d.RELEASE_BASE}/latest/download/latest.json', next(p for p in files if p.name == 'latest.json'))


def mirror_config(root):
    enabled = os.environ.get('MIRROR_R2', 'false')
    if enabled == 'false':
        return None
    if enabled != 'true':
        raise ValueError('MIRROR_R2 must be true or false')
    if not all(os.environ.get(k) for k in ('AWS_ACCESS_KEY_ID', 'AWS_SECRET_ACCESS_KEY')):
        raise ValueError('Missing optional R2 environment secrets')
    base = os.environ['DOWNLOAD_BASE_URL']
    if not re.fullmatch(r'https://[a-zA-Z0-9.-]+', base):
        raise ValueError('Invalid mirror download origin')
    return R2(root), base


def publish():
    v, sha, run = preflight()
    check_latest(v)
    with tempfile.TemporaryDirectory() as tmp:
        root = pathlib.Path(tmp)
        candidates = fetch_candidate(run, sha, v, root)
        files = root / 'public'
        files.mkdir()
        import shutil
        for platform, folder in candidates.items():
            name = f'dispositor-{v}-{platform}.tar.gz'
            shutil.move(folder / name, files / name)
        shutil.copy(d.ROOT / 'distribution/compose.yaml', files)
        reservation = files / 'candidate.json'
        reservation.write_bytes(canonical(dict(version=v, sha=sha, run=run,
            files={p.name: d.digest(p) for p in sorted(files.iterdir())},
            images={p: d.digest(f / 'image.oci.tar') for p, f in candidates.items() if p.startswith('linux')})))
        preflight()
        release = GitHubRelease(v, sha, reservation)
        image = publish_images(v, candidates, root)
        manifest = canonical(d.manifest(v, sha, image, files))
        (files / 'release.json').write_bytes(manifest)
        (files / 'latest.json').write_bytes(manifest)
        (files / 'SHA256SUMS').write_text(''.join(f'{d.digest(p)}  {p.name}\n' for p in sorted(files.iterdir())))
        paths = sorted(files.iterdir())
        release.publish(paths)
        # Optional mirror is downstream of the authoritative GitHub release.
        # Mirror failure does not roll back a successful GitHub publication.
        mirror = mirror_config(root)
        if mirror is not None:
            r2, base = mirror
            prefix = f'releases/v{v}/'
            for p in paths:
                r2.immutable(prefix + p.name, p)
                public_verify(f'{base}/{prefix}{p.name}', p)
            r2.latest(files / 'release.json')
            public_verify(f'{base}/latest.json', files / 'release.json')


if __name__ == '__main__':
    if sys.argv[1:] == ['preflight']:
        preflight()
    elif sys.argv[1:] == ['publish']:
        publish()
    else:
        raise SystemExit('preflight or publish required')
