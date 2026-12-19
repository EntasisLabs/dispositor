import pathlib
import tempfile
import unittest
import distribution as d


class Contract(unittest.TestCase):
    def test_inputs(self):
        d.validate(d.version(), 'a'*40, '123')
        for args in [('v'+d.version(), 'a'*40, '123'), (d.version(), '$(id)', '123'), (d.version(), 'a'*40, '1;id')]:
            with self.assertRaises(ValueError):
                d.validate(*args)

    def test_manifest(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = pathlib.Path(tmp)
            for p in d.PLATFORMS:
                (root / f'dispositor-{d.version()}-{p}.tar.gz').write_bytes(p.encode())
            m = d.manifest(d.version(), 'a'*40, 'ghcr.io/entasislabs/dispositor@sha256:'+'b'*64, root)
            self.assertEqual(len(m['downloads']), 3)
            self.assertEqual(m['downloads'][0]['sha256'], d.digest(root / f'dispositor-{d.version()}-linux-x86_64.tar.gz'))
            base = f'{d.RELEASE_BASE}/download/v{d.version()}'
            self.assertEqual({(a['platform'], a['arch']) for a in m['downloads']},
                             {('linux', 'x86_64'), ('linux', 'arm64'), ('macos', 'arm64')})
            for download, platform in zip(m['downloads'], d.PLATFORMS):
                self.assertEqual(download['url'], f'{base}/dispositor-{d.version()}-{platform}.tar.gz')
            for key, name in [('compose', 'compose.yaml'), ('checksums', 'SHA256SUMS'), ('release', 'release.json')]:
                self.assertEqual(m[key], f'{base}/{name}')
            with self.assertRaises(ValueError):
                d.manifest(d.version(), 'a'*40, 'ghcr.io/entasislabs/dispositor:latest', root)

# Import the executable without executing its entry point.
import importlib.util
import json
import os
import subprocess
from unittest.mock import patch
spec = importlib.util.spec_from_file_location('publisher', pathlib.Path(__file__).with_name('distribution-publish.py'))
p = importlib.util.module_from_spec(spec)
spec.loader.exec_module(p)


class MemoryR2(p.R2):
    def __init__(self, root):
        self.scratch = root / 'readback'
        self.objects = {}
        self.writes = []

    def get(self, key):
        self.scratch.unlink(missing_ok=True)
        if key not in self.objects:
            return None
        self.scratch.write_bytes(self.objects[key])
        return '"' + d.digest(self.scratch) + '"'

    def put(self, key, path, cache, condition):
        old = self.get(key)
        if condition == ['--if-none-match', '*'] and old is not None:
            raise RuntimeError('already exists')
        if condition[0] == '--if-match' and old != condition[1]:
            raise RuntimeError('changed concurrently')
        self.objects[key] = path.read_bytes()
        self.writes.append((key, cache, condition))


class Publication(unittest.TestCase):
    def test_provenance_rejects_pr_wrong_sha_workflow_and_failed_run(self):
        good = dict(event='workflow_dispatch', head_branch='main', head_sha='a'*40,
                    status='completed', conclusion='success', path='.github/workflows/distribution-candidate.yml',
                    head_repository=dict(full_name=p.REPO))
        p.verify_run(good, 'a'*40)
        for field, bad in [('event', 'pull_request'), ('head_sha', 'b'*40), ('head_branch', 'other'),
                           ('conclusion', 'failure'), ('path', '.github/workflows/linux.yml'), ('head_repository', {})]:
            with self.assertRaises(ValueError):
                p.verify_run({**good, field: bad}, 'a'*40)

    def test_immutable_and_latest_retry(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = pathlib.Path(tmp)
            r = MemoryR2(root)
            asset = root / 'asset'
            asset.write_bytes(b'first')
            r.immutable('releases/v1.0.0/asset', asset)
            r.immutable('releases/v1.0.0/asset', asset)
            self.assertEqual(len(r.writes), 1)
            asset.write_bytes(b'different')
            with self.assertRaises(ValueError):
                r.immutable('releases/v1.0.0/asset', asset)
            self.assertEqual(r.objects['releases/v1.0.0/asset'], b'first')
            asset.write_text('{"version":"1.0.0","commit":"a"}')
            r.latest(asset)
            r.latest(asset)
            self.assertEqual(len(r.writes), 2)
            asset.write_text('{"version":"1.0.0","commit":"b"}')
            with self.assertRaises(ValueError):
                r.latest(asset)
            asset.write_text('{"version":"1.1.0"}')
            r.latest(asset)
            self.assertEqual(r.writes[-1][2][0], '--if-match')
            asset.write_text('{"version":"1.0.0"}')
            with self.assertRaises(ValueError):
                r.latest(asset)

    def test_publish_never_promotes_if_release_fails_and_retries_same_bytes(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = pathlib.Path(tmp)
            store = MemoryR2(root)
            v = d.version()
            image = p.IMAGE + '@sha256:' + 'b'*64
            order = []
            def candidate(run, sha, version, dest):
                folders = {}
                for plat in d.PLATFORMS:
                    folder = dest / plat
                    folder.mkdir()
                    (folder / f'dispositor-{v}-{plat}.tar.gz').write_bytes(plat.encode())
                    (folder / 'image.oci.tar').write_bytes(plat.encode())
                    folders[plat] = folder
                return folders
            def release(paths):
                order.append('release')
                assets = {p.name: p for p in paths}
                self.assertEqual(assets['latest.json'].read_bytes(), assets['release.json'].read_bytes())
                for name, path in assets.items():
                    if name != 'SHA256SUMS':
                        self.assertIn(f'{d.digest(path)}  {name}\n', assets['SHA256SUMS'].read_text())
                if order.count('release') == 1:
                    raise RuntimeError('simulated release failure')
            env = dict(MIRROR_R2='true', DOWNLOAD_BASE_URL='https://downloads.example.com', AWS_ACCESS_KEY_ID='fixture', AWS_SECRET_ACCESS_KEY='fixture')
            with patch.dict(os.environ, env, clear=True), patch.object(p, 'check_latest'), patch.object(p, 'preflight', return_value=(v, 'a'*40, '123')), \
                 patch.object(p, 'fetch_candidate', side_effect=candidate), patch.object(p, 'R2', return_value=store), \
                 patch.object(p, 'publish_images', return_value=image), patch.object(p, 'GitHubRelease') as github, \
                 patch.object(p, 'public_verify'):
                github.return_value.publish.side_effect = release
                with self.assertRaises(RuntimeError):
                    p.publish()
                self.assertNotIn('latest.json', store.objects)
                writes = len(store.writes)
                p.publish()
                self.assertEqual(writes, 0)
                self.assertEqual(len(store.writes), 9)
                self.assertEqual(store.objects['latest.json'], store.objects[f'releases/v{v}/release.json'])
                with patch.dict(os.environ, {}, clear=True), patch.object(p, 'R2') as disabled:
                    p.publish()
                    disabled.assert_not_called()
                with patch.dict(os.environ, {'MIRROR_R2': 'true'}, clear=True):
                    before = len(order)
                    with self.assertRaises(ValueError):
                        p.publish()
                    self.assertEqual(len(order), before + 1)  # primary finished before mirror error

    def test_default_never_touches_r2_even_with_stale_settings(self):
        with tempfile.TemporaryDirectory() as tmp, patch.dict(os.environ, {'DOWNLOAD_BASE_URL': 'invalid'}, clear=True), patch.object(p, 'R2') as r2:
            self.assertIsNone(p.mirror_config(pathlib.Path(tmp)))
            r2.assert_not_called()
        with tempfile.TemporaryDirectory() as tmp, patch.dict(os.environ, {'MIRROR_R2': 'true'}, clear=True):
            with self.assertRaises(ValueError):
                p.mirror_config(pathlib.Path(tmp))

    def test_reservation_rejects_different_candidate_without_clobber(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = pathlib.Path(tmp) / 'candidate.json'
            path.write_bytes(b'original reservation')
            release = p.GitHubRelease.__new__(p.GitHubRelease)
            release.tag, release.id = 'v1.0.0', 1
            existing = {'draft': True, 'assets': [{'name': path.name, 'digest': 'sha256:' + d.digest(path)}]}
            with patch.object(release, 'read', return_value=existing), patch.object(p.subprocess, 'run') as run:
                release.asset(path)
                path.write_bytes(b'different candidate')
                with self.assertRaises(ValueError):
                    release.asset(path)
                run.assert_not_called()

    def test_anonymous_registry_inspection_ignores_saved_credentials(self):
        with patch.object(p.subprocess, 'run', return_value=subprocess.CompletedProcess([], 0, b'{}', b'')) as run:
            p.raw_image(p.IMAGE + ':0.1.0', None)
            self.assertIn('--no-creds', run.call_args.args[0])
            self.assertNotIn('--authfile', run.call_args.args[0])

    def test_latest_rejects_downgrade(self):
        with patch.object(p, 'optional_gh', return_value={'tag_name': 'v1.10.0'}):
            with self.assertRaises(ValueError):
                p.check_latest('1.9.0')
            p.check_latest('1.10.0')
            p.check_latest('2.0.0')

    def test_github_latest_only_after_public_verification(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = pathlib.Path(tmp) / 'latest.json'
            path.write_bytes(b'manifest')
            release = p.GitHubRelease.__new__(p.GitHubRelease)
            release.tag, release.v, release.id = 'v1.0.0', '1.0.0', 1
            draft = {'draft': True, 'assets': []}
            public = {'draft': False, 'assets': []}
            with patch.object(release, 'read', side_effect=[draft, draft, public]), patch.object(release, 'asset'), \
                 patch.object(p, 'preflight'), patch.object(p, 'check_latest'), patch.object(p.subprocess, 'run') as run, \
                 patch.object(p, 'public_verify', side_effect=ValueError('wrong bytes')):
                with self.assertRaises(ValueError):
                    release.publish([path])
                self.assertEqual(run.call_count, 1)
                self.assertIn('--latest=false', run.call_args.args[0])
            with patch.object(release, 'read', return_value=public), patch.object(release, 'asset'), \
                 patch.object(p, 'preflight'), patch.object(p, 'check_latest', return_value=None), \
                 patch.object(p.subprocess, 'run') as run, patch.object(p, 'gh', return_value={'id': 1}), \
                 patch.object(p, 'public_verify') as verify:
                release.publish([path])
                self.assertIn('--latest=true', run.call_args.args[0])
                self.assertEqual(verify.call_args_list[0].args[0], f'{d.RELEASE_BASE}/download/v1.0.0/latest.json')
                self.assertEqual(verify.call_args_list[1].args[0], f'{d.RELEASE_BASE}/latest/download/latest.json')

    def test_r2_errors_are_not_absence(self):
        with tempfile.TemporaryDirectory() as tmp, patch.dict(os.environ, {'R2_ENDPOINT': 'https://'+'a'*32+'.r2.cloudflarestorage.com', 'R2_BUCKET': 'fixture'}):
            r = p.R2(pathlib.Path(tmp))
            with patch.object(r, 'call', return_value=subprocess.CompletedProcess([], 1, b'', b'AccessDenied')):
                with self.assertRaises(RuntimeError):
                    r.get('asset')
            with patch.object(r, 'call', return_value=subprocess.CompletedProcess([], 1, b'', b'(NoSuchKey)')):
                self.assertIsNone(r.get('asset'))
