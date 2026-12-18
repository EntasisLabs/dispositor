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
            m = d.manifest(d.version(), 'a'*40, 'https://downloads.example.com', 'ghcr.io/entasislabs/dispositor@sha256:'+'b'*64, root)
            self.assertEqual(len(m['downloads']), 3)
            self.assertEqual(m['downloads'][0]['sha256'], d.digest(root / f'dispositor-{d.version()}-linux-x86_64.tar.gz'))
            with self.assertRaises(ValueError):
                d.manifest(d.version(), 'a'*40, 'https://example.com/evil', m['docker']['digest'], root)
