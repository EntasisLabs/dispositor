#!/usr/bin/env python3
"""Release contract and publication preflight (standard library only)."""
import hashlib
import json
import pathlib
import re
import sys
import tomllib

ROOT = pathlib.Path(__file__).resolve().parents[1]
PLATFORMS = ('linux-x86_64', 'linux-arm64', 'macos-arm64')


def version():
    value = tomllib.loads((ROOT / 'Cargo.toml').read_text())['workspace']['package']['version']
    if not re.fullmatch(r'(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)', value):
        raise ValueError('Only stable MAJOR.MINOR.PATCH versions supported')
    return value


def validate(v, sha, run):
    if v != version() or not re.fullmatch(r'[0-9a-f]{40}', sha) or not re.fullmatch(r'[1-9][0-9]*', run):
        raise ValueError('Version must match workspace; full SHA and numeric candidate run required')


def digest(path):
    with path.open('rb') as stream:
        return hashlib.file_digest(stream, 'sha256').hexdigest()


def manifest(v, sha, base, image, files):
    if not re.fullmatch(r'https://[a-zA-Z0-9.-]+', base):
        raise ValueError('DOWNLOAD_BASE_URL must be an HTTPS origin without trailing slash')
    if not re.fullmatch(r'ghcr\.io/entasislabs/dispositor@sha256:[0-9a-f]{64}', image):
        raise ValueError('Invalid immutable image reference')
    prefix = f'{base}/releases/v{v}'
    downloads = []
    for platform in PLATFORMS:
        name = f'dispositor-{v}-{platform}.tar.gz'
        path = files / name
        os, arch = platform.split('-')
        downloads.append(dict(platform=os, arch=arch, url=f'{prefix}/{name}', sha256=digest(path), bytes=path.stat().st_size))
    return dict(schema_version=1, version=v, channel='stable', commit=sha,
                github_release=f'https://github.com/EntasisLabs/dispositor/releases/tag/v{v}',
                docker=dict(tag=f'ghcr.io/entasislabs/dispositor:{v}', digest=image, platforms=['linux/amd64', 'linux/arm64']),
                downloads=downloads, compose=f'{prefix}/compose.yaml', checksums=f'{prefix}/SHA256SUMS', release=f'{prefix}/release.json')


if __name__ == '__main__':
    if sys.argv[1:] == ['version']:
        print(version())
    elif len(sys.argv) == 5 and sys.argv[1] == 'validate':
        validate(*sys.argv[2:])
    else:
        raise SystemExit('usage: distribution.py version | validate VERSION SHA RUN_ID')
