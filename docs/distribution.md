# Official distribution: setup, release, and installation

This is an opt-in release system, not a deployment on every merge. Nothing in
PR checks publishes anything. Version 0.1.0 is already published. The 0.2.0 examples below are prospective
until that release is separately approved and published. The Linux recovery
and pinned deterministic simulation jobs are both release gates; the production
profile is a separate candidate build. See [0.2.0 release notes](release-0.2.0.md).

## GitHub-first setup

The public repository `EntasisLabs/dispositor` is the authoritative download
origin. GitHub Releases stores native archives and manifests; GitHub Container
Registry (GHCR) stores the Linux images. No Cloudflare account, DNS changes,
R2 bucket, PAT or new secret is needed for default publication.

Keep the existing **`distribution-release`** environment and its required
reviewer protection. The workflow only runs on official `main`, with an explicit
confirmation, and its write-capable job is guarded by that environment. Do not
bypass or relax the approval. Keep the default Actions token read-only; the
approved job scopes `contents: write`, `packages: write`, `actions: read` and
uses its automatic `GITHUB_TOKEN`. Keep the repository public and ensure tag
rules permit creating release tags but prohibit moving/deleting them. Enable
immutable GitHub releases where available.

GHCR must allow the repository's Actions token to create/write the linked
`dispositor` package. **GHCR defaults new packages to private**; public repo
visibility alone does not make packages public. If the first approved run stops
at anonymous registry verification, the release operator must make that package
public with package-admin authority (GitHub package Settings → Change visibility
→ Public; GitHub does not expose a supported REST visibility-update endpoint).
Then rerun the same approved publication, not the candidate. Do not weaken the
anonymous checks or add a customer token. Existing public packages with proper
Actions access require no change. The workflow cannot guarantee a first-time
visibility change itself.

## Publication operator runbook

After native review/integration, wait for both jobs in exact-main Linux push CI, and start a
new manual candidate on that same SHA. For later releases update the workspace
version and Cargo.lock together in a reviewed PR. Only stable
`MAJOR.MINOR.PATCH` versions are supported (initial version `0.1.0`). Do not move
main during publication.

```sh
repo=EntasisLabs/dispositor
sha=$(gh api "repos/$repo/git/ref/heads/main" --jq .object.sha)
gh run list -R "$repo" -w linux.yml -b main --commit "$sha" --event push
# Wait for the exact-SHA Linux push run to succeed (recovery AND simulation).
gh workflow run distribution-candidate.yml -R "$repo" --ref main
gh run list -R "$repo" -w distribution-candidate.yml -b main --commit "$sha" --event workflow_dispatch
# Set run to the numeric ID of that exact manual candidate.
gh run watch "$run" -R "$repo" --exit-status
# STOP here unless publication has been separately authorized.
# Confirm main is still $sha and review the release notes.
gh workflow run distribution-publish.yml -R "$repo" --ref main \
  -f version=0.2.0 -f candidate_run="$run" -f confirm=true -f mirror_r2=false
gh run list -R "$repo" -w distribution-publish.yml -b main --commit "$sha"
# Review/approve the actual distribution-release job for this SHA/run via
# GitHub's existing environment approval mechanism; do not bypass it.
# Set publication to the numeric ID of that publication run.
gh run watch "$publication" -R "$repo" --exit-status
curl -fsSL https://github.com/EntasisLabs/dispositor/releases/latest/download/latest.json
```

The previous successful candidate `50422687918` is at `94dcf7b`; it cannot be
promoted by an updated main workflow at a different SHA. Generate a new candidate
after integration (all three native jobs and the contract job must pass).
The candidate prints SHA-256 digests of exact artifact members in its job
summaries. The Linux jobs explicitly verify the exported and reimported image
architecture (amd64/arm64). PR candidates are review evidence only.
The read-only preflight validates official repo/main, exact checkout SHA and
current main, workspace version, successful manual candidate workflow and
exact-main successful Linux push CI (both recovery and simulation). The protected job repeats these checks,
validates candidate archive digests and metadata and promotes the exact bytes
without rebuilding. A PR run is not eligible.

### Failure/retry contract

One publication concurrency group serializes all versions without cancelling an
active publication. The exact commit tag and draft `candidate.json` asset
reserve the run, commit and deliverable/image hashes before registry writes.
A populated release without the matching reservation is rejected. Existing
assets are accepted only with matching SHA256; no clobber or deletion. GHCR
architecture tags and version index are checked before creation and compared to
the verified OCI manifests/digests afterwards. Both image manifests and blobs
must be retrievable without credentials before any public release. The Docker
image uses a version tag and immutable digest, not a mutable `latest` tag.

The draft receives all versioned assets, including identical `release.json` and
`latest.json`, plus `SHA256SUMS`. The job publishes without explicitly selecting
Latest, checks every versioned public asset anonymously, then explicitly selects
Latest and verifies the stable redirect's content. It rejects a semantic-version
downgrade of the current Latest. GitHub controls release discovery and redirects:
this is not an atomic pointer transaction and a public release may be discoverable
before the last check, especially the first release. GHCR and GitHub lack
conditional tag/Latest updates; no other writers may modify tags, releases or
package versions during publication.

Partial failures can leave tags, image versions, a reserved draft, or public
assets. Rerun the same publication with the same candidate ID and main SHA
(artifacts retained 14 days); do not delete a reservation, overwrite conflicting
bytes or rebuild to force a retry. If main moves, artifacts expire, or conflicts
cannot safely be resolved, stop and use a reviewed version bump if a version was
reserved. No automated rollback. Release immutability is operational, not
cryptographic signing; PR checks do not exercise real publication credentials.

## Optional R2 mirror (not needed for release)

Only if an operator deliberately passes `mirror_r2=true`, the job additionally
copies the same verified GitHub assets to the existing configured public bucket.
The canonical manifest still links to GitHub; the mirror is a byte-identical
copy, not a separate release authority. The mirror can be omitted indefinitely.
No Cloudflare or DNS provisioning is performed by this workflow. If an existing
mirror is wanted, its environment-only configuration is:

| Kind | Name | Value |
|---|---|---|
| Variable | `R2_ENDPOINT` | `https://ACCOUNT_ID.r2.cloudflarestorage.com` (32 lowercase hex digits) |
| Variable | `R2_BUCKET` | Dedicated distribution bucket |
| Variable | `DOWNLOAD_BASE_URL` | Existing public HTTPS bucket origin (no slash) |
| Secret | `R2_ACCESS_KEY_ID` | Bucket-scoped Object Read & Write token key |
| Secret | `R2_SECRET_ACCESS_KEY` | Bucket-scoped token secret |

The optional mirror copies `releases/vVERSION/*` using conditional immutable
writes with SHA256 readback; verifies the public mirror bytes; then updates its
own `/latest.json` using CAS and monotonic version checks. Mirror failure after
GitHub promotion fails the job, but does not undo the public GitHub release.
Retry the same candidate or leave the mirror unused. Mirror consumers should
avoid stale caches for `/latest.json` and missing assets; any browser CORS policy
must be provided by the mirror operator. None of this is required for GitHub.

## Native downloads and requirements

Release gate builds Rust `--release --locked` daemon and WASM guest on actual
GitHub-hosted Ubuntu 24.04 x86-64, Ubuntu 24.04 ARM64 and macOS 15 Apple Silicon
runners. It extracts each archive away from the repository, checks internal hashes,
and runs the actual installed orders proof with an empty environment and no
Rust/Cargo on PATH. All platforms must pass before any publication. `BUILD.txt`
records source commit, OS, toolchain and linked system libraries. Linux GNU
archives target Ubuntu 24.04/glibc 2.39 with CA certificates and native runtime
libraries (install `libssl3t64 libgcc-s1 libstdc++6 ca-certificates` as needed).
Older glibc, other Linux distributions, musl/Alpine, Windows, Intel Macs and
older macOS versions are not supported/attested by this gate. macOS 15 ARM64 uses
system dylibs only, with ad-hoc signing, **not** Developer ID signing/notarization;
Gatekeeper may restrict browser-downloaded archives. Review origin and checksum,
follow Apple's documented per-app approval process if necessary; don't disable
system protections. These are optimized standalone daemon+demo packages, not
static executables or reproducible builds. No developer toolchain at runtime.

Example Linux x64 **after 0.2.0 publication** (select the matching archive on
other platforms; use the currently published version in the meantime):

```sh
base=https://github.com/EntasisLabs/dispositor/releases/download/v0.2.0
curl -fLO "$base/dispositor-0.2.0-linux-x86_64.tar.gz"
curl -fLO "$base/SHA256SUMS"
grep '  dispositor-0.2.0-linux-x86_64.tar.gz$' SHA256SUMS > archive.sha256 && shasum -a 256 -c archive.sha256
tar -xzf dispositor-0.2.0-linux-x86_64.tar.gz
cd dispositor-0.2.0-linux-x86_64
./dispositord demo orders --json
```

Use `sha256sum` instead of `shasum -a 256` on Linux if needed. Keep `orders-demo/`
next to `dispositord`. The demo validates exact billing and warehouse mappings,
warehouse 503→200 retry with identical key/bytes, independent delivery and
SQLite terminal job states. See [orders demo](orders-demo.md). No real services,
RabbitMQ, credentials or external network required for this demo.

## Docker / Compose quickstart

The runtime is Ubuntu 24.04 with only necessary runtime libraries, no Rust/Cargo
or build tree, UID/GID `10001:10001`. The same archive used for native smoke is
copied into the image; the exported OCI archive is reimported and tested on each
native Linux architecture. Docker Engine with Compose v2 is required; Docker
Desktop Linux VM on Mac is not separately attested. After 0.2.0 publication, use the tag for convenience
and the digest from `latest.json` for immutable operation (before publication,
use the currently published version consistently):

```sh
docker run --rm ghcr.io/entasislabs/dispositor:0.2.0 demo orders
# jq reads the public stable pointer; use the digest printed there.
export DISPOSITOR_IMAGE=$(curl -fsSL https://github.com/EntasisLabs/dispositor/releases/latest/download/latest.json | jq -er .docker.digest)
curl -fL https://github.com/EntasisLabs/dispositor/releases/download/v0.2.0/compose.yaml -o compose.yaml
docker compose run --rm orders
# JSON prints retained_directory, e.g. /data/dispositor-orders-XXXXXX
# Copy that exact directory from output:
docker compose run --rm orders inspect /data/dispositor-orders-XXXXXX/orders.db
docker compose down      # preserves the data volume
# docker compose down -v # only if intentionally deleting all demo data
```

The Compose demo runs the real daemon and mock sinks in one isolated network
namespace (loopback only), retaining SQLite and logs in a named volume. It is
not a long-running broker stack; a health check is not meaningful for this
one-shot proof. Exit status and output are the readiness/result contract. The
candidate tests persistent inspection in a second container. No exposed ports.

For your own daemon use `/data` for SQLite (one owning daemon per database), and
mount reviewed dockets, bundles and module policy read-only under `/config`.
For example, with the trusted configuration files already created according to
[execution](execution.md) and [runtime](p10-runtime.md):

```sh
docker volume create dispositor-data
docker run --rm --init --read-only --tmpfs /tmp \
  -v dispositor-data:/data -v "$PWD/config:/config:ro" \
  -e DISPOSITOR_BUNDLE_DIR=/config/bundles \
  -e DISPOSITOR_MODULE_POLICY=/config/module-policy.json \
  "$DISPOSITOR_IMAGE" run /config/docket.yaml /data/dispositor.db
```

Bind-mounted data directories must be writable by UID 10001; config must be
readable by that user. Daemon binds container loopback by design: ordinary
published ports will not expose it. For trusted gateways use a shared network
namespace or carefully reviewed Linux host networking; don't expose management
or native ingress to untrusted clients. SIGTERM is handled by the daemon; allow
shutdown time. This configuration mount is validated in hosted checks; arbitrary
production configurations/transports require their own verification. Base image
is digest-pinned; apt packages and hosted toolchains can change between builds.
No formal SBOM attestation, vulnerability-free guarantee, image signing or
cryptographic build provenance is claimed by this first pipeline.

## Website contract (schema version 1)

Stable manifest: <https://github.com/EntasisLabs/dispositor/releases/latest/download/latest.json>.
Versioned manifest: <https://github.com/EntasisLabs/dispositor/releases/download/v0.2.0/release.json>.
Release page: <https://github.com/EntasisLabs/dispositor/releases/latest>.

The versioned 0.2.0 URL becomes live only after publication; the stable pointer
continues to resolve to the latest published release. GitHub redirects release downloads
to its asset CDN; follow redirects (`curl -L`). Ordinary browser navigation or
links to the versioned `downloads[].url` work without CORS or credentials. Do
not assume a cross-origin JavaScript `fetch()` of the release asset URL works:
GitHub and its redirect target control CORS/cache headers. For dynamic marketing
pages, fetch the stable manifest server-side or in an existing site build, with
redirect following, bounded timeout, schema validation and a short cache/revalidation
policy. Serve it same-origin to browser code if needed. No site change is part
of this work. GitHub's public REST API `https://api.github.com/repos/EntasisLabs/dispositor/releases/latest`
supports cross-origin metadata reads and provides `assets[].browser_download_url`,
but is rate limited and is not the manifest itself; it does not guarantee
cross-origin access to the asset bytes. Do not expose credentials client-side or
persist temporary signed CDN redirect URLs. A static page can simply link to the
release page or the explicit versioned assets.

Validate `schema_version == 1`, render `version`, `downloads[]` keyed by
`platform` (`linux`/`macos`) and `arch` (`x86_64`/`arm64`); show `bytes` and
`sha256`, link `url`, `checksums`, `release`, `compose`, `github_release`.
Docker fields are `tag`, immutable `digest` reference, and verified `platforms`.
Use the digest for commands; don't derive a tag called latest. Provide manual
platform selection, not an unsupported auto-detected download. Display an
unavailable/error state on 404, schema mismatch or fetch failure. Do not fall
back to guessed URLs. Versioned `release.json` is identical to `latest.json`.
`SHA256SUMS` includes all native archives, Compose, candidate reservation and
both manifests (not itself). See [example manifest](../distribution/latest.example.json)
(fictional hashes and sizes, not evidence of a release).
