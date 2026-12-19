# Official distribution: setup, release, and installation

This is an opt-in release system, not a deployment on every merge. Nothing in
PR checks publishes anything. Until the first successful publication, the URLs
below are examples, not live downloads. The existing Linux recovery CI remains
required; the production profile is a separate candidate build.

## Owner setup (once)

1. In Cloudflare R2 create a dedicated bucket (example `dispositor-downloads`).
   Attach a public custom domain (example `downloads.dispositor.dev`) in bucket
   Settings, with active DNS/TLS; turn off the development `r2.dev` endpoint if
   not needed. The domain must serve the bucket root at HTTPS, no auth, rewrites
   or redirects. Keep this bucket exclusively for distribution objects.
2. Create an R2 S3-compatible API token with **Object Read & Write** permission,
   scoped to **only this bucket**. Do not use a global Cloudflare token. Copy the
   access key ID and secret access key; the API endpoint is the account ID's R2
   endpoint (not the download domain). Use a non-jurisdictional bucket/endpoint
   for this implementation. No credentials go to the website.
3. In GitHub `EntasisLabs/dispositor` → Settings → Environments create exactly
   **`distribution-release`**. Set required reviewers (an independent reviewer
   and prevent self-review if two maintainers are available), restrict deployment
   branches to **main only**, disable administrator bypass where available. If
   required reviewers are unavailable in your plan, do not publish until an
   equivalent approved protection is configured. Set environment variables and
   secrets (not repository-wide secrets):

   | Kind | Name | Example |
   |---|---|---|
   | Variable | `R2_ENDPOINT` | `https://0123456789abcdef0123456789abcdef.r2.cloudflarestorage.com` |
   | Variable | `R2_BUCKET` | `dispositor-downloads` |
   | Variable | `DOWNLOAD_BASE_URL` | `https://downloads.dispositor.dev` (no slash) |
   | Secret | `R2_ACCESS_KEY_ID` | R2 token access key ID |
   | Secret | `R2_SECRET_ACCESS_KEY` | R2 token secret access key |

4. In GitHub Actions settings keep the default workflow token read-only. Allow
   the approved publish workflow's explicitly scoped `contents: write`,
   `packages: write`, `actions: read`. GHCR uses the automatic `GITHUB_TOKEN`;
   no PAT or Docker login secret is needed. Organization policy must allow
   creation of the `dispositor` package and public visibility. If it already
   exists, grant this repository Actions write/admin access and link the package
   to the repository. For a **new** package GHCR defaults to private: the first
   approved publish may stop after pushing verified images. In the package's
   Settings → Change visibility → Public, explicitly make it public, then rerun
   the same publication (same run ID, version and main SHA). It must pass an
   anonymous registry read and blob retrieval before release promotion. Public
   visibility changes are an owner action, not automated by the workflow.
   Ensure tag rules permit creating the release tag with `GITHUB_TOKEN` but
   prohibit moving/deleting release tags; enable immutable GitHub releases when
   available. Keep repository public for anonymous release asset verification.
5. In Cloudflare cache rules bypass cache for `/latest.json`; also avoid negative
   caching (404s) on release paths. Respect the supplied immutable one-year cache
   controls on `/releases/*`. Never cache a missing candidate asset. CORS for a
   browser-based download page: use the actual marketing origin(s), e.g.:

   ```json
   [{"AllowedOrigins":["https://dispositor.dev","https://www.dispositor.dev"],"AllowedMethods":["GET","HEAD"],"AllowedHeaders":["Range"],"ExposeHeaders":["ETag","Content-Length","Content-Range"],"MaxAgeSeconds":3600}]
   ```

   CORS is not authentication. After configuration changes purge affected cached
   responses if necessary. Verify custom domain and marketing-origin CORS using
   an ordinary public GET/HEAD once assets exist.

## First release and subsequent releases

1. Review/merge the distribution PR yourself; require successful exact-head
   baseline and all three native candidate jobs plus contract checks. For later
   releases update `[workspace.package].version` and `Cargo.lock` together in
   a reviewed PR. Only stable `MAJOR.MINOR.PATCH` versions without a `v` prefix
   are supported (initial version is `0.1.0`). Don't move main during publication.
2. On Actions → **Distribution candidate** → Run workflow → branch `main`.
   This is credential-free except GitHub's ordinary read-only Actions token.
   Wait for all hosted jobs to pass and note run ID (numeric path suffix), SHA,
   archive IDs and smoke reports. Wait for exact-main **Linux verification and
   candidate** push CI to pass too. PR candidate artifacts cannot be promoted.
3. Actions → **Publish distribution** → Run workflow → `main`. Enter version
   `0.1.0`, numeric `candidate_run` from step 2, and explicitly check `confirm`.
   Review/approve the `distribution-release` job only for that SHA/run. A separate
   read-only preflight checks the repository, branch, workspace version, exact
   main SHA, successful manual candidate workflow and baseline run. The guarded
   job rechecks before writing, downloads only that run's artifacts, validates
   GitHub artifact SHA256 and metadata, then promotes the exact same bytes; no
   compilation or Docker build occurs in publication.
4. Watch the job and inspect public `latest.json`, GitHub Releases, and the GHCR
   version/digest links. If first push leaves GHCR private, follow step 4 above
   and rerun the **same** publish workflow (not a new candidate). On success the
   marketing site can read the stable contract without a deploy.

### Failure/retry contract

One publication concurrency group serializes all versions, without cancelling a
running publication. R2 `releases/vVERSION/candidate.json` reserves the exact
candidate run, commit, download origin and file/image hashes before any registry
or GitHub mutation. All versioned R2 objects use atomic `If-None-Match: *` on
new writes and SHA256 readback; equal existing content is accepted, different
content fails. GHCR architecture tags and version index are checked before
creation and compared to the OCI manifests/digests afterward; the workflow never
intentionally replaces a conflicting tag. GHCR has no conditional tag creation,
so **no other writers** may push/delete those tags during publication. GitHub
release tag must point directly at the exact commit; the draft assets are
uploaded without clobber and verified before publication. Use tag protections,
exclusive package/bucket writers and immutable-release settings to enforce this
operational boundary. The mutable `latest.json` is written last, only after
anonymous verification of the image index and both image contents, R2 assets and
public GitHub release assets; update is CAS (If-Match) and strictly monotonic by
semantic version, an identical retry is allowed. No mutable GHCR `latest` tag
is provided; use the manifest digest.

Partial failures can leave reserved objects, image tags, draft or public GitHub
release assets. These are not transactions across providers; the stable pointer
remains old until all checks pass. Preserve the candidate artifacts (retained 14
days) and rerun the same publication while main remains at that SHA. Do not
rebuild, delete the reservation or overwrite differing content to force a retry.
If artifacts expire, main moves, or a provider conflict cannot be safely fixed,
stop; investigate, abandon that version and use a reviewed version bump for a
new candidate. No automated rollback or deletion. A stale CDN read after a
successful latest CAS can fail the job; correct the cache and rerun. Release
immutability is operational, not cryptographic signing; registry/publication
credentials have not been tested with real providers by PR checks.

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

Example Linux x64 (select the matching archive on other platforms):

```sh
base=https://downloads.dispositor.dev/releases/v0.1.0
curl -fLO "$base/dispositor-0.1.0-linux-x86_64.tar.gz"
curl -fLO "$base/SHA256SUMS"
grep '  dispositor-0.1.0-linux-x86_64.tar.gz$' SHA256SUMS > archive.sha256 && shasum -a 256 -c archive.sha256
tar -xzf dispositor-0.1.0-linux-x86_64.tar.gz
cd dispositor-0.1.0-linux-x86_64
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
Desktop Linux VM on Mac is not separately attested. Use the tag for convenience
and the digest from `latest.json` for immutable operation:

```sh
docker run --rm ghcr.io/entasislabs/dispositor:0.1.0 demo orders
# jq reads the public stable pointer; use the digest printed there.
export DISPOSITOR_IMAGE=$(curl -fsS https://downloads.dispositor.dev/latest.json | jq -er .docker.digest)
curl -fL https://downloads.dispositor.dev/releases/v0.1.0/compose.yaml -o compose.yaml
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

Fetch `https://downloads.dispositor.dev/latest.json` with no cache, no credentials.
Validate `schema_version == 1`, render `version`, `downloads[]` keyed by
`platform` (`linux`/`macos`) and `arch` (`x86_64`/`arm64`); show `bytes` and
`sha256`, link `url`, `checksums`, `release`, `compose`, `github_release`.
Docker fields are `tag`, immutable `digest` reference, and verified `platforms`.
Use the digest for commands, don't derive a tag called latest. Provide manual
platform selection, not an unsupported auto-detected download. Display an
unavailable/error state on 404, schema mismatch or fetch failure. Do not fall
back to a guessed URL. Versioned `release.json` is identical to `latest.json` at
promotion. `SHA256SUMS` includes all native archives, Compose and release.json.
See [example manifest](../distribution/latest.example.json) (fictional hashes,
sizes and domain; not evidence of a release). No marketing repo changes needed:
this is the integration hook for its download page.
