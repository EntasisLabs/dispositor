# Orders demo (candidate)

Install separately: obtain the complete versioned Linux x86-64 GNU archive from a trusted builder, verify its separately supplied SHA-256 checksum, then extract it into a private directory. Keep `dispositord` and `orders-demo/` together; do not grant trust to arbitrary replacement bundles. There is no public release yet. No Rust, Python, Docker, external services, or user ledger are needed to run the installed binary. A plain source build without the packaged assets is not an installation.

```sh
./dispositord demo orders
./dispositord demo orders --json
```

One synthetic order enters the ordinary daemon over an ephemeral loopback port. It uses a fresh SQLite ledger and real pinned Grapheme bundles. Billing receives one invoice, warehouse receives two identical fulfillment requests (503 then 200), with the same warehouse delivery key. The result checks complete JSON equality (including no unexpected fields), raw retry bytes, distinct keys across destinations, shared run ID, HTTP statuses and durable terminal job states. JSON stdout is a single success report; errors go to stderr with nonzero status. The run has a 30-second deadline. The demo ignores operator bundle settings and does not touch existing ledgers. Run with `--retain-ledger` to retain the private temporary directory (including logs, SQLite and policy) and print its location on stderr, even if the proof fails. Otherwise the child is reaped and the directory deleted on completion, failure or handled SIGINT/SIGTERM. Forced termination such as SIGKILL or power loss cannot guarantee cleanup. The demo stops its disposable child after validation; the retained ledger is an offline SQLite recovery artifact, not a production database.

Builder (Linux x86-64 only): install the normal Rust workspace build prerequisites and `wasm32-wasip1`; in a clean checkout run `scripts/package-orders-demo.sh /absolute/outside/checkout`. This creates a versioned candidate archive using the locked dev-profile daemon, pinned Grapheme compiler and locked example guest. No upload is performed. The package's trust root is the complete archive, not user-provided module grants. This is not a general untrusted-mapping sandbox. Linux GNU ABI compatibility depends on builder libc; macOS, Windows, ARM and musl are not attested. No external exactly-once guarantee is made. Removing the candidate directory removes the installation; no schema or production configuration changes are introduced by the demo.

## GitHub Actions candidates

The **Linux verification and candidate** workflow runs on GitHub-hosted Ubuntu
24.04 x86-64 for pull requests, pushes to `main`, and manual dispatches. It
checks out the exact PR head (not GitHub's synthetic merge commit) or the push/
dispatch SHA, with read-only repository permissions and no persisted checkout
credentials. The existing [Linux recovery baseline](linux-recovery-baseline.md)
runs locked workspace build/tests, the SQLite/HTTP restart and restore drill,
and the five real RabbitMQ tests. The long capacity pilot is not part of CI.

After verification passes, CI reuses that build and packages the locked dev
profile using the existing packaging script. It verifies both the archive and
internal SHA256 manifests, extracts outside the source checkout, and runs the
JSON demo with an empty environment, isolated HOME/TMPDIR and no toolchain on
PATH. The runner's stable Rust version and GNU libc are recorded, not promised
as a reproducible toolchain or cross-distribution compatibility guarantee.

Open the workflow run for the **exact current PR head** (compare the checkout
SHA and `SOURCE commit=... tree=...` in the recovery transcript); require a
successful Linux job before merging. A PR head pass is not a synthetic merge
result; main is tested again after integration. Under the run's Artifacts:

- `linux-verification-<sha>` contains the recovery transcript and available raw phase logs (also attempted on failure).
- `linux-x86_64-candidate-<sha>` contains the archive, adjacent `.sha256`,
  `metadata.txt` (source/tree, lockfile fingerprints, profile, toolchain and
  platform), and `smoke.json`. This artifact is uploaded only after successful
  verification and smoke.

Download and unzip the Actions artifact, then run `sha256sum -c *.tar.gz.sha256`
from the extracted artifact directory before installing the archive as above.
Artifacts are retained for 14 days, subject to repository policy. PR artifacts
are untrusted candidate builds until reviewed; these are not signed releases,
public release assets, deployments, or proof of bit-for-bit reproducibility.
