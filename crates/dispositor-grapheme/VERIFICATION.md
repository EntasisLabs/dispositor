# Adapter candidate verification — 2026-11-30

> Historical build-space measurements and guard exits below describe the original development machine, not repository requirements. The machine-specific disk guard has been removed.

Isolated branch: `worktree/dispositor-m1-grapheme-adapters-revision-binding`.
Baseline: `c6661e226d07f4cea83a868d8c58893e7c0171ea`.
Scope: this crate, its test/fixture files, and generated root `Cargo.lock`.
No core/SDK/host/upstream edits, integration, push or deployment.

## What actually ran

Runner: **Darwin 27.0.0, arm64**; `rustc 1.100.0 (0ef1bc386 2026-11-09)`,
`cargo 1.100.0 (3acc79c0c 2026-11-05)`.
Default Cargo cache, workspace debug=0/incremental=false, single build job for
Wasix check/codegen/link. `TMPDIR=$PWD/.scratch/tmp`. No toolchain/target installs,
full upstream clone, vendoring, alternate Cargo home, container or global config.

1. Source/contract/fixture inspection and initial package check with SDK defaults
   off: **passed**, target ~78 MiB. Source inspection found that actual embedded
   WASM dispatch requires the runtime's `wasix-runtime` feature.
2. Owner approved that narrow feature and guarded single-job package check.
   `cargo check -p dispositor-grapheme`: **passed**, target ~750 MiB. The feature
   check initially encountered a file-under-construction (`transform.rs`), then
   passed against the completed implementation; no dependency compile failure.
3. `cargo check -p dispositor-grapheme --tests --locked`: **passed**, including
   final result projection / atomic publication implementation (1.23 seconds).
4. Owner approved targeted test codegen/link. The first attempt compiled and ran
   real WASM successfully, but 4 payload-shape assertions failed: Grapheme returns
   the canonical `{data,meta,error}` capability envelope, not bare data. That
   exposed a real output-boundary bug; it was fixed, not waived. 7 tests passed.
5. Owner approved one **cached package-only** relink/test rerun with the same disk
   caps. Exact final command:

   ```sh
   TMPDIR="$PWD/.scratch/tmp" CARGO_BUILD_JOBS=1 CARGO_INCREMENTAL=0 \
     cargo test -p dispositor-grapheme --test revision_binding --locked -- \
     --nocapture --test-threads=1
   ```

   **15 passed, 0 failed, 0 ignored.** Only `dispositor-grapheme` recompiled;
   cached relink 2.51 seconds, tests 3.57 seconds. The restart test launched the
   same test executable as a **new OS process**, reopening only persisted bundle
   blobs and queued A/new B references. That subprocess executed its one worker
   test and returned both correct outputs. The top-level helper test without the
   subprocess environment intentionally returns immediately.
6. `fixtures/build-module.sh` built both portable WASI revisions with the already
   installed `wasm32-wasip1` target. After final source changes, removed **only this
   worktree's** `target/fixture`, rebuilt it from scratch, and checked
   `shasum -a 256 -c fixtures/digests.sha256`: **all 6 entries OK**, identical
   module bytes. Original RUSTFLAGS space splitting was corrected to
   `CARGO_ENCODED_RUSTFLAGS` in the reproducible build script.
7. Crate-only `rustfmt --edition 2024 --check` on implementation, tests and fixture
   sources: **passed**. `git diff --check`: **passed**.

The final test suite covers:

- actual Rust SDK → Grapheme runtime → WASI capability execution and typed IDs;
- artifact **and module** A retained after B publication and fresh worker restart;
- empty/unrelated grants denied by Grapheme (not a mock or a CLI);
- missing and tampered manifest, artifact and module bytes, no latest fallback;
- invalid packaging preserving a retained reference, entrypoint and binding checks;
- canonical module error projected to redacted failure rather than successful data;
- deterministic/concurrent atomic no-clobber publication; corrupt existing blobs
  fail verification and are not overwritten;
- input/output byte bounds and MIR step bound **between** capability calls;
- private staging cleanup on normal/error paths and redacted diagnostics.

The first/final test logs and 5-second `df`/`du` monitoring receipts remain in
ignored `.scratch/test-first.log`, `.scratch/test-final.log`, `.scratch/space.log`.
No full workspace, release, all-features or other-platform build was run.
There is an upstream future-incompatibility warning for `proc-macro-error2 2.0.1`;
this is not a current check/test failure.

## Exact dependency and fixture identity

All Git-sourced Grapheme crates use **dadc80fe6435b5c05cbd1d38ccfd736929156738**
(the requested v0.11.0 tag). The SDK/runtime versions are 0.11.0;
`grapheme-artifact` at that same revision declares package version **0.5.0**.
No published-latest or search-path resolution is used. The lockfile selects
Wasmer 7.2.1 and Wasix 0.702.1 within upstream's semver requirements.
Every registry dependency's exact version/checksum is in `Cargo.lock`.

| Dependency | Exact version | Registry SHA-256 |
|---|---|---|
| wasmer | 7.2.1 | `05af716b1bf3de5b8081133223f77f37916e9b4f41e0781c7fbe3e0d7b6da43a` |
| wasmer-wasix | 0.702.1 | `90a93bb66bc9bb1c766d53c68676f8a4f23582b0feef6135c184dfd3bf762e2e` |
| serde | 1.0.229 | `4148590afebada386688f18773da617792bf2ef03ffc1e4cbd2b1d45b023e0ba` |
| serde_json | 1.0.154 | `e7e9cc8b1b85264074fbcc02a88680c4096b1e47df8f739dceb03bf482f04bd6` |
| sha2 (direct) | 0.10.9 | `a7507d819769d01a365ab707794a4084392c824f54a7a6a7862f8c3d0892b283` |
| tempfile | 3.27.0 | `32497e9a4c7b38532efcdebeef879707aa9f794296a4f0244f6f69e9bc8574bd` |

- Root `Cargo.lock` SHA-256:
  `53c4e17ebe75cf161699d23966af7580e6004738e71cd2c9faeea634bb9db608`
- Fixture `fixtures/module/Cargo.lock` SHA-256:
  `943acee2064eb8190186feec75d509bfd8347c08bea1038ce8f1872449383b9f`

Digests below omit only the `sha256:` prefix. Artifact and manifest byte digests
are produced by `packaging_is_deterministic_and_exposes_exact_digest_closure`:

| Revision | Bundle manifest (`ResolvedTransform.artifact_digest`) | Serialized Grapheme artifact | Portable WASM |
|---|---|---|---|
| A | `486511d9e6eaafe2f25517647ea3786bd9e0ae945b823dfa840bcfc43216c793` | `ceb5ccf4a90e8354f5b5aad929fa3761fecfe57a8b412ec9db1e4751d4289d42` | `ede33e56364d7f4e21865a93a98bb38de275429aa7e8c761ba509f4e68ee8513` |
| B | `981d696fef22b41ab03cc00f116af386506a0cd131397dcddef0f002ab5c9176` | `aab8d439635024f74de8767a8a18617dc813bbb3fc87e64245ff3839a4c7f423` | `daa7fad2c5c55fb60fe80c2e42d118539bf5c1d9b2eeb08fd6f3e8affe1de897` |

Fixture paths are `crates/dispositor-grapheme/fixtures/normalize-{a,b}.{gr,wasm}`;
source/lock digests are also in `fixtures/digests.sha256`. Entrypoint: `Normalize`;
explicit portable module binding: `core`, operation/grant `core.echo`.

## Space accounting

`df`/`du` were measured before and during builds, including both codegen/link
attempts. Guard: stop below **10 GiB free** or at **2 GiB worktree target**;
5-second sampling through each heavy attempt. Neither limit was crossed.

| Point | Worktree target | Free filesystem space |
|---|---:|---:|
| Before source/build work | absent | ~15 GiB (rounded `df -h`) |
| Initial headless SDK check | ~78 MiB | ~14 GiB |
| Full WASI backend + bridge check | 767,792 KiB | 13,991,124 KiB |
| First targeted test attempt | 1,920,216 KiB | 12,515,932 KiB |
| Passing cached test rerun | 1,920,448 KiB | 12,268,404 KiB |
| Clean fixture reproducibility rerun | 1,920,448 KiB | 12,267,748 KiB |

The final target is **~1.83 GiB**, ignored `.scratch` ~220 KiB and the adapter
source/tests/binary fixtures ~452 KiB before this report. Default-cache Grapheme
checkout ~8.5 MiB and Git DB ~28 KiB. Registry cache growth is shared and was not
independently attributable; filesystem deltas can also include concurrent work.
No other project's output/cache/worktree was cleaned. Own target is retained to
avoid repeating expensive codegen during review; only `target/fixture` was
removed/rebuilt. It can be reclaimed as a whole by the owner when no invocation
or cargo build uses it.

## Linux portability: UNRUN — explicit owner follow-up

Local restart/revision proof is **not** macOS/Linux portability proof. SSH target
discovery listed `linux-mini`, but no existing remote checkout/test runner was
assigned to this single-worktree task. The owner explicitly directed returning
Linux **UNRUN**, without provisioning/copying/installing or using that SSH target.
No cross-OS execution or equality of cross-OS artifact compilation is claimed.

For an already-prepared, owner-authorized Linux runner, prerequisites are existing
Rust/Cargo (1.100.0 for exact producer reproduction), native C compiler/linker,
the candidate checkout/lockfile, default Cargo dependency access/cache and enough
space under the same guard. No WASM target/CLI is needed to **execute** the
checked-in portable artifact; don't rebuild it for the portability proof.

From the candidate repository root, after owner build sequencing clearance:

```sh
(cd crates/dispositor-grapheme/fixtures && sha256sum -c digests.sha256)
mkdir -p .scratch/tmp
export TMPDIR="$PWD/.scratch/tmp" CARGO_BUILD_JOBS=1 CARGO_INCREMENTAL=0
# Workspace profiles already set debug=0 and incremental=false.
# Keep df/du guard active through native codegen AND linking, as on macOS.
cargo check -p dispositor-grapheme --tests --locked
cargo test -p dispositor-grapheme --test revision_binding --locked -- \
  --nocapture --test-threads=1
(cd crates/dispositor-grapheme/fixtures && sha256sum -c digests.sha256)
```

Record OS/architecture/toolchain, before/during/after `df -k .` / `du -sk target`,
actual test output and A/B WASM digests. If prerequisites or resource budget are
absent, report that platform unrun; do not install a new toolchain or raise caps.

## Remaining product-owner gates

- Review/integrate execution first, then bring this candidate forward, reconcile
  the root lockfile preserving exact Git pins, and wire `GraphemeTransform` into
  the SDK's bounded blocking-execution seam. This assignment does not integrate.
- Wire bundle activation/verification, durable resolved references, retained byte
  distribution/retention, invalid-reload behavior and orphan-stage cleanup into
  the host. The adapter has no authority over those components.
- Run the combined Stasis + real Grapheme fixture through the SDK's queued A → B
  activation/restart and independent delivery recovery tests. Adapter-only tests
  emulate persisted references, not the host's durable activation transaction.
- Run the **same checked-in module bytes** on the prepared Linux runner as above.
- Before hostile/multi-tenant modules: upstream-enforced per-call CPU/deadline,
  memory, output and WASI grants. See README's exact pinned implementation links
  and `fixtures/unmetered-call.rs`. The nonterminating reproducer was deliberately
  not executed. MIR limits and denied capability tests do not prove those quotas.
