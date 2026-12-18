# Combined M1 candidate — verification status

> Historical build-space measurements and guard exits below describe the original development machine, not repository requirements. The machine-specific disk guard has been removed.

This candidate merges the native execution and Grapheme adapter histories and
wires the existing immutable Grapheme bundle store into the same SDK/host that
runs Stasis SQLite work. Prior results in [native execution verification](execution-verification.md)
and [adapter verification](../crates/dispositor-grapheme/VERIFICATION.md) refer to
separate commits and are **not** combined acceptance evidence.

## Combined acceptance checks (passed on Darwin arm64)

| Gate | Combined test and assertion |
| --- | --- |
| Scheduled pagination and crash recovery | `scheduled_page_completion_loss_restart_and_100_portable_transforms` injects a failure at the first page's completion commit and hard-exits a worker process. Reopening file-backed SQLite recovers the staged page; the test observes two logical pages, 100 records, 200 deliveries with distinct keys, and WASM-derived output to both destinations for every record. The rejected page fetch is observed twice, not counted as a duplicate logical page. |
| Revision retention and independent delivery | `retained_wasm_a_b_then_independent_retry_and_lost_ack` queues A, activates B, rejects a missing bundle without changing B, and reopens SQLite and the bundle store. A's failed B-destination send retries with the exact original wire bytes and key after removing the A manifest, proving that delivery uses persisted output. After remote acceptance and forced loss of the local completion, a fresh worker sends it again; a non-deduplicating remote sees both effects. New B still runs its own script and module; removal stops intake while queued work drains. |
| Fail closed | `missing_denied_and_fatal_portable_failures_are_classified_and_redacted` distinguishes untrusted digest at activation, capability denial at invocation, missing retained bytes, and redacted permanent module failure. No delivery is published for failed records. |
| Standalone host | `webhook_acceptance_is_durable_reload_and_inspection_are_redacted` publishes fixture bundles with the actual CLI, launches the host on a database with queued A while declaring B, verifies old/new WASM outcomes, checks removal and invalid file reload, and reopens the database after killing the host to inspect the accepted HTTP job. |

Fault injection exercises SQLite write rejection plus sudden process exit; it
is not a physical power-loss test. Native regression tests also passed for the
blocking concurrency high-water observation, record handoff rollback, and
transport failure paths.

## Verified commands and outcomes — 2026-11-30

Tested source HEAD: `13f2d54057af3a27554fcffd9876ca9ea95ec737`. This verification
record is a documentation-only follow-up; application sources, lockfile and
fixture bytes are unchanged. Runner: Darwin arm64, Rust `1.100.0 (0ef1bc386)`
and Cargo `1.100.0 (3acc79c0c)`. Used the existing worktree and default Cargo
cache, one build job, local scratch TMPDIR, and debug/incremental disabled.

| Command | Cargo / guard exit | Result |
| --- | --- | --- |
| `cargo test --offline --locked -p dispositor --features grapheme --lib tests::combined -- --test-threads=1` | 0 / 0 | 3 passed, 9 filtered out |
| `cargo test --offline --locked -p dispositord --test host -- --test-threads=1` | 0 / 0 | 1 passed |
| `cargo test --offline --locked -p dispositor-grapheme --test revision_binding -- --test-threads=1` | 0 / 0 | 15 passed |
| `cargo test --offline --locked -p dispositor-core -p dispositor -- --test-threads=1` | 0 / 0 | SDK 9, SQLite handoff 1, core 2 passed; no doctests |
| `cargo clippy --offline --locked -p dispositor -p dispositord --features dispositor/grapheme --all-targets -- -D warnings` | 0 / 0 | Passed |
| `cargo clippy --offline --locked -p dispositor-grapheme --all-targets -- -D warnings` | 0 / 0 | Passed |

Also passed: `cargo metadata --offline --locked --format-version 1` (both exact
engine pins), `cargo fmt --all -- --check`, `git diff --check`, and
`shasum -a 256 -c digests.sha256` in `crates/dispositor-grapheme/fixtures`
(all six fixture entries). Cargo reported a future-incompatibility notice for
transitive `proc-macro-error2` v2.0.1; strict Clippy still exited zero.

### Disk guard history

The initial SDK run exceeded the 2 GiB target cap: the wrapper returned 99,
but SIGINT did not terminate background Cargo. The log showed three passing
tests; the wrapper did not preserve Cargo's exit code. The replacement guard
terminates the complete process group. It interrupted the first host attempt
(guard 99, no Cargo completion result) on the target cap. The SDK and host
results in the table are clean guarded reruns. Only generated outputs in this
worktree were reclaimed: obsolete Cargo variants, completed test executables
and, when switching graphs, outputs for dependencies not needed by the next
command. Two byte-identical host outputs were hard-linked for the host rerun.

Across the six successful runs, sampled free space stayed at or above
11,286,044 KiB and sampled target usage at or below 2,094,712 KiB. At the end
of the last guarded run: 12,608,612 KiB free, 940,368 KiB target.

## Remaining limits

- **Linux execution was not run for this historical M1 candidate.** A read-only preflight reached the Linux
  runner, but found no existing Dispositor checkout at `~/entasis/dispositor`.
  No checkout or toolchain was provisioned for that run. For current verification use the [Linux recovery runbook](linux-recovery-baseline.md). Use the identical checked-in
  fixture bytes on a prepared Linux runner; digest checks are not proof of
  runtime portability.
- **Trusted modules only.** The pinned WASM backend has no hard per-call CPU,
  memory, deadline, or output quotas. Digest grants do not replace those limits.
- **At least once after an ambiguous delivery.** The lost-ack test observes the
  same key and bytes on replay, not remote deduplication. A destination must
  deduplicate if repeated effects are unacceptable.
