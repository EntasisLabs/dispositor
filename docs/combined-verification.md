# Combined M1 candidate — verification status

This candidate merges the native execution and Grapheme adapter histories and
wires the existing immutable Grapheme bundle store into the same SDK/host that
runs Stasis SQLite work. Prior results in [native execution verification](execution-verification.md)
and [adapter verification](../crates/dispositor-grapheme/VERIFICATION.md) refer to
separate commits and are **not** combined acceptance evidence.

## New acceptance checks (written, not run)

| Gate | Combined test and assertion |
| --- | --- |
| Scheduled pagination and crash recovery | `scheduled_page_completion_loss_restart_and_100_portable_transforms` injects a failure at the first page's completion commit and hard-exits a worker process. Reopening file-backed SQLite recovers the staged page; there should be two logical pages, 100 records, 200 deliveries with distinct keys, and WASM-derived output to both destinations for every record. The rejected page fetch is observed twice, not counted as a duplicate logical page. |
| Revision retention and independent delivery | `retained_wasm_a_b_then_independent_retry_and_lost_ack` queues A, activates B, rejects a missing bundle without changing B, and reopens SQLite and the bundle store. A's failed B-destination send retries with the exact original wire bytes and key after removing the A manifest, proving that delivery uses persisted output. After remote acceptance and forced loss of the local completion, a fresh worker sends it again; a non-deduplicating remote sees both effects. New B still runs its own script and module; removal stops intake while queued work drains. |
| Fail closed | `missing_denied_and_fatal_portable_failures_are_classified_and_redacted` distinguishes untrusted digest at activation, capability denial at invocation, missing retained bytes, and redacted permanent module failure. No delivery is published for failed records. |
| Standalone host | `webhook_acceptance_is_durable_reload_and_inspection_are_redacted` publishes fixture bundles with the actual CLI, launches the host on a database with queued A while declaring B, verifies old/new WASM outcomes, checks removal and invalid file reload, and reopens the database after killing the host to inspect the accepted HTTP job. |

Fault injection exercises a SQLite write rejection plus sudden process exit; it
is not a physical power-loss test. Existing native tests still cover the original
blocking concurrency high-water observation, record handoff rollback, and
transport failure paths. Neither those tests nor the standalone adapter suite
have been rerun as part of this candidate.

## Local checks and blocked builds

- `cargo metadata --offline --locked --format-version 1`: passed, including both exact Git pins.
- `cargo fmt --all -- --check`, `git diff --check`, and checked-in fixture digest verification: passed.
- **Combined Cargo compilation, tests and Clippy: UNRUN.** Free space was below
  the 10 GiB floor (10,485,760 KiB) before any build. The existing target was
  1,918,748 KiB; no cache cleanup or cap override was performed. See the handoff
  for the final `df -k .` and `du -sk target` readings.
- **Linux: UNRUN.** Verifying the checked-in SHA-256 identities is not proof of
  Linux execution or of combined behavior on either OS.

After the owner has a prepared runner with enough disk headroom under the
approved limits, verify on the sealed candidate:

```sh
mkdir -p .scratch/tmp
export TMPDIR="$PWD/.scratch/tmp" CARGO_BUILD_JOBS=1 CARGO_INCREMENTAL=0
# Enforce milestone df/du guardrails before and during each command.
cargo test --locked -p dispositor --features grapheme --lib tests::combined -- --test-threads=1
cargo test --locked -p dispositord --test host -- --test-threads=1
cargo test --locked -p dispositor-grapheme --test revision_binding -- --test-threads=1
cargo test --locked -p dispositor-core -p dispositor -- --test-threads=1
cargo clippy --locked -p dispositor -p dispositord --features dispositor/grapheme --all-targets -- -D warnings
cargo clippy --locked -p dispositor-grapheme --all-targets -- -D warnings
```

Capture exact stdout/results, OS, toolchain, space and fixture digests. Use the
same checked-in WASM bytes on Linux; no fixture rebuild is needed to execute them.
