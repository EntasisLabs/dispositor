# Native execution verification — 2026-11-30

> Historical build-space measurements and guard exits below describe the original development machine, not repository requirements. The machine-specific disk guard has been removed.

Candidate branch: `worktree/dispositor-m1-docket-compiler-stasis-execution`.
Seeded baseline: `c6661e226d07f4cea83a868d8c58893e7c0171ea`.
Environment actually tested: Darwin arm64, existing `rustc 1.100.0 (0ef1bc386 2026-11-09)`.
No toolchain install, alternate Cargo home, dependency clone outside Cargo's default
cache, container, other worktree build, upstream edit, merge, push or deployment.
Only `dispositor-core`, `dispositor`, and `dispositord` were built/tested.

## Commands and actual outcomes

- `cargo check -p dispositor`: **passed**, pinned `stasis-rs` c40adec with defaults
  off and SQLite only. Initial dependency spelling `stasis` did not resolve because
  the package is named `stasis-rs`; the final manifest uses the correct alias.
- `cargo check -p dispositord`: **passed**.
- `TMPDIR="$PWD/.scratch/tmp" cargo test -p dispositor --test handoff`: **1 passed**.
- Final regression command (after all source changes):
  `TMPDIR="$PWD/.scratch/tmp" cargo test --locked -p dispositor-core -p dispositor -p dispositord -- --test-threads=2`:
  **exit 0**. SDK unit tests **9 passed / 0 failed** (16.80 s; includes the no-op
  subprocess entrypoint outside fault injection), file-SQLite handoff integration
  **1 passed / 0 failed** (0.03 s), core **2 passed / 0 failed**, real-host integration
  **1 passed / 0 failed** (1.16 s). Host unit target and two doc-test targets each
  had zero tests. **13 regular test results passed in total**. Five fault children
  additionally exited with the expected abrupt exit code 86.
- `cargo clippy --locked -p dispositor-core -p dispositor -p dispositord --all-targets -- -D warnings`:
  **exit 0**, after fixing local test mutex-guard lifetime and collapsible conditions.
- `cargo fmt -p dispositor-core -p dispositor -p dispositord -- --check`: **exit 0**.
- `git diff --check`: **exit 0**.
- Native Python fixture smoke using stdlib localhost HTTP: **passed**; two pages
  contain 100 records; A returns 200; B returns 503 then 200; B stats show two
  requests and one unique key. No Python bytecode artifacts generated.
- `cargo run --locked -q -p dispositord -- validate examples/native-http.yaml`:
  **exit 0**. `plan` output parsed and checked for revision and two destinations:
  **passed**, revision `sha256:7342364d53a5bc326de6091ae458d8f9778da27cd4a57dd0b12de58c7efcc7f4`.

During development two test assertions initially misinterpreted upstream fields:
Stasis job `attempts` counts failures, and its fencing `execution_epoch` is not an
execution count. Neither was evidence of an unwanted destination resend. Inspection
now reports those fields honestly and obtains completed-attempt counts/outcomes
from the public Stasis attempt store. The corrected negative-path and final full
suites pass. There are no remaining known failing tests in the targeted suite.

## Observed recovery results

| Gate | Actual assertion |
|---|---|
| SQLite primitive | Aborted completion publishes no staged children; reopen plus valid completion publishes all; repeated same-digest completion is idempotent. |
| Page handoff | Separate-process exit before or after publication, recover/restart; exactly 2 pages, 100 records and 200 delivery logical jobs after drain, no duplicate IDs. Next cursor is admitted in the same parent commit. |
| Record handoff | Exit before or after publication; exactly 1 record and 2 delivery logical jobs after recovery. |
| Scheduled fixture | Stasis materializes one due cron occurrence; repeated tick does not duplicate it. 2 HTTP pages, 100 transforms, 200 destination requests/keys; maximum active native transforms exactly 2 with 8 competing callers. |
| Independent B retry | One initial B 503; restart before retry; A=1 request, B=2 requests, transform=1 invocation. B key and body identical. Restarted SDK has no transform registered, so the delivery cannot rerun it. |
| Lost local commit | Remote accepts; injected SQLite completion loss and abrupt process exit; recovery sends same destination again with identical key/body. 3 total accepted requests for 2 logical deliveries: duplicate remote effect is observable without deduplication. |
| Revisions | Queued A and new B work survive restart and invoke A and B respectively. Invalid config, unavailable transform and past cron activation leave prior config active. Removed dockets reject new intake, disable schedules and drain old revisions. Missing stored revision dead-letters explicitly. |
| Negative outcomes | Permanent HTTP rejection dead-letters after 1 completed attempt; unreachable/unknown destination retries to the 3-attempt bound. Error inspection contains classification, not raw payload/plugin text. |
| Host | Real binary accepts webhook only with admission key; 202 job survives process termination and SDK/CLI reopen. Invalid watched file retains previous activation. Inspection redacts payloads. |

Faults are rejected completion writes plus hard exits immediately before/after the
publication boundary, **not** a physical power-loss/storage-device certification.
No missing upstream Stasis primitive was found for this bounded slice; no second
durable queue/outbox or upstream patch was introduced.

## Disk observations

Measured before and repeatedly during builds. Initial free disk was approximately
15 GiB; final snapshot before this report was **12,139,864 KiB available** (~11.58 GiB).
Assigned worktree `target`: **1,327,076 KiB** (~1.27 GiB); entire checkout during a
check: **1,335,820 KiB** (~1.27 GiB), including temporary test DBs in ignored scratch.
Scratch DBs are automatically removed by fixtures. All values stay above 10 GiB
free and below ~2 GiB target; no target cleanup was needed. Default shared Cargo
cache was used; volume-wide free-space changes also include concurrent activity
and are not attributed solely to this assignment. Repo jobs=2, debug=0 and
incremental=false settings were preserved. No release or full-workspace builds.

## Owner-review gaps, not silently claimed complete

- Grapheme/WASM adapter wiring, retained portable bundle bytes and Linux/macOS
  cross-platform parity remain with the parallel workstream/owner integration.
- This is a single owning host with loopback HTTP and native fixture, not production
  authentication, tenant fairness, broker transports, arbitrary pagination forms,
  window/backfill semantics or distributed activation.
- Intake has a high-watermark with bounded per-job expansion, not an atomic global
  queue-size reservation. Native synchronous transforms cannot be force-preempted.
- Retained plans/history are not garbage-collected or encrypted by this slice.
- Remote-accepted/local-commit-lost remains at-least-once without destination-side
  deduplication. Source retries require stable resumable source data.
