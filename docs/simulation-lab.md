# Dispositor reliability lab (v1)

Linux-only integration campaign, dev-only. Ordinary SDK tests use the
published locked Stasis 0.18.0. The isolated lab uses GitHub Stasis `main`
revision `7014f3cc5cc157e5b548b59620610e3b0f6cc4cd`
(merged [Stasis PR #56](https://github.com/EntasisLabs/stasis/pull/56)), which contains
the historically verified scheduler tip `9b7020b5cb965ec4b6fe7fd2c2c2cfb5e7a77a3c`.
Production Stasis source, manifest semantics and executable features stay
unchanged; the additional locked fake-rs/rand dependencies are dev-only.
Test-only seams are compiled out of normal builds. No external services are
necessary for the simulation suite.

## Run and replay

From the clean, committed Dispositor simulation branch:

```sh
export CARGO_BUILD_JOBS=2
export DISPOSITOR_SIM_ARTIFACTS=$(mktemp -d)
cargo test --locked -j 2 -p dispositor --lib sim:: -- --nocapture --test-threads=1
cargo test --locked -j 2 -p dispositor -p dispositor-core -- --test-threads=2
cargo fmt --all -- --check
scripts/sim-stasis-overlay.sh /path/to/new/lab-output
```

The overlay archives the committed Dispositor tree, patches only the copied
manifest and installs the separately committed `scripts/sim-stasis-overlay.Cargo.lock`.
All three Stasis packages (`stasis-rs`, `stasis-rs-macros`, `stasis-sim`) must
resolve from the exact public Git revision above. Cargo runs with `--locked`;
there is no dependency resolution on the normal gate. It retains OIDs,
toolchain, dependency tree, lockfile, lock hash, logs and artifacts. Keep the
generated workspace for locked reruns. When intentionally refreshing the overlay
for dependency or workspace version changes, run the script with
`--refresh-lock` on Linux, review the generated `evidence/Cargo.lock` and copy
it to `scripts/sim-stasis-overlay.Cargo.lock` in a reviewed commit. Never copy
it over the production lockfile.

The Linux verification workflow runs the bounded overlay suite as a separate,
required-for-release job on the exact PR head, main push and manual dispatch.
It pins Rust 1.100.0, the overlay lock and the default generated input (seed 43,
3 records, page size 2, fanout 2); the fixed scenario is committed. It requires
replay, exploration and process evidence, including the acceptance gap and
independent ledgers. Evidence is uploaded even on failure when available.
The normal locked registry-based recovery and candidate job remains unchanged.
Publication preflight requires the entire exact-main Linux push run to succeed,
including the simulation job. No retained scale-case success is implied.

`DISPOSITOR_SIM_SCENARIO=/path/to/scenario.json` selects an already resolved
scenario for both runners. Without it the fixed input is seed 42. The overlay
also generates one resolved scenario from seed 43 (override with
`DISPOSITOR_SIM_GENERATE_SEED`), using seeded fake-rs generation; both runners
consume that same resolved object. See expansion parameters below.

To replay a recorded input and tape independently, from `lab-output/workspace`:

```sh
export DISPOSITOR_SIM_SCENARIO=/path/to/lab-output/evidence/resolved-scenario.json
export DISPOSITOR_SIM_TAPE=/path/to/lab-output/evidence/tape.json
export DISPOSITOR_SIM_ARTIFACTS=$(mktemp -d)
cargo test --locked -j 2 -p dispositor --lib sim::stasis_overlay::shared_stasis_tape_replay -- --nocapture --test-threads=1
```

Use `generated-resolved-scenario.json` and `generated-tape.json` for the generated
case. The runner compares the supplied tape with the actual consumed choices
(including length) and compares ordered trace and projection against a fresh
seeded run. Stasis's underlying replay API is intentionally permissive for
shrinking, so equality at this consumer boundary is required.

## Contract and scope

The versioned JSON contains stable run/record IDs, seed, two cursor pages, a
single typed `applied_then_503` fault interval starting at zero and recovering
at a whole-second boundary, and an independent expected delivery ledger.
Unknown fields/fault kinds and invalid bounds are rejected. The transform
converts integer amounts to cents; each record fans out to two destinations.
The fault applies the recipient effect and returns 503, then acknowledges a
repeat using the same idempotency key after healing. Exactly six logical effects
and seven wire attempts are required. At-least-once transport with recipient-side
idempotency is **not** exactly-once delivery.

Reconciliation compares actual payload effects with the independent ledger,
checks all jobs are terminal-success, verifies page/record/delivery counts,
joins wire keys to actual durable job IDs and checks failure and completed-attempt
counts. No missing/unexpected effects or extra retries are allowed. Run admission
with the same key must be idempotent. Both runners use this oracle; generated
cases additionally compare canonical terminal job and page projections.

### Deterministic runner

`DeterministicRunner::run(&Scenario, Option<Vec<u64>>)` uses Stasis `Exec`,
`SimClock`, `AtomicIdGenerator`, real SQLite job stores, and actual Dispositor
SDK activation, poll admission, claims, retries, transformations and settlement.
The SDK test-only HTTP adapter intercepts built requests at the transport
boundary, feeding synthetic response bytes back through real response decoding,
status classification and pagination. The fixture transform runs synchronously
with the ordinary semaphore and panic/error handling. No OS network or blocking
transform threads are driven by `Exec`. The stable fixture URL makes durable
IDs comparable. The bounded driver processes one SDK claim at a time, allowing
Stasis cooperative tasks (including lease renewers) to interleave; virtual time
advances only at idle boundaries. It drains detached lease tasks and checks no
parked task remains. Exact replay has seed/tape/ordered trace/hash and normalized
projection evidence. This is not a general concurrent multi-worker scheduler or
an emulator for arbitrary transport or transform behavior. The additional
registry-only virtual-clock HTTP smoke test is not the exact replay runner.

### Linux process runner

The loopback fixture stays alive while two actual OS test-worker processes open
the same fresh disposable SQLite file. The first exits with code 86 without
destructors after persisting retryable failure. The second opens and drains.
Each child registers its transform, opens the store, publishes its PID readiness
and waits for an explicit parent release. Parent verifies the PID/exit status,
inspects the durable retry checkpoint, waits until the elapsed fault boundary,
heals and restarts. Each child has a bounded deadline and parent kill/reap guard.
This original case covers committed failure/restart; the expansion adds a
kill between remote acceptance and local settlement. OS timestamps, job order, and timing are not promised
reproducible. Both runners reject unsupported fault kinds; SQL lost-ack, clock
jumps, partitions and arbitrary process-kill points are not v1 scenario events.

Artifacts: `deterministic-{a,b}.json`, `tape.json`, `resolved-scenario.json`,
`real-process.json` (including crash checkpoint, attempts, PID readiness and
elapsed timeline), `generated-deterministic.json`, `generated-process.json`,
`generated-resolved-scenario.json`, `generated-tape.json`, process projections,
and the older serial smoke artifacts `virtual-{a,b}.json`, `normalized.json`.
Preserve raw inspection alongside normalized projection. No host clock changes,
Docker, daemon configuration, external services or deployments are involved.

## Expansion lab (terra, December 2026)

Fake-rs 4.4.0 is a dev dependency; seeded `StdRng` generates synthetic invoice
amounts, company, contact and city. A separate seed stream chooses the fault.
Generation is repeatable with the locked dependencies. Configure
`DISPOSITOR_SIM_GENERATE_SEED`, `DISPOSITOR_SIM_RECORDS`,
`DISPOSITOR_SIM_PAGE_SIZE` (1–100), `DISPOSITOR_SIM_FANOUT` (1–8).
The generated scenario is retained before execution. For example, in the
pinned overlay:

```sh
DISPOSITOR_SIM_GENERATE_SEED=44 DISPOSITOR_SIM_RECORDS=37 \
DISPOSITOR_SIM_PAGE_SIZE=10 DISPOSITOR_SIM_FANOUT=3 \
DISPOSITOR_SIM_ARTIFACTS=/path/to/new/evidence \
cargo test --locked -j2 -p dispositor --lib \
  sim::stasis_overlay::generated_scenario_both_runners -- --nocapture
```

The recipient syncs each new effect to an append-only journal before responding,
then reconstructs its idempotency index before worker recovery. This is
at-least-once delivery, not exactly-once. `applied_then_crash` withholds the
HTTP response after sync and SIGKILLs the child; inspect the Running job before
restart, then wait for actual lease expiry. Virtual mode rejects this event.
Other unsupported events (SQL lost acknowledgment, partitions, clock jumps)
remain rejected. The real runner supports two concurrent claim lanes within
one owner and concurrent independent process ledgers. The SDK intentionally
rejects multiple process owners of the same ledger; do not bypass that guard.
The cooperative runner is serial-claim, with lease/transport interleavings;
`bounded_cooperative_schedule_exploration` exercises Uniform, Pct and Switch
with three scheduler seeds each and exact replay.

The 10k campaign uses seed 10000, 100 pages and two destinations. The initial
virtual attempt hit the Stasis Exec cumulative 100,000-poll limit while
draining detached lease renewers. The scheduler continuation resolved that
blocker with explicit bounded budgets, completed-task reclamation and timer
cleanup, retaining the default safety limit and replay ordering. The public operator inspection
remains bounded; the isolated lab uses a test-only full quiescent snapshot
with identical projection and attempt history, avoiding repeated full scans.
Keep the same executable on disk for the entire process campaign: rebuilding
into its target directory during a run can invalidate a later child launch.


## Historical scale evidence (not a new integration test)

The historical Linux campaign used Dispositor
`11f2bb6608868388b01c4757f1158f4248c513fb` and Stasis
`9b7020b5cb965ec4b6fe7fd2c2c2cfb5e7a77a3c`. The retained real-process run,
seeded deterministic run and independent tape replay each reconciled 10,000
records, 20,000 recipient effects, 20,001 delivery attempts and 30,100 successful
jobs with zero oracle violations. Both deterministic runs used a 200,000-poll
budget, matching all 100,327 scheduler choices and 130,431 ordered trace
entries, with zero live tasks or timers remaining. Seeds 44–46 also matched
their historical tapes, traces and projections. These are laboratory results,
not production performance claims.

The raw evidence remains on terra, outside Git. Identify the archived evidence
by these SHA-256 digests (not hashes of the new GitHub overlay):

| Artifact | SHA-256 |
| --- | --- |
| Original evidence manifest | `f3a394a66f56b3b234db18663de1dfffa24564d6b66a923030754fa576ad1f44` |
| Retained scale scenario | `59f533ef5c99df66d8a13e737fe6a72d3313d872082a2d24beaa8f608c5957fa` |
| Retained process inspection | `7be852b7f49c8e56897321dfa66089e6bb3f253520f765e5fb5d1f099ae11db6` |
| Exact scale tape (both runs) | `4d4acf2faabde91059d1ebc604fa3d86ee154b34bb1ecd31ae85d146fc02692c` |
| Deterministic trace hash | `48b964a854288189e26def404309b8f901dbfa78defd4d7e4a802ef35ca4702d` |
| Scheduler evidence manifest | `26b410ace585c922639ed5d63afabff349bea3967d1c12bbf764931fcfee4fa9` |

For a separate explicit retained-case run, enter the generated overlay workspace
and supply the saved scenario, process projection and a fresh artifact directory:

```sh
DISPOSITOR_SIM_SCENARIO=/path/to/retained-scenario.json \
DISPOSITOR_SIM_RETAINED_PROJECTION=/path/to/retained-process-projection.json \
DISPOSITOR_SIM_POLL_BUDGET=200000 \
DISPOSITOR_SIM_ARTIFACTS=/path/to/new/evidence \
cargo test --locked -j2 -p dispositor --lib \
  sim::stasis_overlay::exact_retained_campaign -- --exact --nocapture
```

Repeat in a separate process with `DISPOSITOR_SIM_TAPE` pointing at the first
run's tape and a new artifact directory. Compare complete inspections and
ordered traces as well as the replay tape. The default CI suite does not run
this retained-artifact scale campaign.
