# Dispositor reliability lab (v1)

Development-only, on Linux. The ordinary SDK tests use the published locked
Stasis 0.18.0; the explicit overlay runner additionally reuses the Stasis
simulation library from a reviewed local commit. Production manifests, lockfile,
and binaries are unchanged. No external services are necessary.

## Run and replay

```sh
export CARGO_BUILD_JOBS=2
export DISPOSITOR_SIM_ARTIFACTS=$(mktemp -d)
cargo test --locked -p dispositor --lib sim:: -- --nocapture --test-threads=1
cargo test --locked -p dispositor -p dispositor-core
cargo fmt --all -- --check
```

`DISPOSITOR_SIM_SCENARIO=/absolute/path/to/scenario.json` replaces the bundled
`crates/dispositor/src/sim/scenario.json` in both runners. Save it with artifacts.
Choose a fresh evidence directory per invocation. For the combined run:

```sh
scripts/sim-stasis-overlay.sh /path/to/clean/stasis-checkout FULL_STASIS_OID /path/to/new/lab-output
```

The overlay archives the committed Dispositor tree, patches the copied manifest
and resolves a separate lockfile using the exact Stasis Git revision. It retains
both OIDs, the lockfile, dependency tree, logs and observations. Re-execute the
locked command in `lab-output/workspace` for replay. The test adapter implements
`LabClock` using Stasis `SimClock`; the fallback implements the same public
Stasis `Clock` seam. `AtomicIdGenerator` is seeded and shared with the SQLite
runtime. Both use actual SDK activation, poll admission, Stasis claim/retry,
transform registration, persistence and HTTP delivery; neither emulates the job
engine. No recurrence materialization occurs in this explicit poll case.

## Contract and scope

The scenario is versioned JSON with stable run/record IDs, seed, two fixed cursor
pages, one sink fault interval starting at zero and recovering at a whole-second
boundary, and an independently authored expected delivery ledger. The seed
initializes runtime IDs, not a workload generator. The transform fixture converts
integer amounts to cents; each record fans out to two distinct destinations.
The fault commits the sink effect and returns 503, deliberately modeling a
non-atomic response, then acknowledges a repeat using the same idempotency key.
There must be six logical effects and seven wire attempts for the bundled case.
This is at-least-once transport, **not** exactly-once delivery: the fixture's
recipient deduplicates, not Dispositor. A recipient that ignores the key could
apply the effect twice.

Reconciliation compares actual payload effects with the independent ledger,
checks all jobs are terminal-success, verifies expected page/record/delivery
counts, joins observed wire keys to actual durable job IDs and checks failure
and completed-attempt counts. No missing/unexpected effects or additional retry
attempts are allowed. Run admission with the same key must be idempotent.

Virtual runner: single worker, one `process_once` at a time, fresh SQLite memory
and stable endpoint across the two runs. Time jumps only at idle boundaries.
Compare normalized ordered wire attempts, logical time, job state counts and
final job outcome projection. Port-dependent IDs are joined to logical IDs;
wall timings are excluded. Because HTTP and Tokio are real, this is a controlled
serial virtual-clock replay, not a general deterministic concurrent scheduler.
Stasis's cooperative `Exec` cannot drive arbitrary OS network I/O or Tokio
blocking transforms. A future fully simulated runner needs injectable source
and destination transport ports and a transform executor port that cooperates
with the task seam; production adapters must retain existing request/response,
retry/error classification, and claim settlement contracts.

Process runner: a loopback fixture remains alive while two fresh OS test-worker
processes open the same disposable SQLite file. The first exits with code 86
without destructors after the retryable settlement is durable; the second opens
and drains. Recovery is gated by both the observed crash and elapsed fault
boundary. Each child has a bounded deadline and parent kill/reap guard. This
covers committed failure/restart, not a kill between remote acceptance and local
settlement (existing SDK crash regressions cover such boundaries independently).
Real OS timestamps, port allocation, job ordering and timing are not promised
reproducible. The same oracle applies to the final logical ledger.

Artifacts: `virtual-a.json`, `virtual-b.json`, `normalized.json`,
`before-crash.json`, `real-process.json`, and in the overlay
`stasis-trace-hash.json`. Preserve raw inspection and attempts alongside normalized
projection. Artifacts contain only synthetic records. No host clock changes,
Docker, daemon configuration, external services or deploys are involved.

## Next campaigns

Fake-rs generators should emit a resolved, immutable versioned scenario (not
runtime random draws), stable operation and record IDs, named split seed streams,
source pages, typed transform/routing specification, fault targets and expected
recipient effects independently of the execution path. Extend the oracle with
explicit allowed duplicate and terminal-failure semantics; unsupported fault
kinds must fail rather than silently skip. Capture seed, resolved scenario,
runner kind, revisions/lockfile hashes, normalized projection and raw timeline.
Once transport/transform seams exist, use Stasis `Exec`, choice tapes and
fault-control primitives for bounded concurrent replay and minimization. For
homelab campaigns, keep the same scenario and oracle; isolate per-run DBs and
recipient namespaces, add explicit readiness/partition/restart barriers, process
lifetimes and resource budgets. Never compare real OS traces byte-for-byte.
No fake-rs or distributed provisioning is included in v1.
