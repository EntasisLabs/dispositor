# Milestone-one execution and portable bundles

The seeded engine-neutral transform contract is unchanged. `dispositor-core::docket`
adds a strict version-one YAML model and immutable `IntegrationPlan`. Stasis is
pinned to crates.io `stasis-rs = "=0.18.0"`,
`default-features = false`, `features = ["sqlite"]`. Its Grapheme integration is
not enabled. The standalone host instead uses the independently pinned Grapheme
bridge for its default `run` mode.

## Run locally

The repository defaults to jobs=2, debug=0 and incremental=false.
There is no fixed free-space or target-directory size requirement.

```sh
mkdir -p .scratch/tmp
export TMPDIR="$PWD/.scratch/tmp"
python3 examples/http-fixture.py
# In another terminal in this same checkout:
cargo run --locked -p dispositord -- validate examples/native-http.yaml
cargo run --locked -p dispositord -- plan examples/native-http.yaml
cargo run --locked -p dispositord -- run-native-fixture examples/native-http.yaml .scratch/dispositor.db
# Poll runs at the next UTC minute. Or submit a webhook immediately:
curl -i -H 'Content-Type: application/json' -H 'Idempotency-Key: example-event-1' \
  --data '{"id":"example-record","payload":{"hello":"world"}}' \
  http://127.0.0.1:8080/webhooks/fixture/two-page-http
curl http://127.0.0.1:8080/inspect
curl http://127.0.0.1:9010/stats
cargo run --locked -p dispositord -- inspect .scratch/dispositor.db
```

`validate`/`plan` check the declaration contract; activation additionally checks
registered adapters, SDK capacity and whether the schedule has a future occurrence.

Host is loopback-only, not a production authenticated server. The built-in native
reference is exactly `echo` / `native-fixture`. SDK embedders register their own
`Arc<dyn Transform>` against exact `ResolvedTransform` references, then use
`activate_yaml`, `submit`/`poll`, `tick`, `process_once`, and `inspect`. Call `tick`
periodically for recurring polls and call `process_once` in bounded worker loops.
`process_once` also invokes Stasis stale-lease recovery; a crash can wait up to the
30-second Stasis lease before work becomes eligible again. In-process SDK clones
share worker/admission limits. Run one owning SDK/host per database for this slice;
there is no claim of cluster-wide admission limits or distributed plan activation.

## Wire and acknowledgment contracts

Dockets reject unknown fields, unknown versions, empty/duplicate destination IDs,
unpinned references, credential-bearing URL userinfo, non-HTTP URLs, invalid UTC
cron, and out-of-range bounds. Canonical typed JSON (including defaults) is hashed
for the plan revision. YAML whitespace/comments do not create new revisions.

HTTP source response:

```json
{"records":[{"id":"stable-source-record-id","payload":{"any":"JSON"}}],"next_cursor":"opaque-token"}
```

The final page returns `next_cursor: null` or omits it. Subsequent requests use the
same pinned URL with a `cursor` query parameter, not a remote-provided next URL.
Record IDs must be nonempty, unique within a page and stable across source retries.
Page count is bounded; reaching the bound with a non-null cursor is an explicit
failure, not silent truncation. Source pages may be fetched again before their
handoff commits. A source must provide a stable resumable snapshot for guarantees
about *its changing data*. This slice does not persist a separate source snapshot
or implement date windows/backfill.

Webhook body is `{"id":"record-id","payload":...}`. Require `Idempotency-Key`;
return 202 plus job ID only after Stasis admission commits. Admission keys are scoped
to tenant/integration and use first-write-wins semantics, including across reload:
reuse of an event key does not reprocess changed payloads. Use a new key for an
intentional new run. Removed/inactive integrations reject new calls. SDK/host errors
before durable admission do not produce an acceptance response.

Destination 2xx confirms acceptance (not necessarily synchronous remote processing).
408/429/5xx are retryable rejection, other HTTP statuses are permanent rejection,
and transport errors are unknown outcomes. Redirects are disabled. Retries are
bounded to three failed executions, scheduled by Stasis (200 ms requested delay in
this fixture). Unknown outcomes can mean the remote accepted the request.

## Atomic handoff and recovery

```text
PollPage(revision, run, cursor)
  -- stage_child under the parent ExecutionGrant --> ProcessRecord x N
  -- stage_child under that SAME grant -----------> next PollPage(cursor)
  -- Stasis SQLite commit_execution(Success) -----> publish all + terminal parent

ProcessRecord(revision, run, record_id, payload)
  -- exact pinned native Transform -> normalized JSON
  -- stage_child under SAME grant ----------------> Deliver x destinations
  -- SQLite completion --------------------------> publish all + terminal record
```

A cursor is itself the payload of the next-page job; there is no separately advanced
checkpoint that can outrun admitted records. SQLite stages are not runnable jobs.
Completion publishes the entire child set and terminal parent in one transaction.
An aborted completion publishes none. Stasis recovery retires the old execution's
staging and reexecutes the parent under a new grant; deterministic logical child IDs
prevent new logical identities on retry. Committed parents are not reexecuted.

Normalized JSON is stored only in the delivery job payloads that need it. A failed
B delivery retries its own job with that output and the same destination key; it
does not rerun the transform or A. A transform may rerun if its own handoff never
committed; transforms must be pure. No Dispositor queue, outbox or execution log is
introduced. All execution state, attempts, receipts, grants and scheduling are Stasis.
The only Dispositor tables are retained plan definitions and active configuration.

**Remote accepted / local completion lost is a different case:** the recovery can
resend that destination with exactly the same key and bytes. Without a remote
idempotency store this produces duplicate remote effects. This is at-least-once,
not exactly-once. The focused test deliberately uses a non-deduplicating fixture
and observes two accepted requests for one logical delivery key.

## Revisions, reload, bounds and inspection

- Activate only after compile and exact transform registration succeed. Invalid
  config or unavailable transform leaves previous activation unchanged.
- Persist all plan revisions. No latest fallback and no automatic revision garbage
  collection. On restart, embedder must register each native transform revision
  still referenced by pending records. Delivery retries need no transform registry.
- Activation/removal desired state and Stasis schedules reconcile before every
  scheduler tick. A crash between config and schedule writes is repaired before
  new materialization. A storage/reconciliation error is explicit; active desired
  state may already be committed, so inspect it rather than assuming rollback.
- Removal stops new webhook/poll admissions and disables recurring schedules;
  queued jobs continue on pinned revisions. The file watcher rejects invalid
  edits without stopping workers and treats missing files as removal.
- Defaults: four worker lanes and four native blocking transform permits, max 32.
  Permit remains with a running blocking transform even if its awaiting task is
  canceled. Sync native functions cannot be force-preempted; fixture is bounded.
  Stasis grant heartbeats occur every 10 seconds while executing.
- Default intake high-watermark is 10,000 pending jobs, enforced for webhook/manual
  poll intake and scheduler ticks. It is **not** a strict total job cap: already
  admitted records may expand into at most 16 delivery children, and concurrent
  bounded page handoffs can overshoot the high-watermark. Page backpressure
  budgets against downstream work only: queued poll roots and continuations
  still count against intake, but cannot block one another from expanding.
  Deferral uses Stasis without spending retry attempts. This slice does not claim tenant
  fair queuing or cross-process admission reservations.
- Each page is at most 100 records (below Stasis's 128 staged-effects limit), each
  run at most 100 pages, and each record at most 16 destinations. Default HTTP/body
  and transform-output limit is 1 MiB; HTTP timeout is 10 seconds. These limits bound
  each individual fan-out and active work; retained history/plan storage is not
  auto-pruned in this milestone.
- Inspection reports active revisions and Stasis-correlated page/record/delivery
  IDs, destination IDs, states, failures, fencing epoch, committed attempt count and
  outcome classifications. Stasis `Job.attempts` counts *failures*; fencing epochs
  are not counts of executions. Completed-attempt evidence is read from the Stasis
  attempt store. Raw payloads, URLs, plugin error strings and credentials are not
  included. SQLite payload storage itself is not encrypted.

## Native execution regression checks

```sh
TMPDIR="$PWD/.scratch/tmp" cargo test --locked \
  -p dispositor-core -p dispositor -- --test-threads=2
cargo fmt --all -- --check
```

Tests use localhost HTTP and temporary **file-backed** SQLite, not in-memory SQLite.
The handoff probe rejects a SQLite completion statement after children were staged,
reopens the DB and validates rollback plus an idempotent successful completion.
The integration fault tests run a separate test-binary process and exit without
Rust destructors immediately after rejected or successful completion. They cover
both sides of both handoffs, then use Stasis recovery and a test clock to expire
leases without sleeping 30 seconds. This tests rollback + abrupt restart, not an
OS power-cut in the middle of a SQLite fsync or storage-device durability failure.
The 100-record scheduled fixture checks two pages, 100 transform calls, 200 logical
delivery keys and maximum concurrency 2 while eight callers contend for two lanes.
The separate host test launches the real binary and exercises HTTP admission,
invalid file reload, redacted inspection, process termination and SDK/CLI reopen.

The above native evidence is not combined acceptance. See
[combined verification status](combined-verification.md) for new WASM/SQLite
checks and the exact results that are still outstanding.


## Run with retained Grapheme/WASM bundles

See the [P02 portable bundle contract and portability test](p02-portable-bundle.md)
for the exact binary profile, wire format, and artifact hashes.

For this loopback, single-owning-host slice, use a dedicated SQLite DB and a
persistent bundle directory. The module policy is operator-controlled JSON read
once on startup: each key is an approved `sha256:<hex>` WASM digest, and each
value is a list of qualified capabilities that exact binary may execute. The
YAML docket cannot grant capabilities. The default is deny; unknown module
bytes cannot be activated or invoked. Approve only reviewed, pure modules.

With the repository's example HTTP server running, publish the checked-in module:

```sh
fixtures=crates/dispositor-grapheme/fixtures
cargo run --locked -p dispositord -- bundle-publish .scratch/bundles \
  "$fixtures/normalize-a.gr" Normalize core echo "$fixtures/normalize-a.wasm"
```

Each publication outputs `entrypoint`, `artifact_digest` (the immutable bundle
manifest, **not** the WASM hash), and `module_digest` (the WASM hash). For the
checked-in A fixture, save this as `.scratch/modules.json`:

```json
{
  "sha256:ede33e56364d7f4e21865a93a98bb38de275429aa7e8c761ba509f4e68ee8513": ["core.echo"]
}
```

Copy `examples/native-http.yaml` to `.scratch/portable.yaml`; replace its
`transform.entrypoint` with `Normalize` and its `transform.artifact_digest`
with the exact manifest digest printed by publication. Then run:

```sh
DISPOSITOR_BUNDLE_DIR=.scratch/bundles DISPOSITOR_MODULE_POLICY=.scratch/modules.json \
  cargo run --locked -p dispositord -- run .scratch/portable.yaml .scratch/portable.db
```

Publish B before switching the docket ref. Approve both A and B module digests
in the startup policy before issuing work if you plan to switch between them
without restarting. Keep the old module approval and bundle closure while
queued A records can run or be replayed. The DB retains plan revisions and
normalized delivery payloads; the bundle directory retains immutable artifacts
and WASM bytes. Back up both plus the operator policy. Do not cross-wire this
DB with `run-native-fixture`, delete live blobs, or run multiple owning hosts.
There is no automatic plan or bundle garbage collection. After all consumers
and publishers stop, an operator may remove orphan `invoke-*` staging dirs
from the trusted process temporary directory (`TMPDIR`, or the system default),
and from the bundle root for older versions. Runtime bundles can be read-only;
do not remove `blobs/` or clean directories used by running invocations.

Activation verifies the referenced closure before changing desired state. On a
rejected startup declaration the host may resume only one verifiable retained
active plan; an absent file clears desired state while queued plans drain. A
valid B declaration does not require re-registering A: record work resolves
its exact plan and re-verifies the manifest, artifact, module bytes and host
trust; there is no fallback to latest. Missing or corrupt retained revisions
fail explicitly. Delivery jobs load the pinned destination and persisted output,
not the transform. **Delivery is AT LEAST ONCE:** if the remote accepts and
local completion is lost, the exact same key and payload can be sent again;
remote deduplication is required to avoid a repeated side effect.

The SDK runs verification and transform calls off the async scheduler under one
bounded permit pool. The bridge bounds bundle and JSON bytes and Grapheme MIR
steps/depth, but the pinned backend cannot enforce hard per-call WASM
CPU/deadline, memory or output quotas. A blocking call cannot be force-preempted.
This is a **trusted-module-only** deployment, not hostile code isolation; see
[adapter limits](../crates/dispositor-grapheme/README.md).

### Stasis SQLite upgrade

[Stasis 0.18.0](https://crates.io/crates/stasis-rs/0.18.0) replaces the Git pin, brings `rusqlite` 0.43, and keys recurring fires by the nominal slot rather than the scheduler wake time. The earlier v0.15.0 → v0.17.1 SQLite upgrade from schema 4 to 6 was verified on a disposable ledger: migrations 5 and 6 add poison and handler-step tables, and the ledger retained its active revision, recurring row, job IDs, admission replay, and in-flight retry's wire key.

Before upgrading, **quiesce every old scheduler, worker, and ingress process** using the ledger and take a consistent offline SQLite backup. Reconcile any retained legacy recurring leases and ambiguous pending slots before resuming scheduling. Review durable roots and delivery evidence against the retained schedule and destination records: a lease alone cannot tell you whether the old scheduler published the root, and lease expiry is not permission to replay. If you cannot resolve a slot, keep the affected schedule stopped. Dispositor preserves `last_run_at`, the lease markers and the ambiguous due slot through projection, disable and re-enable; once due with an expired legacy lease, Stasis reports an unresolved lease instead of inserting a replacement root. Do not clear leases blindly, rewrite old identities, or replay deliveries solely because a scheduler error was reported.

The release makes **new** SQLite materialization atomic; it does not repair historical partial or duplicate occurrences, undo past effects, or provide exactly-once remote delivery. For current Linux verification, including a same-host offline backup/restore drill, see the [Linux recovery runbook](linux-recovery-baseline.md). Downgrade is unverified. Keep the pre-upgrade backup and plan how to reconcile any post-upgrade effects before restoring it; do not run the old binary against the upgraded ledger as a rollback procedure.
