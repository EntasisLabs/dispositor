# P11: declarative lifecycle

`dispositord run-desired MANIFEST DB [127.0.0.1:8080] [workers=4]` uses the same loopback host, Stasis SQLite runtime, and trusted bundle policy as single-docket mode. Set `DISPOSITOR_BUNDLE_DIR` and `DISPOSITOR_MODULE_POLICY` as for `run-keryx`. Give this host exclusive control of the ledger and ingress resources. The command can take over an existing legacy ledger with a **valid complete set**; a managed ledger cannot then be edited by legacy per-docket activation/removal APIs.

Publish one UTF-8 JSON file via a same-directory atomic rename. This is a replacement, not a patch:

```json
{
  "version": 1,
  "retirement": "drain",
  "dockets": []
}
```

An empty `dockets` list deliberately removes all dockets. Missing, unreadable, malformed, or rejected files do not. Entries are `{"kind":"m1","docket_yaml":"…"}` or `{"kind":"receiver","package":{…}}`, `{"kind":"poller","package":{…}}`, `{"kind":"matrix","package":{…}}`. Each `package` is the existing JSON input to the corresponding `run-keryx*` command (inline, not a file path). Limits are 8 MiB, 64 entries and 1024 expanded plans. Roll back by republishing the previous complete set with the intended retirement policy. Keep its reviewed bundle bytes and grants available, including while historical work remains.

## Guarantees and boundaries

- A candidate is fully lowered and checked before activation. The daemon verifies credential and transport readiness, rejects conflicting tenant-wide HTTP limits, and holds any newly needed TCP sockets before committing. Duplicate docket scopes, native TCP ownership, RabbitMQ queue ownership, and external TCP bind conflicts reject the whole candidate. Broker reachability is not candidate validity; P10 supervisors handle temporary transport failures.
- The durable cutover is one transaction: all active `(tenant, integration) → revision` bindings, retained canonical plans, schedule activation timestamps, and requested cancellation intent. SDK admission and scheduler ticks are serialized with cutover. HTTP/native adapters keep the P10 revision check and durable-ACK boundary, so an outgoing adapter cannot admit into a changed or removed revision. Replacing a protocol or listener on the same address can briefly interrupt service while the old listener closes and the new one rebinds; an external bind race after that close is retried by the existing supervisor. The atomic guarantee is **admission and desired state**, not uninterrupted availability across sockets or brokers.
- `drain` leaves admitted work alone. Retained plans, checkpoints, deliveries and exact transform references do not follow the active revision. Work can still retry after restart. `cancel` durably marks only displaced revisions and drives outstanding jobs to Stasis `Canceled`, including staged children. Stasis fences stale execution and signals running workers. Cancellation does not retract an already-sent request, a confirmed durable ACK, or remote side effects. Rolling back to a canceled revision finishes its outstanding cancellation before reopening intake; a retry with the original idempotency key still names the original job and is not a replay.
- The active registry is authoritative; Stasis recurring rows are a recoverable projection. Reconciliation runs before cron materialization, keyed by the existing revision-derived schedule ID. A reactivated revision uses the existing ID but does not catch up on inactive slots. Reapplying or restarting an unchanged declaration does not reset its cursor. When startup rejects a candidate, the daemon verifies and restores the last committed set (including a deliberate empty one) or fails closed if it cannot verify it.
- Embedders use `Sdk::replace_desired(plans, Retirement::{Drain, Cancel})`, `resume_desired`, and `tick`. They own host credential checks, listener preparation, and projection onto their ingress adapters. Use one SDK runtime with cloned handles for admissions and workers. This does not add a second scheduler or execution ledger: Stasis owns materialization, leases, retries and cancellation. P11 uses a read-only selector over the pinned Stasis SQLite v3 job rows to find outstanding work by revision; a generic scoped job selector is an upstream follow-up before adopting another runtime storage layout. P11 does not garbage-collect historical plans/bundles, support distributed activation, or introduce P12 operator actions.

## Reproduce locally

```sh
export CARGO_TARGET_DIR="$PWD/target" CARGO_INCREMENTAL=0
mkdir -p "$CARGO_TARGET_DIR/p11-tmp"
export TMPDIR="$CARGO_TARGET_DIR/p11-tmp"
cargo test --workspace --locked --offline -j 2 p11
cargo test --workspace --locked --offline -j 2
```

The P11 tests cover complete-set change/remove/add/rollback, no state or schedule mutation on rejection, reconciliation after reopening between registry commit and schedule projection, queued/child/running cancellation versus drain, and a real HTTP + MLLP daemon cutover with invalid listener collisions, durable ACKs, and last-known-good restart. The date-window integration fixture exercises the same replacement with stored live and historical checkpoints across repeated SDK opens; it asserts the old URLs, windows, revision-tagged payloads and delivery keys. Existing P10 tests exercise native loopback behavior. The five ignored RabbitMQ tests require a disposable broker (see `examples/transports/rabbitmq`) and are not part of the offline workspace command.

See the [P12 local operator contract](p12-operator-tools.md) for drains, cancellation fences across rollback, exact-revision replay, and exclusive owner requirements.

The opt-in [live operator v1 contract](live-operator.md) uses the same intake guard and Stasis exact-cycle resume. It does not change desired-set publication, retirement or rollback semantics.
