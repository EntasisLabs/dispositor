# Dispositor examples

New to Dispositor? Start with **[HTTP fan-out](#1-send-one-webhook-to-two-destinations)** to see what the runtime does with one event. Then **[map an order with Grapheme](grapheme-orders/README.md)** to change what a destination receives. If you already know what you need, use the [example map](#3-find-your-integration-pattern).

A **docket** is the integration's configuration: where records come from, which mapping runs, and where the resulting JSON goes. Dispositor compiles it into a revision; Stasis tracks work and retries in SQLite. Each destination has its own delivery job. In the native profile a transform runs per record **before** fan-out: destinations on one docket receive the same mapped value.

## 1. Send one webhook to two destinations

This first demo uses native fixture mode and copies the payload unchanged. Destination `b` intentionally rejects the first attempt; `a` does not need to be sent again. The new [webhook-only docket](http-fanout.yaml) keeps the counts free of scheduled traffic. The existing [webhook plus poller docket](native-http.yaml) still works at its original path.

**Set up.** You need a Rust/Cargo toolchain that can build the locked workspace, a C/C++ toolchain (including Clang/libclang where required by bindgen), CMake, Python 3 and `curl`. From the repository root:

```sh
CARGO_INCREMENTAL=0 CARGO_PROFILE_DEV_DEBUG=0 cargo build --locked -j 2 -p dispositord
```

For a warmed Cargo cache, add `--offline` here and to subsequent Cargo commands. The commands below assume the default Cargo target directory. No external endpoints are used at runtime; ports `8080` and `9010` must be free. Use only trusted local processes and synthetic data: the mock sink exposes the last received payloads in memory, and the daemon's management API is not a public ingress service.

**Terminal 1** — start the source/sink fixture:

```sh
python3 examples/http-fixture.py
```

**Terminal 2** — validate the YAML, view the compiled plan, and start the daemon with a fresh database:

```sh
mkdir -p .scratch
demo=$(mktemp -d .scratch/http-fanout.XXXXXXXX)
target/debug/dispositord validate examples/http-fanout.yaml
target/debug/dispositord plan examples/http-fanout.yaml
NO_PROXY=127.0.0.1 no_proxy=127.0.0.1 target/debug/dispositord \
  run-native-fixture examples/http-fanout.yaml "$demo/dispositor.db" 127.0.0.1:8080
```

**Terminal 3** — wait for the daemon's listening message, then send a record:

```sh
curl --noproxy '*' -i -H 'Content-Type: application/json' -H 'Idempotency-Key: order-1001' \
  --data '{"id":"order-1001","payload":{"order_id":"1001","total_cents":2499}}' \
  http://127.0.0.1:8080/webhooks/fixture/http-fanout
curl --noproxy '*' -fsS http://127.0.0.1:8080/inspect
curl --noproxy '*' -fsS http://127.0.0.1:9010/stats
curl --noproxy '*' -fsS http://127.0.0.1:9010/received
```

- **Admission:** expect `202 Accepted` and a `job_id`. That means the ledger accepted the record, not that the destinations got it. Repeating the same request with the same key returns the original admission; even changing the body won't make that key process again. Use a fresh key for a new event.
- **Delivery:** repeat the GETs (not the POST) until both destination jobs show `Succeeded` in `/inspect`. On a fresh run, `/stats` then shows `a: {requests: 1, unique_keys: 1}` and `b: {requests: 2, unique_keys: 1}`. `b` retried with the same destination key after its HTTP 503. Keys help a real destination deduplicate, but this fixture does not deduplicate accepted effects.
- **Payload:** `/received` shows `{"order_id":"1001","total_cents":2499}` under both `a` and `b`. It's the `payload`, not the ingress envelope with `id`. `/inspect` does not expose payloads. A successful HTTP acknowledgment is evidence of destination acceptance, not a guarantee of downstream processing or exactly-once effects.

**Clean up.** Press `Ctrl-C` in terminals 2 and 1. After the daemon stops, run `rm -r -- "$demo"` in terminal 2 to remove only this demo's database directory. Keep the build to reuse in the next example. Restart both processes with a fresh directory for the same counts on the next run.

## 2. Map one order to two different schemas

[Build and run the Grapheme order example](grapheme-orders/README.md). It compiles two editable queries, publishes bundles, submits the same synthetic order to two separate docket runs, and compares the **actual HTTP destination bodies** with expected billing and warehouse JSON.

## 3. Find your integration pattern

**Demo** means you can run a standalone walkthrough with synthetic data. **Test fixture** means Cargo or a provided harness supplies runtime wiring and peers. **Config reference** means the YAML illustrates declarations or needs a reviewed binding and a matching source/destination; it isn't a complete invocation. The test commands assume cached dependencies; omit `--offline` on a first build if needed.

| Pattern | Start here | What you can run or expect |
| --- | --- | --- |
| Webhook and independent HTTP delivery | [Fan-out demo above](#1-send-one-webhook-to-two-destinations), [compiled receiver config](keryx/p01-receiver.yaml) | `run-native-fixture` uses the built-in pass-through transform (no Grapheme source or WASM guest needed). For reviewed bindings, auth and forwarding, see [receiver](../docs/p03-http-receiver.md) and [forwarding](../docs/p04-http-forwarding.md); the [P01 daemon fixture](../docs/p01-receiver.md#reproducible-loopback-demo) exercises real loopback delivery. |
| Scheduled pull and pagination | [Native demo docket](native-http.yaml), [compiled poller config](keryx/p05-poller.yaml) | For the runnable native variant, use the fan-out setup but substitute `examples/native-http.yaml` and a fresh DB; wait for the next UTC minute. The mock serves 50 records per page. Dispositor follows `next_cursor` once and sends all 100 records to each sink per completed poll. No webhook POST is needed. After the first run, `/stats` shows 100 unique keys at each sink and 101 requests at `b` because of its retry. For the separate compiled profile see [scheduled polling](../docs/p05-scheduled-http-polling.md) and [offset/cursor/Link rules](../docs/p06-http-pagination.md). Test: `cargo test --locked --offline -j 2 -p dispositor p06`. |
| Tenant × endpoint | [Reviewed matrix config](keryx/p07-matrix.yaml), [legacy declaration reference](keryx/matrix.yaml) | [P07](../docs/p07-tenant-endpoint.md) explains `run-keryx-matrix`, pair overrides and credential scopes. The reviewed test harness supplies bindings and credentials: `cargo test --locked --offline -j 2 -p dispositord --test p01_receiver p07`. The legacy declaration is not a ready-to-run matrix. |
| Date windows and backfill | [Date-window config](keryx/p08-date-window.yaml) | The source implements the `from`/`until` predicate. [Explicit SDK backfill](../docs/p08-date-windows-backfill.md#executable-contract) runs a historical interval without advancing the live schedule. Test: `cargo test --locked --offline -j 2 -p dispositor --features grapheme --lib p08`. YAML alone does not request a backfill. |
| Per-record HTTP enrichment | [Enrichment config](keryx/p09-enrichment.yaml) | One configured loopback lookup per record in a single non-paginated compiled poller. [P09](../docs/p09-multi-step-enrichment.md) explains the transform's decide/map stages and fixture: `cargo test --locked --offline -j 2 -p dispositor --features grapheme --lib p09`. Not arbitrary workflow or guest-controlled HTTP. |
| RabbitMQ | [Local disposable broker harness](transports/rabbitmq/run.sh), [SDK test config](transports/rabbitmq/native-webhook.yaml) | `sh examples/transports/rabbitmq/run.sh` is opt-in; needs local Docker and the pinned image (may pull it). It runs the real broker tests and removes its container. The daemon requires a [trusted loopback profile](../docs/p10-runtime.md), an approved binding and pre-existing broker topology; the test YAML alone doesn't configure the broker. |
| TCP / MLLP | [Synthetic HL7 and loopback test](transports/mllp/README.md) | `cargo test --locked --offline -j 2 -p dispositor-mllp --test loopback`. The harness handles framing and ACK correlation using a synthetic message. Daemon TCP profile is [MLLP on trusted loopback](../docs/p10-tcp-mllp.md), not arbitrary TCP scripting or full HL7 validation. |
| Unary gRPC | [Roundtrip example](transports/grpc/roundtrip.rs), [example config](transports/grpc/receiver.yaml) | `cargo run --locked --offline -j 2 -p dispositor-grpc --example grpc-loopback` starts a local SDK receiver and shows admission, not forwarding (no worker). The [profile](../docs/p10-grpc.md) uses a specific unary admission RPC on trusted loopback, not arbitrary gRPC methods. |

The [native transport profiles](../docs/p10-runtime.md) are only for a trusted local broker or gateway; loopback is not authentication. For declaration-only exploration (including the broader [HTTP declaration sample](keryx/http-receiver.yaml)), use `target/debug/dispositord docket compile FILE` with the [docket reference](../docs/keryx-docket.md). This shows what a file declares, not what the host will activate.
