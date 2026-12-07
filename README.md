# Dispositor

Dispositor is a Rust runtime for declarative integrations. Describe an integration in a YAML *docket*: how data arrives, how to transform it, and where to send it. Run it with the `dispositord` daemon or embed it in a Rust application with the `dispositor` SDK. No AI service or external control plane is required.

Dispositor compiles declarations into revisioned plans and owns protocol I/O. [Stasis](https://github.com/EntasisLabs/stasis) handles durable jobs, scheduling, retries, and recovery in SQLite. [Grapheme](https://github.com/EntasisLabs/grapheme) runs transforms from reviewed, digest-pinned Grapheme/WASM bundles. Work already admitted keeps its original plan and transform revision when configuration changes.

## What you can run

| Capability | What's implemented |
| --- | --- |
| **HTTP intake and delivery** | Accept webhooks with compiled [receiver policies](docs/p03-http-receiver.md), acknowledge after durable admission, and [forward to configured HTTP destinations](docs/p04-http-forwarding.md) with independent delivery outcomes. |
| **Scheduled pulls and backfills** | Run [scheduled HTTP polls](docs/p05-scheduled-http-polling.md) with [bounded pagination](docs/p06-http-pagination.md), configure reviewed [tenant × endpoint matrices](docs/p07-tenant-endpoint.md), or run [date-window backfills](docs/p08-date-windows-backfill.md) separately from live polling. |
| **Transforms and enrichment** | Bind [trusted Grapheme/WASM bundles](docs/p02-portable-bundle.md) to a plan. Use [bounded enrichment](docs/p09-multi-step-enrichment.md) for an optional host-owned HTTP GET per record before mapping and delivery. |
| **Native transports** | Receive and deliver through [RabbitMQ](docs/p10-rabbitmq.md), [TCP/MLLP](docs/p10-tcp-mllp.md), or [unary gRPC](docs/p10-grpc.md) using the daemon's [native transport profiles](docs/p10-runtime.md). |
| **Declarative rollout** | Use [`run-desired`](docs/declarative-lifecycle.md) to validate and atomically replace the complete active docket set. Drain or cancel work from displaced revisions, restore the last committed set after a rejected startup manifest, or roll back by republishing a prior set. |
| **Local operations** | Use [`ops`](docs/p12-operator-tools.md) to inspect runs, revisions, and attempts, and list dead letters. With exclusive offline access, cancel jobs, resume eligible failed work, or deliberately replay a webhook against an exact revision. |

The [docket reference](docs/keryx-docket.md) describes the pinned KeryxFlux dialect, schema, compiler, and executable subset. Compiling a declaration does not mean every option can run; Dispositor does not load CLR plugins or claim full KeryxFlux runtime parity.

## Try it locally

From the repository root, start the [local HTTP fixture](examples/http-fixture.py) with Python 3:

```sh
python3 examples/http-fixture.py
```

In a second terminal, use Rust/Cargo to validate and preview the [fixture docket](examples/native-http.yaml), then run the daemon with its built-in echo transform. This fixture does not require a Grapheme bundle or credentials.

```sh
mkdir -p .scratch
cargo run --locked -p dispositord -- validate examples/native-http.yaml
cargo run --locked -p dispositord -- plan examples/native-http.yaml
cargo run --locked -p dispositord -- run-native-fixture examples/native-http.yaml .scratch/dispositor.db
```

In a third terminal, submit an event and inspect the run and the fixture's delivery counts:

```sh
curl -i -H 'Content-Type: application/json' -H 'Idempotency-Key: hello-1' \
  --data '{"id":"hello","payload":{"message":"Hello, Dispositor"}}' \
  http://127.0.0.1:8080/webhooks/fixture/two-page-http
curl http://127.0.0.1:8080/inspect
curl http://127.0.0.1:9010/stats
```

A `202` means the event is durably queued, not that downstream delivery has finished. Reusing the same idempotency key refers to the original admission. The example also polls the fixture at the next UTC minute. For the SDK and bundle-based setup, see the [execution guide](docs/execution.md); for other runnable examples, see [`examples/`](examples/).

## Workspace

| Crate | Responsibility |
| --- | --- |
| `dispositor-core` | Docket model, compiler, and engine-neutral contracts |
| `dispositor` | Embeddable SDK, Stasis runtime bindings, and HTTP integration |
| `dispositord` | Standalone host, docket and bundle CLI, and local operator commands |
| `dispositor-grapheme` | Portable transform bridge; included in the daemon, optional via the SDK's `grapheme` feature |
| `dispositor-rabbitmq`, `dispositor-mllp`, `dispositor-grpc` | Native transport adapters |

## Runtime boundaries

- Run one owning runtime per local SQLite ledger. The standalone daemon's management surface and native transport profiles are designed for trusted loopback use, not as an authenticated public service or a distributed control plane.
- Durable admission and retries do not make remote effects exactly once. An unknown delivery outcome can mean the recipient already accepted it; use downstream deduplication where applicable and check before replaying. Cancellation cannot undo effects already sent.
- Load only reviewed transform bundles. Digest pinning verifies identity, not safety; the current WASM profile is not a sandbox for untrusted code.

For verification commands and fixtures, see the [verification notes](docs/combined-verification.md), [native transport runtime](docs/p10-runtime.md), [declarative lifecycle](docs/declarative-lifecycle.md), and [operator guide](docs/p12-operator-tools.md). RabbitMQ broker tests require a disposable broker and are outside the offline workspace test run.
