# P10 — native gRPC admission and delivery attempt

This is **Dispositor-native, not .NET parity**. The pinned upstream inventory is for [KeryxFlux `8a4caf5cceb332bee4a2a960cc7b37510657372d`](https://github.com/KeryxLabs/KeryxFlux/tree/8a4caf5cceb332bee4a2a960cc7b37510657372d) (tree `12da8fb3d852bdc27cebb5b6c2ba65afe5d7fd75`). Its concrete transport infrastructure in the inventory is HTTP-only: [P03](p03-http-receiver.md#pinned-evidence-and-intentional-differences) records `src/KeryxFlux.Infrastructure/Receivers/HttpReceiver.cs` and `MapKeryxFluxEndpoints` in the host, and [P04](p04-http-forwarding.md#what-the-pinned-upstream-does) records `src/KeryxFlux.Infrastructure/Senders/HttpSender.cs` and its call sites. The pinned inventory identifies no concrete gRPC listener, sender, or protobuf service to reproduce. These are source-inventory observations, not a fresh .NET build or a runtime comparison.

## Wire and trust boundary

The single RPC is `dispositor.admission.v1.Receiver/Submit` in [`admission.proto`](../crates/dispositor-grpc/proto/admission.proto). It is unary protobuf over direct HTTP/2 on a **trusted literal loopback** TCP socket. No TLS, credentials, reflection, proxy, streaming, compression, remote addressing, or public ingress. Loopback alone is not authentication; only use it where every process that can reach the listener is trusted. The host supplies the exact already-activated native webhook `IntegrationPlan` and SDK. HTTP receiver policy is rejected, not ignored. Neither Protobuf fields nor metadata select a tenant, route, revision, or transform.

- `event_key` and `record_id`: 1–256 bytes of printable non-space ASCII. `json_payload`: at most 262,144 bytes and exactly one UTF-8 JSON value; SDK limits still apply to normalized JSON. The host must keep the bytes/meaning and record ID stable for a given key. Deduplication is first-admission-wins, not a payload comparison.
- One uncompressed frame per request; 262,666 bytes of protobuf, 262,671 including framing. Reply cap: 512 bytes of protobuf, 517 including framing. 8 KiB HTTP/2 header-list cap in both directions. The receiver allows 16 active accepted sockets, advertises 8 HTTP/2 streams per socket, initiates graceful connection retirement at 60 seconds, and sheds excess work above 8 total in-flight calls per listener before reading the body. A detached ledger operation retains its slot until it returns. One `AttemptClient` (including clones) permits 8 concurrent outbound attempts.
- The receiver uses the shorter of 5 seconds and a valid `grpc-timeout`, starting at request dispatch and including body read. The SDK rechecks the active revision under its intake lock and applies the same deadline before writing. Timeout or client disconnect does not undo a started write. A timed-out call may still commit; replay using the same key. Closing a listener stops intake; it is not a ledger drain barrier. On egress a supplied absolute deadline (capped at 5 seconds) covers dialing, dispatch and the complete reply.
- gRPC `OK` with a matching `event_key` and `admission_id` means the receiver knows the SQLite/Stasis admission exists. It does not mean processing or forwarding completed. The SDK scopes deduplication to tenant/integration/event key, including across revisions of that route. A stale listener is fenced even on replay; after host replacement, a previously admitted key returns its original ID. If multiple native ingress paths feed that same route, coordinate their key namespaces.

## One outbound attempt

`AttemptClient::send` opens a fresh connection and issues at most one RPC. It does not follow redirects, use a proxy, retry internally, or persist anything. It expects a trusted native v1 peer and requires exactly one bounded reply with explicit `grpc-status: 0` trailers, a matching key, and a well-formed admission ID before returning `Confirmed`.

| Outcome | Evidence |
|---|---|
| `Confirmed` | Complete valid native receipt with gRPC `OK`. |
| `RetryableRejection` | Local saturation, expired budget before dispatch, or dial failure; or explicit native `resource_exhausted` (capacity) / `failed_precondition` (stale listener) marked `dispositor-rejection: retryable`. |
| `PermanentRejection` | Invalid local IDs or oversized local JSON; or explicit native `invalid_argument` / `resource_exhausted` (size) marked `dispositor-rejection: permanent`. |
| `Unknown` | Ledger uncertainty (`unavailable`), post-dispatch deadline/disconnect, missing or malformed receipt, or any unrecognized status/marker combination. |

Statuses use fixed messages and do not echo parser errors, request values, or SQLite diagnostics. The disposition metadata attests only to non-admission of that attempt; it does not erase a prior uncertain attempt. The host should persist the outbound event key, record ID and payload before attempting delivery, use the same identity after `Unknown`, and keep Stasis as the sole owner of retry, exhaustion, and dead-letter decisions.

## Reproduce and integrate

`build.rs` generates Rust bindings and a descriptor into `OUT_DIR` using exact build dependency versions and a vendored `protoc` binary selected for the host. The descriptor test pins the method, field numbers/types, and unary shape. No checked-in generated source or installed `protoc` is needed.

```sh
export CARGO_TARGET_DIR=/tmp/dispositor-p10-cargo-target
cargo fmt -p dispositor-grpc -- --check
cargo test --locked --offline -j 2 -p dispositor-grpc
cargo clippy --locked --offline -j 2 -p dispositor-grpc --all-targets -- -D warnings
cargo run --locked --offline -j 2 -p dispositor-grpc --example grpc-loopback
```

The tests use synthetic records, temporary SQLite files and ephemeral loopback listeners. They check body and protobuf caps with no job insert, malformed/non-unary rejection, shared concurrency and stalled-body deadlines, an injected SQLite write error and a dropped receipt followed by same-key replay after reopening SQLite, revision fencing, and actual single-RPC outbound outcomes. The [loopback example](../examples/transports/grpc/roundtrip.rs) admits one record without starting a worker.

The daemon/compiler must still authorize a listener and its exact plan, replace it when the plan changes, and give outbound execution a retained literal destination and a persisted identity to pass to `send`. Mapping transport outcomes to durable execution state, configuration/schema, cross-transport policy and production edge security are not implemented here.
