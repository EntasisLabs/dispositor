# P03 — HTTP receiver policy and durable admission

`run-keryx` still runs one compiled receiver on the P01 loopback JSON endpoint and uses the existing SDK, Stasis ledger, and reviewed Grapheme/WASM transform. Worker concurrency, forward retries and delivery remain unchanged. `run` and `run-native-fixture` keep their M1 intake. The local inspection endpoint is unauthenticated; this host is not a public edge or an untrusted-code sandbox.

## Pinned evidence and intentional differences

Read-only `git show` / `git grep` on `linux-mini`, at KeryxFlux `8a4caf5cceb332bee4a2a960cc7b37510657372d`:

| Classification | Evidence |
| --- | --- |
| **Confirmed from source** | `src/KeryxFlux.Host/Program.cs` registers `IReceiver`/`HttpReceiver` and calls `MapKeryxFluxEndpoints`. `src/KeryxFlux.Infrastructure/Receivers/HttpReceiver.cs` is a DI/lifecycle wrapper. The actual `MapPost` in `src/KeryxFlux.Host/Extensions/WebApplicationExtensions.cs` matches the configured path or `/receive/{name}`, reads the body and headers, awaits `mediator.Send`, and returns 202 on handler success or 500 on handler failure. `src/KeryxFlux.Application/Handlers/ProcessMessageCommandHandler.cs` awaits the CLR transform and configured senders before returning a result. The same response number does not imply the same acknowledgment. |
| **Declared but unwired in that HTTP path** | `src/KeryxFlux.Domain/Models/Dockets/ReceiverConfiguration.cs` declares auth (`api_key`, `oauth2`, `basic`, `none`), rate limits and processing (`async` default, `sync`, 30 seconds, 10 concurrent). Neither the wrapper, catch-all, nor handler applies those receiver settings. `dockets/examples/http-receiver.yaml` shows API key, rate and processing settings, plus unsupported sample fields. Both `examples/dockets/sample-receiver.yaml` and `src/KeryxFlux.Host/dockets/sample-receiver.yaml` are plugin/forwarding setup examples, not policy tests. |
| **Dispositor-native replacement** | Durable async admission with fixed P01 binding and keyed JSON envelope. Explicit `sync` is rejected: neither wire-compatible post-processing 202 nor advertised async-but-unwired behavior is claimed. Ingress deadline and quotas below are native policy. Request headers are not passed into transform or forwarding metadata. |

The pinned `tests/KeryxFlux.Domain.Tests` tree has template/date and path pagination tests, not an HTTP receiver policy suite. This is source-derived comparison, not a differential run: the pinned host requires its .NET/plugin/Hangfire setup, and its unwired fields do not furnish a runtime policy oracle. No upstream host or real service was started.

## Supported declaration

```yaml
receiver:
  type: http
  endpoint: /webhooks/fixture/sample
  authentication:
    type: api_key                 # omit auth, or type: none, for public loopback
    header: X-API-Key             # default; a custom X- header is allowed
    secret_env: WEBHOOK_KEY       # identifier, NOT a value or a raw env lookup
  rate_limiting:
    enabled: true
    requests_per_minute: 60       # 1..60000 when enabled
    burst_size: 4                 # 1..1000 when enabled
  processing:
    mode: async                   # default; sync and other modes are rejected
    timeout_seconds: 30           # 1..300; default 30
    max_concurrent: 10            # 1..64; default 10
```

Use this block in a [P01 package](p01-receiver.md), with the same binding, bundle verification and loopback forwarding constraints. `secret_env` is a 1–64 character reference starting with an uppercase ASCII letter, followed by uppercase letters, digits or `_`. Populate `DISPOSITOR_INGRESS_<UPPERCASE HEX OF EXACT TENANT BYTES>_<REFERENCE>` in the local host process environment using the operator's credential injection, e.g. `DISPOSITOR_INGRESS_66697874757265_WEBHOOK_KEY` for `fixture`. There is no fallback to bare `WEBHOOK_KEY` or another tenant. Keys are 16–256 printable non-space ASCII bytes excluding commas; use a high-entropy value. Header names are 3–64 bytes, case-insensitive, and restricted to `X-` plus ASCII letters/digits/hyphens. Duplicate key headers do not authenticate. Rotate by restarting with updated process environment; the package watcher isn't a secret manager. Resolved values are never persisted or included in capabilities, inspection, errors, worker payloads or forwarded metadata. Do not place values in the YAML, client JSON, idempotency headers, or operator command arguments.

Unknown/unsupported policy fields and modes fail closed. In particular, inline `token`, OAuth client fields, retry/dead-letter settings under `processing`, and nonzero rate settings with `enabled: false` are rejected. Cold startup without a valid candidate or retained revision fails. A rejected reload leaves the current route and policy live. A restart that falls back to a retained revision re-verifies reviewed WASM and requires that revision's local credential. Canonical M1 and P01 plans without policy retain their original encoding and hash; new policy participates in the revision. Workers continue to resolve immutable retained plans without looking up ingress credentials. Embedded `submit` refuses policy-bearing revisions; a trusted embedded transport using `submit_authorized_receiver` is responsible for enforcing auth and quotas before invoking it. The SDK rechecks the exact authorized revision under its intake lock.

## Admission contract

- The URL selects an active route; auth and quota scope come from its trusted binding, never a caller's tenant header. Auth precedes quota and JSON buffering. The per-tenant token bucket is monotonic and process-local, independent of credential references or caller-provided selectors. Requests that pass the intake gates consume a token, including retries and requests later found invalid. Attached quota state survives reloads in that process (limit changes clamp credit); it resets on restart. Idle full buckets can be evicted from the bounded tenant map.
- `max_concurrent` limits **in-flight requests through admission**, not worker or forwarding execution. There is also a 64-request host-wide ceiling and a 1 MiB JSON body limit. There is no waiting queue for slots. Slots are released on response, timeout, parse failure or cancellation. SDK/Stasis admission applies the existing ledger high-water mark (default 10,000; local `DISPOSITOR_RECEIVER_MAX_PENDING` accepts 1–10,000). This cap is global, not a per-tenant rate bucket; a duplicate can still be acknowledged at the ledger cap if it passed the HTTP gates. Do not run multiple hosts against one ledger.
- `202 {"job_id":…}` means a Stasis job is durable (or already existed for the same tenant/integration/idempotency key), not that the transform or delivery succeeded. `401` with `WWW-Authenticate: ApiKey` means missing/invalid auth. `404` means no active route. `429` with `Retry-After` means the tenant rate limit was reached; `503` with `Retry-After` means intake/ledger capacity was reached. `409` means an authorized request raced a revision change and must re-enter authorization. Invalid input yields an appropriate 4xx with a generic body.
- `408` means the admission deadline elapsed **before a write**: it covers body intake, lock waiting and preflight, and is checked immediately before the Stasis write. It is not a worker/forwarding timeout. Once the write starts, no application deadline cancels it or claims it didn't happen. A lost connection/ack or uncertain ledger result is not proof of failure; retry with the same `Idempotency-Key` (first write wins). Delivery remains at least once.

## Rerun with disposable loopback fixtures

```sh
cargo fmt --all -- --check
cargo test --locked --offline -p dispositord --test p01_receiver -- --nocapture
cargo test --locked --offline --workspace --all-features -- --test-threads=2
cargo clippy --locked --offline --workspace --all-targets --all-features -- -D warnings
git diff --check
```

`p03_live_http_policy_and_stasis_admission` exercises real host processes, a separate reader of the Stasis ledger, reviewed WASM and a blocked loopback destination. It tests unauthorized, throttled and overloaded requests with no enqueue; slow-body timeout, intake release, durable and duplicate acknowledgment before delivery, tenant A/B auth and buckets across single-route replacement, rejection/retention, and credential redaction. The P01 test still proves retained A/B execution after restart. SDK-level coverage exercises the admission lock deadline and stale revision without relying on a timing race. This does not establish multi-host quotas, exact-once delivery, or guest isolation.

See [scoped outbound HTTPS](remote-https.md) for the separately opted-in compiled HTTP profile and its exact support boundary; this document describes the original loopback policy.

For the separately opted-in, isolated HTTPS termination profile, see [signed webhooks](signed-webhooks.md).
