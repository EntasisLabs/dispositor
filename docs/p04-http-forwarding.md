# P04 — compiled HTTP forwarding

P04 adds fixture-only egress policy to `run-keryx` and the compiled receiver SDK. It uses the existing reviewed [Grapheme/WASM binding](p01-receiver.md), [receiver admission](p03-http-receiver.md), HTTP adapter, and Stasis/SQLite ledger. It does not add polling, a scheduler, or a transport. Leave the host, its inspection endpoint and its sinks on trusted loopback; **use synthetic credentials only**.

## What the pinned upstream does

Source inventory at KeryxFlux `8a4caf5cceb332bee4a2a960cc7b37510657372d` on `linux-mini`, read using `git show <pin>:<path>` and `git grep -n <pattern> <pin> -- ...` (no upstream changes):

| Evidence | Confirmed or declared | Dispositor P04 |
|---|---|---|
| `src/KeryxFlux.Infrastructure/Senders/HttpSender.cs` | Constructs POST with transformed bytes, media type and `X-Correlation-Id`; links cancellation and applies `OutboundMessage.Timeout` when supplied. Fixed Polly configuration specifies three retries with 2-second exponential backoff for `HttpRequestException` or any non-2xx. The **same** request is reused by the retry callback; this is not evidence that another HTTP send or retry success is observable. | Sends JSON with internal correlation and a stable idempotency key; selected method, timeout and status rules below. One request per Stasis attempt, not Polly. |
| `src/KeryxFlux.Domain/Models/Dockets/ForwardingConfiguration.cs`; `src/KeryxFlux.Application/Handlers/ProcessMessageCommandHandler.cs` and `ProcessMultiStepCommandHandler.cs`; `src/KeryxFlux.Application/Jobs/TenantEndpointPollJob.cs` | Receiver and polling handlers build the only three `OutboundMessage` constructions. All pass payload, content type, correlation and destination timeout. Receiver and paginated poll forwarding resolve URL/name with configuration; the other poll workflow uses destination name. Method, headers and destination retry policy are declared, not propagated. The poll job dispatches the multi-step command; no separate per-destination delivery ledger was established in these paths. | Literal destination from the retained compiled plan, no caller/guest-derived URL. Method/static-header binding and bounded retry/dead-letter persistence are native features, not upstream behavior claims. |
| `ProcessMultiStepCommandHandler.FetchPageAsync` / `ExecuteStepRequest`; `ReceiverConfiguration.cs` | Poll **fetch** handles environment-backed `bearer`, `token` and named API-key headers in its page-fetch path; legacy steps use plugin request headers. OAuth2 fields (`TokenUrl`, `ClientSecretEnv`) appear in the model and scheduler server examples, not in a checked-in token exchange or refresh call site. No destination auth in the sender model or glue. | API-key and externally refreshed bearer grants are native; no OAuth endpoint, credentials exchange, redirect, or second challenge send. |
| `dockets/examples/http-receiver.yaml`, `dockets/examples/poller.yaml`, `dockets/examples/date-variables/01-lookback-window.yaml` and `tests/KeryxFlux.Domain.Tests` | Examples declare HTTP destination configuration (including retry and auth-like headers) or scheduler OAuth2; the test tree has variable/pagination integration and date/path utility tests, not a test proving sender retry success, auth refresh, or delivery deduplication. | Native local fixture verifies the behavior below. The .NET tests were not run. |

SSH receipts: upstream file/test inventory `ssh-exec-b8f52496883605490b896f3a59ebd6051683d780c0358a78dc6a9d7c178f9f3f`; handler and polling/auth evidence `ssh-exec-220269edae97be7d5e8414b2a56e959c32fda7e9f86b60d979617cd027e31687`; sender/model/examples `ssh-exec-4a87db09a5f06e991cb0c30b6405025b2b1d42cbefec88061384592ca5d3540d`; all envelope constructions and no OAuth field use `ssh-exec-bd96accd12bac1588d4e3ffcd1d208ff37be12ccb1a3becc8d2ba4c503115a6e`.

## Executable declaration subset

Place the following under `forwarding:` in the docket YAML carried by the P01 package. The URLs are examples, not production endpoints.

```yaml
  destinations:
    - name: first
      type: http
      url: http://127.0.0.1:8091/a
      method: PUT
      headers: {X-Fixture-Label: public-demo}
    - name: second
      type: http
      url: http://127.0.0.1:8092/b
      method: PATCH
      timeout_seconds: 2
      retry_policy:
        max_attempts: 3
        backoff_strategy: exponential
        initial_delay_seconds: 1
        max_delay_seconds: 5
      authentication: {type: bearer, credential_ref: demo-rotation}
```

- 1–16 named HTTP destinations. Only the existing canonical literal IPv4 loopback (`127.0.0.0/8`) or `[::1]` URL subset; no hostnames, HTTPS, userinfo, templates, query or fragment. Ambient proxy settings, redirects, and transport-library retries are disabled on the direct client. Framing, `Idempotency-Key`, `X-Correlation-Id`, and auth headers are adapter-owned.
- `POST` (default), `PUT`, `PATCH` carry the existing JSON output. Only `Accept`, `Accept-Language`, `X-Fixture-Label`, `X-Source-System` and `X-Backfill-Job` can be set as public static headers. Names are case-insensitive; values are nonempty visible ASCII, at most 256 bytes, without templates or edge whitespace. No caller or transform headers are forwarded. **Do not put secrets in the URL, refs, payload or public static headers.** Those are data, not credential channels.
- To override the legacy timeout, set `timeout_seconds` in `1..=25`, below the current 30-second Stasis lease. The timer is per HTTP attempt, not across backoff. Omission or the upstream declaration default `30` preserves the P01 adapter timeout of 10 seconds and the old canonical bytes. This default is deliberately not upstream timeout parity.
- A declared `retry_policy` uses capped exponential delays persisted by Stasis: total attempts `1..=8` (default 3), initial delay `1..=60` seconds (default 1), max delay initial-to-60 seconds (default 60). After the n-th handler-reported failure, wait `min(max_delay, initial_delay × 2^(n-1))`. Dispositor supplies this delay explicitly because Stasis 0.18.0 applies full jitter to implicit backoff; lease recovery remains owned by Stasis. Undeclared policies preserve the existing three-attempt, 200 ms retry behavior. `linear`, `constant`, the example-only `backoff` alias, `Retry-After` policy, external DLQs, and non-HTTP transport fields are not implemented. Exhaustion or permanent rejection uses the existing Stasis dead-letter state, not an external sink.
- Unsupported active known fields fail by declaration path; malformed/unknown YAML fails with a redacted parse location. Invalid candidates leave the last verified active revision in place. Plan bytes are immutable: a policy change changes the execution revision while queued jobs keep the original one. Old M1 and P01–P03 plan encodings remain readable and unchanged where the policy is absent.

### Credential grants and bearer refresh

Omit `authentication` for unauthenticated delivery. `api_key` sets only `X-API-Key`; `bearer` sets only `Authorization: Bearer …`. The docket contains the reference identifier, never the credential file path, value, direct env selector or issuer. Before activation and again before each authenticated attempt, the host looks up a dedicated operator environment variable. Its name is `DISPOSITOR_EGRESS_FILE_` followed by the uppercase SHA-256 of compact UTF-8 JSON for the tuple `[tenant, integration, destination_name, exact_declared_url, scheme, credential_ref]`:

```sh
# Prints a variable name, not a credential. Example inputs match the docket above.
python3 - <<'PY'
import hashlib, json
scope = ['fixture','sample','second','http://127.0.0.1:8092/b','bearer','demo-rotation']
print('DISPOSITOR_EGRESS_FILE_' + hashlib.sha256(json.dumps(scope,separators=(',',':'),ensure_ascii=False).encode()).hexdigest().upper())
PY
```

Set that variable in the host process environment to the absolute path of a private regular file in a trusted operator directory (`0600` on Unix). File contents are one value up to 4096 bytes, with an optional final LF. API keys use non-whitespace visible ASCII; bearer values use bearer token grammar. A change to the tenant, integration, destination, URL, scheme or reference needs a separately supplied grant. A rotated value needs no plan update: the trusted operator or external token publisher atomically replaces the same file. Each Stasis attempt opens it fresh. A bearer 401 is a received retryable rejection: the **next tracked attempt** can use the new value with the same delivery key; there is no in-attempt resend or issuer network call. If rotation is not ready within the retry budget, delivery dead-letters. Missing or invalid credentials during an attempt are a redacted pre-send failure with no HTTP call; resuming retained work cannot bypass that check.

Basic, legacy `token`, arbitrary auth headers, inline secrets, OAuth2/client credentials and token/refresh URLs are deliberately unsupported: no upstream destination wiring was found, and accepting an issuer would add a network target and credential-handling workflow beyond the fixture boundary. Credential values never enter canonical runtime plans, Stasis payloads, inspection or ordinary telemetry. HTTP response bodies and underlying HTTP/I/O errors are not printed or persisted by delivery.

## Outcome and replay contract

A received 2xx confirms delivery when committed in Stasis. A received 5xx, 408, 429 or authenticated bearer 401 is a retryable rejection. Other non-2xx statuses, including redirects, are permanent rejections. An invalid local request cannot have been sent; a connection-establishment failure is pre-send and retryable. A timeout/no response after the request may have been sent is **ambiguous**, not a rejection: remote acceptance is possible. These labels describe HTTP observations, not proof about the remote's side effects. Stasis holds attempts and publishes each destination as a separate child job; a sibling's retries do not re-enqueue a durably successful destination. The logical delivery's key (also its job ID) is stable across retries, ambiguous acknowledgment and restart. This is **at-least-once attempt semantics**, bounded by exhaustion, not guaranteed delivery and not exactly-once effects; a remote that needs one effect must atomically deduplicate that key, including if success happened before local commit.

## Rerun

```sh
export CARGO_INCREMENTAL=0 CARGO_PROFILE_TEST_DEBUG=0 CARGO_PROFILE_DEV_DEBUG=0
cargo fmt --all -- --check
cargo test --locked -p dispositor-core p04_
cargo test --locked -p dispositord --test p01_receiver p04_ -- --nocapture
cargo test --locked --workspace --all-features
cargo clippy --locked --workspace --all-targets --all-features -- -D warnings
git diff --check
```

The real daemon/SQLite fixture captures 14 loopback calls across five records and two sinks: success at A, bearer 401 followed by rotation and process restart at B, lost acknowledgment and same-key retry, 503 exhaustion, terminal 403 and an unfollowed redirect. It asserts call counts, correlation/framing, keys, backoff, old revision retention, scoped credential denial, invalid reload, proxy bypass, and redaction (including the DB/WAL). Focused core tests also exercise canonical retention and path-specific rejection. See the owner handoff for actual platform results.

See [scoped outbound HTTPS](remote-https.md) for the separately opted-in compiled HTTP profile and its exact support boundary; this document describes the original loopback policy.
