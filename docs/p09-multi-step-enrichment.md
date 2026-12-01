# P09 — multi-step retrieval and enrichment

P09 implements a **Dispositor-native replacement** for the pinned reference's in-process item loop. It does not implement arbitrary guest-selected HTTP, an upstream plugin ABI, or a generic workflow interpreter.

## Executable contract

Use the [P09 example](../examples/keryx/p09-enrichment.yaml) with a reviewed version-1 binding via `run-keryx-poller` (see [P05](p05-scheduled-http-polling.md)) or SDK `activate_keryx_poller`. The binding pins a Grapheme bundle and a trusted WASM capability grant; `plugin_location` remains inert. Keep the exact old bundles and module grants available while their work drains. Dockets without `scheduler.enrichment` omit the new retained field and keep their old execution path and revision encoding.

- Opt in with `scheduler.enrichment.url`, optional `timeout_seconds` (default 10, range 1–25), and optional `authentication`. Only a single compiled non-paginated poller is supported (up to 100 records on one source page); matrix, date-window/backfill and pagination combinations are rejected. Use the normal source shape `{"records":[{"id":"…","payload":{…}}]}`. A source cursor is not supported for this plan.
- The same pinned entrypoint receives `{"stage":"decide","record":{…}}` in its normal invocation envelope. It must return exactly `{"action":"forward","output":{…}}` for direct delivery or `{"action":"fetch","id":"…","mapped":{…}}` for enrichment. Unknown decision fields fail closed. The lookup ID is 1–256 UTF-8 bytes with no control characters; it is encoded as the value of the single query pair `id`.
- The host owns one logical child **GET** per item. The reviewed base must be canonical literal loopback HTTP, at most 2,048 bytes, without templates, userinfo, query or fragment. The final URL is limited to 4,096 bytes. The client disables proxying, redirect following and automatic HTTP retries. There is no guest-controlled target, method, header, body, credential or continuation.
- The child must return a successful HTTP status and JSON `{"data":{…}}` with no other top-level fields. The same entrypoint then receives `{"stage":"map","mapped":{…},"child":{…}}` and returns the final JSON object, not another decision. Objects have a 16-level depth budget (root included); the child wire body and serialized stage input/output are capped at the lesser of 64 KiB and the SDK body limit. Limits are host validation, not CPU/memory isolation or hard transform-output enforcement; see the [trusted-only WASM limits](combined-verification.md).
- Optional authentication is `{scheme: bearer|api_key, credential_ref: …}`. The trusted operator grants a local file via `DISPOSITOR_ENRICHMENT_FILE_<uppercase SHA-256>` of the compact UTF-8 JSON array `[tenant,integration,declared_child_url,scheme,credential_ref]`. This is separate from source and destination grants. The file is an absolute local path to a regular private file (Unix: no group/other mode bits); the host uses `Authorization: Bearer …` or `X-Api-Key`, rereading before each send. Missing/malformed credentials reject activation or fail closed before sending in-flight work. The secret is not passed to WASM, stored in Stasis, or shown in inspection/errors. Checkpoint inputs and results **are** persisted; protect the database accordingly.

## Recovery and effects

The source commits its staged decisions; the decision then commits either destination work or its typed fetch. A successful fetch commits the validated response in a mapping checkpoint; the map commits its destination jobs. Each handoff calls Stasis `JobStore::stage_child` with the current execution grant; Stasis `commit_execution` makes staged children visible on parent success. Stasis is pinned to `c40adec2007c5dacf4fc46151d63f7e514195349`; see `src/infrastructure/sqlite/safety_stores.rs` and the existing native [handoff test](../crates/dispositor/tests/handoff.rs). Before a GET the consumer renews its execution grant. No separate queue or checkpoint table is used.

The record decision uses the existing record identity. Fetch/map identities include phase, retained plan revision, poll run and record ID; neither attempt count nor lease epoch affects them. Independent destination jobs use the existing tenant/integration/revision/run/record/destination identity and send it as `Idempotency-Key`. Later activation does not rebind jobs already admitted. A committed step is not rerun when a later step fails. A child request or body read error, HTTP 408/429/5xx, or pre-send unavailable credential is retryable, up to three fetch attempts; other rejections and invalid shapes/limits are fatal. Existing delivery retry policies are unchanged. A GET whose successful observation was not committed may repeat; an ambiguous delivery can be retried with the same key, and remote deduplication is still required for exactly-once effects.

## Pinned KeryxFlux comparison

Source-only, no .NET wire/differential run. Read-only inspection on linux-mini under `$HOME/entasis-labs/flux/KeryxFlux`, commit `8a4caf5cceb332bee4a2a960cc7b37510657372d`, tree `12da8fb3d852bdc27cebb5b6c2ba65afe5d7fd75`.

| Classification | Pinned evidence and Dispositor comparison |
|---|---|
| Reference-confirmed in-process item loop | `src/KeryxFlux.Contracts/IMultiStepKeryxFluxPlugin.cs:13–45` declares `IPollerPlugin` and step transform/continuation. `src/KeryxFlux.Application/Handlers/ProcessMultiStepCommandHandler.cs:407–480` parses the message payload into items and processes them in parallel; `512–601` follows `InitialStep` and `ContinuationStep` in memory, calls `TransformItemStep` after each request, and forwards on completion. `604–639` accepts a plugin method, absolute/relative URL, body and headers, and requires successful HTTP status. P09 preserves the broad fetch/transform/forward behavior but deliberately replaces that dynamic loop with zero or one typed host GET. |
| Scheduled non-paginated loop not established | `src/KeryxFlux.Application/Jobs/TenantEndpointPollJob.cs:75–95` sends an empty payload and `CurrentStepName = tenantEndpointId`. For a nonempty ID and no pagination, handler `83–101` does not select the initial branch, and `642–651` rejects the call for missing item context. With pagination the earlier branch wins and calls `IReceiverPlugin.Transform` and forwards each page (`219–251`), not the item loop. Neither proves restartable scheduled enrichment. |
| Example/test limits | `dockets/examples/poller.yaml:4–45` declares a FHIR poller with an external DLL, server/auth and endpoint template; it does not demonstrate item continuation, and it was not executed. The contract's Patient/Appointment/Medication chain is illustrative. The pinned inventory includes `tests/KeryxFlux.Domain.Tests/Integration/PathBasedPaginationIntegrationTests.cs`; no initial/step end-to-end fixture was found in the inspected `tests`/`dockets` references. |
| Dispositor-native | Reviewed literal loopback policy, typed bounded JSON, pinned WASM through activation replacement, durable fenced work and independent idempotent delivery identities. Not claims of .NET compatibility, upstream behavior under crash, or parity for arbitrary multi-step graphs. |

Read receipts (IDs shown with non-ambiguous prefixes): `ssh-exec-a70ee6a4d9cf` (pin/tree), `ssh-exec-4da9ff9081a3` (scheduled dispatch/contract), `ssh-exec-7819ba4f7139` (loop and pagination), `ssh-exec-f6f99bc35c6d` (call sites/coverage), `ssh-exec-be2d9e192f8a` (example/test inventory).

## Verification and reproduction

Recovered in place from parent `d9bfb37a154703a3978382a4a9f66e8319fd46b7` (tree `582cd3e1ef4e2b23f8ecf11af401bdccd6cd451d`) on macOS 27.0.1 (26A434), arm64, `rustc 1.100.0 (0ef1bc386 2026-11-09)` and `cargo 1.100.0 (3acc79c0c 2026-11-05)`. No Linux runtime validation claimed. The standalone [guest builder](../crates/dispositor-grapheme/fixtures/p09/build.sh) uses the already installed `wasm32-wasip1` target offline; tests use the checked-in guest bytes. SHA-256: A `bfebd9197e4bbaf7464620656dadd0e328d78b9d55aef1870263f3792d456282`; B `b8a0a0cc701b1a0beec5b4fb27f88c8cbffe1072389d4103fdb3ec98cfa642a7`.

```sh
cargo run --locked --offline -q -p dispositord -- docket schema > target/p09-schema.json
cmp target/p09-schema.json docs/schema/keryx-docket.schema.json
cargo fmt --all -- --check
git diff --check
cargo clippy --locked --offline --workspace --all-targets --all-features -- -D warnings
cargo test --locked --offline --workspace --all-features -- --test-threads=1
# Focused fixture:
cargo test --locked --offline -p dispositor --all-features p09 -- --test-threads=1
```

The [P09 fixture](../crates/dispositor/src/tests/p09.rs) materializes a real Stasis occurrence. One record forwards directly; the other commits its decision and receives a child 503. One direct delivery succeeds and its independent sibling receives a 503. Reopening the same SQLite ledger and activating B (different URL paths and WASM bytes) shows that A's pending fetch and delivery finish under A; the committed source, decisions and successful delivery keep their completed attempt counts and epochs. The delivery retry repeats the same key and payload. New work uses B. The positive wire trace has two source GETs, three child GETs (one rejection), and seven delivery attempts with six distinct successful keys. Negative controls reject an untrusted artifact, invalid declaration or missing credential without activating; guest-supplied URL, empty ID, extra response fields, redirects, oversized bodies and excessive nesting fail without delivery. The fixture is a controlled retry and reopen, not a new hard-kill or lost-ack experiment.

Serial all-feature workspace: **77 passed, 0 failed, 0 ignored**. Strict Clippy passed; Cargo still reports the existing future-incompatibility advisory for `proc-macro-error2` 2.0.1.
