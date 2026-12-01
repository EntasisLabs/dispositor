# P01 — executable HTTP receiver binding

This is a small native replacement for the receiver → transform → forward path, not a CLR compatibility layer. The [Keryx declaration compiler](keryx-docket.md) remains read-only. `run` and `run-native-fixture` still require the M1 dialect. The new `run-keryx` mode explicitly binds a compiled receiver to that **same** execution path.

## Supported declarations

- `type: receiver`, an M1 identifier as `name`, a valid declarations-only SemVer, and a nonblank, **inert** `plugin_location`. The CLR locator affects the declaration revision, not execution, resolution, or the M1 plan revision. The docket's SemVer is metadata, not the script version.
- `receiver.type: http`; endpoint must be exactly `/webhooks/{binding.tenant}/{name}`. The tenant and name use the M1 identifier grammar (1–128 ASCII letters, digits, `_-.:`; whole `.` and `..` route segments are rejected). No default alias or endpoint interpolation.
- Exactly one destination with a valid M1 identifier, `type: http`, and absent `method` or `method: POST`. The URL must use a canonical literal loopback IP (`127.0.0.0/8` or `[::1]`), optional nonzero port and a literal path. No URL credentials, query, fragment, or templates. `timeout_seconds` must have the declaration default (30); it is **not bound**. HTTP delivery uses a 10-second timeout and does not follow redirects. The SDK and host always send to literal IPv4 and IPv6 loopback destinations directly, ignoring ambient proxies without requiring `NO_PROXY`. This also applies to jobs loaded from retained revisions after restart. Non-loopback M1 delivery and M1 polling keep their existing proxy behavior. Delivery retry semantics are M1/Stasis, not KeryxFlux/Polly.
- See [P03](p03-http-receiver.md) for the supported receiver authentication, rate limiting and processing fields. Other optional declaration fields must be absent or null: forwarding headers, retry policy, telemetry, queue, scheduler, polling, pagination, date variables, static config and matrix settings remain unsupported. Unsupported known fields fail with their declaration path, not a fallback route or a downgraded plan. The host remains a **loopback-only** fixture, including its unauthenticated inspection endpoint; do not expose it to untrusted clients.

Supply the declaration and binding as a single JSON package (the value of `docket_yaml` is the UTF-8 YAML text, not a path):

```json
{
  "docket_yaml": "<contents of examples/keryx/p01-receiver.yaml>",
  "binding": {
    "version": 1,
    "tenant": "fixture",
    "entrypoint": "Normalize",
    "bundle_digest": "<sha256 manifest digest returned as artifact_digest by bundle-publish>"
  }
}
```

The version-1 binding names a Grapheme query and the digest of an immutable bundle manifest that pins the compiled script, Grapheme revision and explicit WASM dependencies. Separately, `DISPOSITOR_MODULE_POLICY` maps **reviewed WASM digests** to operation grants (e.g. `core.echo`). `DISPOSITOR_BUNDLE_DIR` points to the previously published store. Admission checks the manifest and artifact contract and digests, the exact entrypoint, an explicit portable call, and grants for every declared module operation, without running guest code. The [portable bundle v1 profile](p02-portable-bundle.md) checks core WASM and the WASI command imports/exports at this seam; successful linking and execution are still runtime properties, not inferred from a digest. Review and exercise exact modules before granting them. This is not a sandbox for untrusted code; the pinned WASI backend does not enforce hard per-call CPU, memory, or output limits.

```sh
cargo run --locked -p dispositord -- docket compile examples/keryx/p01-receiver.yaml
cargo run --locked -p dispositord -- receiver-capabilities receiver.json
cargo run --locked -p dispositord -- run-keryx receiver.json receiver.db 127.0.0.1:8080 4
curl -i http://127.0.0.1:8080/webhooks/fixture/sample \
  -H 'Content-Type: application/json' -H 'Idempotency-Key: demo-1' \
  -d '{"id":"sample-record","payload":{"name":" demo "}}'
```

See [M1 bundle publication](execution.md) for `bundle-publish` and the policy file. `receiver-capabilities` checks one proposed candidate without opening Stasis, executing code, or emitting URLs, environment values, store paths, payloads, or the DLL declaration. It emits declaration/plan revisions, ingress/ack/delivery kinds, entrypoint, bundle digest, and module digests and grants. `/inspect` still reports active revisions and redacted Stasis job state separately.

Embedders call `contracts::keryx::compile_yaml`, then `ReceiverCandidate::lower(&compiled, Some(&binding))` and `Sdk::activate_keryx_receiver`. The dedicated host uses the same gate with single-docket replacement. Neither path invents a new queue, plugin lifecycle, or acknowledgment protocol. `202` acknowledges only durable Stasis admission; delivery remains at least once. Keep the same dedicated database, bundle blobs and grants for both A and B until all retained work has drained or no longer needs replay. Atomically replace the package at its configured path. The existing one-file watcher checks changed bytes; it does not watch policy or store changes. A missing/rejected candidate does not deactivate the P01 route. On restart the host can resume the one retained, reverified receiver plan when the candidate is invalid. Do not mix `run` and `run-keryx` databases or manage one ledger from multiple hosts. No general reload, removal, rollback, scheduler or trust-policy lifecycle is introduced.

## Reproducible loopback demo

```sh
cargo test --locked --offline -p dispositord --test p01_receiver -- --nocapture
```

The test starts IPv4 and IPv6 loopback HTTP destinations and real `dispositord` processes on ephemeral ports. Both host processes are configured to use a loopback trap proxy with no `NO_PROXY` exemption; the test requires zero proxy requests and verifies that a delivery redirect is not followed. It publishes the two checked-in [M1 fixture bundles](../crates/dispositor-grapheme/fixtures), checks both against independently pinned module digests, exercises the redacted CLI, and admits A by real HTTP. A blocked warm-up delivery holds the sole worker, and the fixture asserts the actual A record remains `Enqueued` after B activates. It rejects missing binding, wrong entrypoint, missing manifest, denied grant, and an unsupported authentication scheme on a different route. It hard-stops the host, restarts with the rejected candidate still on disk, confirms B stays active, and sends a new webhook. The test requires Stasis delivery success for both jobs and verifies that A uses script/module A and posts to `/a` over IPv4, while new work uses script/module B and posts to `/b` over IPv6. Digests of the plans printed by the test vary with the ephemeral sink ports. The embedded SDK also has an activation-and-delivery test that rejects a replacement WASM digest not approved by its operator policy.

## Pinned source vs demonstrated behavior

Reference: [KeryxFlux `8a4caf5cceb332bee4a2a960cc7b37510657372d`](https://github.com/KeryxLabs/KeryxFlux/tree/8a4caf5cceb332bee4a2a960cc7b37510657372d), inspected from the exact Git object. Upstream observations below are **source-derived**, not differential runtime results. The pinned host targets .NET 8 and starts Redis-backed Hangfire; the verification host had only .NET 10 runtimes. The pinned test tree has template/pagination tests, not a receiver integration test.

| Behavior | Pinned source | P01 evidence and difference |
| --- | --- | --- |
| POST routing and acknowledgment | `src/KeryxFlux.Host/Program.cs:24–29,83–84` registers the components and maps endpoints. `Extensions/WebApplicationExtensions.cs:20–107` matches the declared path or `receive/{name}`, reads UTF-8 request content and metadata, awaits the mediator, then returns 202 on handler success. `src/KeryxFlux.Infrastructure/Receivers/HttpReceiver.cs:22–27` is a lifecycle wrapper, not the request pipeline. | Real HTTP on the fixed M1 route; the input is a JSON envelope with an `Idempotency-Key`, not arbitrary bytes or forwarded headers. Native 202 is earlier: durable admission, not post-handler execution. |
| Transformation | `src/KeryxFlux.Application/Handlers/ProcessMessageCommandHandler.cs:48–94` loads the CLR plugin and calls its transform. `Services/PluginManager.cs:29–77` looks up and loads by path. `plugins/KeryxFlux.Plugins.SampleReceiver/SampleReceiverPlugin.cs:16–45` demonstrates the source shape of a JSON envelope transform. | Real Grapheme → WASM execution with revision markers from the two checked-in scripts and modules. CLR path never participates. The fixture proves revision selection, not equivalence to the sample's JSON envelope. |
| Forwarding | `ProcessMessageCommandHandler.cs:96–154` matches a sender, skips unsupported senders, resolves configured URL variables, and awaits each send; it can report success with zero successful destinations. `src/KeryxFlux.Infrastructure/Senders/HttpSender.cs:25–45,49–95` builds a POST with content type and correlation metadata and uses a Polly retry pipeline. | Real HTTP POST payloads with durable delivery work and stable per-delivery keys. No sender skipping, template resolution, upstream retry-policy mapping or exactly-once claim. |
| Example policies | `dockets/examples/http-receiver.yaml` includes auth, rate limiting, processing flags, headers, Kafka and telemetry. The cited live handler does not establish those example behaviors. | Only the [P03 receiver subset](p03-http-receiver.md) is executable; it is not upstream parity. A/B retention across restart is demonstrated Dispositor-native behavior, not attributed to KeryxFlux. |
