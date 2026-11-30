# Milestone 1 — Durable HTTP poll and programmable delivery

## Outcome

A versioned YAML docket declares a scheduled two-page HTTP poll, a pure pinned Grapheme transform calling a portable WASM capability, and two HTTP destinations. Webhook ingress can admit work into the same record path. Run against local fixtures and file-backed SQLite; no mandatory AI. Dispositor compiles and activates immutable plans; Stasis owns durable scheduling, retries and execution; Grapheme owns programmable behavior. No legacy schema/API/CLR compatibility, new queue, DAG interpreter, transport expansion, or distributed control plane in this milestone.

## Contracts and ownership

- Shared contract lives in `dispositor-core`; use the seeded `PlanRevision`, `ResolvedTransform`, `TransformInvocation`, `Transform`, and `DeliveryOutcome`. The digest identifies the immutable artifact bundle/manifest including module digests. Do not resolve retries against `latest`. Coordinate before changing these types. The SDK controls bounded execution of the synchronous pure transform seam so adapters do not block an async executor.
- **Execution** owns docket compilation, SDK/host and Stasis jobs. Use pinned Stasis `c40adec2007c5dacf4fc46151d63f7e514195349`, defaults off, explicit SQLite features; do not enable its optional Grapheme integration. Use a native fixture transform to prove execution independently.
- **Adapters** owns `crates/dispositor-grapheme` and its fixture/test files. Embed headless Grapheme `v0.11.0` (`dadc80fe6435b5c05cbd1d38ccfd736929156738`). Prove exact, restart-safe resolution of artifact and WASM bytes, typed JSON invocation, bounded fail-closed grants, and classified errors. Keep the host, queue, transport and credentials outside the plugin. No runtime duplication. Report cross-platform status separately from what was actually run.
- Both branches start from the same contract baseline. The owner reviews each candidate, integrates execution first, then brings the adapter branch forward and wires the acceptance fixture through the SDK. Lockfile conflicts are handled during integration, not by disabling dependency pinning or skipping locked checks on the final candidate.

## Acceptance

1. A scheduled page durably hands off record work and its next cursor. Crash and restart at the page handoff: no skipped or duplicate *logical* records. Bound concurrency/admission; include a roughly 100-record fixture.
2. One delivery fails and retries independently without rerunning the transform or resending a successful sibling. Persist normalized output when necessary for recovery; do not add a second execution log.
3. Reload B while A has outstanding work, restart, and prove old work resolves A and new work uses B. Invalid activation leaves the prior plan live; removal stops new intake while work drains. Missing revisions fail explicitly.
4. For remote accepted / local commit lost, reuse the same delivery idempotency key. Delivery is at least once absent remote deduplication; do not claim exactly once.
5. A real WASM capability is invoked through embedded Grapheme, not only via CLI; a denied capability fails as expected. Verify the same module digest on macOS and Linux when runners are available.
6. Durable admission precedes HTTP acceptance. Status and diagnostics are correlated and inspectable without leaking payloads or credentials.

If a crash-safe handoff or exact module loading needs a reusable missing primitive, report the concrete upstream gap and smallest reproducer before adding any substitute infrastructure.

## Disk guardrails

Use only the assigned Forge worktree; no nested worktrees, full upstream clones, vendoring, Docker images, alternate Cargo homes, or platform/toolchain installs. Use default Cargo cache, repo build settings, and targeted checks/tests rather than all features or release builds in parallel. Measure free space and `target/` between build steps; pause heavy builds below 10 GiB free or above 2 GiB in the assigned target and report the measurements. If needed clean only your own generated target output. Never remove other projects' worktrees or caches. If broader validation is needed, sequence it with the owner. Do not publish or push.
