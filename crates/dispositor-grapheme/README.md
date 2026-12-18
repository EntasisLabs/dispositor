# Dispositor Grapheme bridge (milestone 1)

This crate implements the existing `dispositor_core::Transform` seam. It does not
change the core, SDK, host, Stasis execution or activation APIs. Grapheme is pinned
to v0.11.0, Git revision **dadc80fe6435b5c05cbd1d38ccfd736929156738**.
SDK defaults are disabled. Only the runtime's `wasix-runtime` feature is enabled:
no SDK host/AI stack, no Stage-B workflow container. WASI capabilities execute via
Grapheme's existing Rust runtime and Wasmer backend, not a CLI or a second ABI.
The backend itself brings substantial Wasmer/Wasix dependencies (including network
libraries); headless does not mean that dependency graph is tiny.

## Host integration contract

1. Open a `BundleStore` at a host-owned persistent directory.
2. At activation, call `compile_and_publish(source, entrypoint, explicit_modules)`.
   It returns a seeded `ResolvedTransform`; `artifact_digest` is the SHA-256 of
   the **serialized bundle manifest**, not Grapheme's internal MIR hash.
3. Only commit a new active plan after packaging and `verify` succeed. Invalid
   activation must leave the old active plan intact. The bridge owns no mutable
   `latest` pointer. The SDK/host remains responsible for that atomic plan switch.
4. Persist the returned reference in the immutable plan and every queued invocation.
   Retain its entire digest closure as long as jobs or replay can reference it.
   Replicate the same blobs to fresh workers; the bridge has no artifact distributor.
5. Construct `GraphemeTransform` with **trusted host grants** and finite
   `ExecutionLimits`. Run synchronous `invoke` on the SDK's bounded blocking
   executor, not on an async runtime worker. No pool or scheduler is added here.
6. On restart call `verify` for retained plans; each invocation also re-verifies
   manifest, artifact and module bytes. Never resolve against a current activation,
   environment search path, hotload store, registry latest, or SDK module discovery.

The bundle format is version 1, JSON with a pinned Grapheme revision, entrypoint,
artifact byte digest, and a sorted module-ID map of WASM byte digests and exact
operation names. Byte addresses use `sha256:<64 lowercase hex digits>` and map
only to `blobs/<hex>`. There are no relative/absolute paths in the manifest.
Digest changes to the source artifact, module bytes, bindings, operations or
entrypoint produce a different resolved bundle identity. A digest is integrity,
**not authorization or a signature**: the host must authorize the plan/reference.

Packaging publishes dependency blobs before the manifest, syncs files/directories,
and never overwrites an existing digest. An existing corrupted blob causes an
explicit error, not a silent repair or new version selection. Same-directory
atomic no-clobber publication prevents readers seeing partially written blobs.
Concurrent publishers of identical bytes verify/reuse the same digest closure.
There is no automatic retention/GC, activation database, alternate module cache,
or package resolver in this crate. The blob directory must be host-owned and
not writable by untrusted tenants. Symlink blobs are rejected.

Verified module bytes are copied to a private temporary directory under
the process temporary directory (`TMPDIR` on Unix) because the SDK accepts paths, not an in-memory verified module handle.
The engine is local to the invocation and receives only those explicit paths.
That avoids both shared path-based module-cache substitution and a race with a
subsequent store mutation. Normal return, error and Rust unwinding remove the
private staging directory; abort/crash can leave `invoke-*` directories. The host
may clean orphan staging directories only after ensuring no invocations use them.
The bundle store can be mounted read-only at runtime; the temporary directory
must be writable by the runtime user and under trusted host control.
No background sweep races active invocations. Each concurrent call has its own
snapshot and Wasmer engine; the host must bound concurrency and account for its
memory/CPU cost. This is not an optimized shared-engine design.

## Typed pure JSON boundary and failures

M1 accepts one query, `query Name($input: Any)`, no stores/tasks/subscriptions/UI.
`Any` is the Grapheme JSON value type, not a host SDK value. `$input` and initial
`state.current` both contain this versioned envelope:

```json
{
  "schema_version": 1,
  "tenant": "tenant-id",
  "integration": "integration-id",
  "plan_revision": "immutable-plan-revision",
  "record_id": "record-id",
  "payload": {"name": "  Ada λ  "}
}
```

`TransformInvocation.transform` selects the exact bundle; it is not exposed as a
mutable resolution hint inside the script. The query must finish with Grapheme's canonical WASI result envelope
`{data, meta, error}` (the pinned backend also normalizes legacy-flat module
responses to this envelope). Successful invocation returns only `data` as JSON;
`meta` stays private, and non-null `error` is a redacted `Permanent` failure even
if the runtime's overall outcome says succeeded. Script params are bound using the SDK, never source
string interpolation. Every actual capability instruction must have a matching
explicit portable module binding. Native/stdlib host fallback is disabled even
for `core`. M1 uses Grapheme's existing known module signatures (`core.echo` in
the fixture); it does not invent a dynamic compiler-signature API.

Host grants are intersected with explicit bundle operations. Empty/unrelated
grants deny all. This deliberately avoids Grapheme's default empty allow-list
meaning “allow all.” Capability denial is detected from the runtime's structured
error code, not from arbitrary payload/error text. Error diagnostics are fixed,
redacted strings; raw SDK/compiler errors and record payloads are not returned.
Step output streaming is off and trace projection is minimal, retained steps 0.
Reviewed modules must not write secrets to stderr; arbitrary module side effects
are outside the safe trust boundary below.

| Condition | `TransformFailureKind` |
|---|---|
| Missing/invalid digest, missing blob, tampered byte digest | `MissingRevision` |
| Storage unavailable (other I/O errors) | `Retryable` |
| Structured runtime retryable outcome | `Retryable` |
| Runtime `CAPABILITY_DENIED` / `POLICY_DENIED` | `CapabilityDenied` |
| Invalid contract, entrypoint mismatch, compile/runtime error, byte bound, fatal outcome | `Permanent` |

Input/output JSON byte bounds and MIR step/call-depth limits are finite. Blob,
source, module count, operation count and manifest bounds are also enforced.
Output size is checked **after** the runtime returns; it is not an allocation quota.

## Important upstream gap: not a hostile-WASM sandbox

**M1 supports reviewed, trusted, pure fixture modules only. Do not expose this as
an adversarial multi-tenant WASM execution service.** Labeling a module operation
`Pure` is a reviewed contract, not proof about arbitrary WASM bytes. Host grants
control dispatch; they do not meter CPU, memory, WASI syscalls or stdout.

At the pinned revision:

- [`crates/grapheme-runtime/src/runtime.rs`](https://github.com/EntasisLabs/grapheme/blob/dadc80fe6435b5c05cbd1d38ccfd736929156738/crates/grapheme-runtime/src/runtime.rs),
  `MirInst::Call` dispatch around lines 1211–1223, calls
  `WasixBackend::execute_call(path, resolved, args)`.
- [`crates/grapheme-runtime/src/wasix_backend.rs`](https://github.com/EntasisLabs/grapheme/blob/dadc80fe6435b5c05cbd1d38ccfd736929156738/crates/grapheme-runtime/src/wasix_backend.rs),
  `execute_call` around lines 135–211, constructs `WasiRunner::new()` and sets
  stdin/stdout only; `run_wasm` has no supplied fuel/deadline/memory quota. It
  subsequently reads all stdout into a `String`.
- `ModuleManifest::ResourceLimits` exists in `src/module_manifest.rs`, but the
  backend never reads its CPU/memory/I/O/network limits. Setting those metadata
  fields in a registry does **not** enforce them. `max_steps=1` limits MIR steps,
  not instructions inside one WASM capability call.

Minimal source-backed reproducer (intentionally **not executed**, because it does
not terminate): compile `fixtures/unmetered-call.rs` with the already-installed
`rustc --target wasm32-wasip1`, bind the resulting bytes as `core.echo` using the
same manifest/fixture path, grant `core.echo`, set `ExecutionLimits.max_steps=1`,
and invoke `Normalize`. The sole capability loops inside `run_wasm`; the next MIR
step/depth check cannot stop it. A module continuously writing stdout analogously
escapes the post-return JSON size check. No alternate ABI/runtime/process manager
has been added to work around this. The smallest general-purpose upstream fix is
an SDK/runtime execution-limits contract propagated to Wasmer/WASI for per-call
CPU/deadline, memory, output bounds and explicit WASI grants. That needs separate
owner-coordinated upstream work before accepting untrusted modules.

## Portable fixture and verification

`fixtures/module` is a small standalone Rust WASI program using Grapheme's existing
JSON stdin/stdout capability protocol. `core.echo` trims and uppercases a sample
name and returns invocation IDs plus distinct **script and module** revision
markers. A and B have different artifact **and** module bytes; a native echo or
mock cannot produce this fixture's asserted result through this bridge.

Checked-in `normalize-a.wasm` / `normalize-b.wasm` are the portable inputs, not
native dylibs or precompiled machine-code caches. Their exact digests are asserted
in `tests/revision_binding.rs` and listed in `fixtures/digests.sha256`.
Rebuild with the existing toolchain only:

```sh
crates/dispositor-grapheme/fixtures/build-module.sh
```

The producer was `rustc 1.100.0 (0ef1bc386 2026-11-09)`, target
`wasm32-wasip1`, fixture lockfile, optimized dev profile (`s`), debug=0,
incremental=false, remapped worktree paths. Different compiler versions may
produce different module bytes: use the checked-in artifacts to prove runtime
portability, rather than asserting cross-toolchain byte reproducibility.

Targeted checks/tests (single job):

```sh
mkdir -p .scratch/tmp
export TMPDIR="$PWD/.scratch/tmp" CARGO_BUILD_JOBS=1 CARGO_INCREMENTAL=0
cargo check -p dispositor-grapheme --tests --locked
cargo test -p dispositor-grapheme --test revision_binding --locked -- --nocapture --test-threads=1
```

The test suite exercises real embedded WASM, exact A after B publication and
pending-A reference retention, a **fresh OS worker process** loading A and B from
disk, empty/unrelated grants, explicit missing/tampered manifest/artifact/module,
invalid packaging preserving a retained A reference, deterministic packaging,
entrypoint/binding rejection, JSON bounds and redacted failure diagnostics.
This tests the adapter seam, not the SDK's durable activation/queue implementation.

See `VERIFICATION.md` for actual runs, disk measurements and remaining owner gates.
