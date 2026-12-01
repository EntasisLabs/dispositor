# P02 — portable trusted bundle v1

This is the native replacement for a CLR plugin, **not** a DLL loader or a
claim of CLR compatibility. The [P01 reference inventory](p01-receiver.md#pinned-source-vs-demonstrated-behavior)
identifies the pinned KeryxFlux handler and `PluginManager.cs`, which loads a
plugin by path. Dispositor keeps `plugin_location` inert and binds an exact,
reviewed script/module closure instead. The host owns protocol I/O and Stasis
owns durable work. Neither engine is changed by P02.

## Entrypoint and wire format

The P01 binding uses `version: 1`, the case-sensitive query `entrypoint` and
`bundle_digest`. The manifest uses `schema_version: 1` and exact Grapheme commit
`dadc80fe6435b5c05cbd1d38ccfd736929156738`; the compiled artifact payload is
`grapheme.mir.v1`. The docket's SemVer is not an ABI version.

```grapheme
import core from "grapheme/core"
query Normalize($input: Any) {
  core.echo(message: "A")
}
```

A bundle contains one query with one required `input: Any`; no stores, views,
or UI glyphs. Every MIR capability call needs an explicit module and operation
binding. P01 requires at least one such call. There is no implicit native or
stdlib fallback. Invocation binds the same JSON envelope to `$input` and initial
`state.current`: `schema_version` (integer `1`), `tenant`, `integration`,
`plan_revision`, `record_id` (strings), and `payload` (any JSON value). Pinned
Grapheme `args_with_pipeline_input` inserts the current pipeline value into
`args.__input`, overriding an explicit key of that name. `wasix_backend.rs`
writes one compact UTF-8 JSON document to stdin, followed by EOF, without a
length prefix, NUL or newline. A representative request (keys shown in logical
order) is:

```json
{"module":"core","op":"echo","args":{"message":"A","__input":{"schema_version":1,"tenant":"fixture","integration":"portable","plan_revision":"p02-fixture-v1","record_id":"fixture-7","payload":{"flags":[true,null,7],"name":" café "}}}}
```

Values are JSON, not stringified JSON or pointers. New modules should parse JSON
rather than relying on object key order. The deliberately small C fixture
checks the entire pinned encoding of one request, including types, UTF-8 and EOF.
Write exactly one UTF-8 JSON response and exit successfully:
`{"data": <any JSON>, "meta": {}, "error": null}`. No logging on stdout.
Non-null `error` is permanent, not a retry request; success returns only `data`
(including JSON null), discarding `meta`. Legacy-flat JSON still works via
pinned backend normalization; use the envelope for new code. Per-operation
business schemas are not validated by the bridge.

## Binary profile and trust boundary

Grapheme dispatches via `ModuleAbi::WasixV1`. Dispositor v1 accepts **core
WebAssembly v1, wasm32 WASI Preview 1 commands**, built e.g. with Rust
`wasm32-wasip1` or Clang `--target=wasm32-wasip1` and LLD. Export `_start` with
`() -> ()` and an unshared 32-bit linear memory named `memory`. Do not include a
core Start section. `echo` is the JSON operation, not a Wasm symbol. Extra
exports (e.g. Rust linker globals) are not invoked by this contract. Imports
must be functions in `wasi_snapshot_preview1` from this list:

| Function | WASM parameters → results |
| --- | --- |
| `fd_read`, `fd_write` | `(i32, i32, i32, i32) → i32` (descriptor, iovec pointer/count, byte-count pointer) |
| `environ_get`, `environ_sizes_get` | `(i32, i32) → i32` |
| `clock_time_get` | `(i32, i64, i32) → i32` |
| `proc_exit` | `(i32) → ()` |

`fd_write` is required. A guest reads fd 0 and writes fd 1. Environment, clock
and process exit imports accommodate Rust runtime support; transform logic must
not depend on ambient state. There are no credential, network, filesystem,
WASI component/reactor or WASIX-specific imports in the profile. Publication
and every load validate core WASM and these names/signatures without running
code. Successful Wasmer compilation/linking and stdout behavior still require
exercising the exact reviewed bytes.

**Reviewed, pure code only.** No untrusted sandbox is promised. The pinned
backend does not enforce hard per-call CPU, memory, deadline or stdout limits.
MIR limits and returned JSON size checks do not meter WASM. Static shape or a
digest grant is not a proof of safe behavior.

## Packaging, grants and retention

A package is a file closure, not a host-specific binary or archive format.
Name regular files under `STORE/blobs/` by lowercase SHA-256 hex of their exact
bytes; references use the `sha256:` prefix. The manifest pins the query name,
Grapheme revision, compiled artifact digest and sorted alias → module digest
and operation sets. Aliases and operations are 1–64 lowercase ASCII letters,
digits or `_`. The pinned compiler and compact serde JSON (no added newline)
produce deterministic bytes for the fixture. Do not reformat JSON in transit:
this is not a generic JSON canonicalization protocol. The **bundle digest**
hashes the manifest; both the CLI and `ResolvedTransform::artifact_digest`
carry that digest, not the compiled artifact's digest or its MIR integrity hash.
Publication syncs and atomically writes files without clobbering, manifest last.
Limits: 64 KiB manifest, 16 MiB per blob and for all module bytes combined,
up to 32 modules.

```sh
f=crates/dispositor-grapheme/fixtures
cargo run --locked -p dispositord -- bundle-publish .scratch/bundles \
  "$f/normalize-a.gr" Normalize core echo "$f/normalize-a.wasm"
```

When copying, stage the exact artifact and modules before the manifest. Point
`DISPOSITOR_BUNDLE_DIR` at the operator-owned store and set
`DISPOSITOR_MODULE_POLICY` to a startup JSON file mapping approved WASM digests
to qualified operations, e.g. `{"sha256:<wasm-hex>":["core.echo"]}`. A manifest
only requests capabilities; it cannot grant them. P01 requires each declared
operation to be granted for its exact module digest before activation. M1's
general activation checks trusted digests and checks operation grants at
invocation; its library trusted-store constructor is for already-trusted code.
Empty grants deny. There is no policy hot reload or automatic trust.

Retain the same SQLite ledger, bundle manifest, compiled artifact, module bytes
and operator grants for every live or retained revision (including replayable
work). After restart, old jobs still use their pinned plan and exact reference;
new jobs use the active plan. There is no latest fallback or automatic garbage
collection. After successful record completion commits its children, delivery
retries need the plan and persisted output, not the module. See the
[P01 restart demo](p01-receiver.md#reproducible-loopback-demo) and
[M1 independent retry fixture](combined-verification.md).

## Common host and error contracts

Native Rust and Grapheme adapters receive `TransformInvocation` and return a
`Transform::invoke` JSON value or a redacted `TransformFailure`. Both must be
pure and run on the SDK's bounded blocking executor. Register exact native
`ResolvedTransform` keys again after restart for retained work, or implement a
`DurableTransform` with exact verification and lookup. Static native adapters
are not implicitly admitted to P01's WASM path. HTTP acknowledgment, scheduling,
child publication, credential access and `DeliveryOutcome` remain host concerns.

| Failure | Examples | Retry boundary |
| --- | --- | --- |
| `Permanent` | Wrong ABI/entrypoint, execution/link error, invalid envelope, guest error or exceeded limits | Reject activation or fail an admitted record terminally |
| `MissingRevision` | Missing manifest/artifact/module or blob digest mismatch | Reject activation or fail the pinned record; no fallback |
| `CapabilityDenied` | Unknown digest or absent qualified operation grant | P01 rejects before activation; an admitted M1 record fails terminally |
| `Retryable` | Temporary store I/O or explicit runtime retryable outcome | No activation commit; only this class requests bounded Stasis retries of admitted records |

Webhook 202 means durable admission only. Failed transforms publish no delivery
jobs. Delivery retries reuse the persisted normalized JSON and same destination
key; they do not rerun the transform. An ambiguous acknowledgment can produce
a duplicate remote effect. See [M1 wire/ack contracts](execution.md#wire-and-acknowledgment-contracts).

## Reproduce the portability check

`cargo fetch --locked` once if needed. The C build is freestanding: Clang 23.1.1
and WASM-capable LLD, no libc, sysroot, downloads or C dependencies. The Rust
fixture's original source and locked rebuild script remain under
`crates/dispositor-grapheme/fixtures`; we intentionally execute the original
reviewed checked-in Rust bytes, not freshly rebuilt guest bytes.

```sh
# From the repository root; specify CLANG/WASM_LD if absent on PATH.
crates/dispositor-grapheme/fixtures/p02/verify.sh
cargo test --locked --offline --workspace --all-features -- --test-threads=2
cargo fmt --all -- --check
cargo clippy --locked --offline --workspace --all-targets --all-features -- -D warnings
git diff --check
```

On macOS with Homebrew LLVM and Rust's bundled WASM linker, for example:

```sh
export CLANG=/opt/homebrew/opt/llvm/bin/clang
host=$(rustc -vV | sed -n 's/^host: //p')
export WASM_LD="$(rustc --print sysroot)/lib/rustlib/$host/bin/gcc-ld/wasm-ld"
crates/dispositor-grapheme/fixtures/p02/verify.sh
```

The script checks exact SHA-256, rebuilds C and requires byte equality. The
test independently repacks the artifact/manifest (byte equality), then uses a
separate store populated only with checked-in bytes to preflight and execute
both bundles with the real SDK. The modules share the compiled script SHA-256
`ceb5ccf4a90e8354f5b5aad929fa3761fecfe57a8b412ec9db1e4751d4289d42`.

| Fixture | Manifest SHA-256 | WASM SHA-256 |
| --- | --- | --- |
| Rust A | `486511d9e6eaafe2f25517647ea3786bd9e0ae945b823dfa840bcfc43216c793` | `ede33e56364d7f4e21865a93a98bb38de275429aa7e8c761ba509f4e68ee8513` |
| C | `ff4672311295f74b8cff7115e9858eba8dfaf3c9c82d383c539a6c83ef5ae450` | `ab0e7883e6c58abd8d34a1ca18f702cc23ccdac68e94204e5045da4d139cd9bf` |

Expected output (Rust, then C):

```json
{"executed_by":"portable-wasm","integration":"portable","module_revision":"A","name":"CAFÉ","plan_revision":"p02-fixture-v1","record_id":"fixture-7","script_revision":"A","tenant":"fixture"}
{"flags":[true,null,7],"name":"café","toolchain":"c-clang"}
```

The C fixture additionally rejects a string substituted for the number. The
real host tests wrong command export with an approved digest, a missing
transitive module, and an absent capability grant without creating a ledger.
Bad-ABI reload cannot replace a good revision or admit work to the rejected
route. The P01 A/B hard restart still delivers from both retained revisions;
the real M1/Stasis negative fixture requires no durable delivery for admitted
records with missing bytes, denied operations, or a permanent guest error.
