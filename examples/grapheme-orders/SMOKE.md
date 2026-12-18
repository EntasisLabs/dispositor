# Verify Grapheme mappings through Dispositor

[Back to the Grapheme source examples](README.md) · [Bundle ABI and trust model](../../docs/p02-portable-bundle.md)

This optional integration test checks the real HTTP deliveries for the [billing](billing.gr) and [warehouse](warehouse.gr) examples. You don’t need it to read or edit the Grapheme transformations.

## Build and verify the real deliveries

Run from the repository root. You need Python 3, the [native Dispositor build prerequisites](../README.md#1-send-one-webhook-to-two-destinations), and Rust's **`wasm32-wasip1`** target (not `wasm32-unknown-unknown`). With a rustup-managed toolchain, install the target once if it is missing:

```sh
rustup target add wasm32-wasip1
```

The following use the default Cargo target directories. Add `--offline` to both builds once your Cargo cache is populated. No separate Grapheme CLI, WASI SDK, container, external endpoint, or credential is needed. Reuse the daemon build from the HTTP example if you already have it.

```sh
CARGO_INCREMENTAL=0 CARGO_PROFILE_DEV_DEBUG=0 cargo build --locked -j 2 -p dispositord
example=examples/grapheme-orders
cargo build --locked -j 2 --manifest-path "$example/guest/Cargo.toml" --target wasm32-wasip1
guest="$example/guest/target/wasm32-wasip1/debug/dispositor-example-projection.wasm"
python3 "$example/smoke.py" target/debug/dispositord "$guest"
```

Expect a `202 Accepted (job …; delivery not yet verified)` for each webhook. Then expect `billing: delivered …` and `warehouse: delivered …` containing the JSON linked above. The smoke waits for the admitted record job and the expected destination job to succeed in `/inspect`, then compares the **actual HTTP POST body** for that destination against the fixture, not just the 202 or engine status. It fails if the body is missing, incorrect, or sent more than once in this run. This is not an exactly-once guarantee. The runner shuts down both daemon runs and the sink and removes its temporary SQLite databases, bundle store and policy. Both builds remain available for another run.

### What runs where

1. Cargo compiles [`guest/src/main.rs`](guest/src/main.rs) into the WASI Preview 1 command at `$guest`. The guest has **no order schema or field rules**. Its only operation, `projection.emit`, returns the already-constructed `args.value` in the ABI's `data` field.
2. `smoke.py` calls the real `bundle-publish` command for each `.gr`. For billing, the command is `target/debug/dispositord bundle-publish STORE "$example/billing.gr" ToBilling projection emit "$guest"` (replace `STORE` with a directory path). This compiles the source with Dispositor's pinned Grapheme toolchain and writes the compiled MIR artifact, guest and manifest as exact-byte blobs under `STORE/blobs/`. The command prints the bundle manifest digest as `artifact_digest` and the WASM digest separately as `module_digest`.
3. The runner generates a small docket for each query. Each pins `transform.entrypoint` and the published **manifest** digest in `transform.artifact_digest`. `DISPOSITOR_BUNDLE_DIR` points to the store; `DISPOSITOR_MODULE_POLICY` points to a startup JSON file like `{"sha256:<module digest hex>":["projection.emit"]}`. The demo grants only the guest built for this run; grant only reviewed bytes. These are trusted modules, **not** a sandbox for untrusted mappings.
4. The runner starts real `dispositord run DOCKET DB 127.0.0.1:0`, sends `order.json` to `/webhooks/fixture/billing` or `/webhooks/fixture/warehouse`, and waits for the destination. Stasis runs the admitted record, Grapheme constructs `value`, and the guest returns it for Dispositor to deliver. Python only prepares configuration, submits the input, and checks what arrived. This legacy smoke runs two separate dockets, one at a time with a fresh ledger each. Without destination overrides, the native docket still maps once before fan-out. The new one-docket procedure below exercises independent mappings.

The generated billing docket has this shape (the runner fills in the digest and ephemeral port):

```yaml
version: 1
tenant: fixture
integration: billing
webhook: true
transform:
  entrypoint: ToBilling
  artifact_digest: "sha256:<published manifest hex>"
destinations:
  - id: billing
    url: "http://127.0.0.1:<sink port>/billing"
```

## Change a mapping and run it again

In `billing.gr`, rename `invoice_ref` to `invoice_number`. Rerun the Python command **without rebuilding the guest**. The smoke recompiles the source and should fail the body comparison: the recipient now sees `invoice_number` while the expected fixture still has `invoice_ref`. Make the same key change in `billing.expected.json` and rerun. Both destinations should pass; the warehouse body is unchanged. Restore the two edits when finished.

## One order, two destinations

With the same built guest and daemon, run:

```sh
python3 examples/grapheme-orders/smoke.py target/debug/dispositord "$guest" --one-docket
```

This starts a fresh daemon and file-backed ledger, publishes the two real bundles,
and submits the original `order.json` exactly once. The generated configuration
has the following public shape (the runner supplies the actual port and manifest
hashes):

```yaml
version: 1
tenant: fixture
integration: orders
webhook: true
transform:
  entrypoint: ToBilling
  artifact_digest: "sha256:<billing manifest digest>"
destinations:
  - id: billing
    url: http://127.0.0.1:9011/billing
  - id: warehouse
    url: http://127.0.0.1:9011/warehouse
    transform:
      entrypoint: ToWarehouse
      artifact_digest: "sha256:<warehouse manifest digest>"
```

The recording sink responds 200 to billing and 503 then 200 to warehouse. The
runner checks exact fixture JSON, identical warehouse bytes and key, the shared
run/correlation ID, job counts and delivery attempts. A separate fresh-ledger
case repeats the inbound event key and verifies the same admission and no new
work. The original two-docket smoke remains available without `--one-docket`.

See [destination mappings](../../docs/destination-mappings.md) for execution,
limits, recovery, and compatibility boundaries.
