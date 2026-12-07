# Translate a storefront order with Grapheme

[Back to the examples guide](../README.md) · [Bundle ABI and trust model](../../docs/p02-portable-bundle.md)

The same [synthetic order](order.json) needs two shapes. Billing wants a customer reference and an amount in minor units. The warehouse wants a fulfillment reference, a shipping region, and items. Neither needs the storefront note.

| Destination | Editable query | Expected HTTP request body |
| --- | --- | --- |
| Billing | [`billing.gr` → `ToBilling`](billing.gr) | [`billing.expected.json`](billing.expected.json) |
| Warehouse | [`warehouse.gr` → `ToWarehouse`](warehouse.gr) | [`warehouse.expected.json`](warehouse.expected.json) |

Read the queries beside the input. `$input.payload` is the original order nested in Dispositor's [invocation envelope](../../docs/p02-portable-bundle.md#entrypoint-and-wire-format). In each query the `value` object names the destination fields on the left and selects source fields on the right. Billing nests the integer amount and currency. Warehouse nests the postal code and country (the postal code stays a string) and passes through the item array.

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
4. The runner starts real `dispositord run DOCKET DB 127.0.0.1:0`, sends `order.json` to `/webhooks/fixture/billing` or `/webhooks/fixture/warehouse`, and waits for the destination. Stasis runs the admitted record, Grapheme constructs `value`, and the guest returns it for Dispositor to deliver. Python only prepares configuration, submits the input, and checks what arrived. Because the native docket maps **once before fan-out**, these are two separate dockets, run one at a time with a fresh ledger each. A single fan-out docket sends one common output shape, as in the [HTTP introduction](../README.md#1-send-one-webhook-to-two-destinations).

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
