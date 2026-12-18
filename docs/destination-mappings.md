# Destination-specific transforms (native v1 HTTP)

The docket-level pinned `transform` is required. Each HTTP destination may
specify a complete `transform` with `entrypoint` and `artifact_digest`. An omitted
reference inherits the docket-level mapping. All references must resolve to
approved transforms at activation, including managed desired-set replacement.
For a portable bundle the digest pins the published manifest, not the WASM file.
A changed override changes the canonical plan revision. Missing and untrusted
candidates do not replace the retained active revision.

See [the runnable orders proof](../examples/grapheme-orders/SMOKE.md) for the
exact YAML, bundle publication, trust policy, build and wire assertions.
Supported intake is native v1 webhook and bounded native HTTP polling; supported
output is native HTTP forwarding. Compiled Keryx receiver/poller, enrichment,
matrix and native transport plans do not support destination overrides in this
version. They retain their existing behavior. This does not add authenticated
remote connectivity or change the retry policy of any existing profile.

## Durable handoff and operator recovery

Without overrides, the existing single record transform and delivery fan-out
remain unchanged. With any override, each record stages one mapping child per
destination in the parent's Stasis execution grant. Each child reads the
original payload, not the default mapping's output. The exact retained revision
selects the destination reference; logical IDs include tenant, integration,
revision, run, record and destination. The mapping's success commits the saved
output and its single delivery child atomically. Only that delivery can send it;
its retries reuse the persisted JSON and existing delivery key, without calling
the transform again. The original run, record lineage and revision span both
stages. Stasis owns leases, attempts, atomic child publication and cancellation.

Inspection shows `kind: mapping` with the destination label and redacted
failure classification, not the input, output, or transform diagnostic text.
A failed mapping does not prevent siblings from succeeding. Retryable failures
use the existing bounded transform retry behavior; a permanent error becomes a
dead letter. With the daemon stopped, use the existing exact offline resume
ticket and duplicate-risk acknowledgement (see [operator tools](p12-operator-tools.md));
resume is in place, not a replay. Revision cancellation fences outstanding
mapping and delivery jobs, while drain preserves their pinned references.
Keep the old bundles and trust grants available for pending mappings. A committed
delivery can retry without its former bundle; a still-active plan must still pass
activation verification. If a mapping handoff never commits the mapping may run
again. An accepted HTTP request whose local completion is lost can be sent again
with identical bytes and key: the receiving service must deduplicate if it needs
exactly-once effects. Neither cancellation nor replay can undo a remote effect.

## Compatibility and storage

No-override canonical JSON omits the new field entirely; revision hashes, typed
record and delivery envelopes, and delivery IDs are unchanged. The legacy
SQLite recovery drill can admit using the pre-feature daemon and recover with
the new one, including an offline backup:

```sh
mkdir -m 700 /path/to/new-empty-fixture
python3 docs/linux-recovery-drill.py target/debug/dispositord /path/to/new-empty-fixture /path/to/baseline/dispositord
```

The typed job adds a `mapping` variant; the older executable cannot process
those jobs or decode override plans. Do not downgrade a ledger that contains
new revisions/jobs. Drain/cancel with the new engine and retain an offline backup;
rollback to pre-feature binaries requires a pre-feature snapshot and a deliberate
reconciliation of external effects. Source compatibility: Rust callers constructing
`HttpDestination` directly must add `transform: None` (or a full reference).
YAML and serialized legacy integrations require no change.

The existing fan-out maximum of 16 and input/output byte limit remain in effect.
A mapped record retains at most 16 additional copies of the bounded input plus
16 individually bounded output payloads (one per delivery); including the root,
up to 17 input copies and 16 output copies, before Stasis envelope, staged-child,
SQLite/WAL and attempt metadata overhead. This is not a capacity measurement.
Pending mapping jobs count as downstream work. A shared mapping keeps its prior
storage profile and single transform invocation. Operationally, keep appropriate
ledger retention and storage headroom; no automatic deletion is introduced.
