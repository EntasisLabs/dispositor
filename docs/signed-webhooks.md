# Signed webhook ingress (opt-in)

This is a single-owner, HTTP JSON webhook profile with **same-host TLS termination**. The daemon does not implement TLS termination, a public reverse proxy, or public management authentication. Without `DISPOSITOR_SIGNED_LISTEN`, existing loopback HTTP behavior and compiled policy remain unchanged.

## Deployment boundary

For a reviewed `run-keryx` receiver package (or native v1 `run` docket with webhook enabled and pinned transform):

```sh
# Operator configuration, not a client-supplied selector
export DISPOSITOR_SIGNED_LISTEN=127.0.0.1:8081
dispositord run-keryx receiver.json receiver.db 127.0.0.1:8080
```

Both binds must be literal loopback. In this mode port 8080 serves only `/inspect`; port 8081 serves only `POST /webhooks/{tenant}/{integration}`. There is no unsigned webhook on the management listener and no management on the signed listener. A missing or invalid scoped grant fails authentication; there is no unsigned fallback. Native fixture mode also supports the listener for testing. Signed mode is rejected in `run-desired`, `run-keryx-poller` and `run-keryx-matrix`; native transports are not supported. Embedded SDK callers remain trusted transport adapters, not a public ingress interface.

Configure a trusted same-host reverse proxy to terminate HTTPS using a client-validated server certificate and forward **only the exact approved POST path** to the signed listener, over loopback. Deny all other methods, paths, query strings, path rewrites/normalization, encoded route components, redirects, alternate upstream selection and management. Preserve the exact raw body and single values of the signature, timestamp, idempotency and configured compiled API key headers. Reject duplicate headers, ambiguous HTTP framing, content encoding and request smuggling; forward `Content-Type: application/json`. Do not forward client-controlled upstream/Host routing, `Forwarded` or `X-Forwarded-*` headers; the daemon does not use them to authenticate. Do not log request bodies or auth headers. Bound header sizes, body to 1 MiB, connections, request rates and read timeouts at the edge. A correctly configured proxy is trusted to enforce these conditions. The controlled fixture uses a private trusted certificate and a fixed allowlisted reverse proxy over loopback; it is not a production proxy implementation.

Only the proxy's HTTPS port may be reachable externally. Do not expose either loopback listener via port forwarding, container publishing, tunnels or another proxy. The local host, proxy, credential directory, clock, operator, and deployment/network policy are trusted. Local untrusted users/processes, hostile proxy, multi-host hops, shared-secret multi-tenant isolation and transparent generic forward proxies are outside this profile. Use different secrets for different deployments and routes. No reliance on a Host header or forwarded TLS assertion.

## Scoped secret and rotation

Compute the grant name from compact UTF-8 JSON `[tenant,integration]` (exact bound names, no newline):

```python
import hashlib, json
scope = json.dumps(['fixture','sample'], separators=(',', ':')).encode()
print('DISPOSITOR_SIGNED_FILE_' + hashlib.sha256(scope).hexdigest().upper())
```

Set that environment variable to an absolute path to a private regular file containing **exactly 32 random binary bytes**, no newline. Use an operator-owned private directory and Unix 0600 file, with no untrusted writers or symlinks. The daemon reads the exact scoped file per verification, checks size and permissions, and never stores the key in the ledger or config. Rotate by atomic same-directory replacement with a new private 32-byte file; there is one active key, no grace overlap, key ID or fallback. Coordinate senders, pause if needed, and re-sign retries with the new key and fresh timestamp. In-flight verification may complete using the previously opened file. To revoke, remove the file; to replace the grant path, restart. Changing the route requires a separate grant. Existing compiled API-key authentication, rate and processing policies still apply (both credentials required if configured); rotation of that legacy API key is unchanged.

## Wire contract

Only canonical literal ASCII tenant/integration components (letters, digits, `-`, `_`, `.`, maximum 256 bytes each) and exact path `/webhooks/{tenant}/{integration}`, no query, are supported. Use UTF-8 JSON envelope `{"id":"record-id","payload":{...}}` with no unknown envelope fields. Sign the exact body bytes, not parsed/re-serialized JSON. Headers (exactly one each):

- `Idempotency-Key`: 1–256 visible ASCII bytes excluding comma, stable per logical event and scoped to the route.
- `X-Dispositor-Timestamp`: canonical unsigned decimal Unix seconds, no leading zeroes except `0`. At verification, max age 300 seconds and max future skew 30 seconds, inclusive. Keep clocks synchronized.
- `X-Dispositor-Signature`: `v1=` followed by exactly 64 lowercase hex characters, HMAC-SHA256 with the 32 raw key bytes. Constant-time tag verification.

The message is the concatenation of the ASCII prefix below (each line ends in a single LF, including the event key), then the raw body bytes **with no additional delimiter**:

```python
import hashlib, hmac, time
path = '/webhooks/fixture/sample'
event = 'stable-event-1'
ts = str(int(time.time()))
body = b'{"id":"record-id","payload":{"value":1}}'
# key is the 32-byte secret read securely from the sender's secret store
signed = f'dispositor-webhook-v1\nPOST\n{path}\n{ts}\n{event}\n'.encode('ascii') + body
signature = 'v1=' + hmac.new(key, signed, hashlib.sha256).hexdigest()
```

The signed event key, route, method, timestamp and exact body prevent substitution. Authentication is performed before any durable ingress admission, after bounding request intake (compiled API-key authentication, quota, concurrency, deadline and 1 MiB body limit). Unauthenticated traffic can consume bounded intake slots or rate tokens; apply edge limits as well. Freshness is evaluated when the bounded body is verified; the existing processing deadline bounds subsequent lock/preflight, not an already-started durable write. Auth failures return generic 401; missing/invalid idempotency headers or invalid JSON/changed duplicate record return 400; unsupported content type/encoding 415. Existing inactive route, capacity and deadline statuses apply. No request-derived parsing details or secrets are returned.

## Durable replay and retries

A valid, fresh retransmission with the same route and event key, record ID and equivalent parsed JSON payload returns the original `202 {"job_id":...}` even after restart, revision rollout on the same active route, or lost reply. Each attempt must authenticate independently; expired signatures and old rotated credentials cannot retrieve previous results. Fresh tags with the same logical key are expected. Same key with a different record ID or parsed JSON payload is rejected (400); byte-level differences such as JSON whitespace can represent the same logical payload but must be signed as sent. Admission checks existing root under the SDK intake lock; Stasis's durable unique key is the replay record, not a second nonce database or a memory TTL cache. Invalid requests create no job or replay entry. Active revision is checked under the same lock, and the saved root keeps its original revision; no change to pinned execution or egress.

Replay state adds **zero** new rows per request and no in-memory replay table. Existing job retention is required: the original root and unique key must remain in the same ledger. Ordinary admitted jobs remain durable and grow with legitimate distinct events, not with retransmissions; this is not a ledger size cap. Do not prune roots or restore stale backups and expect deduplication to survive. No protection against a trusted signer intentionally issuing a new event key, compromised secret, or duplicate effects at the downstream receiver. 202 is durable admission, not delivery completion; existing at-least-once delivery and idempotency keys apply.

## Compatibility, migration, rollback

No docket or SQLite schema change. HMAC uses the already locked RustCrypto dependency. For migration, stop the old host, preserve its ledger and revision history, provision scoped credentials and proxy, start the new opt-in host with a separate loopback port, and validate isolation before opening HTTPS. Legacy roots remain the deduplication record; first-write-wins unsigned behavior remains unchanged when opt-in is absent. A pre-existing root with a different record/payload rejects the signed retry. No changes to scoped outbound HTTPS, native transport or compiled forwarding policies. For rollback, **close remote proxy ingress first**, stop the host, unset `DISPOSITOR_SIGNED_LISTEN`, remove signing grants and restart the prior compatible binary/configuration against the preserved ledger. Do not route remote traffic to unsigned loopback routes. Preserve pending jobs and old pinned transform/egress grants; no downgrade of newer outbound plan semantics. Reconcile ambiguous effects before restoring any older ledger snapshot.

## Support and verification

| Profile | Boundary |
|---|---|
| Compiled HTTP receiver, signed JSON POST, existing API key policy | Same-host TLS termination; focused real TLS fixture |
| Native v1 webhook / fixture | Same signed adapter, default P03 gates; no additional remote egress claim |
| Compiled outbound HTTPS | Existing separately verified #5 contract; no signature forwarding |
| Management, dynamic desired sets, pollers, native transports | Not exposed/supported by signed ingress |
| OAuth, mTLS, provider-specific formats, public CA deployment, arbitrary proxy or cross-host hop | Not asserted |

Run `cargo test --locked -p dispositord --test signed_ingress -- --nocapture` on Linux with Python 3 and OpenSSL CLI. The fixture submits to genuine TLS termination with controlled credentials, an actual compiled receiver and pinned WASM, a loopback sink and real Stasis ledger. See the exact candidate's Linux recovery and package evidence for the results, not merely this procedure.

Qualified claim (only after exact-head verification): receive HMAC-SHA256 signed JSON webhooks through an operator-controlled HTTPS terminator, with scoped keys and durable idempotent admission. No general third-party webhook compatibility, hardened public edge, exactly-once delivery or production deployment claim.
