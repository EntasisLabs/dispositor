# Scoped outbound HTTPS (compiled HTTP profile)

The default compiled `type: http` is still the literal loopback P04/P05 profile. Opt in **per endpoint** with `type: https` (not just by substituting an HTTPS URL) and an approved credential reference. This changes the retained plan's URL and authentication policy and therefore its revision. The management and webhook listener remain loopback. These settings do not authenticate inbound webhooks; the separate [signed ingress profile](signed-webhooks.md) is opt-in.

```yaml
scheduler:
  cron_expression: '*/5 * * * *'
  server:
    name: orders-source
    type: https
    address: https://orders.example.test/v1/records
    authentication: {type: api_key, secret_env: orders-read}
forwarding:
  destinations:
    - name: billing
      type: https
      url: https://billing.example.test/v1/invoices
      method: POST
      authentication: {type: bearer, credential_ref: billing-write}
```

Use these blocks inside a reviewed P05 compiled poller package (`run-keryx-poller`), or use the forwarding block in a P01/P03 compiled receiver package (`run-keryx`). The existing pinned transform/bundle, tenant binding, durable retry, Stasis keys and bounded source response contracts still apply. `secret_env` is an opaque reference, not an arbitrary environment lookup. No inline credential fields are supported. URL must be its exact canonical HTTPS spelling with explicit path (including `/`), no embedded credentials, query, fragment, whitespace, templates, or normalized-away segments. An explicitly spelled default port is noncanonical; nondefault ports are allowed.

## Grants and rotation

A remote endpoint must have an authentication grant before activation and on every attempt. The same P04/P05 names and secret file contract apply, with **separate** source and forwarding scopes:

```
DISPOSITOR_SOURCE_FILE_<SHA256 of [tenant,integration,exact_source_url,scheme,credential_ref]>
DISPOSITOR_EGRESS_FILE_<SHA256 of [tenant,integration,destination_name,exact_destination_url,scheme,credential_ref]>
```

Uppercase hex digest of compact UTF-8 JSON (no newline), as in [P05](p05-scheduled-http-polling.md) and [P04](p04-http-forwarding.md). For example, compute the identifier, **not** a credential:

```python
import hashlib, json
scope = ['fixture','orders','billing','https://billing.example.test/v1/invoices','bearer','billing-write']
print('DISPOSITOR_EGRESS_FILE_' + hashlib.sha256(json.dumps(scope, separators=(',', ':'), ensure_ascii=False).encode()).hexdigest().upper())
```

The operator sets that environment variable to the absolute path of a private regular file in a trusted operator directory (0600 on Unix, at most 4096 bytes with optional final LF). The fixed headers are `X-API-Key` and `Authorization: Bearer …`; values must satisfy existing P04 grammar. The scope hashes are identifiers, not secret hashes. The file is read afresh for each tracked attempt. Atomic file replacement rotates the value without changing the plan. Changing endpoint, auth scheme, integration, tenant or reference requires a separate grant. A remote bearer 401 is retryable (within the configured/default Stasis budget); no challenge replay or OAuth exchange. API key 401/403 is permanent; a new valid key applies to future attempts, not already exhausted jobs.

TLS uses reqwest/rustls normal server certificate chain and name validation, with built-in trust roots by default. For a private PKI, set the **same exact grant name suffixed `_CA`** to an absolute path to a trusted PEM CA bundle (max 64 KiB). This replaces built-in roots only for that scoped remote request, not for any other HTTP client or endpoint. Invalid/unreadable roots fail pre-send; do not expose CA files or directories to untrusted writers. No certificate verification disable switch. TLS verification failure cannot transmit HTTP credentials and spends a tracked retry without raw TLS details in errors. There is no ambient proxy, redirect, HTTP downgrade or library-driven retry for the scoped profile. Redirect status is terminal, even on the same origin.

## Supported combinations and limitations

| Profile | HTTP method | Credentials | Scope |
|---|---|---|---|
| Compiled receiver ingress P03 | POST loopback | Existing P03 policy | Unchanged; not signed ingress |
| Compiled forwarding P04, `type: http` | POST/PUT/PATCH | None/API key/bearer | Literal loopback HTTP, unchanged |
| Compiled forwarding P04, `type: https` | POST/PUT/PATCH | Required API key or bearer | Exact approved canonical HTTPS endpoint |
| Compiled single source P05/P06 `type: https` | GET | Required API key or bearer | Exact approved HTTPS origin and path; no path templates |
| HTTPS poll pagination | GET | Same scoped source grant | No pagination, query offset/page, cursor, Link-header (same exact origin and path only) |
| HTTPS poll P07/P08/P09 combinations | — | — | Remote source matrix, date-window, enrichment, path pagination rejected |
| Native v1 HTTP docket (including destination mappings/demo) | Existing behavior | No scoped auth policy | Legacy HTTP/HTTPS URL behavior unchanged; not claimed as scoped profile |
| P10 native TCP/MLLP, AMQP, gRPC | Existing behavior | Existing native policies | Literal-loopback only; no remote extension |

The declaration binds an exact endpoint; the separately supplied scoped operator credential is its approval. Query pagination may change query values only; Link references are validated before staging and after restore, and the request is checked again before attaching auth. No arbitrary headers, Basic auth, OAuth token acquisition/refresh, implicit signed ingress, mTLS, generic proxy or arbitrary remote protocol support. No external service compatibility claim is implied. HTTPS forwarding can coexist with an otherwise supported compiled HTTP loopback source/receiver; remote source can also use local forwarding. Native P10 ingress/egress behavior is unchanged.

## Threat model

The operator, local host, package/bundle publisher, credential directory, trust anchors, resolver, network policy and approved remote service are trusted. Untrusted inbound records and guest outputs cannot select endpoints or auth headers. HTTPS validates the remote name; it is not an IP allowlist, DNS pinning, DNS-rebinding defense against a compromised operator-approved name, revocation service, or a substitute for network segmentation. An operator may explicitly approve private IPs, including fixture loopback; use firewall/network policies to constrain egress. A malicious approved service already receives the credential and could put it into its own data or query continuation; arbitrary business payloads/checkpoints are durable data, not a secret channel. Never embed auth values in source records, cursor/Link values, headers, URLs, refs, logs, or transform output. The runtime keeps granted values out of serialized config, ledger, inspection and ordinary errors; response error bodies and raw transport errors are not retained. Restrict access to ledger/backups and process memory; this is not a hardened sandbox, secret manager, memory zeroization or multi-tenant isolation guarantee. The process environment holds file paths, not values. Keep trusted directories private and use atomic file replacement.

## Recovery and rollback

No schema or dependency changes. Legacy plan serialization is preserved; scope changes affect revision because the endpoint and policy are retained. Existing pending jobs keep their pinned plan and resolve the exact grant on each attempt, including restart. Retain old grants until old work drains, unless intentionally revoking access. Retrying a send after ambiguous acknowledgment may duplicate external effects; the destination should deduplicate stable idempotency keys. Roll back only after remote jobs are drained or explicitly fenced and remote packages removed: an earlier binary cannot execute these compiled remote plans safely. Preserve the ledger and revision history and restore the old executable/configuration; do not reinterpret pending remote work as loopback.

## Verification

On Linux with Python 3 and OpenSSL CLI, run `cargo test --locked -p dispositord --test p01_receiver scoped_remote_https_poll_and_delivery -- --nocapture`. The disposable fixture generates a CA and TLS server certificate, uses synthetic keys, separate out-of-scope TLS receiver and no network services beyond loopback. Run the exact candidate's [Linux recovery baseline](linux-recovery-baseline.md) for broader regression coverage. This procedure is not a passing report; see the candidate PR's actual evidence.

The controlled end-to-end TLS fixture exercises this specific matrix through the compiled poller, pinned WASM, durable ledger and real HTTP endpoints (not a mock HTTP client):

| Source GET authentication | Source pagination | Destination POST authentication | Rotation scenario |
|---|---|---|---|
| API key | Two-page Link-header | Bearer | Source file replaced for a subsequent independent poll; destination 401, durable retry, restart and atomic replacement preserve delivery keys and payloads |
| Bearer | Two-page Link-header | API key | Source file replaced for a subsequent independent poll; destination 401 is permanently rejected, then a fresh independent poll uses the replacement destination key |

Both rows check correct headers and absence of the other auth header, denied source URL and destination name grants before ledger creation, proxy bypass, cross-origin and same-origin different-path pagination denial, source/destination redirect denial, and source TLS rejection for an untrusted CA, wrong certificate name and expired leaf. The test checks synthetic secret absence from inspected status, host logs and SQLite files. The matrix does not assert that every scheme pairing, PUT/PATCH, receiver-to-remote forwarding, non-Link pagination, destination-specific invalid certificate case, public CA or external service has been exercised over TLS. Source and API-key destination replacement scenarios use fresh ledgers, not recovery of exhausted jobs. The supported profile and threat model above are unchanged.
