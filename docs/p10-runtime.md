# P10 native transport runtime

`dispositord run-keryx PACKAGE DB [management-address] [workers]` accepts one
approved receiver package (existing `docket_yaml` and pinned Grapheme/WASM
`binding`). This is a trusted **literal loopback** profile, not a public or
multi-tenant security boundary. gRPC plaintext and MLLP IP checks are not
client authentication; isolate the host from untrusted local processes.
No remote addressing, DNS, proxies, implicit protocol selection, or HTTP
fallback. Existing HTTP receiver and forwarding configuration still works.

Example docket inside an approved package:

```yaml
name: sample
version: 1.0.0
type: receiver
plugin_location: inert.dll
receiver:
  type: tcp
  native: {profile: mllp, listen: '127.0.0.1:2575', peer_ip: 127.0.0.1, peer_id: lab}
forwarding:
  destinations:
    - name: local-rpc
      type: grpc
      native: {profile: grpc, address: '127.0.0.1:5010'}
      timeout_seconds: 3
```

Native receiver shapes, all under `receiver.native`:

- `type: tcp`, `profile: mllp`: `listen`, exact loopback `peer_ip`, and stable `peer_id`.
- `type: grpc`, `profile: grpc`: `listen` for the [native admission RPC](p10-grpc.md).
- `type: rabbitmq`, `profile: rabbitmq`: `broker`, an existing `queue`, stable
  dedup `namespace`, and `prefetch` (1–32). The host does not provision topology.

Native destination shapes under `forwarding.destinations[].native`:

- `type: tcp`, `profile: mllp`: `address`. The transform output must contain a
  string `hl7` in the adapter's [minimal profile](p10-tcp-mllp.md). P10 replaces
  MSH-10 with the lowercase hex SHA-256 of the retained delivery ID. The peer
  must echo that control ID in its ACK. Invalid payloads reject without dialing.
- `type: grpc`, `profile: grpc`: `address`. The entire transform result is JSON
  in the native unary request, with the delivery ID as event key and record ID.
- `type: rabbitmq`, `profile: rabbitmq`: `broker`, `exchange`, `routing_key`.
  The JSON transform result is published mandatory/persistent with the retained
  delivery ID as `message_id`. Use durable topology and broker ACLs and limits
  as described in [the adapter contract](p10-rabbitmq.md).

A native `broker` is `{address: '127.0.0.1:5672', vhost: '/', credential_ref: lab}`.
Only plaintext loopback AMQP is supported by this daemon profile. The exact
scope is granted by `DISPOSITOR_AMQP_FILE_<UPPERCASE_SHA256>` pointing to an
absolute path to a private file (e.g. `0600` on Unix) containing a JSON object
with `username` and `password`. The digest is over the compact UTF-8 JSON array
`[direction, tenant, integration, resource, address, vhost, credential_ref]`;
`address` is the canonical Rust socket address string. `direction`/`resource`
are `"in"`/`[queue, namespace]` or `"out"`/`[destination_name, exchange, routing_key]`.
Only the non-secret reference and target are retained; each attempt resolves the
host grant again. Retain old grants until old delivery jobs drain.

Startup verifies the package and grants before starting ingress. An invalid
reload leaves the last verified plan active. A successful reload changes the
admission revision before draining the old listener. Same-address replacement
closes the previous socket/backlog and can briefly interrupt availability.
RabbitMQ sessions reconnect with bounded exponential backoff (250 ms to 8 s)
and request a five-second heartbeat. Broker topology/connectivity is checked
by the supervised session, not by the compiler or package activation. SIGINT
and SIGTERM stop ingress and drain in-flight work without clearing the active
revision from SQLite. Use one daemon to own receiver activation per ledger.

A positive ingress response acknowledges known durable SQLite admission (or
replay of that admission), not processing or downstream completion. Stasis
stores the immutable output and destination ID with each delivery, and resolves
that destination against the retained plan hash, never against the current
configuration. An execution claim makes at most one wire attempt. Settlement
is fenced by that claim. A known acceptance succeeds, a definite permanent
rejection dead-letters, and retryable rejection or unknown acceptance retries
within policy with distinct recorded reasons. The default is three attempts;
explicit retry policies retain the existing ceiling of eight. Native timeouts
are 1–5 seconds (the legacy declaration default of 30 maps to 5); RabbitMQ uses
this budget separately for setup, publish/confirm and connection close.

**Duplicates are possible** after a missing ACK/confirm, a crash after remote
acceptance, or lease loss. Retrying preserves the protocol ID and payload but
not exactly-once effects. Downstream consumers must deduplicate where needed.

```sh
export CARGO_TARGET_DIR=/tmp/dispositor-p10-cargo-target
cargo test --locked --offline -j 2 --workspace
cargo clippy --locked --offline -j 2 --workspace --all-targets -- -D warnings
cargo fmt --all -- --check
sh examples/transports/rabbitmq/run.sh
```

Declared native delivery retry policies use the same capped exponential delay as [HTTP forwarding](p04-http-forwarding.md), supplied explicitly to Stasis 0.18.0 so implicit full jitter does not shorten the declared delay. Undeclared native policies and lease recovery retain Stasis backoff.

See [scoped outbound HTTPS](remote-https.md) for the separately opted-in compiled HTTP profile and its exact support boundary; this document describes the original loopback policy.
