# P10 TCP/MLLP — native Dispositor adapter

See [P10 runtime integration](p10-runtime.md) for daemon configuration and durable dispatch.

This is a **native Rust profile, not .NET parity**. The source reference is
[KeryxFlux `8a4caf5cceb332bee4a2a960cc7b37510657372d`](https://github.com/KeryxLabs/KeryxFlux/tree/8a4caf5cceb332bee4a2a960cc7b37510657372d)
(tree `12da8fb3d852bdc27cebb5b6c2ba65afe5d7fd75`). The pinned inventory places TCP
ports and receiver/forwarding configuration in the
[domain](https://github.com/KeryxLabs/KeryxFlux/tree/8a4caf5cceb332bee4a2a960cc7b37510657372d/src/KeryxFlux.Domain)
(including `Models/Dockets/ReceiverConfiguration.cs` and
`Models/Dockets/ForwardingConfiguration.cs`); the concrete transport
[infrastructure](https://github.com/KeryxLabs/KeryxFlux/tree/8a4caf5cceb332bee4a2a960cc7b37510657372d/src/KeryxFlux.Infrastructure)
is HTTP-only. A domain port or settings field is not evidence of a working TCP
listener, sender, or MLLP ACK contract. See the [pinned docket inventory](keryx-docket.md#source-and-inventory)
and [HTTP forwarding inventory](p04-http-forwarding.md) for prior source notes.
No .NET runtime, external fixture, or live service was used for verification.

## Minimal wire profile

- Plain TCP; one HL7 v2 message per `0x0b <body> 0x1c 0x0d` envelope. The body
  is UTF-8 with CR-delimited segments and a final segment CR **inside** the
  envelope. No leading junk, nested start byte, LF/CRLF, NUL, or other ASCII
  control characters in the body. The framing parser handles split start/body/
  terminators and coalesced frames. It does not resynchronize on malformed input.
- The first segment must start with `MSH|^~\&|`. This profile checks nonempty
  MSH-9 (message type), MSH-11 (processing ID), and MSH-12 (version), and an
  MSH-10 matching `[A-Za-z0-9._-]{1,64}`. Inbound data is not an ACK, and no
  second MSH or empty segment is accepted. MSH-15 and MSH-16 must be absent
  or empty (original-mode ACK only). This is envelope/header validation, not
  a clinical or message-specific HL7 validator. Batch envelopes, custom encoding
  characters, character-set conversion, and enhanced acknowledgments are out.
- Replies are a minimal MSH/`MSA|<code>|<MSH-10>` ACK with fixed Dispositor sender,
  UTC timestamp and `2.5.1` header. No payload, incoming sender details, or
  ledger diagnostics are reflected. The sender accepts a framed `ACK` or
  `ACK^…` header followed by MSA (optional trailing `ERR` segments); MSA-2 must
  match exactly. It reads only the first reply; it never scans for a matching
  ACK past a bad or uncorrelated one.

## Receiver admission and bounds

The host supplies an activated, reviewed native `webhook: true` `IntegrationPlan`
without an HTTP receiver policy. Each listener binds a single configured trusted
peer name and exact source IP; the IP check is **not authentication**. Only use
on a protected network/link with the host providing peer isolation, access
control, and any necessary encryption. Never assign tenant, route, peer ID,
revision, or destination from HL7 fields. The adapter does not log records; the
raw HL7 is stored as `{"hl7":"…"}` via the SDK, so the host must protect that
ledger as it would other sensitive payload storage.

Both SDK event key and record ID are `mllp:<peer>:<MSH-10>` (peer name follows
MSH-10's token grammar). The SDK further scopes admission by tenant/integration.
Do not recycle a control ID for a different payload in that scope: the first
accepted record wins, and replay does not replace it. Revision is an admission
fence, not part of event identity. A stale listener cannot admit even a replay;
with the currently active plan, a replay can resolve the original admission
across a revision change. This is Stasis admission deduplication, not a claim
of exactly-once end-to-end delivery.

| Receiver result | Wire action |
| --- | --- |
| SDK reports known admission, including a lookup of an already committed job | Correlated `AA` within the ACK budget. This means **durably admitted**, not transformed, processed, or delivered. |
| SDK capacity or inactive/stale plan | Correlated `AE`; no new job. |
| SDK validation rejection for a correlatable message | Correlated `AR`; no new job. |
| Invalid frame/header, untrusted IP, partial EOF, deadline or uncertain ledger result | Close without ACK. A valid complete frame followed by a disconnect may already have been admitted; retry with the same control ID. |

Defaults are 64 KiB of body, 16 live connection tasks per listener, 128 frames
per connection, 10 s read idle and 30 s work. Configurable bounds: 1 byte–1 MiB body
(in bytes), 1–128 connection tasks, 1–1,024 frames, and positive timeouts up to
300 s. When slots are full no more connections are accepted in userspace; the
OS backlog can still queue connections. Each socket has a fixed 4 KiB read
buffer and one bounded frame in progress. The SDK's separate JSON byte limit
still applies. Processing is sequential within a connection, with at most one
bounded response per frame (under 512 body bytes, plus three framing bytes).
After the frame count cap, the listener closes that socket; pipelined surplus
is not admitted.

Idle is measured while waiting for a read. The work deadline starts when the
start byte is first consumed for that frame and covers frame completion, SDK
pre-admission and ACK output; coalesced unread frames get their own budgets when
processed. The adapter does **not** cancel an SDK write in progress. If the
socket deadline expires first, the adapter withholds the ACK and keeps the
bounded connection slot until the SDK operation finishes. These are Tokio
budgets, not hard real-time bounds on synchronous SQLite or scheduler stalls.
Signal graceful shutdown rather than aborting the serve task: it stops new
accepts/frame reads and waits for in-flight admissions and ACK attempts.

## Outbound attempt and owner wiring

`dispositor_mllp::send_once(SocketAddr, stable_id, hl7, OutboundLimits)` opens
one connection, writes one frame, and reads at most one ACK (512-byte body cap)
under one connect/write/read timeout. The host supplies the reviewed address and
stable token; MSH-10 must equal it. Persist/reconstruct identical bytes and
identity on any owner-controlled retry. If the durable delivery key is not
already an MSH-10 token, the owner can encode it deterministically (for example,
a 64-character SHA-256 hex token of the stable key). No implicit retry, dial
fallback, delivery ledger, or reconnection is provided.

| Outbound evidence | `DeliveryOutcome` |
| --- | --- |
| Correlated `AA` | `Confirmed` (only the remote ACK contract is known) |
| Correlated `AE`, or connect failure/timeout before any write | `RetryableRejection` |
| Correlated `AR`, or local message/identity/limits validation failure | `PermanentRejection` |
| Write failure/timeout after the write is attempted; ACK timeout, EOF, malformed/oversized ACK, mismatched MSA-2 or unsupported ACK code | `Unknown` — the remote side may have acted |

Embedded ingress uses `Receiver::new(sdk.clone(), plan, peer_ip, peer_id,
limits)` and `receiver.serve(listener, shutdown_future)`. Bind the listener on
an explicitly reviewed interface and supervise it. Activate through the same
cloned SDK instance so its intake fence coordinates rollout; replace the
listener binding when the plan changes. Shared declaration/compiler, daemon,
schema and roadmap changes, and durable outbound routing/retry remain owner
work. The supplied webhook fixture's unused HTTP destination is not a TCP
forwarder and is never invoked.

## Verification

The [synthetic fixtures](../examples/transports/mllp/README.md) run in the
crate's `loopback` integration suite. The tests use ephemeral `127.0.0.1` sockets
and temporary SQLite databases, reopening the ledger to inspect committed jobs.
They exercise split/coalesced envelopes, pre-ACK durability without workers,
peer scope and replay, validation and capacity rejections, stale revisions,
a real SQLite insert failure, and an ACK discarded by a loopback relay followed
by replay after restart. Other fixtures cover malformed/partial input, source
filtering, deadlines, connection/response bounds, shutdown, and real outbound
success/rejection/uncertainty against an independent byte-level TCP fixture.

```sh
export CARGO_TARGET_DIR=/tmp/dispositor-p10-cargo-target CARGO_BUILD_JOBS=2
cargo fmt -p dispositor-mllp -- --check
cargo test --locked --offline -p dispositor-mllp -j 2
cargo clippy --locked --offline -p dispositor-mllp --all-targets -j 2 -- -D warnings
```
