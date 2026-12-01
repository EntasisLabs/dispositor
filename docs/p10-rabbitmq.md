# P10 — native RabbitMQ adapter

See [P10 runtime integration](p10-runtime.md) for daemon configuration and durable dispatch.

`dispositor-rabbitmq` is a Rust host adapter for AMQP 0-9-1, not a
verified .NET parity claim. At [KeryxFlux `8a4caf5cceb332bee4a2a960cc7b37510657372d`](https://github.com/KeryxLabs/KeryxFlux/tree/8a4caf5cceb332bee4a2a960cc7b37510657372d):

- `dockets/examples/rabbitmq-consumer.yaml` and
  `src/KeryxFlux.Domain/Models/Dockets/ReceiverConfiguration.cs` show the
  example and configuration model; `src/KeryxFlux.Domain/Ports/IReceiver.cs`
  and `src/KeryxFlux.Domain/Ports/ISender.cs` define ports.
- The concrete infrastructure at that revision is
  `src/KeryxFlux.Infrastructure/Receivers/HttpReceiver.cs` and
  `src/KeryxFlux.Infrastructure/Senders/HttpSender.cs`. No concrete RabbitMQ
  receiver or sender was found there. The adapter's AMQP and SQLite
  semantics are native behavior, not evidence of .NET behavior.

## Ingress contract

The host configures the broker/vhost, an existing queue, a stable dedup
namespace, and an exact compiled native webhook `IntegrationPlan`. The
binding rejects plans with polling or HTTP receiver policies. The host
must trust and authorize the broker/publishers for the queue via topology
and ACLs; message data, routing keys, headers and delivery tags never
choose an integration, revision or tenant. Use separate namespaces for
independent ID domains within an integration; keep a namespace unchanged
across reconnects and revision rollovers. Producers must assign a stable,
unique, non-secret `message_id` (1–128 ASCII letters, digits, `-_.:`) per
logical event and keep its body immutable. Reusing an ID can suppress a
new event; RabbitMQ does not manufacture or deduplicate these IDs.

- Manual ACK with prefetch 1–32 **per consumer**, one SDK admission at a
  time. Body and normalized JSON are capped at 256 KiB before SDK validation
  to leave room for the Stasis typed SQLite row. Set the same or stricter
  broker `max_message_size` to bound buffering *before* client validation.
- `rabbitmq-v1-` plus SHA-256 of `namespace || NUL || message_id` gives
  both the event and idempotency key; the SDK scopes durable dedup within
  the tenant/integration. No delivery tags, secrets, bodies or revision
  hashes enter the key. `Sdk::submit_authorized_receiver` checks the bound
  revision and returns only a known admission or an error. An admission
  (including an existing dedup hit) permits a single-message ACK. It is
  not proof of transform completion or even broker receipt of the ACK.
- Bad IDs, non-JSON, oversized payloads and SDK validation errors are
  rejected without requeue. Configure a dead-letter destination (without
  a route back to the input) if those messages must be retained. Stale
  bindings, capacity, SDK write uncertainty and settlement failures stop
  the dedicated session with no fallback ACK. Closing releases unacked
  messages for redelivery. The supervisor must back off and refresh stale
  bindings, not spin on redelivery during capacity or storage failures.

## Egress contract

`Publisher::publish` sets a caller-supplied stable, non-secret durable
delivery identity as AMQP `message_id`, sends a persistent message (body
up to 1 MiB) on a dedicated confirm channel, and uses mandatory routing.
There is one publish per call, no automatic recovery or retry. Setup and
settlement have separate bounded deadlines. The host owns topology and
uses a Tokio runtime; use encrypted `amqps` with trusted server certificates
for nonlocal brokers. TLS is not exercised by the loopback fixture.

| Settlement | `DeliveryOutcome` | Notes |
|---|---|---|
| ACK with no return | `Confirmed` | Broker confirmation, not end-consumer processing |
| Broker NACK without a return | `RetryableRejection` | A fan-out route can have partially accepted the publish; retry is a host decision and can duplicate delivery |
| Mandatory return / invalid input | `PermanentRejection` | No silent success for a missing binding |
| Setup failure, timeout or disconnect before dispatch | `RetryableRejection` | No publish attempted |
| Disconnect after dispatch begins, confirm timeout or unavailable confirm | `Unknown` | The broker may already have accepted the message; reconcile or apply an explicit duplicate-aware retry policy |

## Disposable verification

From the repo root, run `examples/transports/rabbitmq/run.sh`. It uses a
local Docker socket only, starts the pinned RabbitMQ 4.1.4 image with
synthetic credentials and tmpfs state, maps a dynamic loopback port, and
removes the container and its volumes on exit. Cargo writes only to the
assigned `/tmp/dispositor-p10-cargo-target` (at most two jobs). The fixture
uses synthetic JSON and a temporary Stasis/SQLite ledger; it does not
start an HTTP handler or process the admitted jobs. The broker tests cover:

- Revision fencing, capacity rejection and an actual SQLite trigger-aborted
  insert all leave the original message unacked. Reconnecting after the
  failure redelivers the original, which is admitted once under the active
  revision. Reopening SQLite and redelivering the same ID under a newer
  revision gives the same job ID and no additional job.
- Missing IDs, malformed JSON and SDK size violations do not requeue.
- A confirmed publish preserves the same wire ID on caller-supplied retry;
  a full `reject-publish` queue produces a real NACK, and an absent binding
  produces a real mandatory return. A one-shot loopback relay swallows a
  real confirm or closes the socket at confirm time. Both cases yield
  `Unknown` with exactly one copy on the broker; no response is fabricated.

## Owner wiring still required

Compiler/schema declaration, daemon host configuration and supervision,
production topology (limits, ACLs, dead-lettering and prefetch budget),
and durable Stasis outbound dispatch/settlement are not part of this slice.
The owner must transport the existing durable outbound delivery ID into
`Publisher::publish` and persist the resulting `DeliveryOutcome` with the
existing lease/fence. This adapter alone does not provide exactly-once
delivery, global concurrency limits or a guarantee about fan-out retries.
