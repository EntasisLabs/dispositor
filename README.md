# Dispositor

**Move records between systems without writing a new service for every integration.** Dispositor is a self-hosted runtime that receives webhooks or polls APIs, maps records into the shape a destination expects, and tracks delivery to each destination separately.

Say your storefront sends an order webhook. You want the billing system to get the order and the warehouse to get a copy. If the warehouse is temporarily unavailable, its delivery can retry without resending the order to billing. You can inspect both outcomes from the same run. If the storefront only offers a pull API, you can poll it on a schedule instead.

```text
Webhook or scheduled pull → map records → deliver to one or more destinations
```

You describe the source, transform, and destinations in a YAML file called a **docket**. You supply the mapping logic; Dispositor handles scheduling, network I/O, and job state. Run it as a standalone service (`dispositord`) or embed it in a Rust application. No hosted control plane or AI service is required.

## 0.2.0 — Reliability & Deterministic Simulation

The 0.2.0 release is in preparation; see the [release notes](docs/release-0.2.0.md)
and [reliability lab](docs/simulation-lab.md). Download the currently published
version from [GitHub Releases](https://github.com/EntasisLabs/dispositor/releases).

## Try it locally

Start with the **[Examples guide](examples/README.md)**. The [HTTP fan-out walkthrough](examples/README.md#1-send-one-webhook-to-two-destinations) sends a synthetic order to two local destinations and shows how to verify admission, an independent retry, and the bodies the destinations actually received.

Then read the **[Grapheme order mappings](examples/grapheme-orders/README.md)**: see the actual `.gr` source that turns one order into two different JSON payloads for billing and fulfillment.

## What you can build

| If you need to… | Dispositor supports… |
| --- | --- |
| Take an event in and send it to several services | [HTTP webhook receivers](docs/p03-http-receiver.md) and [HTTP forwarding](docs/p04-http-forwarding.md), with a separate delivery outcome for each destination. |
| Pull from an API or catch up on older records | [Scheduled HTTP polling](docs/p05-scheduled-http-polling.md), [bounded pagination](docs/p06-http-pagination.md), [configured tenant and endpoint combinations](docs/p07-tenant-endpoint.md), and [date-window backfills](docs/p08-date-windows-backfill.md) separate from live polling. |
| Reshape records or look up missing details | [Version-pinned Grapheme/WebAssembly transforms](docs/p02-portable-bundle.md). Supported polling configurations can also make [one configured local HTTP lookup per record](docs/p09-multi-step-enrichment.md) before final mapping. |
| Connect a broker, an MLLP interface, or a gRPC service | [RabbitMQ](docs/p10-rabbitmq.md), [TCP/MLLP](docs/p10-tcp-mllp.md), and [unary gRPC](docs/p10-grpc.md) for intake and delivery under the daemon’s [native transport profiles](docs/p10-runtime.md). |
| Roll out a change without switching the rules mid-run | [Validate and activate a complete configuration set](docs/declarative-lifecycle.md). Previously accepted work keeps its original configuration and mapping version; you can let old work finish or cancel it. To roll back the active configuration, publish a prior set again. |
| Figure out what failed and decide what to do next | [Local operator commands](docs/p12-operator-tools.md) show runs, attempts, and dead letters (jobs left for operator review after failure). With exclusive offline access, you can cancel a job, resume eligible failed work, or deliberately replay a webhook against a specific revision. |

## What to know before deploying

- **Durable does not mean exactly once.** Jobs and retries are stored in local SQLite by [Stasis](https://github.com/EntasisLabs/stasis). A destination may accept a request even if Dispositor never gets the response. Use downstream deduplication where applicable and check the recipient before replaying. Canceling a job cannot undo a send.
- **One runtime owns each database.** This is not a distributed control plane. The daemon’s management interface and native transport profiles are designed for trusted loopback use, not as authenticated public endpoints.
- **Only load transforms you trust.** The [Grapheme](https://github.com/EntasisLabs/grapheme) bundle pin identifies exactly which transform runs; it is not a safety guarantee. The current WebAssembly profile is not a sandbox for untrusted code.

## Where to go next

- **Configure an integration:** Start with the [examples guide](examples/README.md) and read the [docket reference](docs/keryx-docket.md). It distinguishes what the KeryxFlux-compatible syntax can express from what Dispositor can execute. Dispositor does not load CLR plugins or provide full KeryxFlux runtime parity.
- **Run your own mapping or embed the runtime:** See the [execution guide](docs/execution.md) for bundle setup, the standalone daemon, and the Rust SDK.
- **Roll out changes or investigate failures:** See the [configuration rollout guide](docs/declarative-lifecycle.md) and the [operator guide](docs/p12-operator-tools.md).
- **Work on Dispositor:** The workspace contains `dispositor-core` (configuration and plans), `dispositor` (SDK and HTTP runtime), `dispositord` (daemon and CLI), `dispositor-grapheme` (transform bridge), and protocol adapter crates. See the [verification notes](docs/combined-verification.md) for test commands. RabbitMQ broker tests need a disposable broker and aren’t part of the offline workspace run.

See [the packaged orders demo](docs/orders-demo.md) for the one-command local proof and candidate installation.

For owner setup, native archives, Docker and the download-site manifest contract, see [official distribution](docs/distribution.md). Releases are explicitly opt-in.
