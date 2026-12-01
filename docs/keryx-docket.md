# KeryxFlux docket declaration reference

The Rust types in `dispositor_core::keryx` are the authoritative declaration contract. The [generated JSON Schema](schema/keryx-docket.schema.json) describes its canonical shape; the semantic checks and precedence below supplement the schema. This is **not** the M1 executable dialect (`examples/native-http.yaml`), nor a claim that KeryxFlux runtime features are implemented in Dispositor.

## Use it

```sh
cargo run --locked -p dispositord -- docket inspect examples/keryx/matrix.yaml
cargo run --locked -p dispositord -- docket validate examples/keryx/matrix.yaml
cargo run --locked -p dispositord -- docket compile examples/keryx/matrix.yaml
cargo run --locked -p dispositord -- docket preview examples/keryx/matrix.yaml 2025-03-09T07:00:00Z
cargo run --locked -p dispositord -- docket schema
```

- `inspect` reads one UTF-8 YAML mapping and prints typed JSON with defaults. It does not check cross-field invariants. `validate` checks those invariants and all active-pair expansion constraints; invalid input exits nonzero. `compile` validates and prints a declaration plan.
- `preview` renders template-bearing address and destination URL fields. Omit the time to keep date variables symbolic. Explicit time is RFC 3339 (offset required); no implicit current time.
- These subcommands do not open a ledger, a plugin or credential store, or connect to endpoints. `inspect` and `compile` reproduce declarations, including literal header or token values; do not log their output if a docket contains secrets. Error messages do not quote source values.
- `docket schema` emits the structural snapshot. To regenerate it, redirect that command to `docs/schema/keryx-docket.schema.json`; the CLI test checks the snapshot. YAML scalar fields typed as strings (including option maps) use the scalar spelling where YAML accepts it: for JSON Schema tooling, quote string values explicitly. The schema does not validate escape grammar, duplicates, links across objects or effective values.

## Source and inventory

The inspected clone on `linux-mini`, `$HOME/entasis-labs/flux/KeryxFlux`, was at `8a4caf5cceb332bee4a2a960cc7b37510657372d` and reported `origin = git@github.com:KeryxLabs/KeryxFlux.git`. The baseline Dispositor README linked `https://github.com/EntasisLabs/KeryxFlux`. **These are observed and historical names respectively; this port does not assert they are aliases.** Source references in this document refer to the pinned tree only.

| Upstream area | Files or paths reviewed | How the port uses them |
|---|---|---|
| Discovery and loading | `Application/FileSystem/Loader.cs`, `DocketMonitor.cs`, `Services/DocketManager.cs`; `Domain/Models/Docket{,Info,Path}.cs` | Port `LoadDocket` shape and `Docket.IsValid` essentials, not discovery, hot reload or assembly inspection. `LoadDocket` ignores unmatched properties while the directory loader doesn't. Rust rejects unknown keys except the explicit example drift listed below. |
| Models | `Domain/Models/Dockets/{DocketType,ReceiverConfiguration,PollerConfiguration,ForwardingConfiguration,TelemetryConfiguration,DateVariableConfiguration,TenantConfiguration,EndpointConfiguration,TenantEndpointOverride,MultiTenantConfiguration}.cs` | All modeled declaration keys are represented. Host metadata and derivative C# properties are not input keys. |
| Validation | `Docket.IsValid`, `Cli/Commands/ValidateCommand.cs`, `Domain/Utilities/DateTemplateResolver.cs` | Receiver-vs-poller validation follows the domain model, not the CLI's unconditional scheduler check. Rust also rejects ambiguous IDs, invalid option/date/schedule syntax and unusable numeric bounds. |
| Expansion and scheduling | `Application/Services/MultiTenantExpansionService.cs`, `Application/Jobs/{JobRegistrationService,TenantEndpointPollJob}.cs`, `Cli/Commands/PreviewCommand.cs` | Expansion follows the service; preview's matrix `base_url` and date layers supplement it. The compiler retains schedule and matrix settings; the [P07 profile](p07-tenant-endpoint.md) lowers only its explicit executable subset. |
| Templates | `PathTemplateResolver.cs`, `DateTemplateResolver.cs`, `PreviewCommand.cs`, `Application/Handlers/ProcessMultiStepCommandHandler.cs`; `dockets/DATE_VARIABLES_QUICK_REFERENCE.md`; `tests/KeryxFlux.Domain.Tests/Utilities/*TemplateResolverTests.cs` | Static paths, date precedence and explicit-time preview; the pinned runtime handler is not proof that every preview feature was wired into live execution. |
| Pagination | `Domain/Pagination/{OffsetLimit,CursorPagination,LinkHeader}Options.cs`, corresponding strategies, `Application/Services/PaginationOrchestrator.cs`, `tests/KeryxFlux.Domain.Tests/Integration/PathBasedPaginationIntegrationTests.cs` | Keep declared strategy/options, constructor defaults, and paths' deferred placeholders. Do not execute requests or translate cursor/offset/link metadata. |
| Examples | `dockets/examples/{http-receiver,rabbitmq-consumer,poller}.yaml`, `dockets/examples/date-variables/01`–`08`, `examples/dockets/{advanced-config-example,e2e-pagination-test,multi-tenant-healthsystem,pagination-*,sample-receiver}.yaml`, `src/KeryxFlux.Host/dockets/sample-receiver.yaml` | See example status and source-derived conformance below. Paths in this inventory are below `src/KeryxFlux.*` unless stated otherwise. |

## Field and semantics coverage matrix

Unmarked optional fields have no default (`null` in typed JSON). Numbers are nonnegative; ports are 1–65535 if present. Lists retain YAML order; structured objects reject unknown keys. The three map types (`configuration`/`base_configuration`, `options`, `headers`) are open string maps. Case-folded duplicates within one such map are invalid. The field names in this table are YAML names.

| Scope | Fields and defaults | Compiled / validated semantics | Test evidence |
|---|---|---|---|
| Docket | `name`, `version`, `type`, `plugin_location`, `receiver`, `scheduler`, `forwarding`, `telemetry`, `configuration`, `date_variables`, `base_configuration`, `tenants`, `endpoints`, `overrides`, `multi_tenant` | Nonblank name and plugin declaration; SemVer; `receiver` or `poller` with its respective block required. Lowercase, title-case and uppercase type spellings accepted. Nonempty forwarding. Everything retained in `docket`, including inactive branches. | Receiver, invalid-input, matrix and canonical-revision tests. |
| Receiver | `type`, `endpoint`, `queue_or_topic`, `port`, `authentication`, `rate_limiting`, `processing` | Nonblank transport kind; endpoint may be templated, queue/topic and port preserved even if M1 can't use them. No protocol is bound. | Receiver and RabbitMQ tests. |
| Receiver policy | `rate_limiting.{enabled=false,requests_per_minute=0,burst_size=0}`; `processing.{mode=async,timeout_seconds=30,max_concurrent=10}` | Defaults apply only when the block is present. Processing timeout and concurrency positive. Rate-limit zeros retain constructor defaults. | Receiver defaults. |
| Authentication (receiver/server) | `type`, `header`, `secret_env`, `token_url`, `client_id_env`, `client_secret_env` | Kind is open and nonblank (e.g. `api_key`, `oauth2`, `basic`, `none`, `bearer`). No environment lookup, credential completeness check, or HTTP authentication. | Receiver and matrix. |
| Scheduler and server | `scheduler.{cron_expression,queue=default,server,pagination}`; `server.{name,address,type=http,authentication,timeout_seconds=30}` | Five fields or six with leading seconds accepted for syntax checking (including weekday 0 or 7 for Sunday); value retained unchanged. Not a promise of Cronos extended syntax or scheduler parity. Server required for single pollers; matrix may provide `base_url` instead. Server kind open (e.g. `sftp`, `database`). Server timeout positive. | Matrix cron/queue; date preview and invalid cron. |
| Pagination | `strategy`, `page_size=100`, `max_pages=0`, `options` | Nonblank strategy, positive page size, zero pages = unlimited declaration. Constructor option defaults below; known offset-limit boolean options validate. Raw block and effective options retained. | Matrix, page/date and invalid-input tests. |
| Forwarding | `destinations=[]`; destination `name`, `type`, `url`, `method`, `headers`, `bootstrap_servers`, `connection_env`, `exchange`, `topic`, `partition_key`, `host`, `port`, `timeout_seconds=30`, `retry_policy` | At least one, names nonblank/unique ignoring case, kind nonblank, HTTP(S) URL declaration nonblank, positive timeout. No URI/network validation or HTTP default method materialization; templates and transport-specific options survive. | HTTP/Kafka receiver, matrix RabbitMQ/override. |
| Retry | `max_attempts=3`, `backoff_strategy=exponential`, `initial_delay_seconds=1`, `max_delay_seconds=60` | Positive attempts; initial delay ≤ maximum; keep strategy (e.g. exponential, linear, constant). No retry execution. | Receiver defaults and example drift. |
| Telemetry | `trace_requests=true`, `log_level=Information`, `metrics=[]` | Retained metadata; not a telemetry pipeline. | Receiver defaults and CLI inspection. |
| Tenant | `tenant_id`, `display_name`, `configuration`, `date_variables`, `cron_expression`, `enabled=true` | Unique nonblank IDs ignoring case; disabled tenants not expanded; schedule and layered values below. | Matrix and invalid-input tests. |
| Endpoint | `endpoint_id`, `display_name`, `configuration`, `date_variables`, `pagination`, `enabled=true` | Unique nonblank IDs ignoring case; disabled endpoints not expanded; endpoint date/pagination layers below. | Matrix and invalid-input tests. |
| Pair override | `tenant_id`, `endpoint_id`, `enabled`, `configuration`, `pagination`, `cron_expression`, `forwarding` | Must reference an existing pair ignoring case; only one override per pair; false skips; true cannot re-enable a disabled parent. | Matrix and invalid-input tests. |
| Matrix policy | `max_parallel_jobs=10`, `fail_fast=false`, `job_start_delay_ms=0` | Zero parallelism means unlimited in the declaration. Policy defaults materialize in `matrix_execution` for matrix pollers only. No jobs start. | Matrix settings and absence in single mode. |
| Dates | `name`, `offset_expression=0`, `format=yyyy-MM-dd'T'HH:mm:ss'Z'`, `timezone=UTC`, `description` | Nonblank, case-insensitively unique names per layer; validate offsets and formatting, UTC fallback for unknown zones. See timing semantics below. | Date compatibility, matrix, date/path and invalid-input tests. |

### Expansion and precedence

Single dockets produce one job, using `configuration` and root `date_variables`. For pollers, address comes from `scheduler.server.address`. A matrix requires both nonempty lists and a poller. Traverse declaration order with tenant outermost, endpoint innermost. Apply the enabled rules before job creation. An entirely disabled matrix yields zero jobs; unexpanded declarations are retained. Use the structured `(tenant_id, endpoint_id)` as identity; `upstream_job_id` is the upstream concatenation and not guaranteed collision-free.

| Effective value | Last-wins precedence / rule |
|---|---|
| Static configuration | `base_configuration` → tenant → endpoint → pair override. Root `configuration` is not a matrix layer. Inject `tenant_id`/`endpoint_id` and any nonempty display names last. |
| Dates | Root → tenant → endpoint by case-folded name; no date field for a pair override in the source model. Endpoint dates are modeled upstream but not merged by the pinned preview; Rust includes them explicitly. |
| Cron | Scheduler → tenant → pair override. Default queue is `default`; no per-pair queue declaration. |
| Address | `scheduler.server.address` → effective matrix `base_url` if present. Preserve the server declaration (including auth) separately from the effective address template. |
| Pagination | Example root fallback → scheduler → endpoint → pair override. Full blocks replace, including a pair block with strategy supplied. A strategy-less pair block is a patch against the inherited one (explicit values replace, including the options map); error if no base. This makes the upstream health-system example's partial override unambiguous. |
| Forwarding | Root → pair override, replacing the entire block. |

### Pagination declaration and templates

`offset-limit` defaults: response names `page_field_name=page`, `page_size_field_name=size`, `total_pages_field_name=total_pages`, `total_count_field_name=total`, `offset_field_name=offset`; query names `page_query_param=page`, `page_size_query_param=size`, `offset_query_param=offset`, `limit_query_param=limit`; flags `zero_based_pages=false`, `use_path_parameters=false`; path placeholders `page_path_placeholder=page`, `page_size_path_placeholder=size`, `offset_path_placeholder=offset`, `limit_path_placeholder=limit`. `cursor` defaults: `paging_object_path=""`, `next_cursor_field_name=next`, `has_more_field_name=has_more`, `page_size_field_name=size`, `cursor_query_param=cursor`. `link-header`: `link_header_name=Link`. Apply declared options after those defaults. The C# orchestrator registered default instances; this compiler's effective options are **not** a claim that upstream bound these options from YAML.

Preview supports `{key}` and `{{key}}`, case-insensitively, with no URL encoding. Dates beat static values; explicit path paging slots beat both. `offset-limit` with `use_path_parameters=true` reserves the configured slots in the source address. `page-based` is example-only and is not an alias for `offset-limit`; `page_in_path` reserves its page name and `page_size`. Missing keys, static cycles, deferred slots and unavailable date values remain symbolic and are listed in `unresolved`. Static values may nest; resolution is deterministic and bounded rather than dependent on C# dictionary insertion order. `${ENV}` is left intact and never read from the environment. No templates are inferred in auth, headers, or other arbitrary fields.

Date preview applies a signed duration to the supplied instant *then* converts timezone. `0` or blank = no offset; unit strings use `[+-]digits[yMdhms]` with weeks not supported, month = 30 days and year = 365 days. `unix` and `unix_ms` are case-insensitive and measured from UTC. Other formats use invariant .NET-style calendar/fraction/offset tokens, standard DateTimeOffset specifiers, quoted literals and escapes; fractional precision ≤ seven digits. The pinned implementation delegates to .NET, so platform historical timezone rules and obscure formatter edge cases are not claimed identical. The port bundles IANA timezone rules via `chrono-tz`, accepts IANA IDs and maps Windows names through Unicode CLDR release-47 `common/supplemental/windowsZones.xml`, territory `001` (source SHA-256 `39714d7a5a276508aeca2289a490dddb8424dea0063f3f5fbc8bd8520dcbfcba`; [Unicode license](licenses/unicode-cldr.txt)). Unknown IDs fall back to UTC. No system tzdb, locale or clock feeds compilation.

### Example drift and migration policy

| Difference | Disposition |
|---|---|
| Root `pagination` in date examples 01, 02, 04, 05, 07 | Accepted typed fallback without overriding modeled scheduler pagination. |
| `page_in_path`, `page_param`, `offset_param`, `limit_param`, `start_page` | Retained as nested pagination example keys or raw option names. Only example `page-based` reserves its configured path slots; no pagination transport is executed. |
| `authentication.token`, `authentication.scope`, retry `backoff`, telemetry `enabled`/`trace_headers`, RabbitMQ receiver `connection_env`, `queue`, `consumer.{prefetch_count,auto_ack,exclusive}`, processing `retry_on_failure`, `max_retries`, `dead_letter_exchange`, destination `routing_key`/`persistent`, and `error_handling.{on_failure,dead_letter_queue,alert_webhook}` | Typed compatibility fields; retained independently, not aliases for different modeled fields and not proof of upstream support. Legacy scheduler `timezone`, `timeout_seconds`, `enabled` are likewise declaration-only. |
| Old `dockets/examples/poller.yaml` uses top-level `server_information` and endpoint `name/path/is_cached/cached_property/max_attempts/template_arguments` | Not the pinned `Docket` class's dialect. Reader rejects it with a migration diagnostic instead of silently ignoring data. Move server fields under `scheduler.server`, translate endpoint paths to `address` or matrix `configuration.base_url`, migrate date arguments explicitly and decide cache/retry behavior during execution planning. No lossless automatic conversion. |
| Byte `0xD7` in comments of date examples 03 and 08 and `e2e-pagination-test.yaml` | Raw files are not UTF-8. Transcode them before reading. Port fixtures are UTF-8; no silent lossy decoding. |

Source-grounded fixtures (adapted, with inert URLs/credentials): `examples/keryx/http-receiver.yaml` from the HTTP example, `matrix.yaml` from the health-system and dates 06/08 examples, and `crates/dispositor-core/tests/fixtures/{preview-date,legacy-poller,rabbitmq}.yaml` from date, obsolete poller and RabbitMQ examples. `keryx_conformance.rs` checks model defaults, declaration retention, precedence, date math, static and deferred templates, validation, and revision stability. `keryx_cli.rs` checks read-only behavior, schema drift, explicit M1 rejection and regressions of the legacy CLI. These are source-derived expectations, not a claim that the .NET test suite ran.

## Plan format, CLR boundary and runtime backlog

`dispositor.keryx.v1` plan retains the typed docket, a CLR plugin declaration (`executable: false`), optional matrix settings, and ordered effective jobs. The `sha256:` revision hashes compact serde JSON of those versioned fields before adding the revision field. Comments, ordering of map entries and spelling of supported docket type case variants do not change the revision; changing retained values or ordered lists does. Time-dependent previews do not mutate it. The reader caps YAML at 256 KiB, and expansion caps at 4,096 candidate pairs and 16 MiB of compact expanded job JSON. Individual and aggregate preview expansions are bounded.

`plugin_location` is a **declaration only**. There is no DLL loading, inferred entrypoint, or DLL-to-WASM translation. [P01](p01-receiver.md) separately binds a small compiled receiver subset to M1 with an explicit, reviewed Grapheme/WASM binding. The declaration plan is still not itself executable; the compiler and its subcommands remain read-only.

| Runtime slice | Work still needed |
|---|---|
| Capability negotiation / binding | Expand beyond the P01 single receiver subset. Preserve tuple identity, tenant isolation and replay when lowering additional capabilities. |
| HTTP ingress and auth | Bind receiver routes, processing policy and rate limits; resolve environment references at runtime under policy; implement authentication and retry/dead-letter behavior separately. |
| Scheduler and pagination | P05–P07 cover the bounded loopback HTTP profile. Remaining: dynamic/date templates, additional schedule dialects/queues, cross-process fair admission under saturation, and non-profile pagination. |
| Forwarding | Bind methods, headers, timeouts, retry/backoff and idempotency; then add opt-in Kafka, RabbitMQ, SFTP/database or other transport capabilities with their own admission checks. |
| Telemetry | Map configured trace and metric policies to redacted runtime instrumentation. Never emit secrets or unreviewed headers. |

P01 lowers into the pre-existing M1 executable dialect. It adds no transport, authentication, or second plugin runtime.

The [P04 compiled HTTP forwarding profile](p04-http-forwarding.md) defines a narrow executable subset and a Dispositor-native destination `authentication` reference (not KeryxFlux egress auth). The declaration compiler does not resolve egress grants.

[P05 scheduled HTTP polling](p05-scheduled-http-polling.md) binds one static HTTP source to Stasis, with a UTC cron subset, scoped source credentials, and a fenced record handoff. The remaining scheduler and pagination backlog above is broader than that profile.
[P07 tenant × endpoint execution](p07-tenant-endpoint.md) lowers an explicitly reviewed set of compiled pairs to Stasis, with pair-scoped grants, revision-pinned execution, and bounded single-host concurrency.
