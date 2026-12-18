# P12: local operator tools with P11 lifecycle

This is the local operator surface for a legacy single docket or a [P11 managed desired set](declarative-lifecycle.md). Stasis is the execution ledger and the only authority for job transitions; there is no second job catalog or direct SQL mutation of Stasis jobs. A retained plan is evidence of **what ran**, not permission to admit new work.

## Inspect and triage

```sh
dispositord ops inspect DB --limit 50
dispositord ops inspect DB --run RUN --limit 50 --after LAST_JOB_ID
dispositord ops dead-letters DB --limit 50
```

`next_after` is the cursor for the same query (omit it on the first page). `inspect DB` and the daemon's existing loopback `GET /inspect` return the default first page. The SDK exposes `inspect_ops(InspectionQuery)`. Pages are ordered by job ID, capped at 512 jobs, with at most 8 attempt outcomes per job; `completed_attempts` counts all retained attempts and `outcomes_truncated` flags the cap. `states_on_page` is a summary of the returned jobs, not a fleet metric. The active-plan list has a separate bound and truncation flag. This is a best-effort view while workers run; there is no cross-store snapshot. Stasis at the pinned revision returns whole state/attempt lists (even for a small page), so the **output and attempt lookups** are bounded, not ledger scan cost. A Stasis cursor/indexed listing API is needed before offering high-volume dashboards.

| Field | Meaning |
| --- | --- |
| `docket`, `revision` | Configured tenant/integration read from the verified retained plan, joined by the typed job's SHA-256 revision (not by the active plan). |
| `revision_lifecycle`, `resume_blocked_by_cancel` | `active`, `draining` (retained, managed, not active or canceled), `canceled`, or `inactive` (legacy); absent/null for unattributed work. A dead letter can remain cancellation-fenced even if the revision is active again. This flag does not certify other resume preconditions. |
| `id`, `causation`, `correlation` | Ledger job ID, parent/source/revision/schedule link, and the persisted Stasis correlation. Direct and staged job IDs are `dsp-<digest>`; scheduled occurrence IDs are `dispositor:<revision>-<sequence>`. The scheduler correlation identifies the schedule, **not** one occurrence. |
| `run` | Effective Dispositor run ID: webhook root, date-start/occurrence job ID, or effective page-root ID from the work. A delayed matrix start reports the deterministic page-root run ID; use that field for `--run`. |
| `record` | Stable derived handle for `(revision, run, record)` shared by record/enrichment/deliveries; not the raw business ID. The handle is for correlation, not an anonymity guarantee. |
| `destination` | Reviewed destination label on the retained plan; use the delivery `id` to identify the particular send. No endpoint address is exposed. |

The view survives reopen and removal while Stasis jobs and retained plans remain. Unknown work metadata cannot authorize commands. Normal operator output contains bounded curated identifiers and static diagnostics (unknown errors become `unclassified failure`), not payloads, request keys, raw record IDs, downstream errors/bodies, credential references, URLs, or lease owners. Treat configured tenant, integration and destination labels as public operational identifiers, never secrets. The DB itself is trusted and contains input and internal execution data: restrict file access and do not share dumps. The opt-in [local live management v1](live-operator.md) surface offers scoped inspection and exact delivery resume only. The default daemon surface has no mutation endpoint.

For a dead letter, inspect its **run**, identify the exact revision and failed stage, and look at `error`, state, attempts and the destination label. Check the recipient before retrying `delivery unknown outcome; remote acceptance possible`; `unclassified failure` is not evidence that no send happened.

## Local mutations

Stop all hosts and ensure no old binaries, raw Stasis clients, or external writers are using the DB. `--offline` asserts this; a separate process lock also rejects another cooperating SDK owner. The lock is held by the owning SDK and its clones on a sidecar beside the canonical SQLite file (`.dispositor-owner.lock` suffix); do not move, replace, or unlink the database or lock file while open. Use a trusted local filesystem with working advisory locks, not a shared volume/URI, hard-linked database, or split ownership. The CLI only operates on existing DB files and does not execute workers. Inspection-only handles can coexist with the owner but can initialize schema on open; they are not a read-only filesystem mode. These offline commands do not use the opt-in live management endpoints; stop the owner first. Legacy multi-docket/matrix registries have no explicit retirement policy and do not support mutations; the P11 managed set does.

```sh
dispositord ops cancel DB JOB --offline
dispositord ops resume DB JOB REVISION INCARNATION CYCLE --offline --ack-duplicates
dispositord ops replay-webhook DB ORIGINAL_ROOT REVISION REQUEST_KEY --offline --ack-duplicates
```

- **Cancel** targets one currently nonterminal job via native `rt.cancel`. It fences the lease and discards uncommitted staged children; it doesn't cascade to admitted children/recurrences or undo an external send. `canceled: false` means no current job transition (e.g. already terminal). After an uncertain result, inspect first.
- **Resume** targets the exact dead-letter ticket from inspection. It re-enqueues the same job with the same payload, run, revision and delivery/idempotency identity; it resets the retry budget, retains history, and advances the Stasis terminal cycle. It uses Stasis's native CAS, not Stasis's ID-only `replay_dead_letter` convenience call. Non-dead-letter jobs and canceled, inactive, unsupported, or stale tickets are rejected. For P11, active and draining revisions can resume the exact eligible job; legacy resume requires the active revision. Cancel retirement blocks resume across restart. Explicit rollback restores new admission to the exact revision but does not reopen dead letters that existed under its cancellation. A delivery may already have reached the recipient despite the same delivery ID; acknowledgement is required for all resumes.
- **Replay** supports only original terminal standalone webhook roots (not HTTP-policy receivers, forwarding, scheduled sources, poll/backfill, or native transport plans) (`Succeeded` or `Canceled`), onto the explicit same, still-active revision. It uses the original input and record ID but creates a new run and **new delivery IDs**; duplicate downstream effects are possible, including while the original run's admitted descendants finish. The caller must acknowledge this explicitly. The same source/revision/request key deduplicates while the new root is retained; use a new key only to deliberately create a second replay. Poll, backfill, delivery and enrichment replays, cross-revision reroutes, and replay of a replay are not supported.

## Ordering and limits

The owner serializes replay’s exact active docket/revision check **through Stasis admission** with P11 desired-set changes, and serializes resume through its exact-cycle Stasis transition. If removal or replacement wins, replay cannot create a job or switch to the replacement revision, even with a previously used request key. If admission wins, P11 treats that work like any other admitted work: drain pins it, cancel fences it. P11 persists cancellation intent before its resumable sweep. Rollback records exclusions in Dispositor metadata for old dead letters before removing the retirement marker; Stasis still owns leases, terminal cycles, and attempt history. Cancel cannot retract an external send. There is no exactly-once delivery guarantee, multi-host coordination, or high-volume indexed inspection.

## Reproduce (local fixtures)

```sh
cargo test --locked --offline -j 2 -p dispositor ops::tests
cargo test --locked --offline -j 2 --workspace p11
cargo test --locked --offline -j 2 -p dispositord --test ops
cargo test --locked --offline -j 2 --workspace
```
