# P12: local operator groundwork

This is the single-docket operator surface on the P10 baseline. Stasis is the execution ledger; there is no second job catalog, cancellation log, or direct SQL write to Stasis. A retained plan is evidence of **what ran**, not permission to run again. P11 multi-docket lifecycle integration is a separate pass.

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
| `id`, `causation`, `correlation` | Ledger job ID, parent/source/revision/schedule link, and the persisted Stasis correlation. Direct and staged job IDs are `dsp-<digest>`; scheduled occurrence IDs are `dispositor:<revision>-<sequence>`. The scheduler correlation identifies the schedule, **not** one occurrence. |
| `run` | Effective Dispositor run ID: webhook root, date-start/occurrence job ID, or effective page-root ID from the work. A delayed matrix start reports the deterministic page-root run ID; use that field for `--run`. |
| `record` | Stable derived handle for `(revision, run, record)` shared by record/enrichment/deliveries; not the raw business ID. The handle is for correlation, not an anonymity guarantee. |
| `destination` | Reviewed destination label on the retained plan; use the delivery `id` to identify the particular send. No endpoint address is exposed. |

The view survives reopen and removal while Stasis jobs and retained plans remain. Unknown work metadata cannot authorize commands. Normal operator output contains bounded curated identifiers and static diagnostics (unknown errors become `unclassified failure`), not payloads, request keys, raw record IDs, downstream errors/bodies, credential references, URLs, or lease owners. Treat configured tenant, integration and destination labels as public operational identifiers, never secrets. The DB itself is trusted and contains input and internal execution data: restrict file access and do not share dumps. There is no mutation endpoint on the daemon HTTP listener.

For a dead letter, inspect its **run**, identify the exact revision and failed stage, and look at `error`, state, attempts and the destination label. Check the recipient before retrying `delivery unknown outcome; remote acceptance possible`; `unclassified failure` is not evidence that no send happened.

## Local mutations

Stop all hosts and ensure no other writer/operator is using the DB before a CLI mutation; `--offline` is your assertion, **not a process lock**. The CLI only opens existing DB files and does not execute workers. An embedder may instead use the owning SDK (or its clones), which serializes controls against its own lifecycle edits with the intake lock. Separate SDK instances writing concurrently are not supported for operator mutations. All commands fail closed when multiple dockets are active.

```sh
dispositord ops cancel DB JOB --offline
dispositord ops resume DB JOB REVISION INCARNATION CYCLE --offline --ack-duplicates
dispositord ops replay-webhook DB ORIGINAL_ROOT REVISION REQUEST_KEY --offline --ack-duplicates
```

- **Cancel** targets one currently nonterminal job via native `rt.cancel`. It fences the lease and discards uncommitted staged children; it doesn't cascade to admitted children/recurrences or undo an external send. `canceled: false` means no current job transition (e.g. already terminal). After an uncertain result, inspect first.
- **Resume** targets the exact dead-letter ticket from inspection. It re-enqueues the same job with the same payload, run, revision and delivery/idempotency identity; it resets the retry budget, retains history, and advances the Stasis terminal cycle. It uses Stasis's native CAS, not Stasis's ID-only `replay_dead_letter` convenience call. Active, canceled, unsupported, or stale targets are rejected. A delivery may already have reached the recipient despite the same delivery ID; the SDK requires acknowledgement for all resumes. The revision must still be the sole active one.
- **Replay** supports only original terminal standalone webhook roots (not Keryx/authorized receiver input) (`Succeeded` or `Canceled`), onto the explicit same, still-active revision. It uses the original input and record ID but creates a new run and **new delivery IDs**; duplicate downstream effects are possible, including while the original run's admitted descendants finish. The caller must acknowledge this explicitly. The same source/revision/request key deduplicates while the new root is retained; use a new key only to deliberately create a second replay. Poll, backfill, delivery and enrichment replays, cross-revision reroutes, and replay of a replay are not supported.

## Follow-up with reviewed P11

Route resume/replay through P11's exact-revision **admission** fence, and single-job cancel through Stasis plus P11's policy when applicable. Do not introduce a second lifecycle registry. Validate the inspection-to-mutation races: revision change/drain/remove between selection and mutation, stale terminal cycle, and worker publication racing cancel. A retained row is not an admission fence, and an earlier active check may not authorize a later write. Add integration tests against the reviewed multi-docket daemon before enabling the commands for that lifecycle.

## Reproduce (local fixtures)

```sh
CARGO_NET_OFFLINE=true cargo test --locked -j 2 -p dispositor ops::tests
CARGO_NET_OFFLINE=true cargo test --locked -j 2 -p dispositord --test ops
```
