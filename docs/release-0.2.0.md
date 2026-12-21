# Dispositor 0.2.0 — Reliability & Deterministic Simulation

Release notes for the 0.2.0 candidate. Publication is separately approved;
these notes do not assert that the candidate has passed CI or is available.

## What's new since 0.1.0

- A dev-only reliability lab exercises actual SDK admission, durable SQLite
  jobs, transformations, retries and settlement against an independent ledger.
- Fixed and seeded synthetic scenarios, strict scheduler tape replay and
  bounded exploration of Uniform, Pct and Switch scheduling policies validate
  ordered traces, terminal job projections and recipient effects.
- Linux real-process crash/restart tests cover committed failures and the
  ambiguous window after a recipient durably accepts an effect but before
  local settlement. Independent process ledgers can execute concurrently.
- The pinned Stasis simulation overlay runs in a disposable source archive
  with a separate committed lockfile. GitHub CI gates the release on the
  bounded replay and process tests as well as ordinary locked recovery tests.

Production continues to use published Stasis **0.18.0**, with no change to
its source or dependency features. Stasis Git revision
`7014f3cc5cc157e5b548b59620610e3b0f6cc4cd` is simulation-only.

## Evidence and limitations

Historical Linux lab evidence (Dispositor `11f2bb660`, Stasis `9b7020b5`):
10,000 source records, 20,000 recipient effects, 20,001 delivery attempts,
30,100 successful jobs, 100,327 matching scheduler choices and 130,431 matching
trace entries; zero oracle violations and zero live tasks/timers at completion.
These are retained laboratory results, **not** fresh 0.2.0 CI measurements or
production throughput claims. See [the lab](simulation-lab.md) for exact OIDs,
artifact digests and reproduction instructions. The normal CI gate is bounded
and does not execute the externally retained 10k replay.

Delivery is at least once with recipient-side idempotency, not exactly once.
One runtime owns each SQLite database; the lab is not a distributed worker
scheduler. Distributed workers, Kafka transport and unrestricted multi-tenant
WASM execution are not delivered by this release. Only trusted transforms and
configuration are supported; management remains trusted loopback.

## Installation and release validation

The existing distribution targets are Linux x86-64 and ARM64, macOS 15 Apple
Silicon, and Docker Linux amd64/arm64. See [distribution](distribution.md) for
requirements and checksum verification. A new exact-main candidate on all
three native runners (including the two exported/reimported OCI images), and
successful exact-main Linux recovery and simulation CI, are required before
separately approved publication. PR candidates are not publishable.
