# Linux recovery verification (Stasis 0.18.0)

Use a separate, clean checkout on a Linux test host, not a running deployment or a shared working tree. This procedure is a verification recipe, not a record of passing results for any particular revision.

## Prerequisites and invocation

Use a non-root account with access to the local Docker daemon, Git, Rust/Cargo, Python 3.11+ (with SQLite), clang, cmake, pkg-config, protoc, GNU timeout, sha256sum and file. Confirm adequate disk and memory. Use authorized access to the repository and locked dependency sources. Do not copy credentials into logs or change the lockfile to work around fetch errors.

Fetch the reviewed branch into a new directory; obtain the expected full SHA independently from the PR:

```bash
umask 077
rev=FULL_REVIEWED_COMMIT_SHA
branch=REVIEWED_BRANCH
checkout=$(mktemp -d "$HOME/dispositor-candidate-XXXXXXXX")
git clone --branch "$branch" --single-branch https://github.com/EntasisLabs/dispositor.git "$checkout/src"
cd "$checkout/src"
test "$(git rev-parse HEAD)" = "$rev" || exit 1
set -o pipefail
bash docs/linux-recovery-baseline.sh "$rev" 2>&1 | tee "$checkout/evidence.log"
```

The runner verifies the clean source revision, tree, lock digest and registry Stasis 0.18.0 packages; records host/toolchain and binary fingerprints; runs locked workspace build and serial full workspace tests with two build jobs; runs the independent synthetic HTTP drill; and runs five opt-in RabbitMQ tests individually. Build and workspace deadlines are 35 and 40 minutes; each broker test is limited to five minutes and the HTTP drill to three. Each phase must exit zero. Review the full logs (including ignored counts); `DRB_VERBOSE=1` also emits all ordinary test lines into the transcript. A test that matches zero cases is not a pass.

RabbitMQ 4.1.4 is pinned by image digest, with a uniquely named container, fresh tmpfs, synthetic credentials and a Docker-assigned loopback port. The tests are:

- `dispositor-rabbitmq / real_broker`: `ingress_redelivery_revision_fence_and_sqlite_dedup`, `poison_rejection_does_not_requeue`, `confirmed_returned_and_nacked_are_distinct`, `lost_confirm_and_tcp_disconnect_are_unknown_without_retry`.
- `dispositord / p10_runtime`: `rabbitmq_daemon_grant_and_durable_replay`.

The workspace suite includes recurring cadence failure/reopen, legacy recurring evidence, hard restart at page/record handoffs, receiver restart and watcher rollback regressions. Review their individual outcomes in the workspace log.

## Recovery assertions

- `LIVE_PENDING` and `OFFLINE_PENDING`: one admission; A accepts once; B returns 503 and retains its retryable attempt after the original process stops. Restart uses intentional SIGKILL; the backup scenario stops the source cleanly.
- `RESTORE`: offline SQLite backup API, integrity checks, snapshot digest, fresh database path and the same pending B job before workers start. The original remains stopped and unchanged.
- `RECONCILED`: no second ingress POST, same original run and destination job IDs, stable wire idempotency keys and synthetic payloads; A observes `[200]`, B observes `[503, 200]`.

These are same-host local SQLite restore and definite HTTP failure scenarios, not live backup, RabbitMQ data recovery, cross-host failover, physical power loss, ambiguous acknowledgment or exactly-once external delivery certification. See [execution upgrade notes](execution.md#stasis-sqlite-upgrade).

## Evidence and isolation

`WORKDIR`/`EVIDENCE` identify the private run directory containing individual raw logs, isolated Cargo home, target, temporary files and synthetic databases. Retain it and the checkout transcript for review; removal is a separate operator decision. The exit trap removes only the container created by this run and checks it is absent. Docker image cache entries may remain. Never prune Docker, clear shared caches, stop existing services or delete other worktrees. If the connection outcome is unknown, inspect the recorded run directory and exact container ID/label before rerunning; do not replay blindly.
