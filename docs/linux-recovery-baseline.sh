#!/usr/bin/env bash
# Run from a fresh Linux checkout of the exact candidate.
set -Eeuo pipefail
umask 077
ulimit -c 0
rev=${1:?pass the expected full commit SHA}
[[ $(uname -s) == Linux && $(id -u) != 0 && "$rev" =~ ^[0-9a-f]{40}$ ]]
cd "$(dirname "$0")/.."
[[ $(git rev-parse HEAD) == "$rev" && -z $(git status --porcelain --untracked-files=all) ]]
fixture="$PWD/docs/linux-recovery-drill.py"
tree=$(git rev-parse HEAD^{tree})
lock=$(sha256sum Cargo.lock | cut -d ' ' -f1)
image=rabbitmq:4.1.4@sha256:45c46011117e65ff84bd5e48806af3e4c220161a1b6d670f934b5cee6e282711
for tool in git cargo rustc docker python3 sha256sum timeout clang cmake pkg-config protoc file openssl; do command -v "$tool" >/dev/null; done
d=$(mktemp -d "$HOME/dispositor-recovery-XXXXXXXX")
broker=${d##*/}
container=''
failed=0
docker_local() { env -u DOCKER_CONTEXT -u DOCKER_HOST docker --host unix:///var/run/docker.sock "$@"; }
cleanup() {
    local rc=$? cleanup_rc=0 remaining
    set +e
    if [[ -n "$container" ]]; then
        docker_local rm -fv "$container" >/dev/null || cleanup_rc=1
        remaining=$(docker_local ps -aq --no-trunc --filter "id=$container") || cleanup_rc=1
        [[ -z "$remaining" ]] || cleanup_rc=1
        printf 'CLEANUP broker=%s id=%s remaining=%s\n' "$broker" "$container" "${remaining:-none}"
    fi
    printf 'EVIDENCE workdir=%s cleanup_rc=%s overall_before_cleanup=%s\n' "$d" "$cleanup_rc" "$rc"
    if (( cleanup_rc != 0 )); then exit 1; fi
    exit "$rc"
}
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM
export TMPDIR="$d/tmp" CARGO_TARGET_DIR="$d/target" CARGO_HOME="$d/cargo"
export CARGO_BUILD_JOBS=2 CARGO_INCREMENTAL=0 CARGO_TERM_COLOR=never
export GIT_TERMINAL_PROMPT=0 NO_PROXY=localhost,127.0.0.1 no_proxy=localhost,127.0.0.1
mkdir -p "$TMPDIR" "$d/logs"
# The observed cargo executable is a rustup proxy; preserve its toolchain home,
# not its shared Cargo sources, config, target artifacts or credential store.
export RUSTUP_HOME="${RUSTUP_HOME:-$HOME/.rustup}"
run() {
    local label=$1 rc=0 log
    shift
    log="$d/logs/$label"
    printf 'RUN %s %s' "$(date -u +%FT%TZ)" "$label"; printf ' %q' "$@"; printf '\n'
    "$@" >"$log" 2>&1 || rc=$?
    if (( rc != 0 )); then
        tail -60 "$log"; failed=1
    elif [[ "$label" == drill ]]; then
        cat "$log"
    elif [[ "$label" != build && "$label" != workspace ]]; then
        grep -E '^test .* ok$|^test result:' "$log" || :
    else
        grep -E '^(test .* (ok|ignored)|test result:|[[:space:]]*Finished )' "$log" | awk '/ignored|^test result:|Finished|stasis_recurring_cadence_failure|legacy_recurring_evidence|hard_restart_at_page|compiled_receiver_survives_activation|committed_receiver_accepts_during_schedule|watcher_rolls_back_during_schedule/ || ENVIRON["DRB_VERBOSE"] == "1"' || :
    fi
    printf 'RESULT %s %s exit=%s\n' "$(date -u +%FT%TZ)" "$label" "$rc"
    return "$rc"
}
printf 'HOST '; hostname; uname -smr; rustc -vV; cargo -V; git --version
printf 'DOCKER '; docker_local version --format '{{.Server.Version}}'
printf 'WORKDIR %s\n' "$d"
printf 'HARNESS '; sha256sum docs/linux-recovery-baseline.sh "$fixture"
printf 'SOURCE commit=%s tree=%s lock_sha256=%s\n' "$rev" "$tree" "$lock"
python3 - <<'LOCK'
import tomllib
with open('Cargo.lock', 'rb') as f:
    packages = tomllib.load(f)['package']
for name in ('stasis-rs', 'stasis-rs-macros'):
    matches = [p for p in packages if p['name'] == name]
    assert len(matches) == 1, matches
    p = matches[0]
    assert p['version'] == '0.18.0' and p['source'] == 'registry+https://github.com/rust-lang/crates.io-index' and p.get('checksum'), p
    print('STASIS_LOCK', name, p['version'], p['checksum'])
LOCK
run build timeout --kill-after=15s 35m cargo build --locked --workspace -j 2
sha256sum "$CARGO_TARGET_DIR/debug/dispositord"
file "$CARGO_TARGET_DIR/debug/dispositord"
run workspace timeout --kill-after=15s 40m cargo test --locked --workspace --no-fail-fast -j 2 -- --test-threads=1 || :
# Run the independent HTTP drill even if Docker later cannot pull the broker.
run drill timeout --kill-after=30s 3m env -u PYTHONOPTIMIZE python3 -u "$fixture" "$CARGO_TARGET_DIR/debug/dispositord" "$d" || :
# Serial and per-test invocations give a distinct exit/result for all five.
# Bound image download before container creation; an image cache entry may remain.
timeout --kill-after=10s 5m env -u DOCKER_CONTEXT -u DOCKER_HOST \
    docker --host unix:///var/run/docker.sock pull "$image"
container=$(docker_local run --pull=never --detach --name "$broker" --label "dispositor.drill=$broker" \
    --user 999:999 --tmpfs /var/lib/rabbitmq:uid=999,gid=999,mode=0700 \
    --publish 127.0.0.1::5672 --env RABBITMQ_DEFAULT_USER=p10fixture \
    --env RABBITMQ_DEFAULT_PASS=p10synthetic \
    --env 'RABBITMQ_SERVER_ADDITIONAL_ERL_ARGS=-rabbit max_message_size 262144' "$image")
ready=0
for ((i=0; i<30; i++)); do
    if timeout 8s env -u DOCKER_CONTEXT -u DOCKER_HOST docker --host unix:///var/run/docker.sock exec "$container" rabbitmq-diagnostics -q -t 3 check_port_connectivity >/dev/null 2>&1; then ready=1; break; fi
    if [[ $(docker_local inspect --format '{{.State.Running}}' "$container") != true ]]; then break; fi
    sleep 1
done
if (( ! ready )); then docker_local logs --tail 45 "$container" >&2; exit 1; fi
broker_version=$(docker_local exec "$container" rabbitmq-diagnostics -q server_version)
[[ "$broker_version" == 4.1.4 ]]
port=$(docker_local port "$container" 5672/tcp)
[[ "$port" =~ ^127\.0\.0\.1:([0-9]+)$ ]]
export P10_RABBITMQ_PORT=${BASH_REMATCH[1]}
printf 'BROKER %s %s %s publish=%s\n' "$broker" "$broker_version" "$image" "$port"
docker_local inspect --format 'IMAGE_ID {{.Image}}' "$container"
for t in ingress_redelivery_revision_fence_and_sqlite_dedup poison_rejection_does_not_requeue confirmed_returned_and_nacked_are_distinct lost_confirm_and_tcp_disconnect_are_unknown_without_retry; do
    run "$t" timeout --kill-after=10s 5m cargo test --locked -j 2 -p dispositor-rabbitmq --test real_broker -- "$t" --exact --ignored --test-threads=1 || :
    grep -F 'test result: ok. 1 passed; 0 failed;' "$d/logs/$t" >/dev/null || failed=1
done
t=rabbitmq_daemon_grant_and_durable_replay
run "$t" timeout --kill-after=10s 5m cargo test --locked -j 2 -p dispositord --test p10_runtime -- "$t" --exact --ignored --test-threads=1 || :
grep -F 'test result: ok. 1 passed; 0 failed;' "$d/logs/$t" >/dev/null || failed=1
printf '%s  Cargo.lock\n' "$lock" | sha256sum --check
test "$(git rev-parse HEAD)" = "$rev"
test -z "$(git status --porcelain --untracked-files=all)"
exit "$failed"
