#!/bin/sh
# Intentionally use the local Docker Desktop or local Engine socket only.
set -eu
cd "$(dirname "$0")/../../.."
if [ -S "$HOME/.docker/run/docker.sock" ]; then
    socket="$HOME/.docker/run/docker.sock"
else
    socket=/var/run/docker.sock
fi
docker_local() { docker --host "unix://$socket" "$@"; }
image='rabbitmq:4.1.4@sha256:45c46011117e65ff84bd5e48806af3e4c220161a1b6d670f934b5cee6e282711'
container=$(docker_local run --detach --user 999:999 \
    --tmpfs /var/lib/rabbitmq:uid=999,gid=999,mode=0700 \
    --publish 127.0.0.1::5672 \
    --env RABBITMQ_DEFAULT_USER=p10fixture --env RABBITMQ_DEFAULT_PASS=p10synthetic \
    --env 'RABBITMQ_SERVER_ADDITIONAL_ERL_ARGS=-rabbit max_message_size 262144' "$image")
trap 'docker_local rm -fv "$container" >/dev/null 2>&1 || true' EXIT
trap 'exit 130' INT
trap 'exit 143' TERM
tries=0
until docker_local exec "$container" rabbitmq-diagnostics -q -t 3 check_port_connectivity >/dev/null 2>&1; do
    tries=$((tries + 1))
    if [ "$(docker_local inspect --format '{{.State.Running}}' "$container")" != true ] || [ "$tries" -ge 30 ]; then
        echo 'Disposable RabbitMQ did not become ready' >&2
        docker_local logs --tail 80 "$container" >&2
        exit 1
    fi
    sleep 1
done
docker_local exec "$container" rabbitmq-diagnostics -q server_version
port=$(docker_local port "$container" 5672/tcp)
case "$port" in
    127.0.0.1:*) export P10_RABBITMQ_PORT="${port#127.0.0.1:}" ;;
    *) echo 'Expected a loopback-only RabbitMQ port' >&2; exit 1 ;;
esac
export CARGO_TARGET_DIR=/tmp/dispositor-p10-cargo-target CARGO_BUILD_JOBS=2
cargo test --locked -p dispositor-rabbitmq --test real_broker -- --ignored --test-threads=1
cargo test --locked -p dispositord --test p10_runtime -- rabbitmq_daemon_grant_and_durable_replay --ignored --test-threads=1
