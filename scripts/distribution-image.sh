#!/usr/bin/env bash
set -Eeuo pipefail
out=${1:?artifact directory}
platform=${2:?platform}
version=$(python3 scripts/distribution.py version)
case "$platform" in
  linux-x86_64) arch=amd64;;
  linux-arm64) arch=arm64;;
  *) echo 'Unsupported image platform' >&2; exit 1;;
esac
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT
mkdir "$work/install"
tar -xzf "$out/dispositor-$version-$platform.tar.gz" --strip-components=1 -C "$work/install"
cp distribution/Dockerfile "$work/"
export DISPOSITOR_IMAGE=dispositor-candidate:local
docker build --label "org.opencontainers.image.version=$version" --label "org.opencontainers.image.revision=$(git rev-parse HEAD)" --label org.opencontainers.image.source=https://github.com/EntasisLabs/dispositor -t "$DISPOSITOR_IMAGE" "$work"
[[ $(docker image inspect --format '{{.Config.User}}' "$DISPOSITOR_IMAGE") == 10001:10001 ]]
[[ $(docker image inspect --format '{{.Os}}/{{.Architecture}}' "$DISPOSITOR_IMAGE") == "linux/$arch" ]]
skopeo copy "docker-daemon:$DISPOSITOR_IMAGE" "oci-archive:$out/image.oci.tar:dispositor"
skopeo inspect --raw "oci-archive:$out/image.oci.tar:dispositor" > "$out/image-manifest.json"
# Test the exact exported OCI artifact, not just the pre-export local build.
docker image rm "$DISPOSITOR_IMAGE"
skopeo copy "oci-archive:$out/image.oci.tar:dispositor" "docker-daemon:$DISPOSITOR_IMAGE"
[[ $(docker image inspect --format '{{.Config.User}}' "$DISPOSITOR_IMAGE") == 10001:10001 ]]
[[ $(docker image inspect --format '{{.Os}}/{{.Architecture}}' "$DISPOSITOR_IMAGE") == "linux/$arch" ]]
compose=(docker compose -p distribution-proof -f distribution/compose.yaml)
trap '"${compose[@]}" down -v; rm -rf "$work"' EXIT
"${compose[@]}" run --rm -T orders > "$out/compose.json"
ledger=$(python3 -c 'import json,sys; print(json.load(open(sys.argv[1]))["retained_directory"])' "$out/compose.json")
[[ "$ledger" == /data/dispositor-orders-* ]]
"${compose[@]}" run --rm -T orders inspect "$ledger/orders.db" > "$out/compose-inspect.json"
python3 - "$out/compose.json" "$out/compose-inspect.json" <<'PYTEST'
import json, sys
report, ledger = (json.load(open(p)) for p in sys.argv[1:])
assert report['final_result'] == 'Succeeded'
assert {j['destination']: j['completed_attempts'] for j in ledger['jobs'] if j['kind'] == 'delivery' and j['state'] == 'Succeeded' and j['run'] == report['run']} == {'billing': 1, 'warehouse': 2}
PYTEST
# Validate a read-only configuration mount with the unprivileged runtime.
docker run --rm --network none --read-only -v "$PWD/examples/http-fanout.yaml:/config/docket.yaml:ro" "$DISPOSITOR_IMAGE" validate /config/docket.yaml
python3 -m json.tool "$out/compose-inspect.json"
