#!/usr/bin/env bash
set -Eeuo pipefail
out=${1:?artifact directory}
platform=${2:?platform}
version=$(python3 scripts/distribution.py version)
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT
mkdir "$work/install"
tar -xzf "$out/dispositor-$version-$platform.tar.gz" --strip-components=1 -C "$work/install"
cp distribution/Dockerfile "$work/"
export DISPOSITOR_IMAGE=dispositor-candidate:local
 docker build --label "org.opencontainers.image.version=$version" --label "org.opencontainers.image.revision=$(git rev-parse HEAD)" --label org.opencontainers.image.source=https://github.com/EntasisLabs/dispositor -t "$DISPOSITOR_IMAGE" "$work"
[[ $(docker image inspect --format '{{.Config.User}}' "$DISPOSITOR_IMAGE") == 10001:10001 ]]
compose=(docker compose -p distribution-proof -f distribution/compose.yaml)
trap '"${compose[@]}" down -v; rm -rf "$work"' EXIT
"${compose[@]}" run --rm -T orders > "$out/compose.json"
ledger=$(python3 -c 'import json,sys; print(json.load(open(sys.argv[1]))["retained_directory"])' "$out/compose.json")
[[ "$ledger" == /data/dispositor-orders-* ]]
"${compose[@]}" run --rm -T orders inspect "$ledger/orders.db" > "$out/compose-inspect.json"
python3 -m json.tool "$out/compose-inspect.json"
skopeo copy "docker-daemon:$DISPOSITOR_IMAGE" "oci-archive:$out/image.oci.tar:dispositor"
skopeo inspect --raw "oci-archive:$out/image.oci.tar:dispositor" > "$out/image-manifest.json"
