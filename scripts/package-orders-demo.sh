#!/usr/bin/env bash
# Create an unpublished versioned binary archive, with immutable sample bundles.
set -Eeuo pipefail
umask 077
[[ $(uname -s) == Linux && $(uname -m) == x86_64 ]]
cd "$(dirname "$0")/.."
output=$(realpath -m "${1:?provide an output directory outside the checkout}")
[[ "$output" != "$PWD" && "$output" != "$PWD/"* ]]
[[ -z $(git status --porcelain --untracked-files=all) ]]
sha=$(git rev-parse HEAD)
version=$(sed -n 's/^version = "\(.*\)"$/\1/p' Cargo.toml)
name="dispositord-${version}-candidate-${sha}-linux-x86_64"
mkdir -p "$output"
work=$(mktemp -d)
trap 'rm -rf -- "$work"' EXIT
trap 'exit 130' INT
trap 'exit 143' TERM
# Allow the exact-head recovery runner's locked build to be reused.
export CARGO_TARGET_DIR="${CARGO_TARGET_DIR:-$work/target}"
export CARGO_BUILD_JOBS=2
cargo build --locked -p dispositord
example="$PWD/examples/grapheme-orders"
CARGO_TARGET_DIR="$work/guest" cargo build --locked --manifest-path "$example/guest/Cargo.toml" --target wasm32-wasip1
stage="$work/$name"
mkdir -p "$stage/orders-demo"
install -m 755 "$CARGO_TARGET_DIR/debug/dispositord" "$stage/dispositord"
for mapping in billing warehouse; do
    entry=ToBilling; [[ $mapping != warehouse ]] || entry=ToWarehouse
    "$stage/dispositord" bundle-publish "$stage/orders-demo/bundles" "$example/$mapping.gr" "$entry" projection emit "$work/guest/wasm32-wasip1/debug/dispositor-example-projection.wasm" > "$stage/orders-demo/$mapping.json"
done
cp docs/orders-demo.md "$stage/README.md"
printf 'version=%s\ncommit=%s\nprofile=dev\ntarget=x86_64-linux-gnu\n' "$version" "$sha" > "$stage/BUILD.txt"
(cd "$stage"; find . -type f ! -name SHA256SUMS -print0 | sort -z | xargs -0 sha256sum > SHA256SUMS)
tar -C "$work" -czf "$output/$name.tar.gz" "$name"
(cd "$output"; sha256sum "$name.tar.gz" > "$name.tar.gz.sha256")
printf 'Candidate: %s/%s.tar.gz\n' "$output" "$name"
