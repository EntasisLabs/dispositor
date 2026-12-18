#!/usr/bin/env bash
set -Eeuo pipefail
cd "$(dirname "$0")/.."
expected=${1:?source SHA}
platform=${2:?platform}
out=${3:?output directory}
[[ "$expected" =~ ^[0-9a-f]{40}$ && $(git rev-parse HEAD) == "$expected" ]]
case "$platform:$(uname -s):$(uname -m)" in
  linux-x86_64:Linux:x86_64|linux-arm64:Linux:aarch64|macos-arm64:Darwin:arm64) ;;
  *) echo 'Wrong native runner' >&2; exit 1;;
esac
version=$(python3 scripts/distribution.py version)
name="dispositor-$version-$platform"
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT
mkdir -p "$out" "$work/$name/orders-demo" "$work/home" "$work/tmp" "$work/run"
export CARGO_INCREMENTAL=0 CARGO_BUILD_JOBS=2 COPYFILE_DISABLE=1
if [[ $(uname -s) == Darwin ]]; then
  export MACOSX_DEPLOYMENT_TARGET=15.0 OPENSSL_STATIC=1
  export OPENSSL_DIR=$(brew --prefix openssl@3)
fi
export CARGO_TARGET_DIR="$work/target"
cargo build --release --locked -p dispositord
example="$PWD/examples/grapheme-orders"
CARGO_TARGET_DIR="$work/guest" cargo build --release --locked --manifest-path "$example/guest/Cargo.toml" --target wasm32-wasip1
stage="$work/$name"
install -m 755 "$work/target/release/dispositord" "$stage/dispositord"
strip "$stage/dispositord"
if [[ $(uname -s) == Darwin ]]; then
  codesign --force --sign - "$stage/dispositord"
  otool -L "$stage/dispositord" | tail -n +2 | awk '$1 !~ /^\/usr\/lib\// && $1 !~ /^\/System\/Library\// { print "Non-system runtime dependency: " $1; failed=1 } END {exit failed}'
fi
for mapping in billing warehouse; do
  entry=ToBilling; [[ $mapping != warehouse ]] || entry=ToWarehouse
  "$stage/dispositord" bundle-publish "$stage/orders-demo/bundles" "$example/$mapping.gr" "$entry" projection emit "$work/guest/wasm32-wasip1/release/dispositor-example-projection.wasm" > "$stage/orders-demo/$mapping.json"
done
# Bundle publisher creates private 0600 blobs. Installed, reviewed assets must be
# readable by an unprivileged runtime even when extraction is performed by root.
find "$stage/orders-demo" -type d -exec chmod 755 {} +
find "$stage/orders-demo" -type f -exec chmod 644 {} +
cp distribution/INSTALL.md "$stage/README.md"
{
  printf 'version=%s\ncommit=%s\nprofile=release\nplatform=%s\n' "$version" "$expected" "$platform"
  rustc -vV; uname -smr
  if [[ $(uname -s) == Linux ]]; then ldd --version | sed -n '1p'; ldd "$stage/dispositord"; else sw_vers; otool -L "$stage/dispositord"; fi
} > "$stage/BUILD.txt"
(cd "$stage"; find . -type f -print | LC_ALL=C sort | while IFS= read -r f; do shasum -a 256 "$f"; done > "$work/SHA256SUMS")
cp "$work/SHA256SUMS" "$stage/"
tar -C "$work" -czf "$out/$name.tar.gz" "$name"
rm -rf "$stage"
tar -C "$work" -xzf "$out/$name.tar.gz"
(cd "$stage"; shasum -a 256 -c SHA256SUMS)
(cd "$work/run"; env -i PATH=/nonexistent HOME="$work/home" TMPDIR="$work/tmp" "$stage/dispositord" demo orders --json) > "$out/smoke.json"
python3 -m json.tool "$out/smoke.json"
cp "$stage/BUILD.txt" "$out/BUILD.txt"
