#!/bin/sh
# Existing rustc + wasm32-wasip1 only; this script never installs a target.
set -eu
repo=$(CDPATH= cd -- "$(dirname "$0")/../../.." && pwd)
cd "$repo"
fixture=crates/dispositor-grapheme/fixtures
export CARGO_BUILD_JOBS=1 CARGO_INCREMENTAL=0
export TMPDIR="$repo/.scratch/tmp"
unset RUSTFLAGS
# Encoded form preserves spaces in the Forge worktree path.
export CARGO_ENCODED_RUSTFLAGS="--remap-path-prefix=$repo=."
mkdir -p "$TMPDIR"
free=$(df -k . | awk 'END {print $4}')
used=$(du -sk target 2>/dev/null | awk '{print $1}')
if [ "$free" -lt 10485760 ] || [ "${used:-0}" -ge 2097152 ]; then
  echo 'disk guard: need >=10 GiB free and <2 GiB target' >&2; exit 99
fi
cargo build --locked --manifest-path "$fixture/module/Cargo.toml" \
  --target wasm32-wasip1 --target-dir target/fixture
cp target/fixture/wasm32-wasip1/debug/dispositor-normalize-fixture.wasm "$fixture/normalize-a.wasm"
cargo build --locked --manifest-path "$fixture/module/Cargo.toml" \
  --target wasm32-wasip1 --target-dir target/fixture --features revision-b
cp target/fixture/wasm32-wasip1/debug/dispositor-normalize-fixture.wasm "$fixture/normalize-b.wasm"
(cd "$fixture" && shasum -a 256 normalize-*.wasm normalize-*.gr module/src/main.rs)
df -h .; du -sh target
