#!/bin/sh
# Requires the existing wasm32-wasip1 Rust target; no install or network.
set -eu
repo=$(CDPATH= cd -- "$(dirname "$0")/../../../.." && pwd)
cd "$repo"
fixture=crates/dispositor-grapheme/fixtures
export CARGO_BUILD_JOBS=1 CARGO_INCREMENTAL=0
export CARGO_ENCODED_RUSTFLAGS="--remap-path-prefix=$repo=."
cargo build --locked --offline --manifest-path "$fixture/module/Cargo.toml" \
  --target wasm32-wasip1 --target-dir target/fixture --bin enrich
cp target/fixture/wasm32-wasip1/debug/enrich.wasm "$fixture/p09/enrich-a.wasm"
cargo build --locked --offline --manifest-path "$fixture/module/Cargo.toml" \
  --target wasm32-wasip1 --target-dir target/fixture --bin enrich --features revision-b
cp target/fixture/wasm32-wasip1/debug/enrich.wasm "$fixture/p09/enrich-b.wasm"
chmod 644 "$fixture/p09/enrich-a.wasm" "$fixture/p09/enrich-b.wasm"
