#!/bin/sh
# Run native host tests on this platform; do not cross-compile the adapter.
set -eu
fixture=$(CDPATH= cd -- "$(dirname "$0")" && pwd)
repo=$(CDPATH= cd -- "$fixture/../../../.." && pwd)
tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' EXIT HUP INT TERM
uname -sm
cargo -V
rustc -V
"${CLANG:-clang}" --version
"${WASM_LD:-wasm-ld}" --version
(cd "$fixture/.."; if command -v sha256sum >/dev/null 2>&1; then
    sha256sum -c p02/digests.sha256
else
    shasum -a 256 -c p02/digests.sha256
fi)
"$fixture/build-c.sh" "$tmp/typed.wasm"
cmp "$tmp/typed.wasm" "$fixture/typed.wasm"
printf '%s\n' 'C rebuild: byte-identical'
cd "$repo"
cargo test --locked --offline --workspace --test portable_bundle -- --nocapture
cargo test --locked --offline -p dispositord --test p01_receiver -- --nocapture
cargo test --locked --offline -p dispositor --features grapheme --lib \
  tests::combined::missing_denied_and_fatal_portable_failures_are_classified_and_redacted
