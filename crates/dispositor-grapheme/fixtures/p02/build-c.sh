#!/bin/sh
# No WASI SDK/sysroot: only Clang and LLD; see docs/p02-portable-bundle.md.
set -eu
fixture=$(CDPATH= cd -- "$(dirname "$0")" && pwd)
output=${1:?usage: build-c.sh OUTPUT.wasm}
tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' EXIT HUP INT TERM
"${CLANG:-clang}" --target=wasm32-wasip1 -std=c17 -Oz -Wall -Wextra -Werror \
    -ffreestanding -fno-builtin -fno-ident -c "$fixture/typed.c" -o "$tmp/typed.o"
"${WASM_LD:-wasm-ld}" --entry=_start --export-memory --strip-all --fatal-warnings \
    "$tmp/typed.o" -o "$output"
