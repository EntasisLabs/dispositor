#!/usr/bin/env bash
# Hosted Linux candidate gate; publish only after the installed demo passes.
set -Eeuo pipefail
umask 077
expected=${1:?expected full source SHA}
output=$(realpath -m "${2:?candidate output directory}")
cd "$(dirname "$0")/.."
[[ $(uname -s) == Linux && $(uname -m) == x86_64 ]]
[[ "$expected" =~ ^[0-9a-f]{40}$ && $(git rev-parse HEAD) == "$expected" ]]
[[ "$output" != "$PWD" && "$output" != "$PWD/"* && ! -e "$output" ]]
root=$(mktemp -d)
trap 'rm -rf -- "$root"' EXIT
bash scripts/package-orders-demo.sh "$output"
{
    printf 'commit=%s\ntree=%s\n' "$expected" "$(git rev-parse HEAD^{tree})"
    printf 'lock_sha256=%s\n' "$(sha256sum Cargo.lock | cut -d ' ' -f1)"
    printf 'guest_lock_sha256=%s\n' "$(sha256sum examples/grapheme-orders/guest/Cargo.lock | cut -d ' ' -f1)"
    printf 'profile=dev\ntarget=x86_64-unknown-linux-gnu\n'
    rustc -vV
    cargo -V
    uname -smr
    ldd --version | sed -n '1p'
} > "$output/metadata.txt"
cd "$output"
archives=(*.tar.gz)
[[ ${#archives[@]} == 1 && -f ${archives[0]} ]]
archive=${archives[0]}
sha256sum -c "$archive.sha256"
mkdir "$root/install" "$root/home" "$root/tmp" "$root/work"
tar -xzf "$archive" -C "$root/install"
stage="$root/install/${archive%.tar.gz}"
(cd "$stage"; sha256sum -c SHA256SUMS)
cd "$root/work"
# No repository cwd, Cargo/Rust, inherited operator settings, or user ledger.
# Absolute executable path also proves the packaged assets resolve relative to it.
timeout --kill-after=10s 60s env -i PATH=/nonexistent HOME="$root/home" TMPDIR="$root/tmp" \
    "$stage/dispositord" demo orders --json > "$output/smoke.json"
python3 -m json.tool "$output/smoke.json" >/dev/null
cat "$output/smoke.json"
cat "$output/metadata.txt" "$output/$archive.sha256"
