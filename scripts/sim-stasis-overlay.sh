#!/usr/bin/env bash
# Use a disposable archived workspace so production dependencies stay locked.
set -euo pipefail
if [[ $(uname -s) != Linux ]]; then echo 'Linux lab only' >&2; exit 2; fi
if [[ $# != 1 && $# != 2 ]] || [[ $# == 2 && $2 != --refresh-lock ]]; then
    echo "usage: $0 NEW_OUTPUT_DIR [--refresh-lock]" >&2; exit 2
fi
root=$(cd "$(dirname "$0")/.." && pwd)
url=https://github.com/EntasisLabs/stasis.git
rev=7014f3cc5cc157e5b548b59620610e3b0f6cc4cd
[[ -z $(git -C "$root" status --porcelain) ]] || { echo "Dispositor checkout must be clean" >&2; exit 2; }
# Single-use directory preserves source, generated lockfile and evidence.
mkdir "$1"
out=$(cd "$1" && pwd)
mkdir "$out/workspace" "$out/evidence"
git -C "$root" archive HEAD | tar -x -C "$out/workspace"
git -C "$root" rev-parse HEAD > "$out/evidence/dispositor-oid"
printf '%s\n' "$rev" > "$out/evidence/stasis-oid"
cd "$out/workspace"
python3 - "$url" "$rev" <<'PY'
import pathlib, sys
url, rev = sys.argv[1:]
p = pathlib.Path('Cargo.toml')
with p.open('a') as f:
    f.write(f'\n[patch.crates-io]\nstasis-rs = {{ git = "{url}", rev = "{rev}" }}\nstasis-rs-macros = {{ git = "{url}", rev = "{rev}" }}\n')
p = pathlib.Path('crates/dispositor/Cargo.toml')
s = p.read_text().replace('[dev-dependencies]', f'[dev-dependencies]\nstasis-sim = {{ git = "{url}", rev = "{rev}" }}', 1)
p.write_text(s)
p = pathlib.Path('crates/dispositor/src/sim/mod.rs')
with p.open('a') as f:
    f.write('\nmod stasis_overlay;\n')
PY
export CARGO_BUILD_JOBS=2 CARGO_INCREMENTAL=0 DISPOSITOR_SIM_ARTIFACTS="$out/evidence"
export CARGO_TARGET_DIR="$out/workspace/target"
if [[ ${2:-} == --refresh-lock ]]; then
    # Explicit maintenance only; review and commit the resulting overlay lock.
    cargo update -p stasis-rs 2>&1 | tee "$out/evidence/resolution.log"
else
    cp scripts/sim-stasis-overlay.Cargo.lock Cargo.lock
fi
# Fail closed if the patch did not select all three packages at the pinned OID.
python3 - "$url" "$rev" <<'PYLOCK'
import sys, tomllib
url, rev = sys.argv[1:]
with open('Cargo.lock', 'rb') as f:
    packages = tomllib.load(f)['package']
for name in ('stasis-rs', 'stasis-rs-macros', 'stasis-sim'):
    matches = [p for p in packages if p['name'] == name]
    assert len(matches) == 1 and matches[0]['source'] == f'git+{url}?rev={rev}#{rev}', matches
PYLOCK
{ rustc -vV; cargo -V; uname -smr; } > "$out/evidence/toolchain.txt"
cp Cargo.lock "$out/evidence/Cargo.lock"
sha256sum Cargo.lock > "$out/evidence/lock.sha256"
cargo tree --locked -i stasis-rs -p dispositor > "$out/evidence/stasis-tree.txt"
args=()
# The scale replay requires externally retained evidence; do not report a
# no-op as a passing test in the default bounded gate.
if [[ -z ${DISPOSITOR_SIM_RETAINED_PROJECTION:-} ]]; then
    args+=(--skip sim::stasis_overlay::exact_retained_campaign)
fi
cargo test --locked -j 2 -p dispositor --lib sim:: -- --nocapture --test-threads=1 "${args[@]}" 2>&1 | tee "$out/evidence/tests.log"
