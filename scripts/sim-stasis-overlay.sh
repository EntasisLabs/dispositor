#!/usr/bin/env bash
# Use a disposable archived workspace so production dependencies stay locked.
set -euo pipefail
if [[ $(uname -s) != Linux ]]; then echo 'Linux lab only' >&2; exit 2; fi
if [[ $# != 1 ]]; then echo "usage: $0 NEW_OUTPUT_DIR" >&2; exit 2; fi
root=$(cd "$(dirname "$0")/.." && pwd)
url=https://github.com/EntasisLabs/stasis.git
rev=fb7b5301691523221a20ce790669f94427be4f20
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
export CARGO_BUILD_JOBS=2 DISPOSITOR_SIM_ARTIFACTS="$out/evidence"
export CARGO_TARGET_DIR="$out/workspace/target"
cargo update -p stasis-rs 2>&1 | tee "$out/evidence/resolution.log"
cp Cargo.lock "$out/evidence/Cargo.lock"
sha256sum Cargo.lock > "$out/evidence/lock.sha256"
cargo tree --locked -i stasis-rs -p dispositor > "$out/evidence/stasis-tree.txt"
cargo test --locked -j 2 -p dispositor --lib sim:: -- --nocapture --test-threads=1 2>&1 | tee "$out/evidence/tests.log"
