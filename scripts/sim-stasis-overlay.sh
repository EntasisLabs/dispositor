#!/usr/bin/env bash
# Run only on a disposable, separate copy of the workspace. Neither repository's
# tracked manifests nor production lockfile are touched.
set -euo pipefail
if [[ $(uname -s) != Linux ]]; then echo 'Linux lab only' >&2; exit 2; fi
if [[ $# != 3 ]]; then echo "usage: $0 STASIS_CHECKOUT FULL_STASIS_OID NEW_OUTPUT_DIR" >&2; exit 2; fi
root=$(cd "$(dirname "$0")/.." && pwd)
stasis=$(cd "$1" && pwd)
rev=$2
[[ $rev =~ ^[0-9a-f]{40}$ && $(git -C "$stasis" rev-parse HEAD) == "$rev" && -z $(git -C "$stasis" status --porcelain) ]] || { echo 'Stasis must be clean at requested full OID' >&2; exit 2; }
[[ -z $(git -C "$root" status --porcelain) ]] || { echo "Dispositor checkout must be clean" >&2; exit 2; }
# Single-use directory preserves source, generated lockfile and evidence.
mkdir "$3"
out=$(cd "$3" && pwd)
mkdir "$out/workspace" "$out/evidence"
# Copy only tracked files plus the simulation addition (which must be committed).
git -C "$root" archive HEAD | tar -x -C "$out/workspace"
git -C "$root" rev-parse HEAD > "$out/evidence/dispositor-oid"
printf '%s\n' "$rev" > "$out/evidence/stasis-oid"
cd "$out/workspace"
python3 - "$stasis" "$rev" <<'PY'
import pathlib, sys
url = pathlib.Path(sys.argv[1]).as_uri()
rev = sys.argv[2]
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
cargo update -p stasis-rs
sha256sum Cargo.lock > "$out/evidence/lock.sha256"
cargo tree --locked -i stasis-rs -p dispositor > "$out/evidence/stasis-tree.txt"
cargo test --locked -j 2 -p dispositor --lib sim:: -- --nocapture --test-threads=1 2>&1 | tee "$out/evidence/tests.log"
