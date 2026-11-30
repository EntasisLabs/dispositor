# Dispositor

Declarative integration infrastructure in Rust. Dispositor declares how systems communicate; [Stasis](https://github.com/EntasisLabs/stasis) manages execution; [Grapheme](https://github.com/EntasisLabs/grapheme) provides programmable behavior. No AI or external control plane is required. [KeryxFlux](https://github.com/EntasisLabs/KeryxFlux) is a behavioral reference, not a compatibility requirement.

The native milestone-one execution slice implements docket compilation, an embedded SDK and a loopback HTTP host on Stasis SQLite. See [execution usage and recovery contracts](docs/execution.md) and [the milestone brief](docs/milestone-1.md). The independent Grapheme adapter remains a separate integration gate.

| Crate | Responsibility |
|---|---|
| `dispositor-core` | Docket model, compiler, and engine-neutral contracts |
| `dispositor` | Embeddable SDK, Stasis bindings, initial HTTP transport |
| `dispositord` | Thin standalone host using the SDK |
| `dispositor-grapheme` | Optional portable transform bridge; separate build boundary for the heavier runtime |

Execution checks: `cargo fmt -p dispositor-core -p dispositor -p dispositord -- --check` and `TMPDIR="$PWD/.scratch/tmp" cargo test --locked -p dispositor-core -p dispositor -p dispositord -- --test-threads=2`. Create the ignored `.scratch/tmp` directory first. Avoid full-workspace/heavy adapter builds on disk-limited machines.
