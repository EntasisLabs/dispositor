# Dispositor

Declarative integration infrastructure in Rust. Dispositor declares how systems communicate; [Stasis](https://github.com/EntasisLabs/stasis) manages execution; [Grapheme](https://github.com/EntasisLabs/grapheme) provides programmable behavior. No AI or external control plane is required. [KeryxFlux](https://github.com/EntasisLabs/KeryxFlux) is a behavioral reference, not a compatibility requirement.

This is the milestone-1 scaffold, not a working integration host yet. See [the milestone brief](docs/milestone-1.md) for acceptance and workstream boundaries.

| Crate | Responsibility |
|---|---|
| `dispositor-core` | Docket model, compiler, and engine-neutral contracts |
| `dispositor` | Embeddable SDK, Stasis bindings, initial HTTP transport |
| `dispositord` | Thin standalone host using the SDK |
| `dispositor-grapheme` | Optional portable transform bridge; separate build boundary for the heavier runtime |

Scaffold checks: `cargo fmt --all -- --check` and `cargo test --workspace`.
