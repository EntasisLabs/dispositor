# Dispositor

Declarative integration infrastructure in Rust. Dispositor declares how systems communicate; [Stasis](https://github.com/EntasisLabs/stasis) manages execution; [Grapheme](https://github.com/EntasisLabs/grapheme) provides programmable behavior. No AI or external control plane is required. Dispositor also reads and compiles the pinned KeryxFlux declaration dialect; see the [docket reference](docs/keryx-docket.md) for source provenance, compatibility and the execution boundary.

The milestone-one candidate wires a loopback HTTP host and embeddable SDK on Stasis SQLite to exact Grapheme/WASM bundles. See [execution and bundle usage](docs/execution.md), the [milestone brief](docs/milestone-1.md), and [combined verification status](docs/combined-verification.md). [P01 receiver binding](docs/p01-receiver.md) demonstrates running a deliberately small compiled Keryx receiver on that same path.

| Crate | Responsibility |
|---|---|
| `dispositor-core` | Docket model, compiler, and engine-neutral contracts |
| `dispositor` | Embeddable SDK, Stasis bindings, initial HTTP transport |
| `dispositord` | Thin standalone host using the SDK |
| `dispositor-grapheme` | Optional portable transform bridge; separate build boundary for the heavier runtime |

`dispositor` is engine-neutral with respect to transforms by default; enable its
`grapheme` feature to pass `GraphemeTransform` to `Sdk::open_with_transform`.
The standalone `dispositord` binary includes the bridge. Use guarded, targeted
verification on machines with limited disk; see the commands in the verification
status linked above.
