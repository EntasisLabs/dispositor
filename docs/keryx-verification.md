# KeryxFlux docket port verification

Executed in `/Users/theelevators/entasis/dispositor-docket-spec-recovery`, branch `docket-spec-attached-recovery`, starting at `c5fbdfc620dc62bda0cde688b0eec36ab6130d54`. Native Coder shell verified physical cwd, Git root, branch and initial HEAD before edits. The normal checkout and prior isolated worktree were not used.

Platform: macOS `27.0.1`, Darwin arm64 (`aarch64-apple-darwin`), Rust `1.100.0 (0ef1bc386 2026-11-09)`, Cargo `1.100.0 (3acc79c0c 2026-11-05)`. Rust checks ran in this checkout only; Linux was used to read pinned upstream sources, not to build the Rust candidate. No Windows run or live .NET differential run was performed.

| Command | Result |
|---|---|
| `cargo metadata --offline --locked --format-version 1` | Passed, no lock resolution changes. |
| `cargo build --offline --locked -p dispositord` | Passed. |
| `cargo test --offline --locked --workspace --all-features -- --test-threads=1` | 39 passed; zero failures, zero ignored, no doctests. Coverage includes 6 KeryxFlux core and 2 CLI tests, the combined M1 durable native/Grapheme suite, SQLite handoff, live HTTP fixture/reload, and 15 Grapheme binding tests. |
| `cargo clippy --offline --locked --workspace --all-targets --all-features -- -D warnings` | Passed. Cargo still reports a transitive future-incompatibility advisory for `proc-macro-error2 v2.0.1`. |
| `cargo fmt --all -- --check` and `git diff --check` | Passed. |

`Cargo.lock` SHA-256: `ed375f6b2f7497ce115552c6a6a976437fedfe5da2711ef9b1cf5ebc424b0694`. The lock diff only adds direct edges from `dispositor-core` to already locked `chrono`, `chrono-tz`, `schemars 0.8.22`, and `semver`. No package versions, checksums, or Git sources changed. Stasis remains pinned at `c40adec2007c5dacf4fc46151d63f7e514195349`; Grapheme remains pinned at `dadc80fe6435b5c05cbd1d38ccfd736929156738`.
