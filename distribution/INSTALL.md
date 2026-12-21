# Dispositor standalone installation

Choose a published release for your OS and architecture (Linux x86-64/ARM64
or macOS 15 Apple Silicon) from https://github.com/EntasisLabs/dispositor/releases.
For 0.2.0, use the matching `dispositor-0.2.0-<platform>.tar.gz` only after
publication. Check `BUILD.txt` for the exact version and source commit.

Verify the archive against the release SHA256SUMS before extracting. Keep the
executable and orders-demo directory together. Run `./dispositord demo orders`
(or `--json` for machine-readable proof). No Rust toolchain is needed. This
runs a synthetic order through real mappings, SQLite and HTTP delivery with an
independent retry. Use `--retain-ledger` to retain the disposable ledger.
See BUILD.txt for the tested OS, architecture and native library dependencies.
Only trusted mappings/configuration; management binds loopback. Not exactly-once.
