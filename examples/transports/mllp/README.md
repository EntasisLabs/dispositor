# Synthetic TCP/MLLP fixture

- `native-webhook.yaml` is a native SDK webhook plan used by the loopback tests.
  The harness registers the synthetic `NativeEcho` transform. It runs no worker,
  so the placeholder HTTP destination is never contacted.
- `synthetic.hl7.txt` uses LF for readability. The fixture converts each LF
  to a segment CR, prepends `0x0b`, and appends `0x1c 0x0d`. `fixture-001` is
  MSH-10; the original-mode ACK correlates via `MSA|AA|fixture-001`.

Run the fixture from the workspace root; no external services are needed:

```sh
CARGO_TARGET_DIR=/tmp/dispositor-p10-cargo-target CARGO_BUILD_JOBS=2 \
  cargo test --locked --offline -p dispositor-mllp --test loopback -j 2
```

See the [TCP/MLLP profile](../../../docs/p10-tcp-mllp.md) for host wiring,
peer trust, bounds, and outcome meanings.
