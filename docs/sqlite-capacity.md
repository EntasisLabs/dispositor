# Single SQLite owner: bounded capacity and recovery evidence

This benchmark is a synthetic, Linux-only experiment, not a load-testing service or a production sizing recommendation. Every scenario starts one actual `dispositord run-native-fixture` daemon with a fresh SQLite ledger and a loopback receiver. No production credentials, endpoints or state are used. Most scenarios use native echo; one compares a real pinned Grapheme/WASI echo mapping with the native burst using the same payload and fan-out. Independent mapping compares four native mapping invocations and their durable handoffs against one shared invocation for four destinations: this is a transform-work amplification comparison, **not** a calibrated CPU-cost sweep.

## Reproduce

On a prepared Linux runner with sufficient disk and memory, no concurrent builds, and a clean reviewed checkout, run the locked Linux recovery baseline first (see [runbook](linux-recovery-baseline.md)). Use its exact-head dev binary and retain the baseline directory. Then:

```sh
umask 077
out=$(mktemp -d "$HOME/dispositor-capacity-XXXXXXXX")
timeout --kill-after=20s 60m python3 -u docs/sqlite-capacity.py \
  /absolute/baseline/target/debug/dispositord "$out/results" --guest /absolute/packaged/projection.wasm --repetitions 2 \
  > "$out/transcript.jsonl" 2> "$out/errors.log"
```

Use the exact-head `scripts/package-orders-demo.sh` package and locate the projection guest in `orders-demo/bundles/blobs/` by the `module_digest` in `orders-demo/billing.json` (strip `sha256:`). The benchmark republishes an identity Grapheme query with only that reviewed guest granted.

The matrix varies padding, fan-out, shared versus independently durable native mapping, worker/client concurrency and receiver delay. Each fresh ledger gets one excluded warm-up record. The paced case offers one record every 150ms; all other normal cases submit a finite burst. The short recovery case uses a slow rejecting receiver until burst admission finishes, then restores health; it records any remaining retryable work and dead letters separately. The prolonged 503 case holds rejection throughout paced admission and three additional seconds (some deliveries may exhaust the fixed native retry budget); after restoration, remaining retryable work drains, but dead letters are not auto-resumed. The ambiguous case records an acceptance before intentionally withholding the HTTP response beyond the daemon's ten-second timeout; the fixture deliberately does not deduplicate. The restart case uses SIGKILL with pending work, then opens the same ledger without resubmission. Per-case wall deadline is 150s for drain, with bounded HTTP and process waits; the outer timeout bounds the full command. Results and logs are retained, not automatically removed.

## Interpretation

Raw JSON includes every admission, wire observation, first and repeat effects, final inspected jobs, daemon epochs and samples. Receiver acceptance is a synthetic effect, not a delivery acknowledgement. Wire attempts count requests actually observed, not attempts that fail before arrival. A missing receiver observation is not evidence of non-delivery. Admission latency covers client POST to response; end-to-end covers client POST start to first receiver acceptance, excludes missing effects, and is reported separately from durable completion. Nearest-rank percentiles include sample count; small samples make tail statistics coarse. Throughput divides admitted records and distinct accepted keys by elapsed time through terminal inspection, including drain and faults; not saturation throughput. Queue depth counts nonterminal inspected jobs, including running and failed/retryable jobs (not only queued jobs); sampling can miss peaks. CPU and RSS are sampled from Linux procfs for daemon only, including warm-up, excluding receiver/client; CPU can undercount between last sample and exit. Ledger bytes sum apparent SQLite file, WAL and SHM sizes, not allocated disk blocks; initial warm-up and final values are retained. Inspection itself adds work. The receiver and generator share the machine; loopback and dev builds do not represent remote networks or optimized release binaries.

No runtime/schema changes, new storage formats, or deployment changes. Remove the benchmark scripts to roll back source; retain evidence separately. Do not infer horizontal scaling, tenant isolation, exactly-once effects, maximum capacity, or behavior outside the measured workload. The package is an unpublished candidate, not an installable public release.
