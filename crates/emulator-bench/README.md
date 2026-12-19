# emulator-bench

## Overview
Workspace-only, non-published (`publish = false`), zero-`unsafe` benchmarking crate for measuring logical heap usage ([`dhat` 0.3](https://docs.rs/dhat/0.3)) and wall-clock latency ([`criterion` 0.8](https://docs.rs/criterion/0.8)) across **25 scenarios in five workload suites** (`mvcc`, `vectors`, `queries`, `listeners`, `multi_service`) spanning Standard and Enterprise editions (Standard-only for edition-invariant paths, plus Standard and Enterprise pairs where behavior diverges).

| Suite | Scenarios | Editions | DHAT Scope | What It Measures |
| --- | --- | --- | --- | --- |
| `mvcc` | 6 | Standard | `Retention` (`total`), `Peak` (`delta`) | Partial-update copy amplification (16 KiB flat docs & small nested-map docs), unshared 950 KiB blob updates, and latest/`read_time` point gets (`GetDocument` & single-doc `BatchGetDocuments`) |
| `vectors` | 6 | Standard, Enterprise | `Retention` (`total`), `Peak` (`delta`) | `VectorValue` partial updates, Cosine/Euclidean/DotProduct `findNearest`, and `> 1 MiB` vector pipelines |
| `queries` | 7 | Standard, Enterprise | `Peak` (`delta`) | Full/projected structured queries, `all_descendants` scans, high-collection-cardinality scans, unordered `COUNT`/`SUM`/`AVG`, and Enterprise pipelines |
| `listeners` | 4 | Standard | `Peak` (`delta`) | 50-stream fan-out (`NoChange`), 2,000-doc `QueryTarget::reset()` triggers (enter/leave and `order_by` updates), and 36-service cross-service event fan-out |
| `multi_service` | 2 | Standard, Enterprise | `Retention` (`total`) | Concurrent `onSnapshot` listeners, Wound-Wait vs. optimistic RMW transactions, atomic 5-doc commits, and reads |

All workloads drive [`emulator_grpc::service`](../emulator-grpc/src/lib.rs) over one uncompressed, in-process `tower::Service` wire boundary—without Axum, Hyper HTTP/2 framing, HPACK/Gzip compression, or `DefaultTracing` (and with `RUST_LOG` unset). Supported platforms are **macOS** (`aarch64`/`x86_64`) and **Linux** (`x86_64`/`aarch64`); Windows is not supported.

## Crate Boundaries & Feature Isolation
- **Zero-emulator reporting core (`--no-default-features`)**: [`src/lib.rs`](./src/lib.rs) exposes `workspace_root()`, `bench_tmp_dir()`, `criterion_home()`, `bench_quick_from_env()`, [`src/catalog.rs`](./src/catalog.rs), [`src/cli.rs`](./src/cli.rs), and [`src/report.rs`](./src/report.rs) using only `clap`, `serde`, `serde_json`, and `time`. The coordinator binary `bench-report` ([`src/bin/bench_report.rs`](./src/bin/bench_report.rs)) builds with `--no-default-features` and compiles zero emulator crates (`emulator-database`, `emulator-grpc`, `googleapis`), so listing and comparing baselines works in `< 1s` on warm builds even if `emulator-database` does not compile mid-refactor.
- **`harness` feature (`default = ["harness"]`)**: Gates [`src/fixtures.rs`](./src/fixtures.rs), [`src/wire.rs`](./src/wire.rs), [`src/suites/`](./src/suites/), and the emulator dependencies consumed by [`benches/latency.rs`](./benches/latency.rs), [`benches/memory.rs`](./benches/memory.rs), and [`tests/smoke.rs`](./tests/smoke.rs) (`required-features = ["harness"]`).
- **Zero production overhead**: Root [`Cargo.toml`](../../Cargo.toml) leaves `[profile.release]` untouched, and `firestore-emulator` does not depend on `emulator-bench`, so `cargo build --release --no-default-features` and `just sdk-test` compile zero code or dependencies from `emulator-bench`.
- **Dedicated `[profile.bench]`**: Overrides `lto = "thin"`, `codegen-units = 16`, `debug = "line-tables-only"`, and `strip = "none"` for faster local builds and symbolized stack traces.
- **Safety & artifact hygiene**: Inherits workspace `unsafe_code = "forbid"` with zero `unsafe` blocks, and stores all outputs inside gitignored `./tmp/bench/` via `bench_tmp_dir()` (respecting `BENCH_TMP_DIR` when set)—persisting baselines under `./tmp/bench/baselines/<name>.json` and DHAT profiles under `./tmp/bench/dhat/<sanitized_id>.json`, using `CRITERION_HOME` (`./tmp/bench/criterion/` by default) and `./tmp/bench/memory-run.json` only as ephemeral scratch, and never writing loose files to the repo root, `crates/emulator-bench/`, or system temp directories.

## Local PR Comparison Workflow

1. **Inspect available scenarios** (prints all 25 canonical `<suite>/<scenario>/<edition>` IDs):
   ```shell
   just bench-list
   ```
2. **Capture a baseline before your changes** (e.g. on `master`):
   ```shell
   just bench-save before
   ```
   Optional flags and environment variables:
   - `[suite] | --suite <suite>`: run only one suite (`mvcc`, `vectors`, `queries`, `listeners`, or `multi_service`; positional and flag forms are mutually exclusive)
   - `--quick` (or `BENCH_QUICK=1`/`true`/`yes`/`on`): run reduced `Quick` scales (`<= 15s` per suite, `<= 60s` full) instead of default `Balanced` scales (`<= 60s` per suite, `<= 5 minutes` full)
   - `--memory-only` / `--latency-only`: run only DHAT or only Criterion
   - `BENCH_WORKER_TIMEOUT_SECS`: override the per-worker DHAT subprocess timeout (`1..=86400`, default `180` seconds)
   - Baseline names must match `^[A-Za-z0-9][A-Za-z0-9._-]*$`, must not contain `..`, and must not exceed `200` bytes; `bench-report` validates names fail-fast, clears `suite5-retries.json` and the selected suite subdirectories inside `CRITERION_HOME` before running Criterion, and writes atomically to `./tmp/bench/baselines/<name>.json`.
3. **Make your changes** (you can freely run `just clean`—`./tmp/bench/baselines/` survives `cargo clean` because it lives outside `target/`).
4. **Capture the head baseline** (use matching `[suite]`, `--quick`, and mode flags):
   ```shell
   just bench-save after
   ```
5. **Generate the PR comparison report**:
   ```shell
   just bench-compare before after
   # Or scope comparison output to a single suite:
   just bench-compare before after --suite mvcc
   just bench-compare before after mvcc
   ```
   `just bench-compare` outputs GitHub-Flavored Markdown containing a title heading, any `> [!WARNING]` banners, the provenance header table (with expandable `<details>` scenario parameters), the **Heap Metrics Table (DHAT)**, and the **Wall-Clock Latency Table (Criterion)**.

## Metric Legend

| Metric / Field | Meaning |
| --- | --- |
| **Retained RAM** | Present for `Scope: total` (`Retention` mode: `mvcc/partial_update_untouched/standard`, `mvcc/partial_update_nested_maps/standard`, `mvcc/mutated_bytes_950k/standard`, `vectors/storage_partial_update/standard`, `multi_service/simulated_stack/{standard,enterprise}`). Computed as `live.curr_bytes - post_clear.curr_bytes` across seeding + workload minus post-`clear_database` teardown. Shown as `—` for `Scope: delta` (`Peak` mode), where the database is seeded before DHAT starts. |
| **Peak RAM** | `live.max_bytes` observed during the DHAT window. Under **`Scope: total`**, it includes database seeding, retained state, and transient workload peak combined. Under **`Scope: delta`**, it measures only the **incremental workload peak** above the pre-seeded baseline (DHAT ignores pre-profiler allocations and frees). |
| **Alloc Churn** | Formatted as `<bytes> (<blocks> allocs)` (`live.total_bytes` and `live.total_blocks` in binary `B`/`KiB`/`MiB`/`GiB`). Cumulative heap requested over the profiled window—not live RAM at any instant. |
| **`residual_bytes`** | `post_clear.curr_bytes` remaining after `FirestoreProject::clear_database` (and listener stream EOF shutdown). `just bench-compare` emits a `> [!WARNING]` banner if `residual_bytes > 4,096 bytes` or increases by `> 4,096 bytes`. |
| **`aborted_retries`** | Suite 5 (`multi_service`) telemetry counting `Code::Aborted` transaction retries (capped at 10 attempts per RMW operation via `retry_transaction`), shown as a note beneath each comparison table. DHAT reports retries from a single worker run; Criterion aggregates retries strictly over the final `sample_size` measured iterations (`20` Balanced / `10` Quick, with `iters_per_sample == 1`, excluding warm-up). |
| **DHAT vs. OS RSS** | DHAT tracks *logical bytes requested from the Rust allocator* during the profiled window. It differs from physical OS RSS (`Activity Monitor` / `ps`) because it excludes allocator arena overhead (`jemalloc` / system allocator), unreturned dirty pages, size-class fragmentation, pre-profiler `Peak`-mode setup, and pre-profiler zero-copy `Bytes` slack. |

In comparisons, cells display `base → head (±X.X%)` (`0 -> 0` is `0.0%`; `0 -> >0` is `n/a`; `|Δ%| < 0.05%` rounds to `0.0%`). Latency rows label closed-interval 95% CI overlap or `|Δ%| < 5.0%` as `~noise`, and larger non-overlapping changes as `faster` or `slower`.

## Symbolized DHAT Profiling

To inspect exact allocation call stacks for a single scenario (always executed at **Balanced** scale):

```shell
# Retained + peak allocations (drops dhat::Profiler BEFORE clear_database)
just bench-profile mvcc/partial_update_untouched/standard

# Post-clear leak inspection (drops dhat::Profiler AFTER clear_database)
just bench-profile mvcc/partial_update_untouched/standard --leak
```

Each run executes one isolated DHAT worker and writes `./tmp/bench/dhat/<sanitized_id>.json` (where `/` becomes `__`, e.g., `./tmp/bench/dhat/mvcc__partial_update_untouched__standard.json`), printing DHAT's `Total`, `At t-gmax`, and `At t-end` summary counts to stderr. Open the JSON file in [DHAT Viewer](https://nnethercote.github.io/dh_view/dh_view.html):

- **Default (`just bench-profile <scenario_id>`)**:
  - **`At t-end`**: live **retained allocations** still held at the end of the workload (use this to inspect retained MVCC versions or `VectorValue` storage).
  - **`At t-gmax`**: allocations live at the **global peak heap** (use this to inspect peak spikes during vector search, pipelines, or listener `QueryTarget::reset()`).
- **Leak mode (`--leak`)**:
  - **`At t-end`**: isolates **residual allocations** that survived `clear_database` (`residual_bytes`). Note that on `Peak` (`Scope: delta`) scenarios, the profiler starts *after* `seed`, so `At t-end` under `--leak` reflects only allocations made during `run_measured` that were not freed by `clear_database`.

Because `[profile.bench]` sets `debug = "line-tables-only"` and `strip = "none"`, DHAT Viewer displays symbolized Rust function names and source locations.

## Allocators

- **Latency (`benches/latency.rs`)**: Uses `tikv_jemallocator::Jemalloc` on Linux—matching [`src/main.rs`](../../src/main.rs) in production—and the default system allocator on macOS.
- **Memory (`benches/memory.rs`)**: Uses `dhat::Alloc` on both macOS and Linux, running each scenario sequentially in an isolated `current_thread` child process to prevent cross-scenario `max_bytes` high-water marks, `DefaultAtom` intern tables, `FirestoreProject` leaks, and multi-thread mutex contention from skewing measurements.

## 5-Item Local Run Checklist

1. **Plug into AC power**: Avoid battery power-saving and thermal/clock throttling during Criterion latency runs.
2. **Quiet background apps**: Close or pause heavy background processes (browsers, builds, containers, backups) to reduce OS scheduling jitter.
3. **Iterate with `--quick`, report with Balanced**: Use `--quick` during development (`<= 15s` per suite), then run default Balanced mode (`<= 60s` per suite, `<= 5 minutes` full) for final PR numbers and tighter 95% confidence intervals.
4. **Verify provenance warnings**: Resolve any `> [!WARNING]` banners from `just bench-compare` (mismatching `os`, `arch`, `cargo_profile`, `quick_mode`, `rustc`, latency `allocator`, unfiltered `suites_included`, scenario `params`, or elevated `residual_bytes`).
5. **Sanity-check `~noise` verdicts**: Treat `~noise` rows (`|Δ%| < 5.0%` or overlapping 95% CIs) as indistinguishable from host variance; run an A/A comparison on unchanged code if jitter appears elevated.

## Adding a New Scenario & CI Smoke Checks

To add a scenario:
1. [`src/catalog.rs`](./src/catalog.rs): Add the `ScenarioKey` variant, register its `<suite>/<scenario>/<edition>` descriptor, `DhatScope` (`Retention` or `Peak`), `SamplingStrategy`, `ScenarioScale`, `ScenarioParams`, and mode-scaled `denominator`.
2. [`src/fixtures.rs`](./src/fixtures.rs): Add bounded collection/document IDs to `pre_intern_ids` and deterministic `SplitMix64` payload builders.
3. [`src/suites/`](./src/suites/): Implement `seed`, `run_measured`, `verify_smoke_scenario`, and `teardown` in the exhaustive `ScenarioKey` match.
4. [`tests/smoke.rs`](./tests/smoke.rs): Add/verify `ScaleMode::Smoke` coverage and any catalog/report tests.

`tests/smoke.rs` runs automatically under `just test` in `< 1s` (and compiles under `just clippy` with `-D warnings`), verifying every scenario at `Smoke` scale—including `update_time` advancement (catching `fields_storage_eq` no-op elision), query/vector counts, `> 1 MiB` multi-frame pipeline chunking, zero `Lagged` listener resets, and Suite 5 `aborted_retries.is_some()` telemetry (plus dedicated contention tests exercising `Code::Aborted` + `retry_transaction` recovery on Standard and Enterprise, and the `.cargo/mutants.toml` workspace-package drift guard)—while `emulator-bench` stays excluded from `--no-default-features` tests, `just cov`, and `cargo mutants` ([`justfile`](../../justfile), [`.cargo/mutants.toml`](../../.cargo/mutants.toml)).

For full architecture and per-suite contracts, see [`docs/designs/emulator-benchmarking-suite.md`](../../docs/designs/emulator-benchmarking-suite.md) and [`docs/designs/empirical-workload-benchmarks.md`](../../docs/designs/empirical-workload-benchmarks.md) (empirical workload findings, optimization priorities, and scenarios 22–25).
