# Firestore Emulator Benchmarking Suite

*   **Author:** Paco van der Linden (@pavadeli)
*   **Status:** Implemented
*   **Date:** 2026-11-26

--------------------------------------------------------------------------------

> [!NOTE]
> Superseded in part by [`compact-vector-memory.md`](./compact-vector-memory.md) (PR 1): `MapValue`'s uncompacted `Vec<Value>` vector representation has been replaced by encapsulated `MapValue` storing valid vectors as `Arc<[f64]>`, and Standard Edition Cosine `findNearest` candidate scanning has been fused into a single contiguous `&[f64]` pass.

> [!NOTE]
> Extended by [`empirical-workload-benchmarks.md`](./empirical-workload-benchmarks.md) (expanding `crates/emulator-bench` from `21` to `25` canonical scenarios, `#22`–`#25`, and recording empirical workload findings from `GET /emulator/v1/usage-summary`) and by PR 3a and PR 3b in [`mvcc-structural-sharing.md`](./mvcc-structural-sharing.md) (PR 3a expanding `crates/emulator-bench` from `25` to `28` canonical scenarios, `#1`–`#28`, adding `#26`–`#28` for dotted nested-subfield updates, full `set()` overwrites, and single-version nested-map inserts while keeping existing scenarios unchanged; PR 3b adopting copy-on-write `FieldMap` storage, `.extern_path` `Document`, `16 B` `MapValue`, and `40 B` `Value`, with PR 3b benchmark targets and comparison results linked in [`mvcc-structural-sharing.md`](./mvcc-structural-sharing.md)).

## Overview

`rust-firestore-emulator` is an in-memory Rust alternative to Google's Java-based Firebase Firestore emulator. It comprises the root binary and HTTP/2 request multiplexer ([`src/main.rs`](../../src/main.rs), [`src/multiplex.rs`](../../src/multiplex.rs)) together with workspace crates for database storage, locking, queries, and Enterprise pipelines ([`crates/emulator-database/`](../../crates/emulator-database)), the Tonic gRPC server ([`crates/emulator-grpc/`](../../crates/emulator-grpc)), the Axum HTTP/REST and Web UI server ([`crates/emulator-http/`](../../crates/emulator-http)), dynamic tracing ([`crates/emulator-tracing/`](../../crates/emulator-tracing)), compiled Firestore v1 Protocol Buffers ([`crates/googleapis/`](../../crates/googleapis)), and black-box wire tests ([`crates/emulator-tests/`](../../crates/emulator-tests)).

Both [`black-box-rust-testing-foundation.md`](./black-box-rust-testing-foundation.md) and [`vector-search.md`](./vector-search.md) deferred memory and CPU benchmarking to a follow-up workstream before modifying internal MVCC storage or `VectorValue` layouts. A single emulator process often serves an entire simulated multi-service application stack—for example, services that store large gzipped/encrypted document payloads and attach per-service `onSnapshot` listeners—inside memory-constrained CI containers, while upcoming vector embedding workloads add further heap pressure.

This design specifies a local, zero-`unsafe` Rust benchmarking crate (`crates/emulator-bench`, `publish = false`) targeting macOS and Linux so contributors have reproducible baselines before any storage or vector optimizations begin. It measures logical heap usage (retained RAM, peak RAM, allocation churn, and on-demand symbolized stack-trace profiles) alongside statistical wall-clock latency across 21 scenarios in five workload suites over one uncompressed in-process `tower::Service` wire boundary (`emulator_grpc::service`). A dev-profile CLI coordinator (`bench-report`, decoupled from emulator crates via `--no-default-features`) orchestrates benchmark runs, persists provenance-tagged baselines in `./tmp/bench/baselines/`, and renders GitHub-Flavored Markdown PR comparison reports.

## The Problem

Starting MVCC structural-sharing, compact vector storage, or query and listener optimizations without a benchmark baseline creates four issues:

1.  **Zero Visibility Into MVCC Copy Amplification and Unbounded Revision Growth:**
    *   In [`crates/emulator-database/src/database/commit.rs`](../../crates/emulator-database/src/database/commit.rs), `apply_updates` deep-clones the entire existing `HashMap<String, Value>` (`existing_fields.cloned()`) on every partial update (`update_mask`), copying untouched strings, nested maps, arrays, and vectors—only `bytes_value` shares its underlying buffer via `bytes::Bytes` ([`crates/googleapis/build.rs`](../../crates/googleapis/build.rs)).
    *   `DocumentContents` ([`crates/emulator-database/src/database/document.rs`](../../crates/emulator-database/src/database/document.rs)) appends every committed version to `versions: Vec<DocumentVersion>` without pruning. [`Value::fields_storage_eq`](../../crates/googleapis/src/value_ext.rs#L259) (checked in [`document.rs#L289-L293`](../../crates/emulator-database/src/database/document.rs#L289-L293) and [`commit.rs#L550`](../../crates/emulator-database/src/database/commit.rs#L550)) elides no-op updates whose fields match the previous version, leaving `update_time` unchanged unless a field changes. In long-lived single-emulator environments where services repeatedly rewrite large opaque `bytes_value` blobs (such as compressed or encrypted payloads up to 950 KiB per document), structural sharing cannot deduplicate newly written buffers and heap usage grows linearly with revision count.
    *   Without separate retention measurements for untouched large fields versus mutated blobs, engineers cannot quantify how much RAM structural sharing saves compared to version compaction or pruning.
2.  **Unmeasured Memory Overhead in `VectorValue` Storage and Query/Listener Resets:**
    *   `VectorValue` is stored on the heap as a two-key `MapValue` wrapping `ArrayValue { values: Vec<Value> }` ([`crates/googleapis/src/vector_ext.rs`](../../crates/googleapis/src/vector_ext.rs)). Because `ValueType::FunctionValue(Function)` is unboxed inside `ValueType` ([`crates/googleapis/build.rs`](../../crates/googleapis/build.rs), [`crates/googleapis/Cargo.toml#L52`](../../crates/googleapis/Cargo.toml#L52)), `std::mem::size_of::<Value>()` is 96 bytes (12× the inline size of raw 8-byte `f64` elements, i.e., 11× overhead). Embeddings therefore incur 88 extra bytes per coordinate and are deep-cloned on partial updates, reads, and listener deliveries. Standard Edition Cosine `findNearest` also scans coordinates across multiple passes ([`vector.rs#L138-L157`](../../crates/emulator-database/src/database/vector.rs#L138-L157), [`query.rs`](../../crates/emulator-database/src/database/query.rs); fused into a single contiguous pass in PR 1 via [`compact-vector-memory.md`](./compact-vector-memory.md)), while Enterprise `ExecutePipeline` materializes the full source collection into `Vec<Document>` upfront ([`pipeline/collection.rs`](../../crates/emulator-database/src/database/pipeline/collection.rs)) and moves that vector by value across downstream stages while cloning inspected field `Value`s ([`pipeline/mod.rs#L49-L90`](../../crates/emulator-database/src/database/pipeline/mod.rs#L49-L90)).
    *   In [`crates/emulator-database/src/listener.rs`](../../crates/emulator-database/src/listener.rs), every document entering or leaving a non-`findNearest` `QueryTarget`—and every update to a matched document on a non-`__name__` ordered query (`reset_on_update`)—runs a full `QueryTarget::reset()` collection scan and clones all matched documents into `Vec<ResponseType>` (`findNearest` queries update incrementally via `process_find_nearest_event` at [`listener.rs#L767-L815`](../../crates/emulator-database/src/listener.rs#L767-L815)). Simultaneously, `FirestoreDatabase::events` ([`broadcast::channel(MAX_EVENT_BACKLOG)`](../../crates/emulator-database/src/database.rs#L782), [`MAX_EVENT_BACKLOG = 1024`](../../crates/emulator-database/src/database.rs#L77)) retains up to 1,024 recent `Arc<DatabaseEvent>` updates whenever at least one listener is attached. If an undrained `mpsc::channel(16)` stream stalls event consumption beyond 1,024 commits, `BroadcastStreamRecvError::Lagged` fires inside `Listener::go` ([`listener.rs#L199-L210`](../../crates/emulator-database/src/listener.rs#L199-L210)), logging a warning and invoking `self.reset(database)`, which manifests over gRPC as an ordinary `TargetChange(Reset)` without an error status.
3.  **Optimizing Internal Storage While Regressing the Wire Boundary or Sibling Subsystems:**
    *   Every gRPC read, query, and listener notification converts stored versions back to `googleapis::Document` via `StoredDocumentVersion::to_document()` ([`document.rs`](../../crates/emulator-database/src/database/document.rs)) and `Projection::project` ([`projection.rs`](../../crates/emulator-database/src/database/projection.rs)) before Prost encoding ([`crates/emulator-grpc/src/lib.rs`](../../crates/emulator-grpc/src/lib.rs)). Benchmarking internal `emulator-database` structs directly would freeze internal types right before MVCC rewrites (contradicting [`black-box-rust-testing-foundation.md`](./black-box-rust-testing-foundation.md)) and mask serialization regressions when internal storage diverges from protobuf `Document`.
    *   Benchmarking MVCC writes alone could miss regressions introduced in structured queries, aggregations, Enterprise pipelines, or concurrent transactions.
4.  **No Reproducible, Zero-`unsafe`, Workspace-Compatible Local Benchmarking Workflow:**
    *   The workspace contains zero `[[bench]]` targets and enforces `unsafe_code = "forbid"` and `unused_crate_dependencies = "warn"` ([`Cargo.toml#L71-L84`](../../Cargo.toml#L71-L84)), while `[profile.release]` sets `strip = true`, `lto = "fat"`, `codegen-units = 1`, and `panic = "abort"`. Cargo's default `[profile.bench]` inherits `strip = true` and `lto = "fat"` (while automatically enforcing `unwind` semantics), stripping function/line symbols needed for heap stack traces and slowing local builds.
    *   Criterion measures wall-clock latency without tracking retained or peak RAM, whereas DHAT captures per-allocation backtraces under a global mutex (distorting timing) and lacks built-in baseline diffing or PR tables. Contributors new to Rust benchmarking need unified tooling and plain-language guidance so cumulative allocation churn is not mistaken for live RAM, baselines survive `just clean` (`cargo clean`, which removes `target/`), and laptop CPU variance is not misreported as a regression.

## Goals

*   **Cover Five Core Workload Suites Across Standard and Enterprise Editions:**
    *   Suite 1 (`mvcc`): partial updates over untouched large strings/maps/arrays, mutated unshared 950 KiB `bytes_value` blobs, and latest/`read_time` point reads.
    *   Suite 2 (`vectors`): `VectorValue` metadata partial updates (`96 B` per dimension) and `findNearest` search across `RunQuery` (Cosine Standard vs. Enterprise, Euclidean + prefilter, `DOT_PRODUCT`) and Enterprise `ExecutePipeline` (`> 1 MiB` multi-frame chunking).
    *   Suite 3 (`queries`): structured queries with full docs vs. 2-field projection, `all_descendants` collection-group scans, unordered `COUNT`/`SUM`/`AVG` aggregations (Standard vs. Enterprise canonical [`__name__` primary-key sorting](../../crates/emulator-database/src/database/aggregation.rs#L231-L235)), and Enterprise `ExecutePipeline` filter/sort/limit.
    *   Suite 4 (`listeners`): asymmetric `onSnapshot` listeners (50 streams on 20 docs; 4 streams on 2,000 docs with enter/leave and non-`__name__` `order_by` `reset_on_update` triggers).
    *   Suite 5 (`multi_service`): simulated 8-service stack running concurrent `onSnapshot` query listeners, Standard Wound-Wait pessimistic vs. Enterprise optimistic transactional read-modify-write ops, atomic 5-doc commits, `read_time` queries, and point reads.
*   **Measure Through One Uncompressed In-Process `tower::Service` Wire Boundary:** Drive all five suites through `emulator_grpc::service` without Gzip compression, HTTP/2 framing, or Axum, without starting [`DefaultTracing`](../../crates/emulator-tracing/src/lib.rs#L43) (and unsetting `RUST_LOG` so no environment log filter triggers formatting overhead), without widening `pub(crate)`/private symbols in `emulator-database`, and without client `Document` allocations contaminating DHAT heap metrics.
*   **Deliver Bounded-Variance Heap Metrics Paired With Statistical Latency:** Measure **Retained RAM** (isolated via [`FirestoreProject::clear_database`](../../crates/emulator-database/src/project.rs#L161) delta plus residual-leak checks), **Peak RAM** (distinguishing Retention `total` peak from Peak-mode incremental `delta`), **Alloc Churn** (bytes and block counts), and on-demand symbolized DHAT JSON profiles (`At t-end` and `At t-gmax`) on single-threaded DHAT workers alongside production-allocator-matched wall-clock **Latency** (`tikv_jemallocator::Jemalloc` on Linux).
*   **Provide a Reproducible Before/After PR Workflow:** Expose `just bench-list`, `just bench-save` (with suite filtering, `--quick`, `--memory-only`, and `--latency-only`), `just bench-compare`, and `just bench-profile` backed by a `--no-default-features` dev-profile CLI (`bench-report`) and a single `./tmp/bench/baselines/` store (surviving `just clean`), outputting one copy-pasteable provenance-checked Markdown report (header, heap table, and latency table) plus a contributor guide in `crates/emulator-bench/README.md`.
*   **Preserve Zero Production Overhead and Prevent Bitrot:** Isolate benchmarks in `crates/emulator-bench` (`publish = false`, zero workspace `unsafe`), leave `[profile.release]` unchanged, compile zero benchmark/dev crates in `cargo build --release --no-default-features` or `just sdk-test` (the JS SDK conformance test suite in `test-suite/`), verify compilation and lints in CI `just clippy`, run `< 1s` `Smoke`-scale checks via `tests/smoke.rs` in `just test`, and exclude `emulator-bench` from `--no-default-features` tests, `just cov`, and `cargo mutants`.
*   **Meet Practical Local Run-Time Budgets:** Keep each suite within `60 seconds`, a full 5-suite Balanced `just bench-save` within `5 minutes`, a single-suite `--quick` pass within `15 seconds`, and a full 5-suite `--quick` pass within `60 seconds` on developer macOS and Linux machines.

## Non-Goals

*   **Implementing Performance or Storage Optimizations in This Phase:** MVCC structural sharing, revision pruning/compaction, compact `VectorValue` storage, query indexes, eliding [`FirestoreDatabase::send_event`](../../crates/emulator-database/src/database.rs#L749) broadcasts when zero listeners are attached, and incremental listener diffing belong in follow-up PRs measured against this suite.
*   **Building Internal `emulator-database` Engine Microbenchmarks Upfront:** Benchmarking private `emulator-database` functions directly is excluded, and no `pub(crate)` or private symbol will be widened to `pub` (ad-hoc microbenchmarks may be added later only if profiling isolates a hot loop).
*   **Gating GitHub Actions CI on Wall-Clock Latency Benchmarks:** Shared CI runners exhibit CPU scheduling jitter; performance measurement remains a local developer workflow for PR evidence (deterministic DHAT heap assertions in CI may be revisited later).
*   **Benchmarking HTTP/2 Transport, REST, Multiplexing, or Tracing:** Hyper HTTP/2 framing, HPACK compression, [`src/multiplex.rs`](../../src/multiplex.rs), `emulator-http` REST/Web UI endpoints, and `emulator-tracing` formatting overhead are out of scope.
*   **Windows Support:** Only macOS (developer workstations) and Linux (developer workstations and CI container parity) are targeted.

## Open Questions

*   None.

## Critical User Journeys (CUJs)

### CUJ 1: Producing a Before/After PR Comparison Report for an MVCC or Vector Optimization

*   **Given:** A developer on macOS or Linux working on `master` who is preparing to implement compact `VectorValue` storage or structural-sharing MVCC, using only existing repo prerequisites (`cargo`, `just`).
*   **When:** The developer runs `just bench-save before` on `master` (or `just bench-save before --suite vectors --quick` while iterating), applies the optimization on a feature branch, runs `just bench-save after` (even after `just clean`), and runs `just bench-compare before after`.
*   **Then:** Both baselines persist under `./tmp/bench/baselines/`. Even if a refactor temporarily breaks `emulator-database`, `just bench-compare` builds `bench-report` with `--no-default-features` in `< 1s` on warm builds and prints one copy-pasteable GitHub-Flavored Markdown report containing a provenance header (git SHA/dirty state, OS/arch, `rustc`, Cargo profile, allocator, included suites, mode, and readable scenario parameters), a **Heap Metrics Table (DHAT)** (`total` vs. `delta` Peak RAM scope), and a **Wall-Clock Latency Table (Criterion)** with `~noise` verdicts and `> [!WARNING]` banners for provenance mismatches or `residual_bytes` increases.

### CUJ 2: Pinpointing a Retained-RAM or Peak-RAM Hotspot with Symbolized DHAT Stack Traces

*   **Given:** A baseline comparison showing elevated retained RAM in Suite 1 (`mvcc`) or a peak-RAM spike in Suite 2 (`vectors`) or Suite 4 (`listeners`).
*   **When:** The developer runs `just bench-profile <scenario_id>` (or `just bench-profile <scenario_id> --leak` to inspect post-`clear_database` residuals).
*   **Then:** An isolated worker compiled with debug line tables executes one DHAT pass—dropping `dhat::Profiler` before `clear_database` (or after `clear_database` when `--leak` is passed)—writes a per-scenario profile to `./tmp/bench/dhat/<sanitized_id>.json` without writing loose files directly to the repository root (like default `./dhat-heap.json`) or OS `/tmp`, prints DHAT's `Total`, `At t-gmax`, and `At t-end` summary statistics to stderr, and prints the output path plus [DHAT Viewer (`dh_view.html`)](https://nnethercote.github.io/dh_view/dh_view.html) instructions.

### CUJ 3: Preventing Benchmark Bitrot and Silent Measurement Bugs Across Refactors

*   **Given:** A contributor modifying `emulator-database`, `emulator-grpc`, or `googleapis` in a regular PR, or running local verification gates.
*   **When:** GitHub Actions CI or the contributor runs `just` (`fmt-check`, `lint`, `test`, `ui-test`, and `sdk-test`), `just cov`, `just mutants`, or `cargo build --release --no-default-features`.
*   **Then:**
    *   `just clippy` compiles and lints all `crates/emulator-bench` targets under `-D warnings` and `unsafe_code = "forbid"`, catching API or lint breakage without running Criterion.
    *   `just test` runs `< 1s` `Smoke`-scale checks (`tests/smoke.rs`) verifying `update_time` advancement in every mutating scenario (catching silent `fields_storage_eq` no-op elision), expected query/vector counts, `> 1 MiB` pipeline response chunking, expected listener `TargetChange(Reset)` counts with `0` `Lagged` resets, and report comparison/guardrail logic.
    *   Release builds (`cargo build --release --no-default-features`), `just ui-test` (Web UI tests), `just sdk-test` (JS SDK conformance tests), `just sdk-lint` (TypeScript ESLint/Prettier/`tsc`), `just ui-check` (Web UI JSDoc check), `just cov`, and `cargo mutants` keep their existing production and exclusion boundaries unchanged.

## Technical Plan (Architecture)

`crates/emulator-bench` (`publish = false`) separates a zero-emulator core (`bench_tmp_dir`, `catalog`, `cli`, `report`)—built under `--no-default-features` by `src/bin/bench_report.rs`—from the feature-gated `harness` runtime (`fixtures`, `wire`, `suites`) consumed by `benches/latency.rs`, `benches/memory.rs`, and `tests/smoke.rs`. All five suites drive `emulator_grpc::service` through a single uncompressed, in-process raw `tower::Service` wire boundary, with `bench-report` acting as the sole coordinator and writer for `./tmp/bench/baselines/<name>.json`.

```mermaid
flowchart TD
    subgraph Recipes["Local Developer Entrypoints (justfile, RUST_LOG unset)"]
        Save["just bench-save name [flags]"]
        Compare["just bench-compare base head [flags]"]
        Profile["just bench-profile scenario_id [--leak]"]
        List["just bench-list"]
        CI["just clippy & just test"]
    end

    subgraph BenchCrate["crates/emulator-bench (publish = false)"]
        Core["src/lib.rs core (catalog, cli, report — no emulator deps)"]
        Harness["src/lib.rs [harness] (fixtures, wire, suites)"]
        ReportBin["src/bin/bench_report.rs (--no-default-features coordinator & CLI)"]
        LatencyBin["benches/latency.rs (Criterion 0.8 + Linux Jemalloc)"]
        MemoryBin["benches/memory.rs (DHAT 0.3 runner & single-scenario worker)"]
        SmokeTest["tests/smoke.rs (Smoke-scale invariants & unit tests)"]
    end

    subgraph Wire["Single Uncompressed In-Process Raw tower::Service Boundary"]
        RawSvc["Full Request Replay + StreamBody Listen Driver"]
    end

    subgraph Emulator["Unmodified Production Workspace Crates"]
        Grpc["crates/emulator-grpc (emulator_grpc::service)"]
        Db["crates/emulator-database (FirestoreProject / Standard & Enterprise)"]
        Proto["crates/googleapis (default features only)"]
    end

    subgraph Artifacts["Gitignored Repo-Root Artifacts (repo_root/tmp/bench/)"]
        CritHome["./tmp/bench/criterion/ (ephemeral Criterion scratch)"]
        TmpMem["./tmp/bench/memory-run.json (ephemeral DHAT batch JSON)"]
        Baselines["./tmp/bench/baselines/name.json (authoritative store)"]
        DhatJson["./tmp/bench/dhat/sanitized_id.json (on-demand profiles)"]
    end

    List --> ReportBin
    Compare --> ReportBin
    Save --> ReportBin
    Profile --> ReportBin

    ReportBin -->|invokes cargo bench| LatencyBin
    ReportBin -->|invokes cargo bench| MemoryBin
    ReportBin --> Core
    LatencyBin --> Harness
    MemoryBin --> Harness
    SmokeTest --> Harness
    Harness --> Core

    CI --> ReportBin
    CI --> LatencyBin
    CI --> MemoryBin
    CI --> SmokeTest

    Harness --> RawSvc
    RawSvc --> Grpc
    Grpc --> Db
    Grpc --> Proto

    LatencyBin --> CritHome
    MemoryBin --> TmpMem
    CritHome --> ReportBin
    TmpMem --> ReportBin
    ReportBin <-->|read & write| Baselines
    MemoryBin --> DhatJson
```

### 1. Workspace Crate Topology, Feature Decoupling, and Gate Isolation

*   **Feature-Gated Shared Library Target (`src/lib.rs`) + Standalone Coordinator (`bench-report`):**
    *   `crates/emulator-bench` separates its pure core (`bench_tmp_dir`, `catalog`, `cli`, `report`, requiring only `clap`, `serde`, `serde_json`, and `time`) from the `harness` feature (`default = ["harness"]`), which gates `fixtures`, `wire`, `suites` and emulator dependencies (`emulator-database`, `emulator-grpc`, `googleapis`, `prost`, `tonic`, `tower`, `http`, `http-body`, `http-body-util`, `tokio`, `tokio-stream`, `bytes`).
    *   `just bench-list`, `just bench-compare`, `just bench-save`, and `just bench-profile` invoke `cargo run --quiet --no-default-features --package emulator-bench --bin bench-report -- ...`. Because `bench-report` needs zero emulator crates, it validates inputs, lists scenarios, and diffs JSON snapshots in `< 1s` on warm dev builds even while `emulator-database` fails to compile mid-refactor—and acts as the sole coordinator invoking `cargo bench` and atomically writing `./tmp/bench/baselines/<name>.json`.
    *   Benchmark and smoke targets (`benches/latency.rs`, `benches/memory.rs`, `tests/smoke.rs`) declare `required-features = ["harness"]`. Disabling `[lib]` `test`/`doctest`/`bench` and `autobenches = false`, plus adding target-root `#![allow(unused_crate_dependencies)]` on the non-library targets (`bin`, `benches`, `tests`) while keeping lint checks active on `src/lib.rs`, satisfies `just clippy` (`-D warnings`).
*   **Zero Production Binary Impact:** Root `firestore-emulator` does not depend on `emulator-bench`, so `cargo build --release --no-default-features`, `just sdk-test`, and `nix build` never compile `emulator-bench`, `criterion`, or `dhat`. Omitting `googleapis/client` keeps client stub codegen and `tonic/channel` out of package-scoped `-p emulator-bench` builds (while `tonic/gzip` stays enabled via [`emulator-grpc`](../../crates/emulator-grpc/Cargo.toml#L17) and `googleapis/client` stays active in workspace builds via [`emulator-tests`](../../crates/emulator-tests/Cargo.toml#L26)).
*   **Shared `[profile.bench]` (Untouched `[profile.release]`):** Root `Cargo.toml` leaves `[profile.release]` unchanged and configures `[profile.bench]` with thin LTO, parallel codegen units, line-table debug info, and unstripped symbols for shorter local link times than fat LTO and symbolized DHAT/CPU traces (Cargo enforces unwind automatically on `bench` profiles without setting `panic`).
*   **Allocator Parity, `unsafe_code = "forbid"`, and CI Gate Exclusions:** `benches/latency.rs` installs `tikv_jemallocator::Jemalloc` on Linux, matching `src/main.rs`; `benches/memory.rs` installs `dhat::Alloc` with a clean non-panicking debug-build error guard (`ExitCode::FAILURE`). Root `.gitignore` already ignores `/tmp/` ([`.gitignore#L2`](../../.gitignore#L2)). Because `test-no-default-features` tests production feature flags (`firestore-emulator` without `ui`), `justfile` excludes `emulator-bench` from `test-no-default-features` and `just cov`, and `.cargo/mutants.toml` sets `exclude_globs` for `crates/emulator-bench/**` and explicitly lists the 7 non-bench workspace crates in `test_package` (omitting `test_workspace = true` and `additional_cargo_test_args = ["--exclude", "emulator-bench"]`, since `cargo-mutants` runs single-crate baselines where `--exclude` fails with exit 101) so `just mutants` never compiles or runs `tests/smoke.rs` (enforced by a drift-guard test in `tests/smoke.rs`).

### 2. Unified Uncompressed In-Process gRPC Wire Boundary

All five suites cross one uncompressed, server-attributed [`emulator_grpc::service`](../../crates/emulator-grpc/src/lib.rs#L353) boundary via `tower::Service` without Axum, Hyper HTTP/2, HPACK, Unix domain sockets (UDS), or `DefaultTracing` (`RUST_LOG` unset).

*   **Unary and Server-Streaming Operations (Suites 1–3, Suite 5 writes/reads):** Suites 1–3 pre-encode protobuf requests into 5-byte length-prefixed uncompressed (`0x00`) gRPC frames before measurement. Inside the measured window, requests run over `tower::Service` (`POST`), inspecting `grpc-status` across initial headers (Trailers-Only errors) and trailing frames while streaming response chunks through a 5-byte gRPC frame-header parser that asserts `0x00` compression flags, counts exact frames (`> 1 MiB` pipeline chunking), and drops body bytes into `std::hint::black_box` without buffering or decoding full documents. `mvcc/mutated_bytes_950k` materializes each fresh unshared 950 KiB `Bytes` payload inside the DHAT window (dropping the client handle after dispatch) with a retained-bytes floor guard so zero-copy slice sharing cannot hide pre-profiler buffers.
*   **Bidirectional `Listen` Streaming (Suites 4–5):** Drive `/google.firestore.v1.Firestore/Listen` over the same `tower::Service` using `StreamBody`. A background drainer matches `Listener`'s `mpsc::channel(16)` backpressure contract, reassembles gRPC frames across data chunks, decodes only `TargetChange` control frames via a 4-line partial `prost::Message` (`ListenControlFrame` skipping `DocumentChange` fields with zero heap allocations), updates `init_reset_count`, `post_init_reset_count`, and latest `NoChange` `read_time`, and wakes `wait_for_read_time` immediately via a `tokio::sync::watch` signal on stream error or EOF. Closing request channels and awaiting response EOF confirms async [`Listener::go`](../../crates/emulator-database/src/listener.rs#L154-L215) exit (via clean request EOF at [`listener.rs#L175-L178`](../../crates/emulator-database/src/listener.rs#L175-L178)) before `clear_database`.
*   **Attribution Scope:** Measured CPU and DHAT heap counts exclude client `Document` Prost decoding, HTTP/2 framing, HPACK, and OS socket I/O—isolating Tower/Tonic dispatch, server Prost decode/encode, database execution, `StoredDocumentVersion::to_document()`, `Projection::project`, and any Tonic `DecodeBuf` slice retention. Dynamic exceptions are bounded to lightweight control frames: Suite 4a decodes tiny `CommitResponse` (`commit_time`), and Suite 5 decodes 16-byte `BeginTransactionResponse` tokens and encodes dynamic `TransactionId`/`read_time` requests via standard `prost` inside the measured window (response `Document` bodies remain undecoded during timing and DHAT runs; full response-field assertions run in `tests/smoke.rs`).

### 3. Per-Scenario Memory Isolation, DHAT Lifecycle, and Reset-Isolated Criterion Timing

*   **Sequential Subprocess Isolation (`benches/memory.rs`):** `bench-report save` invokes `benches/memory.rs`, which spawns one isolated `worker` child process sequentially per scenario (with child `kill_on_drop` and configurable timeout). Child processes prevent monotonic `max_bytes`, leaked [`FirestoreProject`](../../crates/emulator-database/src/project.rs#L36) instances, permanent `string_cache::DefaultAtom` tables, and Tokio runtime slabs from contaminating subsequent runs. Workers warm up Tokio's task queue and timer wheel once and keep [`pre_intern_ids`](../../crates/emulator-database/src/database/reference.rs#L389) guards alive across `post_clear` (because `DefaultAtom` frees dynamic atoms if refcounts hit zero before DHAT starts), ensuring clean `residual_bytes` baselines. All DHAT workers run on `current_thread` with [`long_contention_timeout`](../../crates/emulator-database/src/config.rs#L74) enabled (`15s` write timeout) to avoid multi-thread `dhat::Alloc` global-mutex lock contention and spurious `2s` `Timeouts::FAST` aborts under stack-unwinding slowdown.
*   **Two DHAT Scoping Modes & Teardown Leak Formulas:**
    1.  **Retention Mode** (`mvcc/partial_update_untouched`, `mvcc/mutated_bytes_950k`, `vectors/storage_partial_update`, `multi_service/simulated_stack`): Leak one `FirestoreProject`, run pre-intern + Tokio warmup, start `dhat::Profiler` in `.testing()` mode, run seeding + workload, drop request buffers (closing Suite 5 listeners and awaiting EOF first), capture pre-clear `live = dhat::HeapStats::get()`, call [`clear_database`](../../crates/emulator-database/src/project.rs#L161), and capture `post_clear = dhat::HeapStats::get()`. Record `peak_bytes = live.max_bytes`, `alloc_bytes = live.total_bytes`, `alloc_blocks = live.total_blocks`, `retained_bytes = Some(live.curr_bytes - post_clear.curr_bytes)`, and `residual_bytes = post_clear.curr_bytes`. Note `Peak RAM` here reflects **total** database + transient peak heap (`Scope: total`).
    2.  **Peak Mode** (all point-read, vector-search, query/pipeline, and listener scenarios): Seed the database (and open Suite 4 listener streams past initial `Reset`) before starting `Profiler` in `.testing()` mode (because `dhat` ignores pre-profiler allocations and frees), run the workload, capture `live`, close listeners, clear the database, and capture `post_clear`. Record `peak_bytes`, `alloc_bytes`, `alloc_blocks` from `live`, `retained_bytes = None` (rendered `—`), and `residual_bytes = post_clear.curr_bytes`. Note `Peak RAM` here reflects the **incremental workload delta** (`Scope: delta`).
*   **On-Demand Symbolized Stack Profiles (`just bench-profile <id> [--leak]`):** Runs one isolated worker with `.file_name(path)` (never calling `dhat::HeapStats::get()`, which panics outside `.testing()`). By default, it drops `Profiler` **before** `clear_database` so `At t-end` preserves live retained allocations and `At t-gmax` preserves peak allocations; passing `--leak` drops `Profiler` **after** `clear_database` to isolate residual leaks.
*   **Reset-Isolated Criterion Timing Discipline (`benches/latency.rs`):** Reuses one leaked `FirestoreProject` per edition (`long_contention_timeout = false`). Read-only scenarios run `clear_database`, seeding, and trailing `teardown` inside Criterion's benchmark closure `(outside the timed b.iter(...) loop)` so scenarios excluded by a regex filter execute zero setup and executed scenarios leave clean databases (`RunQuery` builds fresh `Query::from_structured`; `ExecutePipeline` builds fresh queries via [`QueryBuilder::from_collection`](../../crates/emulator-database/src/database/pipeline/collection.rs#L39), avoiding warm [`Query.collection_cache`](../../crates/emulator-database/src/database/query.rs#L366)), using `SamplingMode::Flat` (`measurement_time(3s)`, `1s` Quick) for `vectors`/`queries` and `SamplingMode::Auto` (`5s`, `1s` Quick) for `mvcc` point reads. Stateful mutating scenarios run the identical workload in `iter_custom` (closing listeners in `teardown` before `clear_database` outside `Instant::now()`) using `SamplingMode::Flat` with `warm_up_time(1ms)` and `measurement_time(1ms)` in both Balanced and Quick modes (`sample_size(20)` Balanced / `10` Quick) so `iters_per_sample == 1` stays locked even when `run_measured` finishes in `< 10 ms`; Suites 1–3 use `current_thread`, while Suites 4–5 use multi-threaded Tokio (`worker_threads = 4`, aggregating Suite 5 `aborted_retries` strictly across the final `sample_size` measured calls).

### 4. Workload Suite Architecture and Correctness Guards

*   **Deterministic Generators and Guarded Workloads:** Twenty-one scenarios across all five suites generate payloads via deterministic `SplitMix64` over fixed bounded ID vocabularies pinned by `pre_intern_ids`. Mutating scenarios mutate distinct fields per commit to advance `update_time` (defeating `fields_storage_eq` elision); Suite 4a uses atomic 20-doc `Commit` rounds so every `DocumentTarget` emits `NoChange` without deadlocking; Suites 4–5 verify `0` `Lagged` resets (`post_init_reset_count == 0` or exact expected reset counts) across `Balanced`, `Quick`, and `Smoke` modes; Suite 5 uses atomic 5-doc `Commit` batches (~400 events `< MAX_EVENT_BACKLOG`) and `BeginTransaction { retry_transaction }`.
*   **Edition Coverage and Scale Mapping:** Both Criterion latency and DHAT execute identical workload scales and async workload logic per scenario (`worker_threads = 4` in Criterion vs. `current_thread` in DHAT for Suites 4–5). Dual-edition scenarios cover only divergent `emulator-database` paths (`vectors` Cosine, unordered `SUM`/`AVG` canonical `__name__` sorting, Suite 5 optimistic vs. Wound-Wait concurrency, and Enterprise `ExecutePipeline`), while edition-invariant paths run Standard only. Detailed schemas, RPC choices, and scales live in [Per-Suite Workload and Schema Contract](#per-suite-workload-and-schema-contract) and [Canonical Scenario Inventory (21 Scenarios)](#canonical-scenario-inventory-21-scenarios).

### 5. Single Authoritative Baseline Store, Provenance, and PR Markdown Reports

*   **Single Authoritative Store in Repo Root `./tmp/bench/`:** Artifact paths resolve through `bench_tmp_dir()` (`BENCH_TMP_DIR` or `CARGO_MANIFEST_DIR/../..` -> `<repo_root>/tmp/bench/`). `bench-report` is the single writer and reader of `./tmp/bench/baselines/<name>.json` (atomically written via temp file + rename after validating `^[A-Za-z0-9][A-Za-z0-9._-]*$` fail-fast, overwriting prior same-named files); `./tmp/bench/criterion/` and `./tmp/bench/memory-run.json` serve solely as ephemeral scratch.
*   **Provenance Validation and Two-Table Comparison Output:** Snapshots store git SHA/dirty status, `rustc`, OS/arch, Cargo profile, latency allocator, quick mode, `suites_included`, `long_contention_timeout`, and per-scenario structured `ScenarioParams` (`Serialize`/`PartialEq`). `just bench-compare` prints a `> [!WARNING]` banner if `os`, `arch`, `cargo_profile`, `quick_mode`, `rustc`, latency `allocator`, mutually compared unfiltered `suites_included`, or per-scenario `params` differ—or if any scenario's `residual_bytes` exceeds `4,096 bytes` or increases by `> 4,096 bytes`—followed by:
    1.  **Heap Metrics Table (DHAT):** `Scenario | Scope | Denominator | Retained RAM | Peak RAM | Alloc Churn` (`Scope` = `total` or `delta`; `Peak` retention shown as `—`; Alloc Churn rendered as `<bytes> (<blocks> allocs)`; `aborted_retries` telemetry note for Suite 5; plus a 1-line DHAT-vs-RSS legend and omitted-column handling under `--latency-only`).
    2.  **Wall-Clock Latency Table (Criterion):** `Scenario | Denominator | Median Latency | Verdict` (closed-interval 95% CI overlap or `|Δ%| < 5.0%` labeled `~noise`; otherwise `faster` or `slower`; `—` when absent on one side; Suite 5 `aborted_retries` note).

## Alternatives Considered

### Alternative A: Wall-Clock Microbenchmarks Only (Criterion Without Heap Profiling)

*   **Pros:** Single benchmark binary, fewer dependencies, standard `cargo bench` execution.
*   **Cons:** Measures execution time only; cannot track retained RAM growth across MVCC revisions, peak RAM during queries or listener resets, or allocation counts, hiding RAM-versus-latency trade-offs.
*   **Reason for Rejection:** Measuring retained RAM after repeated revisions and peak RAM during vector queries and listener resets is a primary requirement for constrained CI containers and embedding workloads.

### Alternative B: Single-Tool `divan` (`AllocProfiler`) Instead of Criterion + DHAT

*   **Pros:** Less setup than Criterion and per-iteration allocation byte/count tracking without workspace `unsafe`.
*   **Cons:** Lacks statistical baseline JSON exports across commits and lacks retained-heap call-stack profiles (`At t-end` / `At t-gmax` for DHAT Viewer). Enabling allocation tracking also distorts timing, still requiring separate timing and allocation runs.
*   **Reason for Rejection:** Obtaining both cross-commit statistical latency diffs and symbolized allocation call trees would still require adding DHAT and custom diffing, removing `divan`'s single-tool benefit.

### Alternative C: Dual-Layer Benchmarking (`emulator-database` + `emulator-grpc`) Upfront

*   **Pros:** Isolates internal database engine CPU and heap costs from `StoredDocumentVersion::to_document()` and Prost serialization in every run.
*   **Cons:** Doubles benchmark scenarios, fixtures, and runtime while coupling benchmarks to `emulator-database`'s `pub(crate)` internal signatures right before MVCC storage rewrites.
*   **Reason for Rejection:** One uncompressed wire boundary halves maintenance and runtime, survives internal storage refactors intact, and always includes protobuf serialization costs (targeted inner-loop microbenchmarks can be added ad-hoc if profiling isolates a hot loop).

### Alternative D: Phased 1–2 Suites Upfront (MVCC + Vectors Only)

*   **Pros:** Fewer initial scenarios (10 scenarios instead of 21) and smaller initial implementation scope.
*   **Cons:** Leaves structured queries, aggregations, `all_descendants`, Enterprise pipelines, asymmetric listeners, and concurrent transactions unmeasured while MVCC and `VectorValue` storage are refactored.
*   **Reason for Rejection:** Shipping all five suites upfront provides before/after visibility across queries, listeners, and concurrent transactions during document-storage refactors.

### Alternative E: Excluded Standalone `bench/` Directory Outside the Cargo Workspace

*   **Pros:** Zero compile or lint cost in CI `just clippy` and `just test`; no exclusion rules needed in `justfile` or `.cargo/mutants.toml`.
*   **Cons:** Silently bitrots whenever internal workspace APIs change during refactors, forcing benchmark repairs inside optimization PRs, and maintains a separate `Cargo.lock` whose versions can drift from the workspace.
*   **Reason for Rejection:** Preventing bitrot in CI `just clippy` and sharing one root `Cargo.lock` outweigh the CI compile cost of feature-stripped `criterion` and `dhat`.

### Alternative F: Custom `unsafe impl GlobalAlloc` Counting Allocator Inside the Workspace

*   **Pros:** Permits resettable per-scenario peak allocation counters inside one process without child spawning.
*   **Cons:** Implementing `GlobalAlloc` requires `unsafe` Rust (violating workspace `unsafe_code = "forbid"`), and still cannot reset global `string_cache::DefaultAtom` tables or leaked `FirestoreProject` state across scenarios.
*   **Reason for Rejection:** Safe external `dhat::Alloc` paired with per-scenario child processes satisfies isolation and call-stack profiling while keeping workspace `unsafe_code = "forbid"` intact (and an external zero-`unsafe` counting allocator could be swapped behind the worker JSON contract later if DHAT `.testing()` runtimes ever prove too slow).

### Alternative G: Reusing `crates/emulator-tests`'s `TestDb` Harness Directly

*   **Pros:** Reuses existing gRPC client setup and listener test helpers.
*   **Cons:** [`crates/emulator-tests/src/lib.rs`](../../crates/emulator-tests/src/lib.rs) is `#![cfg(test)]` with `pub(crate)` modules and cannot be imported as a dependency; `TestDb::from_project` enables bidirectional Gzip compression (adding compression CPU and buffer allocations on 950 KiB blobs and 1,536-dim vectors), starts Axum and `DefaultTracing`, and mixes client and server heaps.
*   **Reason for Rejection:** Importing `#![cfg(test)]` crates is unsupported without restructuring `emulator-tests`, and its Gzip/Axum/tracing defaults distort wire measurements.

### Alternative H: Out-of-Process UDS Server (`tonic::transport::Server`) or Custom Multiplexed IPC Bridge for Suites 4–5

*   **Pros:** Executes Suites 4–5 client drivers in a separate OS process from server `dhat::Alloc`.
*   **Cons:** Using `tonic::transport::Server` over UDS exceeds macOS's 104-byte `sun_path` limit in nested git worktrees (disallowed from using OS `/tmp` by workspace rules), injects Hyper HTTP/2 and HPACK buffers into `dhat::Alloc` (violating the Non-Goal excluding HTTP/2 transport benchmarking), retains open HTTP/2 state across `clear_database`, and diverges from in-process latency transport. Replacing `tonic::transport::Server` with a custom multiplexed raw-frame IPC bridge introduces stream demultiplexing and cross-process listener teardown handshakes to save negligible `TargetChange` decoding work.
*   **Reason for Rejection:** Driving all five suites through one HTTP/2-free in-process raw `tower::Service` wire driver with Prost control-only `TargetChange` decoding (`ListenControlFrame`) avoids UDS path limits, keeps client allocations minimal, confirms async `Listener::go` exit via stream EOF, and avoids adding `hyper-util`, `tonic/transport`, `tokio-stream/net`, or `googleapis/client` to `emulator-bench`.

### Alternative I: Single-Process Sequential DHAT Execution (or RAM-Budgeted Parallel DHAT Pool)

*   **Pros:** Single-process execution avoids child spawns (~5–20 ms); parallel DHAT child scheduling could reduce total wall-clock time on high-core machines.
*   **Cons:** `dhat::HeapStats.max_bytes` is a monotonic process-global high-water mark and global `DefaultAtom` / `FirestoreProject` allocations contaminate subsequent scenarios in a single process. Meanwhile, a parallel DHAT worker pool adds RAM-weight annotations, semaphore scheduling, and swap risk on 8–16 GB laptops.
*   **Reason for Rejection:** Sequential per-scenario child processes with the 21-scenario matrix are sized to stay within the `5 min` budget without cross-scenario contamination or swap/scheduling complexity.

### Alternative J: External `critcmp`, Manual PR Tables, or Bundling CLI Reporting With Emulator Crates

*   **Pros:** External tools or un-gated library linkage avoid Cargo feature flags.
*   **Cons:** Hand-merging Criterion and DHAT tables across 21 rows is error-prone; external `critcmp` omits DHAT metrics, provenance checks, and noise labels; bundling reporting directly with `emulator-database` forces `[profile.dev]` or `[profile.bench]` rebuilds of emulator crates just to diff two JSON files and breaks reporting during mid-refactor compile errors.
*   **Reason for Rejection:** Isolating `bench-report` (`src/bin/bench_report.rs`) behind `--no-default-features` (zero emulator dependencies) renders reports in `< 1s` on warm builds even when emulator crates fail to compile mid-refactor, and provides one coordinator for `list`, `compare`, `save`, and `profile`.

### Alternative K: Split Cargo Profiles (`[profile.bench]` Fat-LTO + Dedicated `[profile.dhat]`)

*   **Pros:** Preserves `lto = "fat"` and `codegen-units = 1` on Criterion latency runs for codegen parity with `[profile.release]` while keeping thin LTO for DHAT.
*   **Cons:** Doubles `target/` build caches (+1–2 GB disk), turns local benchmark edits into multi-minute full-LTO link steps, and risks comparing baselines compiled under mismatched optimization profiles.
*   **Reason for Rejection:** One `[profile.bench]` (`lto = "thin"`, `codegen-units = 16`, `debug = "line-tables-only"`, `strip = "none"`) balances fast iteration, shared build cache, and symbolized stack traces while keeping `[profile.release]` unchanged.

## Non-Functional Requirements

*   **Performance, Memory, and Runtime Budgets:**
    *   Local developer run-time budgets on macOS and Linux: `<= 60 seconds` per single suite, `<= 5 minutes` for a full 5-suite Balanced `just bench-save`, `<= 15 seconds` for a single-suite `--quick` iteration run, and `<= 60 seconds` for a full 5-suite `--quick` run (calibrated on both macOS and Linux, where DWARF backtrace unwinding under DHAT is slower).
    *   CI `just test` budget: `crates/emulator-bench/tests/smoke.rs` executes all 21 `Smoke` checks plus report unit tests in `< 1 second`.
    *   Peak laptop memory: each isolated DHAT worker stays at `<= 600 MiB` peak heap under Balanced scale (estimated ~330–360 MiB peak on `vectors/storage_partial_update` even with 96-byte `Value` variants).
    *   Zero production impact: `[profile.release]` is unchanged, and `cargo build --release --no-default-features` compiles zero code or dependencies from `emulator-bench`.
*   **Determinism, Provenance, and Cross-Platform Behavior:**
    *   All datasets derive from fixed-seed `SplitMix64` and fixed bounded ID vocabularies. Suites 1–3 target `0%` run-to-run variance in DHAT logical heap bytes; Suites 4–5 execute on `current_thread` under DHAT to avoid multi-thread OS scheduling variance and `dhat::Alloc` lock contention, yielding bounded variance (from un-biased `tokio::select!` and `HashMap` `RandomState`) while recording `aborted_retries` as telemetry.
    *   Supported platforms: macOS (`aarch64`/`x86_64`) and Linux (`x86_64`/`aarch64`). Linux latency runs use `tikv_jemallocator::Jemalloc` matching [`src/main.rs`](../../src/main.rs); macOS uses the system allocator. `just bench-compare` prints a `> [!WARNING]` block if `os`, `arch`, `cargo_profile`, `quick_mode`, `rustc`, latency `allocator`, mutually compared unfiltered `suites_included`, or per-scenario `ScenarioParams` differ.
*   **Safety, Repo Hygiene, and Rollback:**
    *   `crates/emulator-bench` inherits workspace `unsafe_code = "forbid"`; safe external `#[global_allocator]` types (`dhat::Alloc`, `tikv_jemallocator::Jemalloc`) introduce zero `unsafe` blocks.
    *   All outputs (Criterion scratch, ephemeral DHAT batch JSON, persistent JSON baselines, opt-in DHAT JSON profiles) write inside gitignored `<repo_root>/tmp/bench/` via `bench_tmp_dir()` (surviving `just clean`, never writing loose files directly to the repository root, `crates/emulator-bench/`, or OS `/tmp`).
    *   Rollback is self-contained: removing `crates/emulator-bench/` and reverting root [`Cargo.toml`](../../Cargo.toml), [`Cargo.lock`](../../Cargo.lock), [`justfile`](../../justfile), [`.cargo/mutants.toml`](../../.cargo/mutants.toml), [`crates/README.md`](../../crates/README.md), and [`README.md`](../../README.md) restores the prior repository state.

## Risks & Mitigations

*   **DHAT Global-Mutex Stack-Unwinding Overhead:** `dhat 0.3` captures per-allocation backtraces under a single global mutex in both `.testing()` and `.file_name(...)` modes (and Linux DWARF unwinding is slower than macOS), reducing throughput on allocation-heavy tests.
    *   *Mitigation:* 21-scenario matrix, single-threaded (`current_thread`) DHAT workers preventing multi-thread lock contention, optional `--memory-only` and `--quick` flags, and Balanced operation counts sized to the per-suite budget.
*   **`dhat 0.3` Experimental Maintenance Status:** Per `dhat 0.3`'s crate documentation, the crate is experimental and low-maintenance priority, with platform-dependent edge cases on unusual allocator configurations.
    *   *Mitigation:* Isolate `dhat::Alloc` inside `benches/memory.rs` behind the ephemeral `memory-run.json` IPC contract and keep `--latency-only` functional via `--no-default-features` `bench-report` so the memory backend can be swapped without changing scenarios or reports.
*   **DHAT Logical Heap vs. OS Physical RSS Gap:** DHAT tracks logical requested heap bytes, missing Linux `jemalloc` arena overhead, dirty pages, and size-class fragmentation (and pre-profiler zero-copy `Bytes` slices or `DecodeBuf` slack capacity).
    *   *Mitigation:* Explicit Markdown report legend distinguishing DHAT logical bytes from `Activity Monitor`/`ps` RSS, Linux `Jemalloc` parity in `benches/latency.rs`, and in-window `Bytes` allocation + floor assertion in `mvcc/mutated_bytes_950k`.
*   **In-Process Client Overhead in Suites 4–5 DHAT:** Running `RawListenHandle` and Suite 5 transaction coordination inside the profiled process adds minor client allocations (including control-frame Prost encode/decode for `CommitResponse`, `BeginTransactionResponse`, and dynamic `TransactionId`/`read_time` requests).
    *   *Mitigation:* Pre-encoded Suites 1–3 requests and static Suite 4 requests, streaming frame-body draining into `black_box`, `ListenControlFrame` skipping `DocumentChange` allocations, and `clear_database` deltas (`retained_bytes`) subtracting runtime scaffolding.
*   **Criterion `iter_custom` Setup Amplification vs. Flat Sampling Confidence Intervals:** Criterion's default `SamplingMode::Auto` (selecting `Linear` or `Flat`) and multi-second `measurement_time` scale `iters_per_sample` from timed duration alone, magnifying untimed reseed time when each batch finishes in `< 10 ms`.
    *   *Mitigation:* Configure `SamplingMode::Flat`, `warm_up_time(1ms)`, and `measurement_time(1ms)` on stateful `iter_custom` scenarios in both Balanced and Quick modes (`sample_size(20)` / `10`) so `iters_per_sample == 1` stays locked even after speedups, paired with batched sample work (`20–50 ms` initial scale) so 95% confidence intervals stay narrow.
*   **Laptop Thermal Throttling & Background CPU Jitter:** Wall-clock timings on developer laptops shift across background tasks and power states.
    *   *Mitigation:* Automated `~noise` labeling (`|Δ%| < 5.0%` or overlapping 95% CIs), A/A sanity verification, and a 5-item local run checklist in `crates/emulator-bench/README.md`.
*   **Baseline Name Path Traversal & Stalled Child Workers:** Unsanitized `<name>` strings (`feat/vec`, `..`, overly long names) could escape `./tmp/bench/baselines/` or fail on `NAME_MAX`; a PR deadlock in Wound-Wait locking could hang `just bench-save`.
    *   *Mitigation:* Reject any baseline name failing `^[A-Za-z0-9][A-Za-z0-9._-]*$`, containing `..`, or exceeding `200` bytes in `bench-report` before running benchmarks, configure child `kill_on_drop(true)`, and enforce configurable `BENCH_WORKER_TIMEOUT_SECS` (`1..=86_400`, default `180s`).
*   **CI Compile-Time Cost in `just clippy`:** `crates/emulator-bench` builds under [`just clippy`](../../justfile#L96-L98) (`cargo clippy --workspace --all-targets --all-features -- -D warnings`).
    *   *Mitigation:* Strip Criterion optional features (`plotters`, `rayon`, `html_reports`), omit `googleapis/client`, `hyper-util`, and `tonic/transport`, and compile shared modules once via `src/lib.rs`.

## Additional Resources

*   [`black-box-rust-testing-foundation.md`](./black-box-rust-testing-foundation.md) — Establishes black-box wire-level testing boundaries and defers performance benchmarking to this workstream.
*   [`vector-search.md`](./vector-search.md) — Documents `VectorValue` wire-map layout, `findNearest` Standard vs. Enterprise semantics, `1 MiB` `ExecutePipeline` framing, and defers memory benchmarking to this workstream.
*   [`wound-wait-transaction-locking.md`](./wound-wait-transaction-locking.md) — Documents pessimistic Wound-Wait locking, optimistic concurrency validation, and contention retention semantics.
*   [`README.md`](../../README.md), [`crates/README.md`](../../crates/README.md), [`justfile`](../../justfile), and [`.github/workflows/rust.yml`](../../.github/workflows/rust.yml) — Workspace layout, lints, build features, and CI gates.
*   [DHAT Viewer (`dh_view.html`)](https://nnethercote.github.io/dh_view/dh_view.html), [`dhat` crate docs](https://docs.rs/dhat/0.3), and [`criterion` crate docs](https://docs.rs/criterion/0.8) — Heap profile inspection UI and measurement crates.
*   Representative multi-service Firestore workloads — Reference workload patterns with large encrypted/gzipped `bytes_value` blobs (up to 950 KiB), transactional read-modify-write ops, and per-service `onSnapshot` listeners.

## Future Improvements

*   **Deterministic DHAT Heap Regression Checks in CI:** Run a low-runtime subset of DHAT retention and allocation assertions on GitHub Actions once baseline MVCC and vector optimizations land.
*   **Optional OS Physical RSS Telemetry (`getrusage` / `/proc/self/statm`):** Record peak physical OS RSS alongside DHAT logical heap bytes to observe `jemalloc` arena overhead and fragmentation on 950 KiB blob and vector workloads.
*   **Opt-In Gzip Wire Variant and HTTP/2 Loopback Multiplexer Benchmarks:** Add a Gzip-compressed gRPC variant or loopback [`src/multiplex.rs`](../../src/multiplex.rs) benchmark if wire compression or HTTP/2 framing becomes a bottleneck.
*   **Targeted Internal Engine Microbenchmarks:** Add focused `emulator-database` inner-loop microbenchmarks only if DHAT or CPU profiling isolates a bottleneck after `VectorValue` and MVCC APIs stabilize.

--------------------------------------------------------------------------------

## Detailed Implementation Plan

The implementation proceeds across four incremental phases; every phase leaves the workspace formatted (`just fmt-check`), lint-clean (`just clippy`), and passing tests (`just test`). Zero production crates (`src/`, `crates/emulator-database/`, `crates/emulator-grpc/`, `crates/emulator-http/`, `crates/emulator-tracing/`, `crates/googleapis/`) are modified.

### Target Files to Create/Modify

#### 1. [`Cargo.toml`](../../Cargo.toml) (Modify)

*   **Type / Scope:** Root Cargo workspace manifest and build profiles.
*   **Proposed Changes:**
    *   Add `criterion = { version = "0.8", default-features = false, features = ["async_tokio", "cargo_bench_support"] }`, `dhat = "0.3"`, and `http-body = "1"` to `[workspace.dependencies]` (resolving `http-body` to already-locked `1.1.0`; `criterion` and `dhat` consumed as `[dev-dependencies]` in `emulator-bench`).
    *   Leave `[profile.release]` untouched (`codegen-units = 1`, `lto = "fat"`, `panic = "abort"`, `strip = true`).
    *   Add `[profile.bench]` overriding: `lto = "thin"`, `codegen-units = 16`, `debug = "line-tables-only"`, and `strip = "none"` (no `panic` field).
    *   Keep `members = ["crates/*"]` and `exclude = ["tmp"]` unchanged.

#### 2. [`Cargo.lock`](../../Cargo.lock) (Modify)

*   **Type / Scope:** Workspace dependency lockfile.
*   **Proposed Changes:**
    *   Updated by Cargo when resolving `criterion` (`0.8`, `async_tokio` + `cargo_bench_support` features) and `dhat` (`0.3`) under workspace MSRV `"1.90"`.

#### 3. [`justfile`](../../justfile) (Modify)

*   **Type / Scope:** Local developer and CI task runner recipes.
*   **Proposed Changes:**
    *   Update the `# Available commands:` header comment to list `just bench-list`, `just bench-save <name> [flags]`, `just bench-compare <base> <head> [flags]`, and `just bench-profile <scenario> [--leak]`.
    *   Update `test-no-default-features` to exclude `emulator-bench` alongside `emulator-tests`: `cargo nextest run --workspace --exclude emulator-tests --exclude emulator-bench --no-default-features`.
    *   Update `cov` (`target == "all"`) to exclude `emulator-bench` alongside ignoring its paths: `cargo llvm-cov nextest --workspace --exclude emulator-bench --ignore-filename-regex '(OUT_DIR|google\.firestore\.v1\.rs|ui_assets\.rs|crates[\\/]emulator-(tests|bench)[\\/])'`.
    *   Keep `default: fmt-check lint test ui-test sdk-test` unchanged.
    *   Add a shared `[private] [positional-arguments] _bench-report *args` helper unsetting `RUST_LOG` (`env -u RUST_LOG`) and exporting `BENCH_TMP_DIR="${BENCH_TMP_DIR:-{{ justfile_directory() }}/tmp/bench}"` and `CRITERION_HOME="${CRITERION_HOME:-${BENCH_TMP_DIR}/criterion}"` with `${@+"$@"}` argument preservation, fronted by four pass-through recipes (`bench-list`, and `[positional-arguments]` `bench-save`, `bench-compare`, `bench-profile` preserving quoted/empty/metacharacter arguments without word-splitting):
        *   `bench-list`: invokes `_bench-report "list"`
        *   `bench-save *args`: invokes `_bench-report save "$@"`
        *   `bench-compare *args`: invokes `_bench-report compare "$@"`
        *   `bench-profile *args`: invokes `_bench-report profile "$@"`

#### 4. [`.cargo/mutants.toml`](../../.cargo/mutants.toml) (Modify)

*   **Type / Scope:** Mutation testing exclusion config.
*   **Proposed Changes:**
    *   Update `exclude_globs` to `["crates/emulator-tests/**", "crates/emulator-bench/**"]` and replace `test_workspace = true` + `additional_cargo_test_args` with an explicit 7-crate non-bench `test_package` list and `minimum_test_timeout = 45.0` (so single-crate baselines succeed without `--exclude` errors while mutants still run `emulator-tests` without compiling `smoke.rs`).

#### 5. [`crates/emulator-bench/Cargo.toml`](../../crates/emulator-bench/Cargo.toml) (Create)

*   **Type / Scope:** New workspace-only benchmark crate manifest.
*   **Proposed Changes:**
    *   Configure `[package]` with `name = "emulator-bench"`, `description`, `version = { workspace = true }`, `edition = "2024"`, `rust-version = { workspace = true }`, `license = { workspace = true }`, `repository = { workspace = true }`, `readme = "README.md"`, `publish = false`, and `autobenches = false`.
    *   Configure `[lib]` with `test = false`, `doctest = false`, `bench = false`, and `[lints] workspace = true`.
    *   Define `[features]`: `default = ["harness"]`, `harness = ["dep:bytes", "dep:emulator-database", "dep:emulator-grpc", "dep:googleapis", "dep:http", "dep:http-body", "dep:http-body-util", "dep:prost", "dep:tokio", "dep:tokio-stream", "dep:tonic", "dep:tower"]`.
    *   Declare unconditional `[dependencies]`: `clap` (`features = ["derive", "env"]`), `serde` (`features = ["derive"]`), `serde_json`, `time` (`features = ["formatting"]`).
    *   Declare optional (`optional = true`) `[dependencies]` enabled only by `harness` (added incrementally across Phases 1–3 so `src/lib.rs` passes `unused_crate_dependencies` at each checkpoint): `bytes`, `emulator-database`, `emulator-grpc`, `googleapis` (no `client`), `http`, `http-body`, `http-body-util`, `prost`, `tokio` (`features = ["macros", "process", "rt", "rt-multi-thread", "sync", "time"]`), `tokio-stream`, `tonic` (`{ workspace = true, optional = true }` inheriting `default-features = false` without `transport` or `router`), and `tower` (`features = ["util"]`).
    *   Declare `[dev-dependencies]` containing only `criterion = { workspace = true }` and `dhat = { workspace = true }`, plus `[target.'cfg(target_os = "linux")'.dev-dependencies]` `tikv-jemallocator = { workspace = true }`.
    *   Register `[[bin]] name = "bench-report" path = "src/bin/bench_report.rs" test = false bench = false`, `[[bench]] name = "latency" harness = false required-features = ["harness"]`, `[[bench]] name = "memory" harness = false required-features = ["harness"]`, and `[[test]] name = "smoke" path = "tests/smoke.rs" required-features = ["harness"]`.

#### 6. [`crates/emulator-bench/src/lib.rs`](../../crates/emulator-bench/src/lib.rs) (Create)

*   **Type / Scope:** Shared library root exposing zero-emulator reporting modules unconditionally and `harness` runner modules under `#[cfg(feature = "harness")]`.
*   **Proposed Changes:**
    *   Exposes `pub mod catalog;`, `pub mod cli;`, `pub mod report;`, and `#[cfg(feature = "harness")] pub mod fixtures;`, `#[cfg(feature = "harness")] pub mod suites;`, `#[cfg(feature = "harness")] pub mod wire;`.
    *   Exports shared core helpers: `workspace_root() -> PathBuf`, `bench_tmp_dir() -> PathBuf` (honoring non-empty `BENCH_TMP_DIR`, else `<repo_root>/tmp/bench`), `criterion_home() -> PathBuf` (honoring non-empty `CRITERION_HOME`, else `bench_tmp_dir().join("criterion")`), and `bench_quick_from_env() -> Result<bool, String>` (`BoolishValueParser`-compatible parsing of `BENCH_QUICK`).

#### 7. [`crates/emulator-bench/src/catalog.rs`](../../crates/emulator-bench/src/catalog.rs) (Create)

*   **Type / Scope:** Canonical scenario registry, strongly typed scale configuration, Criterion path mapping, and structured provenance parameters.
*   **Proposed Changes:**
    *   Defines `#[derive(Copy, Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]` `Edition::{Standard, Enterprise}`, `ScaleMode::{Balanced, Quick, Smoke}` (with `from_quick` and `from_bench_quick_env`), `DhatScope::{Retention, Peak}`, `SamplingStrategy::{Iter, IterCustomFlat}`, `SuiteFilter`, and `ScenarioKey` (21 variants with `ScenarioKey::descriptor()`), plus `SUITE5_MIN_TASK_DOCS = 5`, `SUITE5_COUNTER_COUNT = 16`, and `require_scenario`.
    *   Defines strongly typed `ScenarioScale` (`ScenarioDescriptor::scale(ScaleMode)`) as the single source of truth shared across `params(mode)`, `denominator(mode)`, `fixtures`, and `suites`.
    *   Defines 3-segment canonical IDs `<suite>/<scenario>/<edition>`, `<sanitized_id>` as `canonical_id.replace('/', "__")`, and Criterion path mapping (`group = suite`, `id = <scenario>__<edition>` -> `<CRITERION_HOME>/<suite>/<scenario>__<edition>/new/estimates.json`).
    *   Defines `#[derive(Copy, Clone, Debug, Eq, PartialEq, Serialize, Deserialize)] pub struct ScenarioParams` capturing `edition`, `dhat_scope`, `quick_mode`, and active scale counts per scenario, plus `denominator(&ScenarioDescriptor, ScaleMode) -> String` reflecting actual active counts (`per 100×100 run` Balanced vs. `per 20×20 run` Quick).

#### 8. [`crates/emulator-bench/src/cli.rs`](../../crates/emulator-bench/src/cli.rs) (Create)

*   **Type / Scope:** Shared `clap` CLI definitions.
*   **Proposed Changes:**
    *   Defines `BenchReportCli` (`list`, `compare <base> <head> [suite | --suite <SUITE>]`, `save <name> [suite | --suite <SUITE>] [--quick] [--memory-only] [--latency-only]`, `profile <scenario_id> [--leak]`; honors `BENCH_QUICK` via `env = "BENCH_QUICK"` and `BoolishValueParser`, accepting optional `[suite]` whether flags precede or follow it).
    *   Defines `MemoryCli` filtering Cargo's injected `"--bench"` flag from `std::env::args_os()` before `"--"` and outside `--out`/`--dhat-json`/`--suite` value positions (printing usage and exiting `0` when bare): `run --out <path> [--suite <suite>] [--quick]`, hidden internal `worker <scenario_id> [--quick] [--dhat-json <path>] [--leak]`, `profile <scenario_id> [--leak]`.

#### 9. [`crates/emulator-bench/src/fixtures.rs`](../../crates/emulator-bench/src/fixtures.rs) (Create)

*   **Type / Scope:** Deterministic data builders, `DefaultAtom` pre-interning guard, and exact per-suite fixture layouts.
*   **Proposed Changes:**
    *   Constants: `BENCH_SEED: u64 = 0x5EED_F12E_5702_E001`, `BENCH_ROOT: &str = "projects/bench/databases/(default)"`.
    *   Implements `SplitMix64` PRNG and `pre_intern_ids(root: &RootRef) -> InternedIds` (returning kept-alive `RootRef`/`CollectionRef`/`DocumentRef` handles derived from `Balanced` `ScenarioScale` counts so `DefaultAtom` does not drop dynamic refcounts before `post_clear`—never calling `project.database(root)`) covering the exact superset of collections/documents across all suites:
        *   Suite 1: `col_mvcc_untouched` (`doc_0000`..`doc_0099`), `col_mvcc_blobs` (`doc_0000`..`doc_0009`), `col_mvcc_versions` (`doc_0000`..`doc_0099`).
        *   Suite 2: `col_vec_update` (`doc_0000`..`doc_0099`), `col_vec_1536` (`doc_0000`..`doc_0999`), `col_vec_768` (`doc_0000`..`doc_0999`).
        *   Suite 3: `col_queries_flat` (`doc_0000`..`doc_1999`), parent collection `parents` (`doc_0000`..`doc_0019`), subcollections `parents/doc_0000/items`..`parents/doc_0019/items` (`doc_0000`..`doc_0099`).
        *   Suite 4: `col_listen_few` (`doc_0000`..`doc_0019`), `col_listen_many` (`doc_0000`..`doc_1999`).
        *   Suite 5: `tasks_svc_0`..`tasks_svc_7` (`doc_0000`..`doc_0024` per service = 200 task docs) and `col_counters` (`counter_00`..`counter_15` = 16 contention counter docs).
    *   Uses `googleapis::{val!, fields!, doc!}` ([`macros.rs`](../../crates/googleapis/src/macros.rs)) and `Value::vector`. Adds an in-window helper `build_blob_commit_frame(doc, rev, len)` for `mvcc/mutated_bytes_950k` so fresh unshared 950 KiB `Bytes` are allocated inside the DHAT window (`buf[rev % len] ^= 1`).

#### 10. [`crates/emulator-bench/src/wire.rs`](../../crates/emulator-bench/src/wire.rs) (Create)

*   **Type / Scope:** Unified uncompressed in-process raw `tower::Service` gRPC wire driver.
*   **Proposed Changes:**
    *   **Unary & Server-Streaming Driver:**
        *   `encode_grpc_frame<M: prost::Message>(msg: &M) -> Bytes` writing `[0u8, len_be_u32, ...prost_bytes]`.
        *   `invoke_raw(service, &RawRequest) -> Result<RawResponseSummary, tonic::Status>` (plus `invoke_raw_ok` convenience wrapper): issues `Method::POST` with `http_body_util::Full`; inspects `grpc-status` in both initial response headers (Trailers-Only errors) and trailing frames (`!= "0"` returns `Err(Status)`); parses streaming 5-byte gRPC frame headers across ~8 KiB `http_body::Frame::data` chunks (verifying `flag == 0x00` per message and counting exact `frame_count` + `body_bytes` without buffering payloads, draining bytes into `std::hint::black_box`).
        *   `invoke_raw_decode<R: prost::Message + Default>` and `invoke_raw_decode_stream<R: prost::Message + Default> -> Vec<R>` for setup/smoke assertions and Suite 4a/5 control tokens (`CommitResponse`, `BeginTransactionResponse`).
    *   **Bidirectional `Listen` Driver (`RawListenHandle`):**
        *   Drives `/google.firestore.v1.Firestore/Listen` over `emulator_grpc::service(project)` using `http_body_util::StreamBody` over `Result<http_body::Frame<Bytes>, tonic::Status>` wrapped in `tonic::body::Body::new(...)`.
        *   Defines 4-line `#[derive(prost::Message)] struct ListenControlFrame { #[prost(message, optional, tag = "2")] target_change: Option<TargetChange> }` so `prost` decodes only `TargetChange` control frames and skips `DocumentChange` fields with zero heap allocations.
        *   Collector task reassembles 5-byte gRPC frames across data chunks, decodes `ListenControlFrame`, drops non-control payloads into `black_box`, tracks `init_reset_count`, `post_init_reset_count` (reset events after initial `Current`/`NoChange`), `stream_error: Option<Status>`, and latest `NoChange` `read_time`, and notifies a `tokio::sync::watch` channel so `wait_for_read_time` returns `Err` immediately on stream error or EOF rather than hanging until timeout. `close().await` drops `req_tx` and awaits collector task completion.

#### 11. `crates/emulator-bench/src/suites/` (Create)

*   **Type / Scope:** Modular per-suite workload runners (`mod.rs`, `mvcc.rs`, `vectors.rs`, `queries.rs`, `listeners.rs`, `multi_service.rs`) implementing `seed`, `run_measured`, `verify_smoke_scenario`, and `teardown` across all 21 `ScenarioKey` variants via exhaustive `match`.
*   **Proposed Changes:**
    *   Implements all 21 scenarios per `Per-Suite Workload and Schema Contract` and `Canonical Scenario Inventory (21 Scenarios)` using `ScenarioDescriptor::scale(mode)`.
    *   Asserts `post_init_reset_count == 0` (Suite 4a), `post_init_reset_count == rounds` (Suites 4b/4c), and `post_init_reset_count == task_batch_commits` (Suite 5) in **all** modes (`Balanced`, `Quick`, `Smoke`), failing on any `Lagged` reset.
    *   In `mvcc/mutated_bytes_950k` DHAT `Retention`, asserts `retained_bytes >= expected_min_blob_bytes` so zero-copy slice reuse cannot hide retained blobs.
    *   Returns optional `SuiteRunStats { aborted_retries: Option<u64> }` from `run_measured` on Suite 5 for both DHAT and Criterion telemetry.

#### 12. [`crates/emulator-bench/src/report.rs`](../../crates/emulator-bench/src/report.rs) (Create)

*   **Type / Scope:** Baseline JSON persistence (`./tmp/bench/baselines/<name>.json`), Criterion loader, provenance validator, and PR Markdown diff renderer.
*   **Proposed Changes:**
    *   Validates `<name>` against `^[A-Za-z0-9][A-Za-z0-9._-]*$`, rejecting `".."` and lengths `> 200` bytes before creating any artifact or running benchmarks; provides generic `write_json_atomic` serializing in memory before creating `.tmp` and cleaning `.tmp` via RAII `Drop` on error or panic.
    *   Defines `BaselineSnapshot` (`schema_version = 1`), `Provenance` (`name`, `timestamp_utc` via `OffsetDateTime::now_utc().format(&Rfc3339)`, `git_sha` via `git rev-parse --short HEAD` fallback `"unknown"`, `git_dirty` via `git status --porcelain` non-whitespace bytes, `rustc_version` via `rustc --version`, `os`, `arch`, `cargo_profile = "bench"`, `latency_allocator`, `quick_mode`, `suites_included`, `long_contention_timeout`), `ScenarioRecord` (`canonical_id`, `dhat_scope`, `denominator`, `params: ScenarioParams`, `latency: Option<LatencyMetrics>`, `memory: Option<MemoryMetrics>`), `LatencyMetrics` (`median_ns: f64`, `ci_low_ns: f64`, `ci_high_ns: f64`, `mean_ns: f64`, `aborted_retries: Option<u64>`), and `MemoryMetrics` (`retained_bytes: Option<u64>`, `residual_bytes: u64`, `peak_bytes: u64`, `alloc_bytes: u64`, `alloc_blocks: u64`, `aborted_retries: Option<u64>`). Validates finite non-negative bounds and `ci_low_ns <= ci_high_ns` on `LatencyMetrics`, rejects unsupported `schema_version != 1` or missing files (with `just bench-save <name>` hint), and reports explicit errors.
    *   Loads Criterion stats from `<CRITERION_HOME>/<suite>/<scenario>__<edition>/new/estimates.json` (`median.point_estimate`, `median.confidence_interval.{lower_bound, upper_bound}`, `mean.point_estimate`) and `<CRITERION_HOME>/suite5-retries.json`.
    *   `render_comparison_markdown(&base, &head, suite_filter) -> String`:
        *   Emits `> [!WARNING]` on provenance mismatches (`os`, `arch`, `cargo_profile`, `quick_mode`, `rustc_version`, `latency_allocator`, compared unfiltered `suites_included`, missing filtered suite coverage, duplicate/unknown `canonical_id` records, or `params`), or on `residual_bytes > 4,096` / `residual_bytes` delta `> 4,096`.
        *   Renders **Heap Metrics Table (DHAT)** (`Scenario | Scope | Denominator | Retained RAM | Peak RAM | Alloc Churn` — binary `B`/`KiB`/`MiB`/`GiB`, cell format `base → head (±X.X%)`, `0 -> 0 => 0.0%` vs. `0 -> >0 => n/a`, `Alloc Churn` as `<bytes> (<blocks> allocs)`, `—` for Peak `Retained RAM` or omitted side, plus Suite 5 `aborted_retries` note and DHAT-vs-RSS legend; omitted when both snapshots are `--latency-only`).
        *   Renders **Wall-Clock Latency Table (Criterion)** (`Scenario | Denominator | Median Latency | Verdict` — closed-interval 95% CI overlap or `|Δ%| < 5.0%` with finite/positive median & ordered CI guards labeled `~noise`, otherwise `faster` or `slower`; Suite 5 `aborted_retries` note; omitted when both snapshots are `--memory-only`).

#### 13. [`crates/emulator-bench/src/bin/bench_report.rs`](../../crates/emulator-bench/src/bin/bench_report.rs) (Create)

*   **Type / Scope:** `--no-default-features` dev-profile CLI coordinator (`--bin bench-report`) compiling zero emulator crates.
*   **Proposed Changes:**
    *   `#![allow(unused_crate_dependencies)]`.
    *   Implements `list`, `compare` (listing available saved baselines on missing snapshot), `save` (checking `!out_path.is_dir()` upfront), and `profile`: validates inputs and `<name>` fail-fast; in `save`, validates `CRITERION_HOME` (non-symlink, distinct from `tmp_dir`/`root`), clears only `suite5-retries.json` and the target suite directories inside `CRITERION_HOME`, spawns `cargo bench --package emulator-bench --bench latency` (unless `--memory-only`) and `cargo bench --package emulator-bench --bench memory -- run --out <bench_tmp_dir>/memory-run.json` (unless `--latency-only`), merges into atomic `./tmp/bench/baselines/<name>.json`, and removes `memory-run.json`; in `profile`, spawns `cargo bench --package emulator-bench --bench memory -- profile <scenario_id> [--leak]`.

#### 14. [`crates/emulator-bench/benches/latency.rs`](../../crates/emulator-bench/benches/latency.rs) (Create)

*   **Type / Scope:** Criterion 0.8 wall-clock benchmark binary (`harness = false`).
*   **Proposed Changes:**
    *   `#![allow(unused_crate_dependencies)]`.
    *   Linux-only `#[global_allocator] static GLOBAL_ALLOC: tikv_jemallocator::Jemalloc = tikv_jemallocator::Jemalloc;`.
    *   Parses `BENCH_QUICK` via shared `bench_quick_from_env()`, initializes one leaked `&'static FirestoreProject` per edition (`long_contention_timeout: false`), `current_thread` runtime for Suites 1–3, `multi_thread(4)` for Suites 4–5.
    *   Read-only scenarios run `clear_database` + `seed` + trailing `teardown` inside Criterion's `|b|` closure `(outside the timed b.iter(...) loop)` (`sample_size(50)`, `warm_up_time(1s)`, `SamplingMode::Flat` + `measurement_time(3s)` for `vectors`/`queries` and `SamplingMode::Auto` + `measurement_time(5s)` for `mvcc` point reads; Quick: `sample_size(10)`, `warm_up_time(200ms)`, `measurement_time(1s)`).
    *   Mutating scenarios use `iter_custom` + `SamplingMode::Flat`: inside `0..iters`, run `clear_database` -> `seed` -> `Instant::now()` -> `run_measured` -> `total += start.elapsed()` -> `suites::teardown` (closing listeners and clearing database before next iteration); configure `warm_up_time(1ms)` and `measurement_time(1ms)` in both Balanced (`sample_size(20)`) and Quick (`sample_size(10)`) so `iters_per_sample == 1` stays locked even below `10 ms`; aggregates Suite 5 `aborted_retries` strictly over the final `sample_size` measured calls and atomically writes `<CRITERION_HOME>/suite5-retries.json` via `report::write_json_atomic`.

#### 15. [`crates/emulator-bench/benches/memory.rs`](../../crates/emulator-bench/benches/memory.rs) (Create)

*   **Type / Scope:** DHAT 0.3 runner and isolated worker binary (`harness = false`).
*   **Proposed Changes:**
    *   `#![allow(unused_crate_dependencies)]`.
    *   Installs `#[global_allocator] static ALLOC: dhat::Alloc = dhat::Alloc;` and exits cleanly with `ExitCode::FAILURE` on debug-assertions subcommand invocations (skipped for help/bare usage).
    *   Parses `MemoryCli` (stripping Cargo's `"--bench"`; bare invocation prints usage and exits `0`) and validates `--out`/`--dhat-json` upfront:
        *   `worker <scenario_id> [--quick] [--dhat-json <path>] [--leak]`: creates `Builder::new_current_thread()`, leaks one `FirestoreProject` (`long_contention_timeout: true`), pins `pre_intern_ids(&root)`, warms up Tokio (`tokio::spawn(async { tokio::time::sleep(Duration::ZERO).await }).await`), and runs `Retention` (using `checked_sub` on `retained_bytes`) or `Peak` lifecycle emitting one JSON `MemoryMetrics` line (or writing `<dhat_json>` without calling `HeapStats::get()`, dropping `Profiler` before `clear_database` by default or after `clear_database` when `--leak` is passed).
        *   `run --out <path> [--suite <suite>] [--quick]`: spawns `current_exe() worker ...` sequentially with `Command::kill_on_drop(true)` and validated `BENCH_WORKER_TIMEOUT_SECS` (`1..=86_400`, default `180s`), writing `BTreeMap<String, MemoryMetrics>` atomically to `<path>` via `report::write_json_atomic`.
        *   `profile <scenario_id> [--leak]`: runs one worker pass writing `<bench_tmp_dir>/dhat/<sanitized_id>.json` (using DHAT's built-in drop stderr summary) and prints the path and DHAT Viewer instructions.

#### 16. [`crates/emulator-bench/tests/smoke.rs`](../../crates/emulator-bench/tests/smoke.rs) (Create)

*   **Type / Scope:** `< 1s` integration smoke suite and unit/regression tests executed by `just test`.
*   **Proposed Changes:**
    *   `#![allow(unused_crate_dependencies)]`.
    *   Each `#[tokio::test]` creates its own leaked `FirestoreProject` (`long_contention_timeout: false`) so parallel tests under `cargo test --workspace` do not race on `BENCH_ROOT`.
    *   Exercises all 21 scenarios under `ScaleMode::Smoke` asserting `update_time` advancement, `read_time` midpoint (`rev == 1`) vs. latest (`rev == 2`), `findNearest` counts, `> 1 MiB` multi-frame pipeline chunking (`4 × 320 KiB`), query/projection/`all_descendants`/aggregation/`ExecutePipeline` results, `init_reset_count` + `post_init_reset_count` (`0` in 4a, `2` in 4b/4c), and all 4 Suite 5 op classes plus deterministic `Code::Aborted` + `retry_transaction` contention recovery on Standard and Enterprise.
    *   Unit-tests `wire`, `pre_intern_ids` coverage across all 21 scenarios and modes, `cli` (`BenchReportCli`, `MemoryCli`, `bench_quick_from_env`), and `report` + `catalog`: `estimates.json` parsing, `unsupported schema_version` / missing file / `NaN` / `Infinity` errors, `> [!WARNING]` provenance and `residual_bytes > 4,096` banners, `~noise`/`faster`/`slower` closed-interval CI math, `0 -> 0 => 0.0%` vs. `0 -> >0 => n/a`, Peak `—` display, baseline `<name>` rejection (`..`, `/`, `.foo`, `> 200` bytes), `ScenarioParams` equality, atomic overwrite/cleanup, and `<sanitized_id>` mapping.

#### 17. [`crates/emulator-bench/README.md`](../../crates/emulator-bench/README.md) (Create)

*   **Type / Scope:** Contributor guide and crate boundary documentation.
*   **Proposed Changes:** Plain-English PR workflow, metric legend (`Scope: total` vs. `delta`, `Alloc Churn`, DHAT vs. OS RSS), `At t-end` vs. `At t-gmax` in DHAT Viewer (`--leak`), target separation, Linux Jemalloc parity vs. macOS system allocator, 5-item local run checklist, and adding scenarios.

#### 18. [`crates/README.md`](../../crates/README.md) (Modify)

*   **Type / Scope:** Workspace crates index documentation.
*   **Proposed Changes:** Add `emulator-bench` (linking `./emulator-bench/README.md`) under `Subdirectories & Boundaries`.

#### 19. [`README.md`](../../README.md) (Modify)

*   **Type / Scope:** Root repository blueprint documentation.
*   **Proposed Changes:** Add `emulator-bench` under `Subdirectories & System Boundaries` and document `just bench-save`, `just bench-compare`, `just bench-profile`, and `just bench-list` under `System Verification`.

---

### Per-Suite Workload and Schema Contract

All IDs below exist inside `pre_intern_ids(&root)` for `BENCH_ROOT = "projects/bench/databases/(default)"`.

| Suite | Collections and Doc IDs | Write / Seed RPC | Document Payload and Fields | Query / Pipeline / Listen / Txn Definition |
| --- | --- | --- | --- | --- |
| 1 (`mvcc`) | `col_mvcc_untouched` (`doc_0000..0099`), `col_mvcc_blobs` (`doc_0000..0009`), `col_mvcc_versions` (`doc_0000..0099`) | `Commit` (`WriteResult` only; no `UpdateDocument` doc clone) | #1: `rev: i64` + 16 KiB `body: StringValue` + `meta: MapValue` + `tags: ArrayValue`; #2: `rev: i64` + `blob: BytesValue` (950 KiB; Smoke 64 KiB, seeded rev 0 then updated `revs`×); #3–4: `doc_0000` seeded with 50 (Quick 10 / Smoke 2) revs | #3: `GetDocument` latest on `doc_0000`; #4: `GetDocument` with midpoint `read_time` (`revs / 2`: rev 25 Balanced, 5 Quick, 1 Smoke) |
| 2 (`vectors`) | `col_vec_update` (`doc_0000..0099`), `col_vec_1536` (`doc_0000..0999`), `col_vec_768` (`doc_0000..0999`) | `Commit` (pre-seed batched 100 docs/commit) | `embedding: VectorValue` (unit `1,536` or `768` dims; Smoke `16`), `category: StringValue("c0".."c9")` (`i % 10`, Smoke `i % 2` so `c0` matches `2` docs), `rev: i64`; #10 Smoke adds `pad: StringValue` (`320 KiB` × `4` docs) | #6–9: `RunQuery` `findNearest` (`distance_result_field: Some("dist")`, `limit: 20`; #8 prefilters `category == "c0"`); #10: `ExecutePipeline` (`"collection"` `col_vec_1536` -> `find_nearest` `COSINE` `limit: 200`, Balanced; Smoke `limit: 4` on `320 KiB` docs -> `> 1 MiB`) |
| 3 (`queries`) | `col_queries_flat` (`doc_0000..1999`), `parents` (`doc_0000..0019`), `parents/doc_XXXX/items` (`doc_0000..0099`) | `Commit` (batched 100 docs/commit) | Flat docs (~2 KiB): `bucket: i64 (0..9)`, `score: i64 (1..1000)`, `tag: StringValue`, `blob_text: 2 KiB StringValue`; Subcollections: `score: i64`, `tag: StringValue` | #11–12: `where bucket == 3 && score >= 200`, `order_by score DESC`, `limit(50)` (#12 selects `["bucket", "score"]`); #13: `all_descendants: true` on `items` (`where score >= 950`, `order_by score DESC`, `limit(50)`); #14–15: unordered `COUNT`/`SUM(score)`/`AVG(score)` on `bucket == 3`; #16: `ExecutePipeline` `"collection"` `col_queries_flat` -> `where` -> `sort score DESC` -> `limit(50)` |
| 4 (`listeners`) | `col_listen_few` (`doc_0000..0019`), `col_listen_many` (`doc_0000..1999`) | `Commit` (`commit_time` captured on #17 round commits) | ~1 KiB docs (`epoch: i64`, `active: bool`, `rank: i64`, `pad: 1 KiB StringValue`) | #17: `25` `DocumentTarget` (`doc_0000..0019` round-robin) + `25` equality `QueryTarget` (`active == true`, Quick `8+8`, Smoke `1+1`); each round commits all `N` docs atomically + awaits `wait_for_read_time(commit_time)` on all `L` streams. #18: 4 streams on `active == true` (10% = 200 match docs; 10 rounds flip 1 doc in/out + await `wait_for_read_time`). #19: 4 streams `where active == true order_by rank limit(50)` (10 rounds mutate 1 matched doc + await `wait_for_read_time`). |
| 5 (`multi_service`) | `tasks_svc_0..7` (`doc_0000..0024` each = 200 task docs), `col_counters` (`counter_00..counter_15` = 16 contention docs) | `Commit` + `BeginTransaction` + `GetDocument` + `RunQuery` | ~16 KiB per task doc (`status: "created"|"done"`, `svc: i64`, `seq: i64`, `payload: 16 KiB StringValue`), counter docs (`count: i64`, `updated_by: i64`) | 8 active `Listen` query streams (`tasks_svc_i` `where status == "created"`, Quick 4, Smoke 2). Pre-seeded `read_time` captured once at end of seed. Workers index ops round-robin `idx % 10`: `{0,3,7}` RMW `BeginTransaction` -> `GetDocument(counter_{w % 4})` -> `Commit` (retry `Code::Aborted` on `GetDocument` or `Commit` up to 10 attempts via `retry_transaction`, fail if exhausted); `{1,6}` atomic 5-doc non-transactional `Commit` toggling 1 task status; `{2,5,9}` `read_time` `RunQuery` on `tasks_svc_w`; `{4,8}` `GetDocument` on `counter_{idx % 16}` (Smoke `2 × 4 = 8` ops uses `{0,1,2,4}` per worker, hitting all 4 op classes). |

### Canonical Scenario Inventory (21 Scenarios)

Canonical IDs use 3 segments `<suite>/<scenario>/<edition>`, remaining identical across `Balanced`, `Quick` (`--quick`), and `Smoke` (`tests/smoke.rs`) while `ScenarioParams` and `denominator` record active mode parameters. Expected counts in Guards scale with active `docs`/`limit`/`revisions` across modes.

| # | Canonical ID (`<suite>/<scenario>/<edition>`) | Balanced (`Quick` / `Smoke`) | Denominator (Balanced) | DHAT Scope | Criterion Sampling | Semantic and Correctness Guards |
| --- | --- | --- | --- | --- | --- | --- |
| 1 | `mvcc/partial_update_untouched/standard` | 100 docs × 100 updates (`20×20` / `2×2`) | `per 100×100 run` | `Retention` | `iter_custom` (`Flat`, 1/sample) | Updates `rev`; asserts `update_time` advances (`fields_storage_eq` guard) |
| 2 | `mvcc/mutated_bytes_950k/standard` | 10 docs × 10 full updates, 950 KiB (`4×4` / `2×2, 64 KiB`) | `per 10×10 run` | `Retention` | `iter_custom` (`Flat`, 1/sample) | Allocates fresh `Bytes` inside window; sanity floor `retained_bytes >= docs * revs * blob_bytes` |
| 3 | `mvcc/point_get_latest/standard` | 100 docs × 50 revs; 1 `GetDocument` (`20×10` / `2×2`) | `per RPC` | `Peak` | `iter` | Smoke verifies `rev == revisions` (`50` Balanced / `2` Smoke) |
| 4 | `mvcc/point_get_read_time/standard` | 100 docs × 50 revs; midpoint `read_time` (`20×10` / `2×2`) | `per RPC` | `Peak` | `iter` | Smoke captures `revisions / 2` `update_time` (`25` Balanced / `1` Smoke) & asserts match |
| 5 | `vectors/storage_partial_update/standard` | 100 docs × 1,536 dims × 20 updates (`20×10` / `2×2, 16d`) | `per 100×20 run` | `Retention` | `iter_custom` (`Flat`, 1/sample) | ~300 MiB `Vec<Value>` buffers (21 retained versions × 1,536 × 96 B; compacted in PR 1); `update_time` advances |
| 6 | `vectors/find_nearest_cosine/standard` | 1,000 docs × 1,536 dims, Cosine `limit: 20` (`250` / `4, 16d`) | `per query` | `Peak` | `iter` | Unit vectors; Standard 4-pass Cosine scan (baseline `classify_vector_map` coordinate unpacking, finiteness check, `has_zero_norm` scans, and `compute_distance`; fused in PR 1); asserts `min(limit, docs)` (`20` / `4`) results |
| 7 | `vectors/find_nearest_cosine/enterprise` | 1,000 docs × 1,536 dims, Cosine `limit: 20` (`250` / `4, 16d`) | `per query` | `Peak` | `iter` | Unit vectors; Enterprise Cosine path; asserts `min(limit, docs)` (`20` / `4`) results |
| 8 | `vectors/find_nearest_euclidean_prefilter/standard` | 1,000 docs × 768 dims, `category == "c0"` + Euclidean `limit: 20` (`250` / `4, 16d`) | `per query` | `Peak` | `iter` | Prefiltered vector scan (`100` / `25` / `2` matches); asserts `min(limit, matches)` (`20` / `20` / `2`) results |
| 9 | `vectors/find_nearest_dot_product/standard` | 1,000 docs × 1,536 dims, `DOT_PRODUCT` `limit: 20` (`250` / `4, 16d`) | `per query` | `Peak` | `iter` | Unit vectors; covers `DotProduct` distance comparator; asserts `min(limit, docs)` (`20` / `4`) results |
| 10 | `vectors/find_nearest_pipeline/enterprise` | 1,000 docs × 1,536 dims, `ExecutePipeline` `COSINE` `limit: 200` (`250, lim 50` / `4×320 KiB, lim 4`) | `per pipeline` | `Peak` | `iter` | Balanced (~3.1 MiB) & Smoke (~1.3 MiB) assert `frame_count > 1` (`> 1 MiB` chunking) |
| 11 | `queries/structured_full/standard` | 2,000 docs, filter + `order_by` + `limit(50)`, full docs (`400` / `4`) | `per query` | `Peak` | `iter` | Fresh `Query::from_structured`; asserts `min(50, matches)` (`50` / `4`) docs |
| 12 | `queries/structured_projected/standard` | 2,000 docs, filter + `order_by` + `limit(50)`, 2-field `select` (`400` / `4`) | `per query` | `Peak` | `iter` | `Projection::project` filtering; asserts `min(50, matches)` (`50` / `4`) docs & 2 fields |
| 13 | `queries/all_descendants_query/standard` | 20 parents × 100 items = 2,000 docs, `all_descendants` (`10×40` / `2×2`) | `per query` | `Peak` | `iter` | Relative-path subcollection scanning across 20 subcollections |
| 14 | `queries/aggregation_count_sum_avg/standard` | 2,000 docs, unordered `COUNT`+`SUM`+`AVG` (`400` / `4`) | `per query` | `Peak` | `iter` | Verifies Standard aggregation counts and numeric totals |
| 15 | `queries/aggregation_count_sum_avg/enterprise` | 2,000 docs, unordered `COUNT`+`SUM`+`AVG` (`400` / `4`) | `per query` | `Peak` | `iter` | Exercises Enterprise canonical `__name__` primary-key sorting |
| 16 | `queries/pipeline_filter_sort_limit/enterprise` | 2,000 flat docs, `ExecutePipeline` `"collection"` + `where` + `sort` + `limit(50)` (`400` / `4`) | `per pipeline` | `Peak` | `iter` | Flat `"collection"` source stage; asserts `min(50, matches)` (`50` / `4`) docs |
| 17 | `listeners/many_listeners_few_docs/standard` | 50 streams (`25+25`), 20 docs × 20 rounds (`16, 10×5` / `2, 2×2`) | `per 20-round fan-out` | `Peak` | `iter_custom` (`Flat`, 1/sample) | Each round commits all `N` docs atomically; awaits `NoChange` on all streams; `post_init_reset_count == 0` |
| 18 | `listeners/few_listeners_many_docs_enter_leave/standard` | 4 equality streams, 2,000 docs, 10 membership flips (`2, 400×4` / `2, 4×2`) | `per 10-round reset` | `Peak` | `iter_custom` (`Flat`, 1/sample) | Full `QueryTarget::reset()` on each round; asserts `post_init_reset_count == rounds` (`10` / `4` / `2`) |
| 19 | `listeners/few_listeners_many_docs_ordered_reset/standard` | 4 non-`__name__` `order_by` streams, 2,000 docs, 10 match updates (`2, 400×4` / `2, 4×2`) | `per 10-round reset` | `Peak` | `iter_custom` (`Flat`, 1/sample) | Exercises `reset_on_update == true`; asserts `post_init_reset_count == rounds` (`10` / `4` / `2`) |
| 20 | `multi_service/simulated_stack/standard` | 8 services, 8 listeners, 8 workers × 100 ops = 800 total ops (`4, 200 total` / `2, 8 total`) | `per 800-op run` | `Retention` | `iter_custom` (`Flat`, 1/sample) | Wound-Wait pessimistic locking; cap-10 `Aborted` retries; ~400 events (`< 1,024`); closes listeners before `live` |
| 21 | `multi_service/simulated_stack/enterprise` | 8 services, 8 listeners, 8 workers × 100 ops = 800 total ops (`4, 200 total` / `2, 8 total`) | `per 800-op run` | `Retention` | `iter_custom` (`Flat`, 1/sample) | Optimistic concurrency validation + `aborted_retries` telemetry in DHAT and Criterion |

### Execution Phases & Checkpoints

1.  **Phase 1 — Workspace Configuration, Feature-Gated Skeleton, and CI Gate Exclusions:** Modify [`Cargo.toml`](../../Cargo.toml), [`Cargo.lock`](../../Cargo.lock), [`justfile`](../../justfile) (header + exclusions), and [`.cargo/mutants.toml`](../../.cargo/mutants.toml); create [`crates/emulator-bench/Cargo.toml`](../../crates/emulator-bench/Cargo.toml) (unconditional core deps only until Phase 2), `src/{lib.rs, catalog.rs, cli.rs, report.rs}` stubs, `src/bin/bench_report.rs`, `benches/{latency.rs, memory.rs}`, and `tests/smoke.rs`.
    *   *Checkpoint:* `just fmt-check && just clippy && just test` and `cargo build --release --no-default-features` exit `0` with zero warnings; `cargo run --no-default-features -p emulator-bench --bin bench-report -- list` prints all 21 IDs.
2.  **Phase 2 — Fixtures, Unary/Streaming `tower::Service` Wire Driver, and Suites 1–3:** Enable unary/streaming `harness` deps in `crates/emulator-bench/Cargo.toml`, implement `fixtures.rs`, `wire.rs` (unary/server-streaming), and Suites 1–3 (`16` scenarios) across `src/suites/`, `latency.rs`, `memory.rs`, and `smoke.rs`.
    *   *Checkpoint:* `just fmt-check && just clippy && just test` exit `0` with zero warnings (`emulator-bench` tests finish in `< 1s`); running `cargo bench -p emulator-bench --bench memory -- worker <id>` emits non-zero `retained_bytes` on Retention scenarios, non-zero `peak_bytes` on all 16 scenarios, and `residual_bytes <= 4,096 bytes`.
3.  **Phase 3 — Bidirectional `Listen` Streaming and Suites 4–5:** Enable `http-body` / `tokio-stream` `harness` deps if not yet added, implement `RawListenHandle` (`ListenControlFrame`) in `wire.rs` and Suites 4–5 (`5` scenarios) across `src/suites/`, `latency.rs`, `memory.rs`, and `smoke.rs`.
    *   *Checkpoint:* `just fmt-check && just clippy && just test` exit `0` with zero warnings (`0` `Lagged` resets, expected `post_init_reset_count`, clean EOF shutdown before `clear_database`); `memory` `worker` completes Suites 4–5 on the target host OS with exit `0` and valid JSON `MemoryMetrics`.
4.  **Phase 4 — `bench-report` Coordinator, `just` Recipes, and Documentation:** Complete `report.rs`, `bench_report.rs` (`save`, `compare`, `profile`, `list`), `justfile` benchmark recipes, report unit tests in `smoke.rs`, `crates/emulator-bench/README.md`, [`crates/README.md`](../../crates/README.md), and [`README.md`](../../README.md).
    *   *Checkpoint:* Full Verification Plan passes end to end.

### Verification Plan

*   **Compilation, Mid-Refactor Independence, & Release Parity:**
    *   `cargo build --release --no-default-features` exits `0` without compiling `criterion`, `dhat`, or `emulator-bench`.
    *   `cargo run --quiet --no-default-features --package emulator-bench --bin bench-report -- --help` compiles zero emulator crates (`emulator-database`, `emulator-grpc`, `googleapis`).
    *   `cargo bench --package emulator-bench --no-run` compiles both `latency` and `memory` binaries with zero warnings under `[profile.bench]`.
*   **Static Analysis, Formatting, & Lints:**
    *   `just fmt-check` and `just lint` (`cargo clippy --workspace --all-targets --all-features -- -D warnings`, `sdk-lint`, `ui-check`) exit `0` with zero warnings under `unsafe_code = "forbid"`.
*   **Unit, Smoke, & Conformance Tests:**
    *   `just test` (including `crates/emulator-bench/tests/smoke.rs` finishing in `< 1s`, `--no-default-features` excluding `emulator-bench`, and doctests) and `cargo test --workspace` exit `0`.
    *   `just sdk-test` passes without modifying `test-suite/`.
*   **Coverage & Mutation Exclusion Verification:**
    *   `just cov` completes with zero files matching `crates/emulator-bench/` executed or reported.
    *   `cargo mutants --workspace --list-files` lists zero files under `crates/emulator-bench/`, and `.cargo/mutants.toml` omits `emulator-bench` from `test_package` so `cargo-nextest` neither compiles nor runs `tests/smoke.rs`.
*   **End-to-End Local Benchmark Workflow & Budget Verification:**
    *   `just bench-list` prints all 21 3-segment canonical IDs across Suites 1–5.
    *   `just bench-save smoke_a --suite mvcc --quick && just clean && just bench-save smoke_b --suite mvcc --quick && just bench-compare smoke_a smoke_b --suite mvcc` rejects invalid baseline names (`../bad`, `feat/bad`) fail-fast before running benchmarks, preserves `smoke_a` across `just clean`, outputs two valid GitHub-Flavored Markdown tables with provenance header (`Scope`, `<bytes> (<blocks> allocs)`), shows `0%` delta on deterministic `mvcc` DHAT heap bytes, and marks unchanged A/A latency on an idle host as `~noise` (boundary math unit-tested in `tests/smoke.rs`).
    *   `just bench-profile mvcc/partial_update_untouched/standard` writes `<repo_root>/tmp/bench/dhat/mvcc__partial_update_untouched__standard.json` containing symbolized Rust frames (`At t-end` retained allocations), creates zero untracked files in repo root or `crates/emulator-bench/`, and creates no files in OS `/tmp`.
    *   Full Balanced `just bench-save full_check` completes in `<= 5 minutes` (each suite `<= 60s`), keeps each DHAT worker at `<= 600 MiB` peak heap, and reports `0` failed operations and `0` `Lagged` resets.

--------------------------------------------------------------------------------

*Drafted with EGM*
