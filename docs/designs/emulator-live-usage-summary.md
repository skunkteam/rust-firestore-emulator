# Live Usage Summary for Firestore Emulator

*   **Author:** Paco van der Linden (@pavadeli)
*   **Status:** Implemented
*   **Date:** 2026-11-30

--------------------------------------------------------------------------------

> [!NOTE]
> Extended by PR 3b ([`mvcc-structural-sharing.md`](./mvcc-structural-sharing.md)): [`crates/emulator-database/src/usage_summary.rs`](../../crates/emulator-database/src/usage_summary.rs) remains on `schemaVersion: 1` with zero JSON key changes, replacing subtractive top-level `deep_cloned_bytes` accounting with single-pass `PairState<'v> { Unshared, SharedAncestor, Paired(&'v Value) }` traversal in `walk_value_iterative` to measure arbitrary-depth `FieldMap`/`FieldEntry` pointer sharing (`0` deep-cloned bytes under `SharedAncestor`, `0` deep-cloned bytes on `BytesValue` and `MapValue::Vector` across all states, `O(1)` skipping of `Value::storage_eq_with_stack` on pointer-identical `FieldMap`/`FieldEntry` handles, and positive counting of non-refcounted keys and leaves under both `Unshared` and `Paired`). This enforces four exact `AdjacentVersionComparisons` invariants on `schemaVersion: 1`:
>
> 1. `0 <= unchangedDeepClonedLogicalBytes <= comparedDeepClonedLogicalBytes <= comparedLogicalBytes`
> 2. `unchangedDeepClonedLogicalBytes <= unchangedLogicalBytes`
> 3. `comparedLogicalBytes - unchangedLogicalBytes == changed_top_level_logical_bytes`
> 4. `comparedDeepClonedLogicalBytes - unchangedDeepClonedLogicalBytes == unshared_bytes_in_changed_top_level_fields`
>
> Caveat: `PairState::Paired` pairs `ArrayValue` elements strictly positionally only when lengths match (`usage_summary.rs`), falling back to `Unshared` on length changes or shifts; this conservatively over-estimates `comparedDeepClonedLogicalBytes` for `ArrayUnion`/`ArrayRemove`/reordered arrays whose map elements share `FieldMap::ptr_eq`, while preserving all four invariants (see [`crates/emulator-database/src/README.md`](../../crates/emulator-database/src/README.md)).

## Overview

`firestore-emulator` includes a synthetic benchmarking crate ([`crates/emulator-bench`](../../crates/emulator-bench/README.md)) with 21 scenarios across five suites (`mvcc`, `vectors`, `queries`, `listeners`, `multi_service`). Those scenarios allow repeatable local A/B comparisons, but contributors currently have no empirical view into how real downstream multi-service application stacks use the emulator in memory and over RPC.

This design specifies a zero-restart **Live Usage Summary** exposed via `GET` and `HEAD /emulator/v1/usage-summary` (compiled regardless of whether the `ui` Cargo feature is enabled) and a dedicated Web UI JSON download modal. Calling the endpoint inspects a running emulator and returns a versioned JSON snapshot (`schemaVersion: 1`) partitioned into three top-level sections:

1.  **`metadata`:** Schema version, emulator version, snapshot timestamp, process uptime, scan duration (`summaryGenerationMs`), non-secret startup configuration flags/timeouts, and an explicit `"containsResourceNames": true` marker.
2.  **`liveDatabases`:** Exact per-database and per-collection-path-template document lifecycle and MVCC version statistics, logical payload byte breakdowns alongside pointer-deduplicated `bytes::Bytes` blob and `Arc<[f64]>` vector backing memory, vector dimensions, deep-cloned adjacent-version structural-sharing headroom, and live transaction/lock/listener counts.
3.  **`cumulativeSinceBoot`:** Process-wide (unfiltered by `?database=`) lifecycle counters (`databaseClearsTotal`, `importsTotal`), monotonically non-decreasing Standard and Enterprise contention totals, and lock-free gRPC method counters under `rpcs.grpc` split by method and outcome (`ok`, `error`, `cancelled`, `inFlight`). HTTP REST and control-plane counters are excluded in v1 (`NG7`) to avoid adding per-route HTTP path-classification middleware while downstream multi-service stacks communicate over gRPC and `databaseClearsTotal`/`importsTotal` already track control-plane clears and imports, keeping `rpcs` extensible within `schemaVersion: 1`.

Because summaries are consumed internally first—and anonymized out-of-band before external sharing—the JSON serializes database resource names as [`RootRef`](../../crates/emulator-database/src/database/reference.rs) strings (`projects/{p}/databases/{d}/documents`, matching sibling `/emulator/v1` endpoints) and collapses nested subcollections into structural collection-path templates (`users/{doc}/orders`), while excluding concrete document IDs, document field values, query filter literals, and individual `ContentionEvent` records.

A separate follow-up design for private workload recording and replay (`.fsrec`) is out of scope here; empirical usage summaries gathered by this feature will inform whether and how that follow-up is built.

--------------------------------------------------------------------------------

## The Problem

Four current gaps prevent contributors from grounding memory and CPU optimizations in real multi-service usage:

1.  **No Empirical Visibility into Real Multi-Service Workloads:** Downstream multi-service stacks run data-seeding scripts, interactive simulations, and multi-test CI suites where dozens of independent services share one emulator instance—combining concurrent `onSnapshot` listeners, mixed reads and writes, large (for example, ~950 KiB) compressed or encrypted `bytes_value` blobs, and tens to hundreds of thousands of retained MVCC revisions. Predicting which collections, field types, revision depths, or RPC classes dominate memory and CPU solely from code inspection or synthetic fixtures in [`crates/emulator-bench`](../../crates/emulator-bench/README.md) is unreliable.
2.  **Live Allocator Profiling Distorts Active Multi-Service Sessions:** Running `dhat::Alloc` directly against a live multi-service stack introduces a global allocator mutex and per-allocation stack unwinding (substantial allocation and latency overhead). That overhead trips [`Timeouts::FAST`](../../crates/emulator-database/src/database/timeouts.rs) (2-second write timeouts), causes cascading transaction aborts, and alters concurrency patterns.
3.  **Incomplete and Resettable Contention Telemetry:** [`ContentionSummary`](../../crates/emulator-database/src/database/lock/contention.rs) tracks only four Wound-Wait metrics (`wounds_total`, `timeouts_total`, `upgrade_aborts_total`, `write_batch_retries_total`):
    *   Enterprise Edition [`OptimisticState::check_concurrency_violations`](../../crates/emulator-database/src/database/transaction.rs) returns `AbortReason::OptimisticWriteSkew` without updating `ContentionSummary`, leaving heavy Enterprise contention invisible.
    *   [`record_expired`](../../crates/emulator-database/src/database/lock/contention.rs) appends to the 256-entry ring buffer without incrementing any summary counter, and only runs when an expired session held lock resources.
    *   `DELETE /emulator/v1/contention`, [`FirestoreProject::clear_database`](../../crates/emulator-database/src/project.rs), and [`FirestoreProject::import_snapshot`](../../crates/emulator-database/src/project.rs) zero or drop per-database `ContentionHistory`, wiping contention totals across multi-test CI runs.
4.  **No Non-Blocking Storage-Shape or RPC-Mix Inspection Surface:** [`crates/emulator-http/src/routes/emulator.rs`](../../crates/emulator-http/src/routes/emulator.rs) exposes database listing, SSE events, binary `.fsemu` export/import (which capture only latest live documents and omit MVCC history), and live lock-queue inspection, but offers no endpoint or Web UI export to measure retained MVCC history, shared vs. unshared `bytes::Bytes` blobs ([`crates/googleapis/build.rs`](../../crates/googleapis/build.rs)) and `Arc<[f64]>` vectors ([`crates/googleapis/src/map_value.rs`](../../crates/googleapis/src/map_value.rs)), structural-sharing potential across adjacent versions, vector dimensions, or process-wide gRPC method mixes on a running emulator.

### Proposed Solution Summary

1.  Add a non-blocking, exact MVCC usage scanner in `crates/emulator-database` running in a single `tokio::task::spawn_blocking` worker guarded by a `Semaphore(1)` permit (`409 Conflict` on overlap), reading collections via synchronous `blocking_read()`, copying `Arc`-backed version handles under brief [`DocumentMeta`](../../crates/emulator-database/src/database/document.rs) read locks, and checking disconnect cancellation between collections, per document, and every 256 versions.
2.  Walk each stored version iteratively in a single pass—and compare adjacent stored versions iteratively without recursion—to compute logical payload sizes, vector dimensions, template-grouped pointer-deduplicated `bytes::Bytes` and `Arc<[f64]>` backing bytes, and refcounted-payload-excluding adjacent-version unchanged-field headroom, producing platform-uniform in-process metrics across macOS and Linux.
3.  Add process-wide, monotonically non-decreasing atomic contention and lifecycle counters on `FirestoreProject` (closing Enterprise optimistic write-skew and all active-slot expiration blind spots), plus lock-free gRPC method counters at the root transport boundary outside `emulator-database`.
4.  Expose `GET` and `HEAD /emulator/v1/usage-summary` in [`crates/emulator-http`](../../crates/emulator-http/src/routes.rs) (`RouterBuilder::build()` / [`emulator.rs`](../../crates/emulator-http/src/routes/emulator.rs)) with static-over-wildcard precedence above `DELETE /emulator/v1/{*ref}` (returning inline JSON with `Content-Disposition: inline; filename="..."`), and add an always-visible Web UI **Usage** topbar button with a compact modal displaying the resource-name notice and abortable download controls.

--------------------------------------------------------------------------------

## Goals

*   **G1 — Zero-Restart HTTP Summary Endpoint:** Expose `GET` and `HEAD /emulator/v1/usage-summary` on every running emulator (with and without the `ui` feature), returning inline `application/json` (`schemaVersion: 1`, `Content-Disposition: inline; filename="..."`) partitioned into `metadata`, `liveDatabases`, and process-wide `cumulativeSinceBoot`. Support optional repeatable `?database=` filtering on `liveDatabases` (`404 Not Found` on unknown targets without lazy database creation), `409 Conflict` when a scan is already running, `405 Method Not Allowed` for unsupported HTTP methods, and `HEAD` short-circuit validation without scanning.
*   **G2 — Non-Blocking, Exact Live Inspection:** Scan every document and MVCC version document-by-document off the Tokio worker pool using one single-flight `spawn_blocking` worker without holding document read locks during value traversal or inducing `Timeouts::FAST` (2-second) write timeouts, stopping at the next collection, document, or 256-version check on client disconnect.
*   **G3 — Exact, Storage-Refactor-Resilient Memory Signals:** Report exact per-database and per-collection-path-template metrics split into structural shape and live runtime counts:
    *   *Storage & MVCC shape:* `liveDocuments`, `deletedTombstoneDocuments`, `emptyDocumentShells`, `totalVersions`, `storedVersions`, `deletedTombstones`, `maxVersionsPerDocument`, and 8-bucket `versionDepthHistogram`.
    *   *Payloads & structural sharing:* `livePayload` and `allVersionsPayload` (logical payload bytes by field key and all 13 `Value` buckets, pointer-deduplicated `bytes::Bytes` blob and `Arc<[f64]>` vector counts/bytes, sparse `vectorDimensions`), plus `adjacentVersionComparisons` reporting total compared and unchanged logical bytes alongside `comparedDeepClonedLogicalBytes` and `unchangedDeepClonedLogicalBytes` (excluding refcount-backed `BytesValue` and `VectorValue` payloads at any nesting depth).
    *   *Runtime state:* `settings` (`edition`, `concurrencyMode`), `activeTransactions` and `activePessimisticTransactions` (covering both `Active` and `Committing` slots after reaping), `activeListeners`, and `contendedDocuments`.
*   **G4 — Complete Monotonic Contention Telemetry:** Record `optimisticWriteSkewAbortsTotal` and `expiredTransactionsTotal` (across all active-slot expiration sites and all live databases prior to snapshot read) alongside all four Wound-Wait counters in process-wide, monotonically non-decreasing atomic counters that survive `clear_database`, `import_snapshot`, and `DELETE /emulator/v1/contention`.
*   **G5 — Lock-Free Cumulative gRPC Telemetry:** Count all 17 Firestore gRPC methods (plus `other`) split by `ok`/`error`/`cancelled`/`inFlight` using plain atomic counters at the root HTTP/2 boundary with zero added per-request heap allocations on gRPC responses and zero changes to `emulator-grpc`. Verify overhead and bounds via compile-time type signatures, transport unit tests, and benchmark regression checks across storage and protobuf hot paths.
*   **G6 — Collection-Level Attribution Without Document Payload Exposure:** Emit real database [`RootRef`](../../crates/emulator-database/src/database/reference.rs) names (`projects/{p}/databases/{d}/documents`) and structural collection-path templates (`users/{doc}/orders`) while excluding concrete document IDs, document field values, and individual [`ContentionEvent`](../../crates/emulator-database/src/database/lock/contention.rs) records (which contain concrete document paths and transaction/session IDs), and marking every summary with `"containsResourceNames": true`.
*   **G7 — Always-Visible Web UI Download Modal:** Add an always-visible **Usage** button in the Web UI topbar opening a compact modal that displays the resource-name notice and triggers an abortable `.json` download for **All Databases** (including when zero databases exist) or **Current Database** (when active), verified by `just ui-check` and `just ui-test`.

--------------------------------------------------------------------------------

## Non-Goals

*   **NG1 — Workload Recording and Replay (`.fsrec`):** Recording live wire traffic (`--record`), defining a `.fsrec` container format, building a replay benchmark driver, or adding a `REC` UI indicator are out of scope and deferred to a separate follow-up design.
*   **NG2 — Built-In Anonymization or Redaction Modes:** Opaque identifier hashing (`db_0`, `col_0`) inside the endpoint is out of scope for v1; anonymization for external sharing is handled out-of-band, and an opt-in query parameter can be added later without breaking `schemaVersion: 1`.
*   **NG3 — Concrete Document IDs, Field Values, and Individual Contention Events:** The summary never exports concrete document IDs, document field values, query filter literals, or individual `ContentionEvent` records.
*   **NG4 — OS Process RSS, Stop-the-World Snapshots, or Embedded Allocator Profiling:** OS process RSS is omitted to keep the endpoint platform-uniform across macOS and Linux without `unsafe` FFI or subprocess spawning (reconciling against OS RSS remains external via `ps`, Docker stats, or Activity Monitor). Live scanning also does not freeze concurrent writers across databases and does not compile `dhat::Alloc` into the server binary.
*   **NG5 — Storage or Query Engine Optimizations:** Implementing cold-variant boxing (PR 2), MVCC structural sharing on non-refcounted fields (PR 3), or revision pruning is out of scope (compact `Arc<[f64]>` vector storage is already landed per [`compact-vector-memory.md`](./compact-vector-memory.md)); this design produces the empirical baseline to guide those changes.
*   **NG6 — In-UI Charts or Analytics Views:** Rendering interactive charts, histograms, or dashboards inside the Web UI is out of scope; the Web UI triggers a `.json` download for analysis in editors, `jq`, or scripts.
*   **NG7 — HTTP REST and Control-Plane RPC Counters:** Tracking per-route HTTP counters (`rpcs.rest` for `/v1/projects` and `rpcs.controlPlane` for `/emulator/v1`) is deferred from v1 to avoid adding per-route HTTP path-classification middleware while downstream multi-service workloads communicate over gRPC and `databaseClearsTotal`/`importsTotal` already track control-plane clears and imports. Nesting v1 counters under `cumulativeSinceBoot.rpcs.grpc` keeps `rest` and `controlPlane` additive within `schemaVersion: 1`.

--------------------------------------------------------------------------------

## Open Questions

No open questions remain: OS RSS omission, unsampled single-worker `spawn_blocking` scanning, process-wide `cumulativeSinceBoot` telemetry with gRPC-only method counters (`rpcs.grpc`) in v1, direct `RootRef` serialization on `liveDatabases[].name`, server-side `Content-Disposition: inline; filename="..."`, and the always-visible Web UI **Usage** modal are settled and specified across Technical Plan §1–§8.

--------------------------------------------------------------------------------

## Critical User Journeys (CUJs)

### CUJ 1: Capture Live Memory and MVCC Shape via Web UI

*   **Given:** A developer is running `firestore-emulator` with the default Web UI enabled against a local multi-service application stack that has seeded documents, nested subcollections, ~950 KiB `bytes_value` blobs, `VectorValue` fields, and active `onSnapshot` listeners (or zero databases remaining after clearing test state).
*   **When:** The developer clicks **Usage** in the Web UI topbar, reviews the modal notice stating that database and collection-template names are included (with no document IDs or field values), and clicks **All Databases** or **Current Database** (optionally clicking **Cancel** to abort an in-flight download).
*   **Then:** Once the scan completes, the browser downloads a server-named `schemaVersion: 1` `.json` file (`Content-Disposition: inline; filename="..."`), displays a completion toast, and closes the modal without interrupting active services or SSE streams; clicking **Cancel** mid-download aborts the `fetch` request, returns the modal to idle without showing an error banner, and releases the server worker.

### CUJ 2: Collect Cumulative gRPC and Contention Telemetry in a Headless CI Suite

*   **Given:** A CI job runs `firestore-emulator` compiled with `--no-default-features` (no Web UI) across a multi-test suite that executes Standard and Enterprise transactions, triggers optimistic write-skew and expired-transaction aborts, imports checkpoints, and clears databases between tests—leaving zero live databases when the suite finishes.
*   **When:** A CI teardown step runs `curl -sf http://127.0.0.1:8080/emulator/v1/usage-summary | jq .` before stopping the emulator.
*   **Then:** The endpoint returns `200 OK` with `Content-Type: application/json`, `Content-Disposition: inline; filename="firestore-emulator-usage-summary-{UTC}.json"`, an empty `liveDatabases` array, and non-zero process-wide `cumulativeSinceBoot` counters preserving `rpcs.grpc` counts (`ok`/`error`/`cancelled`/`inFlight` across all 17 gRPC methods + `other`), `databaseClearsTotal`, `importsTotal`, and monotonic contention totals including `optimisticWriteSkewAbortsTotal` and `expiredTransactionsTotal`.

### CUJ 3: Filter Specific Databases Without Lazy Creation or Route Shadowing

*   **Given:** A running emulator contains `projects/p/databases/app` and `projects/p/databases/audit`.
*   **When:**
    1.  A script requests `GET /emulator/v1/usage-summary?database=projects/p/databases/app`.
    2.  A script requests `GET /emulator/v1/usage-summary?database=projects/p/databases/missing`.
    3.  A client sends `DELETE /emulator/v1/usage-summary`.
*   **Then:**
    1.  The response returns `200 OK` with only `"projects/p/databases/app/documents"` in `liveDatabases`, while `cumulativeSinceBoot` remains process-wide.
    2.  The missing-database request fails with `404 Not Found` in the standard [`RestError`](../../crates/emulator-http/src/error.rs) JSON envelope (`{ "error": { "code": 404, "message": "...", "status": "NOT_FOUND" } }`) and does not lazily create `projects/p/databases/missing`.
    3.  The `DELETE` request fails with `405 Method Not Allowed` (`Allow: GET, HEAD`) instead of matching the catch-all database/document deletion route `DELETE /emulator/v1/{*ref}`.

### CUJ 4: Protect Live Writers and Handle Concurrent Scans or Disconnects on Large Sessions

*   **Given:** A live session has accumulated 100,000+ MVCC document revisions while concurrent services continuously commit updates under `Timeouts::FAST` (2-second write timeouts).
*   **When:**
    1.  Engineer A calls `GET /emulator/v1/usage-summary` while Engineer B sends a second overlapping `GET /emulator/v1/usage-summary` before the first scan finishes.
    2.  Engineer A disconnects mid-scan, then retries immediately after the worker exits.
*   **Then:**
    1.  Engineer A's scan clones only `Arc`-backed version handles under brief `DocumentMeta` read locks and aggregates all observed documents on one `spawn_blocking` worker off Tokio worker threads; active writers observe no timeout spike, and Engineer B receives `409 Conflict (ABORTED)` immediately instead of queueing another scan.
    2.  When Engineer A disconnects, the cancellation flag stops the blocking worker by the next collection, document, or 256-version checkpoint and releases the single-flight permit when the worker exits.

### CUJ 5: Preserve Collection-Level Attribution Without Leaking Document IDs or Contention Details

*   **Given:** A database contains 10,000 parent documents under `users/{userId}` with nested subcollections `users/{userId}/orders/{orderId}` holding sensitive string and byte payloads, plus recorded lock `ContentionEvent` records (containing concrete document paths and session IDs) in `ContentionHistory`.
*   **When:** An engineer exports the usage summary via HTTP or the Web UI.
*   **Then:** All 10,000 nested subcollections collapse into a single structural template entry `"users/{doc}/orders"` (`collectionInstances: 10000`, bounding JSON size to schema cardinality), `metadata.containsResourceNames` is `true`, and the raw serialized JSON contains zero concrete document IDs, zero document field values, and zero individual `ContentionEvent` entries.

--------------------------------------------------------------------------------

## Technical Plan (Architecture)

### 1. System Architecture and Crate Boundaries

Live Usage Summary spans five workspace components (`crates/googleapis`, `crates/emulator-database`, `crates/emulator-http`, root `src/`, and `ui/`) plus black-box verification in `crates/emulator-tests`, without adding workspace crates, altering existing public entrypoints, or leaking gRPC wire taxonomy into `emulator-database`:

```text
                       TCP (HTTP/1.1 + HTTP/2)
                                 |
                        [ src/lib.rs ]
                 creates Arc<GrpcRpcCounters> once
                         /              \
           gRPC request /                \ HTTP request
                       v                  v
          +---------------------+  +-------------------------------+
          | GrpcMetricsService  |  | emulator-http RouterBuilder   |
          | (src/grpc_metrics)  |  | with_grpc_rpc_snapshot(...)   |
          |  - 17 paths + Other |  |  - build(): typed             |
          |  - GrpcRpcCounters  |  |    GET/HEAD /usage-summary    |
          |  - GrpcMetricsBody  |  |  - Crate-private JSON models  |
          +----------+----------+  +-------+---------------+-------+
                     |                     |               |
                     v                     |               | (ui feature)
          +---------------------+          |               v
          | emulator-grpc       |          |        +--------------+
          | (UNCHANGED API)     |          |        | Web UI (ui/) |
          +----------+----------+          |        | Usage modal  |
                     |                     |        +--------------+
                     v                     v
           +-----------------------------------------------+
           | emulator-database (FirestoreProject)          |
           |  - ProjectTelemetry (AtomicU64 totals)        |
           |  - usage_summary_semaphore (Semaphore(1))     |
           |  - Single spawn_blocking scanner              |
           +-----------------------------------------------+
```

Key boundary invariants:

*   **`crates/emulator-database` remains transport-agnostic:** It owns `ProjectTelemetry` (monotonic contention and clear/import totals), process config/boot metadata, and the exact MVCC storage scanner (`FirestoreProject::usage_summary`), and reuses [`GenericDatabaseError`](../../crates/emulator-database/src/error.rs) and [`DatabaseSettings`](../../crates/emulator-database/src/config.rs). It knows nothing about gRPC method names or HTTP headers.
*   **`crates/emulator-grpc` requires zero changes:** `emulator_grpc::service(project)` keeps its exact signature and zero-overhead path for `emulator-bench`. `src/grpc_metrics.rs` cohesively owns `GrpcMethod`, `GrpcRpcCounters`, `GrpcInFlightGuard`, `GrpcMetricsService`, `GrpcMetricsFuture`, and `GrpcMetricsBody` at the `tonic::service::Routes` boundary in `src/lib.rs`.
*   **`crates/emulator-http` runtime `[dependencies]` stay free of `http-body` and `tower` (`tower` remains test-only in `[dev-dependencies]`):** `crates/emulator-http` exposes only minimal read-only `GrpcRpcSnapshot` and `RpcOutcomeCounts` DTOs plus an additive `RouterBuilder::with_grpc_rpc_snapshot` callback (defaulting to zeroed counters when omitted). `RouterBuilder` keeps its existing `/emulator/v1` and `/v1/projects` route composition unchanged, mounts `/emulator/v1/usage-summary` directly inside `RouterBuilder::build()` with typed route state instead of wrapping unrelated HTTP routes in a global `Extension` layer, and keeps HTTP JSON envelope structs crate-private alongside sibling `/emulator/v1` response types.
*   **`src/lib.rs` avoids extra per-request heap allocations and `'static` leaks:** `run(...)` and `run_with_shutdown_grace(...)` keep their signatures and create one `Arc<GrpcRpcCounters>` per server run. Because [`MultiplexLayer`](../../src/multiplex.rs) requires both its gRPC and HTTP inner services to return the same response `Body` type, `src/lib.rs` wraps `grpc_routes` in `GrpcMetricsBody<tonic::body::Body>` (metered gRPC path) and wraps `rest_router` bodies in `GrpcMetricsBody::passthrough` (unmetered HTTP pass-through), avoiding extra response boxing on gRPC calls with no change to `src/multiplex.rs`.
*   **`crates/googleapis` adds iterative equality with safe identity fast paths:** [`Value::storage_eq`](../../crates/googleapis/src/value_ext.rs) (plus `fields_storage_eq`) and [`MapValue::storage_eq`](../../crates/googleapis/src/map_value.rs) convert to an explicit iterative container stack under `unsafe_code = "forbid"` with a zero-allocation scalar fast path and safe `(as_ptr, len)` `BytesValue` identity shortcut alongside `MapValue`'s existing `Arc::ptr_eq` vector check, preventing both O(N) shared-blob scans and stack overflow on deeply nested maps.

### 2. Non-Blocking Exact MVCC Scanner and Concurrency Control

Walking 100,000+ MVCC document versions on Tokio worker threads under synchronous `std::sync::RwLock<DocumentContents>` read guards ([`crates/emulator-database/src/database/document.rs`](../../crates/emulator-database/src/database/document.rs)) would stall `DocumentMeta::apply_sealed_commit` writers and trigger `Timeouts::FAST` (2-second write timeouts).

The scanner in `crates/emulator-database/src/usage_summary.rs` executes async validation up front and runs the entire storage scan on one single-flight `tokio::task::spawn_blocking` worker:

```text
Async Request Path (Tokio worker)              Single Blocking Worker (spawn_blocking)
---------------------------------              ---------------------------------------
0. Validate explicit ?database= targets
   under one read lock (validate_existing_
   databases, shared with HEAD; 404 before
   409; no lazy create)
1. try_acquire_owned() on Semaphore(1)
   -> Err => 409 Conflict (ABORTED)
2. Single databases read lock:
   resolve target DBs & all live DBs
3. Reap due txns across ALL live DBs
   (even if 0 target DBs remain)
4. If 0 target DBs -> skip worker
5. Arm CancelOnDrop & move permit,             Holds OwnedSemaphorePermit until exit
   targets, cancelled --------------------->   For each target DB (ordered by RootRef):
                                                 - If db.is_cleared(), drop db & omit
                                                 - Snapshot O(1) DB runtime metrics
                                                 - Snapshot & group collections by
                                                   structural template
                                                 - Copy doc & version handles via
                                                   brief blocking reads into single
                                                   reused handle buffers per col/doc
                                                 - Iterative single-pass walk; check
                                                   cancelled & db.is_cleared() per
                                                   col, doc, & 256 versions
                                                 - Check final db.is_cleared() on DB
6. Await JoinHandle (JoinError => 500) <------ Return Vec<DatabaseUsageSummary>;
   Disarm CancelOnDrop; snapshot               Drop OwnedSemaphorePermit on exit
   ProjectTelemetry & Config; return
```

Concurrency, lifecycle, and safety guarantees:

*   **Worker-Bound Single-Flight Guard & Panic-Free Contract:** Before contending on the scan semaphore, `collect_project_usage_summary` validates any explicit `?database=` targets via [`FirestoreProject::validate_existing_databases`](../../crates/emulator-database/src/project.rs) (`404 Not Found` before `409 Conflict`, matching `HEAD`). `FirestoreProject` owns a `1`-permit semaphore (`try_acquire_owned()` returns `409 Conflict (ABORTED)` immediately while a scan is active). Because `[profile.release]` sets `panic = "abort"` ([`Cargo.toml`](../../Cargo.toml)), the primary production protection is a panic-free blocking scanner contract (saturating arithmetic across all byte/count accumulators, zero `.unwrap()`/`.expect()`/unchecked indexing on runtime data, and `PoisonError::into_inner` lock recovery); under unwind profiles (debug/test) and runtime shutdown cancellation, owning the permit releases it on exit/unwind and `JoinError` maps explicitly to HTTP `500 INTERNAL`.
*   **Single-Lock Resolution, All-Database Pre-Scan Reaping & Post-Scan Telemetry:** One `databases` read lock resolves both `?database=` target handles and all live database handles via a lock-held helper (`resolve_existing_databases_locked`, shared by `validate_existing_databases` and `prepare_export`'s lock-bound timestamp capture). After dropping the guard, the async path reaps expired transactions across **all** live databases unconditionally (using `reap_if_due()`'s single-atomic fast path when nothing is due)—even when zero filtered targets remain—so `expiredTransactionsTotal` stays complete. If targets are non-empty, `ProjectTelemetry` is snapshotted immediately after the blocking worker completes so `liveDatabases`, `cumulativeSinceBoot`, and `rpcs.grpc` align chronologically.
*   **Disconnect Cancellation:** Dropping the HTTP handler future on client disconnect signals cancellation (`Release`/`Acquire` ordering); disarming on normal completion prevents spurious flags. The blocking worker checks cancellation between collections, before each document, and every 256 MVCC versions.
*   **Synchronous Write-Lock Invariant (`SyncWriteMap`):** Both `FirestoreDatabase::collections` and `Collection::documents` wrap `tokio::sync::RwLock<HashMap<...>>` inside the private [`utils::SyncWriteMap`](../../crates/emulator-database/src/utils.rs) type, enforcing synchronous closure-/clone-only production access at compile time so lock guards can never be held across `.await` points (while preserving existing `#[cfg(test)]` pause barriers behind `write_guard_for_test`), and exposing `spawn_blocking`-only `blocking_read()` snapshot helpers (`snapshot_collections_blocking()`, `copy_docs_into_blocking()`) into a single reused handle buffer without two-task async channels.
*   **Handle-Clone-Only Per-Document Lock Window:** Copying retained `DocumentVersion` entries clones only `Arc`-backed handles via [`DocumentMeta::read_latest_uncontended`](../../crates/emulator-database/src/database/document.rs) (where `"uncontended"` means bypassing `LockManager` document locks rather than a non-blocking `try_read`, passing `&DocumentContents` with all retained MVCC versions to a closure that populates a cleared-per-document handle buffer) and drops the `RwLockReadGuard` before any `Value` traversal.
*   **Mid-Scan `clear_database` / `import_snapshot` Safety:** Because [`FirestoreDatabase::mark_cleared`](../../crates/emulator-database/src/database.rs) clears transactions, listeners, and locks while leaving collections populated until the cleared `Arc<FirestoreDatabase>` drops, the worker checks `db.is_cleared()` before snapshotting O(1) state, before each collection, before each document, every 256 MVCC versions, and once more right after scanning a database's collections before emitting it—dropping cleared handles early and omitting cleared databases from `liveDatabases`. Concurrent writes on non-cleared databases remain non-atomic, per-document observations (eventually consistent across documents) without Wound-Wait freezing.

### 3. Structural Collection-Path Templates and Storage Metrics

#### Structural Collection-Path Templates

In [`crates/emulator-database/src/database/reference.rs`](../../crates/emulator-database/src/database/reference.rs), `CollectionRef.collection_id` stores the relative collection path (for example `"users"` or `"users/user_0001/orders"`), where segments alternate `collection / document / collection / ...` (even indices are collection IDs; odd indices are document IDs). Replacing every odd-indexed segment with `"{doc}"` collapses all concrete subcollection instances sharing one schema path into one `CollectionTemplateUsage` entry (counted in `collectionTemplateCount` and sorted lexicographically by `pathTemplate`), counting every present `Collection` instance (including empty ones) toward `collectionInstances`. Zero concrete document IDs enter the summary.

#### Document, MVCC, and Live Runtime Counts

Per database (ordered by [`RootRef`](../../crates/emulator-database/src/database/reference.rs) tuple order `(project_id, database_id)`) and rolled up per collection template where applicable:

*   **Document lifecycle breakdown:**
    *   `liveDocuments`: `DocumentMeta` entries whose latest version is `DocumentVersion::Stored(_)`.
    *   `deletedTombstoneDocuments`: `DocumentMeta` entries whose latest version is `DocumentVersion::Deleted(_)`.
    *   `emptyDocumentShells`: `DocumentMeta` entries with `versions.is_empty()` (created when a persisting write allocates [`DocumentMeta`](../../crates/emulator-database/src/database/document.rs) via [`get_doc_meta`](../../crates/emulator-database/src/database/commit.rs) and subsequently fails preconditions/validation or aborts before appending a version; point lookups and locks do not allocate shells).
*   **MVCC version retention:**
    *   `totalVersions`, `storedVersions`, `deletedTombstones`, `maxVersionsPerDocument`.
    *   `versionDepthHistogram`: fixed bucket map (`"0"`, `"1"`, `"2-4"`, `"5-16"`, `"17-64"`, `"65-256"`, `"257-1024"`, `"1025+"`) counting `DocumentMeta` entries by retained version count.
*   **Live database runtime state (O(1) per-database reads inside worker):**
    *   `settings`: `{ edition, concurrencyMode }` from `db.settings()` (`edition`: `"STANDARD"` | `"ENTERPRISE"`, `concurrencyMode`: `"PESSIMISTIC"` | `"OPTIMISTIC"`).
    *   `activeTransactions` and `activePessimisticTransactions`: active + commit-phase transaction counts (`TxnSlot::Active` + `TxnSlot::Committing { pessimistic }`) after `reap_if_due()`, maintaining O(1) committing counts on `RunningTxnMap` (zeroed on `clear_all`) so transactions acquiring write locks during commit appear alongside pre-commit active transactions.
    *   `activeListeners`: subscriber count on [`EventChannel`](../../crates/emulator-database/src/database.rs) (`sender.receiver_count()` when `Active`, `0` when `Idle`/`Cleared`).
    *   `contendedDocuments`: queued-waiter document count from [`LockTable`](../../crates/emulator-database/src/database/lock/table.rs).

#### Single-Pass Iterative Payload Sizing and `VectorValue` Isolation

To remain stable across storage refactors and avoid stack overflow on deeply nested maps (note write validation in [`validation.rs`](../../crates/emulator-database/src/database/validation.rs) does not enforce a 20-level map depth limit), both per-version payload sizing and adjacent-version [`Value::storage_eq`](../../crates/googleapis/src/value_ext.rs) / [`MapValue::storage_eq`](../../crates/googleapis/src/map_value.rs) equality execute **iteratively** via explicit reused stacks. Each `StoredDocumentVersion` is walked **once** accumulating `allVersionsPayload` and, for the latest stored version of each live document, `livePayload` together:

*   Top-level document field names sum into `fieldKeyBytes`.
*   Each `Value` is attributed to one of 12 Firestore value buckets (plus `other` for unset or non-storable variants):
    *   `null`: `0` bytes (`count += 1`)
    *   `boolean`: `1` byte
    *   `integer`: `8` bytes
    *   `double`: `8` bytes
    *   `timestamp`: `12` bytes (`i64` seconds + `i32` nanos)
    *   `geoPoint`: `16` bytes (`f64` latitude + `f64` longitude)
    *   `string`: UTF-8 byte length
    *   `bytes`: slice byte length
    *   `reference`: UTF-8 byte length
    *   `vector`: when a [`MapValue`](../../crates/googleapis/src/map_value.rs) (`googleapis::google::firestore::v1::MapValue`) returns `Some(coords)` from `map.as_vector_arc()`, attribute `coords.len().saturating_mul(8)` bytes solely to `vector`, increment sparse `vectorDimensions[coords.len()]` (`BTreeMap`), and deduplicate its `(coords.as_ptr() as usize, coords.len())` span into `uniqueVectors` / `uniqueVectorBackingBytes`.
    *   `array`: `0` own bytes (`count += 1`), pushing child elements onto the iterative stack.
    *   `map`: when a `MapValue` returns `Some(fields)` from `map.as_fields()` (guaranteed by `MapValue` invariants never to hold a valid vector; regular maps and malformed `__vector__` maps remain inline), sum immediate UTF-8 child key byte lengths (`count += 1`), and push child values onto the iterative stack.
    *   `other`: `0` bytes (`count += 1`) for `None` or non-storable expression variants (`FieldReferenceValue`, `VariableReferenceValue`, `FunctionValue`, `PipelineValue`).
*   **Exact accounting identity:** `totalLogicalBytes == fieldKeyBytes + sum(byValueType[*].logicalBytes)`.

#### Template-Grouped Pointer-Deduplicated Backing Memory (`bytes::Bytes` and `Arc<[f64]>`)

Because both `Value.bytes_value` (`bytes::Bytes`, [`crates/googleapis/build.rs`](../../crates/googleapis/build.rs)) and compact `MapValue` vectors (`Arc<[f64]>`, [`crates/googleapis/src/map_value.rs`](../../crates/googleapis/src/map_value.rs)) are shared across untouched MVCC versions at any nesting depth by [`apply_updates`](../../crates/emulator-database/src/database/commit.rs) via O(1) reference-count bumps, pointer-span deduplication tracks unique backing memory for both types:

*   Grouping collections upfront by structural template allows clearing and reusing active-template dedup maps while merging `livePayload` and `allVersionsPayload` span tracking into paired span maps (one database-wide, one active-template) for blobs (`uniqueBytesBlobs`, `uniqueBytesBackingBytes`) and vectors (`uniqueVectors`, `uniqueVectorBackingBytes`).
*   When a `(ptr, len)` span first appears in an older historical version, it enters the span map as historical-only (counted in `allVersionsPayload`) and flips to live (adding to `livePayload`) if later observed in a live version. Because shared `Bytes` or `Arc<[f64]>` spans across multiple templates are counted once at database scope and once per referencing template, `db.uniqueBytesBlobs <= sum(template.uniqueBytesBlobs)` and `db.uniqueVectors <= sum(template.uniqueVectors)`.
*   Empty `bytes::Bytes` slices (`len == 0`) are skipped from `(ptr, len)` backing-span dedup (still counted in `byValueType.bytes.count`), whereas compact `MapValue::Vector` slices always hold `1..=2,048` elements (`len > 0`). `(ptr, len)` dedup counts distinct `Bytes` sub-slices separately, `uniqueBytesBackingBytes` reports deduplicated slice lengths rather than underlying `prost` zero-copy gRPC frame buffer capacity ([`crates/emulator-bench/README.md`](../../crates/emulator-bench/README.md)), and `uniqueVectorBackingBytes` reports deduplicated coordinate slice bytes (`coords.len() * 8`) excluding the 16-byte `Arc` refcount header and allocator overhead.

#### Adjacent-Version Unchanged-Field Ratios (Structural-Sharing Headroom)

For every adjacent pair `(versions[i - 1], versions[i])` where both entries are `DocumentVersion::Stored` (pairs crossing a `DocumentVersion::Deleted` tombstone are skipped), `adjacentVersionComparisons` evaluates every top-level field of the newer version `versions[i]`:

*   `comparedTransitions`: count of evaluated `Stored -> Stored` transitions.
*   `comparedFields` and `comparedLogicalBytes`: total top-level field count and total field bytes (`field_key_bytes + value_logical_bytes`) summed across `versions[i]`'s top-level fields.
*   `comparedDeepClonedLogicalBytes`: `comparedLogicalBytes` minus all refcount-backed `BytesValue` byte lengths and compact `VectorValue` coordinate byte lengths nested at any depth inside those fields of `versions[i]`.
*   `unchangedFields`, `unchangedLogicalBytes`, and `unchangedDeepClonedLogicalBytes`: the matching sums for top-level fields of `versions[i]` whose key also exists in `versions[i - 1]` and where iterative `Value::storage_eq` returns `true` (hitting O(1) pointer equality on both refcount-shared `bytes::Bytes` and `Arc<[f64]>` vectors). `unchangedDeepClonedLogicalBytes` subtracts all nested `BytesValue` and compact `VectorValue` byte lengths in unchanged fields—isolating deep-cloned `String`, regular `MapValue`, `ArrayValue`, and scalar payloads alongside cloned top-level `String` field key lengths across all unchanged fields, while unshared duplicate blobs or overwritten vectors remain visible by comparing `allVersionsPayload.byValueType.{bytes,vector}.logicalBytes` against `uniqueBytesBackingBytes` and `uniqueVectorBackingBytes`.

### 4. Monotonic Project-Level Contention and Lifecycle Telemetry

[`FirestoreProject`](../../crates/emulator-database/src/project.rs) retains startup [`FirestoreConfig`](../../crates/emulator-database/src/config.rs), resolved [`Timeouts`](../../crates/emulator-database/src/database/timeouts.rs), boot timestamp, and 8 monotonically non-decreasing atomic counters wired into every database's [`LockManager`](../../crates/emulator-database/src/database/lock/mod.rs) and [`RunningTransactions`](../../crates/emulator-database/src/database/transaction/registry.rs):

| Counter Field | Increment Site | Notes |
| --- | --- | --- |
| `database_clears_total` | [`FirestoreProject::clear_database`](../../crates/emulator-database/src/project.rs) | Incremented only when removing an existing database succeeds. |
| `imports_total` | [`FirestoreProject::import_snapshot`](../../crates/emulator-database/src/project.rs) | Incremented inside the databases write lock after swapping in non-empty imported databases (cancel-safe for CLI `--import` and `POST /emulator/v1/import`). |
| `wounds_total` | [`LockManager`](../../crates/emulator-database/src/database/lock/mod.rs) | Incremented by wound count during contention recording when the database is not cleared. |
| `timeouts_total` | [`LockManager`](../../crates/emulator-database/src/database/lock/mod.rs) | Covers `ReadTimeout`, `WriteTimeout`, and write-batch timeouts when the database is not cleared. |
| `upgrade_aborts_total` | [`LockManager`](../../crates/emulator-database/src/database/lock/mod.rs) | Covers pessimistic read-to-write upgrade aborts when the database is not cleared. |
| `write_batch_retries_total` | [`LockManager`](../../crates/emulator-database/src/database/lock/mod.rs) | Covers non-transactional `WriteBatch` wound retries when the database is not cleared. |
| `optimistic_write_skew_aborts_total` | [`FirestoreDatabase::commit_read_write`](../../crates/emulator-database/src/database/commit.rs) | Incremented when optimistic concurrency validation fails with `AbortReason::OptimisticWriteSkew` and `!self.is_cleared()`. |
| `expired_transactions_total` | Single upfront `reap_due_locked` ([`registry.rs`](../../crates/emulator-database/src/database/transaction/registry.rs)) | Incremented inside `reap_due_locked` (invoked upfront by `reap_if_due` and `with_write_state` across lookup, commit, rollback, and retry, backed by `debug_assert!` invariants) when the database is not cleared. |

Lifecycle invariants:

*   `DELETE /emulator/v1/contention` resets per-database `ContentionHistory` counters without setting database-teardown clear flags; only `abort_all(AbortReason::DatabaseCleared)` on database teardown stops subsequent increments for that dropped instance, so Wound-Wait totals keep advancing across UI contention clears.
*   `clear_database` and `import_snapshot` drop old `FirestoreDatabase` instances; project-level telemetry preserves all 8 totals.
*   `metadata.config` serializes the two boolean [`FirestoreConfig`](../../crates/emulator-database/src/config.rs) flags (`defaultEnterprise`, `longContentionTimeout`) and the four effective millisecond [`Timeouts`](../../crates/emulator-database/src/database/timeouts.rs) durations: `writeTimeoutMs` and `readTimeoutMs` (`15,000` ms write / `16,000` ms read for `Timeouts::CLOUD` when `longContentionTimeout` is `true`, vs. `2,000` ms write / `5,000` ms read for `Timeouts::FAST`), plus `transactionIdleTimeoutMs` (default `60,000` ms, clamped to `<= transactionMaxLifetimeMs`) and `transactionMaxLifetimeMs` (default `270,000` ms) after applying optional `transaction_idle_timeout` and `transaction_max_lifetime` overrides.
*   Existing `GET /emulator/v1/contention` (`ContentionSummary`) keeps its schema and semantics unchanged.

### 5. Lock-Free gRPC Method Counters Outside `emulator-database`

`src/grpc_metrics.rs` cohesively owns gRPC classification and metering (`GrpcMethod`, `GrpcRpcCounters`, `GrpcInFlightGuard`, `GrpcMetricsService<S>`, `GrpcMetricsFuture<F>`, and `GrpcMetricsBody<B>`) across all 17 `google.firestore.v1.Firestore` paths plus `Other`, passing only a read-only `GrpcRpcSnapshot` callback into [`RouterBuilder`](../../crates/emulator-http/src/routes.rs) from `src/lib.rs`:

*   **2-RMW Monotonic Counters:** Each of the 18 method buckets stores four plain unpadded atomic counters (`started`, `ok`, `error`, `cancelled`). Entry increments `started`, and completion increments the outcome counter (2 atomic read-modify-write operations per call instead of 3, eliminating `in_flight` decrement underflow/skew); snapshots load completion totals before `started` and compute `inFlight = started.saturating_sub(ok + error + cancelled)`.
*   **Zero Per-Request Heap Allocation & Zero `unsafe`:** Because [`MultiplexLayer`](../../src/multiplex.rs) requires both gRPC and HTTP inner services to return identical response `Body` types, `GrpcMetricsBody<B>` is a single struct `{ inner, guard: Option<GrpcInFlightGuard> }` whose metered `grpc` constructor tracks streaming frames/trailers (`is_end_stream()` returns `false` while `guard` is armed so Hyper polls non-empty bodies rather than dropping them unpolled as `cancelled`), while `passthrough` forwards HTTP routes and already-finished empty `2xx` gRPC responses unchanged with no added response-body boxing. `GrpcMetricsFuture` requires `S::Future: Unpin` so polling avoids both `Box::pin` allocations and `unsafe` pin projection (`Cargo.toml` enforces `unsafe_code = "forbid"`).
*   **Status and Stream Lifecycle Tracking:**
    1.  Service invocation classifies `req.uri().path()` and acquires `GrpcInFlightGuard` (`started += 1`).
    2.  Dropping the response future before headers arrive records `cancelled`; if the inner future yields `Err(_)`, the future finalizes `guard` as `error`.
    3.  On response headers: trailers-only initial `grpc-status` finalizes immediately (`"0"` -> `ok`, else -> `error`); non-2xx HTTP status finalizes as `error`; an already-ended `2xx` body (`is_end_stream() == true`) finalizes immediately as `ok` and returns `passthrough`.
    4.  Active `GrpcMetricsBody` streams inspect trailers `grpc-status` (`"0"` -> `ok`; absent `None`, non-UTF-8, or any non-zero status including server-emitted `grpc-status: 1` `CANCELLED` -> `error`), finalize as `ok` immediately after yielding a data frame when the inner body reports `is_end_stream() == true` (preventing Hyper HTTP/1.1/HTTP/2 from dropping the finished stream unpolled as `cancelled`), finalize `ok` on stream EOF, finalize `error` on stream errors, and record `cancelled` on premature drop (for example, client `RST_STREAM` closing `Listen` or `RunQuery` streams).

### 6. HTTP Endpoint Contract and JSON Schema (`schemaVersion: 1`)

#### Route Registration and Error Semantics

[`RouterBuilder::build()`](../../crates/emulator-http/src/routes.rs) mounts `/emulator/v1/usage-summary` directly with typed route state (`GET` and an explicit `HEAD` short-circuit, returning `405` `Allow: GET, HEAD` on other methods and taking static-over-wildcard precedence above [`emulator.rs`](../../crates/emulator-http/src/routes/emulator.rs) `DELETE /{*ref}`), compiled regardless of the `ui` feature:

*   **Query parameters:** Parsed via existing `parse_database_targets` (accepting repeatable `?database=` references in both `projects/{p}/databases/{d}` and `projects/{p}/databases/{d}/documents` forms, rejecting unknown keys, empty values, or malformed references with `400 Bad Request`). Target resolution deduplicates and orders unique targets via `BTreeSet` before computing single-target naming or scanning.
*   **Unknown `?database=` target:** Both `HEAD` and `GET` validate deduplicated targets upfront under one `databases` read lock via `validate_existing_databases` (before `GET` acquires `Semaphore(1)`), returning `404 Not Found` ([`RestError`](../../crates/emulator-http/src/error.rs) JSON envelope via existing `From<GenericDatabaseError>`) before `409 Conflict` without lazy database creation.
*   **`HEAD` short-circuit:** Validates `?database=` syntax (`400`) and deduplicated target existence (`404`) via `validate_existing_databases` without acquiring `Semaphore(1)` or running a blocking scan, returning `200 OK` with headers and empty body (matching `HEAD /emulator/v1/export`).
*   **Concurrent scan in progress:** Returns `409 Conflict` (`ABORTED`) without queueing additional workers.
*   **Disconnected / worker panic:** Maps client-cancelled scans to `499 CANCELLED`; under unwind profiles and runtime shutdown cancellation, blocking worker `JoinError` maps to `500 INTERNAL`.
*   **Response headers:** `200 OK`, `Content-Type: application/json`, `Cache-Control: no-cache` (applied globally by `RouterBuilder::build()`'s `SetResponseHeaderLayer`), and `Content-Disposition: inline; filename="..."`. Filenames format `{UTC}` as `YYYYMMDDTHHMMSSZ` (e.g., `demo-_default_-usage-summary-20261130T154512Z.json`, replacing non-`[A-Za-z0-9._-]` characters with `_` and truncating the `{project}-{db}` prefix at 200 bytes) for single-target `?database=` requests after deduplication, or `firestore-emulator-usage-summary-{UTC}.json` for unfiltered or multi-database requests. Using `inline` keeps direct browser JSON viewing unchanged while synchronizing the download filename and UTC timestamp with `metadata.generatedAt`.

#### JSON Envelope (`schemaVersion: 1`)

All JSON keys use `camelCase`. `liveDatabases` is sorted by [`RootRef`](../../crates/emulator-database/src/database/reference.rs) tuple order (`(project_id, database_id)`) and `collections` is sorted lexicographically by `pathTemplate`. All 13 `byValueType` keys, all 8 `versionDepthHistogram` buckets, and all 18 fixed `rpcs.grpc.*` keys are always emitted (with `0` counts when unused); `vectorDimensions` keys are sparse `BTreeMap` entries sorted ascending (`{}` when empty). In the sample below, `{"...": "..."}` entries abbreviate identical repeated structures defined earlier in the sample:

```json
{
  "metadata": {
    "schemaVersion": 1,
    "emulatorVersion": "1.1.0",
    "generatedAt": "2026-11-30T15:45:12.123456Z",
    "uptimeMs": 421800,
    "summaryGenerationMs": 84,
    "containsResourceNames": true,
    "config": {
      "defaultEnterprise": false,
      "longContentionTimeout": false,
      "writeTimeoutMs": 2000,
      "readTimeoutMs": 5000,
      "transactionIdleTimeoutMs": 60000,
      "transactionMaxLifetimeMs": 270000
    }
  },
  "liveDatabases": [
    {
      "name": "projects/demo/databases/(default)/documents",
      "settings": {
        "edition": "STANDARD",
        "concurrencyMode": "PESSIMISTIC"
      },
      "activeTransactions": 2,
      "activePessimisticTransactions": 2,
      "activeListeners": 14,
      "contendedDocuments": 1,
      "collectionTemplateCount": 2,
      "collectionInstances": 10001,
      "liveDocuments": 54000,
      "deletedTombstoneDocuments": 120,
      "emptyDocumentShells": 3,
      "totalVersions": 148200,
      "storedVersions": 147900,
      "deletedTombstones": 300,
      "maxVersionsPerDocument": 42,
      "versionDepthHistogram": {
        "0": 3,
        "1": 31000,
        "2-4": 18500,
        "5-16": 4100,
        "17-64": 520,
        "65-256": 0,
        "257-1024": 0,
        "1025+": 0
      },
      "livePayload": {
        "fieldKeyBytes": 4120000,
        "totalLogicalBytes": 64215200,
        "uniqueBytesBlobs": 48,
        "uniqueBytesBackingBytes": 46694400,
        "uniqueVectors": 100,
        "uniqueVectorBackingBytes": 1228800,
        "byValueType": {
          "null": { "count": 1200, "logicalBytes": 0 },
          "boolean": { "count": 54000, "logicalBytes": 54000 },
          "integer": { "count": 108000, "logicalBytes": 864000 },
          "double": { "count": 12000, "logicalBytes": 96000 },
          "timestamp": { "count": 108000, "logicalBytes": 1296000 },
          "string": { "count": 216000, "logicalBytes": 8900000 },
          "bytes": { "count": 48, "logicalBytes": 46694400 },
          "reference": { "count": 5000, "logicalBytes": 350000 },
          "geoPoint": { "count": 0, "logicalBytes": 0 },
          "array": { "count": 14000, "logicalBytes": 0 },
          "map": { "count": 22000, "logicalBytes": 612000 },
          "vector": { "count": 100, "logicalBytes": 1228800 },
          "other": { "count": 0, "logicalBytes": 0 }
        },
        "vectorDimensions": {
          "1536": 100
        }
      },
      "allVersionsPayload": {
        "fieldKeyBytes": 11200000,
        "totalLogicalBytes": 512000000,
        "uniqueBytesBlobs": 52,
        "uniqueBytesBackingBytes": 50585600,
        "uniqueVectors": 104,
        "uniqueVectorBackingBytes": 1277952,
        "byValueType": { "...": "same 13 fixed keys" },
        "vectorDimensions": {
          "1536": 420
        }
      },
      "adjacentVersionComparisons": {
        "comparedTransitions": 93800,
        "comparedFields": 750400,
        "unchangedFields": 612100,
        "comparedLogicalBytes": 447800000,
        "unchangedLogicalBytes": 410200000,
        "comparedDeepClonedLogicalBytes": 60000000,
        "unchangedDeepClonedLogicalBytes": 36000000
      },
      "collections": [
        {
          "pathTemplate": "users",
          "collectionInstances": 1,
          "liveDocuments": 10000,
          "deletedTombstoneDocuments": 0,
          "emptyDocumentShells": 0,
          "totalVersions": 25000,
          "storedVersions": 25000,
          "deletedTombstones": 0,
          "maxVersionsPerDocument": 12,
          "versionDepthHistogram": { "...": "same 8 buckets" },
          "livePayload": { "...": "PayloadBreakdown" },
          "allVersionsPayload": { "...": "PayloadBreakdown" },
          "adjacentVersionComparisons": { "...": "AdjacentVersionComparisons" }
        },
        {
          "pathTemplate": "users/{doc}/orders",
          "collectionInstances": 10000,
          "liveDocuments": 44000,
          "deletedTombstoneDocuments": 120,
          "emptyDocumentShells": 3,
          "totalVersions": 123200,
          "storedVersions": 122900,
          "deletedTombstones": 300,
          "maxVersionsPerDocument": 42,
          "versionDepthHistogram": { "...": "same 8 buckets" },
          "livePayload": { "...": "PayloadBreakdown" },
          "allVersionsPayload": { "...": "PayloadBreakdown" },
          "adjacentVersionComparisons": { "...": "AdjacentVersionComparisons" }
        }
      ]
    }
  ],
  "cumulativeSinceBoot": {
    "databaseClearsTotal": 4,
    "importsTotal": 2,
    "contention": {
      "woundsTotal": 18,
      "timeoutsTotal": 1,
      "upgradeAbortsTotal": 3,
      "writeBatchRetriesTotal": 2,
      "optimisticWriteSkewAbortsTotal": 11,
      "expiredTransactionsTotal": 4
    },
    "rpcs": {
      "grpc": {
        "getDocument": { "ok": 4200, "error": 12, "cancelled": 0, "inFlight": 0 },
        "batchGetDocuments": { "ok": 310, "error": 0, "cancelled": 0, "inFlight": 0 },
        "commit": { "ok": 18500, "error": 34, "cancelled": 0, "inFlight": 1 },
        "createDocument": { "ok": 1200, "error": 2, "cancelled": 0, "inFlight": 0 },
        "listDocuments": { "ok": 80, "error": 0, "cancelled": 0, "inFlight": 0 },
        "updateDocument": { "ok": 410, "error": 0, "cancelled": 0, "inFlight": 0 },
        "deleteDocument": { "ok": 95, "error": 0, "cancelled": 0, "inFlight": 0 },
        "beginTransaction": { "ok": 610, "error": 0, "cancelled": 0, "inFlight": 0 },
        "rollback": { "ok": 29, "error": 0, "cancelled": 0, "inFlight": 0 },
        "runQuery": { "ok": 920, "error": 1, "cancelled": 0, "inFlight": 0 },
        "executePipeline": { "ok": 45, "error": 0, "cancelled": 0, "inFlight": 0 },
        "runAggregationQuery": { "ok": 120, "error": 0, "cancelled": 0, "inFlight": 0 },
        "partitionQuery": { "ok": 0, "error": 0, "cancelled": 0, "inFlight": 0 },
        "write": { "ok": 0, "error": 0, "cancelled": 0, "inFlight": 0 },
        "listen": { "ok": 6, "error": 0, "cancelled": 12, "inFlight": 14 },
        "listCollectionIds": { "ok": 30, "error": 0, "cancelled": 0, "inFlight": 0 },
        "batchWrite": { "ok": 15, "error": 0, "cancelled": 0, "inFlight": 0 },
        "other": { "ok": 0, "error": 0, "cancelled": 0, "inFlight": 0 }
      }
    }
  }
}
```

### 7. Web UI Integration (`ui/`)

Following the zero-build ES-module architecture (`// @ts-check` JSDoc + `lit-html`):

*   **Topbar Entry Point:** Add an always-visible **Usage** button next to **Import** / **Export** in the topbar, rendered even when zero databases exist so developers can export `cumulativeSinceBoot` after clearing all databases.
*   **Modal State:** Add a dedicated `usage_summary` modal variant tracking download status, active scope (**Current Database** vs. **All Databases**), error message, and request abort handle.
*   **Download Client:** Share the internal blob-download flow (`?database=` encoding, `fetch`, `RestError` parsing, `Content-Disposition` filename extraction) with snapshot exports while forwarding `AbortSignal` and extending `parseContentDispositionFilename` with a `.json` fallback filename so missing headers never fall back to `.fsemu`.
*   **Compact Modal:** Reuse the existing WAI-ARIA dialog shell (focus trap and backdrop/close/Escape lock while busy), displaying the pre-download resource-name notice (real `RootRef` names, `{doc}` templates, MVCC/RPC statistics, excluded document IDs/field values/contention events, out-of-band anonymization note). Render **Current Database** and **All Databases** download actions (showing `"Downloading..."` only on the active scope button while busy) plus a **Cancel** button that stays enabled while busy. Clicking **Cancel** mid-request aborts `fetch` and returns the modal to idle without showing an error banner, with a post-response abort/stale-modal check preventing late downloads or toasts; on completion, the modal saves the file via a shared anchor/object-URL helper, closes, and emits an info toast.

### 8. Schema Evolution and Future Reuse

`schemaVersion: 1` follows an additive-only contract within major version `1`: new fields (such as future `cumulativeSinceBoot.rpcs.rest` or `cumulativeSinceBoot.rpcs.controlPlane` buckets) may be added without breaking existing scripts, while breaking structural changes increment `schemaVersion`. Because [`crates/emulator-database`](../../crates/emulator-database/src/lib.rs) owns the plain `serde` storage and telemetry structs (`ProjectUsageSummary`, `DatabaseUsageSummary`, `DatabaseSettings`, `CollectionTemplateUsage`, `PayloadBreakdown`, `AdjacentVersionComparisons`, `ProjectTelemetrySnapshot`), [`crates/emulator-http`](../../crates/emulator-http/src/lib.rs) keeps its HTTP JSON envelope structs crate-private (exposing only minimal `GrpcRpcSnapshot` and `RpcOutcomeCounts` DTOs at the [`RouterBuilder`](../../crates/emulator-http/src/routes.rs) boundary) until an external `.fsrec inspect` consumer needs them.

--------------------------------------------------------------------------------

## Alternatives Considered

### Alternative A: Bundling Live Usage Summary and `.fsrec` Workload Record-and-Replay in One Design and PR

*   **Pros:** Delivers both live usage inspection and automated replayable private benchmarks under one specification.
*   **Cons:** Couples a self-contained read-only diagnostic endpoint to a multi-crate streaming binary recorder, crash-safe framing format, and multi-thread replay engine; commits to `.fsrec` wire formats before empirical usage summaries reveal which workload dimensions dominate live multi-service RAM and CPU.
*   **Reason for Rejection:** Splitting Live Usage Summary into its own design provides immediate visibility into real downstream workloads and lets empirical measurements guide the separate follow-up design for `.fsrec` record-and-replay.

### Alternative B: Always-Anonymized Opaque Identifiers (`db_0`, `col_0`) Only

*   **Pros:** Eliminates database and collection names from the JSON output by default.
*   **Cons:** Forces engineers diagnosing local downstream stacks to maintain or reverse-engineer a mapping table to discover which collections dominate MVCC retention, blob memory, or vector storage.
*   **Reason for Rejection:** Summaries are consumed internally first where teams control both the emulator and downstream stacks; emitting real database names and structural `{doc}` templates ties metrics directly to schemas while excluding concrete document IDs and field values, and out-of-band anonymization handles any external sharing.

### Alternative C: Running Live `dhat::Alloc` Profiling Directly Against Multi-Service Stacks

*   **Pros:** Captures Rust heap allocation call stacks and true allocator bytes without writing a custom scanner.
*   **Cons:** `dhat::Alloc` serializes allocations behind a global mutex and unwinds stack traces on every allocation (substantial allocation and latency overhead), tripping `Timeouts::FAST` (2-second write timeouts) and distorting multi-service concurrency and timing.
*   **Reason for Rejection:** Unusable for live interactive multi-service sessions; `dhat::Alloc` remains restricted to isolated synthetic workers in `crates/emulator-bench`.

### Alternative D: Synchronous In-Place MVCC Traversal Under `DocumentMeta` Read Locks (or Two-Task `mpsc` Pipeline)

*   **Pros:** Inline traversal avoids spawning a blocking worker, while an async bounded-channel producer avoids `blocking_read()` on `tokio::sync::RwLock`.
*   **Cons:** Inline traversal blocks `DocumentMeta::apply_sealed_commit` writers on Tokio worker threads under `std::sync::RwLock` guards and triggers 2-second `Timeouts::FAST` aborts. Conversely, splitting scanning across an async `col.docs().await` producer and a bounded `mpsc` channel allocates full collection handle vectors on Tokio worker threads, buffers multiple collections simultaneously, adds cross-thread wakeups on 10k-subcollection workloads, and complicates disconnect teardown when `collections` and `documents` write locks are already synchronous.
*   **Reason for Rejection:** Moving target databases into one single-flight `spawn_blocking` closure that clones collection/document handles briefly under `blocking_read()` into a reused buffer preserves writer responsiveness and eliminates two-task orchestration and multi-collection channel buffering.

### Alternative E: Adaptive Sampling (`sampled` / `sampleRate`) Over Document Subsets

*   **Pros:** Caps worst-case scan latency on multi-million-version sessions.
*   **Cons:** Unique `(ptr, len)` `bytes::Bytes` backing bytes shared across distinct documents do not scale linearly under sampling; skewed workloads (for example, a small fraction of documents holding ~950 KiB blobs) distort extrapolated totals or mislead readers who miss `sampled: true`.
*   **Reason for Rejection:** Scanning every document off the Tokio worker pool with a worker-bound single-flight guard (`409 Conflict`) and disconnect cancellation yields exact metrics without sampling distortion or extra schema complexity.

### Alternative F: Naive `bytes::Bytes::len()` and `VectorValue` Length Summation Without Pointer Deduplication

*   **Pros:** Avoids maintaining `(ptr, len)` span maps during the scan.
*   **Cons:** Both `Value.bytes_value` (`bytes::Bytes`) and compact `MapValue` vectors (`Arc<[f64]>`) are shared across untouched MVCC versions via O(1) refcount increments in `apply_updates`; naive summation overreports shared blob and vector RAM in proportion to MVCC revision depth (for example, 10x–100x on repeatedly updated documents) and misattributes copy amplification to refcounted payloads rather than deep-cloned `String`, regular `MapValue`, and `ArrayValue` fields.
*   **Reason for Rejection:** Misleading memory attribution would steer contributors toward the wrong optimizations; template-grouped pointer-span deduplication runs in O(1) per blob or vector with zero content hashing.

### Alternative G: Storing gRPC Method Counters Inside `FirestoreProject` (`emulator-database`)

*   **Pros:** Places all telemetry fields on one struct without introducing `GrpcRpcCounters` in `src/grpc_metrics.rs` or a snapshot hook on `RouterBuilder`.
*   **Cons:** Leaks 17 gRPC method names downward into the transport-agnostic `emulator-database` crate and modifies `emulator-grpc` even when callers invoke `emulator_grpc::service` directly in `emulator-bench`.
*   **Reason for Rejection:** Wrapping `grpc_routes` with `GrpcMetricsService` and zero-reboxing `GrpcMetricsBody` (metered gRPC path plus `passthrough` HTTP path) in `src/lib.rs` / `src/grpc_metrics.rs` and injecting a read-only `GrpcRpcSnapshot` callback into `emulator-http::RouterBuilder` keeps crate boundaries intact and leaves `emulator-grpc` untouched.

### Alternative H: Reusing UI-Clearable `ContentionHistory.summary` Directly

*   **Pros:** Reuses existing `ContentionSummary` fields without adding `ProjectTelemetry`.
*   **Cons:** `ContentionSummary` omits Enterprise `OptimisticWriteSkew` aborts and non-lock-holding `TransactionExpired` aborts, and resets whenever `DELETE /emulator/v1/contention`, `clear_database`, or `import_snapshot` executes.
*   **Reason for Rejection:** Multi-test CI runs and Enterprise workloads would silently lose contention counts; monotonic project-level `AtomicU64` counters preserve all six contention counters across clears and imports while keeping `/emulator/v1/contention` backward-compatible.

### Alternative I: Platform-Asymmetric OS Process RSS (`/proc/self/status` on Linux, `null` or `ps` Subprocess on macOS)

*   **Pros:** Includes physical OS RSS inside the JSON payload on Linux CI containers (and optionally current RSS on macOS via `ps`).
*   **Cons:** Workspace lint `unsafe_code = "forbid"` prohibits Mach `task_info` FFI on macOS, macOS lacks `/proc`, and spawning `ps` inside a live HTTP handler introduces subprocess fork/exec latency and sandbox failure modes while still lacking peak RSS.
*   **Reason for Rejection:** Omitting OS process RSS keeps the endpoint platform-uniform and self-contained across macOS and Linux, leaving physical RSS to external tools (`ps`, Docker stats, Activity Monitor).

### Alternative J: Per-Database Monotonic Contention Maps in `cumulativeSinceBoot`

*   **Pros:** Preserves per-database attribution of Wound-Wait and Enterprise aborts across database clears.
*   **Cons:** Introduces a mutex-guarded `HashMap<RootRef, ...>` with cap/overflow handling on `FirestoreProject` and retains cleared ephemeral database names in memory.
*   **Reason for Rejection:** Process-wide lock-free `AtomicU64` totals under `cumulativeSinceBoot` avoid mutexes, overflow buckets, and memory retention across ephemeral CI databases while `?database=` scopes `liveDatabases`.

### Alternative K: Folding Usage Summary into `.fsemu` `Export` or Removing Client Cancel / Server Filenames

*   **Pros:** Avoids adding one button to `#topbar` (folded modal) or avoids a dedicated modal (direct download).
*   **Cons:** Folding into `Export` mixes full-payload state checkpoints (`.fsemu`) with payload-free diagnostic summaries (`.json`); a direct download button removes database scoping and shows the resource-name notice only after download completes.
*   **Reason for Rejection:** A dedicated, always-visible **Usage** topbar button opening a compact modal keeps usage export available when zero databases exist, separates diagnostics from state snapshots, enables **Current Database** vs. **All Databases** scoping with **Cancel** abort support, and displays the notice before download while reusing server `Content-Disposition: inline` filenames.

--------------------------------------------------------------------------------

## Non-Functional Requirements

*   **Privacy and Data Boundaries:**
    *   Concrete document IDs, document field values, query filter literals, and individual `ContentionEvent` records never appear in any output field.
    *   Database [`RootRef`](../../crates/emulator-database/src/database/reference.rs) names (`projects/{p}/databases/{d}/documents`) and structural collection-path templates (`users/{doc}/orders`) are included and flagged via `metadata.containsResourceNames: true` alongside a pre-download notice in the Web UI **Usage** modal instructing users to anonymize out-of-band before external sharing.
    *   No `CorsLayer` is mounted (matching existing `/emulator/v1` endpoints), preventing cross-origin browser reads.
*   **Performance and Concurrency:**
    *   Hot-path gRPC telemetry in `src/grpc_metrics.rs` uses 2-RMW lock-free `AtomicU64` increments (`started` on entry, outcome on completion) alongside zero-reboxing `GrpcMetricsBody` wrapping (metered for gRPC, `passthrough` for HTTP/empty `2xx`), while `ProjectTelemetry` updates use lock-free `AtomicU64` increments with zero heap allocations or mutex acquisitions on normal reads and writes. Benchmark regression checks (`just bench-compare`) validate wall-clock latency and bounded DHAT memory on `emulator-database` and `googleapis`, while type signatures and `src/grpc_metrics.rs` unit tests validate zero-reboxing and lock-free behavior at the transport boundary.
    *   Live scans hold per-document `std::sync::RwLock` guards only to clone `Vec<DocumentVersion>` handles, execute iteratively in one single-flight `spawn_blocking` worker guarded by a `1`-permit semaphore (`409 Conflict` on overlap), and exit at the next collection, document, or 256-version check on client disconnect.
    *   Existing workspace lints (including `unsafe_code = "forbid"`, `explicit_outlives_requirements = "forbid"`, `missing_copy_implementations = "warn"`, `missing_debug_implementations = "warn"`, `unreachable_pub = "warn"`, and `unused_crate_dependencies = "warn"` across workspace-inherited crates, plus `crates/googleapis`'s crate-level `unsafe_code = "forbid"` and `explicit_outlives_requirements = "forbid"` rules) remain satisfied under `-D warnings` without new suppressions.
*   **Compatibility and Feature Parity:**
    *   `GET` and `HEAD /emulator/v1/usage-summary` compile and run identically with default features (`ui`) and `--no-default-features` (headless release builds).
    *   All existing public crate APIs (`emulator_grpc::service`, `emulator_http::RouterBuilder::new` and `build` without calling `with_grpc_rpc_snapshot`, `RouterBuilder::add_dynamic_tracing`, `firestore_emulator::run`, `firestore_emulator::run_with_shutdown_grace`, and `GET /emulator/v1/contention`) remain source- and wire-compatible (defaulting `rpcs.grpc` to zeros when no snapshot callback is wired).

--------------------------------------------------------------------------------

## Risks & Mitigations

*   **Large MVCC Scan Duration, Dedup Memory, and JSON Cardinality (`liveDatabases`, `collections`):** Workloads with dynamic UUID collection IDs or hundreds of thousands of retained revisions expand scan duration, transient `(ptr, len)` dedup tables, and full-response `axum::Json` buffering.
    *   *Mitigation:* Grouping collections upfront by structural `{doc}` template lets the worker clear and reuse one active-template span map alongside one per-database map, and single reused collection/document handle buffers keep transient handle allocations bounded to one collection and one document at a time; dynamic collection-ID schemas remain an accepted cardinality bound of template preservation (anonymized or collapsed only if future opt-in redaction is added). Note also that `uniqueBytesBackingBytes` reports deduplicated slice lengths rather than underlying `prost` zero-copy gRPC frame buffer capacity ([`crates/googleapis/build.rs`](../../crates/googleapis/build.rs)).
*   **Deeply Nested Map Stack Overflow (`validation.rs` Depth Limit Gap):** Write validation in [`validation.rs`](../../crates/emulator-database/src/database/validation.rs) does not enforce Firestore's 20-level nested-map depth cap, exposing deep recursive `Value` traversals to stack overflow on `spawn_blocking` worker threads.
    *   *Mitigation:* Single-pass `PayloadBreakdown` sizing, [`Value::storage_eq`](../../crates/googleapis/src/value_ext.rs) / `fields_storage_eq`, and [`MapValue::storage_eq`](../../crates/googleapis/src/map_value.rs) all traverse container variants via explicit iterative stacks rather than recursion.
*   **Mid-Scan `clear_database` or `import_snapshot` RAM Retention & Metric Skew:** [`FirestoreDatabase::mark_cleared`](../../crates/emulator-database/src/database.rs) empties transactions, listeners, and locks immediately without draining `collections`. If the scanner keeps a cloned `Arc<FirestoreDatabase>` handle alive across the scan without checking `is_cleared()`, a replaced database retains dead RAM longer and would report zero active state alongside historical documents.
    *   *Mitigation:* The blocking worker consumes target database handles by value, checks `db.is_cleared()` before snapshotting O(1) state, before each collection, and once more right after scanning a database's collections before emitting `DatabaseUsageSummary`, drops cleared handles at once, and omits cleared databases from `liveDatabases`. Concurrent non-clear writes remain eventually consistent across documents.
*   **Blocking Worker Panic (`JoinError` / Release `panic = "abort"`):** `[profile.release]` in [`Cargo.toml`](../../Cargo.toml) configures `panic = "abort"`, so a worker panic inside release binaries aborts the process rather than unwinding.
    *   *Mitigation:* The blocking scanner enforces a panic-free implementation contract (saturating arithmetic across all byte/count accumulators, zero `.unwrap()`/`.expect()`/unchecked indexing on runtime data, and `PoisonError::into_inner` recovery). Under unwind profiles (debug/test) and runtime shutdown cancellation, owning the single-flight permit releases it on unwind/exit and `FirestoreProject::usage_summary` maps `JoinError` to `GenericDatabaseError::Internal` -> HTTP `500 INTERNAL`.
*   **Repeated Comparisons on Deep-Cloned Fields or Overwritten Blobs and Vectors:** If a multi-service stack overwrites unshared `bytes_value` or `VectorValue` allocations with identical payloads, or stores identical multi-kilobyte `StringValue`, regular `MapValue`, or `ArrayValue` fields across many versions, `Value::storage_eq` falls back to O(N) content comparison.
    *   *Mitigation:* Safe `(as_ptr, len)` checks (`bytes::Bytes`) and `Arc::ptr_eq` (`VectorValue`) handle the dominant `apply_updates` refcount-shared cases in O(1); non-shared equality comparisons run off Tokio worker threads inside the single-flight `spawn_blocking` closure with 256-version cancellation checks.
*   **Localhost / `0.0.0.0` Exposure and CORS-Simple `GET` Triggering:** `GET /emulator/v1/usage-summary` exposes `RootRef` database names and `{doc}` collection templates (which may embed tenant names) and can be requested cross-origin via CORS-simple browser requests (`no-cors` cannot read the JSON body without `CorsLayer`, though an attacker page can trigger CPU scans on loopback).
    *   *Mitigation:* Threat model matches existing local/CI control-plane endpoints (`GET /emulator/v1`, `GET /emulator/v1/export`, `GET /emulator/v1/contention`): omitted `CorsLayer` blocks cross-origin reads, `Semaphore(1)` (`409 Conflict`) caps concurrent scans to at most one worker, `metadata.containsResourceNames: true` flags the exposure, and the Web UI modal displays a pre-download sharing notice.
*   **Synchronous Write-Lock Assumption on `blocking_read()`:** Running `blocking_read()` inside `spawn_blocking` assumes neither `FirestoreDatabase::collections` nor `Collection::documents` ever holds a write guard across an `.await`.
    *   *Mitigation:* Verified across [`database.rs`](../../crates/emulator-database/src/database.rs), [`collection.rs`](../../crates/emulator-database/src/database/collection.rs), and [`utils.rs`](../../crates/emulator-database/src/utils.rs); Phase 1 documents this invariant in code comments on both fields and Phase 5 updates crate READMEs so future edits preserve synchronous leaf updates.
*   **`Unpin` Trait Bounds on `tonic 0.14` `RoutesFuture` and `tonic::body::Body`:** Zero-`unsafe` field projection in `GrpcMetricsFuture<F: Unpin>` and `GrpcMetricsBody<B: Unpin>` relies on `tonic::service::RoutesFuture` and `tonic::body::Body` implementing `Unpin` under `unsafe_code = "forbid"`.
    *   *Mitigation:* Confirm compilation with `cargo check -p firestore-emulator` at the start of Phase 3; if either bound does not hold, replace only that `!Unpin` field with generic `Pin<Box<F>>` in `GrpcMetricsFuture` or `Pin<Box<B>>` in `GrpcMetricsBody` while preserving counter semantics and eliminating dynamic dispatch.

--------------------------------------------------------------------------------

## Additional Resources

*   [`README.md`](../../README.md) — System architecture, crate boundaries, and verification commands.
*   [`docs/designs/compact-vector-memory.md`](./compact-vector-memory.md) — Implemented PR 1 compact `Arc<[f64]>` `VectorValue` representation via encapsulated `MapValue`.
*   [`docs/designs/emulator-benchmarking-suite.md`](./emulator-benchmarking-suite.md) — Existing 21-scenario synthetic DHAT/Criterion benchmarking suite and `just bench-compare` workflow.
*   [`docs/designs/emulator-state-import-export.md`](./emulator-state-import-export.md) — Existing `/emulator/v1/export` and `/emulator/v1/import` HTTP control plane, `?database=` query semantics, `409 Conflict` single-flight pattern, and Web UI modal download conventions.
*   [`docs/designs/emulator-web-ui.md`](./emulator-web-ui.md) — Zero-build ES-module Web UI architecture, topbar/modal accessibility invariants, and `node:test` harness.

--------------------------------------------------------------------------------

## Future Improvements

*   **Private `.fsrec` Workload Record and Replay:** Once real-world usage summaries identify which multi-service patterns matter most, a separate follow-up design can add opt-in boot-time wire recording (`--record <PATH>`), crash-safe streaming compression, an out-of-process replay benchmark driver, and `.fsrec inspect` reusing the `emulator-database` summary structs and the `schemaVersion: 1` JSON schema.
*   **HTTP REST and Control-Plane RPC Counters (`NG7`):** Additive expansion of `cumulativeSinceBoot.rpcs` with `rest` and `controlPlane` buckets within `schemaVersion: 1` if HTTP REST traffic analysis becomes necessary.
*   **Opt-In Built-In Anonymization Query Parameter:** Adding an optional `?anonymize=true` flag in a future additive `schemaVersion: 1` update (setting `containsResourceNames: false` and mapping database/collection names to deterministic opaque tokens) if external sharing becomes frequent.
*   **MVCC Structural Sharing and Value Boxing (PR 2 / PR 3 Follow-Ups):** Prioritize cold-variant or map boxing follow-ups (PR 2) using `allVersionsPayload.byValueType.*.count` and MVCC structural sharing follow-ups (PR 3) using `adjacentVersionComparisons.unchangedDeepClonedLogicalBytes` collected from real sessions (compact `Arc<[f64]>` vector storage is already implemented per [`compact-vector-memory.md`](./compact-vector-memory.md), while `vectorDimensions` continues characterizing vector workload shapes and RSS reconciliation).

--------------------------------------------------------------------------------

## Detailed Implementation Plan

Work is partitioned into four independently buildable and testable code phases followed by a documentation and full CI verification phase. Each phase must pass its checkpoint command before proceeding.

### Phase 1: Protobuf Iterative Equality and `emulator-database` Core Telemetry & Scanner

#### 1. [`crates/googleapis/src/value_ext.rs`](../../crates/googleapis/src/value_ext.rs) (Modify)

*   **Type / Scope:** Iterative Protobuf value equality helper with slice-identity shortcut and unit tests.
*   **Proposed Changes:**
    *   Implement `pub fn storage_eq_with_stack<'a>(&'a self, other: &'a Self, stack: &mut Vec<(&'a Value, &'a Value)>) -> bool` (`stack.clear(); Self::storage_eq_step(self, other, stack) && Self::drain_storage_eq(stack)` so top-level scalars evaluate inline without allocating `stack`), refactor `Value::storage_eq` and `Value::fields_storage_eq` to share private `storage_eq_step` and `drain_storage_eq`, and add `pub(crate) fn push_fields_storage_eq` (pushing key-matched child pairs onto a caller-owned `stack` without clearing/draining) under `unsafe_code = "forbid"` and zero outlives bounds (satisfying `explicit_outlives_requirements = "forbid"` and `single_use_lifetimes`). In `storage_eq_step`, compare scalar `ValueType` variants inline with zero heap allocation (using safe `(a.as_ptr() == b.as_ptr() && a.len() == b.len()) || a == b` on `ValueType::BytesValue`), delegate `(ValueType::MapValue(a), ValueType::MapValue(b))` to `a.storage_eq_with_stack(b, stack)` (pushing via `push_fields_storage_eq` without clearing `stack`), and validate `FunctionValue` (`name`, `args.len()`, `options.len()`/keys) and `PipelineValue` (`stages.len()` plus per-stage `name`, `args.len()`, `options.len()`/keys) metadata inline before pushing child `ArrayValue`, `FunctionValue`, and `PipelineValue` pairs onto `stack`.
    *   Add unit tests covering cloned `bytes::Bytes` (identical pointer and length), distinct-allocation equal/unequal `Bytes`, deeply nested arrays/maps (500+ levels) without stack overflow via both `storage_eq` and `storage_eq_with_stack`, and `stack.clear()` cleanup after an early nested mismatch across repeated `storage_eq_with_stack` calls.
*   **Rationale:** Prevents both O(N) byte-by-byte comparisons on ~950 KiB refcount-shared blobs and recursion stack overflow on deeply nested containers across both `usage_summary` and [`stage_stored_version`](../../crates/emulator-database/src/database/document.rs).

#### 2. [`crates/googleapis/src/map_value.rs`](../../crates/googleapis/src/map_value.rs) (Modify)

*   **Type / Scope:** Iterative `MapValue` storage equality integrated with encapsulated compact vectors (`Arc<[f64]>`).
*   **Proposed Changes:**
    *   Add `pub(crate) fn storage_eq_with_stack<'a>(&'a self, other: &'a Self, stack: &mut Vec<(&'a Value, &'a Value)>) -> bool` matching `(Vector(a), Vector(b))` via `Arc::ptr_eq(a, b) || (a.len() == b.len() && a.iter().zip(b.iter()).all(|(x, y)| x.to_bits() == y.to_bits()))`, checking `(Fields(a), Fields(b))` length and key lookup while pushing matching value pairs onto `stack` without calling `stack.clear()`, and returning `false` on variant, length, or key mismatch. Existing `pub(crate) fn storage_eq(&self, other: &Self) -> bool` already handles `Vector` inline and delegates `Fields` to `Value::fields_storage_eq(a, b)` (which becomes iterative in Item 1), so `MapValue::storage_eq` keeps its signature and implementation untouched.
    *   Add unit tests covering `Arc::ptr_eq` vector equality, element-wise `to_bits()` / `NaN` vector equality, and 500+ level nested `MapValue` chains via `MapValue::storage_eq` and `Value::storage_eq_with_stack`.
*   **Rationale:** Matches PR #316's private-representation split between [`value_ext.rs`](../../crates/googleapis/src/value_ext.rs) and [`map_value.rs`](../../crates/googleapis/src/map_value.rs) while breaking recursion across `MapValue` <-> `Value`.

#### 3. [`crates/emulator-database/src/config.rs`](../../crates/emulator-database/src/config.rs) (Modify)

*   **Type / Scope:** Serializable existing database settings struct.
*   **Proposed Changes:** Derive `Serialize, Deserialize` with `#[serde(rename_all = "camelCase")]` on existing [`DatabaseSettings`](../../crates/emulator-database/src/config.rs) (`edition`, `concurrency_mode`).
*   **Rationale:** Reuses existing [`DatabaseSettings`](../../crates/emulator-database/src/config.rs) directly in `DatabaseUsageSummary` (`DatabaseEdition` and `DatabaseConcurrencyMode` already derive `Serialize`/`Deserialize`, and no existing code serializes `DatabaseSettings` in a conflicting format).

#### 4. [`crates/emulator-database/src/telemetry.rs`](../../crates/emulator-database/src/telemetry.rs) (Create)

*   **Type / Scope:** Project-level monotonically non-decreasing telemetry counters and snapshot structs.
*   **Proposed Changes:**
    *   Define `#[derive(Debug, Default)] pub(crate) struct ProjectTelemetry` holding 8 relaxed `AtomicU64` counters (`database_clears_total`, `imports_total`, `wounds_total`, `timeouts_total`, `upgrade_aborts_total`, `write_batch_retries_total`, `optimistic_write_skew_aborts_total`, `expired_transactions_total`), plus `record_database_clear`, `record_import`, `record_wounds(u64)`, `record_timeout`, `record_upgrade_abort`, `record_write_batch_retry`, `record_optimistic_write_skew_abort`, and `record_expired_transaction`.
    *   Define `#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)] #[serde(rename_all = "camelCase")] pub struct ContentionTotalsSnapshot` with `pub` fields (`wounds_total: u64`, `timeouts_total: u64`, `upgrade_aborts_total: u64`, `write_batch_retries_total: u64`, `optimistic_write_skew_aborts_total: u64`, `expired_transactions_total: u64`).
    *   Define `#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)] #[serde(rename_all = "camelCase")] pub struct ProjectConfigSnapshot` with `pub` fields (`default_enterprise: bool`, `long_contention_timeout: bool`, `write_timeout_ms: u64`, `read_timeout_ms: u64`, `transaction_idle_timeout_ms: u64`, `transaction_max_lifetime_ms: u64`).
    *   Define `#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)] #[serde(rename_all = "camelCase")] pub struct ProjectTelemetrySnapshot` with `pub` fields (`uptime_ms: u64`, `config: ProjectConfigSnapshot`, `database_clears_total: u64`, `imports_total: u64`, `contention: ContentionTotalsSnapshot`), built via saturating `u64::try_from(duration.as_millis()).unwrap_or(u64::MAX)`.
*   **Rationale:** Satisfies workspace `missing_copy_implementations` / `missing_debug_implementations` / `unreachable_pub` lints (`pub(crate)` internal store, `pub` `Copy` snapshots) and keeps `ProjectTelemetry` decoupled from `ContentionHistory`.

#### 5. [`crates/emulator-database/src/usage_summary.rs`](../../crates/emulator-database/src/usage_summary.rs) (Create)

*   **Type / Scope:** Non-blocking exact MVCC scanner, public schema structs, and unit tests.
*   **Proposed Changes:**
    *   Return `crate::error::Result<ProjectUsageSummary>` (`GenericDatabaseError`: map single-flight permit contention to `GenericDatabaseError::aborted("A usage summary scan is already in progress")`, client disconnect to `GenericDatabaseError::Cancelled("Usage summary scan cancelled by client".to_owned())`, and blocking worker `JoinError` to `GenericDatabaseError::Internal(...)`).
    *   Define `#[serde(rename_all = "camelCase")]` `Serialize` + `Deserialize` public structs with all fields `pub`:
        *   `#[derive(Clone, Debug, PartialEq, Eq)] pub struct ProjectUsageSummary { pub live_databases: Vec<DatabaseUsageSummary>, pub telemetry: ProjectTelemetrySnapshot }`.
        *   `#[derive(Clone, Debug, PartialEq, Eq)] pub struct DatabaseUsageSummary` with `pub name: RootRef`, `pub settings: DatabaseSettings`, O(1) runtime counts (`pub active_transactions: usize`, `pub active_pessimistic_transactions: usize`, `pub active_listeners: usize`, `pub contended_documents: usize`), template/MVCC counts (`pub collection_template_count: u64`, `pub collection_instances: u64`, `pub live_documents: u64`, `pub deleted_tombstone_documents: u64`, `pub empty_document_shells: u64`, `pub total_versions: u64`, `pub stored_versions: u64`, `pub deleted_tombstones: u64`, `pub max_versions_per_document: u64`), `pub version_depth_histogram: VersionDepthHistogram`, `pub live_payload: PayloadBreakdown`, `pub all_versions_payload: PayloadBreakdown`, `pub adjacent_version_comparisons: AdjacentVersionComparisons`, and `pub collections: Vec<CollectionTemplateUsage>`.
        *   `#[derive(Clone, Debug, PartialEq, Eq)] pub struct CollectionTemplateUsage` with `pub path_template: String`, `pub collection_instances: u64`, `pub live_documents: u64`, `pub deleted_tombstone_documents: u64`, `pub empty_document_shells: u64`, `pub total_versions: u64`, `pub stored_versions: u64`, `pub deleted_tombstones: u64`, `pub max_versions_per_document: u64`, `pub version_depth_histogram: VersionDepthHistogram`, `pub live_payload: PayloadBreakdown`, `pub all_versions_payload: PayloadBreakdown`, and `pub adjacent_version_comparisons: AdjacentVersionComparisons`.
        *   `#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)] pub struct VersionDepthHistogram` (`#[serde(rename = "0")] pub zero: u64`, `#[serde(rename = "1")] pub one: u64`, `#[serde(rename = "2-4")] pub two_to_four: u64`, `#[serde(rename = "5-16")] pub five_to_sixteen: u64`, `#[serde(rename = "17-64")] pub seventeen_to_sixty_four: u64`, `#[serde(rename = "65-256")] pub sixty_five_to_256: u64`, `#[serde(rename = "257-1024")] pub two_fifty_seven_to_1024: u64`, `#[serde(rename = "1025+")] pub one_thousand_twenty_five_plus: u64`).
        *   `#[derive(Clone, Debug, Default, PartialEq, Eq)] pub struct PayloadBreakdown` (`pub field_key_bytes: u64`, `pub total_logical_bytes: u64`, `pub unique_bytes_blobs: u64`, `pub unique_bytes_backing_bytes: u64`, `pub unique_vectors: u64`, `pub unique_vector_backing_bytes: u64`, `pub by_value_type: ValueTypeBreakdown`, `pub vector_dimensions: BTreeMap<usize, u64>` always serialized even when `{}`).
        *   `#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)] pub struct ValueTypeMetrics { pub count: u64, pub logical_bytes: u64 }` and `#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)] pub struct ValueTypeBreakdown` (13 fixed `pub ValueTypeMetrics` fields: `null`, `boolean`, `integer`, `double`, `timestamp`, `string`, `bytes`, `reference`, `geo_point`, `array`, `map`, `vector`, `other`).
        *   `#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)] pub struct AdjacentVersionComparisons` with `pub compared_transitions: u64`, `pub compared_fields: u64`, `pub unchanged_fields: u64`, `pub compared_logical_bytes: u64`, `pub unchanged_logical_bytes: u64`, `pub compared_deep_cloned_logical_bytes: u64`, and `pub unchanged_deep_cloned_logical_bytes: u64`.
    *   Implement `structural_collection_template(collection_id: &str) -> String` replacing odd-indexed `'/'` segments with `"{doc}"` while retaining even-indexed collection IDs verbatim.
    *   Implement `CancelOnDrop(Arc<AtomicBool>)` (`drop` writes `true` with `Ordering::Release`; worker reads with `Ordering::Acquire` unless disarmed on completion).
    *   Implement `pub(crate) async fn collect_project_usage_summary(...)` in fixed sequential steps:
        1.  Acquire `OwnedSemaphorePermit` via `project.usage_summary_semaphore.clone().try_acquire_owned()` (`GenericDatabaseError::aborted(...)`).
        2.  Acquire `self.databases.read().await` once via `project.resolve_databases_for_usage_summary(targets).await?`, returning `(target_dbs, all_dbs)` sorted by `RootRef`.
        3.  Reap due transactions unconditionally across every database in `all_dbs` via `db.reap_transactions_if_due()`.
        4.  If `target_dbs.is_empty()`, skip `spawn_blocking`, snapshot `let telemetry = project.telemetry_snapshot();`, and return `Ok(ProjectUsageSummary { live_databases: Vec::new(), telemetry })`.
        5.  Otherwise arm `CancelOnDrop`, move `(permit, target_dbs, cancelled)` into one `tokio::task::spawn_blocking` closure (mapping `JoinError` to `GenericDatabaseError::Internal`), disarm `CancelOnDrop` after awaiting completion, snapshot `let telemetry = project.telemetry_snapshot();` right after the worker completes, and return `Ok(ProjectUsageSummary { live_databases, telemetry })`.
    *   Enforce a panic-free blocking scanner contract (saturating arithmetic across all counters and byte sums including `values.len().saturating_mul(8)`, zero `.unwrap()`/`.expect()`/unchecked indexing on runtime data, and `PoisonError::into_inner` recovery) with the following traversal rules:
        *   Consume `for db in target_dbs`, checking `db.is_cleared()` before reading O(1) DB runtime state and before each collection; snapshot collections via `db.snapshot_collections_blocking()`, grouping handles upfront into `BTreeMap<String, Vec<Arc<Collection>>>` keyed by `structural_collection_template`.
        *   Clear and reuse active-template `HashMap<(usize, usize), bool>` span maps (`bytes_seen_template`, `vectors_seen_template`) alongside per-database `HashMap<(usize, usize), bool>` span maps (`bytes_seen_db`, `vectors_seen_db`), one `docs_scratch: Vec<Arc<DocumentMeta>>` filled via `col.copy_docs_into_blocking(&mut docs_scratch)`, and one `versions_scratch: Vec<DocumentVersion>` populated inside the per-document loop via `doc.read_latest_uncontended(|contents| contents.copy_versions_into(&mut versions_scratch))` and cleared at the start of the next document; declare `val_stack: Vec<&Value>` and `eq_stack: Vec<(&Value, &Value)>` **inside** `for doc in &docs_scratch` (after filling `versions_scratch`, and dropped before the next document clears `versions_scratch`) so invariant `&Value` borrows reuse capacity across all versions of one document without triggering `E0502` borrow conflicts across iterations; count empty `Collection` entries (`docs_scratch.is_empty()`) toward `collection_instances`.
        *   Implement one shared `record_unique_span` helper updating `(seen_map, all_count, all_bytes, live_count, live_bytes)` via `seen_map.entry((ptr, len))`: `Vacant` inserts `is_live` and increments `all_*` (plus `live_*` when `is_live` is `true`); `Occupied(mut e)` updates `false -> true` when `is_live` and increments `live_*` only.
        *   Check `cancelled` between collections, before each document, and every 256 versions; once all collections of `db` finish, perform a final `if db.is_cleared()` check and drop cleared handles before pushing `DatabaseUsageSummary`.
        *   Iterate each `DocumentVersion::Stored(curr)` with index `i`: for every `(key, val)` in `curr.fields`, walk `val` **once** iteratively via `val_stack` (matching [`MapValue::as_vector_arc`](../../crates/googleapis/src/map_value.rs) for `VectorValue` accounting + `(coords.as_ptr() as usize, coords.len())` span dedup via `record_unique_span` and `MapValue::as_fields` for regular maps and malformed `__vector__` maps; skipping `len == 0` `Bytes` slices during `record_unique_span` while counting every `BytesValue` in `by_value_type.bytes.count`) to compute `(val_logical_bytes, val_refcounted_bytes)` inline (`refcounted_bytes` sums all nested `BytesValue` slice lengths and `VectorValue` coordinate bytes `coords.len().saturating_mul(8)`), updating `all_versions_payload` (and `live_payload` when `curr` is the latest version of a live document).
        *   Within the same `(key, val)` iteration when `i > 0` and `versions_scratch[i - 1]` is `DocumentVersion::Stored(prev)`, reuse `(val_logical_bytes, val_refcounted_bytes)` immediately to update `adjacent_version_comparisons` (`compared_transitions += 1` once per `Stored -> Stored` pair; `entry_bytes = (key.len() as u64).saturating_add(val_logical_bytes)`, `deep_cloned_bytes = entry_bytes.saturating_sub(val_refcounted_bytes)`, adding `compared_fields += 1`, `compared_logical_bytes += entry_bytes`, `compared_deep_cloned_logical_bytes += deep_cloned_bytes`, and when `prev.fields.get(key).is_some_and(|pv| val.storage_eq_with_stack(pv, &mut eq_stack))`, adding `1` to `unchanged_fields`, `entry_bytes` to `unchanged_logical_bytes`, and `deep_cloned_bytes` to `unchanged_deep_cloned_logical_bytes`, retaining cloned top-level `String` field key lengths across all unchanged fields).
    *   Add unit tests (including a `#[cfg(test)]` per-document/batch pause barrier for deterministic cancellation verification) covering all 13 `byValueType` buckets and `totalLogicalBytes == fieldKeyBytes + sum(byValueType[*].logicalBytes)`, `VectorValue` isolation and malformed-vector fallthrough into `map`, `(ptr, len)` dedup on cloned/distinct/`len == 0` `Bytes` blobs and cloned/distinct `Arc<[f64]>` vectors, `comparedDeepClonedLogicalBytes` and nested `BytesValue` + `Arc<[f64]>` inside unchanged maps/arrays for `unchangedDeepClonedLogicalBytes`, deeply nested 500+ level maps in `adjacentVersionComparisons`, tombstone-crossing skips, subcollection `{doc}` folding, empty collections/shells/tombstones, pre/mid/post-scan `db.is_cleared()` drop, empty-target all-DB reaping, deterministic `RootRef`/template order, `Aborted` (`InProgress`) rejection, and worker cancellation.
*   **Rationale:** Eliminates producer/consumer channel overhead, multi-walk traversal, recursive stack risk, and stale cleared-DB RAM retention while reusing existing error and settings types.

#### 6. [`crates/emulator-database/src/database/collection.rs`](../../crates/emulator-database/src/database/collection.rs) (Modify)

*   **Type / Scope:** Collection blocking document handle accessor and write-lock invariant comment.
*   **Proposed Changes:** Document directly on private `Collection::documents` that write guards remain strictly synchronous leaf updates (never held across `.await`), and add `pub(crate) fn copy_docs_into_blocking(&self, out: &mut Vec<Arc<DocumentMeta>>)` (`out.clear(); out.extend(self.documents.blocking_read().values().cloned());`).
*   **Rationale:** Keeps `Collection::documents` encapsulated while enabling single-buffer document handle copying without async allocations on Tokio worker threads.

#### 7. [`crates/emulator-database/src/database/document.rs`](../../crates/emulator-database/src/database/document.rs) (Modify)

*   **Type / Scope:** MVCC version snapshot helper.
*   **Proposed Changes:** Add `pub(crate) fn copy_versions_into(&self, out: &mut Vec<DocumentVersion>)` on `DocumentContents` (`out.clear(); out.extend(self.versions.iter().cloned());`).
*   **Rationale:** Lets the usage scanner copy `Arc`-backed `DocumentVersion` handles inside a brief [`read_latest_uncontended`](../../crates/emulator-database/src/database/document.rs) borrow (which bypasses `LockManager` document queues and passes `&DocumentContents` with all retained MVCC versions to the closure) into a reused scratch vector and drop the synchronous `RwLockReadGuard` before value-tree traversal.

#### 8. [`crates/emulator-database/src/database/lock/table.rs`](../../crates/emulator-database/src/database/lock/table.rs) (Modify)

*   **Type / Scope:** Lock table O(1) accessor.
*   **Proposed Changes:** Add `pub(super) fn contended_doc_count(&self) -> usize` returning `self.contended_docs.len()`.
*   **Rationale:** Exposes active contended document count in O(1) without building a `ContentionSnapshot`.

#### 9. [`crates/emulator-database/src/database/lock/mod.rs`](../../crates/emulator-database/src/database/lock/mod.rs) (Modify)

*   **Type / Scope:** Lock manager telemetry wiring and contended count accessor.
*   **Proposed Changes:** Store `telemetry: Option<Arc<ProjectTelemetry>>` on `LockManager`, delegating to a private `new_inner` helper from both `pub(crate) fn with_broadcaster_and_telemetry(..., telemetry: Arc<ProjectTelemetry>) -> Self` and `#[cfg(test)] pub(crate) fn with_broadcaster(...)` (keeping `#[cfg(test)] LockManager::new` intact so `lock/tests.rs` compiles unchanged while `--lib` builds pass `dead_code` under `-D warnings`). Add `pub(crate) fn contended_doc_count(&self) -> usize`. Invoke `if let Some(telemetry) = &self.telemetry` inside the `self.update_history_and_notify(|history| { ... })` closures of `record_wounds_and_maybe_notify` (`telemetry.record_wounds(wounds.len() as u64)`), `record_timeout_and_notify` (`telemetry.record_timeout()`), `record_upgrade_abort` (`telemetry.record_upgrade_abort()`), and `record_write_batch_retry` (`telemetry.record_write_batch_retry()`), executing strictly after `update_history_and_notify` verifies `!self.is_cleared() && !history.cleared` (leaving `ContentionHistory` in `contention.rs` untouched while remaining active across `DELETE /emulator/v1/contention`).
*   **Rationale:** Records all Wound-Wait contention counters monotonically into `ProjectTelemetry`, adding zero overhead to uncontended lock paths.

#### 10. [`crates/emulator-database/src/database/transaction/registry.rs`](../../crates/emulator-database/src/database/transaction/registry.rs) (Modify)

*   **Type / Scope:** Transaction expiry telemetry, committing-slot tracking, and active count accessor.
*   **Proposed Changes:**
    *   Add `telemetry: Option<Arc<ProjectTelemetry>>` to `RunningTransactions` via a private `new_inner` helper invoked by `pub(crate) fn new_with_telemetry(database: Weak<FirestoreDatabase>, locks: Arc<LockManager>, timeouts: Timeouts, telemetry: Arc<ProjectTelemetry>) -> Self` and `#[cfg(test)] pub(crate) fn new(...)` (`telemetry: None`, keeping `registry.rs` unit tests intact while passing `-D warnings` `dead_code` on `--lib`).
    *   Thread `telemetry: Option<&ProjectTelemetry>` into free function `expire_active_slot` only (since `reap_due_locked(&self, ...)` already accesses `self.telemetry.as_deref()`), passing `self.telemetry.as_deref()` at all 4 call sites (`reap_due_locked`, `get_active`, `take_for_commit`, `rollback`) and calling `record_expired_transaction()` only when `map.set_slot(...)` returns `Some(_)` (`Some(displaced_slot)` confirms an active slot was replaced vs. `None` if already cleared/absent).
    *   Call `record_expired_transaction()` on the 5th inline active-expiry branch inside `start_read_write_with_id` once `!is_cleared(&self.database, &self.locks)` is confirmed and `map.set_slot` commits the retry slot.
    *   Carry `pessimistic: bool` on `TxnSlot::Committing { pessimistic: bool }`, capture `let pessimistic = active.pessimistic;` in `take_for_commit`, track `committing_count: usize` / `pessimistic_committing_count: usize` across `RunningTxnMap::set_slot` and `decrement_slot_counters`, reset both fields to `0` alongside `active_count` / `pessimistic_active_count` in `RunningTxnMap::clear_all()`, update all seven production `TxnSlot::Committing` pattern-match sites (`TxnSlot::ring_kind`, `CommitSlotGuard::finalize_slot`, both read-lock and write-lock match arms in `RunningTransactions::get_active`, `RunningTransactions::take_for_commit` [plus constructing `TxnSlot::Committing { pessimistic }`], `RunningTransactions::rollback`, and `RunningTransactions::start_read_write_with_id`) plus unit tests to `TxnSlot::Committing { .. }`, and leave `clear_empty_heaps()` bound strictly to `active_count` / `pessimistic_active_count`. Add `pub(crate) fn active_counts(&self) -> (usize, usize)` returning `(map.active_count + map.committing_count, map.pessimistic_active_count + map.pessimistic_committing_count)`.
*   **Rationale:** Captures every active-to-expired transition, resets committing counters on database clear, and avoids reporting `activeTransactions: 0` when transactions await write leases during commit.

#### 11. [`crates/emulator-database/src/database/commit.rs`](../../crates/emulator-database/src/database/commit.rs) (Modify)

*   **Type / Scope:** Optimistic write-skew abort telemetry hook.
*   **Proposed Changes:** On the `rw.check_concurrency_violations(&write_leases).await` error path in `FirestoreDatabase::commit_read_write`, call `self.project.telemetry().record_optimistic_write_skew_abort()` when the error matches `CommitError::Aborted(AbortReason::OptimisticWriteSkew)` before returning the error.
*   **Rationale:** Closes the Enterprise contention omission so optimistic document-read and query write-skew aborts appear in `cumulativeSinceBoot.contention.optimisticWriteSkewAbortsTotal`.

#### 12. [`crates/emulator-database/src/database.rs`](../../crates/emulator-database/src/database.rs) (Modify)

*   **Type / Scope:** Database telemetry wiring, synchronous write-lock comment, and blocking/runtime accessors.
*   **Proposed Changes:** Pass `Arc::clone(project.telemetry_arc())` to `LockManager::with_broadcaster_and_telemetry` and `RunningTransactions::new_with_telemetry` inside `FirestoreDatabase::new_with_config_and_collections`. Document directly on private `FirestoreDatabase::collections` that write guards never cross an `.await`. Keep `collections` and `transactions` private and add `pub(crate) fn snapshot_collections_blocking(&self) -> Vec<Arc<Collection>>`, `pub(crate) fn reap_transactions_if_due(&self)`, `pub(crate) fn active_listener_count(&self) -> usize`, `pub(crate) fn active_transaction_counts(&self) -> (usize, usize)` (calling `self.transactions.reap_if_due()` then `self.transactions.active_counts()`), and `pub(crate) fn contended_doc_count(&self) -> usize`.
*   **Rationale:** Exposes O(1) runtime metrics and collection handles across private fields without modifying `Listener`.

#### 13. [`crates/emulator-database/src/project.rs`](../../crates/emulator-database/src/project.rs) (Modify)

*   **Type / Scope:** Project telemetry ownership, synchronous lock-held target resolution, single-flight semaphore, and summary entrypoint.
*   **Proposed Changes:**
    *   Store `pub(crate) long_contention_timeout: bool`, `boot_instant: std::time::Instant`, `telemetry: Arc<ProjectTelemetry>`, and `pub(crate) usage_summary_semaphore: Arc<tokio::sync::Semaphore>` (1 permit) on `FirestoreProject`.
    *   Extract synchronous `resolve_existing_databases_locked(databases: &HashMap<RootRef, Arc<FirestoreDatabase>>, targets: Option<&[RootRef]>) -> std::result::Result<Vec<Arc<FirestoreDatabase>>, GenericDatabaseError>` (`BTreeSet` dedup, `404` without lazy DB creation, `RootRef` sort on `None`), calling it under `self.databases.read().await` in `prepare_export` (preserving lock-bound `Timestamp::now()`) and from `pub(crate) async fn resolve_databases_for_usage_summary(&self, targets: Option<&[RootRef]>) -> std::result::Result<(Vec<Arc<FirestoreDatabase>>, Vec<Arc<FirestoreDatabase>>), GenericDatabaseError>` under a single `databases.read().await` guard.
    *   Call `telemetry.record_database_clear()` in `clear_database` after `databases.remove(name)` succeeds, and call `telemetry.record_import()` inside `self.databases.write().await` after swapping in `prepared` non-empty databases (after all `.await` points so cancelled futures cannot inflate `imports_total`).
    *   Expose `pub fn telemetry_snapshot(&self) -> ProjectTelemetrySnapshot`, `pub(crate) fn telemetry(&self) -> &ProjectTelemetry`, `pub(crate) fn telemetry_arc(&self) -> &Arc<ProjectTelemetry>`, opaque `#[doc(hidden)] #[derive(Debug)] pub struct UsageSummaryPermitGuard { _permit: tokio::sync::OwnedSemaphorePermit }` (named `_permit` so `-D warnings` `dead_code` passes without suppression) with `#[doc(hidden)] pub fn try_acquire_usage_summary_permit(&self) -> Option<UsageSummaryPermitGuard>` (for deterministic HTTP `409` testing without leaking Tokio primitives), and `pub async fn usage_summary(&self, targets: Option<&[RootRef]>) -> std::result::Result<ProjectUsageSummary, GenericDatabaseError>`.
*   **Rationale:** Owns project-lifetime monotonic telemetry, cancel-safe lifecycle hooks, single-lock target resolution without regressing `prepare_export`, and single-flight scan coordination.

#### 14. [`crates/emulator-database/src/lib.rs`](../../crates/emulator-database/src/lib.rs) (Modify)

*   **Type / Scope:** Crate module declarations and exports.
*   **Proposed Changes:** Declare `pub mod telemetry;` and `pub mod usage_summary;`, plus `pub use usage_summary::DatabaseUsageSummary;` and `#[doc(hidden)] pub use project::UsageSummaryPermitGuard;`.
*   **Rationale:** Exposes `ProjectTelemetrySnapshot`, `ProjectConfigSnapshot`, `ContentionTotalsSnapshot`, `DatabaseSettings`, `DatabaseUsageSummary`, and `usage_summary` types while keeping `UsageSummaryPermitGuard` usable in `admin_api.rs` without triggering `unreachable_pub`.

#### 15. [`crates/emulator-database/src/project/tests.rs`](../../crates/emulator-database/src/project/tests.rs) (Modify)

*   **Type / Scope:** Project-level monotonic telemetry and target-resolution regression tests.
*   **Proposed Changes:** Add unit tests asserting `database_clears_total`, `imports_total`, Wound-Wait totals, `optimistic_write_skew_aborts_total`, and `expired_transactions_total` (pessimistic read-write, optimistic read-write including inline retry expiration, and read-only) match expected counts and survive `clear_contention_history`, `clear_database`, and `import_snapshot`. Also verify committing counter reset in `RunningTxnMap::clear_all()`, non-increment on cancelled `import_snapshot`, and `resolve_databases_for_usage_summary` handling duplicates/missing/`Some(&[])` without lazy DB creation.
*   **Rationale:** Guards monotonic telemetry invariants at the `FirestoreProject` boundary.

*   **Phase 1 Checkpoint:** `cargo nextest run -p googleapis -p emulator-database`

---

### Phase 2: `emulator-http` Snapshot Hook, Route Mounting, and Integration Tests

#### 16. [`crates/emulator-http/src/telemetry.rs`](../../crates/emulator-http/src/telemetry.rs) (Create)

*   **Type / Scope:** Minimal public gRPC snapshot DTOs and crate-private HTTP JSON envelope `serde` models.
*   **Proposed Changes:**
    *   Define public `Copy` DTOs (`#[serde(rename_all = "camelCase")]`):
        *   `#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)] pub struct RpcOutcomeCounts { pub ok: u64, pub error: u64, pub cancelled: u64, pub in_flight: u64 }`.
        *   `#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)] pub struct GrpcRpcSnapshot` containing 18 fixed `pub RpcOutcomeCounts` fields (`get_document`, `batch_get_documents`, `commit`, `create_document`, `list_documents`, `update_document`, `delete_document`, `begin_transaction`, `rollback`, `run_query`, `execute_pipeline`, `run_aggregation_query`, `partition_query`, `write`, `listen`, `list_collection_ids`, `batch_write`, `other`).
    *   Define crate-private snapshot callback wrapper `#[derive(Clone)] pub(crate) struct GrpcRpcSnapshotProvider(Arc<dyn Fn() -> GrpcRpcSnapshot + Send + Sync>)`, implementing `pub(crate) fn new(provider: impl Fn() -> GrpcRpcSnapshot + Send + Sync + 'static) -> Self`, `pub(crate) fn get(&self) -> GrpcRpcSnapshot`, `Default` (returning `GrpcRpcSnapshot::default()` with all-zero counts), and manual `std::fmt::Debug` so `RouterBuilder` retains `#[derive(Debug)]`.
    *   Define crate-private (`pub(crate)`) response envelope models (`#[serde(rename_all = "camelCase")]`):
        *   `#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)] pub(crate) struct RpcMetricsSnapshot { pub(crate) grpc: GrpcRpcSnapshot }`.
        *   `#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)] pub(crate) struct CumulativeUsageSummary { pub(crate) database_clears_total: u64, pub(crate) imports_total: u64, pub(crate) contention: ContentionTotalsSnapshot, pub(crate) rpcs: RpcMetricsSnapshot }`.
        *   `#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)] pub(crate) struct UsageSummaryMetadata { pub(crate) schema_version: u32, pub(crate) emulator_version: String, pub(crate) generated_at: googleapis::google::protobuf::Timestamp, pub(crate) uptime_ms: u64, pub(crate) summary_generation_ms: u64, pub(crate) contains_resource_names: bool, pub(crate) config: ProjectConfigSnapshot }` (non-`Copy` due to `String`).
        *   `#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)] pub(crate) struct UsageSummaryResponse { pub(crate) metadata: UsageSummaryMetadata, pub(crate) live_databases: Vec<DatabaseUsageSummary>, pub(crate) cumulative_since_boot: CumulativeUsageSummary }` (non-`Copy` due to `Vec`).
*   **Rationale:** Keeps `emulator-http` runtime `[dependencies]` free of `http-body` and `tower`, exposes only the minimal `Copy + Default` snapshot DTOs needed by `src/lib.rs`, and keeps HTTP envelope structs crate-private alongside sibling `/emulator/v1` response types (`ImportSummaryResponse`, `SseProjectEvent`) while reusing `From<GenericDatabaseError> for RestError` in [`crates/emulator-http/src/error.rs`](../../crates/emulator-http/src/error.rs).

#### 17. [`crates/emulator-http/src/routes/emulator.rs`](../../crates/emulator-http/src/routes/emulator.rs) (Modify)

*   **Type / Scope:** `/emulator/v1/usage-summary` route router, `HEAD` short-circuit, JSON assembly, and `Content-Disposition: inline` filename formatter.
*   **Proposed Changes:**
    *   Parameterize existing `default_export_filename` into `default_download_filename(single_target: Option<&RootRef>, snapshot_time: Timestamp, all_prefix: &str, single_suffix: &str, ext: &str) -> String`: when `single_suffix.is_empty()`, emit `{prefix}-{utc}.{ext}` (keeping existing `.fsemu` export filenames intact with zero `--` regression); when `!single_suffix.is_empty()`, emit `{prefix}-{single_suffix}-{utc}.{ext}` (`demo-_default_-usage-summary-20261130T154512Z.json` when scoped to one database, vs. `firestore-emulator-usage-summary-20261130T154512Z.json` when unscoped or multi-target), preserving `MAX_PREFIX_BYTES = 200` and total filename length `<= 255` bytes.
    *   Define `#[derive(Clone, Debug)] pub(crate) struct UsageSummaryState { pub(crate) project: &'static FirestoreProject, pub(crate) grpc_rpc_snapshot: GrpcRpcSnapshotProvider }` and `pub(crate) fn usage_summary_router(project: &'static FirestoreProject, grpc_rpc_snapshot: GrpcRpcSnapshotProvider) -> Router` registering:
        ```rust
        Router::new()
            .route(
                "/emulator/v1/usage-summary",
                get(get_usage_summary).fallback(method_not_allowed_fallback("", "GET, HEAD")),
            )
            .with_state(UsageSummaryState {
                project,
                grpc_rpc_snapshot,
            })
        ```
    *   Implement `get_usage_summary(State(state): State<UsageSummaryState>, method: Method, uri: Uri) -> Result<Response>`:
        1.  Parse `?database=` via `parse_database_targets(uri.query(), true)?`, deduplicate unconditionally via `let unique_targets: BTreeSet<&RootRef> = targets.iter().collect();`, build `targets_opt = (!unique_targets.is_empty()).then(|| unique_targets.iter().copied().cloned().collect::<Vec<_>>())`, and compute `single_target = (unique_targets.len() == 1).then(|| *unique_targets.iter().next().unwrap())` for both `HEAD` and `GET`.
        2.  If `method == Method::HEAD`, verify every `root` in `unique_targets` exists via `state.project.get_existing_database(root).await.ok_or_else(|| RestError::from(GenericDatabaseError::NotFound(format!("database not found: {root}"))))?;` (importing `emulator_database::GenericDatabaseError`, no `Semaphore(1)` permit, no blocking scan) and return `200 OK` with `Content-Type: application/json`, `Content-Disposition: inline; filename="..."` (at `Timestamp::now()`), and `Body::empty()` (`Cache-Control: no-cache` is applied globally by `RouterBuilder::build()`'s `SetResponseHeaderLayer`).
        3.  Otherwise record `let started = Instant::now();`, call `let summary = state.project.usage_summary(targets_opt.as_deref()).await?;` (errors convert via existing `From<GenericDatabaseError> for RestError`), capture `let generated_at = Timestamp::now();` and `let grpc = state.grpc_rpc_snapshot.get();` immediately after the scan completes, build `UsageSummaryResponse` (using `schema_version: 1`, `env!("CARGO_PKG_VERSION").to_owned()`, `summary.telemetry.uptime_ms`, `u64::try_from(started.elapsed().as_millis()).unwrap_or(u64::MAX)`, `contains_resource_names: true`, `summary.telemetry.config`, `summary.live_databases`, and `CumulativeUsageSummary`), format `Content-Disposition: inline; filename="..."`, and return `200 OK` (`Cache-Control: no-cache` applied globally).
*   **Rationale:** Keeps `emulator::router() -> Router<&'static FirestoreProject>` unchanged, avoids conditional `#[cfg(feature = "ui")]` `get` import issues in `routes.rs`, deduplicates repeated `?database=` targets identically to `export_snapshot`, and reuses [`From<GenericDatabaseError> for RestError`](../../crates/emulator-http/src/error.rs).

#### 18. [`crates/emulator-http/src/routes.rs`](../../crates/emulator-http/src/routes.rs) (Modify)

*   **Type / Scope:** Additive `RouterBuilder::with_grpc_rpc_snapshot` hook and typed `/emulator/v1/usage-summary` route merge.
*   **Proposed Changes:**
    *   Store `project: &'static FirestoreProject` and `grpc_rpc_snapshot: GrpcRpcSnapshotProvider` (initialized to `GrpcRpcSnapshotProvider::default()`) on `RouterBuilder`.
    *   Add `pub fn with_grpc_rpc_snapshot(mut self, provider: impl Fn() -> GrpcRpcSnapshot + Send + Sync + 'static) -> Self`.
    *   Update `RouterBuilder::add_dynamic_tracing` to destructure and forward `project` and `grpc_rpc_snapshot` (`let Self { project, router, grpc_rpc_snapshot, .. } = self; ... Self { project, router, has_dynamic_tracing: true, grpc_rpc_snapshot }`).
    *   In `RouterBuilder::build(self)`, merge `emulator::usage_summary_router(project, grpc_rpc_snapshot)` onto the outer `Router` alongside existing nested `/emulator/v1` and `/v1/projects` routes (static `/emulator/v1/usage-summary` outranks `/emulator/v1/{*ref}`, with zero global `Extension` layer on other HTTP routes).
*   **Rationale:** Keeps `RouterBuilder::new(project)` and chained `.add_dynamic_tracing(...)` calls source-compatible, emits zeroed `rpcs.grpc` counts when omitted, and eliminates per-request `Extension` cloning on non-diagnostic routes.

#### 19. [`crates/emulator-http/src/lib.rs`](../../crates/emulator-http/src/lib.rs) (Modify)

*   **Type / Scope:** Crate exports.
*   **Proposed Changes:** Declare `mod telemetry;` and re-export `pub use telemetry::{GrpcRpcSnapshot, RpcOutcomeCounts};`.
*   **Rationale:** Exposes only the two small plain snapshot DTOs needed at the root server boundary while keeping HTTP response envelopes crate-private.

#### 20. [`crates/emulator-http/tests/admin_api.rs`](../../crates/emulator-http/tests/admin_api.rs) (Modify)

*   **Type / Scope:** HTTP control-plane integration tests.
*   **Proposed Changes:** Add integration tests using `RouterBuilder` + `tower::ServiceExt::oneshot` (parsing JSON via `serde_json::Value` plus public `DatabaseUsageSummary` and `GrpcRpcSnapshot`):
    *   `GET` and `HEAD /emulator/v1/usage-summary` on zero and populated databases, asserting `Content-Disposition: inline; filename="..."`, `Content-Type: application/json`, `Cache-Control: no-cache`, and verifying `HEAD` neither acquires `usage_summary_semaphore` nor returns a body.
    *   Repeatable `?database=` filtering (both with and without `/documents` suffix, confirming duplicate `?database=A&database=A` produces the single-database filename on both `GET` and `HEAD`), `400` on invalid/empty/unknown query parameters, `404` on unknown `?database=` without lazy DB creation, and `405` with `Allow: GET, HEAD` on `DELETE`/`POST` (no shadowing by `DELETE /{*ref}`).
    *   Default `RouterBuilder::new(project).build()` without `with_grpc_rpc_snapshot` emitting all 18 zeroed `rpcs.grpc` buckets, plus `.with_grpc_rpc_snapshot(...).add_dynamic_tracing(...)` chaining preserving the injected snapshot callback.
    *   Deterministic `409 Conflict (ABORTED)` by holding `project.try_acquire_usage_summary_permit()` across an HTTP `GET`, followed by `200 OK` after dropping the `UsageSummaryPermitGuard`.
    *   Parity between `--all-features` (with `ui`) and `--no-default-features` (without `ui`).
*   **Rationale:** Verifies HTTP headers, status codes, route precedence, query validation, snapshot callback propagation, and deterministic single-flight locking without TCP port binds.

*   **Phase 2 Checkpoint:** `cargo nextest run -p emulator-http --all-features && cargo nextest run -p emulator-http --no-default-features`

---

### Phase 3: Root Binary gRPC Metering Service and Black-Box E2E Suite

#### 21. [`Cargo.toml`](../../Cargo.toml) (Modify)

*   **Type / Scope:** Root package dependency manifest.
*   **Proposed Changes:** Add `http-body = { workspace = true }` under root `[dependencies]` (reusing existing root `[dev-dependencies]` `http-body-util = { workspace = true }` in unit tests).
*   **Rationale:** Provides `http_body::Body`, `Frame`, and `is_end_stream` to `src/grpc_metrics.rs` without adding external crates outside `[workspace.dependencies]`.

#### 22. [`src/grpc_metrics.rs`](../../src/grpc_metrics.rs) (Create)

*   **Type / Scope:** Root gRPC method counters, Tower middleware service/future, pass-through `GrpcMetricsBody<B>`, and unit tests.
*   **Proposed Changes:**
    *   Define `#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)] pub(crate) enum GrpcMethod` covering all 17 `google.firestore.v1.Firestore` paths plus `Other`, with `from_path(path: &str) -> Self`.
    *   Define `#[derive(Debug, Default)] pub(crate) struct GrpcRpcCounters` holding 18 unpadded method buckets of four plain `AtomicU64` counters (`started`, `ok`, `error`, `cancelled`):
        *   `pub(crate) fn new() -> Self`.
        *   `pub(crate) fn begin(self: &Arc<Self>, method: GrpcMethod) -> GrpcInFlightGuard` increments `started` with `Ordering::Relaxed`.
        *   Completion increments `ok`, `error`, or `cancelled` with `Ordering::Release`.
        *   `pub(crate) fn snapshot(&self) -> emulator_http::GrpcRpcSnapshot` loads `ok`, `error`, and `cancelled` with `Ordering::Acquire` before loading `started` with `Ordering::Relaxed` and computes `in_flight = started.saturating_sub(ok + error + cancelled)`.
    *   Define `#[derive(Debug)] pub(crate) struct GrpcInFlightGuard` owning `Arc<GrpcRpcCounters>` (`Send + Sync + Unpin + 'static`), with `finish_ok(mut self)`, `finish_error(mut self)`, and `Drop` incrementing `cancelled` if still armed.
    *   Implement `#[derive(Clone)] pub(crate) struct GrpcMetricsService<S>` with `pub(crate) fn new(inner: S, counters: Arc<GrpcRpcCounters>) -> Self`, directly wrapping `tonic::service::Routes` (no single-caller `Layer` wrapper needed), with `tower::Service` bounded by `S::Future: Unpin` and `ResBody: http_body::Body + Unpin` (confirm both `Unpin` bounds via `cargo check -p firestore-emulator` at the start of Phase 3; if either `tonic 0.14` type is `!Unpin` under `unsafe_code = "forbid"`, store `Pin<Box<F>>` in `GrpcMetricsFuture` or `Pin<Box<B>>` in `GrpcMetricsBody`).
    *   Implement `pub(crate) struct GrpcMetricsFuture<F> { inner: F, guard: Option<GrpcInFlightGuard> }` (zero `unsafe` under `Cargo.toml`'s `unsafe_code = "forbid"`, zero `Box::pin`; polling `Pin::new(&mut self.get_mut().inner).poll(cx)`):
        *   On `Service::call`, classify `req.uri().path()` via `GrpcMethod::from_path`, acquire `guard = counters.begin(method)`, and return `GrpcMetricsFuture { inner: self.inner.call(req), guard: Some(guard) }`.
        *   On `Poll::Pending`: return `Poll::Pending` (dropping while pending triggers `Drop` -> `cancelled`).
        *   On `Poll::Ready(Err(err))`: take `guard` and call `guard.finish_error()`, returning `Poll::Ready(Err(err))`.
        *   On `Poll::Ready(Ok(resp))`: take `guard` and evaluate in strict order: (1) `!resp.status().is_success()` -> `finish_error` + `GrpcMetricsBody::passthrough`, (2) initial trailers-only `grpc-status` header (`"0"` -> `finish_ok`; non-`"0"` or non-UTF-8 `to_str().is_err()` -> `finish_error`, + `passthrough`), (3) `resp.body().is_end_stream()` -> `finish_ok` + `passthrough`, else wrap unary and streaming (non-trailers-only) response bodies via `GrpcMetricsBody::grpc(body, guard)`.
    *   Implement zero-`unsafe` struct `pub(crate) struct GrpcMetricsBody<B> { inner: B, guard: Option<GrpcInFlightGuard> }` (`B: http_body::Body + Unpin`) with `grpc(inner, guard)` and `passthrough(inner)` constructors:
        *   Implement `is_end_stream(&self) -> bool` as `self.guard.is_none() && self.inner.is_end_stream()` and delegate `size_hint()`.
        *   In `poll_frame`: on `Poll::Ready(Some(Ok(frame)))`: check `if let Some(headers) = frame.trailers_ref()` to classify `grpc-status` (`"0"` or absent -> `finish_ok()`, else or non-UTF-8 `to_str().is_err()` -> `finish_error()`); in the `else` (`Frame::data`) branch, check `if this.inner.is_end_stream()` and immediately finalize `if let Some(guard) = this.guard.take() { guard.finish_ok(); }`; on `Poll::Ready(None)`, call `finish_ok()`; on `Poll::Ready(Some(Err(_)))`, call `finish_error()`; premature `Drop` with an armed guard records `cancelled`.
    *   Add unit tests using `http-body-util` and `Unpin` mock futures (`std::future::ready(...)` and `Box::pin(...)`) exercising `GrpcMethod::from_path` (all 17 methods + `Other`), 2-RMW `started`-derived `in_flight` and multi-threaded accumulation, `GrpcMetricsFuture` `Poll::Ready(Err(_))` -> `error` and premature drop while `Pending` -> `cancelled`, trailers-only ok/error, empty `2xx` `is_end_stream` -> `ok`, final `Frame::data` leaving `inner.is_end_stream() == true` -> `ok` without a follow-up poll, trailer `grpc-status` `0` / non-zero (including `1` `CANCELLED`) -> `ok` / `error`, `Poll::Ready(Some(Err(_)))` -> `error`, stream EOF -> `ok`, and premature stream drop -> `cancelled`.
*   **Rationale:** Meters all 17 gRPC methods (plus `Other`) cohesively at the transport boundary with zero added response-body boxing across `MultiplexLayer`, zero cache-line padding assumptions, and zero modifications to `crates/emulator-grpc` or `crates/emulator-http` dependencies.

#### 23. [`src/lib.rs`](../../src/lib.rs) (Modify)

*   **Type / Scope:** Server bootstrap wiring.
*   **Proposed Changes:** Add `use std::sync::Arc;` and declare `mod grpc_metrics;`. Inside `run_with_shutdown_grace`, create `let rpc_counters = Arc::new(grpc_metrics::GrpcRpcCounters::new());`, pass `{ let counters = Arc::clone(&rpc_counters); move || counters.snapshot() }` into `RouterBuilder::new(project).with_grpc_rpc_snapshot(...)`, map `rest_router` response bodies via `.map_response(|r| r.map(|b| grpc_metrics::GrpcMetricsBody::passthrough(tonic::body::Body::new(b))))`, and wrap `grpc_routes` with `grpc_metrics::GrpcMetricsService::new(grpc_routes, rpc_counters)` inside `.service(...)`.
*   **Rationale:** Shares one lock-free `Arc<GrpcRpcCounters>` across gRPC and `GET /emulator/v1/usage-summary` per server run without modifying `run`/`run_with_shutdown_grace` signatures, leaking static allocations across tests, or editing `src/multiplex.rs`.

#### 24. [`crates/emulator-tests/src/suites/usage_summary.rs`](../../crates/emulator-tests/src/suites/usage_summary.rs) (Create) and [`crates/emulator-tests/src/suites/mod.rs`](../../crates/emulator-tests/src/suites/mod.rs) (Modify)

*   **Type / Scope:** End-to-end multiplexed server black-box test suite.
*   **Proposed Changes:** Register `mod usage_summary;` in `suites/mod.rs` and implement black-box tests against a live multiplexed server (`firestore_emulator::run`, parsing HTTP JSON via `serde_json::Value`, `Vec<emulator_database::DatabaseUsageSummary>`, and `emulator_http::GrpcRpcSnapshot`) covering:
    *   gRPC unary, server-streaming (`RunQuery`, `BatchGetDocuments`), error status, and bidirectional `Listen` (`inFlight` while subscribed, `cancelled` on client drop, `activeListeners` matching live streams).
    *   Standard Wound-Wait, Enterprise `OptimisticWriteSkew` aborts, `TxnSlot::Committing` active transaction visibility, and transaction expiration (including all-DB reaping under `?database=` filter) surviving database clears and `.fsemu` imports.
    *   Pointer-deduplicated ~950 KiB `bytes::Bytes` and `Arc<[f64]>` vectors (`uniqueVectors`, `uniqueVectorBackingBytes`, `vectorDimensions` histograms) across multiple MVCC updates, `comparedDeepClonedLogicalBytes` alongside nested-refcount-excluding `unchangedDeepClonedLogicalBytes`, and nested subcollection `{doc}` folding asserting zero concrete document IDs, document field values, or `ContentionEvent` document paths and transaction/session IDs appear anywhere in the serialized JSON response.
    *   Concurrent live writers committing under `Timeouts::FAST` during a multi-thousand-revision scan with zero `ABORTED` timeout failures, plus a live-TCP client disconnect mid-scan followed by bounded polling until a subsequent `GET /emulator/v1/usage-summary` returns `200 OK`, confirming single-flight permit release.
*   **Rationale:** Validates CUJs 2–5 and the server-side HTTP/gRPC endpoints backing CUJ 1 end-to-end across the TCP/HTTP/2/gRPC/HTTP multiplex stack.

*   **Phase 3 Checkpoint:** `cargo nextest run -p firestore-emulator && cargo nextest run -p emulator-tests usage_summary`

---

### Phase 4: Web UI Always-Visible Usage Button, Modal, and `node:test` Suite

#### 25. [`ui/state.js`](../../ui/state.js) (Modify)

*   **Type / Scope:** Web UI modal state typedef.
*   **Proposed Changes:** Add `{ kind: 'usage_summary', busy: boolean, busyScope: 'current' | 'all' | null, error: string | null, abortController: AbortController | null }` to `ActiveModal`.
*   **Rationale:** Enables abortable usage summary modal state checked under `tsc --checkJs --strict`.

#### 26. [`ui/api.js`](../../ui/api.js) (Modify)

*   **Type / Scope:** Web UI HTTP client helper, shared blob fetcher, and parameterized header filename extraction.
*   **Proposed Changes:** Add `DEFAULT_USAGE_SUMMARY_FILENAME = "firestore-emulator-usage-summary.json"`, parameterize `parseContentDispositionFilename(headerValue, fallback = DEFAULT_EXPORT_FILENAME)` so `exportSnapshot` defaults remain unchanged, extract shared internal `fetchEmulatorBlob(endpoint, fallbackFilename, databases = [], opts = {})` (putting required arguments before defaulted arguments to satisfy `tsc --checkJs --strict` `TS1016`, encoding repeatable `?database=` params, passing `opts.signal`, throwing `parseApiError` on `!res.ok`, and returning `{ blob, filename }`), and expose `exportUsageSummary(databases = [], opts = {})` delegating to `fetchEmulatorBlob("/emulator/v1/usage-summary", DEFAULT_USAGE_SUMMARY_FILENAME, databases, opts)` (updating `exportSnapshot` to pass `"/emulator/v1/export"` and `DEFAULT_EXPORT_FILENAME`).
*   **Rationale:** Reuses server filename generation and consolidates snapshot/usage blob download logic in `ui/api.js`.

#### 27. [`ui/app.js`](../../ui/app.js) (Modify)

*   **Type / Scope:** Web UI topbar entry point.
*   **Proposed Changes:** Add `openUsageSummaryModal()` initializing `{ kind: 'usage_summary', busy: false, busyScope: null, error: null, abortController: null }` and render an always-visible **Usage** button (`class="btn btn-sm"`, `title="Download live usage summary (JSON)"`) next to **Import** / **Export** in `renderTopbar()` regardless of `state.databases.length`.
*   **Rationale:** Keeps the **Usage** summary modal accessible from the topbar, including when zero databases exist after test cleanup.

#### 28. [`ui/components/modals.js`](../../ui/components/modals.js) (Modify)

*   **Type / Scope:** Web UI modal renderer, strict-TS abort guard, and shared blob download helper.
*   **Proposed Changes:**
    *   Import `exportUsageSummary` from `../api.js`, extract `downloadBlob(blob, filename)` from `renderExportSnapshotModal` (preserving `try ... finally` anchor removal and 60,000 ms-delayed `URL.revokeObjectURL`), and define a strict-TS-safe `isAbortError(err)` helper (`Boolean(err && typeof err === "object" && "name" in err && err.name === "AbortError")`).
    *   Insert `if (m.kind === "usage_summary")` in `renderModal` **before** the unguarded `renderClearDbModal` fallthrough so `tsc --checkJs --strict` narrows `ActiveModal` accurately.
    *   Implement `renderUsageSummaryModal` reusing `renderDialogShell` (`titleId: "modal-title-usage-summary"`, `title: "Live Usage Summary"`):
        *   Style any notice block using existing CSS classes or `var(--...)` custom properties only (zero raw hex/`rgb()`/`hsl()` literals, complying with [`ui_regressions.rs`](../../crates/emulator-http/tests/ui_regressions.rs)).
        *   Display the pre-download notice explaining included `RootRef` database names, structural `{doc}` templates, MVCC/payload/gRPC metrics vs. excluded document IDs/field values/`ContentionEvent` records and out-of-band anonymization for external sharing.
        *   Render **Current Database** (`btn btn-primary`, `?data-autofocus=${Boolean(activeRoot)}`, disabled when `m.busy` or no active database, label `m.busy && m.busyScope === "current" ? "Downloading..." : "Current Database"`; notes `cumulativeSinceBoot` stays process-wide) and **All Databases** (`btn`, `?data-autofocus=${!activeRoot}`, disabled when `m.busy`, label `m.busy && m.busyScope === "all" ? "Downloading..." : "All Databases"`).
        *   Keep footer **Cancel** button enabled while busy: clicking **Cancel** while busy calls `m.abortController?.abort()` (keeping the modal open in idle state once cancelled without setting `m.error`); clicking **Cancel** while idle calls `close()`.
        *   Immediately after `await exportUsageSummary(...)` resolves, check `if (controller.signal.aborted || state.modal !== m)` and reset `m.busy = false; m.busyScope = null; m.abortController = null; callbacks.onRerender(); return;` without invoking `downloadBlob` or toasts. Clear `m.abortController = null` across abort, error, and success exits. On non-abort error, set `m.error = err instanceof Error ? err.message : String(err)`; on success, call `downloadBlob`, clear `state.modal = null`, and emit `callbacks.onToast(\`Downloaded usage summary ${filename}\`, "info")`.
*   **Rationale:** Reuses modal accessibility and blob cleanup, matches `tsc --strict` narrowing, prevents stale async downloads/toasts on late **Cancel**, and avoids relaxing Escape locks on mutating modals.

#### 29. [`ui/tests/usage-summary.test.mjs`](../../ui/tests/usage-summary.test.mjs) (Create)

*   **Type / Scope:** Zero-dependency `node:test` Web UI test suite.
*   **Proposed Changes:** Mirror the local DOM/URL mock setup (`document.body`, `document.createElement("a")`, `URL.createObjectURL`, `URL.revokeObjectURL`, `blobResponse`) from `ui/tests/snapshot-import-export.test.mjs` and add tests covering:
    *   **Usage** topbar button renders when zero databases exist and when databases exist.
    *   Clicking **Usage** opens `usage_summary` modal (`titleId: "modal-title-usage-summary"`, WAI-ARIA attributes, `[data-autofocus]`, resource-name notice); **Current Database** disabled when zero databases exist and enabled when active.
    *   **All Databases** and **Current Database** call `GET /emulator/v1/usage-summary` (with/without `?database=` and `AbortSignal`), set `"Downloading..."` only on the active `busyScope` button, extract filename from `Content-Disposition: inline`, invoke `downloadBlob` + 60,000 ms URL revocation, close modal, and emit info toast.
    *   Clicking **Cancel** while busy rejects mock `fetch` with `Object.assign(new Error("Aborted"), { name: "AbortError" })` (satisfying `ui/tests/eslint.config.mjs` without needing `DOMException` in test globals), returns the modal to idle without setting `m.error`, leaves global Escape/backdrop locked while busy, and guards against post-resolution download/toast when aborted after response arrival.
    *   `409 Conflict` and `404 Not Found` responses keep the modal open, render `err.message` in the error banner, and restore idle buttons.
*   **Rationale:** Verifies Web UI type safety, linting, accessibility, abort handling, and download behavior under `just ui-check` and `just ui-test`.

*   **Phase 4 Checkpoint:** `just ui-check && just ui-test`

---

### Phase 5: Subsystem READMEs and Full CI Verification

#### 30. Architecture and Subsystem READMEs (Modify)

*   **Files:** [`README.md`](../../README.md), [`src/README.md`](../../src/README.md), [`crates/googleapis/README.md`](../../crates/googleapis/README.md), [`crates/googleapis/src/README.md`](../../crates/googleapis/src/README.md), [`crates/emulator-database/README.md`](../../crates/emulator-database/README.md), [`crates/emulator-database/src/README.md`](../../crates/emulator-database/src/README.md), [`crates/emulator-database/src/database/README.md`](../../crates/emulator-database/src/database/README.md), [`crates/emulator-database/src/database/lock/README.md`](../../crates/emulator-database/src/database/lock/README.md), [`crates/emulator-database/src/database/transaction/README.md`](../../crates/emulator-database/src/database/transaction/README.md), [`crates/emulator-http/README.md`](../../crates/emulator-http/README.md), [`crates/emulator-http/src/README.md`](../../crates/emulator-http/src/README.md), [`crates/emulator-http/src/routes/README.md`](../../crates/emulator-http/src/routes/README.md), [`crates/emulator-tests/src/README.md`](../../crates/emulator-tests/src/README.md), [`ui/README.md`](../../ui/README.md), [`ui/components/README.md`](../../ui/components/README.md).
*   **Type / Scope:** Subsystem documentation updates.
*   **Proposed Changes:** Document iterative `Value::storage_eq` / `Value::storage_eq_with_stack`, iterative `MapValue::storage_eq` / `MapValue::storage_eq_with_stack`, `DatabaseSettings` serde, `GET`/`HEAD /emulator/v1/usage-summary`, `ProjectTelemetry`, `usage_summary`, `Collection::copy_docs_into_blocking`, `FirestoreDatabase::snapshot_collections_blocking` / `reap_transactions_if_due`, `resolve_existing_databases_locked`, the synchronous write-lock invariant on `FirestoreDatabase::collections`/`Collection::documents`, `with_broadcaster_and_telemetry`, `new_with_telemetry` + `TxnSlot::Committing`, `GrpcRpcSnapshot` / `RouterBuilder::with_grpc_rpc_snapshot`, `GrpcRpcCounters` / `GrpcMetricsService` / `GrpcMetricsFuture` / `GrpcMetricsBody` in `src/grpc_metrics.rs`, the `usage_summary` black-box suite, and the Web UI **Usage** modal and `exportUsageSummary` helper.
*   **Rationale:** Keeps repository subsystem contracts and method inventories synchronized with implemented code.

*   **Phase 5 Checkpoint:** `just && just doc`

--------------------------------------------------------------------------------

## Verification Plan

*   **Formatting and Documentation Build:**
    *   `just fmt-check` (`cargo +nightly fmt --all --check`).
    *   `just doc` (`cargo doc --no-deps --workspace`).
*   **Static Analysis and Linting:**
    *   `just lint` (runs `cargo clippy --workspace --all-targets --all-features -- -D warnings`, `just sdk-lint`, and `just ui-check` running `tsc --checkJs --strict` on `ui/app.js` and `ui/tests/` plus ESLint on `ui/tests`).
*   **Rust Unit, Feature-Parity, and Black-Box Tests:**
    *   `just test` (runs workspace `nextest` with default features—including `emulator-tests` black-box suites such as `usage_summary`—plus `--no-default-features` excluding `emulator-tests` and `emulator-bench`, plus workspace doctests).
*   **Web UI Unit and Regression Tests:**
    *   `just ui-test` (`node --test ui/tests/*.test.mjs`, including `ui/tests/usage-summary.test.mjs`).
*   **SDK Conformance and Full CI Gate:**
    *   `just sdk-test` (rebuilds `--no-default-features` and runs the Cloud Firestore JS SDK conformance suite to confirm zero regressions in Firestore semantics).
    *   `just` (runs the default CI gate: `fmt-check`, `lint`, `test`, `ui-test`, and `sdk-test`; run `just doc`, `just cov`, and `emulator-bench` separately).
*   **`emulator-database` / `googleapis` Hot-Path Benchmark Check (`emulator-bench`):**
    *   Before edits: `just bench-save before-usage --suite mvcc`, `just bench-save before-usage-ms --suite multi_service`.
    *   After edits: `just bench-save after-usage --suite mvcc`, `just bench-save after-usage-ms --suite multi_service`.
    *   Compare with `just bench-compare before-usage after-usage --suite mvcc` and `just bench-compare before-usage-ms after-usage-ms --suite multi_service`, verifying that Criterion wall-clock latency classifies as `~noise` (`|Δ%| < 5.0%` or overlapping 95% confidence intervals) and DHAT heap `residual_bytes` (`post_clear.curr_bytes` remaining after `FirestoreProject::clear_database` and listener teardown) stays `<= 4,096 bytes`. Note that `emulator-bench` calls `emulator_grpc::service` directly and does not exercise `GrpcMetricsService`; zero-reboxing and lock-free increments in `src/grpc_metrics.rs` are checked via type signatures and `src/grpc_metrics.rs` unit tests.
*   **Test Coverage Check:**
    *   Run workspace `just cov` (`cargo llvm-cov nextest --workspace --exclude emulator-bench`, using crate-scoped `just cov <crate>` only as an optional fast-iteration shortcut) to verify line/region coverage across `crates/googleapis/src/value_ext.rs`, `crates/googleapis/src/map_value.rs`, `crates/emulator-database/src/usage_summary.rs`, `crates/emulator-database/src/telemetry.rs`, `crates/emulator-http/src/telemetry.rs`, `crates/emulator-http/src/routes/emulator.rs`, `src/grpc_metrics.rs`, and `src/lib.rs`.

--------------------------------------------------------------------------------

<!-- Provenance: Indicates initial structural drafting via EGM. -->

*Drafted with EGM*
