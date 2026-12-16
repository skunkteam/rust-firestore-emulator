# Empirical Workload Findings, Optimization Priorities, and Benchmark Scenarios 22–25

*   **Author:** Paco van der Linden (@pavadeli)
*   **Status:** Implemented
*   **Date:** 2026-12-03

--------------------------------------------------------------------------------

> [!NOTE]
> Extends [`emulator-benchmarking-suite.md`](./emulator-benchmarking-suite.md) and builds on empirical telemetry from [`emulator-live-usage-summary.md`](./emulator-live-usage-summary.md) (`GET /emulator/v1/usage-summary`). All benchmark additions (`22`–`25`) are strictly additive so existing baselines for scenarios `1`–`21` remain directly comparable. `## Empirical Findings` below records the pre-PR-2 `96 B` `Value` baseline; see [Prioritized Optimization Tracks](#prioritized-optimization-tracks) for PR 2's `56 B` update.

> [!NOTE]
> Further extended by PR 3a and PR 3b in [`mvcc-structural-sharing.md`](./mvcc-structural-sharing.md): PR 3a additively expands `crates/emulator-bench` from `25` to `28` scenarios (`#26` `mvcc/partial_update_nested_subfields/standard`, `#27` `mvcc/set_overwrite_partial_change/standard`, and `#28` `mvcc/single_version_nested_maps/standard`) while preserving `#1`–`#25` for baseline comparability, and PR 3b implements **Track 1b + Track 2** (`FieldMap`, `.extern_path` `Document`, `16 B` `MapValue`, `40 B` `Value`, and MVCC structural sharing).

## Overview

[`emulator-benchmarking-suite.md`](./emulator-benchmarking-suite.md) established `crates/emulator-bench` with 21 synthetic scenarios across five suites (`mvcc`, `vectors`, `queries`, `listeners`, `multi_service`). While those scenarios enabled PR 1 ([`compact-vector-memory.md`](./compact-vector-memory.md)) to replace uncompacted `VectorValue` storage (`Vec<Value>` -> `Arc<[f64]>`), they were authored before empirical telemetry existed for real multi-service application stacks.

With [`emulator-live-usage-summary.md`](./emulator-live-usage-summary.md) (`GET /emulator/v1/usage-summary`, `schemaVersion: 1`) now landed at `ba5bcdd`, we captured an anonymized live usage profile from a real multi-service application seeding run (`uptimeMs: 344489`, ~5.74 minutes, `summaryGenerationMs: 37`, two `STANDARD` / `PESSIMISTIC` databases, `44.6 RPC/s`). Comparing that live profile against our existing 21-scenario suite reveals four high-impact optimization opportunities—and four gaps in benchmark coverage:

1.  **Small, Map-Heavy Documents & Non-`Bytes` MVCC Copy Amplification:** Real documents average `703 B` (`~24.5` `Value` nodes and `~5.6` nested `MapValue`s per version), making `size_of::<Value>() == 96 B` (`>3×` logical bytes in inline AST slots alone) and `existing_fields.cloned()` in [`apply_updates`](../../crates/emulator-database/src/database/commit.rs#L668-L683) dominant RAM multipliers—while `mvcc/partial_update_untouched/standard` only exercises `16 KiB` flat-string documents with two nested maps.
2.  **`BatchGetDocuments` Dominance (`48.4%` of RPCs, `GetDocument: 0`):** Client SDKs issue reads through [`batch_get_documents`](../../crates/emulator-grpc/src/lib.rs#L405-L444), which unconditionally spawns a Tokio worker task, `mpsc::channel(16)`, `Arc<Mutex<...>>`, and `Arc<AtomicBool>`, whereas our existing point-read benchmarks only measure unary [`get_document`](../../crates/emulator-grpc/src/lib.rs#L368-L392).
3.  **High Collection Cardinality (`639` Collections, Mostly 1-Doc Nested Subcollections):** `Primary DB` contains `436` two-level nested `<service>:inboxes/{doc}/subscribers/{doc}/documents` collections averaging ~1 doc each, causing [`Query::applicable_collections`](../../crates/emulator-database/src/database/query.rs#L1205-L1209) to linearly scan all `C` collections even on single-collection (`all_descendants == false`) queries.
4.  **Cross-Service `Listen` Fan-Out (`36+` Listeners Across `35` Services):** [`FirestoreDatabase::send_event`](../../crates/emulator-database/src/database.rs#L836-L859) broadcasts every commit over a database-wide `broadcast::channel`, waking all `36+` listeners on unrelated services (~97% discarded events).

This document records the anonymized empirical baseline, defines four prioritized optimization tracks (`Track 1`–`Track 4`), specifies four additive benchmark scenarios (`22`–`25`, expanding `crates/emulator-bench` from `21` to `25` scenarios), and sets a follow-up paired measurement protocol (`post-seed` + `post-full-simulation` + OS RSS).

---

## Capture Context & Seed-Only Caveats

The empirical snapshot was collected via [`GET /emulator/v1/usage-summary`](../../crates/emulator-http/src/routes/emulator.rs#L214-L278) (`schemaVersion: 1`, [`UsageSummaryResponse`](../../crates/emulator-http/src/telemetry.rs#L98-L102)) immediately after a multi-service application seeding phase completed:

| Capture Property | Observed Value | Source Field / Note |
| :--- | :--- | :--- |
| Schema & generation time | `schemaVersion: 1`, `summaryGenerationMs: 37` | [`UsageSummaryMetadata`](../../crates/emulator-http/src/telemetry.rs#L86-L94) (`37 ms` `spawn_blocking` scan) |
| Process uptime | `uptimeMs: 344489` (~5.74 min) | `metadata.uptimeMs` |
| Live databases | `2` (`Primary DB`, `Secondary DB`), both `STANDARD` / `PESSIMISTIC` | `liveDatabases[].settings` |
| Completed gRPC throughput | `15,364` completed RPCs (`44.6 RPC/s` avg) + `37` open `Listen` streams | `cumulativeSinceBoot.rpcs.grpc` |
| Contention timeouts / expirations | `timeoutsTotal: 0`, `expiredTransactionsTotal: 0` | `cumulativeSinceBoot.contention` |

### Seed-Only Caveats

Because this capture reflects **application seeding only** rather than a full interactive or CI end-to-end simulation run, five structural caveats apply:

1.  **Shallow MVCC Version Depth & Zero Tombstones:** `maxVersionsPerDocument = 16`, `56.6%` of documents hold exactly `1` version, `0` documents have `> 16` versions (`"17-64"`, `"65-256"`, `"257-1024"`, and `"1025+"` buckets in [`VersionDepthHistogram`](../../crates/emulator-database/src/usage_summary.rs#L77-L94) are all `0`), and `deletedTombstones = 0` (`deletedTombstoneDocuments = 0`). Full simulation runs with long-lived hot documents or delete/recreate loops will amplify MVCC history depth beyond `16` revisions.
2.  **Zero Enterprise Edition or Vector Traffic:** Both databases ran `STANDARD` / `PESSIMISTIC` with `ExecutePipeline: 0` and zero `VectorValue` fields.
3.  **Small `BytesValue` Blobs (`476 B` Average):** `BytesValue` backing allocations averaged `476 B` (`1,769` unique blobs), whereas full multi-service simulation workloads can store significantly larger compressed or encrypted payloads (such as ~950 KiB blobs already modeled in `mvcc/mutated_bytes_950k/standard`).
4.  **No Per-RPC Batch-Size or Query-Shape Histograms:** [`GrpcRpcSnapshot`](../../crates/emulator-http/src/telemetry.rs#L21-L40) aggregates RPC outcomes (`ok`, `error`, `cancelled`, `inFlight`) per method without histograms of `BatchGetDocumentsRequest.documents.len()` or `RunQuery` selector/filter/limit shapes.
5.  **Logical Payload Bytes Only (No OS RSS Inside JSON):** Per [`emulator-live-usage-summary.md`](./emulator-live-usage-summary.md#L66) (`NG4`), the endpoint omits OS process RSS to avoid platform-specific FFI. Physical RSS amplification (`Value` inline overhead, `HashMap` bucket capacity, `jemalloc`/system arena pages) must be captured externally via `ps` or container stats.

---

## Empirical Findings

### 1. gRPC RPC Mix & Exact Lock Accounting

Across `344.489 s` (`15,364` completed RPCs + `37` open `Listen` streams), client traffic concentrates overwhelmingly in three RPC methods:

| gRPC Method | Completed (`ok` / `err` / `cancelled`) | `inFlight` | Share of Completed | Avg Rate |
| :--- | :--- | :---: | :---: | :---: |
| `BatchGetDocuments` | `7,440 ok` + `1 err` (`7,441`) | `0` | `48.4%` | `21.60/s` |
| `Commit` | `5,563 ok` + `21 err` (`5,584`) | `0` | `36.3%` | `16.21/s` |
| `RunQuery` | `2,139 ok` | `0` | `13.9%` | `6.21/s` |
| `RunAggregationQuery` | `89 ok` | `0` | `0.6%` | `0.26/s` |
| `Listen` | `83 ok` + `1 cancelled` (`84`) | `37` (`36` Primary DB + `1` Secondary DB) | `0.5%` | `0.24/s` |
| `Rollback` | `22 ok` | `0` | `0.1%` | `0.06/s` |
| `BatchWrite` | `5 ok` | `0` | `<0.1%` | `0.01/s` |
| `GetDocument` | `0` | `0` | `0.0%` | `0/s` |
| `BeginTransaction` | `0` | `0` | `0.0%` | `0/s` |
| `ExecutePipeline` | `0` | `0` | `0.0%` | `0/s` |

Key behavioral observations:

*   **`BatchGetDocuments` Replaces `GetDocument`; Inline `newTransaction` Replaces `BeginTransaction`:** Real SDK clients route single-document and multi-document reads alike through `BatchGetDocuments` (`48.4%` of RPCs, `GetDocument: 0`) and open read-write transactions lazily via `consistency_selector = NewTransaction(...)` on `BatchGetDocuments` and `RunQuery` ([`resolve_consistency`](../../crates/emulator-grpc/src/lib.rs#L84-L107), leaving `BeginTransaction: 0`).
*   **Exact Wound-Wait Lock & Rollback Accounting:** Contention counters match transaction rollbacks and RPC errors 1:1 with zero unexplained aborts:
    *   `20` wounds ([`LockManager::record_wounds_and_maybe_notify`](../../crates/emulator-database/src/database/lock/mod.rs#L352-L382)) + `2` upgrade aborts ([`LockManager::record_upgrade_abort`](../../crates/emulator-database/src/database/lock/mod.rs#L394-L415), triggered at [`commit.rs#L379`](../../crates/emulator-database/src/database/commit.rs#L379)) `== 22` `Rollback` RPCs `== 21` `Commit` errors + `1` `BatchGetDocuments` error (`~0.39%` abort rate across `5,584` `Commit` RPCs, with `0` timeouts and `0` expired transactions).

### 2. Storage Shape, Collection Cardinality & Inline AST Amplification

`Primary DB` dominates memory usage, characterized by high subcollection cardinality, small documents, and dense nested maps:

| Storage Metric (`Primary DB`) | Observed Value | Structural Detail |
| :--- | :--- | :--- |
| Live documents / total versions | `6,337` live docs / `13,337` stored versions | `0` deleted tombstones; `56.6%` at 1 version; max `16` versions/doc |
| Templates & collection instances | `202` path templates across `639` instances | `35` `<service>` prefixes; `436` instances are `<service>:inboxes/{doc}/subscribers/{doc}/documents` (~1 doc/instance) |
| Live logical payload | `4.25 MiB` (`4,456,571 B`) | Avg `703 B/doc` (`65% < 512 B`, `27% 512 B–2 KiB`); avg string `29.8 B` |
| All-versions logical payload | `9.27 MiB` (`9,717,961 B`) | `2.18×` live logical payload |
| Stored `Value` AST nodes | `326,844` `Value` nodes (`~24.5`/version) | Includes `161,155` string values |
| Stored maps (`HashMap` count) | `74,375` nested `MapValue`s (`~5.6`/version) + `13,337` doc root maps | `87,712` `HashMap` instances total across stored versions |
| Inline `Value` slot footprint | `~29.9 MiB` (`326,844 × 96 B`) | `>3×` all-versions logical bytes (`9.27 MiB`) before `HashMap` load factor, key `String`s, or heap buffers |

Meanwhile, **`Secondary DB`** holds `93` live documents (`44.4 KiB` live logical payload) across 2-level subcollections, notable for heavy use of `ReferenceValue` fields (`17.3%` of its live logical bytes).

The critical memory multiplier in `Primary DB` is **AST structural overhead rather than raw payload size**:

*   In [`crates/googleapis/src/map_value.rs#L57-L61`](../../crates/googleapis/src/map_value.rs#L57-L61), compile-time checks verify `size_of::<MapValue>() == 48 B` and `size_of::<Value>() == 96 B` on 64-bit targets. Every `Value` pays `96 B` inline because `ValueType::FunctionValue(Function)` ([`document.proto#L157`](../../crates/googleapis/include/google/firestore/v1/document.proto#L157)) is unboxed inside `ValueType` (`Function` embeds `String` + `Vec<Value>` + `HashMap<String, Value>` = `96 B`, see [`compact-vector-memory.md`](./compact-vector-memory.md#verified-64-bit-memory-layout-rustc-1900)), and `MapValue` holds `HashMap<String, Value>` (`48 B`) inline.
*   Across `326,844` stored `Value` nodes (`~24.5` per version), inline `Value` enum slots alone consume `31,377,024 B` (`~29.9 MiB`, `3.23×` the `9.27 MiB` logical payload)—even before adding `HashMap` table capacity/load-factor slack across `87,712` maps, field-key `String` headers/allocations, and `161,155` string heap buffers.

### 3. MVCC Copy Amplification & `BytesValue` Deduplication

[`AdjacentVersionComparisons`](../../crates/emulator-database/src/usage_summary.rs#L191-L199) exposes how much work MVCC partial updates currently waste on non-refcounted fields:

*   **Across all `7,000` adjacent-version transitions in `Primary DB` (`57,852` compared top-level fields):**
    *   `85.7%` of top-level fields remain unchanged (averaging `1.18` changed fields out of `8.3` top-level fields per transition).
    *   `71.6%` of deep-cloned logical bytes (`3,804,320 B` = `3.63 MiB`, accounting for `72.3%` of all extra MVCC logical bytes beyond `livePayload`) are identical non-`Bytes` values deep-copied by [`apply_updates`](../../crates/emulator-database/src/database/commit.rs#L668-L683).
*   **Dominant `<service>:tasks` Archetype (`21` services, `1,355` docs, `5,880` versions):**
    *   Accounts for `54.2%` of `Primary DB` all-versions logical bytes (averaging `4.34` versions/doc).
    *   `89.9%` of top-level fields and `80.5%` of deep-cloned logical bytes remain unchanged across transitions, with almost zero `BytesValue` fields.
*   **`BytesValue` (`bytes::Bytes`) Sharing:**
    *   Configuring `.bytes("bytes_value")` in [`crates/googleapis/build.rs#L70`](../../crates/googleapis/build.rs#L70) saved `~228 KiB` during seeding (`1,051 KiB` logical across `3,259` references vs. `822 KiB` unique backing bytes across `1,769` unique blobs, averaging `476 B`).
    *   While `bytes::Bytes` sharing works as intended on `BytesValue`, nearly all MVCC copy amplification in the seed capture (`<service>:tasks` and nested metadata maps) occurs in non-`Bytes` fields (`StringValue`, nested `MapValue`, `ArrayValue`, and scalars) where `existing_fields.cloned()` still deep-copies every untouched value.

---

## Prioritized Optimization Tracks

> [!NOTE]
> **Status & Track 1 Reconciliation (PR 2 & PR 3):** Supersedes the pre-PR-2 Track 1 plan below (table row 1 and `### Track 1`), splitting Track 1 into **Track 1a (PR 2 — Implemented)** and **Track 1b + Track 2 (PR 3 — Implemented)**:
>
> *   **Track 1a (PR 2 — Implemented):** Boxed only `ValueType::FunctionValue` (`Box<Function>`) via `.boxed(".google.firestore.v1.Value.value_type.function_value")` in [`crates/googleapis/build.rs`](../../crates/googleapis/build.rs), shrinking 64-bit `size_of::<Value>()` from `96 B` to `56 B` (`MapValue` stays inline at `48 B`, zero added allocations on stored documents). `PipelineValue` (`24 B` inline, below both `MapValue` [`48 B`] and `BytesValue` [`32 B`]) stayed unboxed in PR 2 and remains `24 B` unboxed in PR 3b.
> *   **Track 1b + Track 2 (PR 3 — Implemented via [`mvcc-structural-sharing.md`](./mvcc-structural-sharing.md)):** Adopted zero-`unsafe` two-tier copy-on-write `FieldMap` (`8 B`, `Small(Vec<Arc<FieldEntry>>)` `1..=32` sorted unique keys / `Large(Box<HashSet<KeyedEntry>>)` `> 32` with `<= 16` demotion) in [`crates/googleapis/src/field_map.rs`](../../crates/googleapis/src/field_map.rs) alongside `.extern_path` [`Document`](../../crates/googleapis/src/document.rs) and `MapValueInner::Fields(FieldMap)` (shrinking 64-bit `MapValue` from `48 B` to `16 B` and `Value` from `56 B` to `40 B` while keeping `Value` `prost`-generated), pointer-shared untouched top-level and nested entries across MVCC partial updates (`apply_updates`), reads (`O(1)` `StoredDocumentVersion::to_document()`), and projections (`project_fields()`), reconciled unchanged `set()` subtrees via `FieldMap::dedup_against`, and updated `usage_summary.rs` (`schemaVersion: 1`) with single-pass `PairState` accounting.

Synthesizing the empirical RPC mix, AST density, collection cardinality, and listener fan-out defines four prioritized optimization tracks for follow-up PRs:

| Priority | Track | Target Subsystem & Verified Bottleneck | Empirical Leverage | Primary Benchmark Scenario(s) |
| :---: | :--- | :--- | :--- | :--- |
| **1** | **Compact `Value` / `MapValue` Layout (PR 2)** | [`crates/googleapis/src/map_value.rs#L57-L61`](../../crates/googleapis/src/map_value.rs#L57-L61), [`crates/googleapis/build.rs`](../../crates/googleapis/build.rs): unboxed `FunctionValue` inflates `size_of::<Value>()` to `96 B` (`~29.9 MiB` inline slots vs. `9.27 MiB` logical bytes) | Cuts per-node footprint across `326,844` `Value`s & `74,375` nested `MapValue`s (`65%` docs `< 512 B`) | `mvcc/partial_update_nested_maps/standard` (#22) |
| **2** | **MVCC Structural Sharing on Non-`Bytes` Fields (PR 3)** | [`commit.rs#L569`](../../crates/emulator-database/src/database/commit.rs#L569) -> [`apply_updates`](../../crates/emulator-database/src/database/commit.rs#L668-L683): `existing_fields.cloned()` (`#L673`) deep-clones untouched strings, nested maps, and arrays | Eliminates `85.7%` untouched field clones (`89.9%` in `<service>:tasks`; `71.6%` / `3.63 MiB` deep-cloned bytes) | `mvcc/partial_update_nested_maps/standard` (#22), `mvcc/partial_update_untouched/standard` (#1) |
| **3** | **`BatchGetDocuments` Fast Path** | [`crates/emulator-grpc/src/lib.rs#L405-L444`](../../crates/emulator-grpc/src/lib.rs#L405-L444) -> [`spawn_batch_get_worker`](../../crates/emulator-grpc/src/lib.rs#L146-L218): spawns Tokio task + `mpsc::channel(16)` + `Arc<Mutex<Option<NewTxnGuard>>>` + `Arc<AtomicBool>` even for 1-doc reads | Targets `48.4%` of real RPCs (`21.60/s`, `GetDocument: 0`) | `mvcc/batch_get_single/standard` (#23) vs. `mvcc/point_get_latest/standard` (#3) |
| **4a** | **High-Collection-Cardinality Queries (`O(1)` Lookup)** | [`query.rs#L1205-L1209`](../../crates/emulator-database/src/database/query.rs#L1205-L1209): `Query::applicable_collections` runs `db.collections.filter_values_cloned(...)` (`O(C)`) even when `all_descendants == false` | Avoids scanning `639+` collections (`436` 1-doc nested subcollections) on every cold `RunQuery` (`13.9%` of RPCs) | `queries/high_collection_count/standard` (#24) |
| **4b** | **Collection-Scoped Listener Dispatch** | [`database.rs#L836-L875`](../../crates/emulator-database/src/database.rs#L836-L875) -> [`listener.rs#L242-L303`](../../crates/emulator-database/src/listener.rs#L242-L303), [`listener.rs#L958-L1001`](../../crates/emulator-database/src/listener.rs#L958-L1001): database-wide `broadcast::channel(1024)` wakes all `36+` listeners | Eliminates `~97%` wasted listener wakeups/evaluations across `35`+ independent services | `listeners/cross_service_fanout/standard` (#25) |

### Track 1 — Compact `Value` / `MapValue` Layout (PR 2: Cold-Variant Boxing in `crates/googleapis`)

*   **Root cause:** `Value` (`size_of::<Value>() == 96 B` at [`crates/googleapis/src/map_value.rs#L60`](../../crates/googleapis/src/map_value.rs#L60)) stores `ValueType::FunctionValue(Function)` inline alongside `48 B` `MapValue`. In small, map-heavy documents (`~24.5` `Value`s and `~5.6` nested maps per version), nearly every scalar (`Boolean`, `Integer`, `Double`, `Null`, `Timestamp`, `String`) and nested map pays `96 B` for its enum slot.
*   **Planned optimization:** Box cold expression/pipeline variants (`FunctionValue`, `PipelineValue`) in [`crates/googleapis/build.rs`](../../crates/googleapis/build.rs) and compact `MapValueInner::Fields` representation inside [`crates/googleapis/src/map_value.rs`](../../crates/googleapis/src/map_value.rs) (as outlined in [`compact-vector-memory.md`](./compact-vector-memory.md#verified-64-bit-memory-layout-rustc-1900)) to bring `size_of::<Value>()` down from `96 B` toward `32–40 B`.
*   **Why Scenario 22 is needed:** Scenario 1 (`mvcc/partial_update_untouched/standard`) holds `16 KiB` flat strings (`payload_bytes = 16384`) where string payload bytes dwarf `Value` struct size. Scenario 22 (`mvcc/partial_update_nested_maps/standard`) uses `32 B` short strings and `5` nested maps across `10` top-level fields so shrinking `size_of::<Value>()` produces a large, direct drop in `Retained RAM` and `Peak RAM`.

### Track 2 — MVCC Structural Sharing on Non-`Bytes` Fields (PR 3)

*   **Root cause:** In [`crates/emulator-database/src/database/commit.rs#L568-L574`](../../crates/emulator-database/src/database/commit.rs#L568-L574), every partial `Commit` (`update_mask`) invokes [`apply_updates`](../../crates/emulator-database/src/database/commit.rs#L668-L683), whose first line (`#L673`) runs `let mut fields = existing_fields.cloned().unwrap_or_default();`. That deep-clones all untouched entries in `StoredDocumentVersion.fields` before stamping a new `DocumentVersion::Stored` ([`document.rs#L288-L309`](../../crates/emulator-database/src/database/document.rs#L288-L309))—repeating the full allocation work for `85.7%` of top-level fields (`89.9%` in `<service>:tasks`).
*   **Planned optimization:** Introduce copy-on-write / `Arc`-backed structural sharing for untouched document fields and nested maps on partial updates without altering [`Value::fields_storage_eq`](../../crates/googleapis/src/value_ext.rs#L230-L247) no-op detection (`StagedDocument::stage_update` at [`commit.rs#L647`](../../crates/emulator-database/src/database/commit.rs#L647)).

### Track 3 — `BatchGetDocuments` Non-Spawning Fast Path (`crates/emulator-grpc`)

*   **Root cause:** [`FirestoreEmulator::batch_get_documents`](../../crates/emulator-grpc/src/lib.rs#L405-L444) resolves database and consistency (`resolve_consistency`), then unconditionally calls [`spawn_batch_get_worker`](../../crates/emulator-grpc/src/lib.rs#L146-L218). Every single-doc `BatchGetDocuments` call allocates `Arc<Mutex<Option<NewTxnGuard>>>` (`#L155`), `Arc<AtomicBool>` (`#L157`), a 16-slot bounded channel `mpsc::channel(16)` (`#L159`), and spawns a Tokio task (`tokio::spawn`, `#L161-L211`) wrapped in `ReceiverStream` inside `BoxStream` (`#L395`), whereas unary [`FirestoreEmulator::get_document`](../../crates/emulator-grpc/src/lib.rs#L368-L392) executes `database.get_doc(...)` inline on the request future.
*   **Planned optimization:** Add an inline non-spawning fast path (for single-document or small non-streaming `BatchGetDocuments` reads) that preserves exact `BatchGetDocumentsResponse` framing (`transaction` token on first frame, `Missing`/`Found`, `read_time`) and cancellation/rollback semantics of [`NewTxnGuard`](../../crates/emulator-grpc/src/lib.rs#L51-L82) without `tokio::spawn` or `mpsc::channel(16)`.

### Track 4 — High-Collection-Cardinality Queries & Collection-Scoped Listeners

*   **Track 4a — `O(1)` Lookup in `Query::applicable_collections`:**
    *   In [`crates/emulator-database/src/database.rs#L120`](../../crates/emulator-database/src/database.rs#L120), `FirestoreDatabase::collections` already stores collections in `SyncWriteMap<DefaultAtom, Arc<Collection>>` keyed by `collection_id`. However, [`Query::applicable_collections`](../../crates/emulator-database/src/database/query.rs#L1205-L1209) calls [`SyncWriteMap::filter_values_cloned`](../../crates/emulator-database/src/utils.rs#L130-L141) (`db.collections.filter_values_cloned(|col| self.includes_collection(&col.name)).await`), linearly visiting **all `C` collections** in the database even when `selector.all_descendants == false` and the exact `collection_id` key can be constructed from `(self.parent, selector.collection_id)` and probed in `O(1)`. Because every fresh `RunQuery` starts with an empty [`Query.collection_cache`](../../crates/emulator-database/src/database/query.rs#L366), every single-collection query pays an `O(C)` scan across `639+` collections.
*   **Track 4b — Collection-Scoped Listener Dispatch:**
    *   [`FirestoreDatabase::send_event`](../../crates/emulator-database/src/database.rs#L836-L859) pushes every non-cleared [`DatabaseEvent`](../../crates/emulator-database/src/database/event.rs#L12-L16) onto a single database-wide [`broadcast::channel(MAX_EVENT_BACKLOG)`](../../crates/emulator-database/src/database.rs#L861-L875) (`MAX_EVENT_BACKLOG = 1024`, `#L76`). Each attached [`Listener::go`](../../crates/emulator-database/src/listener.rs#L242-L303) loop wakes up (`#L270`) and runs [`Listener::process_event`](../../crates/emulator-database/src/listener.rs#L382-L411) -> [`QueryTarget::process_standard_event`](../../crates/emulator-database/src/listener.rs#L958-L1001) on every commit anywhere in the database, discarding unrelated service updates when `msgs.is_empty()` (`#L405-L407`). With `36` independent service listeners, `35/36` (`~97%`) of listener wakeups perform wasted work and share one `1,024`-slot backlog buffer ([`BroadcastStreamRecvError::Lagged`](../../crates/emulator-database/src/listener.rs#L287-L298)). Scoping event delivery by collection (and/or document) key eliminates unrelated listener wakeups.

---

## New Additive Benchmark Scenarios (22–25)

To measure Tracks 1–4 cleanly without invalidating historical baselines, four additive scenarios (`22`–`25`) expand [`crates/emulator-bench`](../../crates/emulator-bench/README.md) from `21` to `25` canonical scenarios while leaving scenarios `1`–`21` and their `ScenarioParams` unchanged.

### Updated Suite Totals

| Suite | Prior Count | Added Scenario(s) | New Total |
| :--- | :---: | :--- | :---: |
| `mvcc` | `4` | `#22` (`partial_update_nested_maps`), `#23` (`batch_get_single`) | **`6`** |
| `vectors` | `6` | — | **`6`** |
| `queries` | `6` | `#24` (`high_collection_count`) | **`7`** |
| `listeners` | `3` | `#25` (`cross_service_fanout`) | **`4`** |
| `multi_service` | `2` | — | **`2`** |
| **Total** | **`21`** | **`+4`** | **`25`** |

### Canonical Scenario Contract (`22`–`25`)

| # | Canonical ID (`<suite>/<scenario>/<edition>`) | Balanced (`Quick` / `Smoke`) | DHAT Scope | Criterion Sampling | Optimization Track & Guards |
| :---: | :--- | :--- | :--- | :--- | :--- |
| **22** | `mvcc/partial_update_nested_maps/standard` | `250` docs × `16` updates, `32 B` short strings, `10` top-level fields / `5` nested maps (`50 × 8` / `2 × 2`) | `Retention` (`total`) | `iter_custom` Flat (`SamplingMode::Flat`, `1`/sample) | **Tracks 1 & 2:** Partial `Commit` (`update_mask: ["rev", "status"]`) on `col_mvcc_nested_maps`; asserts `update_time` advances (`fields_storage_eq` guard), `rev`/`status` update, & 8 untouched fields (including 5 nested maps) preserved |
| **23** | `mvcc/batch_get_single/standard` | `100` docs × `50` revisions; single-doc `BatchGetDocuments` (`20 × 10` / `2 × 2`) | `Peak` (`delta`) | `iter` | **Track 3:** Isolates `spawn_batch_get_worker` against #3 (`GetDocument`) on `col_mvcc_versions`; Smoke decodes 1 `BatchGetDocumentsResponse` (`Found`) & asserts `rev == revisions` |
| **24** | `queries/high_collection_count/standard` | `200` target docs + `640` extra `inboxes/{doc}/subscribers/{doc}/documents` 1-doc subcollections (`641` total collections), `limit 50` (`40 + 128` / `4 + 4`, `limit 50`) | `Peak` (`delta`) | `iter` | **Track 4a:** Fresh `RunQuery` (`all_descendants: false`) targeting `col_queries_high_target` amidst 640 unrelated 2-level nested subcollections; Smoke asserts `min(target_docs, limit)` docs, descending `score`, target path prefix, & persisted last extra inbox doc (Balanced matches `16` of `200` target docs via `bucket == 3 && score >= 200`) |
| **25** | `listeners/cross_service_fanout/standard` | `36` services × `10` docs × `5` rounds, `512 B` payload (`12 × 5 × 3` / `4 × 2 × 2`) | `Peak` (`delta`) | `iter_custom` Flat (`SamplingMode::Flat`, `1`/sample) | **Track 4b:** Opens `N` service-scoped `QueryTarget` `Listen` streams (`1` per `col_listen_svc_{s:02}`), commits `1` doc per service in each round (`rounds × services` single-service commits) awaiting paired per-handle `NoChange` (`read_time >= commit_time`), then issues `1` final atomic `services`-doc barrier commit (`epoch = rounds + 1`) awaited on every stream so the final round's cross-service tail is drained; asserts `post_init_reset_count == 0` (`0` `Lagged` resets) & `update_time` advancement with `epoch == rounds + 1` on every service's `doc_0000` |

### Per-Scenario Design Notes

1.  **Scenario 22 (`mvcc/partial_update_nested_maps/standard`):**
    *   Models `Primary DB`'s small, map-heavy document density (`~24.5` `Value` nodes and `~5.6` maps per version, `32 B` short strings) in `col_mvcc_nested_maps` rather than Scenario 1's `16 KiB` flat payloads (`~636 B` logical per document; `10` top-level fields containing `5` nested maps across `2` levels: `routing`, `trace`, `payload` at the top level plus `trace.baggage` and `payload.metadata` at the second level, alongside a 3-element `labels` array).
    *   Mutates `rev` and `status` via `update_mask: ["rev", "status"]` under `DhatScope::Retention` (`Scope: total`) in [`crates/emulator-bench/benches/memory.rs`](../../crates/emulator-bench/benches/memory.rs#L165-L187) and `iter_custom` Flat in [`crates/emulator-bench/benches/latency.rs`](../../crates/emulator-bench/benches/latency.rs#L165-L210), directly measuring both `size_of::<Value>()` compaction (PR 2) and non-`Bytes` structural sharing across 16 update rounds (PR 3).
2.  **Scenario 23 (`mvcc/batch_get_single/standard`):**
    *   Mirrors `mvcc/point_get_latest/standard` (#3) setup (`100` docs seeded to `50` MVCC revisions in `col_mvcc_versions`), replacing `GetDocument` with a single-document `BatchGetDocuments` RPC (`documents: [doc_0000]`).
    *   Because #3 and #23 share identical dataset scale and `DhatScope::Peak` / `iter` timing, `just bench-compare` directly quantifies the task-spawn + `mpsc::channel(16)` + `Arc<Mutex<...>>` cost of [`spawn_batch_get_worker`](../../crates/emulator-grpc/src/lib.rs#L146-L218) before and after Track 3.
3.  **Scenario 24 (`queries/high_collection_count/standard`):**
    *   Seeds `200` queryable documents (`512 B` `blob_text`) into `col_queries_high_target` plus `640` unrelated 1-document nested collections structured as `inboxes/doc_XXXX/subscribers/doc_0000/documents` (`641` total collections in `db.collections`), matching `Primary DB`'s `639` collection instances (`436` nested `inboxes/{doc}/subscribers/{doc}/documents` subcollections).
    *   Executes a fresh `RunQuery` (`all_descendants: false`, `where bucket == 3 && score >= 200`, `order_by score DESC`, `limit: 50`) so [`Query.collection_cache`](../../crates/emulator-database/src/database/query.rs#L366) is cold on every measured call, exposing [`Query::applicable_collections`](../../crates/emulator-database/src/database/query.rs#L1205-L1209)'s `O(C)` linear scan.
4.  **Scenario 25 (`listeners/cross_service_fanout/standard`):**
    *   Seeds `36` isolated service collections (`col_listen_svc_00`..`col_listen_svc_35`, `10` docs each, `512 B` payloads) and opens `36` concurrent `QueryTarget` `Listen` streams (matching `Primary DB`'s `36` active listeners across `35` `<service>` prefixes).
    *   Each of the `5` measured rounds issues `36` single-doc `Commit`s (one per service collection updating `epoch` via `update_mask: ["epoch"]`) and awaits paired per-handle `NoChange` (`read_time >= commit_time`), exercising the `35/36` (`~97%`) cross-service event fan-out overhead in [`FirestoreDatabase::send_event`](../../crates/emulator-database/src/database.rs#L836-L859) -> [`Listener::go`](../../crates/emulator-database/src/listener.rs#L242-L303) -> [`QueryTarget::process_standard_event`](../../crates/emulator-database/src/listener.rs#L958-L1001).
    *   Because `Listener::process_event` emits no `NoChange` for discarded unrelated events (`msgs.is_empty()`), a per-handle wait for service `k` can complete before that stream drains commits `k+1..services-1` of the same round. After the rounds, one final atomic `36`-doc barrier `Commit` (`epoch = rounds + 1` on every `col_listen_svc_{s:02}/doc_0000`) is awaited on all streams, so the measured window always drains the final round's `services × (services - 1) / 2` cross-service tail before timing stops, `post_init_reset_count` is checked, and streams are closed (`rounds × services + 1 = 181` commits per Balanced run).

---

## Follow-Up Measurement Protocol

Because the initial capture covered only seeding (`maxVersionsPerDocument = 16`, `deletedTombstones = 0`, `476 B` average `BytesValue`, zero Enterprise/vector traffic, and logical bytes without OS RSS), future validation against live multi-service runs should follow a **paired capture + RSS protocol**:

1.  **Capture 1 — Post-Seed (`usage-post-seed.json` + OS RSS):**
    *   Immediately after initial application seeding completes, fetch `GET /emulator/v1/usage-summary` and simultaneously record emulator physical RSS (`ps -o pid=,rss= -p <pid>` on macOS/Linux or container memory usage).
2.  **Capture 2 — Post-Full-Simulation (`usage-post-sim.json` + OS RSS):**
    *   After executing the full multi-service simulation / test workload (prior to clearing databases), capture a second `GET /emulator/v1/usage-summary` and physical OS RSS.
3.  **Required Checks Across Both Captures:**
    *   **Deep MVCC history & tombstones:** Inspect `versionDepthHistogram` buckets `"17-64"`, `"65-256"`, `"257-1024"`, and `"1025+"` alongside `deletedTombstones` and `deletedTombstoneDocuments`.
    *   **Blob & vector growth:** Compare `uniqueBytesBackingBytes`, `byValueType.bytes.logicalBytes`, `vectorDimensions`, and `uniqueVectors` (all nested under each database's `allVersionsPayload` / `livePayload` `PayloadBreakdown`) to check whether larger (~950 KiB) blobs or vector embeddings emerge during simulation.
    *   **Physical-to-Logical Ratio (`OS RSS / totalLogicalBytes`):** Track `RSS / allVersionsPayload.totalLogicalBytes` before and after Track 1 (`Value` / `MapValue` compaction) and Track 2 (MVCC structural sharing) to verify that logical AST reductions translate proportionally into OS physical RSS savings.

---

## Verification Plan

*   **Catalog & Smoke Gate (`just test` / `just clippy`):**
    *   `cargo run --quiet --no-default-features --package emulator-bench --bin bench-report -- list` prints all `25` canonical IDs (`mvcc: 6`, `vectors: 6`, `queries: 7`, `listeners: 4`, `multi_service: 2`).
    *   `just fmt-check`, `just clippy`, and `just test` pass with zero warnings, including `ScaleMode::Smoke` tests in [`crates/emulator-bench/tests/smoke.rs`](../../crates/emulator-bench/tests/smoke.rs) verifying all `25` scenarios.
*   **DHAT Isolated Worker & Latency Verification:**
    *   `cargo bench --package emulator-bench --no-run` compiles both `latency` and `memory` targets cleanly.
    *   Isolated DHAT `--quick` workers (`cargo bench --package emulator-bench --bench memory -- worker <id> --quick`) on scenarios `22`–`25` report non-zero heap metrics, non-zero `retained_bytes` on `mvcc/partial_update_nested_maps/standard`, zero errors/hangs, and `residual_bytes <= 4096`.

--------------------------------------------------------------------------------
