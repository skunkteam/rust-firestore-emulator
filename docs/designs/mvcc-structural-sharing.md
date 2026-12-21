# MVCC Structural Sharing via Copy-on-Write `FieldMap`

*   **Author:** Paco van der Linden (@pavadeli)
*   **Status:** Implemented
*   **Date:** 2026-12-16

--------------------------------------------------------------------------------

## Overview

`rust-firestore-emulator` retains every committed version of every document in memory to serve Multi-Version Concurrency Control (MVCC) snapshot reads (`read_time`), transactions, queries, and real-time `Listen` streams ([`DocumentContents`](../../crates/emulator-database/src/database/document.rs)). Across the workspace, top-level document fields are stored on [`StoredDocumentVersion.fields`](../../crates/emulator-database/src/database/document.rs#L417) and `google.firestore.v1.Document.fields`, while nested Firestore maps are stored inside `googleapis::google::firestore::v1::Value` (in [`crates/googleapis`](../../crates/googleapis)) via [`MapValue`](../../crates/googleapis/src/map_value.rs)—all backed before PR 3b by standard `std::collections::HashMap<String, Value>` maps.

Two earlier optimization PRs reduced per-value memory overhead: PR 1 ([`compact-vector-memory.md`](./compact-vector-memory.md)) compacted `VectorValue` into reference-counted `Arc<[f64]>` inside an encapsulated `MapValue`, and PR 2 (`#321`, Track 1a in [`empirical-workload-benchmarks.md`](./empirical-workload-benchmarks.md#prioritized-optimization-tracks)) boxed `ValueType::FunctionValue` to shrink 64-bit `size_of::<Value>()` from `96` bytes to `56` bytes. Neither change shares non-`Bytes`, non-vector document fields across MVCC revisions. Every partial update (`update_mask`) and document read still deep-clones untouched `StringValue`, `ArrayValue`, `ReferenceValue`, nested `MapValue`, and scalar entries, while full overwrites (`set()`) retain unshared request trees without sharing identical prior-version entries.

This design specifies **PR 3 (Issue `#324`, Track 1b + Track 2)**, split into two sequential pull requests:

1.  **PR 3a (Additive Benchmarks `#26`–`#28`):** Expands `crates/emulator-bench` from `25` to `28` scenarios by adding three `mvcc` `Retention` scenarios (`DhatScope::Retention`, profiling seeding + workload + `clear_database` delta; see [`emulator-benchmarking-suite.md`](./emulator-benchmarking-suite.md)) covering nested dotted partial updates, full-document `set()` overwrites with unchanged fields, and single-version nested-map insert footprint and latency. Existing scenarios `#1`–`#25` remain unchanged for baseline comparison.
2.  **PR 3b (Uniform Copy-on-Write `FieldMap`):** Introduces a zero-`unsafe`, two-tier copy-on-write map type (`googleapis::FieldMap`) inside [`crates/googleapis`](../../crates/googleapis) and adopts it across `StoredDocumentVersion`, `MapValue`, a hand-written four-field `.extern_path` `Document`, REST `DocumentWriteBody`, and `.fsemu` v1 snapshot `DocumentRecord` while keeping the 15-variant `Value` enum `prost`-generated (retaining existing `PartialEq` derive stripping in `build.rs`). Untouched entries are pointer-shared across MVCC versions and reads, full `set()` overwrites deduplicate unchanged subtrees against the prior version, `GET /emulator/v1/usage-summary` (`schemaVersion: 1`) accounts for arbitrary-depth sharing, and 64-bit `MapValue` / `Value` shrink from `48 B` / `56 B` to `16 B` / `40 B`.

## The Problem

Keeping every MVCC version and read response as independent `HashMap<String, Value>` trees causes four resource and allocation problems on real workloads:

1.  **MVCC Copy Amplification on Partial Updates (Top-Level and Nested):**
    *   In [`apply_updates`](../../crates/emulator-database/src/database/commit.rs#L662-L677) (pre-PR-3b), every masked `Commit` began with `existing_fields.cloned().unwrap_or_default()`, deep-cloning every untouched field name, string buffer, array, and nested `MapValue` before applying the masked edits.
    *   On baseline commit `b821663` (`rustc 1.100.1`), `mvcc/partial_update_untouched/standard` (`#1`, `100` docs × `100` single-field updates beside a `16 KiB` untouched string) retains `174.50 MiB` (`182,972,530 B`) and produces `493.46 MiB` (`517,428,633 B` across `966,379` blocks) of allocation churn. `mvcc/partial_update_nested_maps/standard` (`#22`, `250` docs × `16` updates on small nested-map documents) retains `19.82 MiB` (`20,787,548 B`, `~7.7×` logical bytes) with `149.93 MiB` (`621,451` blocks) of churn.
    *   Empirical telemetry from a multi-service application seeding run (`Primary DB` in [`empirical-workload-benchmarks.md`](./empirical-workload-benchmarks.md#L79-L112)) shows `85.7%` of top-level fields (`89.9%` in `<service>:tasks`) and `71.6%` of deep-cloned logical bytes (`3.63 MiB`) stay identical across adjacent MVCC versions. Separate downstream inspection of the application stack (outside the `Primary DB` seeding capture) identified two nested partial-update shapes not covered by `#1` or `#22`: dotted updates inside a `state` sub-map (`state.code`, `state.retry_count`, `state.payload`) sitting beside an untouched `state.log` string (up to `900 KiB`), and three-level dotted counter merges (`counters.<category>.<group>.<bucket>`).
2.  **Unshared Full-Document `set()` Overwrites:**
    *   Application code frequently executes read-modify-write overwrites (`{ ...existing, ...updatedFields }`) that arrive as `Commit` writes with `update_mask: None`. These writes bypass `apply_updates` entirely, so every version retains a fresh deep copy of all unchanged top-level and nested maps and strings—even when only one counter or nested status field changed.
3.  **Read-Path Allocation Amplification:**
    *   Reads account for the majority of live RPC traffic in `Primary DB`: `48.4%` `BatchGetDocuments` and `13.9%` `RunQuery`, plus real-time `Listen` deliveries and Enterprise (`Edition::Enterprise`, optimistic concurrency and pipeline execution) `ExecutePipeline` collection scans ([`pipeline/collection.rs`](../../crates/emulator-database/src/database/pipeline/collection.rs#L17-L45), which materialize all source documents upfront into `Vec<Document>`).
    *   [`StoredDocumentVersion::to_document`](../../crates/emulator-database/src/database/document.rs#L421-L428) previously called `self.fields.clone()` on a `HashMap`, allocating a fresh `HashMap` bucket table and deep-cloning every top-level key, string, array, and nested map on every document read.
4.  **Inline `HashMap` / `Value` Overhead on Single-Version Small Maps:**
    *   In `Primary DB`, `56.6%` of live documents hold only `1` MVCC version, `13,337` root maps average `~8.3` fields, and `74,375` nested `MapValue`s average `<= 2.9` entries (`87,712` total `HashMap` instances).
    *   Each `std::collections::HashMap<String, Value>` occupies `48` bytes inline (preventing `MapValue` from fitting in `16` bytes and keeping 64-bit `Value` at `56` bytes across `326,844` stored nodes) and allocates power-of-two hash tables with unused load-factor slack (`384 B` per 3-entry nested map and `1,536 B` per 8-entry root map under `jemalloc`). Any sharing structure that bloats single-version small maps would regress memory for more than half of all stored documents.

## Goals

*   **Deliver Double-Digit MVCC Memory and Churn Reductions on Partial Updates:** Share untouched top-level and nested fields across MVCC versions via copy-on-write `FieldMap` entries so that Balanced (full local PR benchmark scale) `just bench-compare` (via [`justfile`](../../justfile)) achieves `>= 70%` Retained RAM reductions on `#1` (`mvcc/partial_update_untouched/standard`), `#22` (`mvcc/partial_update_nested_maps/standard`), and `#26` (`mvcc/partial_update_nested_subfields/standard`), with `>= 10%` allocation-churn byte reductions and zero Criterion `slower` verdicts.
*   **Deduplicate Unchanged Subtrees on Full `set()` Overwrites:** Reconcile newly written documents against the prior live version in `stage_stored_version` using bit-exact equality (depth-bounded against stack overflow) so `#27` (`mvcc/set_overwrite_partial_change/standard`) reduces Retained RAM by `>= 50%` while preserving same-batch revert cancellation and `Integer(1)` vs. `Double(1.0)` / `-0.0` vs. `+0.0` storage fidelity.
*   **Avoid Regressing Single-Version Small-Map Memory and Latency:** Compact `FieldMap` to `8` bytes (`Option<Arc<FieldMapData>>`), `MapValue` to `16` bytes, and `Value` to `40` bytes on 64-bit targets so `#28` (`mvcc/single_version_nested_maps/standard`) achieves `<= 0%` Retained RAM change (targeting `>= 20%` reduction) without a Balanced Criterion `slower` verdict, and keeps `mvcc/mutated_bytes_950k/standard` (`#2`) within measurement noise.
*   **Make Document Reads `O(1)` at the Field-Map Boundary:** Adopt `FieldMap` uniformly on `Document.fields`, `StoredDocumentVersion.fields`, and `MapValue` so `StoredDocumentVersion::to_document()` clones the root map handle in `O(1)` and `project_fields()` shares projected leaf entries in `O(1)`, with zero `HashMap <-> FieldMap` boundary conversions across `FieldPath`, `validation`, `projection`, `pipeline`, and serialization.
*   **Isolate Core Map and Document Codecs Inside Two Zero-`unsafe` Modules:** Confine `FieldMap` storage, adaptive tiering, iterative `Drop`, `FieldMap::dedup_against`, and `.extern_path` `Document` codecs to `crates/googleapis/src/field_map.rs` and `crates/googleapis/src/document.rs` (with thin integration hooks in `map_value.rs`, `value_ext.rs`, `vector_ext.rs`, `macros.rs`, `ser/mod.rs`, and `snapshot/wire.rs`), respecting workspace `unsafe_code = "forbid"`, stack-safe iterative drop under `panic = "abort"`, and workspace-parity lint checks.
*   **Close Benchmark Gaps Additively Before Landing Storage Changes (PR 3a):** Add `#26` (`partial_update_nested_subfields`), `#27` (`set_overwrite_partial_change`), and `#28` (`single_version_nested_maps`) on `master` before PR 3b so `just bench-compare` measures all four empirical write shapes and single-version density against an unchanged baseline.
*   **Maintain Live Telemetry and Full Cloud Firestore Conformance:**
    *   Update `GET /emulator/v1/usage-summary` on `schemaVersion: 1` (zero JSON schema changes) to measure arbitrary-depth pointer sharing accurately in a single pass, enabling paired before/after multi-service seed validation alongside external OS RSS (`ps`) and seed duration.
    *   Preserve protobuf wire parity for valid Firestore `Value`s (`value_type: Some(_)`; empty `Value { value_type: None }` intentionally emits `0x12 0x00` per `protoc` message-presence semantics), REST ProtoJSON, and `.fsemu` v1 snapshot (`GOLDEN_V1_SNAPSHOT`) parity, and pass the full `just` CI gate (`fmt-check`, `lint`, `test`, `ui-test`, `sdk-test`), `NEXTEST_PROFILE=ci PROPTEST_CASES=128 just test`, per-file `just mutants <crate> <file>`, and `residual_bytes <= 4,096 B` across all 28 DHAT scenarios.
*   **Synchronize Live Blueprints and Historical Design Specs:** Keep benchmark documentation aligned in PR 3a and synchronize affected crate/subsystem `README.md` blueprints plus supersession notes on affected historical design docs in PR 3b.

## Non-Goals

*   **Replacing `prost`-Generated 15-Variant `Value` via `.extern_path`:** Shrinking `Value` further from `40` bytes to `24` bytes (boxing `PipelineValue`, replacing `String`/`Bytes`/`Vec<Value>` with custom refcounted wrappers, or detaching `bytes::Bytes` slices from pooled HTTP/2 decode buffers) is out of scope. Keeping `Value` `prost`-generated avoids maintaining a manual 15-variant codec and avoids silent drift when `document.proto` evolves.
*   **MVCC History Garbage Collection or Retention Caps:** Bounding version depth or pruning old MVCC timestamps is out of scope; operators who need to reclaim long-lived history can reset it via `.fsemu` export and import.
*   **Standalone `crates/*` Crate or Third-Party Persistent Map Crates:** Creating a separate `crates/field-map` crate or adding `im`, `imbl`, or `rpds` dependencies is out of scope.
*   **Three-Tier `Inline4` Map Storage or Hand-Rolled `.proto` Parsing in `build.rs`:** Adding a third inline-array tier to `FieldMapData` and writing a manual `.proto` text parser for `Document` fields in `crates/googleapis/build.rs` are out of scope.
*   **`usage-summary` `schemaVersion: 2` or Per-Write Trace Counters:** Adding new storage-coupled fields to `GET /emulator/v1/usage-summary` or emitting per-write `tracing::trace!` reuse counters in `stage_stored_version` is out of scope.
*   **Refactoring Cold Query/Aggregation `HashMap`s or `ArrayValue`:** `Function.options`, `pipeline::Stage.options`, `StructuredPipeline.options`, `AggregationResult.aggregate_fields`, and `ArrayValue.values` remain unchanged because they are not the dominant MVCC retention bottleneck.
*   **Unrelated Optimization Tracks:** Issues `#325` (`BatchGetDocuments` non-spawning fast path), `#327` (collection-scoped `Listen` dispatch), and `#328` (`ExecutePipeline` streaming collection scan) are out of scope, although PR 3b eliminates upfront per-document field deep-cloning inside `ExecutePipeline` collection scans.

## Open Questions

*   None. All architectural forks (uniform `FieldMap` adoption across `Document`, `MapValue`, and `StoredDocumentVersion`, 2-tier `Small + Large` single-version memory and macOS/Linux insert latency, and zero-`unsafe` `HashSet<KeyedEntry>` mutable descent) were validated via an isolated timeboxed proof-of-concept before drafting and verified by the landed PR 3b implementation in [`§7`](#7-pr-3a-additive-benchmark-scenarios-2628-and-verification-evidence) plus follow-up native `linux/aarch64` `jemalloc` Balanced confirmation (`18 faster / 10 ~noise / 0 slower`, `0` heap regressions; external multi-service application seeding telemetry remains an operational check).

## Critical User Journeys (CUJs)

### CUJ 1: High-Churn Partial Updates on Top-Level and Nested Document Fields

*   **Given:** A running emulator storing documents with large untouched top-level or nested strings, maps, and arrays (such as `<service>:tasks` documents holding a large `state.log`, three-level `counters.<category>.<group>.<bucket>` maps, or benchmark scenarios `#1`, `#22`, and `#26`).
*   **When:** Clients execute repeated `Commit` writes with top-level or dotted `update_mask` paths modifying a subset of fields (for example `state.code`, `state.retry_count`, or one nested counter leaf) or deleting missing/existing paths.
*   **Then:**
    *   Only the modified leaf entry and its direct ancestor map containers along the dotted path are allocated for the new MVCC version; untouched top-level entries, untouched sibling maps, and untouched sibling values inside mutated maps remain pointer-shared across all retained revisions.
    *   Retained heap meets the `>= 70%` NFR target (`87%`–`97%` Retained RAM and `14%`–`27%` commit latency reductions observed in macOS PoC Balanced runs across `#1`, `#22`, and `#26`), and deleting a non-existent path or writing a bit-identical value avoids mutating or detaching shared maps.

### CUJ 2: Read-Modify-Write Full Document Overwrites (`set()` with `update_mask: None`)

*   **Given:** A document with an existing live version containing large unchanged top-level or nested fields (such as `#27` `mvcc/set_overwrite_partial_change/standard` or application code writing `{ ...existing, ...updatedFields }`).
*   **When:** A client commits a full-document overwrite with `update_mask: None` where most fields match the previous version bit-for-bit, or performs a same-batch write that reverts a field back to its pre-batch value.
*   **Then:**
    *   `stage_stored_version` replaces every bit-exact matching entry and unchanged sub-map (up to depth `64`, with iterative bit-exact verification deeper) with shared handles from the previous version, meeting the `>= 50%` Retained RAM target on `#27` (`92.1%` reduction observed in macOS PoC Balanced runs).
    *   Bit-level distinctions (`Integer(1)` vs. `Double(1.0)`, `-0.0` vs. `+0.0`, distinct `NaN` payloads) are preserved without conflation, and same-batch reverts still cancel no-op updates without advancing `update_time`.

### CUJ 3: Single-Version Small-Map Workloads and Read-Heavy RPCs

*   **Given:** A database dominated by single-version nested-map documents (`56.6%` of `Primary DB`, modeled by `#28` `mvcc/single_version_nested_maps/standard`) serving high-volume `BatchGetDocuments`, `GetDocument`, `RunQuery`, `Listen`, and Enterprise `ExecutePipeline` reads (`#3`, `#4`, `#23`).
*   **When:** Clients insert thousands of small nested-map documents and issue point reads, `read_time` snapshot reads, projections, and collection scans.
*   **Then:**
    *   Single-version documents reduce retained memory without regressing insert latency (meeting the `<= 0%` Retained RAM and no-`slower` NFR target; `-22.4%` Retained RAM and `-11.4%` insert latency in macOS PoC, `-18.9%` in final macOS Balanced, and `-14.5%` in Linux `jemalloc` Balanced confirmation), with `size_of::<FieldMap>() == 8 B`, `size_of::<MapValue>() == 16 B`, and `size_of::<Value>() == 40 B`.
    *   `StoredDocumentVersion::to_document()` clones `fields` in `O(1)` without copying field strings or values, and `project_fields()` shares projected leaf entries without deep-cloning payloads.

### CUJ 4: Wire Conformance, `.fsemu` v1 Snapshots, Deep Nesting Safety, and Live Telemetry

*   **Given:** Clients interacting over gRPC protobuf, REST ProtoJSON, `.fsemu` v1 snapshot import/export, and `GET /emulator/v1/usage-summary`, including edge-case documents with empty maps, duplicate wire keys, wide maps (`> 32` keys), or deeply nested maps/arrays (`5,000` levels).
*   **When:** Clients write, query, export/import snapshots, drop deeply nested documents, and poll `GET /emulator/v1/usage-summary` before and after a multi-service seed run.
*   **Then:**
    *   Protobuf wire encoding/decoding, REST ProtoJSON serialization/deserialization (including `Document.name` emission, `Document.fields` empty omission, `MapValue` `{"fields":{}}`, and `DocumentWriteBody` unknown-field rejection), and `GOLDEN_V1_SNAPSHOT` binary framing match production Cloud Firestore and existing v1 snapshot bytes.
    *   Dropping deeply nested documents (`Map -> Map` or alternating `Map -> Array -> Map`) runs iteratively without overflowing the thread stack under `panic = "abort"`.
    *   `GET /emulator/v1/usage-summary` remains on `schemaVersion: 1`, keeps `livePayload` / `allVersionsPayload` / `unchangedFields` / `unchangedLogicalBytes` directly comparable with pre-PR-3 baselines, and reports near-zero `unchangedDeepClonedLogicalBytes` and reduced `comparedDeepClonedLogicalBytes` whenever top-level or nested fields are pointer-shared.

## Technical Plan (Architecture)

### 1. System Boundary, Crate Placement, and End-to-End Data Flow

`FieldMap` and `Value` are mutually recursive: `MapValue` in [`crates/googleapis`](../../crates/googleapis) embeds `FieldMap`, and `FieldMap` stores `Value` entries. Placing `FieldMap` inside `crates/emulator-database` or a crate depending on `googleapis` creates a Cargo cycle, while extracting a separate generic leaf crate adds workspace manifest, CI, coverage, and mutation-testing plumbing for a single `(String, Value)` instantiation and blocks direct crate-internal access to `MapValueInner` for `prost`, `serde`, `storage_eq`, `dedup_against`, and safe iterative `Drop`.

PR 3b therefore places two modules inside `crates/googleapis`, mirroring [`crates/googleapis/src/map_value.rs`](../../crates/googleapis/src/map_value.rs):

*   `crates/googleapis/src/field_map.rs` (re-exported as `googleapis::FieldMap`, `googleapis::FieldEntry`, and its iterator types).
*   `crates/googleapis/src/document.rs` (bound via `prost-build`'s `.extern_path` and re-exported as `googleapis::google::firestore::v1::Document`).

Because the workspace manifest sets `[workspace.package] publish = false` ([`Cargo.toml`](../../Cargo.toml#L30)), there are no external semver consumers of `googleapis`. Adopting `FieldMap` uniformly across `StoredDocumentVersion`, `MapValue`, `Document`, REST `DocumentWriteBody`, and `.fsemu` `DocumentRecord` eliminates mid-traversal map-type conversions across the entire write, storage, query, pipeline, and snapshot lifecycle:

```text
  gRPC Protobuf (tonic/prost)       REST ProtoJSON (axum/serde)      .fsemu v1 Snapshots
        |                ^               |                ^               |              ^
   proto_merge_entry  proto_encode  FieldMap De      FieldMap Ser    DocumentRecord   DocumentRecord
   (ProtoMapEntry)    (&FieldEntry) (last-wins)      (sorted keys)   (manual Message) (proto_encode)
        v                |               v                |               v              |
  +------------------------------------------------------------------------------------------+
  | googleapis::FieldMap  (8 B: Option<Arc<FieldMapData>>)                                   |
  |   Small(Vec<Arc<FieldEntry>>)          [1..=32 entries, sorted by key]                   |
  |   Large(Box<HashSet<KeyedEntry>>)      [> 32 entries, demotes <= 16, Borrow<str> key]    |
  |   FieldEntry { key: String, value: Value }  (64 B -> 80 B jemalloc bin)                  |
  +------------------------------------------------------------------------------------------+
        |                        |                           |                      |
        | MapValue (16 B)        | Document.fields           | StoredDocumentVersion| usage_summary
        | Fields(FieldMap)       | (.extern_path)            | .fields (FieldMap)   | (schema v1)
        | Vector(Arc<[f64]>)     |                           |                      |
        v                        v                           v                      v
  Value (40 B)           O(1) to_document()          apply_updates (O(1) leaf   Single-pass
  (15-variant prost)     project_fields()            Arc::clone) + set() dedup  PairState walk
                         (O(1) leaf share)
```

Four cold query/aggregation maps stay `prost`-generated `HashMap<String, Value>` because they are never stored in MVCC document history: `Function.options`, `pipeline::Stage.options`, `StructuredPipeline.options`, and `AggregationResult.aggregate_fields`. Test-scoped crate-internal (`#[cfg(test)] pub(crate) fn hash_map_storage_eq`) and private helpers inside [`crates/googleapis/src/value_ext.rs`](../../crates/googleapis/src/value_ext.rs) handle storage equality and ordering on `Function.options` / `Stage.options` and `AggregationResult.aggregate_fields` tests, while [`crates/googleapis/src/ser/mod.rs`](../../crates/googleapis/src/ser/mod.rs) retains a private `serialize_sorted_map` strictly for `AggregationResult.aggregate_fields` (both `FunctionValue` and `PipelineValue` reject ProtoJSON serialization).

### 2. `FieldMap` Representation, Two-Tier Layout, and Memory Budget

#### Internal Data Structures and 64-Bit Size Guarantees

```rust
pub struct FieldEntry {
    key: String,   // 24 B
    value: Value,  // 40 B (after MapValue shrinks to 16 B)
}                  // Total: 64 B -> exact 80 B Linux jemalloc Arc bin (16 B refcounts + 64 B)

struct KeyedEntry(Arc<FieldEntry>);
// Implements Borrow<str>, Hash, PartialEq, Eq strictly on `self.0.key`
// (FieldMap::eq and dedup_against must never delegate to HashSet::eq)

enum FieldMapData {
    Small(Vec<Arc<FieldEntry>>),          // 1..=32 entries, strictly sorted, unique keys
    Large(Box<HashSet<KeyedEntry>>),      // > 32 entries (demotes at <= 16), 8 B hash slot
}                                         // Total: 24 B (40 B ArcInner -> 48 B jemalloc bin)

pub struct FieldMap {
    inner: Option<Arc<FieldMapData>>,     // 8 B (None = canonical empty, 0 B heap)
}
```

Compile-time assertions (`#[cfg(target_pointer_width = "64")]`) enforce the exact 64-bit struct layout:

| Type | Baseline (`b821663`) | PR 3b | Delta | Backing Reason |
| :--- | :---: | :---: | :---: | :--- |
| `FieldMap` (vs. `HashMap`) | `48 B` | **`8 B`** | `-83.3%` | `Option<Arc<FieldMapData>>` niche-packed `NonNull` |
| `FieldEntry` | n/a | **`64 B`** | — | `24 B` `String` + `40 B` `Value` (`80 B` `jemalloc` `Arc` bin) |
| `FieldMapData` | n/a | **`24 B`** | — | `Vec` (`24 B`) vs. `Box<HashSet>` (`8 B`); `40 B` `ArcInner` -> `48 B` `jemalloc` bin |
| `MapValue` | `48 B` | **`16 B`** | `-66.7%` | `Fields(FieldMap)` (`8 B`) packs into `Vector(Arc<[f64]>)` (`16 B`) niche |
| `Value` | `56 B` | **`40 B`** | `-28.6%` | `32 B` `bytes::Bytes` payload + `8 B` aligned tag (`Option<ValueType>` niche) |

Boxing `HashSet<KeyedEntry>` inside `Large` keeps `size_of::<FieldMapData>() == 24 B` (`40 B` `ArcInner` -> `48 B` `Arc` bin) instead of inflating every `Small` map (estimated `> 99%` of maps in `Primary DB` based on the `~8.3`-field root and `<= 2.9`-entry nested averages) by `+16 B` for an inline `HashSet`. Using `HashSet<KeyedEntry>` keyed via `Borrow<str>` stores only an `8 B` pointer in each hash slot—eliminating duplicate key `String` allocations and eliminating `N` key-string clones on every `Arc::make_mut` copy-on-write detach.

#### Structural Invariants and Lint Parity

1.  **Canonical empty state:** `is_empty() <=> inner.is_none()`. Every mutating operation that reaches `len == 0` collapses `inner` to `None`.
2.  **Tier promotion and demotion hysteresis:** `SMALL_LIMIT = 32`; inserting a 33rd unique key promotes `Small -> Large`. `LARGE_DEMOTE_THRESHOLD = 16`; removing entries from `Large` demotes back to sorted `Small` only when `len <= 16`, preventing `32 <-> 33` boundary thrashing. Because `17..=32`-entry maps can reside in either tier, `PartialEq`, `cmp_semantic`, and `dedup_against` handle all four `(Small, Large)` combinations and never delegate to `HashSet::eq` (since `KeyedEntry::eq` ignores values).
3.  **Strict sorted uniqueness in `Small`:** `Small(Vec<Arc<FieldEntry>>)` stays strictly sorted by `entry.key` (`O(log N)` lookup with `<= 6` comparisons, zero-sort ProtoJSON serialization, lockstep `PartialEq`, `cmp_semantic`, and `dedup_against`).
4.  **Last-wins duplicate semantics everywhere:** All constructors, extenders, and protobuf/ProtoJSON decoders overwrite earlier entries on duplicate keys (`HashSet::replace` on `Large`).
5.  **Zero `unsafe` and workspace-parity lints:** Because [`crates/googleapis/Cargo.toml`](../../crates/googleapis/Cargo.toml#L40-L58) opts out of `[lints] workspace = true` (setting `unsafe_code = "forbid"`, `explicit_outlives_requirements = "forbid"`, and `non_ascii_idents = "warn"`, while omitting `missing_copy_implementations`, `unreachable_pub`, and `unused_qualifications`), and `rustc 1.100.1` rejects `#![forbid(non_ascii_idents)]` on submodules, `#![forbid(non_ascii_idents)]` is enforced at [`crates/googleapis/src/lib.rs`](../../crates/googleapis/src/lib.rs#L1) (with generated-proto rustdoc allows scoped inside private `mod generated`), while [`field_map.rs`](../../crates/googleapis/src/field_map.rs#L1-L12) and [`document.rs`](../../crates/googleapis/src/document.rs#L1-L12) carry `#![forbid(unsafe_code, explicit_outlives_requirements)]` plus all nine `#![warn(...)]` workspace-parity lints (`let_underscore_drop`, `missing_copy_implementations`, `missing_debug_implementations`, `single_use_lifetimes`, `unit_bindings`, `unreachable_pub`, `unused_lifetimes`, `unused_macro_rules`, `unused_qualifications`) with zero `unsafe`.

#### Public API Surface and Safe `Large` Mutable Descent

`FieldMap` exposes an entry- and value-oriented API with opaque public iterator types so private `KeyedEntry` never leaks into public signatures:

*   **Accessors & iteration:** Constant empty construction, `len`, `is_empty`, `ptr_eq`, key-borrowed `get`, `get_entry`, `contains_key`, `Index`, manual `fmt::Debug` (`debug_map`), borrowed and owned `IntoIterator`, `iter`, `keys`, `values`, and `iter_entries` (sorted in `Small`, unspecified hash order in `Large`; `Serialize` always sorts, `proto_encode` follows iteration order).
*   **Copy-on-write mutations:**
    *   `insert` inserts a new key/value entry, while `insert_entry` inserts an `Arc<FieldEntry>` (acting as a no-op without detaching if that exact `FieldEntry` `Arc` pointer is already stored under the same key).
    *   `remove_entry` and `remove_value` (read-only existence guard avoids detaching absent keys; `remove_value` unwraps or clones `entry.value` without cloning `entry.key`, used by `FieldPath::try_transform_value`).
    *   `with_value_mut` performs a read-only lookup *before* copy-on-write detachment so absent keys never detach. On `Small`, it detaches the entry `Arc` and mutates `entry.value`; on `Large`, it extracts `KeyedEntry` into a local RAII `ReinsertOnDrop` guard (mirroring `MapValue::CompactOnDrop`, an RAII guard that re-compacts valid vector maps on scope exit or unwind) so `entry.key` remains immutable while mutating `entry.value` and restoring the entry via `HashSet::replace` even on panic unwind.
    *   `clear` delegates to iterative `Drop`.
*   **Conversions & ergonomics:** `From<HashMap<String, Value>>`, `From<[(String, Value); N]>`, `FromIterator<(String, Value)>`, and `Extend<(String, Value)>`. Making `Value::map(impl Into<FieldMap>)`, `impl From<FieldMap> for Value`, `MapValue: From<FieldMap> + From<HashMap<String, Value>>`, `vector_ext.rs` (`VectorClassification::NotVectorMap(&'a FieldMap)` / `classify_vector_map(&FieldMap)`), `macros.rs` (`fields!` / `doc!` / `val!` building `FieldMap` directly), `FirestoreDatabase::{create_doc, update_doc}` accept `impl Into<FieldMap>`, and `FieldMap::iter()` / `&FieldMap` iteration yield `(&String, &Value)` keeps callers ergonomic without `FieldMap -> HashMap` round-trips.

### 3. Stack-Safe Iterative `Drop`, Equality Semantics, and Depth-Bounded `set()` Deduplication

#### Safe Iterative `Drop` Under `panic = "abort"`

Write validation does not enforce Firestore's 20-level map depth limit (existing unit tests exercise `550`–`600` levels in [`usage_summary.rs`](../../crates/emulator-database/src/usage_summary.rs#L1462-L1590) and [`value_ext.rs`](../../crates/googleapis/src/value_ext.rs#L1234-L1319)), and release builds compile with `panic = "abort"` ([`Cargo.toml`](../../Cargo.toml#L115-L119)). Dropping a deeply nested `FieldMap` recursively would abort the process via stack overflow.

`impl Drop for FieldMap` runs iteratively with zero `unsafe`:

1.  **`O(1)` shared/empty fast exit:** Takes ownership of the inner map allocation; if empty or if another MVCC version or read still shares the outer reference count, it returns immediately in `O(1)` without descending.
2.  **Heap-worklist draining:** For uniquely owned maps, scalar leaf entries drop inline while non-empty container values (`MapValue::Fields`, `ArrayValue`, `FunctionValue`, and `PipelineValue`) move onto an explicit heap worklist. The loop pops each container and drains uniquely owned children—detaching nested `FieldMap` storage, array elements, and function/pipeline arguments and options—so arbitrarily deep `Map -> Map` and alternating `Map -> Array -> Map` trees drop without call-stack recursion.

`FieldMap::clear()` delegates directly to iterative `Drop`. Pure `Array -> Array` or `FunctionValue -> FunctionValue` chains without an enclosing `FieldMap` still drop recursively (acceptable because write validation rejects nested arrays and function expressions, and wire decoders cap nesting depth at `100` / `128`). Operations that remain recursive today (`PartialEq`, `cmp_semantic`/`Ord`, `Debug`, incoming `ValidatedWrite::parse` and debug-only `validate_writable_fields`, `proto_encode`, `proto_encoded_len`, and `Serialize`) preserve their existing semantics without running on the release `stage_write` merge/transform hot path (see [Risks & Limits](#risks--limits)). `storage_eq_with_stack`, `Drop`, and `usage_summary` are strictly iterative.

#### Dual-Equality Contract

*   **Firestore semantic equality and ordering (`PartialEq`, `Eq`, `cmp_semantic`):** `FieldMap::eq` and `FieldMap::cmp_semantic` (delegated to by `MapValue`'s `Ord` implementation) preserve Cloud Firestore semantic equality (`Integer(1) == Double(1.0)`, `-0.0 == +0.0`, `NaN == NaN`; see [`value-partial-eq.md`](./value-partial-eq.md)). Because `Value: Eq` is strictly reflexive even on `NaN` ([`value_ext.rs`](../../crates/googleapis/src/value_ext.rs#L577-L601)), `FieldMap::ptr_eq` and `Arc::ptr_eq` short-circuits are sound in `PartialEq`, `cmp_semantic`, and `storage_eq`. All three operations handle every `(Small, Large)` tier combination for `17..=32`-entry maps and never delegate to `HashSet::eq`; `Small`/`Small` comparisons scan lockstep without allocating, while `Large` `cmp_semantic` sorts temporary entry references by key.
*   **Bit-exact storage equality (`storage_eq` / `fields_storage_eq`):** Preserves `Integer(1) != Double(1.0)`, `-0.0 != +0.0`, and distinct `NaN` bit patterns using `f64::to_bits()`. `storage_eq_with_stack` short-circuits `FieldMap::ptr_eq` and `Arc::ptr_eq` in `O(1)` before pushing mismatched child pairs onto the iterative stack.

#### Bounded-Recursive `FieldMap::dedup_against` for `set()` Overwrites

[`stage_stored_version`](../../crates/emulator-database/src/database/document.rs#L291-L312) replaces its read-only `Value::fields_storage_eq(&last.fields, &fields)` check with `fields.dedup_against(&last.fields)`:

*   **Fast paths and depth safety:** Empty/empty, empty/non-empty, and pointer-equal maps return in `O(1)`. At `depth >= 64` (above Firestore's 20-level map depth limit) or when the inner map handle is externally shared (such as an auto-ID write retry in [`database.rs`](../../crates/emulator-database/src/database.rs#L472-L476)), `dedup_against` falls back to iterative bit-exact equality and swaps the map handle to the prior handle when equal without cloning shared subtrees.
*   **Post-order subtree reconciliation:** Within `depth < 64`, all `(Small, Large)` tier combinations compare entries by key, short-circuit matching entry pointers in `O(1)`, recursively reconcile uniquely owned nested `MapValue::Fields` pairs, and check bit-exact `Value::storage_eq` on all other values (scalars, `String`s, `Bytes`, `ArrayValue`, and `MapValue::Vector`), replacing each equal entry with a shared handle from `prev`. On `Large` maps, `dedup_against_depth` uses a two-phase scan (avoiding full-set drain/clone, borrowing candidate refs from `prev_data`, deduplicating uniquely owned nested maps via `ReinsertOnDrop`, and skipping `HashSet::replace` re-hashes altogether when the full map matches `prev`). Unmatched keys or unequal values mark the subtree distinct (ensuring same-length maps with differing keys never collapse as equal); when every entry matches and map lengths match, the parent replaces its entire `FieldMap` handle with the prior version's handle.
*   **`MapValue` vector invariant preserved cheaply:** Nested `MapValue` deduplication operates directly on the map storage variant inside `crates/googleapis` without running vector re-compaction, because replacing a valid non-vector entry map with a bit-exact equal entry map from `prev` (which already obeys `!ValidVector`) can never manufacture a valid vector sentinel.
*   **Same-batch revert cancellation preserved:** When `dedup_against` returns `true` for a no-op update, `stage_stored_version` returns `(last.update_time, None)` identically to today. When a second write in the same batch reverts a field back to the pre-batch persisted version, [`StagedDocument::stage_update`](../../crates/emulator-database/src/database/commit.rs#L633-L648) compares `staged.fields` against `orig.fields` via `Value::fields_storage_eq` and cancels `self.pending = None`.
*   **Known CPU trade-off:** Unlike short-circuiting `fields_storage_eq`, `dedup_against` continues scanning sibling keys after an early key differs so that remaining unchanged entries (for example an untouched `16 KiB` `state.log` following a modified `rev` key) still deduplicate. Consequently, on a genuine tail-mutated large non-matching payload paired with an earlier changed field, `dedup_against` executes a full `O(payload_bytes)` comparison on every `set()` overwrite. In macOS PoC Balanced runs, `#2` (head-mutated bytes `1..=10`) measured `+0.2%` (`~noise`) and `#27` (scanning identical `16 KiB` `state.log`) measured `+4.0%` (`~noise`) while reducing `#27` Retained RAM by `92.1%` (in final `pr3a_base` vs. `pr3b_head` Balanced results, `#2` measured `-7.5%` `faster` and `#27` measured `+4.3%` `~noise` with `-92.6%` Retained RAM; see [Final Verified 28-Scenario Balanced Results](#final-verified-28-scenario-balanced-results-pr3a_base-f4cec89-vs-pr3b_head-2cf9f6b)).

### 4. Zero-Clone Copy-on-Write Discipline Across `FieldPath`, `commit.rs`, `projection.rs`, and `pipeline/`

Under refcounted `FieldMap` entries, naively translating `HashMap` idioms introduces subtle copy-on-write regressions (cloning values only to discard them, or detaching shared maps on missing paths). PR 3b enforces six explicit CoW rules:

1.  **Direct overwrite and shared descent in `FieldPath`:** Previously `set_value` delegated to `transform_value`, which removed the old value before inserting. Under `FieldMap`, `set_value`, `set_entry` (used by `projection.rs`), single-pass `set_entry_if_changed` (used by `commit.rs::apply_updates` to avoid a redundant lookup pass), and segment transforms share one mutable intermediate-descent path (`descend_map_mut`) that inserts directly at the leaf without reading or cloning displaced values on overwrites.
2.  **Read-only non-map guard before intermediate detachment:** Before detaching an intermediate child map along a dotted path, `FieldPath` checks read-only whether the child is already a map. If absent or non-map (for example overwriting a shared `16 KiB` string or `VectorValue` with a nested map), it inserts a fresh empty map directly instead of detaching and cloning the overwritten value just to drop it.
3.  **Read-only existence guard + discard-safe deletion:** Deleting a field path checks read-only existence first so missing paths or non-map intermediates never detach any ancestor `FieldMap`, removing only the matched entry handle without cloning the removed key or value. Both partial-update deletes in `commit.rs` and [`pipeline/remove_fields.rs`](../../crates/emulator-database/src/database/pipeline/remove_fields.rs#L45) use this discard-safe delete path.
4.  **By-value drop scoping and `O(1)` leaf sharing in `apply_updates`:**
    *   `apply_updates` takes masked update fields **by value** (moving `doc.fields` from the validated commit request).
    *   For each path in `update_mask`, it fetches the incoming entry handle, skips writes whose existing target value is already bit-exact equal (avoiding ancestor detach on no-op masked paths), and otherwise inserts a shared entry handle. Because request fields already carry refcounted entry handles, overlapping mask prefixes work without destructive move-out or prefix-overlap tracking.
    *   Dropping the owned request map when `apply_updates` returns brings every newly inserted entry back to unique ownership (`strong_count == 1`) before `apply_transform` and `stage_stored_version` execute, allowing subsequent transforms and `dedup_against` to mutate in place without cloning.
5.  **`O(1)` commit-timestamp validation on transformed writes:** [`stage_write`](../../crates/emulator-database/src/database/commit.rs#L547-L588) avoids re-scanning the entire merged document via `validate_writable_fields` in release builds even when `update_transforms` is non-empty. Because [`parse_field_transforms`](../../crates/emulator-database/src/database/validation.rs#L242-L300) pre-validates all transform paths (blocking `__.*__` reserved names) and operands during `ValidatedWrite::parse`, validating `commit_time` once in `O(1)` inside `SetToRequestTime` preserves `O(depth)` CoW scaling and prevents deep-tree stack overflow while retaining full-tree validation under debug builds (`debug_assert!`).
6.  **`O(1)` reads and projected leaf sharing:** `StoredDocumentVersion::to_document()` clones the root `FieldMap` handle in `O(1)`. `project_fields()` ([`projection.rs`](../../crates/emulator-database/src/database/projection.rs#L21-L51)) transfers shared leaf entry handles along each projection path without cloning field payloads.

### 5. Wire Codecs, `.extern_path` `Document`, ProtoJSON, and `.fsemu` v1 Snapshots

#### `.extern_path` `Document` and `build.rs` Integration

[`crates/googleapis/build.rs`](../../crates/googleapis/build.rs) adds `.extern_path(".google.firestore.v1.Document", "crate::document::Document")` and moves `google.firestore.v1.Document`'s `.type_attribute` / `.field_attribute` serde annotations onto `crate::document::Document` as normal Rust attributes. Rather than duplicating `reexport_extern_map_value`, a single parameterized re-export helper checks exact declaration boundaries (`"pub struct MapValue {"` / `";"` and `"pub struct Document {"` / `";"`, preventing false matches on prefix-sharing types such as `DocumentMask` or `DocumentTransform`) and appends `pub use crate::document::Document;` alongside `MapValue` in generated `google.firestore.v1.rs`. To catch upstream schema drift without brittle `.proto` text parsing, `build.rs` emits `$OUT_DIR/firestore_descriptor.bin` via `.file_descriptor_set_path(...)` and `assert_extern_message_descriptors` decodes it via `prost`/`prost-types` (`[build-dependencies]`) to assert proto3 syntax, exact top-level field tuples (including `json_name`), nested-message counts, empty `enum_type`/`oneof_decl`/`extension`/`extension_range`, and nested `FieldsEntry` (`map_entry = true`, empty `nested_type`) schemas for `.google.firestore.v1.Document` and `.google.firestore.v1.MapValue`.

#### Shared Protobuf Map Codec Helpers

`FieldMap` exposes cross-crate `#[doc(hidden)] pub` associated protobuf encode, encoded-length, and entry-merge methods reused by `Document` (`tag = 2`), `MapValue::Fields` (`tag = 1`), and `.fsemu` `DocumentRecord` (`tag = 2`). Merging decodes each entry through a stack-allocated `(key: String, value: Value)` `prost::Message`, matching `prost::encoding::hash_map::merge` and `MapValue`'s streaming vector decoder:

*   Empty keys omit tag `1` inside the map-entry submessage; empty `Value` emits tag `2` with length `0` (`message::encode` semantics).
*   Duplicate map keys follow last-wins semantics; repeated `create_time` / `update_time` tags merge incrementally via `get_or_insert_with(Timestamp::default)` (matching `prost`-derived optional messages).
*   Unknown field tags skip via `skip_field`; errors carry `"Document"` / `"DocumentRecord"` field attribution; each nested map consumes `4` levels of `prost`'s default `100`-level recursion budget, matching baseline `prost`.
*   `MapValue::merge_field` retains its streaming Order-1 (`__type__` before `value` map-entry wire ordering) `VectorValue` decoder, Order-2 (reversed entry order) fallback, and `CompactOnDrop` unwind safety.

#### ProtoJSON Serialization and Deserialization Contracts

| Type / Field | Serialize Contract | Deserialize Contract |
| :--- | :--- | :--- |
| `Document.name` | Always emitted (no `skip_serializing_if`) | `deserialize_null_default` (`null` or missing -> `""`) |
| `Document.fields` | `skip_serializing_if = "FieldMap::is_empty"` | `deserialize_null_default` (`null` or missing -> empty `FieldMap`); rejects `{"k": null}`; outer `Document` stays lenient on unknown fields |
| `Document.create_time` / `update_time` | `skip_serializing_if = "Option::is_none"` | Optional RFC 3339 `Timestamp` |
| REST `DocumentWriteBody` ([`documents.rs`](../../crates/emulator-http/src/routes/projects/documents.rs#L149-L156)) | n/a (request body) | Retains `#[serde(deny_unknown_fields)]` with `fields: Option<FieldMap>` |
| `MapValue::Fields` | Always emits `{"fields":{}}` even when empty | Compacts valid `__vector__` maps into `MapValue::Vector` via `MapValue::from` |
| `FieldMap` | Deterministic key-sorted JSON: streams `Small` directly; sorts `&Arc<FieldEntry>` refs for `Large` | Last-wins duplicate keys via `FieldMap::insert` |

#### `.fsemu` v1 Snapshot `DocumentRecord`

In [`crates/emulator-database/src/snapshot/wire.rs`](../../crates/emulator-database/src/snapshot/wire.rs#L119-L170), `#[prost(map = "string, message", tag = "2")]` cannot derive on `FieldMap`. `DocumentRecord` replaces `#[derive(prost::Message)]` with a manual `impl prost::Message` delegating tag `2` to `FieldMap`'s protobuf helpers, and updates `document_record_encoded_len_parts` / `encode_document_record_parts` to take `&FieldMap`. Wire bytes remain identical to `GOLDEN_V1_SNAPSHOT` ([`snapshot/codec/tests.rs`](../../crates/emulator-database/src/snapshot/codec/tests.rs#L1045-L1130)).

### 6. Single-Pass Live Telemetry (`GET /emulator/v1/usage-summary`, `schemaVersion: 1`)

[`crates/emulator-database/src/usage_summary.rs`](../../crates/emulator-database/src/usage_summary.rs) remains strictly on `schemaVersion: 1` with zero JSON key additions or removals so paired before/after multi-service seed captures remain comparable.

Pre-PR-3b [`usage_summary.rs`](../../crates/emulator-database/src/usage_summary.rs) computed `deep_cloned_bytes = entry_bytes.saturating_sub(val_refcounted_bytes)` per top-level field, excluding refcounted `BytesValue` and `MapValue::Vector` payloads across the subtree. Under pointer-shared `FieldMap`s, subtracting refcounted bytes from an already-zeroed shared entry would double-subtract nested blobs or vectors inside shared subtrees. Instead, [`walk_value_iterative`](../../crates/emulator-database/src/usage_summary.rs#L513-L665) tracks a three-state [`PairState`](../../crates/emulator-database/src/usage_summary.rs#L484-L498) (`SharedAncestor`, `Paired`, `Unshared`) alongside every node on its existing traversal stack and accumulates deep-cloned logical bytes **positively** across non-refcounted nodes in one pass ([`usage_summary.rs#L844-L898`](../../crates/emulator-database/src/usage_summary.rs#L844-L898)):

1.  **Top-level version comparison (`prev_stored` -> `curr`):**
    *   If the root map or entry pointer matches the prior version, the subtree enters `SharedAncestor` with `0` deep-cloned key bytes and marks the field unchanged in `O(1)` without storage-equality traversal.
    *   If the field key exists in the prior version with a distinct entry pointer, it enters `Paired`, counts its top-level key byte length, and determines unchanged status via iterative storage equality.
    *   If the field key is absent in the prior version, it enters `Unshared`, counts its top-level key byte length, and marks the field changed.
2.  **Nested-value and leaf accounting rules:**
    *   Payload totals (`allVersionsPayload`, `livePayload`, total logical bytes, and unique `Bytes`/`Vector` pointer spans) are recorded on every node regardless of `PairState`.
    *   `BytesValue` and `MapValue::Vector` payloads always add `0` deep-cloned bytes across **all three** `PairState` states, preserving `schemaVersion: 1` baseline parity (`uniqueBytesBackingBytes` / `uniqueVectorBackingBytes` continue surfacing blob/vector duplication).
    *   `SharedAncestor` propagates to all descendants and adds `0` deep-cloned bytes.
    *   `Paired` matches nested map children by key (`SharedAncestor` with `0` child-key bytes on pointer equality; `Paired` plus child key length on matching key with distinct pointers; `Unshared` plus child key length for new keys), pairs equal-length arrays element-by-element, and falls back to `Unshared` on mismatched container types or unequal-length arrays.
    *   `Unshared` propagates `Unshared` to all nested map and array children and adds every nested map child's key byte length.
    *   Non-refcounted leaf payloads (scalars, strings, and references) add their logical byte size to deep-cloned bytes under **both** `Unshared` and `Paired` (every state other than `SharedAncestor`).
3.  **Top-level rollup per entry:** When a prior version exists, `comparedLogicalBytes` sums every field's full logical size (and `unchangedLogicalBytes` sums the subset with unchanged values), while `comparedDeepClonedLogicalBytes` sums the positive `PairState` deep-cloned key + value totals (and `unchangedDeepClonedLogicalBytes` sums the subset with unchanged values).

This establishes four exact mathematical invariants at arbitrary nesting depth (documented in [`emulator-live-usage-summary.md`](./emulator-live-usage-summary.md)):

*   `0 <= unchangedDeepClonedLogicalBytes <= comparedDeepClonedLogicalBytes <= comparedLogicalBytes`
*   `unchangedDeepClonedLogicalBytes <= unchangedLogicalBytes`
*   `comparedLogicalBytes - unchangedLogicalBytes == changed_top_level_logical_bytes`
*   `comparedDeepClonedLogicalBytes - unchangedDeepClonedLogicalBytes == unshared_bytes_in_changed_top_level_fields`

Top-level sharing regressions surface in `unchangedDeepClonedLogicalBytes`, while nested sharing regressions inside mutated top-level maps surface in `comparedDeepClonedLogicalBytes`. Because `set()` deduplication now shares identical-content fields across versions at commit time, existing unit and end-to-end telemetry tests asserting pre-PR-3b unshared deep-cloned bytes or unshared pointer spans on identical writes are updated in [`Detailed Implementation Plan`](#detailed-implementation-plan) (`Items 25` and `53`).

### 7. PR 3a Additive Benchmark Scenarios (`#26`–`#28`) and Verification Evidence

PR 3a adds three `mvcc` `Retention` scenarios (`IterCustomFlat`, custom `b.iter_custom` sampling isolating mutating runs) ahead of PR 3b without modifying `#1`–`#25` (sharing `#22`'s nested-map seed generator for `#28` while introducing the `state.*`/`counters.*` schema for `#26`–`#27`, pre-interning paths so steady-state allocations exclude path interning, preserving `--no-default-features` on `bench-report`, and updating scenario totals `25 -> 28`):

| # | Canonical ID | Balanced / Quick / Smoke Scale | Document Shape & Measured Workload |
| :---: | :--- | :--- | :--- |
| `#26` | `mvcc/partial_update_nested_subfields/standard` | `(100×50, 16 KiB)` / `(20×10, 16 KiB)` / `(2×2, 16 KiB)` | Task doc with `state.{code, retry_count, log (16 KiB), meta}` + 3-level `counters.jobs.{default, other}`. Dotted `update_mask`: `["state.code", "state.retry_count", "counters.jobs.default.runs"]`. |
| `#27` | `mvcc/set_overwrite_partial_change/standard` | `(50×20, 16 KiB)` / `(10×10, 16 KiB)` / `(2×2, 16 KiB)` | Nested-map doc with `16 KiB` untouched `state.log`. Full `set()` overwrites (`update_mask: None`) mutating top-level `rev` and `state.code` (`~16 MiB` / `~16.7 MB` pre-encoded requests). |
| `#28` | `mvcc/single_version_nested_maps/standard` | `(1,000, 32 B)` / `(250, 32 B)` / `(4, 32 B)` | Uses `"per {docs}-doc insert"` scale denominator. Setup pre-encodes batched insert requests (0 RPCs); the measured window executes those insert RPCs so Criterion times 1-version insert latency while DHAT `Retention` drops request buffers before sampling `retained_bytes`. |

#### Verified PoC Balanced Benchmark Evidence (`b821663`, `rustc 1.100.1`, macOS `aarch64`)

Before PR 3a/3b landed, an isolated timeboxed PoC implementing PR 3a + PR 3b verified call-site scope, single-version footprint/latency, and zero-`unsafe` `Large` descent with zero Clippy warnings and passing `googleapis`, `emulator-database`, benchmark smoke, and `usage_summary` end-to-end tests, measuring the following PoC baseline Balanced `mvcc` deltas (`poc_before_bal` vs. `poc_after_bal`):

| # | Scenario | Retained RAM | Peak RAM | Alloc Churn | Median Latency | Verdict |
| :---: | :--- | :---: | :---: | :---: | :---: | :---: |
| `#1` | `mvcc/partial_update_untouched/standard` | `174.50 -> 4.28 MiB` (**`-97.5%`**) | `-96.3%` | `-36.1%` | `47.96 -> 35.09 ms` (**`-26.8%`**) | `faster` |
| `#2` | `mvcc/mutated_bytes_950k/standard` | `204.19 -> 204.18 MiB` (`0.0%`) | `0.0%` | `0.0%` | `5.27 -> 5.28 ms` (`+0.2%`) | `~noise` |
| `#3` | `mvcc/point_get_latest/standard` | n/a (`Peak`) | `-5.6%` | `-2.5%` | `2.10 -> 2.00 us` (`-4.7%`) | `~noise` |
| `#4` | `mvcc/point_get_read_time/standard` | n/a (`Peak`) | `-5.6%` | `-2.7%` | `1.79 -> 1.72 us` (`-4.1%`) | `~noise` |
| `#22` | `mvcc/partial_update_nested_maps/standard` | `19.82 -> 2.58 MiB` (**`-87.0%`**) | `-83.1%` | `-14.1%` | `19.93 -> 15.58 ms` (**`-21.8%`**) | `faster` |
| `#23` | `mvcc/batch_get_single/standard` | n/a (`Peak`) | `-6.7%` | `-5.6%` | `15.00 -> 15.03 us` (`+0.2%`) | `~noise` |
| `#26` | `mvcc/partial_update_nested_subfields/standard` | `99.06 -> 6.74 MiB` (**`-93.2%`**) | `-91.6%` | `-36.6%` | `32.35 -> 27.79 ms` (**`-14.1%`**) | `faster` |
| `#27` | `mvcc/set_overwrite_partial_change/standard` | `19.47 -> 1.54 MiB` (**`-92.1%`**) | `-45.2%` | `-1.3%` | `7.75 -> 8.06 ms` (`+4.0%`) | `~noise` |
| `#28` | `mvcc/single_version_nested_maps/standard` | `4.94 -> 3.83 MiB` (**`-22.4%`**) | `-18.3%` | `-20.8%` | `5.39 -> 4.78 ms` (**`-11.4%`**) | `faster` |

All 9 PoC `mvcc` scenarios recorded `0` `slower` verdicts and `residual_bytes <= 300 B` (under the `4,096 B` cap). On macOS `aarch64` (`system` allocator), the PoC `#28` run improved both Retained RAM (`-22.4%`) and insert latency (`-11.4%`) despite higher allocation block count (`137,471 -> 221,471` blocks).

#### Final Verified 28-Scenario Balanced Results (`pr3a_base` `f4cec89` vs `pr3b_head` `2cf9f6b`)

Running `just bench-compare pr3a_base pr3b_head` across all 28 Balanced scenarios on host `macos/aarch64` (Criterion allocator `system`, `rustc 1.100.1`) achieved **`22 faster / 6 ~noise / 0 slower`** verdicts, zero RAM or latency regressions across all 28 scenarios, and `residual_bytes <= 492 B` across all 28 DHAT scenarios (well within the `4,096 B` cap):

##### Suite 1 (`mvcc` — all 9 scenarios)

| # | Scenario | Retained RAM | Peak RAM | Alloc Churn | Median Latency | Verdict |
| :---: | :--- | :---: | :---: | :---: | :---: | :---: |
| `#1` | `mvcc/partial_update_untouched/standard` | `174.50 MiB -> 4.28 MiB` (**`-97.5%`**) | `176.50 MiB -> 6.48 MiB` (`-96.3%`) | `493.42 MiB (965,779) -> 315.30 MiB (809,279)` (`-36.1%`) | `51.59 ms -> 35.61 ms` (**`-31.0%`**) | `faster` |
| `#2` | `mvcc/mutated_bytes_950k/standard` | `204.19 MiB -> 204.18 MiB` (`0.0%`) | `205.13 MiB -> 205.12 MiB` (`0.0%`) | `513.45 MiB (7,374) -> 513.40 MiB (8,254)` (`0.0%`) | `5.70 ms -> 5.27 ms` (`-7.5%`) | `faster` |
| `#3` | `mvcc/point_get_latest/standard` | n/a (`Peak`) | `11.1 KiB -> 10.5 KiB` (`-5.6%`) | `24.8 KiB (39) -> 24.2 KiB (35)` (`-2.5%`) | `2.15 us -> 2.01 us` (`-6.7%`) | `faster` |
| `#4` | `mvcc/point_get_read_time/standard` | n/a (`Peak`) | `11.1 KiB -> 10.5 KiB` (`-5.6%`) | `23.0 KiB (32) -> 22.4 KiB (28)` (`-2.7%`) | `1.78 us -> 1.72 us` (`-3.8%`) | `~noise` |
| `#22` | `mvcc/partial_update_nested_maps/standard` | `19.82 MiB -> 2.58 MiB` (**`-87.0%`**) | `20.75 MiB -> 3.51 MiB` (`-83.1%`) | `149.74 MiB (620,571) -> 128.76 MiB (432,195)` (`-14.0%`) | `21.80 ms -> 15.71 ms` (**`-27.9%`**) | `faster` |
| `#23` | `mvcc/batch_get_single/standard` | n/a (`Peak`) | `18.7 KiB -> 17.5 KiB` (`-6.7%`) | `32.5 KiB (52) -> 30.6 KiB (48)` (`-5.6%`) | `16.52 us -> 15.26 us` (`-7.6%`) | `faster` |
| `#26` | `mvcc/partial_update_nested_subfields/standard` | `95.59 MiB -> 6.71 MiB` (**`-93.0%`**) | `97.35 MiB -> 8.47 MiB` (`-91.3%`) | `277.54 MiB (763,129) -> 178.80 MiB (809,029)` (`-35.6%`) | `33.38 ms -> 26.19 ms` (**`-21.6%`**) | `faster` |
| `#27` | `mvcc/set_overwrite_partial_change/standard` | `18.73 MiB -> 1.38 MiB` (**`-92.6%`**) | `34.80 MiB -> 19.28 MiB` (`-44.6%`) | `135.82 MiB (120,737) -> 133.36 MiB (140,109)` (`-1.8%`) | `7.41 ms -> 7.73 ms` (`+4.3%`) | `~noise` |
| `#28` | `mvcc/single_version_nested_maps/standard` | `4.94 MiB -> 3.83 MiB` (**`-22.4%`**) | `6.06 MiB -> 4.95 MiB` (`-18.3%`) | `18.12 MiB (137,471) -> 14.35 MiB (221,471)` (`-20.8%`) | `5.75 ms -> 4.66 ms` (**`-18.9%`**) | `faster` |

##### Notable Sibling Suite 2–5 Wins (Zero RAM or Latency Regressions Across All 19 Sibling Scenarios)

| Scenario | Observed Heap & Churn Deltas | Median Latency | Verdict / Notes |
| :--- | :--- | :---: | :--- |
| `vectors/storage_partial_update/standard` | Retained `2.22 MiB -> 1.75 MiB` (`-21.1%`) | `7.45 -> 7.15 ms` (`-4.1%`) | `~noise` |
| `vectors/find_nearest_dot_product/standard` | — | `1.83 -> 1.45 ms` (`-20.7%`) | `faster` |
| `queries/structured_full/standard` | Peak `168.8 -> 74.4 KiB` (`-56.0%`), Churn `-31.9%` | `-12.4%` | `faster` |
| `queries/pipeline_filter_sort_limit/enterprise` | Peak `5.64 MiB -> 356.5 KiB` (`-93.8%`), Churn `-76.8%` | `1.25 ms -> 750.56 us` (`-40.2%`) | `faster` |
| `listeners/many_listeners_few_docs/standard` | Peak `-77.8%`, Churn `-77.3%` | `-17.7%` | `faster` |
| `listeners/few_listeners_many_docs_enter_leave/standard` | Peak `-87.5%`, Churn `-62.0%` | `-8.3%` | `faster` |
| `multi_service/simulated_stack/standard` | Retained `16.71 -> 3.70 MiB` (`-77.8%`), Peak `-50.1%`, Churn `-53.7%` | `-14.9%` | `faster` (`0 -> 0` DHAT retries) |
| `multi_service/simulated_stack/enterprise` | Retained `16.71 -> 3.70 MiB` (`-77.8%`), Peak `-50.1%`, Churn `-53.7%` | `-12.4%` | `faster` (`0 -> 0` DHAT retries) |

**Follow-up Operational Checks:** Native `linux/aarch64` `jemalloc` 28-scenario Balanced confirmation is completed (`18 faster / 10 ~noise / 0 slower`, `0` heap regressions; `#27`: `+0.4%` `~noise` / `-92.6%` Retained RAM; `#28`: `-14.5%` `faster` / `-22.4%` Retained RAM). The paired before/after external multi-service application seeding check (`GET /emulator/v1/usage-summary`, external OS RSS via `ps`, and total seed duration) remains an operational check outside this PR branch.

## Alternatives Considered

### Alternative A: Replace 15-Variant `Value` via `.extern_path` (`24 B` `Value` with Refcounted Leaves)

*   **Pros:** Shrinks 64-bit `size_of::<Value>()` from `40 B` to `24 B` by boxing `PipelineValue` and replacing `StringValue` (`Arc<str>`), `BytesValue` (`Arc<[u8]>`), and `ArrayValue` (`Arc<[Value]>`) with refcounted leaf types, and enables detaching `bytes::Bytes` slices from pooled HTTP/2 buffers.
*   **Cons:** Requires hand-writing and maintaining a full `prost::Message` encoder/decoder for all 15 `ValueType` variants, risking silent wire drift whenever upstream `document.proto` adds or adjusts variants, and modifies ~26 workspace files matching on `ValueType::*`.
*   **Reason for Rejection:** The primary objective is MVCC structural sharing behind a small, well-scoped abstraction; `40 B` `Value` is already gained as a side effect of `FieldMap` without taking ownership of a manual 15-variant protobuf codec.

### Alternative B: Top-Level `StoredDocumentVersion` Sharing Only (Leaving `crates/googleapis` Untouched)

*   **Pros:** Avoids touching `crates/googleapis`, `build.rs`, or `Document`.
*   **Cons:** Forces a permanent two-map split between root `StoredDocumentVersion.fields` and nested `MapValue` across `FieldPath`, `validation`, `value_ext`, and `snapshot`; fails to share nested fields during dotted updates (`state.log` up to `900 KiB` from downstream application inspection and three-level nested counters); forfeits `Value == 40 B` compaction across `74,375` nested maps; keeps `StoredDocumentVersion::to_document()` deep-cloning every top-level field on `62.3%` read traffic; and creates temporary adapter code if sharing later moves into `googleapis`.
*   **Reason for Rejection:** Solves only top-level partial updates while introducing permanent cross-crate map-type friction and leaving nested updates, reads, and `Value` size unaddressed.

### Alternative C: `FieldMap` on `StoredDocumentVersion` and `MapValue` Only (Leaving `Document` `prost`-Generated)

*   **Pros:** Avoids a `.extern_path` wrapper for four-field `google.firestore.v1.Document`.
*   **Cons:** Still splits map types mid-traversal across `FieldPath`, `validation`, `projection`, six `pipeline/` stages, `value_ext`, and `ser/mod.rs`; forces `HashMap -> FieldMap` conversion on every incoming write; and keeps `to_document()` allocating a root `HashMap` and deep-cloning top-level fields on `BatchGetDocuments` (`48.4%`), `RunQuery` (`13.9%`), `Listen`, and `ExecutePipeline`.
*   **Reason for Rejection:** Kept only as a fallback in case uniform `Document` migration caused excessive call-site churn. The PoC showed the uniform migration requires only mechanical call-site updates across workspace consumers outside `googleapis`, making the split-map penalty unjustified.

### Alternative D: Third-Party Persistent Map Crates (`im`, `imbl`, `rpds::HashTrieMapSync`)

*   **Pros:** Reuses an off-the-shelf HAMT implementation instead of writing a custom map module.
*   **Cons:** `im` / `im-rc` are unmaintained with soundness advisories (`RUSTSEC-2026-0250`, `RUSTSEC-2026-0255`) and `unsafe` internals. `imbl` uses `unsafe` internals (`imbl-sized-chunks`), allocates fixed `16`/`32`-slot `SparseChunk` nodes (`~1.3 KiB` for 3-entry maps, regressing single-version nested maps by `> 2×`), and clones untouched sibling `Value`s inside `<= 16`-entry single-leaf chunks. `rpds::HashTrieMapSync` is `~40 B` inline (blocking `MapValue == 16 B` and `Value == 40 B`), allocates a heap root even on empty maps plus `5+` nodes on 3-entry maps, lacks `Arc::make_mut` unique-owner mutation during wire decode, and yields unsorted iteration.
*   **Reason for Rejection:** Violates workspace memory/safety constraints and regresses single-version small maps (`56.6%` of `Primary DB`) while failing to deliver `40 B` `Value` or zero-sort ProtoJSON.

### Alternative E: Whole-Map Copy-on-Write (`Option<Arc<HashMap<String, Value>>>` or `Arc<Vec<(String, Value)>>` with Inline `Value`s)

*   **Pros:** Fewer heap allocations per single-version map and simpler entry storage.
*   **Cons:** Mutating a single sibling field (such as `update_mask: ["rev"]` in `#1` or `state.code` in `#26`) calls `Arc::make_mut` on the enclosing map and deep-clones every untouched sibling `StringValue` and `ArrayValue` (`16 KiB` `body` in `#1`, up to `900 KiB` `state.log` in task docs), yielding only ~6% RAM savings on `#1` and missing the double-digit target.
*   **Reason for Rejection:** Fails the core requirement of sharing untouched large sibling fields inside a mutated map.

### Alternative F: Standalone `crates/*` Crate (`crates/field-map`)

*   **Pros:** Physically separates the map implementation into its own Cargo package.
*   **Cons:** `FieldMap` is mutually recursive with `googleapis::Value` and has one concrete `(String, Value)` instantiation inside a `publish = false` workspace. A generic leaf crate adds Cargo, CI, coverage, and `just mutants` plumbing while orphan rules block tight integration with `MapValueInner`, `prost`, `serde`, `storage_eq`, `dedup_against`, and safe iterative `Drop`.
*   **Reason for Rejection:** Adds workspace and orphan-rule overhead without gaining external reuse or decoupling `FieldMap` from `Value`.

### Alternative G: `Large(Box<HashMap<String, Arc<FieldEntry>>>)` Instead of `Large(Box<HashSet<KeyedEntry>>)`

*   **Pros:** Avoids the closure-scoped `ReinsertOnDrop` guard inside `Large::with_value_mut`.
*   **Cons:** Stores a `24 B` duplicate `String` header plus heap key buffer on every entry for maps exceeding `32` entries and deep-clones all `N` duplicate key strings on every copy-on-write `Arc::make_mut`. Even `HashMap<Arc<str>, Arc<FieldEntry>>` still pays a `16 B` fat-pointer key slot (`24 B` total slot vs. `8 B` for `KeyedEntry`) plus a separate `Arc<str>` allocation per key.
*   **Reason for Rejection:** The PoC verified that `Large(Box<HashSet<KeyedEntry>>)` with `ReinsertOnDrop` compiles under `unsafe_code = "forbid"` with zero `clippy::mutable_key_type` warnings and is encapsulated behind `FieldMap::with_value_mut` for `FieldPath` descent while eliminating duplicate key allocations.

### Alternative H: Three-Tier `Inline4` Variant in `FieldMapData`

*   **Pros:** Saves `16 B` (one `Vec` header) on `1..=4`-entry maps.
*   **Cons:** Expands `FieldMapData` so `ArcInner<FieldMapData>` grows from `40 B` to `56 B` (pushing its `jemalloc` size-class bin from `48 B` to `64 B`), imposing a permanent `+16 B` tax on every `>= 5`-entry map for `< 2.5%` net document RAM delta, while adding a 3×3 cross-variant comparison matrix across `PartialEq`, `cmp_semantic`, and `dedup_against`.
*   **Reason for Rejection:** Negative complexity-to-benefit ratio compared with the two-tier `Small` + `Large` layout.

### Alternative I: Dual-Phase `Base + Overlay` or Lazy `Flat -> Shared` `FieldMap`

*   **Pros:** Reduces single-version allocation block count (`-40%` blocks under Lazy `Flat -> Shared`, or one contiguous `Arc<[(Box<str>, Value)]>` under Dual-Phase `Base + Overlay`).
*   **Cons:** Adds promotion state machines, tombstones/overlays or payload-size heuristics, and cross-representation equality/iteration paths.
*   **Reason for Rejection:** Kept strictly as a contingency if `#28` regressed single-version insert latency. In macOS `aarch64` PoC Balanced runs on `#28`, the simpler two-tier `Small + Large` design reduced Retained RAM by `22.4%` and insert latency by `11.4%` (`faster`), later confirmed on final macOS (`-18.9%` `faster`) and Linux `jemalloc` (`-14.5%` `faster`), avoiding a third representation.

### Alternative J: Top-Level-Only `set()` Deduplication and Top-Level-Only `usage_summary.rs` Pointer Check

*   **Pros:** Avoids recursive deduplication and `PairState` propagation in `usage_summary.rs`.
*   **Cons:** Misses read-modify-write `set()` overwrites that mutate one nested leaf inside a map holding large unchanged siblings (`state.log`), and leaves nested pointer sharing invisible in `comparedDeepClonedLogicalBytes`.
*   **Reason for Rejection:** Bounded-recursive (`depth < 64`) `FieldMap::dedup_against` and single-pass `PairState` inside existing `walk_value_iterative` handle nested maps with bounded stack depth (`<= 64` frames).

### Alternative K: Destructive Move-Out with Prefix-Overlap Guard in `apply_updates`

*   **Pros:** Could move owned `Value`s out of a `HashMap`-backed request without cloning under Alternatives B and C.
*   **Cons:** Requires sorting or tracking prefix-overlapping `update_mask` paths to avoid mutating an already-moved subtree, and is redundant once `updated_values` is a `FieldMap` holding `Arc<FieldEntry>` handles.
*   **Reason for Rejection:** Obsolete under uniform `FieldMap` adoption across `Document`, `MapValue`, and `StoredDocumentVersion`, where `get_entry` + `set_entry` (`Arc::clone`) with by-value drop scoping achieves `O(1)` sharing with zero overlap tracking.

### Alternative L: Hand-Rolled `.proto` Text Parser in `build.rs` for `Document` Fields `1..=4`

*   **Pros:** Attempts to detect upstream additions to `google.firestore.v1.Document` at build time via regex or brace-counting instead of decoding descriptor metadata.
*   **Cons:** `document.proto` comments contain literal `{` and `}}}` braces, making regex or brace-counting `.proto` text parsers brittle and prone to false failures.
*   **Reason for Rejection:** Replaced with structured `prost_types::FileDescriptorSet` validation (`assert_extern_message_descriptors` over `$OUT_DIR/firestore_descriptor.bin`) in `crates/googleapis/build.rs` with zero `.proto` text parsing (reusing `prost-types 0.14.6` already present in `Cargo.lock`).

### Alternative M: MVCC History Garbage Collection / Version Caps or `usage-summary` `schemaVersion: 2`

*   **Pros:** Hard caps on MVCC history would limit unbounded memory growth over indefinite uptimes; a `schemaVersion: 2` endpoint could expose internal `FieldMap` tier counts.
*   **Cons:** Introduces non-Firestore retention semantics (`read_time` expiration behavior) that diverge from Cloud Firestore snapshot semantics (see [Non-Goals](#non-goals)); bumping `usage-summary` `schemaVersion` breaks apples-to-apples schema comparison against existing empirical baselines and couples external JSON to internal storage tiers.
*   **Reason for Rejection:** `.fsemu` export/import suffices for history reset, and `schemaVersion: 1` `PairState` accounting paired with external OS RSS covers telemetry needs without schema churn.

## Non-Functional Requirements

### Memory, Performance, and Latency Bounds

PR 3b must meet the following quantitative bounds in 28-scenario Balanced `just bench-compare` against the PR 3a baseline:

*   **Suite 1 (`mvcc`):**
    *   `#1` (`partial_update_untouched`), `#22` (`partial_update_nested_maps`), `#26` (`partial_update_nested_subfields`): `>= 70%` Retained RAM reduction, `>= 10%` Alloc Churn byte reduction, and zero `slower` Criterion verdicts.
    *   `#27` (`set_overwrite_partial_change`): `>= 50%` Retained RAM reduction and no `slower` Criterion verdict.
    *   `#28` (`single_version_nested_maps`): `<= 0%` Retained RAM change (targeting `>= 20%` reduction) and no `slower` Criterion verdict.
    *   `#2` (`mutated_bytes_950k`), `#3` (`point_get_latest`), `#4` (`point_get_read_time`), `#23` (`batch_get_single`): Retained/Peak RAM `<= 0%` regression and zero `slower` Criterion verdicts.
*   **Sibling Suites (`vectors`, `queries`, `listeners`, `multi_service` — `#5`–`#21`, `#24`, `#25`):** Zero `slower` Criterion verdicts, deterministic DHAT Retained/Peak RAM `<= 0%` regression on single-threaded Suites 2–4 scenarios (`#5`–`#19`, `#24`, `#25`), and no regression attributable to `FieldMap` in concurrent Suite 5 (`#20`–`#21`, accounting for non-deterministic thread-interleaving variance).
*   **Heap Hygiene and Static Sizes:** `residual_bytes <= 4,096 B` across all 28 DHAT scenarios, and compile-time 64-bit assertions enforcing `size_of::<FieldMap>() == 8`, `size_of::<FieldEntry>() == 64`, `size_of::<FieldMapData>() == 24`, `size_of::<MapValue>() == 16`, and `size_of::<Value>() == 40`.
*   **Allocator Parity Note:** Local macOS Criterion runs record `latency_allocator: "system"` in `bench-report` because [`crates/emulator-bench/benches/latency.rs`](../../crates/emulator-bench/benches/latency.rs#L5-L7) enables `Jemalloc` only on `target_os = "linux"`, where `FieldEntry` (`64 B` + `16 B` `Arc` header = `80 B`) and `FieldMapData` (`24 B` + `16 B` `Arc` header -> `48 B` bin) align directly to `jemalloc` size classes.

### Safety, Stack Resilience, and Concurrency

*   **Zero `unsafe`:** Workspace-wide `unsafe_code = "forbid"` applies to `field_map.rs` and `document.rs` with zero exceptions.
*   **Stack Safety Under `panic = "abort"`:** Dropping deeply nested `FieldMap` trees (both pure `Map -> Map` and alternating `Map -> Array -> Map` at `5,000` levels) must complete without stack overflow on a 512 KiB worker thread stack; pure `Array -> Array` or `FunctionValue -> FunctionValue` chains without an enclosing `FieldMap` remain recursive on `Drop` (bounded by write validation and wire decoders). `dedup_against` is depth-bounded at `64` with iterative fallback; `storage_eq_with_stack` and `usage_summary` remain strictly iterative.
*   **Thread Safety and Unwind Safety:** `FieldMap` is `Send + Sync` (`Arc<FieldMapData>`). `Large::with_value_mut` restores taken entries on panic unwind via `ReinsertOnDrop`, and `MapValue::with_fields_mut` preserves `!ValidVector` via `CompactOnDrop`.

### Compatibility, Staging, and Rollback

*   **Wire, Snapshot, and Telemetry Stability:** Zero breaking changes to gRPC protobuf bytes, REST ProtoJSON, `.fsemu` v1 binary snapshots (`GOLDEN_V1_SNAPSHOT`), or `GET /emulator/v1/usage-summary` `schemaVersion: 1`.
*   **Two-PR Staging and Clean Rollback:** PR 3a (benchmarks `#26`–`#28`) merges first onto `master` to establish an unchanged-storage 28-scenario baseline before PR 3b lands. Because PR 3b introduces no persistent format changes, reverting PR 3b restores `HashMap<String, Value>` storage without invalidating any exported `.fsemu` snapshots or breaking PR 3a benchmarks.

## Risks & Limits

*   **Multi-Commit Deep-Nesting Recursion Under `panic = "abort"`:** Single gRPC (`prost` recursion limit `100`) and REST (`serde_json` recursion limit `128`) requests are depth-bounded, yet write validation omits Cloud Firestore's 20-level map depth limit. Sequential masked `Commit`s (`update_mask`) can construct `500+`-level documents, and PR 3b leaves `PartialEq`, `cmp_semantic`/`Ord`, `Debug`, incoming `ValidatedWrite::parse` / debug-only `validate_writable_fields`, `proto_encode`, `proto_encoded_len`, and `Serialize` recursive (plus pure `Array -> Array` or `FunctionValue -> FunctionValue` `Drop` chains without an enclosing `FieldMap`, though write validation and wire depth caps block arbitrary depths there) while keeping `FieldMap::Drop`, `storage_eq_with_stack`, `usage_summary`, `dedup_against` (`depth < 64` + iterative fallback), and release `stage_write` merges/transforms stack-safe. Enforcing a document-wide 20-level write cap or rewriting 15-variant `prost`/`serde` codecs iteratively is out of scope for PR 3b (preserving existing `550`–`600`-level tests in [`usage_summary.rs#L1462-L1590`](../../crates/emulator-database/src/usage_summary.rs#L1462-L1590) and [`value_ext.rs#L1234-L1319`](../../crates/googleapis/src/value_ext.rs#L1234-L1319); any future depth limit requires a separate Cloud Firestore conformance PR).
*   **Compositional Write-Validation Assumption:** Skipping full-document `validate_writable_fields` in release `stage_write` (validating only `commit_time` in `O(1)` when `SetToRequestTime` executes) relies on `validation.rs` remaining strictly compositional over individual keys, operands, and non-reserved `FieldPath` segments. If future rules add document-wide constraints (such as Firestore's 1 MiB size limit or 20-level map depth limit), unconditional iterative post-merge validation must be restored in `stage_write` ([`validation.rs#L161-L164`](../../crates/emulator-database/src/database/validation.rs#L161-L164)).
*   **`dedup_against` `O(payload_bytes)` Full-Overwrite Scan Cost (`#27`):** Continuing sibling scans after an early key mismatch incurs an `O(payload_bytes)` comparison on `set()` overwrites (`+4.0%` median latency on `#27` in macOS PoC Balanced vs. Criterion's `>= 5.0%` `slower` threshold; `+4.3%` `~noise` in final `pr3a_base` vs. `pr3b_head` macOS Balanced; `+0.4%` `~noise` in follow-up Linux `jemalloc` Balanced confirmation at `6.73 -> 6.76 ms` with `-92.6%` Retained RAM).
*   **Single-Version Allocation Block Churn (`#28`):** Per-entry `Arc<FieldEntry>` allocations raise `#28`'s DHAT allocation block count by `+61%` (`137,471 -> 221,471` blocks), although macOS `system`-allocator insert latency improved (`-11.4%` in PoC; `-18.9%` `faster` in final `pr3a_base` vs. `pr3b_head` macOS Balanced) and Linux `jemalloc` confirmation also measured `-14.5%` `faster` (`5.21 -> 4.45 ms`, `-22.4%` Retained RAM).
*   **Unbounded MVCC History Retention:** All committed MVCC revisions remain in memory for the lifetime of a database (accepted per [Non-Goals](#non-goals)).
*   **Unshared `ArrayValue` (`Vec<Value>`) Mutations:** Modifying one element of a large `ArrayValue` allocates a cloned `Vec<Value>` (accepted per [Non-Goals](#non-goals); `FieldMap` still pointer-shares untouched sibling arrays across versions).
*   **`Large` (`> 32` keys) Partial-Update and Sorting Cost:** Copy-on-write detaching a `Large` map clones the `Box<HashSet<KeyedEntry>>` pointer table (`8 B` per slot, not key `String`s), and `cmp_semantic` / `Serialize` allocate and sort a temporary `&Arc<FieldEntry>` slice in `O(N log N)`. This affects only maps exceeding `32` entries (estimated `< 1%` of `Primary DB` maps given the `~8.3`-field root and `<= 2.9`-entry nested averages), and `LARGE_DEMOTE_THRESHOLD = 16` damps boundary thrashing.

## Additional Resources

*   System architecture and workspace contracts: [`README.md`](../../README.md), [`AGENTS.md`](../../AGENTS.md), [`justfile`](../../justfile)
*   Prior optimization PRs and empirical baselines: [`compact-vector-memory.md`](./compact-vector-memory.md), [`empirical-workload-benchmarks.md`](./empirical-workload-benchmarks.md), [`emulator-benchmarking-suite.md`](./emulator-benchmarking-suite.md)
*   Affected contracts and specifications: [`emulator-live-usage-summary.md`](./emulator-live-usage-summary.md), [`emulator-state-import-export.md`](./emulator-state-import-export.md), [`value-partial-eq.md`](./value-partial-eq.md)
*   Tracking issue: GitHub Issue `#324` (`perf(storage): MVCC structural sharing on non-Bytes fields and further Value/MapValue compaction`)

## Future Improvements

*   **Benchmark-Catalog Consolidation Criteria:** Periodically review `crates/emulator-bench` scenarios (`#1`–`#28`) and merge or prune overlapping scenarios if earlier synthetic workloads lose signal relative to empirical profiles.
*   **Follow-Up Optimization Tracks:** Issues `#325` (`BatchGetDocuments` non-spawning fast path) and `#327` (collection-scoped `Listen` dispatch) identified in [`empirical-workload-benchmarks.md`](./empirical-workload-benchmarks.md), together with `#328` (`ExecutePipeline` streaming collection scan) identified in [`compact-vector-memory.md`](./compact-vector-memory.md#L36) and [`emulator-benchmarking-suite.md`](./emulator-benchmarking-suite.md#L32), address the remaining non-storage bottlenecks.
*   **Completed in PR #335 Review:** Structured build-time protobuf schema-drift validation (`assert_extern_message_descriptors` over `$OUT_DIR/firestore_descriptor.bin` using `prost_types::FileDescriptorSet`) is now implemented in `crates/googleapis/build.rs`.

--------------------------------------------------------------------------------

## Detailed Implementation Plan

Work lands as two sequential pull requests so PR 3a (`Phase 1`) establishes an unchanged-storage 28-scenario benchmark baseline on `master` before PR 3b (`Phases 2–5`) changes in-memory storage. Both PRs leave the full workspace buildable and testable; inside PR 3b, Phases 2–4 compile workspace-wide together once Phase 4 completes without transitional `HashMap <-> FieldMap` bridge shims, using crate-scoped checkpoints (`cargo test -p googleapis` after Phase 2; `cargo test -p emulator-database` after Phase 3).

### Target Files to Create/Modify

#### PR 3a — Phase 1: Additive MVCC Benchmark Scenarios (`#26`–`#28`) and Benchmark Documentation

##### 1. [`crates/emulator-bench/src/catalog.rs`](../../crates/emulator-bench/src/catalog.rs) (Modify)

*   **Type / Scope:** Benchmark Catalog & Scale Specification
*   **Proposed Changes:** Update module header [`catalog.rs#L3`](../../crates/emulator-bench/src/catalog.rs#L3) (`"All 25 benchmark scenarios"` -> `"All 28 benchmark scenarios"`), add `ScenarioKey` variants `MvccPartialUpdateNestedSubfields` (`#26`), `MvccSetOverwritePartialChange` (`#27`), and `MvccSingleVersionNestedMaps` (`#28`) to `SCENARIOS` (`25 -> 28` scenarios), all in `SuiteFilter::Mvcc`, `Edition::Standard` (pessimistic Wound-Wait concurrency; [`catalog.rs#L21-L26`](../../crates/emulator-bench/src/catalog.rs#L21-L26)), `DhatScope::Retention`, `SamplingStrategy::IterCustomFlat`. Assign `ScenarioScale::MvccWrite` to `#26` and `#27`, and add `ScenarioScale::MvccInsert { docs: usize, payload_bytes: usize }` for `#28` returning denominator `"per {docs}-doc insert"` and populating `ScenarioParams { docs: Some(docs), dims_or_bytes: Some(payload_bytes), .. }` without breaking `--no-default-features` compilation of `bench-report`. Configure Balanced / Quick / Smoke scales (`#26`: `100×50` / `20×10` / `2×2` with `16 KiB`; `#27`: `50×20` / `10×10` / `2×2` with `16 KiB`; `#28`: `1,000` / `250` / `4` docs with `32 B`).

##### 2. [`crates/emulator-bench/src/fixtures.rs`](../../crates/emulator-bench/src/fixtures.rs) (Modify)

*   **Type / Scope:** Deterministic Workload Fixtures
*   **Proposed Changes:**
    *   Add collection constants `COL_MVCC_NESTED_SUBFIELDS = "col_mvcc_nested_subfields"`, `COL_MVCC_SET_OVERWRITE = "col_mvcc_set_overwrite"`, and `COL_MVCC_SINGLE_VERSION = "col_mvcc_single_version"`, and update `fixtures::pre_intern_ids` (`total_collections` `10 -> 13` and `total_documents` adding Balanced `docs` for `#26`, `#27`, `#28`) to intern all new `CollectionRef` and `DocumentRef` paths.
    *   Factor `build_mvcc_nested_maps_seed_writes_in(root, collection, docs, payload_bytes, rng)` so `#22` (retaining `build_mvcc_nested_maps_seed_writes` as a wrapper) and `#28` share the nested-map task document generator.
    *   Add `build_mvcc_nested_subfields_seed_writes(root: &RootRef, docs: usize, payload_bytes: usize, rng: &mut SplitMix64) -> Vec<Write>` and `build_nested_subfields_partial_update_requests(root: &RootRef, docs: usize, updates: usize) -> Vec<RawRequest>`: initial doc holds `rev: 0i64`, `task_id: rng.ascii_string(32)`, `state: { code: "queued", retry_count: 0i64, log: rng.ascii_string(payload_bytes), meta: { worker: format!("worker_{}", idx % 8), region: "europe-west4" } }`, and `counters: { jobs: { default: { runs: 0i64, ok: 0i64 }, other: { runs: 0i64, ok: 0i64 } } }`; each round `rev in 1..=updates` sends `update_mask: ["state.code", "state.retry_count", "counters.jobs.default.runs"]` setting `state.code = format!("step_{}", rev % 4)`, `state.retry_count = to_i64(rev)`, and `counters.jobs.default.runs = to_i64(rev)`.
    *   Add `build_mvcc_set_overwrite_workload(root: &RootRef, docs: usize, updates: usize, payload_bytes: usize, rng: &mut SplitMix64) -> (Vec<Write>, Vec<RawRequest>)`: initial doc holds `rev: 0i64`, `state: { code: "queued", log: rng.ascii_string(payload_bytes), meta: { worker: format!("worker_{}", idx % 8), region: "europe-west4" } }`, `routing: { service: format!("svc_{:02}", idx % 35), queue: "tasks" }`, and `metadata: { schema: "v1", tenant: format!("tenant_{}", idx % 8) }`; each round `rev in 1..=updates` sends a full `Write` (`update_mask: None`) with identical nested strings/maps except `rev = to_i64(rev)` and `state.code = format!("step_{}", rev % 4)` (bounding pre-encoded `state.requests` to `~16 MiB` / `~16.7 MB`).

##### 3. [`crates/emulator-bench/src/suites/mod.rs`](../../crates/emulator-bench/src/suites/mod.rs) (Modify)

*   **Type / Scope:** Suite Dispatch Router
*   **Proposed Changes:** Route `MvccPartialUpdateNestedSubfields`, `MvccSetOverwritePartialChange`, and `MvccSingleVersionNestedMaps` through `mvcc::seed`, `mvcc::run_measured`, and `mvcc::verify_smoke`.

##### 4. [`crates/emulator-bench/src/suites/mvcc.rs`](../../crates/emulator-bench/src/suites/mvcc.rs) (Modify)

*   **Type / Scope:** Suite 1 (`mvcc`) Runner and Smoke Assertions
*   **Proposed Changes:** Implement `seed()`, `run_measured()` (`run_unary_requests(state)`), and `verify_smoke()` for `#26`, `#27`, and `#28`. On `#28` (`MvccSingleVersionNestedMaps`), `seed()` MUST only pre-encode batched insert `CommitRequest` frames (`batch_commit_requests` with `batch_size = 100`, matching `send_batched_commits(..., 100)`) into `state.requests` (sending zero RPCs), while `run_measured()` executes those insert RPCs so Criterion `IterCustomFlat` measures insert latency and DHAT `DhatScope::Retention` drops `state` before sampling `retained_bytes`. Smoke assertions verify: `#26` advances `state.code`, `state.retry_count`, and `counters.jobs.default.runs` while preserving untouched `state.log` (`payload_bytes`), `state.meta`, and `counters.jobs.other`; `#27` advances `rev` and `state.code` while preserving untouched `state.log`, `state.meta`, `routing`, and `metadata`; and `#28` inserts all `docs` single-version documents from an initially empty collection with expected `rev`, `routing`, and `payload` fields.

##### 5. [`crates/emulator-bench/tests/smoke.rs`](../../crates/emulator-bench/tests/smoke.rs) (Modify)

*   **Type / Scope:** Benchmark Harness Integration Tests
*   **Proposed Changes:** Update hardcoded catalog counts (`25 -> 28`, Suite 1 `mvcc` count `6 -> 9`, `require_scenario` error text `"25 canonical IDs" -> "28 canonical IDs"`), add `smoke_26_mvcc_partial_update_nested_subfields`, `smoke_27_mvcc_set_overwrite_partial_change`, and `smoke_28_mvcc_single_version_nested_maps`, update `pre_intern_ids_covers_all_scenarios_and_modes` counts (`717 -> 720` collections, `10_016 -> 11_166` documents) plus match arms for `#26`–`#28`, and extend `report_markdown_*` snapshot-comparison tests (covering the `25`-scenario base vs. `28`-scenario head migration case alongside the existing `report_markdown_21_scenario_base_vs_25_scenario_head` test) to verify forward-compatible comparison output.

##### 6. [`README.md`](../../README.md) (Modify — PR 3a)

*   **Type / Scope:** Root System Blueprint (Benchmark Summary)
*   **Proposed Changes:** Update the benchmark suite catalog count (`25 -> 28` scenarios, noting `#26`–`#28` in Suite 1 `mvcc`).

##### 7. [`crates/emulator-bench/README.md`](../../crates/emulator-bench/README.md) (Modify — PR 3a)

*   **Type / Scope:** Crate Blueprint
*   **Proposed Changes:** Document scenarios `#26`–`#28`, `ScenarioScale::MvccInsert`, `#28`'s `seed()` pre-encode / `run_measured()` insert split, and ongoing benchmark-catalog consolidation and pruning criteria.

##### 8. [`docs/designs/empirical-workload-benchmarks.md`](./empirical-workload-benchmarks.md) (Modify — PR 3a)

*   **Type / Scope:** Historical Design Spec Note
*   **Proposed Changes:** Add a top-level note recording PR 3a's additive expansion to `28` scenarios (`#26`–`#28`) referencing `./mvcc-structural-sharing.md`.

##### 9. [`docs/designs/emulator-benchmarking-suite.md`](./emulator-benchmarking-suite.md) (Modify — PR 3a)

*   **Type / Scope:** Historical Design Spec Note
*   **Proposed Changes:** Update the top-level note to reflect `28` canonical scenarios (`#1`–`#28`) following PR 3a.

---

#### PR 3b — Phase 2: Core `FieldMap` and `.extern_path` `Document` in `crates/googleapis` (Crate-Scoped Checkpoint: `cargo test -p googleapis`; Full Workspace Compiles Once Phase 4 Completes)

##### 10. [`crates/googleapis/src/field_map.rs`](../../crates/googleapis/src/field_map.rs) (Create)

*   **Type / Scope:** Core Copy-on-Write Map Module (Zero `unsafe`)
*   **Proposed Changes:**
    *   **Layout, Lints & Assertions:** Implement `FieldEntry` (`#[derive(Clone, Debug, PartialEq, Eq)]`, private `key: String` / `value: Value`, `pub fn key(&self) -> &str`, `pub fn value(&self) -> &Value`), private `KeyedEntry(Arc<FieldEntry>)` (`#[derive(Clone, Debug)]`, manual `Borrow<str>`, `Hash`, `PartialEq`, `Eq` strictly on `key`), private `FieldMapData` (`#[derive(Clone, Debug)]`, `Small(Vec<Arc<FieldEntry>>)` for `1..=32` sorted unique keys; `#[allow(clippy::box_collection)] Large(Box<HashSet<KeyedEntry>>)` for `> 32` with `<= 16` demotion hysteresis and `HashSet::replace` last-wins inserts), and `FieldMap(Option<Arc<FieldMapData>>)` (`#[derive(Clone, Default)]` with manual map-shaped `fmt::Debug`—do NOT derive `PartialEq` or `Eq`—canonical empty `None`, documenting `# Iteration Order` and `# Recursion and Stack Safety`). Enforce 64-bit `size_of` const assertions (`8 B` / `64 B` / `24 B`, using Rust 2024 prelude `size_of`) and declare module-level workspace-parity lints (`#![forbid(unsafe_code, explicit_outlives_requirements)]` and all nine `#![warn(...)]` lints: `let_underscore_drop`, `missing_copy_implementations`, `missing_debug_implementations`, `single_use_lifetimes`, `unit_bindings`, `unreachable_pub`, `unused_lifetimes`, `unused_macro_rules`, `unused_qualifications`), while enforcing `#![forbid(non_ascii_idents)]` at crate root [`lib.rs`](../../crates/googleapis/src/lib.rs#L1) because `rustc 1.100.1` rejects `non_ascii_idents` on submodules.
    *   **Public API, Iterators & Conversions:** Implement `new() -> Self` (`const`), `len()`, `is_empty()`, `ptr_eq(&Self) -> bool`, `get<Q: ?Sized + Borrow<str>>(&Q) -> Option<&Value>`, `get_entry<Q: ?Sized + Borrow<str>>(&Q) -> Option<&Arc<FieldEntry>>`, `contains_key<Q: ?Sized + Borrow<str>>(&Q) -> bool`, `#[track_caller] Index<&Q>`, `insert(String, Value) -> Option<Arc<FieldEntry>>` (without `#[must_use]`, matching `HashMap::insert`), `insert_entry(Arc<FieldEntry>) -> Option<Arc<FieldEntry>>`, `remove_entry<Q: ?Sized + Borrow<str>>(&mut self, &Q) -> Option<Arc<FieldEntry>>`, `remove_value<Q: ?Sized + Borrow<str>>(&mut self, &Q) -> Option<Value>` (`Arc::try_unwrap(entry).map_or_else(|shared| shared.value.clone(), |owned| owned.value)`), `with_value_mut<Q: ?Sized + Borrow<str>, R>(&mut self, &Q, impl FnOnce(&mut Value) -> R) -> Option<R>` (read-only lookup before `Arc::make_mut`; RAII `ReinsertOnDrop` on `Large` using `drop(set.replace(...))` to satisfy `let_underscore_drop`), `clear(&mut self)` (`drop(mem::take(self))`), collection methods `iter(&self) -> Iter<'_>` (`Item = (&'a String, &'a Value)`), `keys(&self) -> Keys<'_>` (`Item = &'a String`), `values(&self) -> Values<'_>` (`Item = &'a Value`), and `iter_entries(&self) -> EntryIter<'_>` (`Item = &'a Arc<FieldEntry>`), opaque iterators `{EntryIter, IntoIter, Iter, Keys, Values}` all implementing `Debug`, `impl<'a> IntoIterator for &'a FieldMap`, `impl IntoIterator for FieldMap` (`Item = (String, Value)`), `From<HashMap<String, Value>>`, `From<[(String, Value); N]>`, `FromIterator<(String, Value)>`, and `Extend<(String, Value)>`.
    *   **Iterative `Drop`, Equality & `dedup_against`:** Implement stack-safe iterative `impl Drop` draining `MapValue::Fields`, `ArrayValue`, `FunctionValue`, and `PipelineValue` onto a `Vec<Value>` worklist; implement manual Firestore semantic `PartialEq`/`Eq` and `cmp_semantic(&self, other: &Self) -> Ordering` (delegated to by `MapValue`'s `Ord`) across all four `(Small, Small)`, `(Small, Large)`, `(Large, Small)`, and `(Large, Large)` combinations without ever delegating to `HashSet::eq`; and implement `dedup_against(&mut self, prev: &Self) -> bool` via bounded-recursive `dedup_against_depth(self, prev, depth)` (`DEDUP_MAX_DEPTH = 64`):
        1. Empty/empty returns `true`; empty/non-empty returns `false`; `FieldMap::ptr_eq` returns `true`.
        2. If `depth >= 64` or `Arc::get_mut(&mut self.inner)` is `None`: run iterative `Value::fields_storage_eq(self, prev)` and if equal replace `self.inner = prev.inner.clone()` and return `true` (else `false`).
        3. Traverse `(self_data, prev_data)` (`Small`/`Small` lockstep, `Small`/`Large` lookup, and two-phase `Large` scan collecting borrowed `replace_with_prev`/`nested_maps` refs, running `ReinsertOnDrop`-guarded nested dedup, and skipping `HashSet::replace` re-hashes when `eq` stays `true`): for each entry in `self`, if no matching key exists in `prev` set `all_equal = false`; otherwise check `Arc::ptr_eq(cur_e, prev_e)` (`true`); else if both are `MapValue::Fields` with `Arc::get_mut(cur_e)` `Some`, call `MapValue::dedup_fields_against(prev_map, depth + 1)` and on `true` replace `*cur_e = Arc::clone(prev_e)` (on `false` set `all_equal = false`); else check bit-exact `cur_e.value.storage_eq(&prev_e.value)`, replacing equal entries with `Arc::clone(prev_e)` and setting `all_equal = false` on inequality.
        4. If `all_equal && self.len() == prev.len()`, replace `self.inner = prev.inner.clone()` and return `true`; else return `false`.
    *   **Codecs & Tests:** Export `#[doc(hidden)] pub` associated protobuf helpers on `FieldMap` (`pub fn proto_encode(&self, tag: u32, buf: &mut impl prost::bytes::BufMut)`, `pub fn proto_encoded_len(&self, tag: u32) -> usize`, and `pub fn proto_merge_entry(&mut self, wire_type: prost::encoding::WireType, buf: &mut impl prost::bytes::Buf, ctx: prost::encoding::DecodeContext) -> Result<(), prost::DecodeError>` via `ProtoMapEntry`), deterministic key-sorted `Serialize`, last-wins `Deserialize`, and the unit + `proptest` suites enumerated in [Verification Plan](#verification-plan).

##### 11. [`crates/googleapis/src/document.rs`](../../crates/googleapis/src/document.rs) (Create)

*   **Type / Scope:** `.extern_path` Protobuf/ProtoJSON `Document` Type
*   **Proposed Changes:** Define four-field `#[derive(Clone, Debug, Default, PartialEq, serde::Serialize, serde::Deserialize)] pub struct Document { pub name: String, pub fields: FieldMap, pub create_time: Option<Timestamp>, pub update_time: Option<Timestamp> }` with module-level workspace-parity lint attributes (`#![forbid(unsafe_code, explicit_outlives_requirements)]` and all nine `#![warn(...)]` lints: `let_underscore_drop`, `missing_copy_implementations`, `missing_debug_implementations`, `single_use_lifetimes`, `unit_bindings`, `unreachable_pub`, `unused_lifetimes`, `unused_macro_rules`, `unused_qualifications`, with crate-root `#![forbid(non_ascii_idents)]` enforced at [`lib.rs`](../../crates/googleapis/src/lib.rs#L1)), exact ProtoJSON serde attributes (`name` with `deserialize_null_default` and no `skip_serializing_if`; `fields` with `skip_serializing_if = "FieldMap::is_empty"` and `deserialize_null_default`; optional `create_time`/`update_time` with `skip_serializing_if = "Option::is_none"`; `#[serde(rename_all = "camelCase", default)]`), and manual `impl prost::Message` covering tags `1 = name`, `2 = fields` (via `FieldMap::proto_encode`, `FieldMap::proto_encoded_len`, `FieldMap::proto_merge_entry`), `3 = create_time`, `4 = update_time` while matching repeated `Timestamp` merge, unknown-tag skip, and `err.push("Document", ...)` attribution. Add unit tests (including expanded `ProstRefDocument` differential encode/decode/merge tests covering empty, metadata, empty key, `>= 128`-byte varints, `Large`, duplicate keys, invalid UTF-8 keys, all-cut truncation, and `merge`) for wire round-trips, empty keys, duplicate keys, repeated timestamps, unknown tags, error attribution, intentional `protoc` tag-2 (`0x12 0x00`) doc clarification, and ProtoJSON edge cases (`null` fields, empty fields, unknown outer JSON fields).

##### 12. [`crates/googleapis/build.rs`](../../crates/googleapis/build.rs) (Modify)

*   **Type / Scope:** Protobuf Build Script
*   **Proposed Changes:** Add `.extern_path(".google.firestore.v1.Document", "crate::document::Document")`, delete the 19 pre-PR-3b lines of `type_attribute`/`field_attribute` serde rules for `google.firestore.v1.Document`, generalize `reexport_extern_map_value` into one parameterized `reexport_extern_types` helper checking exact declaration boundaries (`"pub struct MapValue {"` / `"pub struct MapValue;"` and `"pub struct Document {"` / `"pub struct Document;"`) and appending both `pub use` statements to `google.firestore.v1.rs` in one read/write pass, and add `assert_extern_message_descriptors` validating `$OUT_DIR/firestore_descriptor.bin` via `prost`/`prost-types`.

##### 13. [`crates/googleapis/src/lib.rs`](../../crates/googleapis/src/lib.rs) (Modify)

*   **Type / Scope:** Crate Root Exports & Root Lints
*   **Proposed Changes:** Enforce `#![forbid(non_ascii_idents)]` at crate root (since `rustc 1.100.1` rejects `#![forbid(non_ascii_idents)]` on submodules), scope generated-proto rustdoc `#![allow(rustdoc::broken_intra_doc_links, rustdoc::invalid_rust_codeblocks, rustdoc::invalid_html_tags)]` inside private `mod generated` (re-exporting `pub use generated::google;`), declare `mod document;` and `mod field_map;`, and re-export `pub use field_map::{EntryIter, FieldEntry, FieldMap, IntoIter, Iter, Keys, Values};` so all public iterator return types remain reachable under `unreachable_pub`.

##### 14. [`crates/googleapis/src/map_value.rs`](../../crates/googleapis/src/map_value.rs) (Modify)

*   **Type / Scope:** Encapsulated `MapValue` Storage & Codec
*   **Proposed Changes:** Replace `MapValueInner::Fields(HashMap<String, Value>)` with `MapValueInner::Fields(FieldMap)`, update 64-bit `size_of` const assertions to `MapValue == 16` and `Value == 40`, implement `From<FieldMap>` alongside `From<HashMap<String, Value>>`, update `as_fields()` / `with_fields_mut()` to `&FieldMap` / `&mut FieldMap`, add crate-internal `take_fields_inner()` (for iterative `Drop`) and `dedup_fields_against(&mut self, prev: &Self, depth: usize) -> bool` (reconciling `MapValue::Fields` directly without `CompactOnDrop`, while `MapValue::Vector` deduplicates at the parent `FieldEntry` via `storage_eq`), delegate `Fields` protobuf encode/len/merge to `FieldMap::proto_encode`, `FieldMap::proto_encoded_len`, and `FieldMap::proto_merge_entry` while keeping Order-1 vector streaming and `CompactOnDrop`, and update unit tests.

##### 15. [`crates/googleapis/src/value_ext.rs`](../../crates/googleapis/src/value_ext.rs) (Modify)

*   **Type / Scope:** `Value` Constructors, Ordering, and `storage_eq`
*   **Proposed Changes:** Change `Value::map` to accept `impl Into<FieldMap>`, add `impl From<FieldMap> for Value` alongside `From<HashMap<String, Value>>`, update `Value::as_map` / `Value::with_map_mut` to `&FieldMap` / `&mut FieldMap`, update `Value::fields_storage_eq` and `pub(crate) fn push_fields_storage_eq` (called by [`map_value.rs#L221`](../../crates/googleapis/src/map_value.rs#L221)) to accept `&FieldMap` with `O(1)` `FieldMap::ptr_eq` and `Arc::ptr_eq` short-circuits, expose `#[cfg(test)] pub(crate) fn hash_map_storage_eq` (used only in `ser/tests.rs` for `AggregationResult.aggregate_fields` and unit-tested in `value_ext.rs`) alongside a private `push_hash_map_storage_eq` helper (for cold `Function.options` / `Stage.options`), delegate `MapValue::Fields` `Ord` comparison to `FieldMap::cmp_semantic`, and migrate unit tests.

##### 16. [`crates/googleapis/src/vector_ext.rs`](../../crates/googleapis/src/vector_ext.rs) (Modify)

*   **Type / Scope:** Vector Classification Helpers
*   **Proposed Changes:** Update `VectorClassification::NotVectorMap(&'a FieldMap)` and `classify_vector_map(&FieldMap)` (plus unit tests) to operate directly on `FieldMap`.

##### 17. [`crates/googleapis/src/macros.rs`](../../crates/googleapis/src/macros.rs) (Modify)

*   **Type / Scope:** `fields!` / `doc!` / `val!` Test & Fixture Macros
*   **Proposed Changes:** Update `fields!` / `doc!` / `val!` macros to construct `FieldMap` (and `Value::map(FieldMap)`) directly so downstream callers and tests receive `FieldMap` without conversion boilerplate.

##### 18. [`crates/googleapis/src/ser/mod.rs`](../../crates/googleapis/src/ser/mod.rs) (Modify)

*   **Type / Scope:** ProtoJSON Serialization Helpers
*   **Proposed Changes:** Remove `SortedFields<'a>(&'a HashMap<String, Value>)` from `MapValue::serialize` and serialize `&FieldMap` directly via `FieldMap::serialize`, switch `MapValueDe.fields` from `HashMap<String, Value>` to `FieldMap` in `MapValue::deserialize`, and narrow `serialize_sorted_map` from `pub(crate) fn` to module-private `fn` strictly for cold `AggregationResult.aggregate_fields` (neither `Function.options` nor `Stage.options` is serialized in `ser/mod.rs`).

##### 19. [`crates/googleapis/src/ser/tests.rs`](../../crates/googleapis/src/ser/tests.rs) (Modify)

*   **Type / Scope:** ProtoJSON Unit Tests
*   **Proposed Changes:** Migrate test `Document` literals onto `FieldMap`, migrate `AggregationResult.aggregate_fields` equality assertions at [`ser/tests.rs#L1452-L1455`](../../crates/googleapis/src/ser/tests.rs#L1452-L1455) and [`#L1891-L1894`](../../crates/googleapis/src/ser/tests.rs#L1891-L1894) onto `Value::hash_map_storage_eq`, and verify ProtoJSON round-trip, empty-field omission, `null` handling, and deterministic key ordering across both `Small` and `Large` (`> 32` keys) maps.

---

#### PR 3b — Phase 3: Storage CoW, Snapshot Codec, and Live Telemetry in `crates/emulator-database` (Crate-Scoped Checkpoint: `cargo test -p emulator-database`; Full Workspace Compiles Once Phase 4 Completes)

##### 20. [`crates/emulator-database/src/database/field_path.rs`](../../crates/emulator-database/src/database/field_path.rs) (Modify)

*   **Type / Scope:** Field-Path Traversal & CoW Mutation Engine
*   **Proposed Changes:** Migrate all `FieldPath` operations to `FieldMap`, declare `pub fn get_entry(&self, fields: &FieldMap) -> Option<&Arc<FieldEntry>>`, `pub(crate) fn set_entry(&self, fields: &mut FieldMap, entry: Arc<FieldEntry>)` (for `projection.rs`), single-pass `pub(crate) fn set_entry_if_changed(&self, fields: &mut FieldMap, entry: &Arc<FieldEntry>)` (for `commit.rs::apply_updates`), shared private `insert_entry_at_path` (precondition: `debug_assert_eq!(entry.key(), last)`, inserting directly via `fields.insert_entry(entry)`), and discard-safe `pub fn delete(&self, fields: &mut FieldMap) -> bool` (with read-only `get_value` existence guard + `remove_entry`), implement direct overwrite in `set_value` / `set_entry` / `set_entry_if_changed` and migrate `try_transform_segments` to share `descend_map_mut` (with read-only non-map guard before `with_value_mut`) + `remove_value` + `insert`, remove `delete_value` (updating local `field_path.rs` unit and `proptest` checks, including [`proptest_field_path_escaped_segments_roundtrip`](../../crates/emulator-database/src/database/field_path.rs#L1160), to verify deleted values via `get_value` before `delete`), and add unit tests asserting pointer sharing of untouched sibling entries, zero detach on missing deletes, overwrite of shared non-map intermediates, and all `set_entry_if_changed` branches.

##### 21. [`crates/emulator-database/src/database/document.rs`](../../crates/emulator-database/src/database/document.rs) (Modify)

*   **Type / Scope:** MVCC Document Storage & Version Staging
*   **Proposed Changes:** Change `StoredDocumentVersion.fields`, `DocumentMeta::from_imported_version` / `maybe_update`, and `stage_stored_version(name: &DocumentRef, latest: Option<&DocumentVersion>, mut fields: FieldMap, update_time: Timestamp)` to `FieldMap`, make `StoredDocumentVersion::to_document()` perform `O(1)` `self.fields.clone()`, update `stage_stored_version` to call `fields.dedup_against(&last.fields)` (returning `(last.update_time, None)` when bit-exact identical while deduplicating unchanged entries and nested maps when different), and migrate existing `HashMap` test literals in [`document.rs#L477-L550`](../../crates/emulator-database/src/database/document.rs#L477-L550), [`#L701-L793`](../../crates/emulator-database/src/database/document.rs#L701-L793), and [`#L934-L984`](../../crates/emulator-database/src/database/document.rs#L934-L984) to `FieldMap`. Add unit tests verifying `O(1)` `to_document()` `ptr_eq`, `set()` dedup sharing, and preservation of `Integer(1)` vs. `Double(1.0)` and `-0.0` vs. `+0.0`.

##### 22. [`crates/emulator-database/src/database/commit.rs`](../../crates/emulator-database/src/database/commit.rs) (Modify)

*   **Type / Scope:** Commit Execution, Partial Updates & Transforms
*   **Proposed Changes:** Update `StagedDocument::stage_update`, `apply_updates`, and `apply_transform` to `FieldMap`. Pass `updated_values: FieldMap` **by value** into `apply_updates` so dropping it at return restores newly inserted entries to `strong_count == 1` before `apply_transform` and `stage_stored_version` execute; use single-pass `field_path.set_entry_if_changed(&mut fields, new_entry)` for present mask paths and `field_path.delete` for absent mask paths. Inside `apply_transform`'s `SetToRequestTime` arm, validate `validation::validate_timestamp(&commit_time)?` in `O(1)` before mutating `fields`, and remove `if has_transforms { validation::validate_writable_fields(&fields)?; }` in `stage_write` while keeping `debug_assert!(validation::validate_writable_fields(&fields).is_ok())` in debug builds. Preserve same-batch revert cancellation in `stage_update`, and migrate existing `HashMap` test literals/assertions at [`commit.rs#L778, #L802, #L819, #L835, #L852`](../../crates/emulator-database/src/database/commit.rs#L778-L852). Add unit tests covering partial update pointer sharing (top-level and nested), no-op masked updates not detaching ancestors, same-batch revert cancellation, post-update transforms (`Increment` / `SetToRequestTime`), and invalid `commit_time` rejection in `apply_transform`.

##### 23. [`crates/emulator-database/src/database/projection.rs`](../../crates/emulator-database/src/database/projection.rs) (Modify)

*   **Type / Scope:** Query & Read Field Projection
*   **Proposed Changes:** Initialize `doc.fields` with `FieldMap::new()` and switch `project_fields` from `sel.get_value` + `val.clone()` + `sel.set_value` to `sel.get_entry` + `sel.set_entry(&mut doc.fields, Arc::clone(entry))` for `O(1)` projected leaf sharing.

##### 24. [`crates/emulator-database/src/snapshot/wire.rs`](../../crates/emulator-database/src/snapshot/wire.rs) (Modify)

*   **Type / Scope:** `.fsemu` v1 Binary Snapshot Wire Framing
*   **Proposed Changes:** Switch `DocumentRecord.fields` to `FieldMap`, replace `#[derive(prost::Message)]` on `DocumentRecord` with `#[derive(Clone, Debug, Default, PartialEq)]` and a manual `impl prost::Message` delegating tag `2` to `FieldMap::proto_encode` / `FieldMap::proto_encoded_len` / `FieldMap::proto_merge_entry` (preserving unknown-tag skipping and `err.push("DocumentRecord", ...)` attribution), update `document_record_encoded_len_parts` / `encode_document_record_parts` to take `&FieldMap`, and add `ProstRefDocumentRecord` differential encode/decode/merge tests in `snapshot/codec/tests.rs`.

##### 25. [`crates/emulator-database/src/usage_summary.rs`](../../crates/emulator-database/src/usage_summary.rs) (Modify)

*   **Type / Scope:** Live Telemetry (`schemaVersion: 1`)
*   **Proposed Changes:** Add `PairState<'v> { Unshared, SharedAncestor, Paired(&'v Value) }` to `walk_value_iterative` and traverse adjacent stored versions via `curr.fields.ptr_eq(&prev.fields)`, `curr.fields.iter_entries()`, and `prev.fields.get_entry(curr_e.key())`, accumulating `deep_cloned_bytes` positively across non-refcounted nodes: `BytesValue` and `MapValue::Vector` add `0` payload bytes under all three states; `SharedAncestor` propagates to all descendants and adds `0`; `Paired(prev_val)` pairs `MapValue::Fields` children (`0` child-key bytes + `SharedAncestor` on `ptr_eq`/`Arc::ptr_eq`, or `child_e.key().len()` + `Paired`/`Unshared` otherwise), pairs equal-length `ArrayValue` elements positionally (conservatively falling back to `Unshared` on length changes or shifts), and falls back to `Unshared` on mismatched container types; `Unshared` propagates `Unshared` across nested `MapValue::Fields`/`ArrayValue` children and adds nested `child_e.key().len()` bytes; and non-refcounted scalar, string, and reference payloads add positively under **both** `Unshared` and `Paired` (every state except `SharedAncestor`), while `storage_eq_with_stack` is skipped on `Arc::ptr_eq` top-level entries and `allVersionsPayload`, `livePayload`, `unchangedFields`, `unchangedLogicalBytes`, and unique pointer spans remain preserved. Migrate existing `HashMap` `stage_stored_version` test inputs/calls at [`usage_summary.rs#L1131-L1188`](../../crates/emulator-database/src/usage_summary.rs#L1131-L1188) and [`#L1972-L1977`](../../crates/emulator-database/src/usage_summary.rs#L1972-L1977) to `FieldMap`; switch `v2` appends to `DocumentContents::maybe_add_version` (appending a stored version without running `dedup_against`) in both `pointer_span_dedup_historical_to_live_distinct_and_cross_template` (preserving its `4`-span distinct-allocation assertion) and `adjacent_comparisons_deep_cloned_headroom_deep_nesting_and_tombstones` (preserving `24 + expected_deep_entry` headroom math and `550`-level iterative `PairState::Paired` traversal); and add dedicated unit tests asserting `3`-span `set()` deduplication, `550`-level `SharedAncestor` via `update_doc(..., None)`, shared (`0`), unshared (`> 0`), mutated-nested-map partial sharing, `pair_state_edge_branches_preserve_invariants`, and all four mathematical invariants.

##### 26–44. Remaining `crates/emulator-database` Production & Test Call-Site Migration (Modify — 19 files)

*   [`crates/emulator-database/src/database.rs`](../../crates/emulator-database/src/database.rs): Change `create_doc`, `create_doc_with_id_gen`, and `update_doc` to accept `impl Into<FieldMap>` and `try_create_doc_once` to take `FieldMap`; migrate local tests.
*   [`crates/emulator-database/src/database/validation.rs`](../../crates/emulator-database/src/database/validation.rs): Switch `ValidatedWriteOperation::Update.fields` and `validate_writable_fields` to `FieldMap`, update `# Invariant (Compositional Checks Only)` at [`validation.rs#L153-L164`](../../crates/emulator-database/src/database/validation.rs#L153-L164) to record that `stage_write` skips full-doc re-validation for both non-transform and transformed writes, and migrate unit tests.
*   [`crates/emulator-database/src/database/collection.rs`](../../crates/emulator-database/src/database/collection.rs): Migrate `DocumentMeta::from_imported_version` test call onto `FieldMap`.
*   [`crates/emulator-database/src/database/query.rs`](../../crates/emulator-database/src/database/query.rs): Update [`evaluate_find_nearest_candidate`](../../crates/emulator-database/src/database/query.rs#L1361-L1365) (`fields: &FieldMap`), and fix two pre-existing broken `[DocumentMask]` intra-doc links at [`query.rs#L106`](../../crates/emulator-database/src/database/query.rs#L106) and [`#L271`](../../crates/emulator-database/src/database/query.rs#L271) to resolve to `googleapis::google::firestore::v1::DocumentMask` for `-D warnings` doc checks.
*   [`crates/emulator-database/src/database/query/filter.rs`](../../crates/emulator-database/src/database/query/filter.rs): Migrate unit-test `StoredDocumentVersion` literals to `FieldMap`.
*   [`crates/emulator-database/src/database/query/tests.rs`](../../crates/emulator-database/src/database/query/tests.rs): Migrate query test fixtures to `FieldMap`.
*   [`crates/emulator-database/src/database/transaction/registry.rs`](../../crates/emulator-database/src/database/transaction/registry.rs): Migrate transaction unit-test `Document` fixture to `FieldMap`.
*   [`crates/emulator-database/src/database/pipeline/mod.rs`](../../crates/emulator-database/src/database/pipeline/mod.rs): Update `single_map_stage` / `parse_projection_paths` signatures and test fixtures to `FieldMap`.
*   [`crates/emulator-database/src/database/pipeline/aggregate.rs`](../../crates/emulator-database/src/database/pipeline/aggregate.rs): Construct `result_fields` and test `Document`s with `FieldMap`.
*   [`crates/emulator-database/src/database/pipeline/distinct.rs`](../../crates/emulator-database/src/database/pipeline/distinct.rs): Construct `result_fields` with `FieldMap::new()` (retaining the bare `result_fields.insert(...)` expression statement so `let_underscore_drop` does not trigger), and migrate `mod tests` helper `fn doc()` ([`distinct.rs#L67-L74`](../../crates/emulator-database/src/database/pipeline/distinct.rs#L67-L74)) from `HashMap::new()` to `FieldMap::new()`.
*   [`crates/emulator-database/src/database/pipeline/function.rs`](../../crates/emulator-database/src/database/pipeline/function.rs): Update pipeline function test `Document` fixtures to `FieldMap`.
*   [`crates/emulator-database/src/database/pipeline/limit.rs`](../../crates/emulator-database/src/database/pipeline/limit.rs): Update pipeline limit test `Document` fixtures to `FieldMap`.
*   [`crates/emulator-database/src/database/pipeline/offset.rs`](../../crates/emulator-database/src/database/pipeline/offset.rs): Update pipeline offset test `Document` fixtures to `FieldMap`.
*   [`crates/emulator-database/src/database/pipeline/remove_fields.rs`](../../crates/emulator-database/src/database/pipeline/remove_fields.rs): Switch `path.delete_value(&mut doc.fields)` to discard-safe `let _ = path.delete(&mut doc.fields)`.
*   [`crates/emulator-database/src/database/pipeline/select.rs`](../../crates/emulator-database/src/database/pipeline/select.rs): Construct `selected_fields` with `FieldMap::new()`.
*   [`crates/emulator-database/src/snapshot/codec.rs`](../../crates/emulator-database/src/snapshot/codec.rs): Pass `&FieldMap` directly through snapshot export/import helpers without conversion.
*   [`crates/emulator-database/src/snapshot/codec/tests.rs`](../../crates/emulator-database/src/snapshot/codec/tests.rs): Migrate `encode_single_db_bytes`, `all_eleven_value_types_fields`, `expected_fields`, `arb_doc_fields()`, and vector field-map fixtures (`f_1d`, `f_1536d`, `f_special`) to `FieldMap` while verifying unmodified `GOLDEN_V1_SNAPSHOT` byte parity.
*   [`crates/emulator-database/src/listener/tests.rs`](../../crates/emulator-database/src/listener/tests.rs): Migrate listener unit-test `Document` literals to `FieldMap`.
*   [`crates/emulator-database/src/project/tests.rs`](../../crates/emulator-database/src/project/tests.rs): Migrate project unit-test `Document` literals to `FieldMap`.

---

#### PR 3b — Phase 4: Workspace Consumers (`emulator-grpc`, `emulator-http`, `emulator-tests`, `emulator-bench`)

##### 45. [`crates/emulator-grpc/src/lib.rs`](../../crates/emulator-grpc/src/lib.rs) (Modify)

*   **Type / Scope:** gRPC Service Unit Test
*   **Proposed Changes:** Update inline test `Document.fields` literal from `HashMap::new()` to `FieldMap::new()` (production gRPC handlers require zero changes because `Document` keeps its path).

##### 46. [`crates/emulator-http/src/routes/projects/documents.rs`](../../crates/emulator-http/src/routes/projects/documents.rs) (Modify)

*   **Type / Scope:** REST ProtoJSON Document Write Route
*   **Proposed Changes:** Change `DocumentWriteBody.fields` to `Option<FieldMap>` (preserving `#[serde(deny_unknown_fields)]`) and return `(String, FieldMap)` from `parse_document_write_body`.

##### 47. [`crates/emulator-http/tests/admin_api.rs`](../../crates/emulator-http/tests/admin_api.rs) (Modify)

*   **Type / Scope:** HTTP Admin API Integration Tests
*   **Proposed Changes:** Migrate four inline `Document { fields: ... }` test literals from `HashMap::from` to `FieldMap::from`.

##### 48–53. [`crates/emulator-tests`](../../crates/emulator-tests) Harness & Black-Box Suites (Modify — 6 files)

*   [`crates/emulator-tests/src/harness/builders.rs`](../../crates/emulator-tests/src/harness/builders.rs): Accept `impl Into<FieldMap>` on `WriteBatchSpec::{put, update_with}`, `TxnClient::put`, `PipelineSpec::{select, add_fields, distinct}`, and `PipelineSpec::aggregate`'s `aggs` parameter (keeping `group_by: Option<HashMap<String, Value>>` so `None` callers avoid turbofish annotations, and leaving `suites/aggregation.rs`, `suites/pipelines.rs`, and `suites/vector_search/pipelines.rs` untouched).
*   [`crates/emulator-tests/src/harness/client.rs`](../../crates/emulator-tests/src/harness/client.rs): Change `TestDb::{put, create, update}` `fields` parameters to `impl Into<FieldMap>`.
*   [`crates/emulator-tests/src/harness/matchers.rs`](../../crates/emulator-tests/src/harness/matchers.rs): Change `assert_doc_wire_eq` and `assert_doc_semantic_eq` `expected_fields` parameters to `&FieldMap`.
*   [`crates/emulator-tests/src/harness/proptest_support.rs`](../../crates/emulator-tests/src/harness/proptest_support.rs): Generate arbitrary `FieldMap`s in `proptest` document strategies.
*   [`crates/emulator-tests/src/suites/snapshot.rs`](../../crates/emulator-tests/src/suites/snapshot.rs): Migrate `all_eleven_value_types_fields() -> FieldMap` (`L72`), pass owned `FieldMap::new()` to `src.put` at `L136`, and pass `&FieldMap::new()` to `assert_doc_wire_eq` at `L200`.
*   [`crates/emulator-tests/src/suites/usage_summary.rs`](../../crates/emulator-tests/src/suites/usage_summary.rs): Update `upsert_write` to `impl Into<FieldMap>`, migrate inline `Document.fields` literals, and update [`e2e_pointer_dedup_deep_cloned_headroom_template_folding_and_privacy`](../../crates/emulator-tests/src/suites/usage_summary.rs#L1695-L1706) assertions to `unchanged_deep_cloned_logical_bytes == 0` and `compared_deep_cloned_logical_bytes == 2 * expected_counter_bytes`.

##### 54. [`crates/emulator-bench/src/fixtures.rs`](../../crates/emulator-bench/src/fixtures.rs) (Modify — PR 3b)

*   **Type / Scope:** Benchmark Fixture Builder
*   **Proposed Changes:** Change `update_write` to accept `fields: impl Into<FieldMap>` so all 28 benchmark scenarios construct `.extern_path` `Document` values directly.

---

#### PR 3b — Phase 5: Live Blueprints and Historical Design Spec Synchronization

##### 55–64. Live Crate & Subsystem `README.md` Blueprints (Modify — 10 files)

*   [`README.md`](../../README.md): Update `Subdirectories & System Boundaries` (add `mvcc-structural-sharing.md` to `docs/designs/`, note `FieldMap` and `.extern_path` `Document` on `crates`) and `Global Invariants` (`usage_summary` `PairState` accounting).
*   [`crates/README.md`](../../crates/README.md): Update `googleapis` summary to include `FieldMap` and `.extern_path` `Document`.
*   [`crates/googleapis/README.md`](../../crates/googleapis/README.md): Document `field_map.rs`, `document.rs`, `16 B` `MapValue`, and `40 B` `Value`.
*   [`crates/googleapis/src/README.md`](../../crates/googleapis/src/README.md): Document `FieldMap` two-tier invariants, `ReinsertOnDrop`, iterative `Drop`, `dedup_against`, `.extern_path` `Document`, and `MapValue` compaction (`MapValue == 16 B`, `Value == 40 B`).
*   [`crates/emulator-database/src/README.md`](../../crates/emulator-database/src/README.md): Document `usage_summary.rs` single-pass `PairState` sharing accounting and mathematical invariants on `schemaVersion: 1`.
*   [`crates/emulator-database/src/database/README.md`](../../crates/emulator-database/src/database/README.md): Document `StoredDocumentVersion.fields: FieldMap`, `O(1)` `to_document()` / `project_fields()`, `FieldPath` CoW rules (`descend_map_mut`, `delete`), `apply_updates` by-value drop scoping, and `stage_stored_version` `dedup_against`.
*   [`crates/emulator-database/src/database/pipeline/README.md`](../../crates/emulator-database/src/database/pipeline/README.md): Document `FieldMap` on pipeline rows, `remove_fields` using `FieldPath::delete`, and `O(1)` collection-scan field-map clones.
*   [`crates/emulator-database/src/snapshot/README.md`](../../crates/emulator-database/src/snapshot/README.md): Document manual `prost::Message` on `DocumentRecord` delegating tag `2` to `FieldMap`.
*   [`crates/emulator-http/src/routes/README.md`](../../crates/emulator-http/src/routes/README.md): Document `DocumentWriteBody.fields: Option<FieldMap>` and `usage-summary` `schemaVersion: 1` `PairState` semantics.
*   [`crates/emulator-tests/src/README.md`](../../crates/emulator-tests/src/README.md): Document `FieldMap` test harness builders/matchers and updated `usage_summary` assertions.

##### 65–70. Historical Design Specs & Final Status Update (Modify — 6 files)

*   [`docs/designs/compact-vector-memory.md`](./compact-vector-memory.md): Add top-level note recording PR 3b `MapValueInner::Fields(FieldMap)`, `MapValue == 16 B`, and `Value == 40 B`.
*   [`docs/designs/empirical-workload-benchmarks.md`](./empirical-workload-benchmarks.md): Update Track 1b + Track 2 status to Implemented linking `./mvcc-structural-sharing.md`.
*   [`docs/designs/emulator-live-usage-summary.md`](./emulator-live-usage-summary.md): Add top-level note recording `PairState` arbitrary-depth pointer sharing and the four `AdjacentVersionComparisons` invariants on `schemaVersion: 1`.
*   [`docs/designs/value-partial-eq.md`](./value-partial-eq.md): Add top-level note recording `FieldMap::eq` / `cmp_semantic` `Arc::ptr_eq` reflexivity short-circuit and `dedup_against` bit-exact `storage_eq`.
*   [`docs/designs/emulator-benchmarking-suite.md`](./emulator-benchmarking-suite.md): Add top-level note linking PR 3b results in `./mvcc-structural-sharing.md`.
*   [`docs/designs/mvcc-structural-sharing.md`](./mvcc-structural-sharing.md): On PR 3b completion, set `Status: Implemented` and `Date: 2026-12-16`, align factual details and verification results (`just` CI gate and 5-file mutation testing), and record final 28-scenario macOS Balanced `just bench-compare pr3a_base pr3b_head` results (later confirmed on native `linux/aarch64` `jemalloc`; the external multi-service application seeding check remains an operational check).

---

### Verification Plan

*   **Compilation & Build (Sandboxed First):**
    *   PR 3a & PR 3b: `cargo build --workspace --all-targets`, `cargo build --no-default-features`, and `cargo check -p emulator-bench --no-default-features --bin bench-report` (verifying `--no-default-features` isolation).
*   **Static Analysis & Linting:**
    *   `just fmt-check` (`cargo +nightly fmt --all --check`) and `just lint` (`just clippy` with `-D warnings`, `just sdk-lint`, `just ui-check`), confirming zero warnings under [`crates/googleapis/Cargo.toml`](../../crates/googleapis/Cargo.toml#L40-L58), crate-root `#![forbid(non_ascii_idents)]` at [`crates/googleapis/src/lib.rs`](../../crates/googleapis/src/lib.rs#L1) (with generated-proto rustdoc allows scoped inside private `mod generated`), and the module-level workspace-parity lint headers (`#![forbid(unsafe_code, explicit_outlives_requirements)]` plus all nine `#![warn(...)]` lints, including `unreachable_pub` on re-exported iterators) on `field_map.rs` and `document.rs` with zero `unsafe`.
*   **Unit, Property, and Mutation Testing:**
    *   PR 3a: `cargo test -p emulator-bench --test smoke` (all `28` scenarios + `pre_intern_ids_covers_all_scenarios_and_modes` + report comparison tests).
    *   PR 3b: `just test` (workspace `nextest` default + `--no-default-features` + doctests) and `NEXTEST_PROFILE=ci PROPTEST_CASES=128 just test`, specifically exercising:
        *   `field_map.rs`: `Small` / `Large` tier promotion (`> 32`) & demotion hysteresis (`<= 16`), canonical empty `None`, duplicate last-wins across all constructors/codecs, `Large::with_value_mut` panic unwind (`ReinsertOnDrop`), 5,000-level pure-map and alternating `Map -> Array -> Map` iterative `Drop` on a 512 KiB stack, semantic vs. bit-exact `storage_eq` (`1` vs. `1.0`, `-0.0` vs. `+0.0`, `NaN`), and `dedup_against` (depth `< 64`, depth `>= 64`, `strong_count > 1`, same-length disjoint keys, `MapValue::Vector`).
        *   `document.rs` & `ser/tests.rs`: protobuf wire round-trips, empty keys, duplicate keys, repeated timestamps, unknown tags, error attribution, and ProtoJSON contracts (`Document.name`, `Document.fields`, `MapValue::Fields`, `DocumentWriteBody`).
        *   `field_path.rs`, `document.rs`, `commit.rs`, `projection.rs`: pointer sharing (`Arc::ptr_eq` / `FieldMap::ptr_eq`) on partial updates, `set()` overwrites, reads, and projections; no detach on missing deletes or no-op updates; same-batch revert cancellation.
        *   `snapshot/codec/tests.rs`: bit-exact `GOLDEN_V1_SNAPSHOT` parity.
        *   `usage_summary.rs` & `emulator-tests::suites::usage_summary`: `schemaVersion: 1`, `unchangedDeepClonedLogicalBytes == 0` on shared fields, `> 0` on unshared fields, mutated nested maps, `pointer_span_dedup_historical_to_live_distinct_and_cross_template` (`4` spans via `maybe_add_version` + dedicated `3`-span `set()`-dedup test), `adjacent_comparisons_deep_cloned_headroom_deep_nesting_and_tombstones` (`550`-level `PairState::Paired` via `maybe_add_version` + `550`-level `SharedAncestor` via `update_doc(..., None)`), `e2e_pointer_dedup_deep_cloned_headroom_template_folding_and_privacy` (`unchanged_deep_cloned_logical_bytes == 0` and `compared_deep_cloned_logical_bytes == 2 * expected_counter_bytes`), and all four mathematical invariants.
    *   Per-file mutation testing on the five core modified files run natively via `just mutants <crate> <file> --jobs 4` (following PR #336's 7-crate `test_package` fix in [`.cargo/mutants.toml`](../../.cargo/mutants.toml#L11-L19) and [`justfile`](../../justfile#L91-L93)) with the following observed results:
        *   `crates/googleapis/src/field_map.rs`: `200/206` viable caught (`6` missed are `check_invariants` / `debug_assert_invariants`; `23` unviable, `0` timeout; full `229`-mutant crate-scoped pass caught `199/206` with `with_value_mut` `Small` caught in the targeted `emulator-database` pass and `dedup_against_depth` `14/14` caught).
        *   `crates/googleapis/src/document.rs`: `16/16` viable caught (`0` missed, `0` timeout, `0` unviable).
        *   `crates/emulator-database/src/database/field_path.rs`: `54/54` viable caught (`0` missed, `0` timeout, `8` unviable).
        *   `crates/emulator-database/src/database/commit.rs`: `50/54` viable caught (`4` pre-existing missed, `0` timeout, `21` unviable).
        *   `crates/emulator-database/src/usage_summary.rs`: `57/63` viable caught (`6` missed: `CancelOnDrop::disarm`, two output-equivalent `O(1)` `ptr_eq` fast paths, and `3` pre-existing `scan_databases_blocking` branches; `0` timeout, `3` unviable).
*   **Cloud Firestore Conformance & Full CI Gate (Loopback TCP Outside Sandbox):**
    *   Verified after the PR #335 review fixes: after building inside the sandbox (`cargo build --no-default-features`), the full `just` CI gate passed (`fmt-check`, `lint`, `test`: `782` default / `530` `--no-default-features` / `8` doctests, `ui-test`: `84/84`, `sdk-test`: `1,705+3` passed), plus `NEXTEST_PROFILE=ci PROPTEST_CASES=128 cargo nextest run -p googleapis -p emulator-database` (`400` passed) and `mvcc` DHAT memory check (`+0.00%` delta on all 9 scenarios vs. `pr3b_head`).
*   **Benchmarks & Live Multi-Service Validation:**
    *   PR 3a: Captured 28-scenario Balanced baseline `pr3a_base` (`f4cec89`) via `just bench-save pr3a_base`.
    *   PR 3b: Captured Balanced results `pr3b_head` (`2cf9f6b`) via `just bench-save pr3b_head` and verified `just bench-compare pr3a_base pr3b_head` on `macos/aarch64` (`system` allocator, `rustc 1.100.1`), meeting all Suite 1 and sibling-suite bounds in [Non-Functional Requirements](#non-functional-requirements) with `22 faster / 6 ~noise / 0 slower` and `residual_bytes <= 492 B` across all 28 scenarios (see [Final Verified 28-Scenario Balanced Results](#final-verified-28-scenario-balanced-results-pr3a_base-f4cec89-vs-pr3b_head-2cf9f6b)).
    *   Follow-up operational checks remaining outside this PR branch: the external multi-service application seeding check capturing paired before/after `GET /emulator/v1/usage-summary` (`unchangedDeepClonedLogicalBytes`, `comparedDeepClonedLogicalBytes`, `livePayload`, `allVersionsPayload`), external OS RSS (`ps`), and total seed duration. (Native `linux/aarch64` `jemalloc` 28-scenario Balanced confirmation is completed: `18 faster / 10 ~noise / 0 slower`, `0` heap regressions, max `residual_bytes = 172 B`.)

--------------------------------------------------------------------------------

<!-- Provenance: Indicates initial structural drafting via EGM. -->

*Drafted with EGM*
