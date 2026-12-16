# Compact In-Memory Vector Representation via Encapsulated `MapValue`

*   **Author:** Paco van der Linden (@pavadeli)
*   **Status:** Implemented
*   **Date:** 2026-11-30

--------------------------------------------------------------------------------

> [!NOTE]
> Follow-up PR 2 ([Track 1a](./empirical-workload-benchmarks.md#prioritized-optimization-tracks)) boxed `ValueType::FunctionValue` (`Box<Function>`) in [`crates/googleapis/build.rs`](../../crates/googleapis/build.rs) via `.boxed(".google.firestore.v1.Value.value_type.function_value")`, shrinking 64-bit `size_of::<Value>()` from `96` bytes to `56` bytes while keeping `MapValue` inline at `48` bytes (without boxing `MapValueInner::Fields`) and `PipelineValue` unboxed. The shorter `.google.firestore.v1.Value.function_value` path in [Alternative B](#alternative-b-boxing-cold-valuetype-variants-functionvalue-first-without-vectorarcf64) and [Future Improvements](#future-improvements) omits the `.value_type` oneof segment and is silently ignored by `prost-build 0.14.6`; see [`empirical-workload-benchmarks.md`](./empirical-workload-benchmarks.md#prioritized-optimization-tracks) for PR 3's open candidate space.

> [!NOTE]
> Follow-up PR 3b ([`mvcc-structural-sharing.md`](./mvcc-structural-sharing.md)) replaces `MapValueInner::Fields(HashMap<String, Value>)` with copy-on-write `MapValueInner::Fields(FieldMap)` (alongside `.extern_path` [`Document`](../../crates/googleapis/src/document.rs) and `StoredDocumentVersion.fields: FieldMap`), shrinking 64-bit `size_of::<MapValue>()` from `48` bytes to `16` bytes (`FieldMap`'s `Option<Arc<FieldMapData>>` `NonNull` niche packs `MapValueInner`'s discriminant into `Vector(Arc<[f64]>)`) and `size_of::<Value>()` from `56` bytes to `40` bytes.

## Overview

`rust-firestore-emulator` stores all Firestore document fields, query operands, [`DatabaseEvent`](../../crates/emulator-database/src/database/event.rs) versions, transient listener `Document` payloads, and pipeline rows in memory using `googleapis::google::firestore::v1::Value` ([`crates/googleapis`](../../crates/googleapis)), consumed by [`crates/emulator-database`](../../crates/emulator-database), [`crates/emulator-grpc`](../../crates/emulator-grpc), [`crates/emulator-http`](../../crates/emulator-http), and `.fsemu` v1 snapshots ([`crates/emulator-database/src/snapshot`](../../crates/emulator-database/src/snapshot)).

Firestore represents a `VectorValue` (`1..=2,048` non-`NaN` `f64` coordinates) on the wire as a two-key `MapValue` holding `"__type__": "__vector__"` and `"value": ArrayValue { values: Vec<Value> }`. Measured on 64-bit `rustc 1.90.0` at pre-optimization baseline commit `5d05b8f`, `std::mem::size_of::<Value>()` is `96` bytes (`12×` the size of an `8`-byte `f64`). Wrapping each coordinate in a `96`-byte `Value` inflates a `1,536`-dimension vector to `144.00 KiB` at exact length (`192.00 KiB` after `prost` `Vec::push` growth, with `383.6 KiB` of cumulative decode churn) versus `12.00 KiB` of raw coordinates. It also forces deep copies of every coordinate on MVCC partial updates and Enterprise pipeline scans, alongside `96`-byte strided reads during `findNearest` distance evaluation.

This design specifies PR 1 of a three-PR memory optimization sequence. It replaces the `prost-build`-generated `google.firestore.v1.MapValue` struct in `crates/googleapis` via `.extern_path` with an encapsulated `MapValue` holding either inline `Fields(HashMap<String, Value>)` (invariant: never a valid vector) or `Vector(Arc<[f64]>)` (`12.02 KiB` for `1,536` dimensions, `1.0013×` raw coordinate bytes) while keeping `size_of::<MapValue>() == 48` bytes and `size_of::<Value>() == 96` bytes. Custom protobuf and ProtoJSON codecs encode from `&[f64]`; the protobuf decoder streams canonical Order-1 vectors (`"__type__"` before `"value"`) via `Vec<f64>` into `Arc<[f64]>` without materializing `Vec<Value>`, while ProtoJSON deserialization compacts valid vectors via `MapValue::from`. `crates/emulator-database` computes vector distances over contiguous `&[f64]` slices. Preserving the public type path `googleapis::google::firestore::v1::MapValue` maintains compatibility across `emulator-grpc`, `emulator-http`, `.fsemu` v1 snapshots, and `emulator-bench` without introducing a separate internal `StoredValue` AST.

## The Problem

Storing Firestore `VectorValue` payloads as uncompacted `MapValue` / `Vec<Value>` trees creates four issues across memory footprint and CPU cost:

1.  **12× to 16× Per-Vector Heap Inflation:**
    *   Every coordinate inside `ArrayValue.values: Vec<Value>` ([`crates/googleapis/src/vector_ext.rs`](../../crates/googleapis/src/vector_ext.rs)) occupies `96` bytes (`88` bytes of unused wrapper overhead per `8`-byte `f64`).
    *   A `1,536`-dimension vector contains `12.00 KiB` (`12,288` bytes) of `f64` data, yet retains `144.00 KiB` (`12×`) at exact capacity and `192.00 KiB` (`16×`) when decoded by `prost` `Vec::push` (whose power-of-two capacity doubles to `2,048` slots). A `2,048`-dimension vector contains `16.00 KiB` of coordinates and retains `192.00 KiB` (`12×`).
    *   Across `1,000` `1,536`-dimension documents (the Balanced full-dataset scale of `vectors/find_nearest_cosine/*`, `vectors/find_nearest_dot_product/standard`, and `vectors/find_nearest_pipeline/enterprise` in [`crates/emulator-bench/src/catalog.rs`](../../crates/emulator-bench/src/catalog.rs); see [`emulator-benchmarking-suite.md`](./emulator-benchmarking-suite.md)), `Vec<Value>` buffers alone retain `187.5 MiB` for `11.7 MiB` of coordinate payloads.
2.  **Decode Allocation Churn and Peak-RAM Spikes on Writes and Queries:**
    *   Decoding one `1,536`-dimension vector via `prost`'s default `Vec::push` reallocates through 10 growth steps (`4..=2,048` = `4,092` `Value` slots), generating `383.6 KiB` of cumulative heap allocation churn and a `192.00 KiB` peak buffer per decoded vector.
    *   In `vectors/storage_partial_update/standard` (where `seed()` runs inside `DhatScope::Retention`, measuring both seed allocations and steady-state retained heap), decoding `100` `1,536`-dimension seed documents produces `37.46 MiB` of decode churn. On every `RunQuery` `findNearest` request, decoding the `1,536`-dimension query vector incurs `383.6 KiB` of churn and `192.00 KiB` of transient peak heap before [`extract_vector_coords`](../../crates/emulator-database/src/database/vector.rs#L77-L99) copies it into a `12.00 KiB` `Vec<f64>`.
3.  **MVCC Copy Amplification and Upfront Pipeline Cloning:**
    *   [`apply_updates`](../../crates/emulator-database/src/database/commit.rs) clones the entire existing field map (`existing_fields.cloned()`) on every partial update (`update_mask`), and [`DocumentContents`](../../crates/emulator-database/src/database/document.rs) retains every committed version. Unlike `bytes_value` (reference-counted via `bytes::Bytes` in [`crates/googleapis/build.rs`](../../crates/googleapis/build.rs)), untouched vectors are deep-copied on every metadata change. In `vectors/storage_partial_update/standard` (`100` documents × `1,536` dimensions × `20` metadata updates = `21` retained versions per document), initial `prost` `Vec::push` decoding leaves `192.00 KiB` (`2,048`-slot capacity) per seed vector whereas `Vec::clone()` in `existing_fields.cloned()` allocates exact `144.00 KiB` length (`1,536` slots), retaining `300.0 MiB` (`100 × 192.00 KiB + 2,000 × 144.00 KiB`) in `Vec<Value>` buffers alone for `1.17 MiB` of unique embeddings.
    *   In Enterprise `ExecutePipeline` (`vectors/find_nearest_pipeline/enterprise`), [`crates/emulator-database/src/database/pipeline/collection.rs`](../../crates/emulator-database/src/database/pipeline/collection.rs) materializes all `1,000` source documents into `Vec<Document>` upfront, deep-copying `140.6 MiB` of vector buffers (`1,000 × 144.00 KiB` exact-length clones from `StoredDocumentVersion::to_document()`, compared with `187.5 MiB` when `2,048`-slot `192.00 KiB` decode capacities are retained in storage) on every query before ranking. Every read (`StoredDocumentVersion::to_document()`), projection, and listener delivery deep-copies every returned vector again.
4.  **Strided Distance Scans, Redundant Passes, and Repeated Map Classification:**
    *   Every `is_vector()`, `Ord` rank lookup, `PartialEq` comparison, and write validation re-runs `classify_vector_map` (`HashMap` lookups on `"__type__"` and `"value"` plus per-element type checks), while [`Value::storage_eq`](../../crates/googleapis/src/value_ext.rs#L217-L265) and [`Value::fields_storage_eq`](../../crates/googleapis/src/value_ext.rs#L267-L271) traverse `HashMap` lookups and nested `Vec<Value>` arrays element by element.
    *   During `findNearest` ([`crates/emulator-database/src/database/query.rs`](../../crates/emulator-database/src/database/query.rs), [`crates/emulator-database/src/database/vector.rs`](../../crates/emulator-database/src/database/vector.rs)), Standard Edition Cosine executes four per-candidate scans over `96`-byte strided `Value` slots (`144.00 KiB` touched per `1,536`-dimension candidate instead of `12.00 KiB` contiguous `f64`s—`classify_vector_map` coordinate unpacking, a pre-check candidate finiteness pass, `has_zero_norm` on the candidate, and `compute_distance`) alongside a redundant per-candidate `has_zero_norm` scan over the already-contiguous `Vec<f64>` query vector ([`vector-search.md`](./vector-search.md)).

## Goals

*   **Store Valid Vectors Near Their Raw Byte Limit Without Growing `Value`:** Represent every valid `1..=2,048`-dimension non-`NaN` `VectorValue` as a single `Arc<[f64]>` allocation (`8 * D + 16` bytes: `12.02 KiB` for `1,536` dimensions, `16.02 KiB` for `2,048` dimensions) inside an encapsulated `MapValue`, maintaining 64-bit `size_of::<MapValue>() == 48` B and `size_of::<Value>() == 96` B without adding heap allocations to regular maps.
*   **Make Vector Cloning `O(1)` Across Storage, Queries, Listeners, and Pipelines:** Share reference-counted coordinates across MVCC partial updates ([`commit.rs`](../../crates/emulator-database/src/database/commit.rs)), document reads ([`document.rs`](../../crates/emulator-database/src/database/document.rs)), projections ([`projection.rs`](../../crates/emulator-database/src/database/projection.rs)), listeners ([`listener.rs`](../../crates/emulator-database/src/listener.rs)), `FindNearest` query plans ([`query/find_nearest.rs`](../../crates/emulator-database/src/database/query/find_nearest.rs)), and Enterprise pipeline collection scans ([`pipeline/collection.rs`](../../crates/emulator-database/src/database/pipeline/collection.rs)) without changing top-level document storage types or introducing a separate AST.
*   **Eliminate `Vec<Value>` Materialization on Protobuf Wire, REST ProtoJSON, and `.fsemu` v1 Paths:**
    *   Decode canonical Order-1 protobuf vectors directly into raw `f64` coordinates across arbitrary multi-chunk streams (`> 16 KiB` HTTP/2 frames) via `Vec<f64>`, falling back to `MapValue` compaction for Order-2 (`"value"` first), duplicate/extra entries, and invalid vectors.
    *   Compute protobuf encoded length in `O(1)` and stream canonical Order-1 gRPC wire bytes and `.fsemu` v1 frames directly from contiguous coordinates (unlike baseline `5d05b8f`, where `HashMap`-backed vectors—including client vectors built by [`Value::vector`](../../crates/googleapis/src/vector_ext.rs#L86-L95) in [`fixtures.rs`](../../crates/emulator-bench/src/fixtures.rs#L743-L830) as well as server gRPC responses and `.fsemu` exports—emitted ~50% Order-2 protobuf payloads), while streaming REST ProtoJSON directly from `&[f64]` with deterministic sorted keys (preserving `{"fields":{}}` for empty maps).
*   **Enforce Representation Invariants at the Type Boundary and Speed Up Distance Evaluation:**
    *   Encapsulate `MapValue` so regular-map storage can never hold a valid vector across constructors, field-path mutations, protobuf decoding, or ProtoJSON deserialization, making vector classification and `Ord` rank lookups `O(1)` and avoiding element-by-element equality walks on shared clones.
    *   Evaluate distances over contiguous `f64` slices, rely on parse-time query validation to eliminate per-candidate `has_zero_norm` re-scans, fuse Standard Edition candidate finiteness and Cosine math into a single pass, and preserve left-to-right IEEE-754 summation order, all six `VectorFormatError` diagnostics and precedence rules, and Standard-Edition `NaN` operand semantics.
*   **Preserve Existing Cloud Firestore, Wire, and Snapshot Conformance:** Pass the full CI gate (`just`: `fmt-check`, `lint`, `test`, `ui-test`, and `sdk-test` across Standard and Enterprise editions; see [`vector-search.md`](./vector-search.md)), alongside targeted mutation triage and unit, property, black-box gRPC wire, and `.fsemu` v1 codec suites covering Order-2, multi-chunk framing, malformed inputs, recursion depth parity, and all six `VectorFormatError` variants.
*   **Achieve Suite 2 Memory and Latency Gains Without Regressing Sibling Benchmark Suites:** Across all 21 scenarios in `just bench-compare` against baseline commit `5d05b8f`, reduce Retained RAM on `vectors/storage_partial_update/standard` and Peak RAM, Alloc Churn, and latency across Suite 2 (`vectors`) while meeting the per-suite bounds in [Non-Functional Requirements](#non-functional-requirements).
*   **Synchronize Affected Documentation:** Correct stale `104 B` `size_of::<Value>()` figures and add top-level supersession notes to the four affected historical design specs ([`emulator-benchmarking-suite.md`](./emulator-benchmarking-suite.md), [`vector-search.md`](./vector-search.md), [`value-partial-eq.md`](./value-partial-eq.md), and [`structured-query-filters-and-validation.md`](./structured-query-filters-and-validation.md)), and update the five affected crate/subsystem `README.md` files ([`crates/googleapis/README.md`](../../crates/googleapis/README.md), [`crates/googleapis/src/README.md`](../../crates/googleapis/src/README.md), [`crates/emulator-database/src/database/README.md`](../../crates/emulator-database/src/database/README.md), [`crates/emulator-database/src/database/query/README.md`](../../crates/emulator-database/src/database/query/README.md), and [`crates/emulator-database/src/database/pipeline/README.md`](../../crates/emulator-database/src/database/pipeline/README.md)).

## Non-Goals

*   **Separate Internal `StoredValue` AST in `crates/emulator-database`:** Retaining `googleapis::google::firestore::v1::Value` as the shared representation avoids recursive conversion overhead across gRPC, REST, and `.fsemu` boundaries.
*   **Boxing Cold Variants (`FunctionValue`) or `MapValue::Fields` (`PR 2` / `PR 3`):** Keeping `FunctionValue` inline in PR 1 (see [Technical Plan § 2](#2-encapsulated-mapvalue-representation-memory-layout-and-buildrs-integration) and [Alternative B](#alternative-b-boxing-cold-valuetype-variants-functionvalue-first-without-vectorarcf64)) and keeping `Fields` inline rather than boxed (see [Alternative D](#alternative-d-boxing-mapvaluefields-24-b-or-16-b-in-pr-1)) isolates PR 1's vector gains and adds zero allocations on regular maps.
*   **Broad MVCC Structural Sharing on Top-Level Document Fields (Follow-Up PR 3):** `StoredDocumentVersion.fields` and `Document.fields` remain `HashMap<String, Value>` in PR 1; copy-on-write or per-field sharing for non-vector fields belongs to PR 3.
*   **Re-Associative SIMD Distance Reductions:** Reordering floating-point sums changes IEEE-754 ULP rounding relative to production Cloud Firestore and is out of scope.
*   **Adding a 22nd Scenario to `crates/emulator-bench`:** Keeping the 21-scenario catalog unchanged preserves direct 21-scenario comparisons against baseline commit `5d05b8f`; Order-2 and multi-chunk wire paths are verified through dedicated unit, property, black-box wire, and `.fsemu` tests.

## Open Questions

*   None.

## Critical User Journeys (CUJs)

### CUJ 1: High-Churn Partial Metadata Updates on Documents Storing Vector Embeddings

*   **Given:** A running emulator storing `100` documents with `1,536`-dimension `VectorValue` embeddings alongside mutable metadata fields (such as `vectors/storage_partial_update/standard` or a local multi-service application updating document statuses).
*   **When:** Clients execute `20` partial `Commit` updates (`update_mask`) modifying only non-vector fields while leaving the embedding field untouched.
*   **Then:**
    *   All `21` retained MVCC versions share each document's compact embedding without copying vector buffers (`~1.17 MiB` of retained vector payload RAM instead of `~300.0 MiB` in `Vec<Value>` buffers); commit no-op detection (bit-level `fields_storage_eq` comparison) still detects metadata changes and advances `update_time`.
    *   REST point/`read_time` reads emit ProtoJSON byte-identical to baseline `5d05b8f` (via sorted map keys), while gRPC responses and `.fsemu` v1 binary snapshot exports emit deterministic canonical Order-1 wire bytes decoding to storage-equal values.

### CUJ 2: Vector Similarity Search via gRPC `RunQuery` and Enterprise `ExecutePipeline`

*   **Given:** A collection of `1,000` documents with `768`- or `1,536`-dimension embeddings across Standard and Enterprise editions (`findNearest` with Cosine, Euclidean + prefilter, `DOT_PRODUCT`, and Enterprise `ExecutePipeline` with `> 1 MiB` multi-frame responses).
*   **When:** A client sends a `RunQuery` or `ExecutePipeline` request whose query vector arrives in a single buffer or across split HTTP/2 `DATA` frames (`> 16 KiB`), with map keys in either Order-1 (`"__type__"` first) or Order-2 (`"value"` first).
*   **Then:**
    *   Order-1 wire streams decode directly into compact coordinates without materializing `96`-byte per-coordinate object trees, while Order-2 wire streams compact into the same shared representation prior to query validation and planning.
    *   Enterprise `ExecutePipeline` scans share stored embeddings without deep-copying vector payloads, distance evaluation matches Cloud Firestore's left-to-right IEEE-754 summation order and zero-norm/`NaN` semantics, and query responses stream directly from compact coordinates.

### CUJ 3: Client Validation, Field-Path Edits, REST ProtoJSON, and `.fsemu` v1 Snapshots

*   **Given:** Clients interacting via gRPC, REST ProtoJSON (including the Web UI), or `.fsemu` v1 import/export with regular maps, empty maps (`{"fields":{}}`), valid vectors containing `-0.0` or `±Infinity`, and invalid `__vector__` maps across all six error classes (missing/non-array `"value"`, empty `[]`, `> 2,048` dimensions, `NaN` elements, non-double elements, and extraneous keys).
*   **When:** Clients write documents, apply document updates/transforms over `FieldPath`s, run filter/order comparisons (`Ord` / `PartialEq`), or export and re-import `.fsemu` v1 snapshots (including legacy Order-2 snapshots).
*   **Then:**
    *   Document writes and `.fsemu` v1 imports continue rejecting all six invalid `__vector__` error classes while preserving Standard-Edition `NaN` query operand behavior, and valid vectors behave atomically as whole leaf values under field-path reads, deletes, writes, and transforms.
    *   Signed `-0.0` bits survive storage equality checks and ProtoJSON (`-0.0` numeric JSON, formatted as `"-0.0"` in the Web UI), empty maps serialize as `{"fields":{}}`, and `.fsemu` v1 snapshots round-trip with exact length-prefixed framing parity.

## Technical Plan (Architecture)

### 1. System Boundary and Data Flow

Replacing the generated `google.firestore.v1.MapValue` struct in `crates/googleapis` via `prost-build`'s `.extern_path` places the compact vector representation at the shared value layer used by every crate in the workspace. Neither `emulator-grpc`, `emulator-http`, `.fsemu` v1 snapshot orchestration, `document.rs`, `listener.rs`, `projection.rs`, `pipeline/collection.rs`, nor `emulator-bench` needs a separate internal AST or boundary conversion pass.

```text
  gRPC Protobuf (tonic/prost)       REST ProtoJSON (axum/serde)      .fsemu v1 Snapshots
        |                ^               |                ^               |              ^
   Order-1 stream    &[f64] wire    MapValueDe     &[f64] JSON      Order-1 stream   &[f64] wire
  / Order-2 fallback  (O(1) len)    + compact       (0 allocs)     / Order-2 fallback (exact len)
        v                |               v                |               v              |
  +------------------------------------------------------------------------------------------+
  | googleapis::google::firestore::v1::MapValue  (size_of == 48 B, Value == 96 B)            |
  |   MapValueInner::Fields(HashMap<String, Value>)  [never a valid vector]                  |
  |   MapValueInner::Vector(Arc<[f64]>)              [1..=2,048 non-NaN f64s]                |
  +------------------------------------------------------------------------------------------+
        |                                |                                 |
        | O(1) Arc::clone                | with_map_mut                    | &[f64] / Arc<[f64]>
        | across MVCC revisions          | + drop re-compaction            | contiguous slices
        v                                v                                 v
  DocumentContents /               FieldPath mutations              findNearest / ExecutePipeline
  commit.rs / listener.rs          (set, delete, transform)          (shared IEEE-754 math)
```

### 2. Encapsulated `MapValue` Representation, Memory Layout, and `build.rs` Integration

A new private module `crates/googleapis/src/map_value.rs` defines the encapsulated type:

```rust
#[derive(Clone)]
pub struct MapValue {
    inner: MapValueInner,
}

#[derive(Clone)]
enum MapValueInner {
    /// Regular map or malformed `__vector__` map.
    /// Invariant: `classify_vector_map(fields)` never returns `Valid`.
    Fields(HashMap<String, Value>),
    /// Valid Firestore VectorValue (`1..=2,048` non-`NaN` `f64` coordinates).
    Vector(Arc<[f64]>),
}
```

#### Representation Invariant

Every public constructor, mutation entry point, protobuf decoder, and ProtoJSON deserializer enforces two mutually exclusive states:

*   `MapValueInner::Vector(coords)` always has `(1..=2048).contains(&coords.len())` and zero `NaN` elements (`-0.0` and `±Infinity` are allowed).
*   `MapValueInner::Fields(fields)` never satisfies the valid-vector predicate. Regular maps and all six classes of invalid `__vector__` maps (`ExtraneousEntries`, `MissingValueArray`, `EmptyVector`, `TooManyDimensions`, `NonDoubleElement`, `NanElement`) remain in `Fields`.

#### Verified 64-Bit Memory Layout (`rustc 1.90.0`)

Direct `rustc 1.90.0` (`--edition=2024`) layout verification confirms that keeping `Fields` inline adds zero bytes to `MapValue` or `Value` and zero heap allocations on regular maps:

| Layout | `size_of::<MapValue>()` | `Option<MapValue>` | `Value` in PR 1 (`Function` inline) | `Value` in PR 2 (`Box<Function>`) | Extra Heap Alloc per Non-Empty Nested `MapValue` |
| :--- | :---: | :---: | :---: | :---: | :---: |
| Baseline (`5d05b8f`): `struct { fields: HashMap }` | `48 B` | `48 B` | `96 B` | `56 B` | `0` |
| Selected PR 1: inline `Fields(HashMap) \| Vector(Arc<[f64]>)` | `48 B` | `56 B` | `96 B` | `56 B` | `0` |
| Deferred PR 2/3 option: `Fields(Option<Box<HashMap>>) \| Vector` | `16 B` | `24 B` | `96 B` | `40 B` | `+1` (`48 B` `Box`) |
| Deferred PR 3 CoW path: `Fields(Option<Arc<HashMap>>) \| Vector` | `16 B` | `24 B` | `96 B` | `40 B` | `+1` on create, `0` on clone |

Inside `MapValue`, `HashMap<String, Value>` (`48` bytes) exposes a `NonNull<u8>` niche from `RawTable`, so `rustc 1.90.0` stores `Arc<[f64]>` (`16` bytes) inside 16 of the remaining 40 bytes when that niche is zero (`48` bytes total). Inside `Value`, `Function` (`String` `24 B` + `Vec<Value>` `24 B` + `HashMap<String, Value>` `48 B` = `96 B`) dominates `ValueType` (whereas `Pipeline` is `24 B`), and `String`/`Vec` capacity niches pack both `ValueType` and `Option<ValueType>` into `96` bytes. `Option<MapValue>` (`56` bytes) never appears in generated `google.firestore.v1` types (`MapValue` only exists inside `ValueType::MapValue(MapValue)`). Compile-time assertions on 64-bit targets enforce `size_of::<MapValue>() == 48` and `size_of::<Value>() == 96`.

#### `crates/googleapis/build.rs` Path Preservation

To replace the generated struct while keeping `googleapis::google::firestore::v1::MapValue` at the exact same public path:

1.  Remove the obsolete `.type_attribute(".google.firestore.v1.MapValue", ...)` and `.field_attribute(".google.firestore.v1.MapValue.fields", ...)` lines from [`crates/googleapis/build.rs`](../../crates/googleapis/build.rs).
2.  Add `.extern_path(".google.firestore.v1.MapValue", "crate::map_value::MapValue")` to `tonic_prost_build::configure()`. Because `crate::map_value::MapValue` is a crate-root path, it resolves from every generated nesting level (including `pub mod value { pub enum ValueType { MapValue(...) } }`).
3.  Extend the `$OUT_DIR/google.firestore.v1.rs` post-processing step in `build.rs` to assert `!contents.contains("pub struct MapValue")` (guarding against future `prost-build` regressions) and append `pub use crate::map_value::MapValue;` so `googleapis::google::firestore::v1::MapValue` and glob imports (`use googleapis::google::firestore::v1::*;`) remain intact.

### 3. Custom `prost::Message` Codec

#### Direct Encoding (`encoded_len` and `encode_raw`)

*   **`MapValueInner::Fields(fields)`:** Delegates to `prost::encoding::hash_map::{encoded_len, encode}`.
*   **`MapValueInner::Vector(coords)`:** Computes total protobuf `encoded_len` in `O(1)` (`16,942` bytes for `1,536` dimensions; `22,574` bytes for `2,048` dimensions) and encodes canonical Order-1 wire bytes (`"__type__": "__vector__"` first, followed by `"value": ArrayValue` containing fixed Proto3 `double_value` entries, always emitted even for `0.0` and `-0.0`) from `&[f64]` with zero intermediate `Value` or `HashMap` allocations. Because `encode_raw` writes the exact byte count computed by `encoded_len`, `actual_len == payload_len` holds unconditionally for `SnapshotEncoder::write_frame_raw` in `.fsemu` v1 exports.

#### Chunk-Safe Per-Entry `Buf` Decoding (`merge_field` and `clear`)

Because `prost::encoding::message::merge` invokes `MapValue::merge_field` once per map entry (never `MapValue::merge`), and because `1,536`-dimension (`16,942` B) and `2,048`-dimension (`22,574` B) vectors exceed the default `16,384`-byte HTTP/2 `DATA` frame size, decoding operates incrementally per map entry over arbitrary multi-chunk `bytes::Buf` streams.

Inspection of `prost 0.14` (inspected lockfile version `0.14.4`, `src/encoding.rs`) shows that `prost::encoding::hash_map::merge_with_default` performs the exact same four-level recursion limit decrement as `prost::encoding::message::merge`, while `prost` keeps internal `DecodeContext` recursion helpers non-public. Driving the Order-1 streaming path through four private stack-allocated `prost::Message` adapters (`MapEntry -> Value -> ArrayValue -> element Value`) invoked via public `prost::encoding::message::merge` avoids private or deprecated `prost` APIs while preserving identical four-level recursion depth parity with `hash_map::merge`.

`MapValue::merge_field` handles incoming fields across four paths:

1.  **Unknown outer fields:** Delegate non-map fields directly to `prost::encoding::skip_field` without disturbing `Vector`.
2.  **Appending onto an existing `Vector`:** Validate the delimited wire type *first*, then de-compact `Vector` back to `Fields` (preserving exact `-0.0` sign bits) under an RAII compaction guard, merge via `prost::encoding::hash_map::merge`, and re-run compaction on exit (including mid-entry `Err` paths) so `*self` never retains a valid vector inside `Fields`.
3.  **Canonical Order-1 second entry (when `Fields` holds only `{"__type__": "__vector__"}`):** Validate the delimited wire type first, then dispatch the entry through the four private `prost::Message` streaming adapters via `prost::encoding::message::merge`:
    *   *Incremental `Vec<f64>` decoding:* Decodes the entry key via standard `prost::encoding::string::merge` and appends valid non-`NaN` elements into an initially empty `Vec<f64>` strictly as coordinates arrive across any `Buf` chunk split, without inspecting untrusted length prefixes or allocating `Vec<Value>`.
    *   *Unknown wire tags and sticky mid-stream fallback:* Unknown inner fields on the `MapEntry` and `ArrayValue` adapters skip directly via `skip_field` without invalidating decoded coordinates; on `Value` and coordinate element adapters, any non-target tag diverts through `Value::merge_field` (preserving future `document.proto` `ValueType` fields while letting `Value::merge_field` skip unknown wire tags, with post-entry compaction still recovering `Vector` if valid). Once any structural deviation, scalar/non-double/`NaN` element, duplicate field, or 2,049th coordinate triggers fallback, that adapter materializes only its already-decoded prefix coordinates into `Value` / `Vec<Value>` and routes the triggering and all subsequent inner fields into standard `Value` / `ArrayValue` merging.
    *   *Post-entry commit:* When the entry finishes without fallback, with key `"value"`, a present array value, and `1..=2,048` coordinates, `*self` commits `Vector(Arc::from(vec))`; otherwise missing/empty arrays or fallback values insert into `Fields` and run compaction.
4.  **All other `Fields` states (Entry 1 `"__type__"`, Order-2 `"value"` first, regular maps):** Validate the delimited wire type, delegate to `prost::encoding::hash_map::merge`, and run compaction.

Key decoding invariants:

*   **Last-one-wins and multi-entry overrides:** `NaN` validation runs only when a coordinate element finishes, so repeated double fields inside one element overwrite earlier `NaN` values under standard protobuf semantics. Duplicate keys, extra entries (`"extra": 1`), and subsequent `map_value` merges either fall back or de-compact to `Fields` and re-compact if valid.
*   **No semantic errors during wire decode:** Malformed vectors stay in `Fields` so write-validation precedence (`ExtraneousEntries` before `NonDoubleElement` / `NanElement`) and Standard-Edition `NaN` query operands remain unchanged. `MapValue::merge_field` preserves map-field error attribution on outer entry failures and resets on `clear()`. Exact wire-byte formulas, field tags, error-context attachment, and adapter state transitions appear in the [Detailed Implementation Plan](#detailed-implementation-plan).

### 4. Custom ProtoJSON `serde` Codec

[`crates/googleapis/src/ser/mod.rs`](../../crates/googleapis/src/ser/mod.rs) reuses existing crate helpers (`serialize_sorted_map`, `deserialize_null_default`, and `ProtoDoubleRef`) alongside a new private `MapValueDe` helper struct:

*   **`Serialize for MapValue`:**
    *   `Fields(fields)` serializes as `{"fields": <serialize_sorted_map(fields)>}`, keeping `{"fields":{}}` for empty maps (matching baseline `5d05b8f`, `ArrayValue`'s `{"values":[]}`, and Web UI output formatting in [`ui/values.js`](../../ui/values.js) / [`ui/components/editor.js`](../../ui/components/editor.js)).
    *   `Vector(coords)` streams `{"fields":{"__type__":{"stringValue":"__vector__"},"value":{"arrayValue":{"values":[{"doubleValue":...}]}}}}` from `&[f64]` using private stack-allocated `Serialize` adapters that reuse `ProtoDoubleRef` (preserving numeric `-0.0` and string `"Infinity"` / `"-Infinity"` with zero `MapValue`-side heap allocations).
*   **`Deserialize for MapValue`:**
    *   Replaces the removed `build.rs` map attributes with `MapValueDe`, defaulting missing/`null` `"fields"` to an empty map (`MapValue::from(fields)`), tolerating unknown outer keys while preserving derived `serde::Deserialize` duplicate `"fields"` key rejection and `Value::deserialize` `{"fields": {"k": null}}` rejection, and compacting valid vectors regardless of JSON key order.

### 5. Public/Internal Rust APIs, Traits, and `FieldPath` Mutation

#### Traits on `MapValue` and `Value`

*   **`PartialEq` and `Eq`:** Because `Vector` forbids `NaN`, `Arc::ptr_eq` provides an `O(1)` fast path for `PartialEq`, `Eq`, `Ord`, and `Value::storage_eq` on shared clones (distinct allocations compare slices in `O(D)`). Slow paths compare `&[f64]` using standard `f64` equality (`-0.0 == +0.0`) for `PartialEq` and bit-level equality (`-0.0 != +0.0`) for `Value::storage_eq` (`Fields` delegates to existing `Value::fields_storage_eq`). `ValueType::eq` compares `MapValue` variants directly with zero `classify_vector_map` calls.
*   **`Ord` on `Value` (via `cmp_value_type`):** Collapsing rank classification ([`value_type_rank`](../../crates/googleapis/src/value_ext.rs#L270-L298)) into one helper returns rank `11` for `Vector` and `12` for `Fields` in `O(1)`, [`cmp_value_type`](../../crates/googleapis/src/value_ext.rs#L373-L431) compares `Vector` pairs length-first then element-wise `cmp_f64` (`-0.0 == +0.0`, never `f64::total_cmp`), and [`Ord` / `PartialOrd` on `Value`](../../crates/googleapis/src/value_ext.rs#L459-L474) leaves `ValueType` as `PartialEq`/`Eq` only.
*   **Bounded `fmt::Debug`:** `Fields` formats as `MapValue { fields }`; `Vector(coords)` formats as `Vector { dims, prefix }` showing at most the first 3 coordinates (matching `FindNearest`'s `Debug` format and preventing 2,048-float log dumps).

#### Encapsulated Accessors and Removed Raw Helpers

*   **`MapValue` public methods (`map_value.rs`):** `Default`, `From<HashMap<String, Value>>` (compacts automatically), `is_vector(&self) -> bool`, `as_fields(&self) -> Option<&HashMap<String, Value>>`, `as_vector_arc(&self) -> Option<&Arc<[f64]>>`, `classify_vector(&self) -> VectorClassification<'_>`, and `with_fields_mut<R>(&mut self, f: impl FnOnce(&mut HashMap<String, Value>) -> R) -> Option<R>` (alongside `pub(crate) fn from_coords(coords: Vec<f64>) -> Self` so all `Vector` bounds and non-`NaN` checks stay centralized inside `map_value.rs`). `&Arc<[f64]>` auto-derefs to `&[f64]` where slice borrows are needed.
*   **`Value` changes ([`value_ext.rs`](../../crates/googleapis/src/value_ext.rs), [`vector_ext.rs`](../../crates/googleapis/src/vector_ext.rs)):**
    *   Remove `as_map_mut`, `as_vector_values`, and `iter_vector_f64`.
    *   Keep `as_map(&self)` (now `O(1)` via `map.as_fields()`), `is_vector(&self)` (`O(1)`), `map(HashMap<String, Value>)` (delegates to `MapValue::from`), and infallible `vector(impl IntoIterator<Item = f64>)` (delegates collected `Vec<f64>` directly to `MapValue::from_coords`, returning malformed `Fields` for invalid programmatic or test inputs like `[]`, `NaN`, or `2,049` dims — wire decoding never uses this constructor).
    *   Add `with_map_mut<R>(&mut self, f: impl FnOnce(&mut HashMap<String, Value>) -> R) -> Option<R>` and `as_vector_f64(&self) -> Option<&[f64]>`.
*   **Vector Classification Boundary ([`vector_ext.rs`](../../crates/googleapis/src/vector_ext.rs), [`lib.rs`](../../crates/googleapis/src/lib.rs), [`macros.rs`](../../crates/googleapis/src/macros.rs)):** Narrow `VectorClassification<'a>` to borrow `Valid(&'a [f64])` (`PartialEq` without `Eq` because `f64: !Eq`), confine `&HashMap<String, Value>` classification inside crate-internal `classify_vector_map`, remove `classify_vector_map` from `crates/googleapis/src/lib.rs` re-exports so external callers go through `MapValue::classify_vector(&self)`, route `val!` map literals through `Value::map(...)`, and migrate workspace callers off raw `MapValue.fields`.

#### Drop-Time Re-Compaction and Recursive `FieldPath` Mutations

`MapValue::with_fields_mut` protects `Fields` via an RAII drop guard that re-compacts any mutated map that became a valid vector across normal return, early `Err` propagation, and panic unwinds.

Because drop-time re-compaction happens when a `with_map_mut` scope exits, callers cannot retain a `&Value` reference borrowed out of a `Fields` map across re-compaction. Consequently, in [`crates/emulator-database/src/database/field_path.rs`](../../crates/emulator-database/src/database/field_path.rs):

*   `FieldPath::try_transform_value` and `FieldPath::transform_value` drop their explicit `'a` lifetime parameter (no longer needed once references are not returned) and return `Result<(), E>` / `()` (see [Alternative H](#alternative-h-returning-resultvalue-e--value-from-fieldpathtry_transform_value-transform_value)). Only `ValidatedTransformOp::Increment` in [`commit.rs`](../../crates/emulator-database/src/database/commit.rs) reads the result and captures its cloned numeric value locally inside its closure, while `set_value`, `AppendMissingElements`, and `RemoveAllFromArray` avoid extra clones.
*   `delete_value` and `try_transform_value` handle single-segment updates directly and walk multi-segment paths recursively using `Value::with_map_mut`.
*   Valid `Vector` values behave atomically across all `FieldPath` operations:
    *   `get_value`: returns `Some(&vec_value)` at `[vec]` and `None` on any descendant path through `vec` (`as_map()` returns `None`).
    *   `delete_value`: removes and returns `Some(vec_value)` at `[vec]` and returns `None` without mutating `vec` on any descendant path (`with_map_mut` returns `None`). Deleting `"extra"` from an `ExtraneousEntries` map in `Fields` descends via `with_map_mut` and re-compacts it into `Vector` on drop.
    *   `set_value` / `transform_value` / `try_transform_value`: replaces or transforms `vec` as a whole at `[vec]`, and on any descendant path `[vec, subkey, ...]` matches Firestore's non-map behavior by replacing the `Vector` leaf with an empty `Fields` map before inserting `subkey`.

### 6. Contiguous `&[f64]` Distance Evaluation and Query/Pipeline Integration

*   **`FindNearest.query_vector` ([`crates/emulator-database/src/database/query/find_nearest.rs`](../../crates/emulator-database/src/database/query/find_nearest.rs)):** Change field type from `Vec<f64>` to `Arc<[f64]>` and accept `query_vector: impl Into<Arc<[f64]>>` in `FindNearest::new(...)`, keeping existing `vec![...]` callers compiling while making `FindNearest::clone()` (and the `query_vector` copy inside `Query::clone()`) `O(1)` and eliminating the `12.00 KiB` copy in `FindNearest::try_from_proto`.
*   **Distance Kernels ([`crates/emulator-database/src/database/vector.rs`](../../crates/emulator-database/src/database/vector.rs)):**
    *   Replace `Vec<f64>` extraction copies (`extract_vector_coords`) with direct borrowing of `&Arc<[f64]>` (`extract_vector`), auto-dereferencing to `&[f64]` for [`pipeline/find_nearest.rs`](../../crates/emulator-database/src/database/pipeline/find_nearest.rs) and cloning `Arc` in `O(1)` for query validation.
    *   Validate query vectors once at parse time (`validate_query_vector_for_measure`): `Euclidean` and `DotProduct` succeed without scanning coordinates, while `Cosine` runs one left-to-right pass rejecting non-finite coordinates or overflowed squared norm (`InvalidArgument`) before zero magnitude (`FailedPrecondition` on Standard Edition, `InvalidArgument` on Enterprise Edition), preserving `[1e100, 0.0]` validity alongside `1e-200^2 == 0.0` underflow and `1e200^2` overflow parity.
    *   Operate `compute_distance` directly on `&[f64]` slices in exact left-to-right IEEE-754 order (sharing its internal Cosine accumulator with Standard candidate evaluation so distance math is not duplicated).
    *   Replace multi-pass Standard candidate scanning in [`query.rs`](../../crates/emulator-database/src/database/query.rs) with `compute_standard_candidate_distance`, which relies on parse-time query validation (guarded at entry by `debug_assert!` on `Cosine` queries) to preserve Cloud evaluation order: for `Cosine`, it fuses candidate finiteness skipping (`Ok(None)`) and distance accumulation into a single left-to-right pass before checking candidate zero magnitude (`FailedPrecondition` on `[0.0, 0.0]` and underflowing `[1e-200, 0.0]`) ahead of `NaN` distance (`InvalidArgument` on `[1e200, 0.0]`) and `-0.0 -> 0.0` normalization; for `Euclidean` and `DotProduct`, it skips non-finite candidates (`Ok(None)`) before delegating finite candidates to `compute_distance` so each measure preserves its own `NaN` error diagnostic and `-0.0 -> 0.0` normalization.
*   **Database Callers:** Update [`validation.rs`](../../crates/emulator-database/src/database/validation.rs), [`query.rs`](../../crates/emulator-database/src/database/query.rs), [`pipeline/find_nearest.rs`](../../crates/emulator-database/src/database/pipeline/find_nearest.rs), and [`pipeline/function.rs`](../../crates/emulator-database/src/database/pipeline/function.rs) to consume `MapValue::classify_vector()`, `Value::as_vector_f64()`, and `extract_vector`. Standard-Edition `NaN` vector query operands stay in `Fields` and compare as regular maps at rank `12` with zero behavioral change.

### 7. Diagnostics, Invariant Guards, and PR 2 / PR 3 Extensibility

*   **Debug Invariant Checks:** Guard read, classification, encode, and comparison paths with debug-only invariant checks verifying that `Fields` never contains a valid vector and `Vector` always satisfies `1..=2,048` non-`NaN` invariants.
*   **Follow-Up Roadmap Alignment:** Because `MapValueInner` is private, future `MapValue` layout evolution stays isolated to `map_value.rs` and `build.rs` with zero downstream caller changes (see [Future Improvements](#future-improvements) and [Alternative C](#alternative-c-broad-mvcc-structural-sharing-on-storeddocumentversionfields-in-pr-1)).

## Alternatives Considered

### Alternative A: Separate Internal `StoredValue` AST in `crates/emulator-database`

*   **Pros:** Fully decouples internal storage layout from protobuf message types (`Arc<str>`, compact maps, compact vectors, smaller enum footprint inside `emulator-database`).
*   **Cons:** Requires recursive `Value <-> StoredValue` conversion on every gRPC commit, point read, structured query, listener event, REST request, and `.fsemu` v1 snapshot frame, adding CPU and allocation overhead across non-vector workloads and `vectors/find_nearest_pipeline`.
*   **Reason for Rejection:** Replacing `MapValue` in `crates/googleapis` via `.extern_path` captures compact vector storage (`12.02 KiB` per 1,536D vector) and `O(1)` cloning without recursive boundary conversions or added per-map allocations on non-vector suites, subject to the Suite 1/3/4/5 NFR gates.

### Alternative B: Boxing Cold `ValueType` Variants (`FunctionValue`) First Without `Vector(Arc<[f64]>)`

*   **Pros:** Shrinks `size_of::<Value>()` from `96` bytes to `56` bytes across every field value in the emulator with a small `build.rs` change (`.boxed(".google.firestore.v1.Value.function_value")`).
*   **Cons:** Still stores every vector coordinate as a `56`-byte `Value` (`7×` raw `f64` size, `84.00 KiB` at exact length and `112.00 KiB` at `cap = 2,048` for 1,536 dimensions) and keeps deep-copying vectors on MVCC partial updates and Enterprise pipeline scans.
*   **Reason for Rejection:** Deferred to PR 2: leaves vector storage far from its raw byte limit and fails to eliminate MVCC/pipeline vector copy amplification; keeping it in PR 2 isolates both measurements in `just bench-compare`.

### Alternative C: Broad MVCC Structural Sharing on `StoredDocumentVersion.fields` in PR 1

*   **Pros:** Deduplicates untouched non-vector fields (large strings, nested maps, arrays) across MVCC versions alongside vectors.
*   **Cons:** Expands PR 1 scope across `document.rs`, `commit.rs`, `projection.rs`, `listener.rs`, and wire serialization, mixing vector layout changes with top-level map sharing in one benchmark delta.
*   **Reason for Rejection:** Deferred to PR 3: encapsulating `MapValue` isolates nested map copy-on-write sharing in `map_value.rs`, whereas top-level `StoredDocumentVersion.fields` sharing remains a separate database-layer refactor in PR 3 while keeping PR 1 scoped and verifiable.

### Alternative D: Boxing `MapValue::Fields` (`24 B` or `16 B`) in PR 1

*   **Pros:** Shrinks `size_of::<MapValue>()` from `48` bytes to `24` bytes (`Empty | Fields(Box<HashMap>) | Vector`) or `16` bytes (`Fields(Option<Box<HashMap>>) | Vector`), enabling `size_of::<Value>() == 40` bytes once `Function` is boxed in PR 2.
*   **Cons:** While `Function` stays inline in PR 1 (`Value == 96` bytes), boxing `Fields` saves `0` bytes per `Value` slot while adding one `48`-byte `Box<HashMap>` heap allocation per non-empty nested map. In `mvcc/partial_update_untouched/standard` (`100` docs × `101` MVCC versions × `2` nested maps `meta` and `meta.flags`), that adds `20,200` heap allocations (`+946.9 KiB` retained RAM), violating the zero-added-allocation heap goal on regular maps.
*   **Reason for Rejection:** Deferred to PR 2 / PR 3: keeping `MapValueInner` private allows evaluating `Option<Box<HashMap>>` (PR 2) or `Option<Arc<HashMap>>` (PR 3) behind `MapValueInner` with zero downstream API changes.

### Alternative E: Whole-Message `buf.chunk()` Peek or Manual `buf.take()` + `DecodeContext::enter_recursion()`

*   **Pros:** Avoids defining private `prost::Message` adapter structs by parsing raw bytes directly off `buf.chunk()` or manually managing a `buf.take(entry_len)` sub-buffer.
*   **Cons:** A whole-message `buf.chunk()` peek fails whenever a `1,536`-dimension (`16,942` B) or `2,048`-dimension (`22,574` B) vector spans standard `16,384`-byte HTTP/2 `DATA` frames (while single-chunk `emulator-bench` hides the fallback), and violates `merge_field`'s single-entry contract. Manually implementing `buf.take()` per layer also fails to compile on `prost 0.14` (inspected lockfile version `0.14.4`) because `DecodeContext::enter_recursion`, `DecodeContext::limit_reached`, and `DecodeErrorKind` are `pub(crate)`, and `DecodeError::new` is deprecated.
*   **Reason for Rejection:** Driving four private stack `prost::Message` adapters through public `prost::encoding::message::merge` is chunk-safe across arbitrary `Buf` splits, uses zero private or deprecated `prost` APIs, and inherits exact four-level recursion and framing error parity with `hash_map::merge`.

### Alternative F: Pure `hash_map::merge` + Compaction vs. Speculative `buf.chunk()` Length-Varint Pre-Allocation

*   **Pros:** Pure `hash_map::merge` + `try_compact_vector()` is small inside `merge_field`; at the other extreme, inspecting `buf.chunk()` for `"value"` and the array-length varint allocates `Arc<[f64]>` in one shot without `Vec<f64>` growths.
*   **Cons:** Pure `hash_map::merge` decodes every `1,536`-dimension vector through `Vec<Value>::push` across 10 growth steps (`383.6 KiB` churn and `192.00 KiB` peak per vector, adding `+37.46 MiB` churn to `vectors/storage_partial_update/standard` and `+192.00 KiB` peak to `RunQuery` `findNearest` benchmarks). Conversely, speculative `buf.chunk()` peeking adds raw prefix slicing, manual buffer advancement, `u64` / 32-bit overflow OOM checks on untrusted length prefixes, `TrustedLen` zero-fill + `Arc::get_mut`, a 4-variant `Arc`/`Vec` dual cursor state machine, and overlong-varint shrinking—all to save `~31.97 KiB` of transient growth churn over `Vec<f64>` streaming while Entry 1 (`"__type__": "__vector__"`) already allocates through `hash_map::merge`.
*   **Reason for Rejection:** Streaming Order-1 coordinates via `string::merge` + `Vec<f64>` -> `Arc::from(vec)` (`11` coordinate-buffer heap allocations for `1,536` dimensions: `10` `Vec` growths [`31.97 KiB`] + `1` final `Arc` copy [`12.02 KiB`] = `43.98 KiB` churn [`-88.5%`], `28.02 KiB` peak [`-85.4%`], `12.02 KiB` live `Arc`) eliminates `Vec<Value>` spikes and OOM pre-allocation hazards with minimal state; speculative length-varint pre-allocation remains encapsulated inside `MapValue::merge_field` if post-PR profiling justifies it.

### Alternative G: Dual Order-1 and Order-2 Streaming in `MapValue::merge_field`

*   **Pros:** Eliminates `Vec<Value>` decode churn even if a client sends `"value"` before `"__type__"` on the wire.
*   **Cons:** Storing a pending array inside a third `MapValueInner` variant (`PendingValueArray(Vec<f64>)`) inflates `size_of::<MapValue>()` to `56` bytes and has no `prost` post-message finalize hook to revert a regular map containing `"value": [1.0, 2.0]` when `"__type__"` never arrives. Speculatively consuming entry 2 inside entry 1 breaks direct single-field `merge_field` callers, complicates bail-out, and penalizes regular maps starting with `"value": [...]`.
*   **Reason for Rejection:** Canonical encoders (`MapValue::encode_raw` and ProtoJSON `serialize_sorted_map`) emit `"__type__"` first; Order-2 still compacts into `Vector(Arc<[f64]>)` via `hash_map::merge` + `try_compact_vector()`.

### Alternative H: Returning `Result<Value, E>` / `Value` From `FieldPath::{try_transform_value, transform_value}`

*   **Pros:** Keeps a return value on `transform_value` / `try_transform_value` after removing `&Value` reference returns blocked by drop-time re-compaction.
*   **Cons:** Forces an owned `Value::clone()` on every `FieldPath::set_value` call (`projection.rs`, `commit.rs`, `pipeline/{select,add_fields,aggregate,find_nearest}.rs`), `AppendMissingElements`, and `RemoveAllFromArray` even though none of those callers use the returned value.
*   **Reason for Rejection:** Returning `Result<(), E>` / `()` clones zero values on `set_value` and array transforms, while `ValidatedTransformOp::Increment` in `commit.rs` already clones its small numeric result locally.

### Alternative I: Replacing `tonic::include_proto!("googleapis")` With a Manual `pub mod google` Tree

*   **Pros:** Avoids injecting `pub use crate::map_value::MapValue;` into `$OUT_DIR/google.firestore.v1.rs` in `build.rs`.
*   **Cons:** Duplicates five generated submodule declarations (`google::firestore::v1`, `google::protobuf`, `google::r#type`, `google::rpc`, `google::api`) in `crates/googleapis/src/lib.rs` even though `build.rs` already rewrites `$OUT_DIR/google.firestore.v1.rs` for `strip_partial_eq_derives`.
*   **Reason for Rejection:** Extending the existing `build.rs` post-processing step with an assertion (`!contents.contains("pub struct MapValue")`) and one re-export line is shorter and less prone to drift.

### Alternative J: Changing Empty `MapValue` ProtoJSON Output From `{"fields":{}}` to `{}`

*   **Pros:** Omits an empty `"fields"` property in REST ProtoJSON responses.
*   **Cons:** Changes existing REST wire output without live Cloud Firestore verification and diverges from `ArrayValue` (`{"values":[]}`), `build.rs`-derived map formatting, and Web UI output serialization in [`ui/values.js`](../../ui/values.js) / [`ui/components/editor.js`](../../ui/components/editor.js).
*   **Reason for Rejection:** Preserving `{"fields":{}}` matches baseline `5d05b8f` and existing REST/UI formatting.

### Alternative K: Adding a 22nd Order-2 Scenario to `crates/emulator-bench` in PR 1

*   **Pros:** Tracks Order-2 decode performance directly inside `just bench-compare`.
*   **Cons:** Breaks the fixed 21-scenario inventory enforced by `crates/emulator-bench/src/catalog.rs` and `crates/emulator-bench/tests/smoke.rs`, and has no `5d05b8f` baseline delta in `crates/emulator-bench/src/report.rs`.
*   **Reason for Rejection:** Keeping the 21-scenario catalog unchanged preserves direct 21-scenario PR comparison tables, while Order-2 and split-frame coverage is verified directly by unit, property (`proptest`), black-box wire, and `.fsemu` v1 tests.

## Non-Functional Requirements

*   **Memory, Allocation, and Latency Bounds:**
    *   `size_of::<MapValue>() == 48` bytes and `size_of::<Value>() == 96` bytes on 64-bit targets (compile-time assertions).
    *   Valid vectors occupy one `Arc<[f64]>` allocation per vector (`8 * D + 16` bytes) with `O(1)` cloning and zero added heap allocations on regular maps.
    *   In `just bench-compare` against baseline commit `5d05b8f`:
        *   Suite 2 (`vectors`) must show lower Retained RAM on `vectors/storage_partial_update/standard` and lower Peak RAM, Alloc Churn, and latency across all six scenarios.
        *   Suite 1 (`mvcc`) must maintain an exact `0 B` (`0.0%`) deterministic DHAT heap delta.
        *   Suite 3 (`queries`) must maintain a `0.0%` rounded deterministic DHAT heap delta (accommodating the expected `~8 B` reduction per `Box<Query>` from shrinking `FindNearest.query_vector`).
        *   Suites 4 (`listeners`) and 5 (`multi_service`) have non-deterministic async listener fan-out and `Code::Aborted` retry counts across runs; their DHAT Peak RAM, Retained RAM, and Alloc Churn deltas must stay within `<= 5%` at comparable `aborted_retries` (any `> 5%` delta triggers manual `just bench-profile` stack attribution confirming zero added `MapValue` allocations).
        *   Criterion latencies across Suites 1, 3, 4, and 5 must be classified as `~noise` or faster (`zero slower verdicts`).
*   **Safety, Panics, and DoS Resistance:**
    *   Zero `unsafe` code (`unsafe_code = "forbid"` in `crates/googleapis/Cargo.toml` and workspace `Cargo.toml`).
    *   Total, non-panicking behavior under `[profile.release]` (`panic = "abort"`): no `.unwrap()` on untrusted wire inputs, empty slices, or `Value { value_type: None }`.
    *   Order-1 streaming allocates `Vec<f64>` solely as coordinate elements are decoded (zero untrusted length-prefix pre-allocation) and transitions to `Fallback(Vec<Value>)` at element `#2,049`.
    *   Exact four-level `prost` recursion limit enforcement prevents stack overflow on deeply nested malformed map/array payloads.
*   **Wire Compatibility and Rollback:**
    *   Bidirectional compatibility between baseline `5d05b8f` and PR 1 emulators across gRPC Protobuf, REST ProtoJSON, Web UI, and `.fsemu` v1 snapshots (decoding baseline Order-2 payloads and legacy snapshots while emitting canonical Order-1 wire bytes decodable by baseline emulators with `actual_len == payload_len` on export).
    *   No persistent on-disk or `.fsemu` v1 schema changes (exports emit standard Order-1 protobuf bytes inside existing v1 frames); rollback is a direct single-PR revert.

## Risks & Mitigations

*   **Recursive `FieldPath` Stack Depth Under `[profile.release]` (`panic = "abort"`):** Rewriting `delete_value` and `try_transform_value` recursively over `&[String]` segments pushes `O(segments)` stack frames instead of folding iteratively. Only stored maps written directly via `Document.fields` protobuf payloads are bounded by `prost`'s message recursion cap; shallow commits carrying deep `update_mask` or `update_transforms` paths can construct deeper stored maps that subsequent `delete_value` calls traverse, alongside `FindNearest.distance_result_field` and pipeline target aliases, because `FieldPath::from_str` enforces no segment-count cap. Elsewhere, `O(depth)` stack recursion already exists in `Value::drop`, [`validate_writable_fields` / `validate_writable_value`](../../crates/emulator-database/src/database/validation.rs#L153-L230) (which intentionally omit Cloud Firestore's 20-level nested map limit), and `prost::Message::encode`.
    *   *Mitigation:* Accepted under the documented local-only emulator trust boundary ([`vector-search.md#L311`](./vector-search.md#L311)) and the outer `50 MiB` RPC limit (matching existing `Value::drop` / encode recursion); single-segment paths return without recursing, and each intermediate recursive frame holds `CompactOnDrop` (`&mut MapValue`) alongside the closure capture (including a `96`-byte `Value` capture in `FieldPath::set_value` and `ValidatedTransformOp::Increment`).
*   **Transient `16×` Peak RAM on Order-2 Protobuf, REST ProtoJSON, and Uncompacted Malformed Writes:** Clients sending `"value"` before `"__type__"` on protobuf wire, post-vector `decompact_to_fields` merges, or REST ProtoJSON writes via `MapValueDe` materialize a `<= 192.00 KiB` transient `Vec<Value>` buffer per valid Order-2 / JSON `MapValue` before immediate per-map compaction to `Arc<[f64]>`. By contrast, adversarial/malformed `1,025`-dimension `__vector__` maps that fail compaction retain `192.00 KiB` per `~11.1 KiB` (`~11,326`-byte) protobuf wire entry—fitting `~4,629` maps inside `emulator-grpc`'s `50 MiB` [`MAX_MESSAGE_SIZE`](../../crates/emulator-grpc/src/lib.rs#L40) (`~868 MiB` [`~17.4×`] worst-case transient per-request decoded heap prior to `validate_writable_fields` rejection, or held transiently during Standard `RunQuery` `NaN` operand evaluation). On `emulator-http` ([`DefaultBodyLimit::max(50 * 1024 * 1024)`](../../crates/emulator-http/src/routes/projects/mod.rs#L63)), text ProtoJSON encodings of `1,025`-dimension maps require at least `17` text bytes per coordinate (`{"doubleValue":0}`) versus `11` bytes on protobuf wire, so fewer `1,025`-dimension maps fit inside `50 MiB`.
    *   *Mitigation:* Accepted bounded risk for PR 1 because canonical encoders emit `"__type__"` first and valid Order-2/JSON writes compact per finished `MapValue`; Order-2 protobuf and REST JSON stack-visitor streaming remain optional ([Future Improvements](#future-improvements)).
*   **64-Bit `HashMap` `RawTable` Niche Coupling and 32-Bit Scope:** `size_of::<MapValue>() == 48` bytes depends on `hashbrown::RawTable`'s internal `NonNull<u8>` niche verified on 64-bit `rustc 1.90.0`; 32-bit targets omit the 64-bit `const` layout assertions. Even if a future toolchain upgrade removed that `RawTable` niche (expanding `MapValue` to `56` or `64` bytes), `size_of::<Value>()` would remain `96` bytes in PR 1 because `Function` dominates `ValueType`.
    *   *Mitigation:* Compile-time 64-bit assertions detect unexpected layout shifts during upgrades, with a fallback either to relax `MapValue`'s assertion to `<= 64` bytes or to box `Fields` (`Option<Box<HashMap>>`) in PR 2.

## Additional Resources

*   [`vector-search.md`](./vector-search.md) — Cloud Firestore vector validation, distance math, tie-breaking, and Standard vs. Enterprise concurrency editions.
*   [`value-partial-eq.md`](./value-partial-eq.md) — Total Firestore `PartialEq`/`Eq`/`Ord` ordering rules and `Value::storage_eq`.
*   [`emulator-benchmarking-suite.md`](./emulator-benchmarking-suite.md) — 21-scenario DHAT (`DhatScope::Retention` / `DhatScope::Peak`, `Balanced` and `Smoke` scales) + Criterion benchmarking suite and `just bench-compare` workflow.
*   [`emulator-state-import-export.md`](./emulator-state-import-export.md) — `.fsemu` v1 framing format and exact `encoded_len` invariants.
*   [`structured-query-filters-and-validation.md`](./structured-query-filters-and-validation.md) — Query operand validation including Standard-Edition `NaN` vector map handling.

## Future Improvements

*   **PR 2 — Box Cold `ValueType::FunctionValue`:** Apply `.boxed(".google.firestore.v1.Value.function_value")` in `crates/googleapis/build.rs` to shrink `size_of::<Value>()` from `96` bytes to `56` bytes across all document fields, and benchmark whether `MapValueInner::Fields(Option<Box<HashMap>>)` (`40`-byte `Value`) is a net win once `Function` is boxed.
*   **PR 3 — Broad MVCC Structural Sharing:** Introduce copy-on-write sharing (`Option<Arc<HashMap>>` inside private `MapValueInner` and shared top-level `StoredDocumentVersion.fields`) so partial updates stop deep-cloning untouched strings, arrays, and regular maps across MVCC revisions.
*   **Precomputed Query Norm for Cosine Collection Scans:** Hoist left-to-right `query_norm_sq` calculation out of the candidate loop in `Query` `findNearest` collection scans (without caching on public `FindNearest`) if post-PR-1 profiling shows `norm_a_sq += x * x` remains a measurable bottleneck.
*   **Single-Allocation `Arc<[f64]>` Pre-Allocation on Order-1 Decode (Only If Profiled):** Inspecting contiguous `ArrayValue` length varints to pre-allocate `Arc<[f64]>` once (removing `~31.97 KiB` `Vec<f64>` growth churn per `1,536`-dimension vector) stays encapsulated inside `map_value.rs` if post-PR-1 profiling justifies it.
*   **Order-2 Protobuf & REST ProtoJSON Stack Streaming (Only If Needed):** Revisit Order-2 protobuf streaming and Serde stack-visitor streaming in `crates/googleapis/src/ser/mod.rs` (since REST `:commit`, `:batchWrite`, `:executePipeline`, and `findNearest` currently return `HTTP 501 (UNIMPLEMENTED)`) only if profiling or REST expansion warrants it.

--------------------------------------------------------------------------------

## Detailed Implementation Plan

### Pre-Implementation Housekeeping

1.  Confirm the `crates/googleapis/include` git submodule is initialized.
2.  Capture the 21-scenario baseline on unmodified baseline commit `5d05b8f` via `just bench-save before`.

### Implementation Phasing & Checkpoints

Create or modify the `28` target files across three buildable, testable phases:

| Phase | Included Target Files | Verification Checkpoint |
| :--- | :--- | :--- |
| **Phase 1: Encapsulated `MapValue` & Workspace Cutover** | Items `1–17` + call-site migration in Item `19` ([`writes.rs`](../../crates/emulator-tests/src/suites/vector_search/writes.rs#L5), lines 5, 20–26, 66–69) | `cargo nextest run -p googleapis -p emulator-database && cargo check --workspace --all-targets` |
| **Phase 2: Wire, Property, `.fsemu` v1 & SDK Tests** | Expanded `proptest` wire/recursion suite in Item `2` (`map_value.rs`), Item `18` (`snapshot/codec/tests.rs`), and black-box Order-2 / multi-frame tests in Item `19` (`writes.rs`) | `cargo build --no-default-features` (sandboxed), then `just test` and `just sdk-test` outside sandbox per [`AGENTS.md`](../../AGENTS.md) |
| **Phase 3: Docs Sync, Full Gate & Benchmark Report** | Items `20–28` (`docs/designs/` and crate `README.md` updates), full `just`, `just cov googleapis`, `just cov emulator-database`, `just mutants googleapis crates/googleapis/src/map_value.rs`, `just bench-save after`, and `just bench-compare before after` | `just` exits `0`; `just mutants` reports `< 5%` total missed mutants in `./tmp/mutants/mutants.out` (all triaged as benign/equivalent, with zero unaddressed codec/guard survivors and all `12` decode-only adapter stubs killed by `#[should_panic]` unit tests); 21-scenario `just bench-compare` report meets NFR bounds |

### Target Files to Create/Modify

#### 1. [`crates/googleapis/build.rs`](../../crates/googleapis/build.rs) (Modify)

*   **Type / Scope:** Build Script (`tonic-prost-build` Codegen)
*   **Proposed Changes:**
    *   Delete `.type_attribute(".google.firestore.v1.MapValue", ...)` and `.field_attribute(".google.firestore.v1.MapValue.fields", ...)` (lines 45–50).
    *   Add `.extern_path(".google.firestore.v1.MapValue", "crate::map_value::MapValue")` to `tonic_prost_build::configure()`.
    *   Extend post-processing of `$OUT_DIR/google.firestore.v1.rs` (alongside `strip_partial_eq_derives`) to assert `!contents.contains("pub struct MapValue")` and append `pub use crate::map_value::MapValue;`.
*   **Rationale:** Replaces the generated `MapValue` struct across every protobuf container (including nested `value::ValueType`) while preserving the public module path `googleapis::google::firestore::v1::MapValue` and glob imports (`use googleapis::google::firestore::v1::*;`).

#### 2. [`crates/googleapis/src/map_value.rs`](../../crates/googleapis/src/map_value.rs) (Create)

*   **Type / Scope:** Core Data Structure, Custom `prost::Message` Codec, and Unit / Property Tests
*   **Proposed Changes:**
    *   **Data Types & Invariants:** Define `pub struct MapValue { inner: MapValueInner }` and private `enum MapValueInner { Fields(HashMap<String, Value>), Vector(Arc<[f64]>) }` with `#[cfg(target_pointer_width = "64")]` compile-time `const` assertions enforcing `size_of::<MapValue>() == 48` and `size_of::<Value>() == 96`.
    *   **Public & Crate Constructors / Accessors:** Implement `Default`, `From<HashMap<String, Value>>` (invoking `try_compact_vector`), `pub(crate) fn from_coords(coords: Vec<f64>) -> Self` (checking `1..=MAX_VECTOR_DIMENSIONS` and `!is_nan()`, building `Vector(Arc::from(coords))` if valid or malformed `Fields` otherwise), `pub fn is_vector(&self) -> bool`, `pub fn as_fields(&self) -> Option<&HashMap<String, Value>>`, `pub fn as_vector_arc(&self) -> Option<&Arc<[f64]>>`, `pub fn classify_vector(&self) -> VectorClassification<'_>`, and `pub fn with_fields_mut<R>(&mut self, f: impl FnOnce(&mut HashMap<String, Value>) -> R) -> Option<R>` guarded by private RAII `struct CompactOnDrop<'a>(&'a mut MapValue)` bound to a named local (`let _guard = CompactOnDrop(self);`, honoring `let_underscore_drop = "warn"`) that calls `try_compact_vector()` in `Drop`.
    *   **Compaction, Equality, and Debug:**
        *   Implement `try_compact_vector(&mut self)` with an `if fields.len() != 2 { return; }` fast exit before invoking `crate::vector_ext::classify_vector_map` and compacting valid vectors into one `Arc<[f64]>` allocation.
        *   Implement `pub(crate) fn storage_eq(&self, other: &Self) -> bool` (`Arc::ptr_eq` fast path, bit-level `to_bits()` slice comparison on `Vector`, `Value::fields_storage_eq` on `Fields`).
        *   Implement `Clone`, bounded `fmt::Debug` (`MapValue { fields }` for `Fields`, `Vector { dims, prefix }` showing up to 3 floats for `Vector`), `PartialEq`, and `Eq` (`Arc::ptr_eq` fast path, then slice `f64` equality `-0.0 == +0.0` or `HashMap` equality).
    *   **`prost::Message` Encode (`encoded_len`, `encode_raw`):**
        *   `Fields`: delegate to `prost::encoding::hash_map::{encoded_len, encode}` on tag `1`.
        *   `Vector` `encoded_len`: compute exact length in `O(1)` bottom-up via `vector_type_entry_wire_lengths()` (`27` B for Entry 1 using `encoded_len_str_field`, `encoded_len_len_delimited`, `VALUE_STRING_TAG`, `MAP_ENTRY_KEY_TAG`, `MAP_ENTRY_VALUE_TAG`, `VECTOR_MAP_TYPE_KEY`, and `VECTOR_MAP_TYPE_SENTINEL`) plus `vector_value_entry_wire_lengths(coords.len())` (`array_body = 11 * n`, `array_value_len`, `value_entry_len` using `ARRAY_DOUBLE_ELEMENT_PREFIX`, `VALUE_ARRAY_TAG`, and `VECTOR_MAP_VALUE_KEY`), summing both outer `MAP_VALUE_FIELDS_TAG` entries with `encoded_len_len_delimited`.
        *   `Vector` `encode_raw`: write canonical Order-1 wire bytes directly using `vector_type_entry_wire_lengths()`, `vector_value_entry_wire_lengths()`, named `*_TAG` constants (`MAP_VALUE_FIELDS_TAG`, `MAP_ENTRY_KEY_TAG`, `MAP_ENTRY_VALUE_TAG`, `VALUE_STRING_TAG`, `VALUE_ARRAY_TAG`), `VECTOR_MAP_*` constants, `encode_len_delimited_header`, `encode_str_field`, and `n` `11`-byte element records (`ARRAY_DOUBLE_ELEMENT_PREFIX` + `d.to_le_bytes()` via `buf.put_f64_le(d)`) directly from `&[f64]`.
    *   **`prost::Message` Order-1 Streaming Decode (`merge_field`, `clear`) & Guards:**
        *   Unknown outer tags (`tag != 1`): delegate directly to `prost::encoding::skip_field` without attaching `("MapValue", "fields")`.
        *   Existing `Vector` + `tag == 1`: check `check_wire_type(WireType::LengthDelimited, wire_type)?;` **before** calling `decompact_to_fields`, bind `let _guard = CompactOnDrop(self);` across `hash_map::merge`, and re-compact on scope exit (`Ok` and `Err`).
        *   Canonical Order-1 second entry (`tag == 1` when `Fields` holds only `"__type__": "__vector__"`): call `check_wire_type(WireType::LengthDelimited, wire_type)?;`, then merge via `prost::encoding::message::merge` over four private stack adapters matching `prost 0.14.4` `hash_map::merge_with_default`'s 4-level recursion depth (each adapter implements its `3` decode-unused `prost::Message` methods—`encoded_len`, `encode_raw`, and `clear`, totaling `12` decode-only stubs—via `unimplemented!("decode-only")`, each covered by a `#[should_panic(expected = "decode-only")]` unit test so `just mutants` kills all `12` mutants):
            *   `StreamingMapEntry { key: String, value_seen: bool, value: StreamingValue }`: on `tag == 1`, verify `WireType::LengthDelimited` and read key via `prost::encoding::string::merge`; delegate unknown inner tags (`tag != 1 && tag != 2`) to `prost::encoding::skip_field`; on first `tag == 2` (regardless of whether `tag == 1` has arrived), set `value_seen = true` and stream into `self.value`; on duplicate `tag == 2` (`value_seen == true`, even after an empty `Value {}`), materialize `self.value` into `self.value.fallback` (only when `self.value.fallback.is_none()`, e.g., via an `ensure_fallback` helper, so a third `tag == 2` or prior `tag != 9` fallback merges onto that existing `Value` without overwriting it).
            *   `StreamingValue { array_seen: bool, array: StreamingArrayValue, fallback: Option<Value> }` (owns `StreamingArrayValue` directly so `prost::encoding::message::merge(wire_type, &mut self.array, buf, ctx)` satisfies `Default` without `&mut` borrow or `mem::take` hazards): at the top of `merge_field`, check `if let Some(fb) = &mut self.fallback { return fb.merge_field(tag, wire_type, buf, ctx); }` **before** matching `tag == 9`; on first `tag == 9` (`WireType::LengthDelimited`), set `array_seen = true` and merge into `&mut self.array`; on empty `tag == 9`, leave `StreamedCoords::Empty` with `array_seen = true` (distinguishing `Value::array(vec![])` `EmptyVector` from absent/empty `tag == 2` `!array_seen` -> `Value::default()` `MissingValueArray`); on repeated `tag == 9` or any `tag != 9` (preserving future `document.proto` `ValueType` variants while letting `Value::merge_field` skip unknown wire tags, with post-entry compaction still recovering `Vector` if valid), materialize into `self.fallback` (when `None`) and delegate via `fallback.merge_field(tag, wire_type, buf, ctx)`.
            *   `StreamingArrayValue { coords: StreamedCoords }` (`#[derive(Default)]` wrapping `enum StreamedCoords { #[default] Empty, Coords(Vec<f64>), Fallback(Vec<Value>) }`): delegate unknown inner tags (`tag != 1`) to `prost::encoding::skip_field` without discarding `StreamedCoords`; on `tag == 1`, lazily push valid non-`NaN` floats into `Coords(Vec<f64>)` (zero pre-allocation), transition to `Fallback(Vec<Value>)` on non-double, `NaN`, or element `#2,049`, and append all subsequent valid or fallback elements onto existing `StreamedCoords::Fallback(vec)`.
            *   `StreamingDoubleElement { value: f64, has_double: bool, fallback: Option<Value> }`: at the top of `merge_field`, check `if let Some(fb) = &mut self.fallback { return fb.merge_field(tag, wire_type, buf, ctx); }` **before** matching `tag == 3`; set `has_double = true` on `tag == 3`; evaluate `!self.value.is_nan()` only upon element completion (`NaN` overwritten by `1.0` stays valid); divert empty `Value {}` (`!has_double`) to `Value::default()`; and when `tag != 3` arrives, initialize `fallback = Some(if self.has_double { Value::double(self.value) } else { Value::default() })` (preserving prior valid `DoubleValue`) and decode that tag via `Value::merge_field`.
        *   Post-entry commit (`MapValue::merge_field`): store `Vector(Arc::from(vec))` when `entry.key == "value"`, `value.fallback.is_none()`, `value.array_seen`, `StreamedCoords::Coords(vec)`, and `1..=2,048` coords hold (else insert `(key, materialized_value)` into `Fields` and run `try_compact_vector()`).
        *   All other `Fields` states: verify `WireType::LengthDelimited`, merge via `hash_map::merge`, and run `try_compact_vector()`.
        *   Common `MapValue` codec contract & guards: attach `err.push("MapValue", "fields")` strictly on `tag == MAP_VALUE_FIELDS_TAG` (`1`) failures; reset to empty `Fields` in `MapValue::clear()`; add `debug_assert_invariants()` checks backed by `#[cfg(debug_assertions)] check_invariants()`.
    *   **Unit & Property (`proptest`) Suite:**
        *   *Encode / Decode Parity:* Byte-for-byte wire encode parity against an ordered Order-1 reference and semantic decode parity against a reference `HashMap<String, Value>` across Order-1, Order-2, `1`-byte / `7`-byte / `16 KiB` `Buf::chain` splits, `-0.0` / `±Infinity`, `clear()`, and second `map_value` merges.
        *   *Framing & Wire-Type Errors:* `BufferUnderflow`, truncated length prefixes allocating `0` elements, `DelimitedLengthExceeded`, invalid wire types on outer `tag == 1` / `StreamingMapEntry` `tag == 1` / `StreamingValue` `tag == 9`, invalid UTF-8 keys, and existing-`Vector` `tag == 1` mid-entry `Err` re-compaction preserving `Vector`.
        *   *Fallback, Override & Recursion Edge Cases:* Empty wire element (`!has_double`), repeated `tag == 3` (`NaN` -> `1.0`), sticky fallback (`tag != 3` followed by `tag == 3`, scalar followed by `tag == 9`, element `#2,049` -> `TooManyDimensions`, non-double followed by valid doubles), duplicate `tag == 1` / `tag == 2` / `tag == 9` (including third `tag == 2` and `tag != 9` fallback followed by `tag == 2`), absent `tag == 2`, empty `tag == 9`, `tag == 2` before `tag == 1`, third-entry `"extra"`, unknown outer/inner tags (`skip_field` preserving prior floats), identical `RecursionLimitReached` depth across Order-1, Order-2, and regular maps (wrapping encoded `MapValue` inside nested outer `Value`/`ArrayValue` frames so `Message::decode` enters `MapValue` at remaining recursion depth `3`, where `[]` passes and `[1.0]` fails), `CompactOnDrop` normal/error/panic re-compaction, bounded `Debug`, `#[should_panic(expected = "decode-only")]` coverage of `encoded_len`, `encode_raw`, and `clear` on all `4` private streaming adapters (`12` stubs), and all six `VectorFormatError` variants.
*   **Rationale:** Centralizes the encapsulated `MapValue` invariant, compact `Arc<[f64]>` representation, and chunk-safe protobuf codec behind one module.

#### 3. [`crates/googleapis/src/lib.rs`](../../crates/googleapis/src/lib.rs) (Modify)

*   **Type / Scope:** Crate Root Module Exports
*   **Proposed Changes:** Declare private `mod map_value;` and remove `classify_vector_map` from `pub use vector_ext::{...};` (retaining `MAX_VECTOR_DIMENSIONS`, `VECTOR_MAP_TYPE_KEY`, `VECTOR_MAP_TYPE_SENTINEL`, `VECTOR_MAP_VALUE_KEY`, `VectorClassification`, and `VectorFormatError`).
*   **Rationale:** Exposes `MapValue` solely through `googleapis::google::firestore::v1::MapValue` and funnels external vector classification through `MapValue::classify_vector(&self)`.

#### 4. [`crates/googleapis/src/vector_ext.rs`](../../crates/googleapis/src/vector_ext.rs) (Modify)

*   **Type / Scope:** Vector Classification and `Value` Vector Accessors
*   **Proposed Changes:**
    *   Update public `VectorClassification<'a>` to derive `Clone`, `Copy`, `Debug`, and `PartialEq` (dropping `Eq` because `f64: !Eq`) with `NotVectorMap(&'a HashMap<String, Value>) | Valid(&'a [f64]) | Invalid(VectorFormatError)`.
    *   Introduce crate-internal `pub(crate) enum RawVectorClassification<'a> { NotVectorMap, Valid(&'a [Value]), Invalid(VectorFormatError) }` and narrow `classify_vector_map(fields: &HashMap<String, Value>) -> RawVectorClassification<'_>` to `pub(crate)` (used by `MapValue::try_compact_vector` and `MapValue::classify_vector`).
    *   Update `Value::vector(coords: impl IntoIterator<Item = f64>) -> Self` to delegate `coords.into_iter().collect()` directly to `MapValue::from_coords(...)`.
    *   Update `Value::is_vector(&self) -> bool` to `O(1)` (`map.is_vector()`); add `Value::as_vector_f64(&self) -> Option<&[f64]>`; remove `Value::as_vector_values` and `Value::iter_vector_f64`.
    *   Update unit tests (`lines 121–302`) to exercise `MapValue::classify_vector`, `Value::as_vector_f64`, and all six `VectorFormatError` variants.
*   **Rationale:** Separates raw `HashMap` validation (`&[Value]`) from the public `MapValue` API (`&[f64]`) so callers borrow contiguous `&[f64]` slices directly and cannot rely on `Vec<Value>` materialization.

#### 5. [`crates/googleapis/src/value_ext.rs`](../../crates/googleapis/src/value_ext.rs) (Modify)

*   **Type / Scope:** `Value` Constructors, Accessors, Equality, and Ordering
*   **Proposed Changes:**
    *   Remove the unused `VectorClassification` and `classify_vector_map` imports.
    *   Update `Value::map(fields)` to wrap `MapValue::from(fields)` and `Value::as_map(&self)` to delegate to `map.as_fields()` (`O(1)`).
    *   Remove `Value::as_map_mut(&mut self)` and add `Value::with_map_mut<R>(&mut self, f: impl FnOnce(&mut HashMap<String, Value>) -> R) -> Option<R>` delegating to `map.with_fields_mut(f)`.
    *   Update `Value::storage_eq` (`MapValue` branch delegates to `a.storage_eq(b)`).
    *   Collapse `classify_value_type_rank` + `value_type_rank` into one `fn value_type_rank(vt: Option<&ValueType>) -> u8` (`Some(ValueType::MapValue(map)) => if map.is_vector() { 11 } else { 12 }`), update `cmp_value_type` (`MapValue` branch checks `Arc::ptr_eq`, then length-first `cmp_f64` for vectors or sorted entry comparison for `Fields`), and simplify `ValueType::eq` (`(MapValue(a), MapValue(b)) => a == b`).
    *   Migrate unit-test removed helper calls (`as_map_mut` -> `with_map_mut`, `as_vector_values`/`iter_vector_f64` -> `as_vector_f64`), and add tests covering `Arc::ptr_eq`, `-0.0 == +0.0` in `PartialEq`/`Ord`, and `-0.0 != +0.0` in `storage_eq`.
*   **Rationale:** Eliminates repeated `classify_vector_map` hash lookups on `Ord`, `PartialEq`, `storage_eq`, and `as_map` while closing direct `&mut HashMap` access.

#### 6. [`crates/googleapis/src/macros.rs`](../../crates/googleapis/src/macros.rs) (Modify)

*   **Type / Scope:** Declarative Construction Macros (`val!`, `fields!`, `doc!`)
*   **Proposed Changes:** Replace the raw `MapValue { fields }` struct literal in `val!({ $($entries:tt)* })` (lines 42–52) with `$crate::google::firestore::v1::Value::map($crate::fields!({ $($entries)* }))`, and add a unit test confirming `val!({ "__type__": "__vector__", "value": [1.0, 2.0] })` compacts to `Vector`.
*   **Rationale:** Keeps `val!({ ... })` compiling once `MapValue.fields` is private and ensures vector maps constructed via macro obey the `Fields` invariant.

#### 7. [`crates/googleapis/src/ser/mod.rs`](../../crates/googleapis/src/ser/mod.rs) (Modify)

*   **Type / Scope:** ProtoJSON `serde::Serialize` and `serde::Deserialize`
*   **Proposed Changes:**
    *   Implement `Serialize for MapValue`: serialize `Fields(fields)` using the existing `serialize_sorted_map` helper (`{"fields": ...}`, emitting `{"fields":{}}` for empty maps); serialize `Vector(coords)` directly via private stack `Serialize` adapters streaming `"__type__"` then `"value"` using the existing `ProtoDoubleRef` helper with zero `MapValue`-side heap allocations.
    *   Implement `Deserialize for MapValue` via a new private `#[derive(Deserialize, Default)] #[serde(rename_all = "camelCase", default)] struct MapValueDe` using the existing `deserialize_null_default` helper on `fields`, returning `Ok(MapValue::from(helper.fields))` (preserving derived duplicate `"fields"` key rejection).
*   **Rationale:** Replaces the removed `build.rs` `MapValue` serde attributes with zero-allocation vector ProtoJSON streaming while keeping REST and Web UI JSON wire parity (`{"fields":{}}`, `{"fields": null}`, ignored unknown outer keys, and `{"fields": {"k": null}}` rejection).

#### 8. [`crates/googleapis/src/ser/tests.rs`](../../crates/googleapis/src/ser/tests.rs) (Modify)

*   **Type / Scope:** ProtoJSON Unit / Property Tests
*   **Proposed Changes:**
    *   Update the stale `// All 10 build.rs derived structs...` comment at line 690 to `9 build.rs derived structs` (+ manual `MapValue`).
    *   Add tests asserting empty `MapValue::default()` emits `{"fields":{}}`, unknown outer keys are ignored, `Vector` serialization streams `"__type__"` before `"value"` with exact numeric `-0.0` and string `"Infinity"` / `"-Infinity"` formatting, both Order-1 and Order-2 JSON vector inputs deserialize into `Vector`, and malformed JSON vector maps stay in `Fields`.
*   **Rationale:** Verifies REST ProtoJSON compatibility for regular maps, empty maps, valid vectors, and malformed vectors and keeps test comments accurate.

#### 9. [`crates/emulator-database/src/database/field_path.rs`](../../crates/emulator-database/src/database/field_path.rs) (Modify)

*   **Type / Scope:** Field-Path Traversal and Mutation
*   **Proposed Changes:**
    *   Remove the explicit `'a` lifetime parameter (no longer needed once references are not returned) from both `FieldPath::transform_value` (`fields: &mut HashMap<String, Value>`, returning `()`) and `FieldPath::try_transform_value` (`fields: &mut HashMap<String, Value>`, returning `Result<(), E>`).
    *   Handle the single-segment `[key]` fast path directly without recursing, keep `set_value` delegating to `transform_value` and `transform_value` delegating to `try_transform_value`, and rewrite multi-segment `delete_value` and `try_transform_value` recursively over `&[String]` segments using `Value::with_map_mut` (relying on `CompactOnDrop`).
    *   Add unit tests for: deleting `"extra"` from an `ExtraneousEntries` map re-compacting it into `Vector`, transforming a malformed vector's `"value"` into valid doubles re-compacting it, early `Err` returns preserving the `Fields` invariant across ancestor maps, and atomic `Vector` behavior across `get_value` (child subpath returns `None`), `delete_value` (child subpath returns `None` without mutation), and `set_value` / `try_transform_value` (child subpath replaces non-map parent `Vector` with a new nested map while leaving top-level replacement intact).
*   **Rationale:** Enforces the `MapValue` invariant across all nested field-path writes/deletes without forcing deep clones on `set_value` or array transforms.

#### 10. [`crates/emulator-database/src/database/commit.rs`](../../crates/emulator-database/src/database/commit.rs) (Modify)

*   **Type / Scope:** Document Write Transform Application
*   **Proposed Changes:** Update `ValidatedTransformOp::Increment` in `apply_transform` (lines 686–688) so the `field_path.transform_value(fields, |cur| ...)` (`impl FnOnce(Option<Value>) -> Value`) closure assigns `out = next.clone()` into a local outer binding before returning `next`.
*   **Rationale:** Adapts the sole caller that reads the transformed value after `FieldPath::transform_value` switches to returning `()`, keeping zero extra clones on `set_value`, `AppendMissingElements`, and `RemoveAllFromArray`.

#### 11. [`crates/emulator-database/src/database/vector.rs`](../../crates/emulator-database/src/database/vector.rs) (Modify)

*   **Type / Scope:** Vector Extraction, Validation, and Distance Kernels
*   **Proposed Changes:**
    *   Remove the unused `classify_vector_map` import (`vector.rs#L4`) and replace `extract_vector_coords` with `pub(crate) fn extract_vector<M: Into<String>>(value: &Value, on_not_vector: impl FnOnce(&Value) -> M) -> Result<&Arc<[f64]>>` (with lifetime elision). Match `Some(ValueType::MapValue(map))`, check `map.as_vector_arc()` first (`Some(arc) => return Ok(arc)` in `O(1)`), and call `map.classify_vector()` only on `None` to distinguish `VectorClassification::Invalid(err)` from `VectorClassification::NotVectorMap(_)`. The returned `&Arc<[f64]>` auto-derefs to `&[f64]` for pipeline callers and clones via `Arc::clone` in `O(1)` inside `validate_query_vector -> Result<Arc<[f64]>>`.
    *   Rewrite `validate_query_vector_for_measure(query: &[f64], measure: DistanceMeasure, enterprise_edition: bool) -> Result<()>` (where `false` selects Standard Edition and `true` selects Enterprise Edition) to return `Ok(())` for `Euclidean` and `DotProduct`, and run a single left-to-right `Cosine` pass checking `if !all_finite || !norm_sq.is_finite()` (`InvalidArgument("cosine_distance(...) result is NaN.")`) before `norm_sq == 0.0` (`FailedPrecondition("Cannot compute cosine distance against a vector with a magnitude of zero.")` on Standard / `InvalidArgument("cosine_distance(...) result is NaN.")` on Enterprise), preserving `[1e100, 0.0]` validity, `1e-200^2 == 0.0` underflow, and `1e200^2` overflow parity.
    *   Extract a private left-to-right `Cosine` accumulation helper shared by `compute_distance` and `compute_standard_candidate_distance`, parameterized on whether to check candidate finiteness during the pass.
    *   Update `compute_distance(measure, a: &[f64], b: &[f64])` to operate directly on `&[f64]` slices in exact left-to-right IEEE-754 order (preserving `"{}(...) result is NaN.", measure.fn_name()` and `-0.0 -> 0.0` across all three measures).
    *   Add `compute_standard_candidate_distance(measure, query: &[f64], candidate: &[f64]) -> Result<Option<f64>>` asserting at **function entry** (before any early return): unconditional `debug_assert_eq!(query.len(), candidate.len())`, and `debug_assert!(measure != DistanceMeasure::Cosine || validate_query_vector_for_measure(query, measure, false).is_ok())` (since `Euclidean`/`DotProduct` queries permit `0.0` and `±Infinity`). Then:
        *   If any candidate element is non-finite (checked in a single fused pass inside the `Cosine` helper, or before delegating `Euclidean`/`DotProduct`), return `Ok(None)` immediately (skipping `[0.0, f64::INFINITY]` before `InvalidArgument` and skipping Standard `Euclidean`/`DotProduct` `+Infinity` query vs. `+Infinity` candidate).
        *   In the `Cosine` branch: check candidate zero magnitude `if norm_b_sq == 0.0` (with defensive `|| norm_a_sq == 0.0` pre-validated by the entry `debug_assert!`) returning `Err(FailedPrecondition("Cannot compute cosine distance against a vector with a magnitude of zero."))` (covering `[0.0, 0.0]` and underflowing `[1e-200, 0.0]` before `dist.is_nan()`), then `if dist.is_nan() { return Err(InvalidArgument("cosine_distance(...) result is NaN.")); }`, then normalize `-0.0` -> `0.0`.
        *   In the `Euclidean`/`DotProduct` branches (when all candidate coordinates are finite): delegate to `compute_distance(measure, query, candidate).map(Some)`, preserving `"euclidean_distance(...) result is NaN."` / `"dot_product(...) result is NaN."` (`0.0 * f64::INFINITY = NaN`) and `-0.0 -> 0.0`.
    *   Remove private `has_zero_norm` (its sole caller was `compute_query_distance`) and `compute_query_distance` (zero remaining production callers in `vector.rs` / `query.rs`).
    *   **Migrate existing unit tests:** convert iterator-based `compute_distance` calls to slice inputs, migrate `compute_query_distance` checks to `compute_standard_candidate_distance` and `compute_distance`, update `validate_query_vector` assertions for `Arc<[f64]>`, and update `extract_vector_coords` tests to `extract_vector` slice comparisons.
    *   **Add new edge-case tests:** verify `[0.0, f64::INFINITY]` skipping (`Ok(None)`), `[1e-200, 0.0]` underflow `FailedPrecondition`, `[0.0, 0.0]` `FailedPrecondition`, Standard `DotProduct` `+Infinity` query vs. `[0.0, 0.0]` returning `"dot_product(...) result is NaN."`, Standard `Euclidean`/`DotProduct` `+Infinity` query vs. `+Infinity` candidate returning `Ok(None)`, and `Arc::ptr_eq` sharing from `extract_vector` / `validate_query_vector`.
*   **Rationale:** Eliminates `96`-byte strided scans, per-candidate query re-validation, the duplicate `compute_query_distance` helper, duplicate Cosine loops, and redundant `Vec<f64>` query copies while preserving exact IEEE-754 left-to-right summation and Standard/Enterprise error parity.

#### 12. [`crates/emulator-database/src/database/query/find_nearest.rs`](../../crates/emulator-database/src/database/query/find_nearest.rs) (Modify)

*   **Type / Scope:** `FindNearest` Query Specification
*   **Proposed Changes:** Change `pub query_vector: Vec<f64>` to `pub query_vector: Arc<[f64]>` and update `FindNearest::new(..., query_vector: impl Into<Arc<[f64]>>, ...)`.
*   **Rationale:** Allows `FindNearest::try_from_proto` to share the decoded query vector's `Arc<[f64]>` in `O(1)` and makes `FindNearest::clone()` (and the `query_vector` copy inside `Query::clone()`) `O(1)` while preserving `vec![...]` ergonomics in callers and tests.

#### 13. [`crates/emulator-database/src/database/query.rs`](../../crates/emulator-database/src/database/query.rs) (Modify)

*   **Type / Scope:** Structured Query Validation and `findNearest` Candidate Evaluation
*   **Proposed Changes:**
    *   Remove `classify_vector_map` import; update `validate_query_operand_value` to match `map.classify_vector()`, recursing over `fields` on `VectorClassification::NotVectorMap(fields)` (preserving Standard-Edition `NaN` operand acceptance and rank-12 comparison).
    *   Update `evaluate_find_nearest_candidate` to call `v.as_vector_f64()` and dispatch to `vector::compute_standard_candidate_distance` (Standard Edition) or `vector::compute_distance` (Enterprise Edition) while preserving `distance_threshold` and Standard default-bound checks (`dist < f64::INFINITY` for Euclidean/Cosine; `dist > f64::NEG_INFINITY` for DotProduct when `distance_threshold` is `None`).
*   **Rationale:** Removes redundant vector classification and fuses Standard Edition candidate filtering and distance evaluation into one contiguous `&[f64]` pass.

#### 14. [`crates/emulator-database/src/database/query/tests.rs`](../../crates/emulator-database/src/database/query/tests.rs) (Modify)

*   **Type / Scope:** Query Unit Tests
*   **Proposed Changes:** Update the empty `vec![]` in `FindNearest::new` at line 282 to `Vec::<f64>::new()`, and add unit tests verifying Standard Edition `findNearest` omits `[0.0, f64::INFINITY]` without returning `InvalidArgument` (via `compute_standard_candidate_distance` returning `Ok(None)`), rejects `[0.0, 0.0]` and `[1e-200, 0.0]` with `FailedPrecondition`, and shares `query_vector` via `Arc::ptr_eq` across `Query::clone()`.
*   **Rationale:** Verifies the fused Standard Edition candidate loop and `Arc<[f64]>` query-plan sharing directly at the query layer.

#### 15. [`crates/emulator-database/src/database/validation.rs`](../../crates/emulator-database/src/database/validation.rs) (Modify)

*   **Type / Scope:** Document Write Validation
*   **Proposed Changes:** Remove `classify_vector_map` import and update `validate_writable_value` (`ValueType::MapValue(map)` arm) to match `map.classify_vector()`, delegating `VectorClassification::NotVectorMap(fields)` to `validate_writable_fields(fields)`.
*   **Rationale:** Makes valid-vector write validation `O(1)` and eliminates raw `map.fields` access.

#### 16. [`crates/emulator-database/src/database/pipeline/find_nearest.rs`](../../crates/emulator-database/src/database/pipeline/find_nearest.rs) (Modify)

*   **Type / Scope:** Enterprise Pipeline `find_nearest` Stage
*   **Proposed Changes:** Replace `vector::extract_vector_coords` with `vector::extract_vector` (returning `&Arc<[f64]>` at line 91), remove the redundant `&` at line 107 (`vector::validate_query_vector_for_measure(query_vector, distance_measure, true)?;`, avoiding `clippy::needless_borrow`), and replace `v.iter_vector_f64()` with `v.as_vector_f64()`, passing slices to `vector::compute_distance`.
*   **Rationale:** Eliminates query-vector copying and strided `Value` iteration inside Enterprise pipeline vector search.

#### 17. [`crates/emulator-database/src/database/pipeline/function.rs`](../../crates/emulator-database/src/database/pipeline/function.rs) (Modify)

*   **Type / Scope:** Enterprise Pipeline Vector Functions (`cosine_distance`, `euclidean_distance`, `dot_product`, `vector_length`)
*   **Proposed Changes:** Update `eval_vector_distance` to extract `&[f64]` via `as_vector_f64()` and update `eval_vector_length` to compute `v.as_vector_f64().map(<[f64]>::len)` instead of `v.as_vector_values()`.
*   **Rationale:** Migrates pipeline expression functions to contiguous `&[f64]` evaluation without expanding `Value`'s public API with a single-use `vector_len` method.

#### 18. [`crates/emulator-database/src/snapshot/codec/tests.rs`](../../crates/emulator-database/src/snapshot/codec/tests.rs) (Modify)

*   **Type / Scope:** `.fsemu` v1 Snapshot Codec Tests
*   **Proposed Changes:** Add tests verifying: (a) deterministic Order-1 export and round-trip of 1D, 1,536D, `-0.0`, and `±Infinity` vectors passing `SnapshotEncoder::write_frame_raw`'s exact `actual_len == payload_len` assertion, and (b) decoding a hand-encoded legacy Order-2 (`"value"` before `"__type__"`) `.fsemu` v1 document frame compacts into a valid `Vector` with exact storage equality.
*   **Rationale:** Verifies `.fsemu` v1 backward compatibility for legacy Order-2 snapshots and exact `encoded_len` parity on export.

#### 19. [`crates/emulator-tests/src/suites/vector_search/writes.rs`](../../crates/emulator-tests/src/suites/vector_search/writes.rs) (Modify)

*   **Type / Scope:** Black-Box gRPC Wire Tests
*   **Proposed Changes:**
    *   Remove the unused `value::ValueType` import.
    *   Update `raw_map` (lines 20–26; call sites across lines 97–166 remain compatible via the updated helper signature) to use `Value::map(fields)` and update lines 66–69 from `: Vec<f64>` + `.iter_vector_f64().collect()` to `.as_vector_f64()`.
    *   Add a black-box chunked wire test using an in-file `InjectRawBody` Tower `Service` wrapper (matching [`http_and_multiplex.rs#L1130-L1152`](../../crates/emulator-tests/src/suites/http_and_multiplex.rs#L1130-L1152)) around `emulator_grpc::service(db.project())` with `FirestoreClient::with_origin`, replacing outgoing request bodies with `tonic::body::Body::new(axum::body::Body::from_stream(tokio_stream::iter(chunks.into_iter().map(Ok::<_, Infallible>))))` (`Result<Bytes, Infallible>` items) containing manually encoded 5-byte gRPC-framed (`[0u8; 1] + len.to_be_bytes()`) Order-2 (`"value"` before `"__type__"`) `CommitRequest` (unary `Commit`) and `RunQueryRequest` payloads split across `<= 16 KiB` chunks (`> 16 KiB` 1,536D vector), asserting identical read/query responses and `-0.0` bit preservation.
*   **Rationale:** Migrates the sole raw `MapValue { fields }` literal and `.iter_vector_f64()` call outside `googleapis` / `emulator-database`, and validates end-to-end gRPC handling of Order-2 and multi-frame (`> 16 KiB`) vector messages without altering the test harness.

#### 20. [`docs/designs/emulator-benchmarking-suite.md`](./emulator-benchmarking-suite.md) (Modify)

*   **Type / Scope:** Historical Design Document Correction
*   **Proposed Changes:**
    *   Correct stale `104 B` `size_of::<Value>()` figures (leaving macOS's `104`-byte `sun_path` limit on line 241 unchanged): update line 26 to `96 bytes` (`12×` raw `f64`, `11×` overhead, `88` extra bytes per coordinate, annotating its multi-pass Cosine reference relative to PR 1's fused pass), line 39 to `96 B`, line 267 from `104-byte` / `estimated ~350–380 MiB peak` to `96-byte` / `estimated ~330–360 MiB peak` (retaining `"estimated"`), and line 513 from `× 104 B` / `~320 MiB` to `× 96 B` / `~300 MiB` `Vec<Value>` buffers, and annotate line 514 (`"Standard 4-pass Cosine scan"` — reflecting baseline `classify_vector_map` coordinate unpacking, finiteness check, `has_zero_norm` scans, and `compute_distance`).
    *   Add a top-level `> [!NOTE]` supersession banner linking to `./compact-vector-memory.md` noting PR 1 replaces `MapValue`'s uncompacted vector representation and fuses Standard Cosine scanning.
*   **Rationale:** Removes conflicting layout numbers across repository design docs while retaining existing estimate qualifiers and clarifying the baseline four-pass Cosine label.

#### 21. [`docs/designs/vector-search.md`](./vector-search.md) (Modify)

*   **Type / Scope:** Historical Design Document Correction
*   **Proposed Changes:**
    *   Correct stale `104 B` `size_of::<Value>()` figures at lines 270 (`~192 KiB` for `2,048D`), 303 (`~1.83 GiB` [`1,875 MiB`] for `10,000 × 2,048` at `96 B`/element), 306 (`~192 KiB` per update), and 319 (`~192 KiB` for `2,048D` at `96 B`/element, marking `"Store vectors as Arc<[f64]>"` as implemented in PR 1).
    *   Add a top-level `> [!NOTE]` supersession banner linking to `./compact-vector-memory.md` stating PR 1 replaces uncompacted `MapValue` storage, `build.rs` `MapValue` serde attributes, `classify_vector_map`, `as_vector_values`, `iter_vector_f64`, `as_map_mut`, `FindNearest.query_vector: Vec<f64>`, `compute_query_distance`, and `classify_value_type_rank`.
*   **Rationale:** Updates stale `104 B` layout numbers and marks historical vector symbols superseded by PR 1 without brittle per-line cross-references.

#### 22. [`docs/designs/value-partial-eq.md`](./value-partial-eq.md) (Modify)

*   **Type / Scope:** Historical Design Document Cross-Reference
*   **Proposed Changes:** Add a top-level `> [!NOTE]` supersession banner linking to `./compact-vector-memory.md` noting PR 1 replaces `prost`-derived `MapValue` with encapsulated `MapValue` (`Arc<[f64]>`, `O(1)` rank via `value_type_rank`, `Arc::ptr_eq` fast paths, and `MapValue::storage_eq` instead of `a.fields`, `classify_vector_map`, and `classify_value_type_rank`).
*   **Rationale:** Keeps the equality/ordering design doc synchronized with the encapsulated `MapValue` representation via a single non-brittle banner.

#### 23. [`docs/designs/structured-query-filters-and-validation.md`](./structured-query-filters-and-validation.md) (Modify)

*   **Type / Scope:** Historical Design Document Cross-Reference
*   **Proposed Changes:** Add a top-level `> [!NOTE]` supersession banner linking to `./compact-vector-memory.md` noting PR 1 moves query vector extraction and operand classification onto `MapValue::as_vector_arc()` / `MapValue::classify_vector()` instead of `googleapis::classify_vector_map`.
*   **Rationale:** Aligns the query-validation design doc with current `googleapis` and `vector.rs` APIs via a single top-level note.

#### 24. [`crates/googleapis/README.md`](../../crates/googleapis/README.md) (Modify)

*   **Type / Scope:** Crate Documentation
*   **Proposed Changes:**
    *   **Interface:** Add `map_value.rs` to the `src/` module list.
    *   **Invariants & Side Effects:** Document `.extern_path(".google.firestore.v1.MapValue", "crate::map_value::MapValue")`, removal of `build.rs` `MapValue` serde attributes, and `$OUT_DIR/google.firestore.v1.rs` `pub use crate::map_value::MapValue;` injection.
*   **Rationale:** Keeps crate-level architecture and build invariants synchronized with `build.rs`.

#### 25. [`crates/googleapis/src/README.md`](../../crates/googleapis/src/README.md) (Modify)

*   **Type / Scope:** Subsystem Source Documentation
*   **Proposed Changes:**
    *   **Overview:** Add the `.extern_path` replacement `MapValue` (`map_value.rs`) alongside extended generated types.
    *   **Interface:** Remove `classify_vector_map` from `[lib.rs:googleapis]` crate-level re-exports and note the preserved `google::firestore::v1::MapValue` path; update `macros.rs` (`val!`) notes to reflect `Value::map` / `MapValue::from` compaction; move `MapValue` from the `build.rs`-derived serde list to manual `[ser/mod.rs]`; add `[map_value.rs:MapValue]`; update `[vector_ext.rs]` (`VectorClassification<'a>` without `Eq`, narrowed `pub(crate)` `classify_vector_map`, added `Value::as_vector_f64`, removed `as_vector_values`/`iter_vector_f64`); and update `[value_ext.rs:Value]` (`with_map_mut`, removed `as_map_mut`).
    *   **Invariants:** Update `10` -> `9` `build.rs`-derived types under `[ser/mod.rs:serialize_sorted_map]` & `[ser/mod.rs:deserialize_null_default]` and scope `serialize_sorted_map` to `Document.fields`, regular `MapValue::Fields`, and `AggregationResult.aggregate_fields` while noting `MapValue::Vector` streams `"__type__"` before `"value"` directly without calling `serialize_sorted_map`; update `[vector_ext.rs:classify_vector_map]` / `[map_value.rs:MapValue]` invariant notes and `with_map_mut` drop-time re-compaction; replace `[value_ext.rs:classify_value_type_rank]` with `[value_ext.rs:value_type_rank]` / `[value_ext.rs:Ord]`.
*   **Rationale:** Reflects every public API, symbol, and invariant change inside `crates/googleapis/src/`.

#### 26. [`crates/emulator-database/src/database/README.md`](../../crates/emulator-database/src/database/README.md) (Modify)

*   **Type / Scope:** Subsystem Documentation
*   **Proposed Changes:**
    *   **Interface:** Update `[field_path.rs:FieldPath]` (`transform_value` / `try_transform_value` returning `()` / `Result<(), E>` via `with_map_mut`) and `[vector.rs]` helpers (`extract_vector`, `validate_query_vector`, `validate_query_vector_for_measure`, `compute_distance`, `compute_standard_candidate_distance`; removing `extract_vector_coords`, `has_zero_norm`, and `compute_query_distance`).
    *   **Invariants:** Remove `[vector.rs:compute_query_distance]` and attribute Standard Edition `FailedPrecondition` / `InvalidArgument` / non-finite candidate skipping to `[vector.rs:validate_query_vector_for_measure]` and `[vector.rs:compute_standard_candidate_distance]`.
*   **Rationale:** Keeps database subsystem documentation aligned with the updated `FieldPath` and `vector.rs` interfaces and invariants.

#### 27. [`crates/emulator-database/src/database/query/README.md`](../../crates/emulator-database/src/database/query/README.md) (Modify)

*   **Type / Scope:** Subsystem Documentation
*   **Proposed Changes:** Under **Interface**, update `[find_nearest.rs:FindNearest]` `pub query_vector` from `Vec<f64>` to `Arc<[f64]>` and document `impl Into<Arc<[f64]>>` on `FindNearest::new`.
*   **Rationale:** Keeps query module interface documentation accurate.

#### 28. [`crates/emulator-database/src/database/pipeline/README.md`](../../crates/emulator-database/src/database/pipeline/README.md) (Modify)

*   **Type / Scope:** Subsystem Documentation
*   **Proposed Changes:** Under **Invariants**, attribute `Value::as_vector_f64` `&[f64]` slice extraction to `[function.rs:evaluate]` and both `vector::extract_vector` and `Value::as_vector_f64` to `[find_nearest.rs:execute]`.
*   **Rationale:** Keeps Enterprise pipeline invariants aligned with `&[f64]` vector extraction.

### Verification Plan

*   **Compilation & Layout Assertions:**
    *   `cargo build --no-default-features` (omitting the default `ui` feature) and `cargo build --workspace --all-targets --all-features` pass with zero warnings, validating 64-bit `const` layout assertions (`size_of::<MapValue>() == 48`, `size_of::<Value>() == 96`), `build.rs`'s `!contents.contains("pub struct MapValue")` check, and `unsafe_code = "forbid"`.
*   **Formatting & Static Analysis:**
    *   `just fmt-check` (`cargo +nightly fmt --all --check`).
    *   `just lint` (`just clippy` across all targets and features with `-D warnings`, `just sdk-lint` [ESLint + Prettier + `tsc`], and `just ui-check`).
*   **Unit, Property, Snapshot, Wire, and Web UI Tests:**
    *   `just test` (workspace `nextest` with default features and `--no-default-features`, plus doctests, including `googleapis` `map_value` / `vector_ext` / `value_ext` / `ser` tests, `emulator-database` `field_path` / `vector` / `query` / `snapshot` tests, `emulator-tests` Order-2 black-box chunked wire tests, and `emulator-bench` `Smoke`-scale CI checks).
    *   `just ui-test` (`node --test ui/tests/*.test.mjs`).
*   **Cloud Firestore SDK Conformance Gate:**
    *   Per [`AGENTS.md`](../../AGENTS.md), run `cargo build --no-default-features` inside the sandbox first, then execute `just sdk-test` outside the sandbox (`127.0.0.1:8080`) across Standard, Enterprise optimistic, and Enterprise pessimistic transaction concurrency modes.
    *   Full CI-equivalent gate: `just` (`fmt-check`, `lint`, `test`, `ui-test`, `sdk-test`).
*   **Coverage & Targeted Mutation Checks:**
    *   `just cov googleapis` and `just cov emulator-database` (`cargo llvm-cov nextest`) confirming new and modified lines/regions in `map_value.rs`, `ser/mod.rs`, `field_path.rs`, and `vector.rs` are covered.
    *   Run `just mutants googleapis crates/googleapis/src/map_value.rs` (`cargo mutants` exits non-zero if any unexcluded mutant survives); verify the `12` decode-only adapter `unimplemented!("decode-only")` stubs (`encoded_len`, `encode_raw`, `clear`) are killed by their `#[should_panic(expected = "decode-only")]` unit tests, and triage `./tmp/mutants/mutants.out` to confirm `< 5%` total missed mutants (all benign/equivalent—e.g., `fmt::Debug` or redundant `debug_assert!`—with zero unaddressed codec/guard survivors).
*   **Benchmark Verification:**
    *   Capture post-change measurements across all 21 scenarios: `just bench-save after`.
    *   Render full 21-scenario comparison report: `just bench-compare before after`.
    *   Acceptance criteria against the `before` baseline captured on unmodified baseline commit `5d05b8f`:
        *   `vectors/storage_partial_update/standard` (`Suite 2`): lower Retained RAM (analytical `~300.0 MiB` vector-buffer contribution dropping to `~1.17 MiB` = `100 × 12.02 KiB`), Peak RAM, Alloc Churn, and latency.
        *   Remaining `Suite 2` (`vectors`) scenarios: lower Peak RAM, Alloc Churn, and latency across all 5 remaining scenarios (eliminating `140.6 MiB` of upfront vector-buffer copies on `vectors/find_nearest_pipeline/enterprise`, replacing `1,536`-dimension query-vector `Vec<Value>` decode churn [`383.6 KiB` churn / `192.00 KiB` peak] with `Vec<f64>` -> `Arc::from(vec)` [`43.98 KiB` churn / `28.02 KiB` peak / `12.02 KiB` live `Arc`], and replacing `768`-dimension `vectors/find_nearest_euclidean_prefilter/standard` query-vector decode churn [`191.6 KiB` churn / `96.00 KiB` peak] with `21.98 KiB` churn / `14.02 KiB` peak / `6.02 KiB` live `Arc`).
        *   `Suite 1` (`mvcc`): exact `0 B` (`0.0%`) deterministic DHAT heap delta with zero added heap allocations on regular maps (`mvcc/partial_update_untouched/standard` unchanged).
        *   `Suite 3` (`queries`): `0.0%` rounded deterministic DHAT heap delta (accommodating the expected `~8 B` reduction per `Box<Query>` from shrinking `FindNearest.query_vector`).
        *   `Suite 4` (`listeners`) and `Suite 5` (`multi_service`): DHAT Peak RAM, Retained RAM, and Alloc Churn deltas `<= 5%` at comparable `aborted_retries` (any `> 5%` delta triggers manual `just bench-profile` stack attribution confirming zero added `MapValue` allocations).
        *   Criterion latencies across Suites 1, 3, 4, and 5: classified as `~noise` or faster (`zero slower verdicts`).
    *   Run `just bench-profile vectors/storage_partial_update/standard` and `just bench-profile vectors/find_nearest_cosine/standard` if DHAT `Alloc Churn` or `Peak RAM` misses expectations, verifying zero unexpected Order-2 compaction or de-compaction allocations in DHAT stack traces.

--------------------------------------------------------------------------------

<!-- Provenance: Indicates initial structural drafting via EGM. -->

*Drafted with EGM*
