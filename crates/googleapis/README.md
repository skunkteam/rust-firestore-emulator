# googleapis

## Overview
Rust crate that compiles the upstream Google Firestore v1 Protocol Buffers (`include/google/firestore/v1/firestore.proto`) into server-side (and optional `client`-gated) `tonic`/`prost` types at build time and layers Firestore-specific Rust domain extensions, `From<T> for Value` conversions, declarative `val!`/`fields!`/`doc!` macros, `serde` ProtoJSON attributes, and ordering/aggregation traits on top.

## Interface
- `[Cargo.toml:googleapis]`: Rust library crate exporting compiled Google Firestore v1 and protobuf well-known types, declarative construction macros, and domain extension traits/methods. Defines optional Cargo feature `client = ["tonic/channel", "tonic/gzip", "tonic-prost-build/transport"]` (`default = []`) to gate `FirestoreClient` generation for test/client consumers.
- `[build.rs:main]`: Cargo build script invoking `tonic_prost_build` to compile `include/google/firestore/v1/firestore.proto` into `googleapis.rs`.
- Subdirectories:
  - [`./src/README.md`](./src/README.md): Crate root module (`lib.rs`), declarative macros (`macros.rs`), encapsulated `MapValue` (`map_value.rs`), and extension implementations (`ser/mod.rs`, `ser/tests.rs`, `timestamp_ext.rs`, `transaction_options_ext.rs`, `value_ext.rs`, `vector_ext.rs`).

## Invariants
- `[build.rs:main]`: Generates gRPC client stubs only when `feature = "client"` is active (`.build_client(cfg!(feature = "client"))`), compiles protobuf well-known types (`.compile_well_known_types(true)`), maps `bytes_value` protobuf fields to `prost::bytes::Bytes` (`.bytes("bytes_value")`), replaces generated `.google.firestore.v1.MapValue` with `crate::map_value::MapValue` (`.extern_path(".google.firestore.v1.MapValue", "crate::map_value::MapValue")`), and derives `PartialOrd`/`Ord` on `google.protobuf.Timestamp` (`.type_attribute(".google.protobuf.Timestamp", "#[derive(PartialOrd, Ord)]")`).
- `[build.rs:main]`, `[build.rs:reexport_extern_map_value]` & `[build.rs:strip_partial_eq_derives]`: Attaches `serde` attributes across the 9 remaining serializable Firestore v1 container/request/response types (removing `build.rs` `MapValue` serde attributes in favor of manual `crate::ser` codecs alongside the other hand-written implementations under both `--no-default-features` and `--all-features`), strips `prost`'s derived `PartialEq` from `Value` and `value::ValueType` in `google.firestore.v1.rs` and `LatLng` in `google.r#type.rs` (`assert_eq!(..., 1)`) so `crate::value_ext` can provide Firestore-semantic `PartialEq` implementations, asserts `!contents.contains("pub struct MapValue")` in `$OUT_DIR/google.firestore.v1.rs`, and appends `pub use crate::map_value::MapValue;` so `googleapis::google::firestore::v1::MapValue` remains at its generated path.
- `[src/value_ext.rs:Value::storage_eq_with_stack]` & `[src/map_value.rs:MapValue::storage_eq_with_stack]`: Exact wire-storage equality across `Value` and `MapValue` (`Value::storage_eq`, `Value::storage_eq_with_stack`, `Value::fields_storage_eq`, `MapValue::storage_eq`, `MapValue::storage_eq_with_stack`) traverses nested containers via an explicit iterative stack with safe pointer fast paths (`bytes::Bytes` `(as_ptr, len)` and `Arc::ptr_eq` on compact `Arc<[f64]>` vectors) and zero `unsafe` or explicit outlives bounds.
- `[Cargo.toml:lints.rust]`: Forbids unsafe code (`unsafe_code = "forbid"`) and explicit outlives requirements (`explicit_outlives_requirements = "forbid"`), and disables doctests (`[lib] doctest = false`) to accommodate upstream protobuf doc comments.

## Side Effects
- `[build.rs:main]`: Reads `.proto` definitions from the `include/` directory at build time, writes generated Rust files (`googleapis.rs`, `google.firestore.v1.rs`, `google.r#type.rs`, etc.) to Cargo's `OUT_DIR`, and patches `google.firestore.v1.rs` (stripping `PartialEq` derives and injecting `pub use crate::map_value::MapValue;`) and `google.r#type.rs` in place.

## Verification
- Run: `cargo test -p googleapis`
