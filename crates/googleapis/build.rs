use std::{
    env, fs,
    path::{Path, PathBuf},
};

use prost::Message;
use prost_types::{
    DescriptorProto, FileDescriptorSet,
    field_descriptor_proto::{Label, Type},
};

/// Applies exact string replacements to generated code. Used for:
///
/// - Stripping `prost-build`'s derived `PartialEq` from `Value`, `value::ValueType`, and `LatLng`
///   so `crate::value_ext` can implement Firestore-semantic equality (`1 == 1.0`, `-0.0 == +0.0`,
///   `NaN == NaN`) consistent with `Ord` (`a == b` iff `a.cmp(b) == Equal`).
/// - Adding `Write.operation.verify` (`string`, tag 5), which the published protos omit but the web
///   and mobile client SDKs send for every document a transaction read without writing it.
///
/// These replacements are coupled to `prost-build`'s exact generated attribute order and
/// formatting; the `assert_eq!` fails the build immediately if a future `prost-build` upgrade
/// alters that layout (#234).
fn replace_generated(path: &Path, replacements: &[(&str, &str)]) {
    let mut contents = fs::read_to_string(path)
        .unwrap_or_else(|e| panic!("failed to read {}: {e}", path.display()));
    for &(target, replacement) in replacements {
        assert_eq!(
            contents.matches(target).count(),
            1,
            "expected exactly one match for `{target}` in {}",
            path.display()
        );
        contents = contents.replace(target, replacement);
    }
    fs::write(path, contents).unwrap_or_else(|e| panic!("failed to write {}: {e}", path.display()));
}

/// Asserts that `prost-build` omitted each `.extern_path` struct declaration and re-exports the
/// replacement Rust type in `google.firestore.v1` so generated paths and glob imports stay intact.
fn reexport_extern_types(path: &Path, externs: &[(&str, &str)]) {
    let mut contents = fs::read_to_string(path)
        .unwrap_or_else(|e| panic!("failed to read {}: {e}", path.display()));
    for &(struct_name, rust_path) in externs {
        let braced = format!("pub struct {struct_name} {{");
        let unit = format!("pub struct {struct_name};");
        assert!(
            !contents.contains(&braced) && !contents.contains(&unit),
            "expected prost-build to omit `pub struct {struct_name}` in {} via .extern_path",
            path.display()
        );
        if !contents.ends_with('\n') {
            contents.push('\n');
        }
        contents.push_str(&format!("pub use {rust_path};\n"));
    }
    fs::write(path, contents).unwrap_or_else(|e| panic!("failed to write {}: {e}", path.display()));
}

/// Asserts that `prost-build` boxed `ValueType::FunctionValue` (configured via `.boxed`),
/// failing the build on all target pointer widths. `prost-build` ignores unmatched `.boxed`
/// paths (including omitted `.value_type`), and `src/map_value.rs`'s size checks are 64-bit-only.
fn assert_boxed_function_value(path: &Path) {
    const EXPECTED: &str = "FunctionValue(::prost::alloc::boxed::Box<super::Function>)";
    let contents = fs::read_to_string(path)
        .unwrap_or_else(|e| panic!("failed to read {}: {e}", path.display()));
    assert_eq!(
        contents.matches(EXPECTED).count(),
        1,
        "expected `{EXPECTED}` exactly once in {} via .boxed",
        path.display()
    );
}

type ExpectedField<'a> = (&'a str, i32, Label, Type, Option<&'a str>, &'a str);

fn assert_message_shape(
    msg: &DescriptorProto,
    full_name: &str,
    expected_fields: &[ExpectedField<'_>],
    expected_nested_count: usize,
) {
    assert!(
        msg.enum_type.is_empty(),
        "expected `{full_name}` to have no nested enums, found {:?}",
        msg.enum_type
    );
    assert_eq!(
        msg.nested_type.len(),
        expected_nested_count,
        "expected `{full_name}` to have {expected_nested_count} nested message(s), found {:?}",
        msg.nested_type
            .iter()
            .map(|n| n.name.as_deref())
            .collect::<Vec<_>>()
    );
    assert!(
        msg.oneof_decl.is_empty(),
        "expected `{full_name}` to have no oneof declarations, found {:?}",
        msg.oneof_decl
    );
    assert!(
        msg.extension.is_empty(),
        "expected `{full_name}` to have no extensions, found {:?}",
        msg.extension
    );
    assert!(
        msg.extension_range.is_empty(),
        "expected `{full_name}` to have no extension ranges, found {:?}",
        msg.extension_range
    );

    let actual: Vec<_> = msg
        .field
        .iter()
        .map(|f| {
            (
                f.name.as_deref(),
                f.number,
                f.label,
                f.r#type,
                f.type_name.as_deref(),
                f.json_name.as_deref(),
            )
        })
        .collect();
    let expected: Vec<_> = expected_fields
        .iter()
        .map(|&(name, number, label, ty, type_name, json_name)| {
            (
                Some(name),
                Some(number),
                Some(label as i32),
                Some(ty as i32),
                type_name,
                Some(json_name),
            )
        })
        .collect();
    assert_eq!(actual, expected, "schema mismatch for `{full_name}`");
}

fn find_unique_top_level_message<'a>(
    fds: &'a FileDescriptorSet,
    package: &str,
    name: &str,
) -> &'a DescriptorProto {
    let matches: Vec<_> = fds
        .file
        .iter()
        .filter(|file| file.package.as_deref() == Some(package))
        .flat_map(|file| file.message_type.iter().map(move |msg| (file, msg)))
        .filter(|(_, msg)| msg.name.as_deref() == Some(name))
        .collect();
    assert_eq!(
        matches.len(),
        1,
        "expected `.{package}.{name}` exactly once in descriptor set, found {}",
        matches.len()
    );
    let (file, msg) = matches[0];
    assert_eq!(
        file.syntax.as_deref(),
        Some("proto3"),
        "expected `.{package}.{name}` to use proto3 syntax, found {:?}",
        file.syntax
    );
    msg
}

fn assert_map_entry_shape(parent: &DescriptorProto, parent_full_name: &str, value_type_name: &str) {
    let matches: Vec<_> = parent
        .nested_type
        .iter()
        .filter(|nested| nested.name.as_deref() == Some("FieldsEntry"))
        .collect();
    assert_eq!(
        matches.len(),
        1,
        "expected `{parent_full_name}.FieldsEntry` exactly once, found {}",
        matches.len()
    );
    let entry = matches[0];
    assert_eq!(
        entry.options.as_ref().and_then(|o| o.map_entry),
        Some(true),
        "expected `{parent_full_name}.FieldsEntry` to have map_entry = true"
    );
    assert_message_shape(
        entry,
        &format!("{parent_full_name}.FieldsEntry"),
        &[
            ("key", 1, Label::Optional, Type::String, None, "key"),
            (
                "value",
                2,
                Label::Optional,
                Type::Message,
                Some(value_type_name),
                "value",
            ),
        ],
        0,
    );
}

/// Validates the exact protobuf schema of messages replaced via `.extern_path` so upstream proto
/// updates fail the build instead of silently drifting from the hand-written `prost::Message`
/// implementations in `src/document.rs` and `src/map_value.rs`.
fn assert_extern_message_descriptors(descriptor_path: &Path) {
    let bytes = fs::read(descriptor_path)
        .unwrap_or_else(|e| panic!("failed to read {}: {e}", descriptor_path.display()));
    let fds = FileDescriptorSet::decode(bytes.as_slice())
        .unwrap_or_else(|e| panic!("failed to decode {}: {e}", descriptor_path.display()));

    let document = find_unique_top_level_message(&fds, "google.firestore.v1", "Document");
    assert_message_shape(
        document,
        ".google.firestore.v1.Document",
        &[
            ("name", 1, Label::Optional, Type::String, None, "name"),
            (
                "fields",
                2,
                Label::Repeated,
                Type::Message,
                Some(".google.firestore.v1.Document.FieldsEntry"),
                "fields",
            ),
            (
                "create_time",
                3,
                Label::Optional,
                Type::Message,
                Some(".google.protobuf.Timestamp"),
                "createTime",
            ),
            (
                "update_time",
                4,
                Label::Optional,
                Type::Message,
                Some(".google.protobuf.Timestamp"),
                "updateTime",
            ),
        ],
        1,
    );
    assert_map_entry_shape(
        document,
        ".google.firestore.v1.Document",
        ".google.firestore.v1.Value",
    );

    let map_value = find_unique_top_level_message(&fds, "google.firestore.v1", "MapValue");
    assert_message_shape(
        map_value,
        ".google.firestore.v1.MapValue",
        &[(
            "fields",
            1,
            Label::Repeated,
            Type::Message,
            Some(".google.firestore.v1.MapValue.FieldsEntry"),
            "fields",
        )],
        1,
    );
    assert_map_entry_shape(
        map_value,
        ".google.firestore.v1.MapValue",
        ".google.firestore.v1.Value",
    );
}

fn main() {
    let out_dir = PathBuf::from(env::var("OUT_DIR").expect("OUT_DIR not set"));
    let descriptor_path = out_dir.join("firestore_descriptor.bin");
    let serde_camel_default = "#[derive(serde::Serialize, \
                               serde::Deserialize)]\n#[serde(rename_all = \"camelCase\", default)]";
    let deserialize_null_default =
        "#[serde(deserialize_with = \"crate::ser::deserialize_null_default\")]";

    tonic_prost_build::configure()
        .build_client(cfg!(feature = "client"))
        .include_file("googleapis.rs")
        .file_descriptor_set_path(&descriptor_path)
        .compile_well_known_types(true)
        .bytes("bytes_value")
        .boxed(".google.firestore.v1.Value.value_type.function_value")
        .extern_path(".google.firestore.v1.Document", "crate::document::Document")
        .extern_path(
            ".google.firestore.v1.MapValue",
            "crate::map_value::MapValue",
        )
        .type_attribute(".google.protobuf.Timestamp", "#[derive(PartialOrd, Ord)]")
        .type_attribute(".google.firestore.v1.ArrayValue", serde_camel_default)
        .field_attribute(
            ".google.firestore.v1.ArrayValue.values",
            deserialize_null_default,
        )
        .type_attribute(".google.firestore.v1.DocumentMask", serde_camel_default)
        .field_attribute(
            ".google.firestore.v1.DocumentMask.field_paths",
            deserialize_null_default,
        )
        .type_attribute(
            ".google.firestore.v1.ListDocumentsResponse",
            serde_camel_default,
        )
        .field_attribute(
            ".google.firestore.v1.ListDocumentsResponse.documents",
            deserialize_null_default,
        )
        .field_attribute(
            ".google.firestore.v1.ListDocumentsResponse.next_page_token",
            "#[serde(skip_serializing_if = \"String::is_empty\", deserialize_with = \
             \"crate::ser::deserialize_null_default\")]",
        )
        .type_attribute(
            ".google.firestore.v1.ListCollectionIdsResponse",
            serde_camel_default,
        )
        .field_attribute(
            ".google.firestore.v1.ListCollectionIdsResponse.collection_ids",
            deserialize_null_default,
        )
        .field_attribute(
            ".google.firestore.v1.ListCollectionIdsResponse.next_page_token",
            "#[serde(skip_serializing_if = \"String::is_empty\", deserialize_with = \
             \"crate::ser::deserialize_null_default\")]",
        )
        .type_attribute(
            ".google.firestore.v1.StructuredQuery.CollectionSelector",
            serde_camel_default,
        )
        .field_attribute(
            ".google.firestore.v1.StructuredQuery.CollectionSelector.collection_id",
            deserialize_null_default,
        )
        .field_attribute(
            ".google.firestore.v1.StructuredQuery.CollectionSelector.all_descendants",
            deserialize_null_default,
        )
        .type_attribute(
            ".google.firestore.v1.StructuredQuery.FieldReference",
            serde_camel_default,
        )
        .field_attribute(
            ".google.firestore.v1.StructuredQuery.FieldReference.field_path",
            deserialize_null_default,
        )
        .type_attribute(
            ".google.firestore.v1.StructuredQuery.Projection",
            serde_camel_default,
        )
        .field_attribute(
            ".google.firestore.v1.StructuredQuery.Projection.fields",
            deserialize_null_default,
        )
        .type_attribute(".google.firestore.v1.Cursor", serde_camel_default)
        .field_attribute(
            ".google.firestore.v1.Cursor.values",
            deserialize_null_default,
        )
        .field_attribute(
            ".google.firestore.v1.Cursor.before",
            deserialize_null_default,
        )
        .compile_protos(
            &["include/google/firestore/v1/firestore.proto"],
            &["include"],
        )
        .unwrap();

    assert_extern_message_descriptors(&descriptor_path);
    let v1_path = out_dir.join("google.firestore.v1.rs");
    replace_generated(
        &v1_path,
        &[
            (
                "#[derive(Clone, PartialEq, ::prost::Message)]\npub struct Value",
                "#[derive(Clone, ::prost::Message)]\npub struct Value",
            ),
            (
                "    #[derive(Clone, PartialEq, ::prost::Oneof)]\n    pub enum ValueType",
                "    #[derive(Clone, ::prost::Oneof)]\n    pub enum ValueType",
            ),
            (
                "oneof = \"write::Operation\", tags = \"1, 2, 6\"",
                "oneof = \"write::Operation\", tags = \"1, 2, 5, 6\"",
            ),
            (
                "        /// Applies a transformation to a document.\n        #[prost(message, \
                 tag = \"6\")]",
                "        /// A document name whose `current_document` precondition is checked \
                 without writing.\n        #[prost(string, tag = \"5\")]\n        \
                 Verify(::prost::alloc::string::String),\n        /// Applies a transformation to \
                 a document.\n        #[prost(message, tag = \"6\")]",
            ),
        ],
    );
    reexport_extern_types(
        &v1_path,
        &[
            ("Document", "crate::document::Document"),
            ("MapValue", "crate::map_value::MapValue"),
        ],
    );
    assert_boxed_function_value(&v1_path);
    replace_generated(
        &out_dir.join("google.r#type.rs"),
        &[(
            "#[derive(Clone, Copy, PartialEq, ::prost::Message)]\npub struct LatLng",
            "#[derive(Clone, Copy, ::prost::Message)]\npub struct LatLng",
        )],
    );
}
