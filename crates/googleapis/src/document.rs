#![forbid(unsafe_code, explicit_outlives_requirements)]
#![warn(
    let_underscore_drop,
    missing_copy_implementations,
    missing_debug_implementations,
    single_use_lifetimes,
    unit_bindings,
    unreachable_pub,
    unused_lifetimes,
    unused_macro_rules,
    unused_qualifications
)]

use prost::{
    DecodeError, Message,
    bytes::{Buf, BufMut},
    encoding::{DecodeContext, WireType, message, skip_field, string},
};

use crate::{field_map::FieldMap, google::protobuf::Timestamp};

const DOC_NAME_TAG: u32 = 1;
const DOC_FIELDS_TAG: u32 = 2;
const DOC_CREATE_TIME_TAG: u32 = 3;
const DOC_UPDATE_TIME_TAG: u32 = 4;

/// A Firestore document (`google.firestore.v1.Document`).
///
/// Bound via `prost-build`'s `.extern_path` so top-level document fields use copy-on-write
/// [`FieldMap`] storage across MVCC versions and reads while preserving ProtoJSON contracts.
/// On the protobuf wire, valid Firestore [`Value`](crate::google::firestore::v1::Value)s
/// (`value_type: Some(_)`) match `prost-derive` byte-for-byte; invalid empty
/// `Value { value_type: None }` intentionally emits tag 2 with length 0 (`0x12 0x00`), matching
/// `protoc` message-presence semantics rather than
/// `prost::encoding::hash_map::encode_with_default`'s omission (both decode identically).
#[derive(Clone, Debug, Default, PartialEq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "camelCase", default)]
pub struct Document {
    /// The resource name of the document, for example
    /// `projects/{project_id}/databases/{database_id}/documents/{document_path}`.
    #[serde(deserialize_with = "crate::ser::deserialize_null_default")]
    pub name: String,
    /// The document's fields.
    #[serde(
        skip_serializing_if = "FieldMap::is_empty",
        deserialize_with = "crate::ser::deserialize_null_default"
    )]
    pub fields: FieldMap,
    /// Output only. The time at which the document was created.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub create_time: Option<Timestamp>,
    /// Output only. The time at which the document was last changed.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub update_time: Option<Timestamp>,
}

impl Message for Document {
    fn encode_raw(&self, buf: &mut impl BufMut) {
        if !self.name.is_empty() {
            string::encode(DOC_NAME_TAG, &self.name, buf);
        }
        self.fields.proto_encode(DOC_FIELDS_TAG, buf);
        if let Some(ref ts) = self.create_time {
            message::encode(DOC_CREATE_TIME_TAG, ts, buf);
        }
        if let Some(ref ts) = self.update_time {
            message::encode(DOC_UPDATE_TIME_TAG, ts, buf);
        }
    }

    fn merge_field(
        &mut self,
        tag: u32,
        wire_type: WireType,
        buf: &mut impl Buf,
        ctx: DecodeContext,
    ) -> Result<(), DecodeError> {
        match tag {
            DOC_NAME_TAG => {
                string::merge(wire_type, &mut self.name, buf, ctx).map_err(|mut err| {
                    err.push("Document", "name");
                    err
                })
            }
            DOC_FIELDS_TAG => {
                self.fields
                    .proto_merge_entry(wire_type, buf, ctx)
                    .map_err(|mut err| {
                        err.push("Document", "fields");
                        err
                    })
            }
            DOC_CREATE_TIME_TAG => message::merge(
                wire_type,
                self.create_time.get_or_insert_with(Timestamp::default),
                buf,
                ctx,
            )
            .map_err(|mut err| {
                err.push("Document", "create_time");
                err
            }),
            DOC_UPDATE_TIME_TAG => message::merge(
                wire_type,
                self.update_time.get_or_insert_with(Timestamp::default),
                buf,
                ctx,
            )
            .map_err(|mut err| {
                err.push("Document", "update_time");
                err
            }),
            _ => skip_field(wire_type, tag, buf, ctx),
        }
    }

    fn encoded_len(&self) -> usize {
        let name_len = if self.name.is_empty() {
            0
        } else {
            string::encoded_len(DOC_NAME_TAG, &self.name)
        };
        name_len
            + self.fields.proto_encoded_len(DOC_FIELDS_TAG)
            + self
                .create_time
                .as_ref()
                .map_or(0, |ts| message::encoded_len(DOC_CREATE_TIME_TAG, ts))
            + self
                .update_time
                .as_ref()
                .map_or(0, |ts| message::encoded_len(DOC_UPDATE_TIME_TAG, ts))
    }

    fn clear(&mut self) {
        self.name.clear();
        self.fields.clear();
        self.create_time = None;
        self.update_time = None;
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;

    use googletest::prelude::*;
    use prost::{
        Message,
        encoding::{WireType, encode_key, encode_varint, message, string},
    };
    use serde_json::json;

    use super::*;
    use crate::google::firestore::v1::Value;

    #[derive(Clone, PartialEq, Message)]
    struct ProstRefDocument {
        #[prost(string, tag = "1")]
        name: String,
        #[prost(map = "string, message", tag = "2")]
        fields: HashMap<String, Value>,
        #[prost(message, optional, tag = "3")]
        create_time: Option<Timestamp>,
        #[prost(message, optional, tag = "4")]
        update_time: Option<Timestamp>,
    }

    fn assert_doc_matches_ref(doc: &Document, ref_doc: &ProstRefDocument) {
        expect_eq!(doc.name, ref_doc.name);
        expect_eq!(doc.create_time, ref_doc.create_time);
        expect_eq!(doc.update_time, ref_doc.update_time);
        expect_eq!(doc.fields.len(), ref_doc.fields.len());
        for (k, v) in &ref_doc.fields {
            expect_true!(doc.fields.get(k).is_some_and(|got| got.storage_eq(v)));
        }
    }

    #[gtest]
    fn document_wire_differential_against_prost_derive() {
        // 1. Empty message.
        let empty_ref = ProstRefDocument::default();
        let empty_doc = Document::default();
        expect_eq!(empty_doc.encoded_len(), empty_ref.encoded_len());
        expect_eq!(empty_doc.encode_to_vec(), empty_ref.encode_to_vec());
        expect_eq!(empty_ref.encode_to_vec(), Vec::<u8>::new());
        assert_doc_matches_ref(
            &Document::decode(empty_ref.encode_to_vec().as_slice()).unwrap(),
            &empty_ref,
        );
        assert_doc_matches_ref(
            &empty_doc,
            &ProstRefDocument::decode(empty_doc.encode_to_vec().as_slice()).unwrap(),
        );

        // 2. Metadata fields (name, create_time, update_time).
        let ts1 = Timestamp {
            seconds: 1_700_000_000,
            nanos:   123_456_789,
        };
        let ts2 = Timestamp {
            seconds: 1_700_000_010,
            nanos:   987_654_321,
        };
        let meta_ref = ProstRefDocument {
            name: "projects/p/databases/(default)/documents/c/meta".to_string(),
            fields: HashMap::new(),
            create_time: Some(ts1),
            update_time: Some(ts2),
        };
        let meta_doc = Document {
            name: meta_ref.name.clone(),
            fields: FieldMap::new(),
            create_time: meta_ref.create_time,
            update_time: meta_ref.update_time,
        };
        expect_eq!(meta_doc.encoded_len(), meta_ref.encoded_len());
        expect_eq!(meta_doc.encode_to_vec(), meta_ref.encode_to_vec());

        // 3. Single-entry cases: empty key, short keys, and >= 128-byte varints (200-byte key/val).
        let long_key = "k".repeat(200);
        let long_val = "v".repeat(200);
        for (k, v) in [
            ("", Value::integer(1)),
            ("a", Value::integer(1)),
            ("name_key", Value::string("hello")),
            (long_key.as_str(), Value::string(long_val.as_str())),
        ] {
            let mut ref_doc = ProstRefDocument::default();
            ref_doc.fields.insert(k.to_string(), v.clone());
            let mut doc = Document::default();
            doc.fields.insert(k.to_string(), v);
            expect_eq!(doc.encoded_len(), ref_doc.encoded_len());
            expect_eq!(doc.encode_to_vec(), ref_doc.encode_to_vec());
        }

        // 4. Large tier (40 entries): encoded_len parity + bidirectional cross-decode (raw byte
        //    order may differ because HashSet and HashMap iteration orders are unspecified).
        let mut large_ref = ProstRefDocument {
            name: "projects/p/databases/(default)/documents/c/large".to_string(),
            fields: HashMap::new(),
            create_time: Some(ts1),
            update_time: Some(ts2),
        };
        let mut large_doc = Document {
            name: large_ref.name.clone(),
            fields: FieldMap::new(),
            create_time: Some(ts1),
            update_time: Some(ts2),
        };
        for i in 0..40 {
            let k = format!("field_{i:02}");
            let v = if i % 2 == 0 {
                Value::integer(i)
            } else {
                Value::double(i as f64 + 0.5)
            };
            large_ref.fields.insert(k.clone(), v.clone());
            large_doc.fields.insert(k, v);
        }
        expect_eq!(large_doc.encoded_len(), large_ref.encoded_len());
        let doc_wire = large_doc.encode_to_vec();
        let ref_wire = large_ref.encode_to_vec();
        expect_eq!(doc_wire.len(), ref_wire.len());
        let ref_from_doc = ProstRefDocument::decode(doc_wire.as_slice()).unwrap();
        let doc_from_ref = Document::decode(ref_wire.as_slice()).unwrap();
        assert_doc_matches_ref(&large_doc, &ref_from_doc);
        assert_doc_matches_ref(&doc_from_ref, &large_ref);
        expect_true!(Value::fields_storage_eq(
            &doc_from_ref.fields,
            &large_doc.fields
        ));

        // 5. Duplicate keys (last-wins parity).
        let mut dup_wire = Vec::new();
        dup_wire.extend_from_slice(&encode_raw_doc_map_entry(
            Some("dup"),
            Some(&Value::integer(1)),
        ));
        dup_wire.extend_from_slice(&encode_raw_doc_map_entry(
            Some("dup"),
            Some(&Value::double(1.0)),
        ));
        let dup_ref = ProstRefDocument::decode(dup_wire.as_slice()).unwrap();
        let dup_doc = Document::decode(dup_wire.as_slice()).unwrap();
        assert_doc_matches_ref(&dup_doc, &dup_ref);
        expect_true!(dup_doc.fields["dup"].storage_eq(&Value::double(1.0)));

        // 6. Invalid UTF-8 keys (both return Err).
        let mut bad_utf8_entry = Vec::new();
        encode_key(1, WireType::LengthDelimited, &mut bad_utf8_entry);
        encode_varint(2, &mut bad_utf8_entry);
        bad_utf8_entry.extend_from_slice(&[0xff, 0xfe]);
        message::encode(2, &Value::integer(1), &mut bad_utf8_entry);
        let mut bad_utf8_wire = Vec::new();
        encode_key(
            DOC_FIELDS_TAG,
            WireType::LengthDelimited,
            &mut bad_utf8_wire,
        );
        encode_varint(bad_utf8_entry.len() as u64, &mut bad_utf8_wire);
        bad_utf8_wire.extend_from_slice(&bad_utf8_entry);
        expect_that!(Document::decode(bad_utf8_wire.as_slice()), err(anything()));
        expect_that!(
            ProstRefDocument::decode(bad_utf8_wire.as_slice()),
            err(anything())
        );

        // 7. Truncated map entries at every prefix cut (both return Err).
        let full_entry_wire = encode_raw_doc_map_entry(Some("abc"), Some(&Value::integer(42)));
        for cut in 1..full_entry_wire.len() {
            expect_that!(
                Document::decode(&full_entry_wire[..cut]),
                err(anything()),
                "cut={cut}"
            );
            expect_that!(
                ProstRefDocument::decode(&full_entry_wire[..cut]),
                err(anything()),
                "cut={cut}"
            );
        }

        // 8. Merge into already-populated messages (name, fields, create_time, update_time).
        let mut merge_doc = Document {
            name: "old_name".to_string(),
            fields: FieldMap::from([
                ("stay".to_string(), Value::integer(1)),
                ("overwrite".to_string(), Value::string("old")),
            ]),
            create_time: Some(Timestamp {
                seconds: 100,
                nanos:   0,
            }),
            update_time: Some(Timestamp {
                seconds: 200,
                nanos:   0,
            }),
        };
        let mut merge_ref = ProstRefDocument {
            name: "old_name".to_string(),
            fields: HashMap::from([
                ("stay".to_string(), Value::integer(1)),
                ("overwrite".to_string(), Value::string("old")),
            ]),
            create_time: Some(Timestamp {
                seconds: 100,
                nanos:   0,
            }),
            update_time: Some(Timestamp {
                seconds: 200,
                nanos:   0,
            }),
        };
        let delta = ProstRefDocument {
            name: "new_name".to_string(),
            fields: HashMap::from([
                ("overwrite".to_string(), Value::string("new")),
                ("added".to_string(), Value::boolean(true)),
            ]),
            create_time: Some(Timestamp {
                seconds: 0,
                nanos:   500,
            }),
            update_time: Some(Timestamp {
                seconds: 0,
                nanos:   900,
            }),
        };
        let delta_wire = delta.encode_to_vec();
        merge_doc.merge(delta_wire.as_slice()).unwrap();
        merge_ref.merge(delta_wire.as_slice()).unwrap();
        assert_doc_matches_ref(&merge_doc, &merge_ref);

        // Merging a fields-only delta preserves existing name, create_time, and update_time.
        let fields_only_delta = ProstRefDocument {
            name: String::new(),
            fields: HashMap::from([("extra".to_string(), Value::integer(9))]),
            create_time: None,
            update_time: None,
        };
        let fields_only_wire = fields_only_delta.encode_to_vec();
        merge_doc.merge(fields_only_wire.as_slice()).unwrap();
        merge_ref.merge(fields_only_wire.as_slice()).unwrap();
        assert_doc_matches_ref(&merge_doc, &merge_ref);
    }

    fn encode_raw_doc_map_entry(key: Option<&str>, val: Option<&Value>) -> Vec<u8> {
        let mut entry = Vec::new();
        if let Some(k) = key {
            string::encode(1, &k.to_string(), &mut entry);
        }
        if let Some(v) = val {
            message::encode(2, v, &mut entry);
        }
        let mut out = Vec::new();
        encode_key(DOC_FIELDS_TAG, WireType::LengthDelimited, &mut out);
        encode_varint(entry.len() as u64, &mut out);
        out.extend_from_slice(&entry);
        out
    }

    #[gtest]
    fn document_wire_roundtrip_small_and_large_and_clear() {
        let empty = Document::default();
        expect_eq!(empty.encoded_len(), 0);
        expect_eq!(empty.encode_to_vec(), Vec::<u8>::new());
        expect_eq!(Document::decode(&[][..]).unwrap(), empty);

        let ts1 = Timestamp {
            seconds: 1_700_000_000,
            nanos:   123_456_789,
        };
        let ts2 = Timestamp {
            seconds: 1_700_000_010,
            nanos:   987_654_321,
        };
        let mut fields = FieldMap::new();
        for i in 0..40 {
            fields.insert(format!("field_{i:02}"), Value::integer(i));
        }
        fields.insert("neg_zero".to_string(), Value::double(-0.0));
        fields.insert("vec".to_string(), Value::vector([1.0, 2.0, -0.0]));

        let mut doc = Document {
            name: "projects/p/databases/(default)/documents/c/d".to_string(),
            fields,
            create_time: Some(ts1),
            update_time: Some(ts2),
        };
        let wire = doc.encode_to_vec();
        expect_eq!(wire.len(), doc.encoded_len());

        let decoded = Document::decode(wire.as_slice()).unwrap();
        expect_eq!(decoded.name, doc.name);
        expect_eq!(decoded.create_time, doc.create_time);
        expect_eq!(decoded.update_time, doc.update_time);
        expect_true!(Value::fields_storage_eq(&decoded.fields, &doc.fields));

        doc.clear();
        expect_eq!(doc, Document::default());
        expect_eq!(doc.encoded_len(), 0);
    }

    #[gtest]
    fn document_wire_empty_keys_empty_values_duplicate_keys_and_repeated_timestamps() {
        // Empty key omits tag 1 inside entry; empty Value emits tag 2 with length 0.
        let mut fields = FieldMap::new();
        fields.insert(String::new(), Value::default());
        let doc = Document {
            name: String::new(),
            fields,
            create_time: None,
            update_time: None,
        };
        let expected_wire = encode_raw_doc_map_entry(None, Some(&Value::default()));
        let wire = doc.encode_to_vec();
        expect_eq!(wire, expected_wire);
        expect_eq!(wire.len(), doc.encoded_len());
        let decoded = Document::decode(wire.as_slice()).unwrap();
        expect_true!(Value::fields_storage_eq(&decoded.fields, &doc.fields));

        // Duplicate map keys follow last-wins semantics.
        let mut dup_wire = Vec::new();
        dup_wire.extend_from_slice(&encode_raw_doc_map_entry(
            Some("k"),
            Some(&Value::integer(1)),
        ));
        dup_wire.extend_from_slice(&encode_raw_doc_map_entry(
            Some("k"),
            Some(&Value::double(1.0)),
        ));
        let dup_doc = Document::decode(dup_wire.as_slice()).unwrap();
        expect_eq!(dup_doc.fields.len(), 1);
        expect_true!(dup_doc.fields["k"].storage_eq(&Value::double(1.0)));

        // Repeated create_time / update_time tags merge incrementally into the existing Timestamp.
        let mut rep_ts_wire = Vec::new();
        message::encode(
            DOC_CREATE_TIME_TAG,
            &Timestamp {
                seconds: 100,
                nanos:   0,
            },
            &mut rep_ts_wire,
        );
        message::encode(
            DOC_CREATE_TIME_TAG,
            &Timestamp {
                seconds: 0,
                nanos:   500,
            },
            &mut rep_ts_wire,
        );
        message::encode(
            DOC_UPDATE_TIME_TAG,
            &Timestamp {
                seconds: 200,
                nanos:   0,
            },
            &mut rep_ts_wire,
        );
        message::encode(
            DOC_UPDATE_TIME_TAG,
            &Timestamp {
                seconds: 0,
                nanos:   900,
            },
            &mut rep_ts_wire,
        );
        let rep_doc = Document::decode(rep_ts_wire.as_slice()).unwrap();
        expect_eq!(
            rep_doc.create_time,
            Some(Timestamp {
                seconds: 100,
                nanos:   500,
            })
        );
        expect_eq!(
            rep_doc.update_time,
            Some(Timestamp {
                seconds: 200,
                nanos:   900,
            })
        );
    }

    #[gtest]
    fn document_wire_unknown_tags_and_error_attribution() {
        // Unknown tag skips cleanly; truncated unknown tag does not attribute "Document.*".
        let mut unknown_ok = Vec::new();
        encode_key(99, WireType::Varint, &mut unknown_ok);
        encode_varint(42, &mut unknown_ok);
        string::encode(
            DOC_NAME_TAG,
            &"projects/p/databases/(default)/documents/c/1".to_string(),
            &mut unknown_ok,
        );
        let decoded = Document::decode(unknown_ok.as_slice()).unwrap();
        expect_eq!(decoded.name, "projects/p/databases/(default)/documents/c/1");

        let mut unknown_bad = Vec::new();
        encode_key(99, WireType::Varint, &mut unknown_bad);
        let err_unknown = Document::decode(unknown_bad.as_slice())
            .unwrap_err()
            .to_string();
        expect_that!(err_unknown.as_str(), not(contains_substring("Document.")));

        for (tag, field_name) in [
            (DOC_NAME_TAG, "Document.name"),
            (DOC_FIELDS_TAG, "Document.fields"),
            (DOC_CREATE_TIME_TAG, "Document.create_time"),
            (DOC_UPDATE_TIME_TAG, "Document.update_time"),
        ] {
            let mut bad = Vec::new();
            encode_key(tag, WireType::Varint, &mut bad);
            encode_varint(1, &mut bad);
            let err = Document::decode(bad.as_slice()).unwrap_err().to_string();
            expect_that!(err.as_str(), contains_substring(field_name));
        }
    }

    #[gtest]
    fn document_protojson_contracts_and_large_key_order() {
        // Empty Document still emits "name": "" and omits empty "fields", createTime, updateTime.
        expect_eq!(
            serde_json::to_value(Document::default()).unwrap(),
            json!({ "name": "" })
        );

        // Null fields and unknown outer fields are accepted.
        let parsed: Document = serde_json::from_value(json!({
            "name": null,
            "fields": null,
            "createTime": null,
            "updateTime": null,
            "extraOuterField": { "nested": [1, 2, 3] }
        }))
        .unwrap();
        expect_eq!(parsed, Document::default());

        // Null value inside Document.fields fails deserialization.
        expect_that!(
            serde_json::from_value::<Document>(json!({ "fields": { "k": null } })),
            err(anything())
        );

        // Large (> 32 keys) fields serialize deterministically sorted and round-trip.
        let mut fields = FieldMap::new();
        for i in (0..40).rev() {
            fields.insert(format!("k_{i:02}"), Value::integer(i));
        }
        let doc = Document {
            name: "projects/p/databases/(default)/documents/c/large".to_string(),
            fields,
            create_time: None,
            update_time: None,
        };
        let json_str = serde_json::to_string(&doc).unwrap();
        let mut prev_pos = 0;
        for i in 0..40 {
            let needle = format!(r#""k_{i:02}""#);
            let pos = json_str.find(&needle).unwrap();
            expect_gt!(pos, prev_pos);
            prev_pos = pos;
        }
        let roundtrip: Document = serde_json::from_str(&json_str).unwrap();
        expect_true!(Value::fields_storage_eq(&roundtrip.fields, &doc.fields));
    }
}
