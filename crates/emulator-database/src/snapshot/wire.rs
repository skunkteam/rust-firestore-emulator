use bytes::BufMut;
use googleapis::{FieldMap, google::protobuf::Timestamp};
use prost::{
    DecodeError, Message,
    bytes::Buf,
    encoding::{
        DecodeContext, WireType, encode_key, encode_varint, encoded_len_varint, key_len,
        skip_field, string,
    },
};

use super::SnapshotError;
use crate::config::{DatabaseConcurrencyMode, DatabaseEdition};

pub(super) const TAG_SNAPSHOT_HEADER: u8 = 0x01;
pub(super) const TAG_DATABASE_START: u8 = 0x02;
pub(super) const TAG_DOCUMENT_RECORD: u8 = 0x03;
pub(super) const TAG_END_OF_SNAPSHOT: u8 = 0x04;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord, prost::Enumeration)]
#[repr(i32)]
pub(super) enum DatabaseEditionWire {
    Unspecified = 0,
    Standard = 1,
    Enterprise = 2,
}

impl From<DatabaseEdition> for DatabaseEditionWire {
    fn from(edition: DatabaseEdition) -> Self {
        match edition {
            DatabaseEdition::Standard => Self::Standard,
            DatabaseEdition::Enterprise => Self::Enterprise,
        }
    }
}

impl TryFrom<DatabaseEditionWire> for DatabaseEdition {
    type Error = SnapshotError;

    fn try_from(value: DatabaseEditionWire) -> Result<Self, Self::Error> {
        match value {
            DatabaseEditionWire::Standard => Ok(Self::Standard),
            DatabaseEditionWire::Enterprise => Ok(Self::Enterprise),
            DatabaseEditionWire::Unspecified => Err(SnapshotError::InvalidFormat(
                "database_edition must not be DATABASE_EDITION_UNSPECIFIED".to_string(),
            )),
        }
    }
}

pub(super) fn decode_database_edition(raw: i32) -> Result<DatabaseEdition, SnapshotError> {
    let wire = DatabaseEditionWire::try_from(raw).map_err(|_| {
        SnapshotError::InvalidFormat(format!("unknown database_edition discriminant: {raw}"))
    })?;
    DatabaseEdition::try_from(wire)
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord, prost::Enumeration)]
#[repr(i32)]
pub(super) enum ConcurrencyModeWire {
    Unspecified = 0,
    Pessimistic = 1,
    Optimistic = 2,
}

impl From<DatabaseConcurrencyMode> for ConcurrencyModeWire {
    fn from(mode: DatabaseConcurrencyMode) -> Self {
        match mode {
            DatabaseConcurrencyMode::Pessimistic => Self::Pessimistic,
            DatabaseConcurrencyMode::Optimistic => Self::Optimistic,
        }
    }
}

impl TryFrom<ConcurrencyModeWire> for DatabaseConcurrencyMode {
    type Error = SnapshotError;

    fn try_from(value: ConcurrencyModeWire) -> Result<Self, Self::Error> {
        match value {
            ConcurrencyModeWire::Pessimistic => Ok(Self::Pessimistic),
            ConcurrencyModeWire::Optimistic => Ok(Self::Optimistic),
            ConcurrencyModeWire::Unspecified => Err(SnapshotError::InvalidFormat(
                "concurrency_mode must not be CONCURRENCY_MODE_UNSPECIFIED".to_string(),
            )),
        }
    }
}

pub(super) fn decode_concurrency_mode(raw: i32) -> Result<DatabaseConcurrencyMode, SnapshotError> {
    let wire = ConcurrencyModeWire::try_from(raw).map_err(|_| {
        SnapshotError::InvalidFormat(format!("unknown concurrency_mode discriminant: {raw}"))
    })?;
    DatabaseConcurrencyMode::try_from(wire)
}

#[derive(Clone, PartialEq, prost::Message)]
pub(super) struct SnapshotHeader {
    #[prost(string, tag = "1")]
    pub(super) emulator_version: String,
    #[prost(message, optional, tag = "2")]
    pub(super) snapshot_time:    Option<Timestamp>,
}

#[derive(Clone, PartialEq, Eq, prost::Message)]
pub(super) struct DatabaseStart {
    #[prost(string, tag = "1")]
    pub(super) project_id: String,
    #[prost(string, tag = "2")]
    pub(super) database_id: String,
    #[prost(enumeration = "DatabaseEditionWire", tag = "3")]
    pub(super) database_edition: i32,
    #[prost(enumeration = "ConcurrencyModeWire", tag = "4")]
    pub(super) concurrency_mode: i32,
}

const DOCUMENT_RECORD_PATH_TAG: u32 = 1;
const DOCUMENT_RECORD_FIELDS_TAG: u32 = 2;

#[derive(Clone, Debug, Default, PartialEq)]
pub(super) struct DocumentRecord {
    pub(super) document_path: String,
    pub(super) fields: FieldMap,
}

impl Message for DocumentRecord {
    fn encode_raw(&self, buf: &mut impl BufMut) {
        if !self.document_path.is_empty() {
            string::encode(DOCUMENT_RECORD_PATH_TAG, &self.document_path, buf);
        }
        self.fields.proto_encode(DOCUMENT_RECORD_FIELDS_TAG, buf);
    }

    fn merge_field(
        &mut self,
        tag: u32,
        wire_type: WireType,
        buf: &mut impl Buf,
        ctx: DecodeContext,
    ) -> Result<(), DecodeError> {
        match tag {
            DOCUMENT_RECORD_PATH_TAG => string::merge(wire_type, &mut self.document_path, buf, ctx)
                .map_err(|mut err| {
                    err.push("DocumentRecord", "document_path");
                    err
                }),
            DOCUMENT_RECORD_FIELDS_TAG => self
                .fields
                .proto_merge_entry(wire_type, buf, ctx)
                .map_err(|mut err| {
                    err.push("DocumentRecord", "fields");
                    err
                }),
            _ => skip_field(wire_type, tag, buf, ctx),
        }
    }

    fn encoded_len(&self) -> usize {
        let path_len = if self.document_path.is_empty() {
            0
        } else {
            string::encoded_len(DOCUMENT_RECORD_PATH_TAG, &self.document_path)
        };
        path_len + self.fields.proto_encoded_len(DOCUMENT_RECORD_FIELDS_TAG)
    }

    fn clear(&mut self) {
        self.document_path.clear();
        self.fields.clear();
    }
}

fn encoded_len_str_parts(tag: u32, parts: &[&str]) -> usize {
    let len: usize = parts.iter().map(|part| part.len()).sum();
    if len == 0 {
        0
    } else {
        key_len(tag) + encoded_len_varint(len as u64) + len
    }
}

fn encode_str_parts(tag: u32, parts: &[&str], buf: &mut impl BufMut) {
    let len: usize = parts.iter().map(|part| part.len()).sum();
    if len != 0 {
        encode_key(tag, WireType::LengthDelimited, buf);
        encode_varint(len as u64, buf);
        for part in parts {
            buf.put_slice(part.as_bytes());
        }
    }
}

pub(super) fn document_record_encoded_len_parts(parts: &[&str], fields: &FieldMap) -> usize {
    encoded_len_str_parts(DOCUMENT_RECORD_PATH_TAG, parts)
        + fields.proto_encoded_len(DOCUMENT_RECORD_FIELDS_TAG)
}

pub(super) fn encode_document_record_parts(
    parts: &[&str],
    fields: &FieldMap,
    buf: &mut impl BufMut,
) {
    encode_str_parts(DOCUMENT_RECORD_PATH_TAG, parts, buf);
    fields.proto_encode(DOCUMENT_RECORD_FIELDS_TAG, buf);
}

#[derive(Clone, Copy, PartialEq, Eq, prost::Message)]
pub(super) struct EndOfSnapshot {
    #[prost(uint64, tag = "1")]
    pub(super) total_databases: u64,
    #[prost(uint64, tag = "2")]
    pub(super) total_documents: u64,
}

#[cfg(test)]
mod tests {
    use googleapis::google::firestore::v1::Value;
    use prost::encoding::{encode_key, encode_varint};

    use super::*;

    #[test]
    fn document_record_wire_unknown_tags_clear_and_error_attribution() {
        let mut unknown_ok = Vec::new();
        encode_key(99, WireType::Varint, &mut unknown_ok);
        encode_varint(42, &mut unknown_ok);
        string::encode(
            DOCUMENT_RECORD_PATH_TAG,
            &"c/d".to_string(),
            &mut unknown_ok,
        );

        let mut decoded = DocumentRecord::decode(unknown_ok.as_slice()).unwrap();
        assert_eq!(decoded.document_path, "c/d");

        decoded.fields.insert("k".to_string(), Value::integer(7));
        assert!(decoded.encoded_len() > 0);
        decoded.clear();
        assert_eq!(decoded, DocumentRecord::default());
        assert_eq!(decoded.encoded_len(), 0);

        let mut unknown_bad = Vec::new();
        encode_key(99, WireType::Varint, &mut unknown_bad);
        let err_unknown = DocumentRecord::decode(unknown_bad.as_slice())
            .unwrap_err()
            .to_string();
        assert!(!err_unknown.contains("DocumentRecord."));

        for (tag, field_name) in [
            (DOCUMENT_RECORD_PATH_TAG, "DocumentRecord.document_path"),
            (DOCUMENT_RECORD_FIELDS_TAG, "DocumentRecord.fields"),
        ] {
            let mut bad = Vec::new();
            encode_key(tag, WireType::Varint, &mut bad);
            encode_varint(1, &mut bad);
            let err = DocumentRecord::decode(bad.as_slice())
                .unwrap_err()
                .to_string();
            assert!(
                err.contains(field_name),
                "expected {field_name} in error {err:?}"
            );
        }
    }
}
