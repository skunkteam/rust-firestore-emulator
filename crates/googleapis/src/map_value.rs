use std::{collections::HashMap, fmt, mem, sync::Arc};

use prost::{
    DecodeError, Message,
    bytes::{Buf, BufMut},
    encoding::{
        DecodeContext, WireType, check_wire_type, encode_key, encode_varint, encoded_len_varint,
        hash_map, key_len, message, skip_field, string,
    },
};

use crate::{
    google::firestore::v1::{Value, value::ValueType},
    vector_ext::{
        MAX_VECTOR_DIMENSIONS, RawVectorClassification, VECTOR_MAP_TYPE_KEY,
        VECTOR_MAP_TYPE_SENTINEL, VECTOR_MAP_VALUE_KEY, VectorClassification, classify_vector_map,
    },
};

// Field numbers from `google/firestore/v1/document.proto`.
const MAP_VALUE_FIELDS_TAG: u32 = 1;
const MAP_ENTRY_KEY_TAG: u32 = 1;
const MAP_ENTRY_VALUE_TAG: u32 = 2;
const VALUE_DOUBLE_TAG: u32 = 3;
const VALUE_ARRAY_TAG: u32 = 9;
const VALUE_STRING_TAG: u32 = 17;
const ARRAY_VALUE_VALUES_TAG: u32 = 1;

/// Fixed 3-byte prefix for each `ArrayValue.values` double element (`Value { double_value }`).
const ARRAY_DOUBLE_ELEMENT_PREFIX: [u8; 3] = [
    ((ARRAY_VALUE_VALUES_TAG << 3) | WireType::LengthDelimited as u32) as u8,
    (1 + mem::size_of::<f64>()) as u8,
    ((VALUE_DOUBLE_TAG << 3) | WireType::SixtyFourBit as u32) as u8,
];

/// Encapsulated Firestore `google.firestore.v1.MapValue` storing valid `VectorValue`s as a
/// shared `Arc<[f64]>` while preserving regular and malformed maps inline.
#[derive(Clone)]
pub struct MapValue {
    inner: MapValueInner,
}

#[derive(Clone)]
enum MapValueInner {
    /// Regular map or malformed `__vector__` map.
    /// Invariant: `classify_vector_map(fields)` never returns `RawVectorClassification::Valid`.
    Fields(HashMap<String, Value>),
    /// Valid Firestore VectorValue (`1..=MAX_VECTOR_DIMENSIONS` non-`NaN` `f64` coordinates).
    Vector(Arc<[f64]>),
}

// On 64-bit targets, `size_of::<Value>() == 56` relies on boxing `ValueType::FunctionValue` in
// `build.rs` (making 48 B `MapValue` the largest variant) plus two layout niches: `MapValueInner`
// storing its discriminant in `hashbrown::RawTable`'s `NonNull<u8>` niche (keeping `MapValue` at
// 48 B) and `Option<ValueType>` packing `None` into `ValueType`'s unused discriminant values
// (48 B payload + 8 B aligned tag).
#[cfg(target_pointer_width = "64")]
const _: () = {
    assert!(mem::size_of::<MapValue>() == 48);
    assert!(mem::size_of::<Value>() == 56);
};

struct CompactOnDrop<'a>(&'a mut MapValue);

impl Drop for CompactOnDrop<'_> {
    fn drop(&mut self) {
        self.0.try_compact_vector();
    }
}

impl Default for MapValue {
    fn default() -> Self {
        Self {
            inner: MapValueInner::Fields(HashMap::new()),
        }
    }
}

impl From<HashMap<String, Value>> for MapValue {
    fn from(fields: HashMap<String, Value>) -> Self {
        let mut map = Self {
            inner: MapValueInner::Fields(fields),
        };
        map.try_compact_vector();
        map
    }
}

impl MapValue {
    /// Constructs a `MapValue` from raw `f64` coordinates, compacting valid `1..=2048` non-`NaN`
    /// slices into `Vector(Arc<[f64]>)` and storing invalid inputs as malformed `__vector__` maps.
    pub(crate) fn from_coords(coords: Vec<f64>) -> Self {
        if (1..=MAX_VECTOR_DIMENSIONS).contains(&coords.len()) && coords.iter().all(|d| !d.is_nan())
        {
            return Self {
                inner: MapValueInner::Vector(Arc::from(coords)),
            };
        }
        let values = coords.into_iter().map(Value::double).collect();
        let map = Self {
            inner: MapValueInner::Fields(Self::build_vector_fields(values)),
        };
        map.debug_assert_invariants();
        map
    }

    pub fn is_vector(&self) -> bool {
        self.debug_assert_invariants();
        matches!(self.inner, MapValueInner::Vector(_))
    }

    pub fn as_fields(&self) -> Option<&HashMap<String, Value>> {
        self.debug_assert_invariants();
        match &self.inner {
            MapValueInner::Fields(fields) => Some(fields),
            MapValueInner::Vector(_) => None,
        }
    }

    pub fn as_vector_arc(&self) -> Option<&Arc<[f64]>> {
        self.debug_assert_invariants();
        match &self.inner {
            MapValueInner::Vector(coords) => Some(coords),
            MapValueInner::Fields(_) => None,
        }
    }

    pub fn classify_vector(&self) -> VectorClassification<'_> {
        self.debug_assert_invariants();
        match &self.inner {
            MapValueInner::Vector(coords) => VectorClassification::Valid(coords),
            MapValueInner::Fields(fields) => match classify_vector_map(fields) {
                RawVectorClassification::NotVectorMap => VectorClassification::NotVectorMap(fields),
                RawVectorClassification::Invalid(err) => VectorClassification::Invalid(err),
                RawVectorClassification::Valid(_) => {
                    unreachable!("MapValue::Fields invariant forbids valid vectors")
                }
            },
        }
    }

    pub fn with_fields_mut<R>(
        &mut self,
        f: impl FnOnce(&mut HashMap<String, Value>) -> R,
    ) -> Option<R> {
        self.debug_assert_invariants();
        match &self.inner {
            MapValueInner::Vector(_) => None,
            MapValueInner::Fields(_) => {
                let _guard = CompactOnDrop(self);
                let MapValueInner::Fields(fields) = &mut _guard.0.inner else {
                    unreachable!("checked MapValueInner::Fields above");
                };
                Some(f(fields))
            }
        }
    }

    /// Bit-exact wire-storage equality on compact `Arc<[f64]>` vectors (`Arc::ptr_eq` fast path,
    /// then length + element-wise `f64::to_bits()`).
    #[inline]
    pub(crate) fn vector_storage_eq(a: &Arc<[f64]>, b: &Arc<[f64]>) -> bool {
        Arc::ptr_eq(a, b)
            || (a.len() == b.len()
                && a.iter()
                    .zip(b.iter())
                    .all(|(x, y)| x.to_bits() == y.to_bits()))
    }

    pub(crate) fn storage_eq(&self, other: &Self) -> bool {
        self.debug_assert_invariants();
        other.debug_assert_invariants();
        match (&self.inner, &other.inner) {
            (MapValueInner::Vector(a), MapValueInner::Vector(b)) => Self::vector_storage_eq(a, b),
            (MapValueInner::Fields(a), MapValueInner::Fields(b)) => Value::fields_storage_eq(a, b),
            (MapValueInner::Vector(_), MapValueInner::Fields(_))
            | (MapValueInner::Fields(_), MapValueInner::Vector(_)) => false,
        }
    }

    /// Compares compact vectors inline and, for regular `Fields` maps, validates scalars/leaves
    /// inline and pushes deferred non-empty child container pairs onto `stack` without clearing
    /// or draining `stack`.
    pub(crate) fn storage_eq_with_stack<'a>(
        &'a self,
        other: &'a Self,
        stack: &mut Vec<(&'a Value, &'a Value)>,
    ) -> bool {
        self.debug_assert_invariants();
        other.debug_assert_invariants();
        match (&self.inner, &other.inner) {
            (MapValueInner::Vector(a), MapValueInner::Vector(b)) => Self::vector_storage_eq(a, b),
            (MapValueInner::Fields(a), MapValueInner::Fields(b)) => {
                Value::push_fields_storage_eq(a, b, stack)
            }
            (MapValueInner::Vector(_), MapValueInner::Fields(_))
            | (MapValueInner::Fields(_), MapValueInner::Vector(_)) => false,
        }
    }

    fn build_vector_fields(values: Vec<Value>) -> HashMap<String, Value> {
        HashMap::from([
            (
                VECTOR_MAP_TYPE_KEY.to_string(),
                Value::string(VECTOR_MAP_TYPE_SENTINEL),
            ),
            (VECTOR_MAP_VALUE_KEY.to_string(), Value::array(values)),
        ])
    }

    fn try_compact_vector(&mut self) {
        let MapValueInner::Fields(fields) = &self.inner else {
            return;
        };
        if fields.len() != 2 {
            return;
        }
        let RawVectorClassification::Valid(values) = classify_vector_map(fields) else {
            return;
        };
        let coords: Arc<[f64]> = values
            .iter()
            .map(|v| match v.value_type {
                Some(ValueType::DoubleValue(d)) => d,
                _ => unreachable!("classify_vector_map::Valid only contains DoubleValue"),
            })
            .collect();
        self.inner = MapValueInner::Vector(coords);
        self.debug_assert_invariants();
    }

    fn decompact_to_fields(&mut self) {
        let MapValueInner::Vector(coords) = &self.inner else {
            return;
        };
        let values = coords.iter().copied().map(Value::double).collect();
        self.inner = MapValueInner::Fields(Self::build_vector_fields(values));
    }

    #[inline(always)]
    fn debug_assert_invariants(&self) {
        #[cfg(debug_assertions)]
        debug_assert!(self.check_invariants());
    }

    #[cfg(debug_assertions)]
    fn check_invariants(&self) -> bool {
        match &self.inner {
            MapValueInner::Fields(fields) => !matches!(
                classify_vector_map(fields),
                RawVectorClassification::Valid(_)
            ),
            MapValueInner::Vector(coords) => {
                (1..=MAX_VECTOR_DIMENSIONS).contains(&coords.len())
                    && coords.iter().all(|d| !d.is_nan())
            }
        }
    }

    fn merge_map_entry(
        &mut self,
        wire_type: WireType,
        buf: &mut impl Buf,
        ctx: DecodeContext,
    ) -> Result<(), DecodeError> {
        check_wire_type(WireType::LengthDelimited, wire_type)?;
        match &mut self.inner {
            MapValueInner::Vector(_) => {
                self.decompact_to_fields();
                let _guard = CompactOnDrop(self);
                let MapValueInner::Fields(fields) = &mut _guard.0.inner else {
                    unreachable!("decompact_to_fields always transitions to Fields");
                };
                hash_map::merge(string::merge, message::merge, fields, buf, ctx)
            }
            MapValueInner::Fields(fields) if is_canonical_vector_type_only(fields) => {
                let mut entry = StreamingMapEntry::default();
                message::merge(wire_type, &mut entry, buf, ctx)?;
                match entry.into_vector_or_entry() {
                    Ok(coords) => {
                        self.inner = MapValueInner::Vector(Arc::from(coords));
                        self.debug_assert_invariants();
                    }
                    Err((key, val)) => {
                        let MapValueInner::Fields(fields) = &mut self.inner else {
                            unreachable!("inner remained Fields during streaming decode");
                        };
                        fields.insert(key, val);
                        self.try_compact_vector();
                    }
                }
                Ok(())
            }
            MapValueInner::Fields(fields) => {
                hash_map::merge(string::merge, message::merge, fields, buf, ctx)?;
                self.try_compact_vector();
                Ok(())
            }
        }
    }
}

impl fmt::Debug for MapValue {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match &self.inner {
            MapValueInner::Fields(fields) => {
                f.debug_struct("MapValue").field("fields", fields).finish()
            }
            MapValueInner::Vector(coords) => {
                let prefix = &coords[..coords.len().min(3)];
                f.debug_struct("Vector")
                    .field("dims", &coords.len())
                    .field("prefix", &prefix)
                    .finish()
            }
        }
    }
}

impl PartialEq for MapValue {
    fn eq(&self, other: &Self) -> bool {
        self.debug_assert_invariants();
        other.debug_assert_invariants();
        match (&self.inner, &other.inner) {
            (MapValueInner::Vector(a), MapValueInner::Vector(b)) => {
                Arc::ptr_eq(a, b) || a.as_ref() == b.as_ref()
            }
            (MapValueInner::Fields(a), MapValueInner::Fields(b)) => a == b,
            (MapValueInner::Vector(_), MapValueInner::Fields(_))
            | (MapValueInner::Fields(_), MapValueInner::Vector(_)) => false,
        }
    }
}

impl Eq for MapValue {}

#[inline]
fn encoded_len_str_field(tag: u32, s: &str) -> usize {
    key_len(tag) + encoded_len_varint(s.len() as u64) + s.len()
}

#[inline]
fn encode_str_field(tag: u32, s: &str, buf: &mut impl BufMut) {
    encode_key(tag, WireType::LengthDelimited, buf);
    encode_varint(s.len() as u64, buf);
    buf.put_slice(s.as_bytes());
}

#[inline]
fn encoded_len_len_delimited(tag: u32, body_len: usize) -> usize {
    key_len(tag) + encoded_len_varint(body_len as u64) + body_len
}

#[inline]
fn encode_len_delimited_header(tag: u32, body_len: usize, buf: &mut impl BufMut) {
    encode_key(tag, WireType::LengthDelimited, buf);
    encode_varint(body_len as u64, buf);
}

#[inline]
fn vector_type_entry_wire_lengths() -> (usize, usize) {
    let type_value_len = encoded_len_str_field(VALUE_STRING_TAG, VECTOR_MAP_TYPE_SENTINEL);
    let type_entry_len = encoded_len_str_field(MAP_ENTRY_KEY_TAG, VECTOR_MAP_TYPE_KEY)
        + encoded_len_len_delimited(MAP_ENTRY_VALUE_TAG, type_value_len);
    (type_value_len, type_entry_len)
}

#[inline]
fn vector_value_entry_wire_lengths(n: usize) -> (usize, usize, usize) {
    let element_len = ARRAY_DOUBLE_ELEMENT_PREFIX.len() + mem::size_of::<f64>();
    let array_body = element_len * n;
    let array_value_len = encoded_len_len_delimited(VALUE_ARRAY_TAG, array_body);
    let value_entry_len = encoded_len_str_field(MAP_ENTRY_KEY_TAG, VECTOR_MAP_VALUE_KEY)
        + encoded_len_len_delimited(MAP_ENTRY_VALUE_TAG, array_value_len);
    (array_body, array_value_len, value_entry_len)
}

impl Message for MapValue {
    fn encode_raw(&self, buf: &mut impl BufMut) {
        self.debug_assert_invariants();
        match &self.inner {
            MapValueInner::Fields(fields) => hash_map::encode(
                string::encode,
                string::encoded_len,
                message::encode,
                message::encoded_len,
                MAP_VALUE_FIELDS_TAG,
                fields,
                buf,
            ),
            MapValueInner::Vector(coords) => {
                let (type_value_len, type_entry_len) = vector_type_entry_wire_lengths();
                encode_len_delimited_header(MAP_VALUE_FIELDS_TAG, type_entry_len, buf);
                encode_str_field(MAP_ENTRY_KEY_TAG, VECTOR_MAP_TYPE_KEY, buf);
                encode_len_delimited_header(MAP_ENTRY_VALUE_TAG, type_value_len, buf);
                encode_str_field(VALUE_STRING_TAG, VECTOR_MAP_TYPE_SENTINEL, buf);

                let (array_body, array_value_len, value_entry_len) =
                    vector_value_entry_wire_lengths(coords.len());
                encode_len_delimited_header(MAP_VALUE_FIELDS_TAG, value_entry_len, buf);
                encode_str_field(MAP_ENTRY_KEY_TAG, VECTOR_MAP_VALUE_KEY, buf);
                encode_len_delimited_header(MAP_ENTRY_VALUE_TAG, array_value_len, buf);
                encode_len_delimited_header(VALUE_ARRAY_TAG, array_body, buf);
                for &d in coords.iter() {
                    buf.put_slice(&ARRAY_DOUBLE_ELEMENT_PREFIX);
                    buf.put_f64_le(d);
                }
            }
        }
    }

    fn merge_field(
        &mut self,
        tag: u32,
        wire_type: WireType,
        buf: &mut impl Buf,
        ctx: DecodeContext,
    ) -> Result<(), DecodeError> {
        if tag != MAP_VALUE_FIELDS_TAG {
            return skip_field(wire_type, tag, buf, ctx);
        }
        self.merge_map_entry(wire_type, buf, ctx)
            .map_err(|mut err| {
                err.push("MapValue", "fields");
                err
            })
    }

    #[inline]
    fn encoded_len(&self) -> usize {
        self.debug_assert_invariants();
        match &self.inner {
            MapValueInner::Fields(fields) => hash_map::encoded_len(
                string::encoded_len,
                message::encoded_len,
                MAP_VALUE_FIELDS_TAG,
                fields,
            ),
            MapValueInner::Vector(coords) => {
                let (_, type_entry_len) = vector_type_entry_wire_lengths();
                let (_, _, value_entry_len) = vector_value_entry_wire_lengths(coords.len());
                encoded_len_len_delimited(MAP_VALUE_FIELDS_TAG, type_entry_len)
                    + encoded_len_len_delimited(MAP_VALUE_FIELDS_TAG, value_entry_len)
            }
        }
    }

    fn clear(&mut self) {
        match &mut self.inner {
            MapValueInner::Fields(fields) => fields.clear(),
            MapValueInner::Vector(_) => {
                self.inner = MapValueInner::Fields(HashMap::new());
            }
        }
        self.debug_assert_invariants();
    }
}

fn is_canonical_vector_type_only(fields: &HashMap<String, Value>) -> bool {
    fields.len() == 1
        && matches!(
            fields.get(VECTOR_MAP_TYPE_KEY),
            Some(Value {
                value_type: Some(ValueType::StringValue(ty)),
            }) if ty == VECTOR_MAP_TYPE_SENTINEL
        )
}

fn coords_to_values(coords: Vec<f64>, extra_cap: usize) -> Vec<Value> {
    let mut values = Vec::with_capacity(coords.len() + extra_cap);
    values.extend(coords.into_iter().map(Value::double));
    values
}

#[derive(Default)]
struct StreamingMapEntry {
    key: String,
    value_seen: bool,
    value: StreamingValue,
}

impl StreamingMapEntry {
    fn into_vector_or_entry(mut self) -> Result<Vec<f64>, (String, Value)> {
        if self.key == VECTOR_MAP_VALUE_KEY
            && self.value.fallback.is_none()
            && self.value.array_seen
            && matches!(
                &self.value.array.coords,
                StreamedCoords::Coords(coords) if (1..=MAX_VECTOR_DIMENSIONS).contains(&coords.len())
            )
        {
            let StreamedCoords::Coords(coords) = mem::take(&mut self.value.array.coords) else {
                unreachable!("checked StreamedCoords::Coords above");
            };
            debug_assert!(coords.iter().all(|d| !d.is_nan()));
            return Ok(coords);
        }
        let val = self.value.materialize();
        Err((self.key, val))
    }
}

impl Message for StreamingMapEntry {
    fn encode_raw(&self, _buf: &mut impl BufMut) {
        unimplemented!("decode-only");
    }

    fn merge_field(
        &mut self,
        tag: u32,
        wire_type: WireType,
        buf: &mut impl Buf,
        ctx: DecodeContext,
    ) -> Result<(), DecodeError> {
        match tag {
            MAP_ENTRY_KEY_TAG => string::merge(wire_type, &mut self.key, buf, ctx),
            MAP_ENTRY_VALUE_TAG => {
                if self.value_seen {
                    let fb = self.value.ensure_fallback();
                    message::merge(wire_type, fb, buf, ctx)
                } else {
                    self.value_seen = true;
                    message::merge(wire_type, &mut self.value, buf, ctx)
                }
            }
            _ => skip_field(wire_type, tag, buf, ctx),
        }
    }

    fn encoded_len(&self) -> usize {
        unimplemented!("decode-only");
    }

    fn clear(&mut self) {
        unimplemented!("decode-only");
    }
}

#[derive(Default)]
struct StreamingValue {
    array_seen: bool,
    array:      StreamingArrayValue,
    fallback:   Option<Value>,
}

impl StreamingValue {
    fn materialize(&mut self) -> Value {
        if let Some(fb) = self.fallback.take() {
            return fb;
        }
        if !self.array_seen {
            return Value::default();
        }
        Value::array(match mem::take(&mut self.array.coords) {
            StreamedCoords::Empty => Vec::new(),
            StreamedCoords::Coords(coords) => coords_to_values(coords, 0),
            StreamedCoords::Fallback(values) => values,
        })
    }

    fn ensure_fallback(&mut self) -> &mut Value {
        if self.fallback.is_none() {
            let materialized = self.materialize();
            self.fallback = Some(materialized);
        }
        self.fallback.as_mut().expect("fallback initialized")
    }
}

impl Message for StreamingValue {
    fn encode_raw(&self, _buf: &mut impl BufMut) {
        unimplemented!("decode-only");
    }

    fn merge_field(
        &mut self,
        tag: u32,
        wire_type: WireType,
        buf: &mut impl Buf,
        ctx: DecodeContext,
    ) -> Result<(), DecodeError> {
        if let Some(fb) = &mut self.fallback {
            return fb.merge_field(tag, wire_type, buf, ctx);
        }
        if tag == VALUE_ARRAY_TAG && !self.array_seen {
            self.array_seen = true;
            return message::merge(wire_type, &mut self.array, buf, ctx).map_err(|mut err| {
                err.push("Value", "value_type");
                err
            });
        }
        let fb = self.ensure_fallback();
        fb.merge_field(tag, wire_type, buf, ctx)
    }

    fn encoded_len(&self) -> usize {
        unimplemented!("decode-only");
    }

    fn clear(&mut self) {
        unimplemented!("decode-only");
    }
}

#[derive(Default)]
enum StreamedCoords {
    #[default]
    Empty,
    Coords(Vec<f64>),
    Fallback(Vec<Value>),
}

#[derive(Default)]
struct StreamingArrayValue {
    coords: StreamedCoords,
}

impl Message for StreamingArrayValue {
    fn encode_raw(&self, _buf: &mut impl BufMut) {
        unimplemented!("decode-only");
    }

    fn merge_field(
        &mut self,
        tag: u32,
        wire_type: WireType,
        buf: &mut impl Buf,
        ctx: DecodeContext,
    ) -> Result<(), DecodeError> {
        if tag != ARRAY_VALUE_VALUES_TAG {
            return skip_field(wire_type, tag, buf, ctx);
        }
        if let StreamedCoords::Fallback(values) = &mut self.coords {
            return message::merge_repeated(wire_type, values, buf, ctx).map_err(|mut err| {
                err.push("ArrayValue", "values");
                err
            });
        }
        let mut elem = StreamingDoubleElement::default();
        message::merge(wire_type, &mut elem, buf, ctx).map_err(|mut err| {
            err.push("ArrayValue", "values");
            err
        })?;
        match elem.into_coord_or_value() {
            Ok(coord) => match &mut self.coords {
                StreamedCoords::Empty => {
                    self.coords = StreamedCoords::Coords(vec![coord]);
                }
                StreamedCoords::Coords(coords) => {
                    if coords.len() < MAX_VECTOR_DIMENSIONS {
                        coords.push(coord);
                    } else {
                        let StreamedCoords::Coords(coords) = mem::take(&mut self.coords) else {
                            unreachable!("checked StreamedCoords::Coords above");
                        };
                        let mut values = coords_to_values(coords, 1);
                        values.push(Value::double(coord));
                        self.coords = StreamedCoords::Fallback(values);
                    }
                }
                StreamedCoords::Fallback(_) => unreachable!("handled Fallback above"),
            },
            Err(val) => {
                let mut values = match mem::take(&mut self.coords) {
                    StreamedCoords::Empty => Vec::with_capacity(1),
                    StreamedCoords::Coords(coords) => coords_to_values(coords, 1),
                    StreamedCoords::Fallback(_) => unreachable!("handled Fallback above"),
                };
                values.push(val);
                self.coords = StreamedCoords::Fallback(values);
            }
        }
        Ok(())
    }

    fn encoded_len(&self) -> usize {
        unimplemented!("decode-only");
    }

    fn clear(&mut self) {
        unimplemented!("decode-only");
    }
}

#[derive(Default)]
struct StreamingDoubleElement {
    value:      f64,
    has_double: bool,
    fallback:   Option<Value>,
}

impl StreamingDoubleElement {
    fn into_coord_or_value(self) -> Result<f64, Value> {
        if let Some(fb) = self.fallback {
            return Err(fb);
        }
        if self.has_double && !self.value.is_nan() {
            Ok(self.value)
        } else if self.has_double {
            Err(Value::double(self.value))
        } else {
            Err(Value::default())
        }
    }
}

impl Message for StreamingDoubleElement {
    fn encode_raw(&self, _buf: &mut impl BufMut) {
        unimplemented!("decode-only");
    }

    fn merge_field(
        &mut self,
        tag: u32,
        wire_type: WireType,
        buf: &mut impl Buf,
        ctx: DecodeContext,
    ) -> Result<(), DecodeError> {
        if let Some(fb) = &mut self.fallback {
            return fb.merge_field(tag, wire_type, buf, ctx);
        }
        if tag == VALUE_DOUBLE_TAG {
            prost::encoding::double::merge(wire_type, &mut self.value, buf, ctx).map_err(
                |mut err| {
                    err.push("Value", "value_type");
                    err
                },
            )?;
            self.has_double = true;
            return Ok(());
        }
        let fb = self.fallback.insert(if self.has_double {
            Value::double(self.value)
        } else {
            Value::default()
        });
        fb.merge_field(tag, wire_type, buf, ctx)
    }

    fn encoded_len(&self) -> usize {
        unimplemented!("decode-only");
    }

    fn clear(&mut self) {
        unimplemented!("decode-only");
    }
}

#[cfg(test)]
mod tests {
    use std::{
        collections::{HashMap, VecDeque},
        panic::{AssertUnwindSafe, catch_unwind},
        sync::Arc,
    };

    use googletest::prelude::*;
    use prost::{
        Message,
        bytes::{Buf, Bytes, BytesMut},
        encoding::{WireType, encode_key, encode_varint, message, string},
    };

    use super::*;
    use crate::{google::firestore::v1::Value, vector_ext::VectorFormatError};

    /// Encodes a single `MapValue.fields` entry (`tag = 1`) from an explicit key and `Value`,
    /// allowing deterministic Order-1 or Order-2 test payloads.
    fn encode_map_entry(key: &str, value: &Value, buf: &mut Vec<u8>) {
        let key_len = string::encoded_len(1, &key.to_string());
        let val_len = message::encoded_len(2, value);
        let entry_len = key_len + val_len;
        encode_key(1, WireType::LengthDelimited, buf);
        encode_varint(entry_len as u64, buf);
        string::encode(1, &key.to_string(), buf);
        message::encode(2, value, buf);
    }

    fn encode_vector_order1_reference(coords: &[f64]) -> Vec<u8> {
        let mut buf = Vec::new();
        encode_map_entry(
            VECTOR_MAP_TYPE_KEY,
            &Value::string(VECTOR_MAP_TYPE_SENTINEL),
            &mut buf,
        );
        let values = coords.iter().copied().map(Value::double).collect();
        encode_map_entry(VECTOR_MAP_VALUE_KEY, &Value::array(values), &mut buf);
        buf
    }

    fn encode_vector_order2_reference(coords: &[f64]) -> Vec<u8> {
        let mut buf = Vec::new();
        let values = coords.iter().copied().map(Value::double).collect();
        encode_map_entry(VECTOR_MAP_VALUE_KEY, &Value::array(values), &mut buf);
        encode_map_entry(
            VECTOR_MAP_TYPE_KEY,
            &Value::string(VECTOR_MAP_TYPE_SENTINEL),
            &mut buf,
        );
        buf
    }

    /// Wraps a `MapEntry` payload (`tag = 1` value bytes) in an outer `MapValue.fields` record.
    fn wrap_outer_map_entry(entry_body: &[u8]) -> Vec<u8> {
        let mut buf = Vec::new();
        encode_key(1, WireType::LengthDelimited, &mut buf);
        encode_varint(entry_body.len() as u64, &mut buf);
        buf.extend_from_slice(entry_body);
        buf
    }

    struct ChunkedBuf {
        chunks:    VecDeque<Bytes>,
        remaining: usize,
    }

    impl Buf for ChunkedBuf {
        fn remaining(&self) -> usize {
            self.remaining
        }

        fn chunk(&self) -> &[u8] {
            self.chunks.front().map_or(&[], Bytes::as_ref)
        }

        fn advance(&mut self, mut cnt: usize) {
            assert!(cnt <= self.remaining, "advance past end of ChunkedBuf");
            self.remaining -= cnt;
            while cnt > 0 {
                let front = self.chunks.front_mut().expect("non-empty chunk");
                if cnt < front.len() {
                    front.advance(cnt);
                    break;
                }
                cnt -= front.len();
                self.chunks.pop_front();
            }
        }
    }

    /// Builds a chunked `Buf` splitting `bytes` into `chunk_size` segments. Uses `Buf::chain`
    /// directly for `<= 16` chunks and flat `ChunkedBuf` for large multi-thousand 1-byte splits so
    /// `Buf::remaining()` stays `O(1)`.
    fn make_chunked_buf(bytes: &[u8], chunk_size: usize) -> Box<dyn Buf> {
        let mut chunks: VecDeque<Bytes> = bytes
            .chunks(chunk_size)
            .map(Bytes::copy_from_slice)
            .collect();
        if chunks.len() <= 16 {
            let mut buf: Box<dyn Buf> = match chunks.pop_front() {
                Some(first) => Box::new(first),
                None => Box::new(Bytes::new()),
            };
            for chunk in chunks {
                buf = Box::new(buf.chain(chunk));
            }
            return buf;
        }
        Box::new(ChunkedBuf {
            chunks,
            remaining: bytes.len(),
        })
    }

    /// Decodes a byte slice split across chunks of `chunk_size` chained via `Buf::chain`.
    fn decode_chunked<M: Message + Default>(
        bytes: &[u8],
        chunk_size: usize,
    ) -> Result<M, DecodeError> {
        M::decode(make_chunked_buf(bytes, chunk_size))
    }

    #[gtest]
    fn default_from_and_from_coords_enforce_representation_invariants() {
        let empty = MapValue::default();
        expect_false!(empty.is_vector());
        expect_that!(empty.as_fields(), some(anything()));
        expect_that!(empty.as_vector_arc(), none());
        expect_eq!(
            empty.classify_vector(),
            VectorClassification::NotVectorMap(&HashMap::new())
        );

        let v1 = MapValue::from_coords(vec![-0.0, 1.5, f64::INFINITY, f64::NEG_INFINITY]);
        expect_true!(v1.is_vector());
        expect_that!(v1.as_fields(), none());
        let arc = v1.as_vector_arc().unwrap();
        expect_eq!(arc.len(), 4);
        expect_eq!(arc[0].to_bits(), (-0.0_f64).to_bits());
        expect_eq!(arc[2], f64::INFINITY);
        expect_eq!(arc[3], f64::NEG_INFINITY);
        expect_eq!(
            v1.classify_vector(),
            VectorClassification::Valid(arc.as_ref())
        );

        let max_d = MapValue::from_coords(vec![1.0; MAX_VECTOR_DIMENSIONS]);
        expect_true!(max_d.is_vector());

        // Invalid dimensions & NaN fall back to Fields and retain exact classification.
        let empty_vec = MapValue::from_coords(vec![]);
        expect_false!(empty_vec.is_vector());
        expect_eq!(
            empty_vec.classify_vector(),
            VectorClassification::Invalid(VectorFormatError::EmptyVector)
        );

        let too_many = MapValue::from_coords(vec![0.0; MAX_VECTOR_DIMENSIONS + 1]);
        expect_false!(too_many.is_vector());
        expect_eq!(
            too_many.classify_vector(),
            VectorClassification::Invalid(VectorFormatError::TooManyDimensions)
        );

        let nan_vec = MapValue::from_coords(vec![1.0, f64::NAN]);
        expect_false!(nan_vec.is_vector());
        expect_eq!(
            nan_vec.classify_vector(),
            VectorClassification::Invalid(VectorFormatError::NanElement)
        );

        // From<HashMap> compacts valid vectors and ignores maps with len != 2.
        let compacted = MapValue::from(HashMap::from([
            (
                VECTOR_MAP_TYPE_KEY.to_string(),
                Value::string(VECTOR_MAP_TYPE_SENTINEL),
            ),
            (
                VECTOR_MAP_VALUE_KEY.to_string(),
                Value::array(vec![Value::double(2.0)]),
            ),
        ]));
        expect_true!(compacted.is_vector());

        let one_entry = MapValue::from(HashMap::from([(
            VECTOR_MAP_TYPE_KEY.to_string(),
            Value::string(VECTOR_MAP_TYPE_SENTINEL),
        )]));
        expect_false!(one_entry.is_vector());
        expect_eq!(
            one_entry.classify_vector(),
            VectorClassification::Invalid(VectorFormatError::MissingValueArray)
        );

        let three_entries = MapValue::from(HashMap::from([
            (
                VECTOR_MAP_TYPE_KEY.to_string(),
                Value::string(VECTOR_MAP_TYPE_SENTINEL),
            ),
            (
                VECTOR_MAP_VALUE_KEY.to_string(),
                Value::array(vec![Value::double(1.0)]),
            ),
            ("extra".to_string(), Value::integer(1)),
        ]));
        expect_false!(three_entries.is_vector());
        expect_eq!(
            three_entries.classify_vector(),
            VectorClassification::Invalid(VectorFormatError::ExtraneousEntries)
        );

        let non_double = MapValue::from(HashMap::from([
            (
                VECTOR_MAP_TYPE_KEY.to_string(),
                Value::string(VECTOR_MAP_TYPE_SENTINEL),
            ),
            (
                VECTOR_MAP_VALUE_KEY.to_string(),
                Value::array(vec![Value::integer(1)]),
            ),
        ]));
        expect_eq!(
            non_double.classify_vector(),
            VectorClassification::Invalid(VectorFormatError::NonDoubleElement)
        );
    }

    #[gtest]
    fn equality_storage_eq_clone_and_bounded_debug() {
        let neg = MapValue::from_coords(vec![-0.0, 1.0]);
        let neg_clone = neg.clone();
        let pos = MapValue::from_coords(vec![0.0, 1.0]);
        let other = MapValue::from_coords(vec![0.0, 2.0]);
        let regular = MapValue::from(HashMap::from([("a".to_string(), Value::integer(1))]));
        let regular_double = MapValue::from(HashMap::from([("a".to_string(), Value::double(1.0))]));

        // Shared Arc fast path
        expect_true!(Arc::ptr_eq(
            neg.as_vector_arc().unwrap(),
            neg_clone.as_vector_arc().unwrap()
        ));
        expect_eq!(neg, neg_clone);
        expect_true!(neg.storage_eq(&neg_clone));

        // Distinct Arcs: PartialEq treats -0.0 == +0.0; storage_eq distinguishes sign bits
        expect_eq!(neg, pos);
        expect_false!(neg.storage_eq(&pos));
        expect_ne!(pos, other);
        expect_false!(pos.storage_eq(&other));
        expect_ne!(neg, regular);
        expect_false!(neg.storage_eq(&regular));

        // Regular maps delegate PartialEq and storage_eq appropriately
        expect_eq!(regular, regular_double);
        expect_false!(regular.storage_eq(&regular_double));
        expect_true!(regular.storage_eq(&regular));

        // Debug bounds Vector output to <= 3 prefix elements
        let big = MapValue::from_coords((0..MAX_VECTOR_DIMENSIONS).map(|i| i as f64).collect());
        let big_dbg = format!("{big:?}");
        expect_eq!(big_dbg, "Vector { dims: 2048, prefix: [0.0, 1.0, 2.0] }");

        let small = MapValue::from_coords(vec![4.5]);
        expect_eq!(format!("{small:?}"), "Vector { dims: 1, prefix: [4.5] }");

        let empty_dbg = format!("{:?}", MapValue::default());
        expect_eq!(empty_dbg, "MapValue { fields: {} }");
    }

    #[gtest]
    fn storage_eq_with_stack_vectors_nan_and_deep_map_chains() {
        // 1. Arc::ptr_eq vector equality
        let vec_shared = MapValue::from_coords(vec![1.5, -0.0, 3.25]);
        let vec_clone = vec_shared.clone();
        expect_true!(Arc::ptr_eq(
            vec_shared.as_vector_arc().unwrap(),
            vec_clone.as_vector_arc().unwrap()
        ));

        let mut stack = Vec::new();
        expect_true!(vec_shared.storage_eq_with_stack(&vec_clone, &mut stack));
        expect_true!(stack.is_empty());

        let v_shared = Value {
            value_type: Some(ValueType::MapValue(vec_shared.clone())),
        };
        let v_clone = Value {
            value_type: Some(ValueType::MapValue(vec_clone.clone())),
        };
        expect_true!(v_shared.storage_eq_with_stack(&v_clone, &mut stack));
        expect_true!(stack.is_empty());

        // 2. Element-wise to_bits() vector equality (including distinct Arcs and -0.0 vs +0.0)
        let vec_distinct_eq = MapValue::from_coords(vec![1.5, -0.0, 3.25]);
        let vec_pos_zero = MapValue::from_coords(vec![1.5, 0.0, 3.25]);
        let vec_diff_len = MapValue::from_coords(vec![1.5, -0.0]);
        expect_false!(Arc::ptr_eq(
            vec_shared.as_vector_arc().unwrap(),
            vec_distinct_eq.as_vector_arc().unwrap()
        ));
        expect_true!(vec_shared.storage_eq_with_stack(&vec_distinct_eq, &mut stack));
        expect_false!(vec_shared.storage_eq_with_stack(&vec_pos_zero, &mut stack));
        expect_false!(vec_shared.storage_eq_with_stack(&vec_diff_len, &mut stack));

        // Malformed NaN vectors stay in Fields and preserve bit-exact NaN equality via to_bits().
        let pos_nan = f64::from_bits(0x7ff8_0000_0000_0001);
        let neg_nan = f64::from_bits(0xfff8_0000_0000_0001);
        let nan_a = MapValue::from_coords(vec![pos_nan, 2.0]);
        let nan_a_same = MapValue::from_coords(vec![pos_nan, 2.0]);
        let nan_b_diff_bits = MapValue::from_coords(vec![neg_nan, 2.0]);
        expect_false!(nan_a.is_vector());
        expect_true!(nan_a.storage_eq(&nan_a_same));
        expect_false!(nan_a.storage_eq(&nan_b_diff_bits));

        let v_nan_a = Value {
            value_type: Some(ValueType::MapValue(nan_a)),
        };
        let v_nan_a_same = Value {
            value_type: Some(ValueType::MapValue(nan_a_same)),
        };
        let v_nan_b_diff_bits = Value {
            value_type: Some(ValueType::MapValue(nan_b_diff_bits)),
        };
        expect_true!(v_nan_a.storage_eq_with_stack(&v_nan_a_same, &mut stack));
        expect_false!(v_nan_a.storage_eq_with_stack(&v_nan_b_diff_bits, &mut stack));

        // Fields storage_eq_with_stack validates scalars/leaves inline without clearing caller
        // stack, appends only deferred non-empty container pairs, and rejects variant/len/key/
        // scalar mismatches before pushing.
        let sentinel_a = Value::integer(1);
        let sentinel_b = Value::integer(1);
        stack.clear();
        stack.push((&sentinel_a, &sentinel_b));
        let scalar_map_a = MapValue::from(HashMap::from([("k".to_string(), Value::integer(10))]));
        let scalar_map_b = MapValue::from(HashMap::from([("k".to_string(), Value::integer(10))]));
        expect_true!(scalar_map_a.storage_eq_with_stack(&scalar_map_b, &mut stack));
        expect_eq!(stack.len(), 1);

        let map_a = MapValue::from(HashMap::from([
            ("k".to_string(), Value::integer(10)),
            ("nested".to_string(), Value::array(vec![Value::integer(1)])),
        ]));
        let map_b = MapValue::from(HashMap::from([
            ("k".to_string(), Value::integer(10)),
            ("nested".to_string(), Value::array(vec![Value::integer(1)])),
        ]));
        let map_diff_scalar = MapValue::from(HashMap::from([
            ("k".to_string(), Value::integer(11)),
            ("nested".to_string(), Value::array(vec![Value::integer(1)])),
        ]));
        let map_diff_key = MapValue::from(HashMap::from([
            ("other".to_string(), Value::integer(10)),
            ("nested".to_string(), Value::array(vec![Value::integer(1)])),
        ]));
        let map_diff_len = MapValue::from(HashMap::from([("k".to_string(), Value::integer(10))]));
        expect_false!(map_a.storage_eq_with_stack(&map_diff_scalar, &mut stack));
        expect_eq!(stack.len(), 1);
        expect_false!(map_a.storage_eq_with_stack(&map_diff_key, &mut stack));
        expect_eq!(stack.len(), 1);
        expect_false!(map_a.storage_eq_with_stack(&map_diff_len, &mut stack));
        expect_eq!(stack.len(), 1);
        expect_false!(vec_shared.storage_eq_with_stack(&map_a, &mut stack));
        expect_false!(map_a.storage_eq_with_stack(&vec_shared, &mut stack));
        expect_true!(map_a.storage_eq_with_stack(&map_b, &mut stack));
        expect_eq!(stack.len(), 2);
        stack.clear();

        // 3. 500+ level nested MapValue chains via MapValue::storage_eq and
        //    Value::storage_eq_with_stack
        const DEPTH: usize = 600;
        fn build_deep_map(depth: usize, leaf: Value) -> MapValue {
            let mut current = MapValue::from(HashMap::from([("leaf".to_string(), leaf)]));
            for _ in 0..depth {
                current = MapValue::from(HashMap::from([(
                    "next".to_string(),
                    Value {
                        value_type: Some(ValueType::MapValue(current)),
                    },
                )]));
            }
            current
        }

        let deep_a = build_deep_map(DEPTH, Value::integer(7));
        let deep_a_copy = build_deep_map(DEPTH, Value::integer(7));
        let deep_diff = build_deep_map(DEPTH, Value::double(7.0));
        expect_true!(deep_a.storage_eq(&deep_a_copy));
        expect_false!(deep_a.storage_eq(&deep_diff));

        let v_deep_a = Value {
            value_type: Some(ValueType::MapValue(deep_a)),
        };
        let v_deep_a_copy = Value {
            value_type: Some(ValueType::MapValue(deep_a_copy)),
        };
        let v_deep_diff = Value {
            value_type: Some(ValueType::MapValue(deep_diff)),
        };
        expect_true!(v_deep_a.storage_eq_with_stack(&v_deep_a_copy, &mut stack));
        expect_true!(stack.is_empty());
        expect_false!(v_deep_a.storage_eq_with_stack(&v_deep_diff, &mut stack));
        expect_true!(stack.is_empty());
    }

    #[gtest]
    fn compact_on_drop_runs_on_normal_err_and_panic_unwind() {
        let mut vec_map = MapValue::from_coords(vec![1.0]);
        expect_that!(vec_map.with_fields_mut(|_| 42), none());

        // Normal return compaction
        let mut map = MapValue::from(HashMap::from([(
            VECTOR_MAP_TYPE_KEY.to_string(),
            Value::string(VECTOR_MAP_TYPE_SENTINEL),
        )]));
        let res = map.with_fields_mut(|fields| {
            fields.insert(
                VECTOR_MAP_VALUE_KEY.to_string(),
                Value::array(vec![Value::double(3.0)]),
            );
            "ok"
        });
        expect_eq!(res, Some("ok"));
        expect_true!(map.is_vector());

        // Early Err return compaction
        let mut map_err = MapValue::from(HashMap::from([(
            VECTOR_MAP_TYPE_KEY.to_string(),
            Value::string(VECTOR_MAP_TYPE_SENTINEL),
        )]));
        let err_res: Option<Result<(), &str>> = map_err.with_fields_mut(|fields| {
            fields.insert(
                VECTOR_MAP_VALUE_KEY.to_string(),
                Value::array(vec![Value::double(4.0)]),
            );
            Err("boom")
        });
        expect_eq!(err_res, Some(Err("boom")));
        expect_true!(map_err.is_vector());

        // Panic unwind compaction
        let mut map_panic = MapValue::from(HashMap::from([(
            VECTOR_MAP_TYPE_KEY.to_string(),
            Value::string(VECTOR_MAP_TYPE_SENTINEL),
        )]));
        let panicked = catch_unwind(AssertUnwindSafe(|| {
            let _ = map_panic.with_fields_mut(|fields| {
                fields.insert(
                    VECTOR_MAP_VALUE_KEY.to_string(),
                    Value::array(vec![Value::double(5.0)]),
                );
                panic!("unwind test");
            });
        }));
        expect_true!(panicked.is_err());
        expect_true!(map_panic.is_vector());
        expect_eq!(map_panic.as_vector_arc().map(Arc::as_ref), Some(&[5.0][..]));
    }

    #[cfg(debug_assertions)]
    #[gtest]
    fn decompact_temporarily_violates_invariant_until_recompacted() {
        let mut map = MapValue::from_coords(vec![1.0, -0.0]);
        expect_true!(map.check_invariants());
        map.try_compact_vector();
        expect_true!(map.is_vector());
        map.decompact_to_fields();
        expect_false!(map.check_invariants());
        map.try_compact_vector();
        expect_true!(map.check_invariants());
        expect_true!(map.is_vector());

        let empty_raw = MapValue {
            inner: MapValueInner::Vector(Arc::from([])),
        };
        expect_false!(empty_raw.check_invariants());
        let too_many_raw = MapValue {
            inner: MapValueInner::Vector(Arc::from(vec![0.0; MAX_VECTOR_DIMENSIONS + 1])),
        };
        expect_false!(too_many_raw.check_invariants());
        let nan_raw = MapValue {
            inner: MapValueInner::Vector(Arc::from([f64::NAN])),
        };
        expect_false!(nan_raw.check_invariants());
    }

    #[gtest]
    fn streaming_adapters_and_guards_preserve_fast_paths_and_invariants() {
        use crate::google::firestore::v1::ArrayValue;

        // 1. is_canonical_vector_type_only helper
        expect_true!(is_canonical_vector_type_only(&HashMap::from([(
            VECTOR_MAP_TYPE_KEY.to_string(),
            Value::string(VECTOR_MAP_TYPE_SENTINEL),
        )])));
        expect_false!(is_canonical_vector_type_only(&HashMap::new()));
        expect_false!(is_canonical_vector_type_only(&HashMap::from([(
            VECTOR_MAP_TYPE_KEY.to_string(),
            Value::string("__other__"),
        )])));
        expect_false!(is_canonical_vector_type_only(&HashMap::from([(
            VECTOR_MAP_TYPE_KEY.to_string(),
            Value::integer(1),
        )])));
        expect_false!(is_canonical_vector_type_only(&HashMap::from([
            (
                VECTOR_MAP_TYPE_KEY.to_string(),
                Value::string(VECTOR_MAP_TYPE_SENTINEL),
            ),
            ("extra".to_string(), Value::integer(1)),
        ])));

        // 2. StreamingValue stays on Coords fast path on first tag == 9, falls back on duplicate
        //    tag == 9
        let first_val_wire =
            Value::array(vec![Value::double(1.0), Value::double(2.0)]).encode_to_vec();
        let mut sv = StreamingValue::default();
        sv.merge(first_val_wire.as_slice()).unwrap();
        expect_true!(sv.array_seen);
        expect_true!(sv.fallback.is_none());
        expect_true!(matches!(
            &sv.array.coords,
            StreamedCoords::Coords(c) if c == &[1.0, 2.0]
        ));

        let second_val_wire = Value::array(vec![Value::double(3.0)]).encode_to_vec();
        sv.merge(second_val_wire.as_slice()).unwrap();
        expect_true!(sv.fallback.is_some());
        expect_eq!(
            sv.materialize(),
            Value::array(vec![
                Value::double(1.0),
                Value::double(2.0),
                Value::double(3.0)
            ])
        );

        // 3. StreamingArrayValue preserves Coords for 2 and 2048 elements, falls back at 2049
        let arr2_wire = ArrayValue {
            values: vec![Value::double(1.0), Value::double(2.0)],
        }
        .encode_to_vec();
        let mut sa2 = StreamingArrayValue::default();
        sa2.merge(arr2_wire.as_slice()).unwrap();
        expect_true!(matches!(
            &sa2.coords,
            StreamedCoords::Coords(c) if c.len() == 2
        ));

        let arr2048_wire = ArrayValue {
            values: vec![Value::double(1.0); MAX_VECTOR_DIMENSIONS],
        }
        .encode_to_vec();
        let mut sa2048 = StreamingArrayValue::default();
        sa2048.merge(arr2048_wire.as_slice()).unwrap();
        expect_true!(matches!(
            &sa2048.coords,
            StreamedCoords::Coords(c) if c.len() == MAX_VECTOR_DIMENSIONS
        ));

        let arr2049_wire = ArrayValue {
            values: vec![Value::double(1.0); MAX_VECTOR_DIMENSIONS + 1],
        }
        .encode_to_vec();
        let mut sa2049 = StreamingArrayValue::default();
        sa2049.merge(arr2049_wire.as_slice()).unwrap();
        expect_true!(matches!(
            &sa2049.coords,
            StreamedCoords::Fallback(v) if v.len() == MAX_VECTOR_DIMENSIONS + 1
        ));
    }

    #[gtest]
    fn encode_matches_canonical_order1_reference_and_exact_len() {
        for dims in [1usize, 3, 1536, MAX_VECTOR_DIMENSIONS] {
            let mut coords: Vec<f64> = (0..dims).map(|i| (i as f64) * 0.5).collect();
            coords[0] = -0.0;
            if dims > 1 {
                coords[1] = 0.0;
                coords[2] = f64::INFINITY;
            }
            let map = MapValue::from_coords(coords.clone());
            let expected = encode_vector_order1_reference(&coords);
            let encoded = map.encode_to_vec();
            expect_eq!(map.encoded_len(), expected.len());
            expect_eq!(encoded.len(), map.encoded_len());
            expect_eq!(encoded, expected);
        }

        let v1536 = MapValue::from_coords(vec![0.0; 1536]);
        expect_eq!(v1536.encoded_len(), 16_942);
        let v2048 = MapValue::from_coords(vec![0.0; 2048]);
        expect_eq!(v2048.encoded_len(), 22_574);
    }

    #[gtest]
    fn decodes_order1_order2_chunked_and_clear() {
        let coords: Vec<f64> = (0..1536)
            .map(|i| match i {
                0 => -0.0,
                1 => f64::INFINITY,
                2 => f64::NEG_INFINITY,
                _ => (i as f64) * 0.25,
            })
            .collect();
        let order1 = encode_vector_order1_reference(&coords);
        let order2 = encode_vector_order2_reference(&coords);

        for bytes in [&order1, &order2] {
            for chunk_size in [1, 7, 16_384, bytes.len()] {
                let decoded: MapValue = decode_chunked(bytes, chunk_size).unwrap();
                expect_true!(decoded.is_vector());
                expect_true!(decoded.storage_eq(&MapValue::from_coords(coords.clone())));
            }
        }

        // clear() resets Vector to empty Fields and clears Fields capacity cleanly
        let mut map = MapValue::decode(order1.as_slice()).unwrap();
        expect_true!(map.is_vector());
        map.clear();
        expect_false!(map.is_vector());
        expect_eq!(map, MapValue::default());
        map.clear();
        expect_eq!(map, MapValue::default());

        // Single-entry {"value": [1.0]} and {"__type__": "__other__", "value": [1.0]} stay Fields
        let mut only_value = Vec::new();
        encode_map_entry(
            VECTOR_MAP_VALUE_KEY,
            &Value::array(vec![Value::double(1.0)]),
            &mut only_value,
        );
        let decoded_only_value = MapValue::decode(only_value.as_slice()).unwrap();
        expect_false!(decoded_only_value.is_vector());
        expect_eq!(
            decoded_only_value.classify_vector(),
            VectorClassification::NotVectorMap(decoded_only_value.as_fields().unwrap())
        );

        let mut other_type = Vec::new();
        encode_map_entry(
            VECTOR_MAP_TYPE_KEY,
            &Value::string("__other__"),
            &mut other_type,
        );
        encode_map_entry(
            VECTOR_MAP_VALUE_KEY,
            &Value::array(vec![Value::double(1.0)]),
            &mut other_type,
        );
        let decoded_other = MapValue::decode(other_type.as_slice()).unwrap();
        expect_false!(decoded_other.is_vector());
    }

    #[gtest]
    fn framing_wire_type_and_utf8_errors_and_existing_vector_recompaction() {
        // Invalid wire type on outer tag == 1 attaches ("MapValue", "fields")
        let mut bad_outer_wt = Vec::new();
        encode_key(1, WireType::Varint, &mut bad_outer_wt);
        encode_varint(1, &mut bad_outer_wt);
        let err = MapValue::decode(bad_outer_wt.as_slice()).unwrap_err();
        expect_that!(err.to_string(), contains_substring("MapValue.fields"));
        expect_that!(err.to_string(), contains_substring("invalid wire type"));

        // Existing Vector with invalid outer tag == 1 wire type preserves Vector without panic
        let mut existing = MapValue::from_coords(vec![-0.0, 2.0]);
        let err_existing = existing.merge(bad_outer_wt.as_slice()).unwrap_err();
        expect_that!(
            err_existing.to_string(),
            contains_substring("MapValue.fields")
        );
        expect_true!(existing.storage_eq(&MapValue::from_coords(vec![-0.0, 2.0])));

        // Unknown outer tag (tag != 1) skips without disturbing Vector and does NOT push
        // MapValue.fields
        let mut unknown_outer = Vec::new();
        encode_key(99, WireType::Varint, &mut unknown_outer);
        encode_varint(42, &mut unknown_outer);
        existing.merge(unknown_outer.as_slice()).unwrap();
        expect_true!(existing.storage_eq(&MapValue::from_coords(vec![-0.0, 2.0])));

        let mut bad_unknown_outer = Vec::new();
        encode_key(99, WireType::Varint, &mut bad_unknown_outer);
        // Truncated varint -> BufferUnderflow without ("MapValue", "fields")
        let err_skip = existing.merge(bad_unknown_outer.as_slice()).unwrap_err();
        expect_that!(
            err_skip.to_string(),
            not(contains_substring("MapValue.fields"))
        );
        expect_true!(existing.storage_eq(&MapValue::from_coords(vec![-0.0, 2.0])));

        // Existing Vector + second tag == 1 merge:
        // 1) mid-entry error re-compacts back to Vector
        let mut bad_utf8_entry = Vec::new();
        encode_key(1, WireType::LengthDelimited, &mut bad_utf8_entry);
        encode_varint(4, &mut bad_utf8_entry); // key tag+len+2 invalid bytes = 4
        encode_key(1, WireType::LengthDelimited, &mut bad_utf8_entry);
        encode_varint(2, &mut bad_utf8_entry);
        bad_utf8_entry.extend_from_slice(&[0xFF, 0xFE]);
        let err_utf8 = existing.merge(bad_utf8_entry.as_slice()).unwrap_err();
        expect_that!(err_utf8.to_string(), contains_substring("MapValue.fields"));
        expect_true!(existing.storage_eq(&MapValue::from_coords(vec![-0.0, 2.0])));

        // 2) overwriting "value" with valid array re-compacts
        let mut overwrite_val = Vec::new();
        encode_map_entry(
            VECTOR_MAP_VALUE_KEY,
            &Value::array(vec![Value::double(9.0)]),
            &mut overwrite_val,
        );
        existing.merge(overwrite_val.as_slice()).unwrap();
        expect_true!(existing.storage_eq(&MapValue::from_coords(vec![9.0])));

        // 3) adding "extra" transitions to Fields while keeping existing coords intact
        let mut add_extra = Vec::new();
        encode_map_entry("extra", &Value::integer(1), &mut add_extra);
        existing.merge(add_extra.as_slice()).unwrap();
        expect_eq!(
            existing.classify_vector(),
            VectorClassification::Invalid(VectorFormatError::ExtraneousEntries)
        );

        // Truncated giant ArrayValue length prefix on Order-1 returns BufferUnderflow without OOM
        let mut type_only = Vec::new();
        encode_map_entry(
            VECTOR_MAP_TYPE_KEY,
            &Value::string(VECTOR_MAP_TYPE_SENTINEL),
            &mut type_only,
        );
        let mut value_tag = Vec::new();
        encode_key(9, WireType::LengthDelimited, &mut value_tag);
        encode_varint(1_000_000_000, &mut value_tag); // truncated array body
        let mut entry_body = Vec::new();
        string::encode(1, &VECTOR_MAP_VALUE_KEY.to_string(), &mut entry_body);
        encode_key(2, WireType::LengthDelimited, &mut entry_body);
        encode_varint(value_tag.len() as u64, &mut entry_body);
        entry_body.extend_from_slice(&value_tag);
        let mut truncated_payload = type_only.clone();
        truncated_payload.extend_from_slice(&wrap_outer_map_entry(&entry_body));
        let err_underflow = MapValue::decode(truncated_payload.as_slice()).unwrap_err();
        expect_that!(
            err_underflow.to_string(),
            contains_substring("buffer underflow")
        );

        // DelimitedLengthExceeded when inner element extends past ArrayValue boundary
        let mut bad_delim_elem = Vec::new();
        prost::encoding::double::encode(3, &1.0, &mut bad_delim_elem);
        let mut bad_delim_arr = Vec::new();
        encode_key(1, WireType::LengthDelimited, &mut bad_delim_arr);
        encode_varint(bad_delim_elem.len() as u64, &mut bad_delim_arr);
        bad_delim_arr.extend_from_slice(&bad_delim_elem);
        let mut bad_delim_val = Vec::new();
        encode_key(9, WireType::LengthDelimited, &mut bad_delim_val);
        encode_varint(3, &mut bad_delim_val); // claims 3 bytes, element actually consumes 11
        bad_delim_val.extend_from_slice(&bad_delim_arr);
        let mut bad_delim_entry = Vec::new();
        string::encode(1, &VECTOR_MAP_VALUE_KEY.to_string(), &mut bad_delim_entry);
        encode_key(2, WireType::LengthDelimited, &mut bad_delim_entry);
        encode_varint(bad_delim_val.len() as u64, &mut bad_delim_entry);
        bad_delim_entry.extend_from_slice(&bad_delim_val);
        let mut bad_delim_msg = type_only.clone();
        bad_delim_msg.extend_from_slice(&wrap_outer_map_entry(&bad_delim_entry));
        let err_delim = MapValue::decode(bad_delim_msg.as_slice()).unwrap_err();
        expect_that!(
            err_delim.to_string(),
            contains_substring("delimited length exceeded")
        );

        // Invalid wire type on StreamingMapEntry tag 1, tag 2, and StreamingValue tag 9
        let mut bad_key_wt = Vec::new();
        encode_key(1, WireType::Varint, &mut bad_key_wt);
        encode_varint(1, &mut bad_key_wt);
        let mut payload = type_only.clone();
        payload.extend_from_slice(&wrap_outer_map_entry(&bad_key_wt));
        expect_that!(
            MapValue::decode(payload.as_slice())
                .unwrap_err()
                .to_string(),
            contains_substring("invalid wire type")
        );

        let mut bad_val_wt = Vec::new();
        string::encode(1, &VECTOR_MAP_VALUE_KEY.to_string(), &mut bad_val_wt);
        encode_key(2, WireType::Varint, &mut bad_val_wt);
        encode_varint(1, &mut bad_val_wt);
        let mut payload2 = type_only.clone();
        payload2.extend_from_slice(&wrap_outer_map_entry(&bad_val_wt));
        expect_that!(
            MapValue::decode(payload2.as_slice())
                .unwrap_err()
                .to_string(),
            contains_substring("invalid wire type")
        );

        let mut bad_arr_wt_val = Vec::new();
        encode_key(9, WireType::Varint, &mut bad_arr_wt_val);
        encode_varint(1, &mut bad_arr_wt_val);
        let mut bad_arr_entry = Vec::new();
        string::encode(1, &VECTOR_MAP_VALUE_KEY.to_string(), &mut bad_arr_entry);
        encode_key(2, WireType::LengthDelimited, &mut bad_arr_entry);
        encode_varint(bad_arr_wt_val.len() as u64, &mut bad_arr_entry);
        bad_arr_entry.extend_from_slice(&bad_arr_wt_val);
        let mut payload3 = type_only.clone();
        payload3.extend_from_slice(&wrap_outer_map_entry(&bad_arr_entry));
        expect_that!(
            MapValue::decode(payload3.as_slice())
                .unwrap_err()
                .to_string(),
            contains_substring("invalid wire type")
        );

        // Invalid UTF-8 in StreamingMapEntry tag 1
        let mut bad_utf8_stream = Vec::new();
        encode_key(1, WireType::LengthDelimited, &mut bad_utf8_stream);
        encode_varint(2, &mut bad_utf8_stream);
        bad_utf8_stream.extend_from_slice(&[0xFF, 0xFE]);
        let mut payload4 = type_only.clone();
        payload4.extend_from_slice(&wrap_outer_map_entry(&bad_utf8_stream));
        expect_that!(
            MapValue::decode(payload4.as_slice())
                .unwrap_err()
                .to_string(),
            contains_substring("not UTF-8 encoded")
        );

        // Invalid wire type on StreamingDoubleElement tag == 3
        let mut bad_dbl_elem = Vec::new();
        encode_key(3, WireType::Varint, &mut bad_dbl_elem);
        encode_varint(1, &mut bad_dbl_elem);
        let mut bad_dbl_arr = Vec::new();
        encode_key(1, WireType::LengthDelimited, &mut bad_dbl_arr);
        encode_varint(bad_dbl_elem.len() as u64, &mut bad_dbl_arr);
        bad_dbl_arr.extend_from_slice(&bad_dbl_elem);
        let mut bad_dbl_val = Vec::new();
        encode_key(9, WireType::LengthDelimited, &mut bad_dbl_val);
        encode_varint(bad_dbl_arr.len() as u64, &mut bad_dbl_val);
        bad_dbl_val.extend_from_slice(&bad_dbl_arr);
        let mut bad_dbl_entry = Vec::new();
        string::encode(1, &VECTOR_MAP_VALUE_KEY.to_string(), &mut bad_dbl_entry);
        encode_key(2, WireType::LengthDelimited, &mut bad_dbl_entry);
        encode_varint(bad_dbl_val.len() as u64, &mut bad_dbl_entry);
        bad_dbl_entry.extend_from_slice(&bad_dbl_val);
        let mut payload5 = type_only.clone();
        payload5.extend_from_slice(&wrap_outer_map_entry(&bad_dbl_entry));
        let err_dbl = MapValue::decode(payload5.as_slice()).unwrap_err();
        expect_that!(
            err_dbl.to_string(),
            contains_substring(
                "Value.value_type: ArrayValue.values: Value.value_type: MapValue.fields: invalid \
                 wire type"
            )
        );

        // Invalid wire type on StreamedCoords::Fallback element (tag == 1 after non-double element)
        let mut int_elem = Vec::new();
        prost::encoding::int64::encode(2, &7, &mut int_elem);
        let mut fb_arr = Vec::new();
        encode_key(1, WireType::LengthDelimited, &mut fb_arr);
        encode_varint(int_elem.len() as u64, &mut fb_arr);
        fb_arr.extend_from_slice(&int_elem);
        encode_key(1, WireType::Varint, &mut fb_arr);
        encode_varint(1, &mut fb_arr);
        let mut fb_val = Vec::new();
        encode_key(9, WireType::LengthDelimited, &mut fb_val);
        encode_varint(fb_arr.len() as u64, &mut fb_val);
        fb_val.extend_from_slice(&fb_arr);
        let mut fb_entry = Vec::new();
        string::encode(1, &VECTOR_MAP_VALUE_KEY.to_string(), &mut fb_entry);
        encode_key(2, WireType::LengthDelimited, &mut fb_entry);
        encode_varint(fb_val.len() as u64, &mut fb_entry);
        fb_entry.extend_from_slice(&fb_val);
        let mut payload6 = type_only;
        payload6.extend_from_slice(&wrap_outer_map_entry(&fb_entry));
        let err_fb_elem = MapValue::decode(payload6.as_slice()).unwrap_err();
        expect_that!(
            err_fb_elem.to_string(),
            contains_substring(
                "ArrayValue.values: Value.value_type: MapValue.fields: invalid wire type"
            )
        );
    }

    #[gtest]
    fn streaming_fallback_override_and_unknown_tag_edge_cases() {
        let mut type_only = Vec::new();
        encode_map_entry(
            VECTOR_MAP_TYPE_KEY,
            &Value::string(VECTOR_MAP_TYPE_SENTINEL),
            &mut type_only,
        );

        let decode_with_entry2 = |entry_body: &[u8]| -> MapValue {
            let mut full = type_only.clone();
            full.extend_from_slice(&wrap_outer_map_entry(entry_body));
            MapValue::decode(full.as_slice()).unwrap()
        };

        let encode_elem = |inner: &[u8]| -> Vec<u8> {
            let mut out = Vec::new();
            encode_key(1, WireType::LengthDelimited, &mut out);
            encode_varint(inner.len() as u64, &mut out);
            out.extend_from_slice(inner);
            out
        };

        let encode_array_val_field = |arr_body: &[u8]| -> Vec<u8> {
            let mut out = Vec::new();
            encode_key(9, WireType::LengthDelimited, &mut out);
            encode_varint(arr_body.len() as u64, &mut out);
            out.extend_from_slice(arr_body);
            out
        };

        let encode_map_val_field = |val_body: &[u8]| -> Vec<u8> {
            let mut out = Vec::new();
            encode_key(2, WireType::LengthDelimited, &mut out);
            encode_varint(val_body.len() as u64, &mut out);
            out.extend_from_slice(val_body);
            out
        };

        let mut key_value = Vec::new();
        string::encode(1, &VECTOR_MAP_VALUE_KEY.to_string(), &mut key_value);

        // 1. Empty wire element inside ArrayValue -> NonDoubleElement (Value::default())
        {
            let arr_body = encode_elem(&[]);
            let val_body = encode_array_val_field(&arr_body);
            let mut entry = key_value.clone();
            entry.extend_from_slice(&encode_map_val_field(&val_body));
            let decoded = decode_with_entry2(&entry);
            expect_eq!(
                decoded.classify_vector(),
                VectorClassification::Invalid(VectorFormatError::NonDoubleElement)
            );
            expect_eq!(
                decoded.as_fields().unwrap()[VECTOR_MAP_VALUE_KEY],
                Value::array(vec![Value::default()])
            );
        }

        // 2. Repeated tag == 3 inside element: NaN overwritten by 1.0 stays valid Vector!
        {
            let mut elem_body = Vec::new();
            prost::encoding::double::encode(3, &f64::NAN, &mut elem_body);
            prost::encoding::double::encode(3, &1.0, &mut elem_body);
            let arr_body = encode_elem(&elem_body);
            let val_body = encode_array_val_field(&arr_body);
            let mut entry = key_value.clone();
            entry.extend_from_slice(&encode_map_val_field(&val_body));
            let decoded = decode_with_entry2(&entry);
            expect_true!(decoded.storage_eq(&MapValue::from_coords(vec![1.0])));
        }

        // 3. Repeated tag == 3 inside element: 1.0 overwritten by NaN -> NanElement
        {
            let mut elem_body = Vec::new();
            prost::encoding::double::encode(3, &1.0, &mut elem_body);
            prost::encoding::double::encode(3, &f64::NAN, &mut elem_body);
            let arr_body = encode_elem(&elem_body);
            let val_body = encode_array_val_field(&arr_body);
            let mut entry = key_value.clone();
            entry.extend_from_slice(&encode_map_val_field(&val_body));
            let decoded = decode_with_entry2(&entry);
            expect_eq!(
                decoded.classify_vector(),
                VectorClassification::Invalid(VectorFormatError::NanElement)
            );
        }

        // 4. Sticky fallback in StreamingDoubleElement: a) tag != 3 (int 7) followed by tag == 3
        //    (1.5) -> compacts to Vector([1.5])
        {
            let mut elem_body = Vec::new();
            prost::encoding::int64::encode(2, &7, &mut elem_body);
            prost::encoding::double::encode(3, &1.5, &mut elem_body);
            let arr_body = encode_elem(&elem_body);
            let val_body = encode_array_val_field(&arr_body);
            let mut entry = key_value.clone();
            entry.extend_from_slice(&encode_map_val_field(&val_body));
            let decoded = decode_with_entry2(&entry);
            expect_true!(decoded.storage_eq(&MapValue::from_coords(vec![1.5])));
        }
        //    b) tag == 3 (1.5) followed by unknown tag 99 -> preserves DoubleValue(1.5) ->
        // Vector([1.5])
        {
            let mut elem_body = Vec::new();
            prost::encoding::double::encode(3, &1.5, &mut elem_body);
            encode_key(99, WireType::Varint, &mut elem_body);
            encode_varint(1, &mut elem_body);
            let arr_body = encode_elem(&elem_body);
            let val_body = encode_array_val_field(&arr_body);
            let mut entry = key_value.clone();
            entry.extend_from_slice(&encode_map_val_field(&val_body));
            let decoded = decode_with_entry2(&entry);
            expect_true!(decoded.storage_eq(&MapValue::from_coords(vec![1.5])));
        }
        //    c) tag == 3 (1.5) followed by tag == 2 (int 7) -> NonDoubleElement
        {
            let mut elem_body = Vec::new();
            prost::encoding::double::encode(3, &1.5, &mut elem_body);
            prost::encoding::int64::encode(2, &7, &mut elem_body);
            let arr_body = encode_elem(&elem_body);
            let val_body = encode_array_val_field(&arr_body);
            let mut entry = key_value.clone();
            entry.extend_from_slice(&encode_map_val_field(&val_body));
            let decoded = decode_with_entry2(&entry);
            expect_eq!(
                decoded.classify_vector(),
                VectorClassification::Invalid(VectorFormatError::NonDoubleElement)
            );
        }

        // 5. Sticky fallback in StreamingValue: a) scalar followed by tag == 9 ([2.5]) -> compacts
        //    to Vector([2.5])
        {
            let mut val_body = Vec::new();
            string::encode(17, &"ignored".to_string(), &mut val_body);
            let mut elem_body = Vec::new();
            prost::encoding::double::encode(3, &2.5, &mut elem_body);
            val_body.extend_from_slice(&encode_array_val_field(&encode_elem(&elem_body)));
            let mut entry = key_value.clone();
            entry.extend_from_slice(&encode_map_val_field(&val_body));
            let decoded = decode_with_entry2(&entry);
            expect_true!(decoded.storage_eq(&MapValue::from_coords(vec![2.5])));
        }
        //    b) tag == 9 ([2.5]) followed by unknown tag 99 -> recovers Vector([2.5])
        {
            let mut elem_body = Vec::new();
            prost::encoding::double::encode(3, &2.5, &mut elem_body);
            let mut val_body = encode_array_val_field(&encode_elem(&elem_body));
            encode_key(99, WireType::Varint, &mut val_body);
            encode_varint(1, &mut val_body);
            let mut entry = key_value.clone();
            entry.extend_from_slice(&encode_map_val_field(&val_body));
            let decoded = decode_with_entry2(&entry);
            expect_true!(decoded.storage_eq(&MapValue::from_coords(vec![2.5])));
        }
        //    c) tag == 9 ([2.5]) followed by tag == 17 (string) -> MissingValueArray
        {
            let mut elem_body = Vec::new();
            prost::encoding::double::encode(3, &2.5, &mut elem_body);
            let mut val_body = encode_array_val_field(&encode_elem(&elem_body));
            string::encode(17, &"override".to_string(), &mut val_body);
            let mut entry = key_value.clone();
            entry.extend_from_slice(&encode_map_val_field(&val_body));
            let decoded = decode_with_entry2(&entry);
            expect_eq!(
                decoded.classify_vector(),
                VectorClassification::Invalid(VectorFormatError::MissingValueArray)
            );
        }

        // 6. Element #2,049 transitions to Fallback -> TooManyDimensions, plus element #2,050
        {
            let mut arr_body = Vec::new();
            let mut elem_body = Vec::new();
            prost::encoding::double::encode(3, &1.0, &mut elem_body);
            let single_elem = encode_elem(&elem_body);
            for _ in 0..(MAX_VECTOR_DIMENSIONS + 2) {
                arr_body.extend_from_slice(&single_elem);
            }
            let val_body = encode_array_val_field(&arr_body);
            let mut entry = key_value.clone();
            entry.extend_from_slice(&encode_map_val_field(&val_body));
            let decoded = decode_with_entry2(&entry);
            expect_eq!(
                decoded.classify_vector(),
                VectorClassification::Invalid(VectorFormatError::TooManyDimensions)
            );
            expect_eq!(
                decoded.as_fields().unwrap()[VECTOR_MAP_VALUE_KEY]
                    .as_array()
                    .unwrap()
                    .len(),
                MAX_VECTOR_DIMENSIONS + 2
            );
        }

        // 7. Non-double element followed by valid double elements preserves all elements
        {
            let mut int_body = Vec::new();
            prost::encoding::int64::encode(2, &1, &mut int_body);
            let mut dbl_body = Vec::new();
            prost::encoding::double::encode(3, &2.0, &mut dbl_body);
            let mut arr_body = encode_elem(&int_body);
            arr_body.extend_from_slice(&encode_elem(&dbl_body));
            arr_body.extend_from_slice(&encode_elem(&dbl_body));
            let val_body = encode_array_val_field(&arr_body);
            let mut entry = key_value.clone();
            entry.extend_from_slice(&encode_map_val_field(&val_body));
            let decoded = decode_with_entry2(&entry);
            expect_eq!(
                decoded.classify_vector(),
                VectorClassification::Invalid(VectorFormatError::NonDoubleElement)
            );
            expect_eq!(
                decoded.as_fields().unwrap()[VECTOR_MAP_VALUE_KEY],
                Value::array(vec![
                    Value::integer(1),
                    Value::double(2.0),
                    Value::double(2.0)
                ])
            );
        }

        // 8. Duplicate tag == 1 in StreamingMapEntry
        {
            let mut elem_body = Vec::new();
            prost::encoding::double::encode(3, &3.0, &mut elem_body);
            let val_body = encode_array_val_field(&encode_elem(&elem_body));
            let mut entry = key_value.clone();
            entry.extend_from_slice(&encode_map_val_field(&val_body));
            string::encode(1, &"renamed".to_string(), &mut entry);
            let decoded = decode_with_entry2(&entry);
            expect_eq!(
                decoded.classify_vector(),
                VectorClassification::Invalid(VectorFormatError::MissingValueArray)
            );
        }

        // 9. Duplicate & triple tag == 2 in StreamingMapEntry + tag != 9 fallback + empty tag == 2
        {
            let mut elem1 = Vec::new();
            prost::encoding::double::encode(3, &1.0, &mut elem1);
            let val1 = encode_array_val_field(&encode_elem(&elem1));

            let mut elem2 = Vec::new();
            prost::encoding::double::encode(3, &2.0, &mut elem2);
            let val2 = encode_array_val_field(&encode_elem(&elem2));

            let mut elem3 = Vec::new();
            prost::encoding::double::encode(3, &3.0, &mut elem3);
            let val3 = encode_array_val_field(&encode_elem(&elem3));

            // 3x tag == 2 arrays concatenate -> [1.0, 2.0, 3.0]
            let mut entry = key_value.clone();
            entry.extend_from_slice(&encode_map_val_field(&val1));
            entry.extend_from_slice(&encode_map_val_field(&val2));
            entry.extend_from_slice(&encode_map_val_field(&val3));
            let decoded = decode_with_entry2(&entry);
            expect_true!(decoded.storage_eq(&MapValue::from_coords(vec![1.0, 2.0, 3.0])));

            // Empty tag == 2 followed by valid tag == 2 -> [1.0]
            let mut entry_empty_then_valid = key_value.clone();
            entry_empty_then_valid.extend_from_slice(&encode_map_val_field(&[]));
            entry_empty_then_valid.extend_from_slice(&encode_map_val_field(&val1));
            expect_true!(
                decode_with_entry2(&entry_empty_then_valid)
                    .storage_eq(&MapValue::from_coords(vec![1.0]))
            );

            // tag != 9 fallback followed by empty tag == 2 preserves prior fallback
            let mut str_val = Vec::new();
            string::encode(17, &"kept".to_string(), &mut str_val);
            let mut entry_fb_then_empty = key_value.clone();
            entry_fb_then_empty.extend_from_slice(&encode_map_val_field(&str_val));
            entry_fb_then_empty.extend_from_slice(&encode_map_val_field(&[]));
            let decoded_fb = decode_with_entry2(&entry_fb_then_empty);
            expect_eq!(
                decoded_fb.as_fields().unwrap()[VECTOR_MAP_VALUE_KEY],
                Value::string("kept")
            );
        }

        // 10. Duplicate tag == 9 in StreamingValue -> [1.0, 2.0]
        {
            let mut elem1 = Vec::new();
            prost::encoding::double::encode(3, &1.0, &mut elem1);
            let mut elem2 = Vec::new();
            prost::encoding::double::encode(3, &2.0, &mut elem2);
            let mut val_body = encode_array_val_field(&encode_elem(&elem1));
            val_body.extend_from_slice(&encode_array_val_field(&encode_elem(&elem2)));
            let mut entry = key_value.clone();
            entry.extend_from_slice(&encode_map_val_field(&val_body));
            expect_true!(
                decode_with_entry2(&entry).storage_eq(&MapValue::from_coords(vec![1.0, 2.0]))
            );
        }

        // 11. Absent tag == 2 -> MissingValueArray, empty tag == 9 -> EmptyVector
        {
            let decoded_absent = decode_with_entry2(&key_value);
            expect_eq!(
                decoded_absent.classify_vector(),
                VectorClassification::Invalid(VectorFormatError::MissingValueArray)
            );
            expect_eq!(
                decoded_absent.as_fields().unwrap()[VECTOR_MAP_VALUE_KEY],
                Value::default()
            );

            let mut entry_empty_arr = key_value.clone();
            entry_empty_arr.extend_from_slice(&encode_map_val_field(&encode_array_val_field(&[])));
            let decoded_empty_arr = decode_with_entry2(&entry_empty_arr);
            expect_eq!(
                decoded_empty_arr.classify_vector(),
                VectorClassification::Invalid(VectorFormatError::EmptyVector)
            );
        }

        // 12. tag == 2 before tag == 1 inside StreamingMapEntry + unknown tags on MapEntry &
        //     ArrayValue
        {
            let mut elem = Vec::new();
            prost::encoding::double::encode(3, &4.5, &mut elem);
            let mut arr_body = Vec::new();
            encode_key(99, WireType::Varint, &mut arr_body);
            encode_varint(123, &mut arr_body);
            arr_body.extend_from_slice(&encode_elem(&elem));
            let val_body = encode_array_val_field(&arr_body);

            let mut entry = Vec::new();
            encode_key(99, WireType::Varint, &mut entry);
            encode_varint(456, &mut entry);
            entry.extend_from_slice(&encode_map_val_field(&val_body));
            entry.extend_from_slice(&key_value);
            let decoded = decode_with_entry2(&entry);
            expect_true!(decoded.storage_eq(&MapValue::from_coords(vec![4.5])));
        }

        // 13. Third entry "extra": 1 after Order-1 vector -> ExtraneousEntries
        {
            let mut full = encode_vector_order1_reference(&[1.0]);
            encode_map_entry("extra", &Value::integer(1), &mut full);
            let decoded = MapValue::decode(full.as_slice()).unwrap();
            expect_eq!(
                decoded.classify_vector(),
                VectorClassification::Invalid(VectorFormatError::ExtraneousEntries)
            );
        }
    }

    #[gtest]
    fn recursion_limit_depth_matches_between_order1_order2_and_regular_maps() {
        // Wrap a Value holding target MapValue in 48 Value(ArrayValue([..])) layers:
        // Value::decode starts at recurse_count = 100; 48 * 2 = 96, outer Value -> MapValue = 1,
        // so MapValue::merge_field enters with remaining recursion depth = 3.
        fn wrap_at_depth_3(map_bytes: &[u8]) -> Vec<u8> {
            let mut buf = Vec::new();
            encode_key(6, WireType::LengthDelimited, &mut buf); // Value.map_value
            encode_varint(map_bytes.len() as u64, &mut buf);
            buf.extend_from_slice(map_bytes);

            for _ in 0..48 {
                let mut arr = Vec::new();
                encode_key(1, WireType::LengthDelimited, &mut arr); // ArrayValue.values
                encode_varint(buf.len() as u64, &mut arr);
                arr.extend_from_slice(&buf);

                let mut val = Vec::new();
                encode_key(9, WireType::LengthDelimited, &mut val); // Value.array_value
                encode_varint(arr.len() as u64, &mut val);
                val.extend_from_slice(&arr);
                buf = val;
            }
            buf
        }

        // Wrap at remaining recursion depth = 4 (46 ArrayValue layers + 1 MapValue wrapper = 95 + 1
        // = 96 -> 4)
        fn wrap_at_depth_4(map_bytes: &[u8]) -> Vec<u8> {
            let mut inner_val = Vec::new();
            encode_key(6, WireType::LengthDelimited, &mut inner_val); // Value.map_value
            encode_varint(map_bytes.len() as u64, &mut inner_val);
            inner_val.extend_from_slice(map_bytes);

            let mut map_entry = Vec::new();
            string::encode(1, &"k".to_string(), &mut map_entry);
            encode_key(2, WireType::LengthDelimited, &mut map_entry);
            encode_varint(inner_val.len() as u64, &mut map_entry);
            map_entry.extend_from_slice(&inner_val);

            let mut outer_map = Vec::new();
            encode_key(1, WireType::LengthDelimited, &mut outer_map);
            encode_varint(map_entry.len() as u64, &mut outer_map);
            outer_map.extend_from_slice(&map_entry);

            let mut buf = Vec::new();
            encode_key(6, WireType::LengthDelimited, &mut buf);
            encode_varint(outer_map.len() as u64, &mut buf);
            buf.extend_from_slice(&outer_map);

            for _ in 0..46 {
                let mut arr = Vec::new();
                encode_key(1, WireType::LengthDelimited, &mut arr);
                encode_varint(buf.len() as u64, &mut arr);
                arr.extend_from_slice(&buf);

                let mut val = Vec::new();
                encode_key(9, WireType::LengthDelimited, &mut val);
                encode_varint(arr.len() as u64, &mut val);
                val.extend_from_slice(&arr);
                buf = val;
            }
            buf
        }

        let order1_empty = encode_vector_order1_reference(&[]);
        let order2_empty = encode_vector_order2_reference(&[]);
        let mut regular_empty = Vec::new();
        encode_map_entry("a", &Value::array(vec![]), &mut regular_empty);

        for map_bytes in [&order1_empty, &order2_empty, &regular_empty] {
            let wrapped = wrap_at_depth_3(map_bytes);
            expect_that!(Value::decode(wrapped.as_slice()), ok(anything()));
        }

        let order1_one = encode_vector_order1_reference(&[1.0]);
        let order2_one = encode_vector_order2_reference(&[1.0]);
        let mut regular_one = Vec::new();
        encode_map_entry(
            "a",
            &Value::array(vec![Value::double(1.0)]),
            &mut regular_one,
        );

        let mut depth3_errs = Vec::new();
        for map_bytes in [&order1_one, &order2_one, &regular_one] {
            let wrapped = wrap_at_depth_3(map_bytes);
            let err = Value::decode(wrapped.as_slice()).unwrap_err();
            expect_that!(
                err.to_string(),
                contains_substring("recursion limit reached")
            );
            depth3_errs.push(err);

            // At depth 4, [1.0] passes across all three paths
            let wrapped_d4 = wrap_at_depth_4(map_bytes);
            expect_that!(Value::decode(wrapped_d4.as_slice()), ok(anything()));
        }
        expect_eq!(depth3_errs[0], depth3_errs[1]);
        expect_eq!(depth3_errs[1], depth3_errs[2]);
    }

    #[gtest]
    #[should_panic(expected = "decode-only")]
    fn streaming_map_entry_encoded_len_is_decode_only() {
        let entry = StreamingMapEntry::default();
        let _ = entry.encoded_len();
    }

    #[gtest]
    #[should_panic(expected = "decode-only")]
    fn streaming_map_entry_encode_raw_is_decode_only() {
        let entry = StreamingMapEntry::default();
        let mut buf = BytesMut::new();
        entry.encode_raw(&mut buf);
    }

    #[gtest]
    #[should_panic(expected = "decode-only")]
    fn streaming_map_entry_clear_is_decode_only() {
        let mut entry = StreamingMapEntry::default();
        entry.clear();
    }

    #[gtest]
    #[should_panic(expected = "decode-only")]
    fn streaming_value_encoded_len_is_decode_only() {
        let val = StreamingValue::default();
        let _ = val.encoded_len();
    }

    #[gtest]
    #[should_panic(expected = "decode-only")]
    fn streaming_value_encode_raw_is_decode_only() {
        let val = StreamingValue::default();
        let mut buf = BytesMut::new();
        val.encode_raw(&mut buf);
    }

    #[gtest]
    #[should_panic(expected = "decode-only")]
    fn streaming_value_clear_is_decode_only() {
        let mut val = StreamingValue::default();
        val.clear();
    }

    #[gtest]
    #[should_panic(expected = "decode-only")]
    fn streaming_array_value_encoded_len_is_decode_only() {
        let arr = StreamingArrayValue::default();
        let _ = arr.encoded_len();
    }

    #[gtest]
    #[should_panic(expected = "decode-only")]
    fn streaming_array_value_encode_raw_is_decode_only() {
        let arr = StreamingArrayValue::default();
        let mut buf = BytesMut::new();
        arr.encode_raw(&mut buf);
    }

    #[gtest]
    #[should_panic(expected = "decode-only")]
    fn streaming_array_value_clear_is_decode_only() {
        let mut arr = StreamingArrayValue::default();
        arr.clear();
    }

    #[gtest]
    #[should_panic(expected = "decode-only")]
    fn streaming_double_element_encoded_len_is_decode_only() {
        let elem = StreamingDoubleElement::default();
        let _ = elem.encoded_len();
    }

    #[gtest]
    #[should_panic(expected = "decode-only")]
    fn streaming_double_element_encode_raw_is_decode_only() {
        let elem = StreamingDoubleElement::default();
        let mut buf = BytesMut::new();
        elem.encode_raw(&mut buf);
    }

    #[gtest]
    #[should_panic(expected = "decode-only")]
    fn streaming_double_element_clear_is_decode_only() {
        let mut elem = StreamingDoubleElement::default();
        elem.clear();
    }

    #[gtest]
    fn all_vector_format_error_variants_reachable_through_map_value() {
        let cases = [
            (
                HashMap::from([
                    (
                        VECTOR_MAP_TYPE_KEY.to_string(),
                        Value::string(VECTOR_MAP_TYPE_SENTINEL),
                    ),
                    (
                        VECTOR_MAP_VALUE_KEY.to_string(),
                        Value::array(vec![Value::double(1.0)]),
                    ),
                    ("extra".to_string(), Value::boolean(true)),
                ]),
                VectorFormatError::ExtraneousEntries,
            ),
            (
                HashMap::from([(
                    VECTOR_MAP_TYPE_KEY.to_string(),
                    Value::string(VECTOR_MAP_TYPE_SENTINEL),
                )]),
                VectorFormatError::MissingValueArray,
            ),
            (
                HashMap::from([
                    (
                        VECTOR_MAP_TYPE_KEY.to_string(),
                        Value::string(VECTOR_MAP_TYPE_SENTINEL),
                    ),
                    (VECTOR_MAP_VALUE_KEY.to_string(), Value::array(vec![])),
                ]),
                VectorFormatError::EmptyVector,
            ),
            (
                HashMap::from([
                    (
                        VECTOR_MAP_TYPE_KEY.to_string(),
                        Value::string(VECTOR_MAP_TYPE_SENTINEL),
                    ),
                    (
                        VECTOR_MAP_VALUE_KEY.to_string(),
                        Value::array(vec![Value::double(0.0); MAX_VECTOR_DIMENSIONS + 1]),
                    ),
                ]),
                VectorFormatError::TooManyDimensions,
            ),
            (
                HashMap::from([
                    (
                        VECTOR_MAP_TYPE_KEY.to_string(),
                        Value::string(VECTOR_MAP_TYPE_SENTINEL),
                    ),
                    (
                        VECTOR_MAP_VALUE_KEY.to_string(),
                        Value::array(vec![Value::string("x")]),
                    ),
                ]),
                VectorFormatError::NonDoubleElement,
            ),
            (
                HashMap::from([
                    (
                        VECTOR_MAP_TYPE_KEY.to_string(),
                        Value::string(VECTOR_MAP_TYPE_SENTINEL),
                    ),
                    (
                        VECTOR_MAP_VALUE_KEY.to_string(),
                        Value::array(vec![Value::double(f64::NAN)]),
                    ),
                ]),
                VectorFormatError::NanElement,
            ),
        ];

        for (fields, expected_err) in cases {
            let map = MapValue::from(fields);
            expect_false!(map.is_vector());
            expect_eq!(
                map.classify_vector(),
                VectorClassification::Invalid(expected_err)
            );
            let bytes = map.encode_to_vec();
            expect_eq!(bytes.len(), map.encoded_len());
            let decoded = MapValue::decode(bytes.as_slice()).unwrap();
            expect_true!(map.storage_eq(&decoded));
        }
    }

    mod proptests {
        use std::collections::HashMap;

        use proptest::prelude::*;

        use super::*;

        fn arb_f64_including_special() -> impl Strategy<Value = f64> {
            prop_oneof![
                Just(0.0),
                Just(-0.0),
                Just(1.0),
                Just(-1.0),
                Just(f64::NAN),
                Just(f64::from_bits(0x7ff8_0000_0000_0001)),
                Just(f64::INFINITY),
                Just(f64::NEG_INFINITY),
                (-1000_i64..=1000_i64).prop_map(|n| (n as f64) * 0.125),
            ]
        }

        fn arb_non_nan_f64() -> impl Strategy<Value = f64> {
            prop_oneof![
                Just(0.0),
                Just(-0.0),
                Just(1.0),
                Just(-1.0),
                Just(f64::INFINITY),
                Just(f64::NEG_INFINITY),
                (-1000_i64..=1000_i64).prop_map(|n| (n as f64) * 0.125),
            ]
        }

        fn arb_scalar_or_empty_value() -> impl Strategy<Value = Value> {
            prop_oneof![
                Just(Value::default()),
                Just(Value::null()),
                any::<bool>().prop_map(Value::boolean),
                any::<i64>().prop_map(Value::integer),
                arb_f64_including_special().prop_map(Value::double),
                "[a-z0-9_]{0,10}".prop_map(Value::string),
            ]
        }

        fn arb_regular_or_malformed_fields() -> impl Strategy<Value = HashMap<String, Value>> {
            let malformed_vec = prop_oneof![
                Just(HashMap::from([(
                    VECTOR_MAP_TYPE_KEY.to_string(),
                    Value::string(VECTOR_MAP_TYPE_SENTINEL),
                )])),
                Just(HashMap::from([
                    (
                        VECTOR_MAP_TYPE_KEY.to_string(),
                        Value::string(VECTOR_MAP_TYPE_SENTINEL),
                    ),
                    (VECTOR_MAP_VALUE_KEY.to_string(), Value::array(vec![])),
                ])),
                prop::collection::vec(arb_scalar_or_empty_value(), 1..6).prop_map(|vals| {
                    HashMap::from([
                        (
                            VECTOR_MAP_TYPE_KEY.to_string(),
                            Value::string(VECTOR_MAP_TYPE_SENTINEL),
                        ),
                        (VECTOR_MAP_VALUE_KEY.to_string(), Value::array(vals)),
                    ])
                }),
            ];
            prop_oneof![
                prop::collection::hash_map("[a-z_]{1,8}", arb_scalar_or_empty_value(), 0..6),
                malformed_vec,
            ]
        }

        proptest! {
            #[test]
            fn proptest_vector_order1_order2_chunked_wire_parity(
                coords in prop::collection::vec(arb_non_nan_f64(), 1..=64),
                order2 in any::<bool>(),
                chunk_size in prop_oneof![Just(1usize), Just(7usize), Just(16_384usize)],
            ) {
                let map = MapValue::from_coords(coords.clone());
                prop_assert!(map.is_vector());
                let expected_order1 = encode_vector_order1_reference(&coords);
                let encoded = map.encode_to_vec();
                prop_assert_eq!(map.encoded_len(), expected_order1.len());
                prop_assert_eq!(&encoded, &expected_order1);

                let wire = if order2 {
                    encode_vector_order2_reference(&coords)
                } else {
                    expected_order1
                };
                let decoded: MapValue = decode_chunked(&wire, chunk_size).unwrap();
                prop_assert!(decoded.is_vector());
                prop_assert!(decoded.storage_eq(&map));
            }

            #[test]
            fn proptest_large_vector_exceeds_16k_frame_chunked_parity(
                dims in 1500_usize..=MAX_VECTOR_DIMENSIONS,
                order2 in any::<bool>(),
            ) {
                let mut coords = vec![1.25; dims];
                coords[0] = -0.0;
                coords[dims - 1] = f64::INFINITY;
                let map = MapValue::from_coords(coords.clone());
                let encoded = map.encode_to_vec();
                prop_assert_eq!(encoded.len(), map.encoded_len());
                prop_assert!(encoded.len() > 16_384);

                let wire = if order2 {
                    encode_vector_order2_reference(&coords)
                } else {
                    encoded
                };
                let decoded: MapValue = decode_chunked(&wire, 16_384).unwrap();
                prop_assert!(decoded.is_vector());
                prop_assert!(decoded.storage_eq(&map));
            }

            #[test]
            fn proptest_order1_streaming_entry2_matches_reference_map(
                entry2_key in prop_oneof![
                    Just(VECTOR_MAP_VALUE_KEY.to_string()),
                    Just(VECTOR_MAP_TYPE_KEY.to_string()),
                    Just("other".to_string()),
                ],
                entry2_val in prop_oneof![
                    arb_scalar_or_empty_value(),
                    prop::collection::vec(arb_scalar_or_empty_value(), 0..16).prop_map(Value::array),
                ],
                extra_entry in prop::option::of(("[a-z]{1,4}", arb_scalar_or_empty_value())),
                chunk_size in prop_oneof![Just(1usize), Just(7usize), Just(16_384usize)],
            ) {
                let mut wire = Vec::new();
                encode_map_entry(
                    VECTOR_MAP_TYPE_KEY,
                    &Value::string(VECTOR_MAP_TYPE_SENTINEL),
                    &mut wire,
                );
                encode_map_entry(&entry2_key, &entry2_val, &mut wire);

                let mut ref_fields = HashMap::from([
                    (
                        VECTOR_MAP_TYPE_KEY.to_string(),
                        Value::string(VECTOR_MAP_TYPE_SENTINEL),
                    ),
                    (entry2_key, entry2_val),
                ]);
                if let Some((k, v)) = extra_entry {
                    encode_map_entry(&k, &v, &mut wire);
                    ref_fields.insert(k, v);
                }

                let decoded: MapValue = decode_chunked(&wire, chunk_size).unwrap();
                let expected = MapValue::from(ref_fields);
                prop_assert!(decoded.storage_eq(&expected));
            }

            #[test]
            fn proptest_arbitrary_fields_and_second_merge_parity(
                first in arb_regular_or_malformed_fields(),
                second in arb_regular_or_malformed_fields(),
                chunk_size in prop_oneof![Just(1usize), Just(7usize), Just(16_384usize)],
            ) {
                let mut ref_fields = HashMap::new();
                let mut wire1 = Vec::new();
                for (k, v) in &first {
                    ref_fields.insert(k.clone(), v.clone());
                    encode_map_entry(k, v, &mut wire1);
                }
                let mut wire2 = Vec::new();
                for (k, v) in &second {
                    ref_fields.insert(k.clone(), v.clone());
                    encode_map_entry(k, v, &mut wire2);
                }

                let mut decoded: MapValue = decode_chunked(&wire1, chunk_size).unwrap();
                decoded.merge(make_chunked_buf(&wire2, chunk_size)).unwrap();

                let expected = MapValue::from(ref_fields);
                prop_assert!(decoded.storage_eq(&expected));
                prop_assert_eq!(decoded.encode_to_vec().len(), decoded.encoded_len());
            }
        }
    }
}
