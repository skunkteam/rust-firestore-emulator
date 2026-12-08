use std::{cmp, collections::HashMap, iter::Sum, ops::Add, sync::Arc};

use bytes::Bytes;
use itertools::Itertools;

use crate::google::{
    firestore::v1::{
        ArrayValue, Function, MapValue, Pipeline, Value, pipeline::Stage, value::ValueType,
    },
    protobuf::Timestamp,
    r#type::LatLng,
};

/// Byte-length threshold (`64 B`, one cache line) at or below which variable-length leaves
/// (`StringValue`, `BytesValue`, `ReferenceValue`, `FieldReferenceValue`, `VariableReferenceValue`)
/// are compared inline during Pass 1 of [`Value::fields_storage_eq`] and nested tiered
/// `storage_eq_step` container helpers rather than deferred to Pass 2.
///
/// Tiered passes short-circuit partial updates on cheap scalar, key, discriminant, or length
/// mismatches before scanning multi-KiB payloads or allocating a traversal stack, while keeping
/// short IDs and statuses inline on Pass 1.
const INLINE_STORAGE_EQ_BYTES: usize = 64;

/// Number of deferred `(&Value, &Value)` pairs buffered inline on the stack per tier during Pass 1
/// of [`Value::fields_storage_eq`], [`Value::push_fields_storage_eq`], and slice helpers.
///
/// Capturing up to 8 deferred leaves and 8 deferred containers inline eliminates second `HashMap`
/// bucket scans, redundant `b.get(k)` lookups, and redundant `ptr_eq` / `Arc::ptr_eq` re-checks on
/// equal maps for typical documents while keeping stack usage bounded and non-recursive; maps or
/// slices exceeding 8 deferred entries in a tier fall back to a [`ValueTier`]-filtered re-scan.
const INLINE_DEFER_CAP: usize = 8;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Pass1Outcome {
    Equal,
    NotEqual,
    DeferLeaf,
    DeferContainer,
}

impl Pass1Outcome {
    #[inline]
    fn from_bool(eq: bool) -> Self {
        if eq { Self::Equal } else { Self::NotEqual }
    }
}

/// Classification tier used when [`InlineDeferBuf`] overflows (`> INLINE_DEFER_CAP`) and Pass 2
/// or Pass 3 re-scans the source map/slice.
///
/// Lockstep contract across [`Value::value_tier`], [`Value::storage_eq_pass1_check`],
/// [`Value::compare_deferred_leaf`], and [`Value::expand_deferred_container`]:
/// 1. Every `(lhs, rhs)` returning [`Pass1Outcome::DeferLeaf`] MUST have `lhs.value_tier() ==
///    ValueTier::DeferredLeaf` and be verified by [`Value::compare_deferred_leaf`]. (Pass 1
///    short-circuits pointer-identical `> 64 B` leaves and `Arc::ptr_eq` vectors to
///    [`Pass1Outcome::Equal`]; on overflow, Pass 2 intentionally over-approximates using
///    [`ValueTier::DeferredLeaf`] and relies on `compare_deferred_leaf`'s O(1) pointer fast paths.)
/// 2. Every `(lhs, rhs)` returning [`Pass1Outcome::DeferContainer`] MUST have `lhs.value_tier() ==
///    ValueTier::Container` (exact bijection after Pass 1 succeeds) and be expanded by
///    [`Value::expand_deferred_container`].
/// 3. Adding a new `ValueType` variant fails compilation at the exhaustive matches in
///    [`Value::storage_eq_pass1_check`] and [`Value::value_tier`]; if the new variant returns
///    `DeferLeaf` or `DeferContainer`, a corresponding arm MUST also be added to
///    [`Value::compare_deferred_leaf`] or [`Value::expand_deferred_container`] (their `_ => false`
///    wildcards would otherwise silently treat equal values as unequal).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum ValueTier {
    Inline,
    DeferredLeaf,
    Container,
}

struct InlineDeferBuf<'a> {
    items: [Option<(&'a Value, &'a Value)>; INLINE_DEFER_CAP],
    len: usize,
    overflowed: bool,
}

impl<'a> InlineDeferBuf<'a> {
    #[inline]
    fn new() -> Self {
        Self {
            items: [None; INLINE_DEFER_CAP],
            len: 0,
            overflowed: false,
        }
    }

    #[inline]
    fn push(&mut self, pair: (&'a Value, &'a Value)) {
        if self.len < INLINE_DEFER_CAP {
            self.items[self.len] = Some(pair);
            self.len += 1;
        } else {
            self.overflowed = true;
        }
    }

    #[inline]
    fn is_empty(&self) -> bool {
        self.len == 0
    }

    #[inline]
    fn iter(&self) -> impl Iterator<Item = (&'a Value, &'a Value)> + '_ {
        self.items[..self.len].iter().flatten().copied()
    }
}

#[inline]
fn bytes_eq_fast(a: &[u8], b: &[u8]) -> bool {
    a.len() == b.len() && (std::ptr::eq(a.as_ptr(), b.as_ptr()) || a == b)
}

#[inline]
fn bytes_pass1_check(a: &[u8], b: &[u8]) -> Pass1Outcome {
    if a.len() != b.len() {
        return Pass1Outcome::NotEqual;
    }
    if a.is_empty() || std::ptr::eq(a.as_ptr(), b.as_ptr()) {
        return Pass1Outcome::Equal;
    }
    if a.len() <= INLINE_STORAGE_EQ_BYTES {
        Pass1Outcome::from_bool(a == b)
    } else {
        Pass1Outcome::DeferLeaf
    }
}

impl Value {
    pub fn reference(reference: String) -> Self {
        Self {
            value_type: Some(ValueType::ReferenceValue(reference)),
        }
    }

    pub fn array(values: Vec<Self>) -> Self {
        Self {
            value_type: Some(ValueType::ArrayValue(ArrayValue { values })),
        }
    }

    pub fn map(fields: HashMap<String, Self>) -> Self {
        Self {
            value_type: Some(ValueType::MapValue(MapValue::from(fields))),
        }
    }

    pub fn null() -> Self {
        Self {
            value_type: Some(ValueType::NullValue(0)),
        }
    }

    pub fn integer(value: i64) -> Self {
        Self {
            value_type: Some(ValueType::IntegerValue(value)),
        }
    }

    pub fn boolean(value: bool) -> Self {
        Self {
            value_type: Some(ValueType::BooleanValue(value)),
        }
    }

    pub fn double(value: f64) -> Self {
        Self {
            value_type: Some(ValueType::DoubleValue(value)),
        }
    }

    pub fn string(value: impl Into<String>) -> Self {
        Self {
            value_type: Some(ValueType::StringValue(value.into())),
        }
    }

    pub fn timestamp(value: Timestamp) -> Self {
        Self {
            value_type: Some(ValueType::TimestampValue(value)),
        }
    }

    pub fn bytes(value: impl Into<Bytes>) -> Self {
        Self {
            value_type: Some(ValueType::BytesValue(value.into())),
        }
    }

    pub fn as_field_reference(&self) -> Option<&str> {
        match self.value_type.as_ref() {
            Some(ValueType::FieldReferenceValue(reference)) => Some(reference),
            _ => None,
        }
    }

    pub fn as_function_value(&self) -> Option<&Function> {
        match self.value_type.as_ref() {
            Some(ValueType::FunctionValue(f)) => Some(f),
            _ => None,
        }
    }

    pub fn as_reference(&self) -> Option<&str> {
        match self.value_type.as_ref() {
            Some(ValueType::ReferenceValue(reference)) => Some(reference),
            _ => None,
        }
    }

    pub fn as_map(&self) -> Option<&HashMap<String, Self>> {
        match self.value_type.as_ref() {
            Some(ValueType::MapValue(map)) => map.as_fields(),
            _ => None,
        }
    }

    pub fn with_map_mut<R>(
        &mut self,
        f: impl FnOnce(&mut HashMap<String, Self>) -> R,
    ) -> Option<R> {
        match self.value_type.as_mut() {
            Some(ValueType::MapValue(map)) => map.with_fields_mut(f),
            _ => None,
        }
    }

    pub fn as_string(&self) -> Option<&str> {
        match self.value_type.as_ref() {
            Some(ValueType::StringValue(s)) => Some(s),
            _ => None,
        }
    }

    pub fn into_array(self) -> Option<Vec<Self>> {
        match self.value_type {
            Some(ValueType::ArrayValue(ArrayValue { values })) => Some(values),
            _ => None,
        }
    }

    pub fn as_array(&self) -> Option<&[Self]> {
        match self.value_type.as_ref() {
            Some(ValueType::ArrayValue(ArrayValue { values })) => Some(values),
            _ => None,
        }
    }

    pub fn as_boolean(&self) -> Option<bool> {
        match self.value_type.as_ref() {
            Some(ValueType::BooleanValue(b)) => Some(*b),
            _ => None,
        }
    }

    pub fn as_double(&self) -> Option<f64> {
        match self.value_type.as_ref() {
            Some(ValueType::DoubleValue(d)) => Some(*d),
            Some(ValueType::IntegerValue(i)) => Some(*i as f64),
            _ => None,
        }
    }

    pub fn as_integer(&self) -> Option<i64> {
        match self.value_type.as_ref() {
            Some(ValueType::IntegerValue(i)) => Some(*i),
            _ => None,
        }
    }

    pub fn is_nan(&self) -> bool {
        matches!(self.value_type, Some(ValueType::DoubleValue(v)) if v.is_nan())
    }

    pub fn is_number(&self) -> bool {
        matches!(
            self.value_type,
            Some(ValueType::IntegerValue(_) | ValueType::DoubleValue(_))
        )
    }

    pub fn is_null(&self) -> bool {
        matches!(self.value_type, Some(ValueType::NullValue(_)))
    }

    pub fn is_compatible_with(&self, other: &Self) -> bool {
        self.value_type_order() == other.value_type_order()
    }

    /// Sums numeric values using Cloud Firestore Enterprise Edition's sequential
    /// checked `i64` accumulation, returning `None` (`3 INVALID_ARGUMENT: Long overflow`)
    /// if an integer addition overflows before a `DoubleValue` promotes the accumulator
    /// to `f64`. Non-numeric values and unset `Value`s are skipped.
    ///
    /// Returns `Some(Value::integer(0))` when the iterator has no numeric values
    /// (mirroring `Sum for Value`), so callers implementing Enterprise Edition empty-set
    /// `NULL` semantics (`run_aggregation_query` and `pipeline::aggregate`) must still
    /// handle empty inputs explicitly.
    pub fn try_checked_sum(iter: impl IntoIterator<Item = Self>) -> Option<Self> {
        use ValueType::*;
        #[derive(Clone, Copy)]
        enum Acc {
            Int(i64),
            Float(f64),
        }

        let mut acc = Acc::Int(0);
        for vt in iter.into_iter().filter_map(|v| v.value_type) {
            acc = match (acc, vt) {
                (Acc::Int(a), IntegerValue(b)) => Acc::Int(a.checked_add(b)?),
                (Acc::Int(a), DoubleValue(b)) => Acc::Float(a as f64 + b),
                (Acc::Float(a), IntegerValue(b)) => Acc::Float(a + b as f64),
                (Acc::Float(a), DoubleValue(b)) => Acc::Float(a + b),
                (acc, _) => acc,
            };
        }
        let value_type = match acc {
            Acc::Int(a) => IntegerValue(a),
            Acc::Float(a) => DoubleValue(a),
        };
        Some(Self {
            value_type: Some(value_type),
        })
    }

    pub fn storage_eq(&self, other: &Self) -> bool {
        if std::ptr::eq(self, other) {
            return true;
        }
        if let (Some(ValueType::MapValue(a)), Some(ValueType::MapValue(b))) =
            (self.value_type.as_ref(), other.value_type.as_ref())
        {
            return a.storage_eq(b);
        }
        let mut stack = Vec::new();
        Self::storage_eq_step(self, other, &mut stack) && Self::drain_storage_eq(&mut stack)
    }

    pub fn storage_eq_with_stack<'a>(
        &'a self,
        other: &'a Self,
        stack: &mut Vec<(&'a Value, &'a Value)>,
    ) -> bool {
        stack.clear();
        if std::ptr::eq(self, other) {
            return true;
        }
        Self::storage_eq_step(self, other, stack) && Self::drain_storage_eq(stack)
    }

    pub fn fields_storage_eq(a: &HashMap<String, Self>, b: &HashMap<String, Self>) -> bool {
        if std::ptr::eq(a, b) {
            return true;
        }
        let Some(containers) = Self::fields_storage_eq_leaves(a, b) else {
            return false;
        };
        if containers.is_empty() {
            return true;
        }

        // Pass 3: iteratively expand deferred non-empty containers using one lazily allocated
        // stack. Draining each top-level container before starting the next bounds peak stack
        // depth and short-circuits immediately on the first mismatching container.
        let mut stack = Vec::new();
        if containers.overflowed {
            for (k, v) in a {
                if v.value_tier() != ValueTier::Container {
                    continue;
                }
                let Some(ov) = b.get(k) else {
                    return false;
                };
                if !Self::expand_deferred_container(v, ov, &mut stack)
                    || !Self::drain_storage_eq(&mut stack)
                {
                    return false;
                }
            }
        } else {
            for (lhs, rhs) in containers.iter() {
                if !Self::expand_deferred_container(lhs, rhs, &mut stack)
                    || !Self::drain_storage_eq(&mut stack)
                {
                    return false;
                }
            }
        }
        true
    }

    /// Validates `a` and `b`'s keys, scalars, short/pointer-identical leaves, and deferred large
    /// leaves inline without clearing `stack`, then appends any deferred non-empty child container
    /// pairs onto `stack`.
    pub(crate) fn push_fields_storage_eq<'a>(
        a: &'a HashMap<String, Self>,
        b: &'a HashMap<String, Self>,
        stack: &mut Vec<(&'a Value, &'a Value)>,
    ) -> bool {
        let Some(containers) = Self::fields_storage_eq_leaves(a, b) else {
            return false;
        };
        if containers.overflowed {
            for (k, v) in a {
                if v.value_tier() != ValueTier::Container {
                    continue;
                }
                let Some(ov) = b.get(k) else {
                    return false;
                };
                stack.push((v, ov));
            }
        } else if !containers.is_empty() {
            stack.extend(containers.iter());
        }
        true
    }

    /// Runs Pass 1 (cheap keys/discriminants/scalars/short leaves/pointer-identical leaves &
    /// vectors/container lengths) and Pass 2 (deferred large leaves & distinct-`Arc` vectors) over
    /// `a` and `b` with zero heap allocation.
    ///
    /// Buffering up to [`INLINE_DEFER_CAP`] deferred pairs on the stack avoids a second `HashMap`
    /// scan and `b.get(k)` lookups for typical documents; returns `None` on mismatch or
    /// `Some(containers)` containing deferred non-empty containers for Pass 3.
    fn fields_storage_eq_leaves<'a>(
        a: &'a HashMap<String, Self>,
        b: &'a HashMap<String, Self>,
    ) -> Option<InlineDeferBuf<'a>> {
        if std::ptr::eq(a, b) {
            return Some(InlineDeferBuf::new());
        }
        if a.len() != b.len() {
            return None;
        }
        if a.is_empty() {
            return Some(InlineDeferBuf::new());
        }

        let mut leaves = InlineDeferBuf::new();
        let mut containers = InlineDeferBuf::new();
        for (k, v) in a {
            let ov = b.get(k)?;
            match Self::storage_eq_pass1_check(v, ov) {
                Pass1Outcome::Equal => {}
                Pass1Outcome::NotEqual => return None,
                Pass1Outcome::DeferLeaf => leaves.push((v, ov)),
                Pass1Outcome::DeferContainer => containers.push((v, ov)),
            }
        }

        if leaves.overflowed {
            for (k, v) in a {
                if v.value_tier() != ValueTier::DeferredLeaf {
                    continue;
                }
                let ov = b.get(k)?;
                if !Self::compare_deferred_leaf(v, ov) {
                    return None;
                }
            }
        } else {
            for (lhs, rhs) in leaves.iter() {
                if !Self::compare_deferred_leaf(lhs, rhs) {
                    return None;
                }
            }
        }

        Some(containers)
    }

    fn push_slice_storage_eq<'a>(
        a: &'a [Self],
        b: &'a [Self],
        stack: &mut Vec<(&'a Value, &'a Value)>,
    ) -> bool {
        if a.len() != b.len() {
            return false;
        }
        if a.is_empty() || std::ptr::eq(a.as_ptr(), b.as_ptr()) {
            return true;
        }

        let mut leaves = InlineDeferBuf::new();
        let mut containers = InlineDeferBuf::new();
        for (lhs, rhs) in a.iter().zip(b) {
            match Self::storage_eq_pass1_check(lhs, rhs) {
                Pass1Outcome::Equal => {}
                Pass1Outcome::NotEqual => return false,
                Pass1Outcome::DeferLeaf => leaves.push((lhs, rhs)),
                Pass1Outcome::DeferContainer => containers.push((lhs, rhs)),
            }
        }

        if leaves.overflowed {
            for (lhs, rhs) in a.iter().zip(b) {
                if lhs.value_tier() == ValueTier::DeferredLeaf
                    && !Self::compare_deferred_leaf(lhs, rhs)
                {
                    return false;
                }
            }
        } else {
            for (lhs, rhs) in leaves.iter() {
                if !Self::compare_deferred_leaf(lhs, rhs) {
                    return false;
                }
            }
        }

        if containers.overflowed {
            for (lhs, rhs) in a.iter().zip(b) {
                if lhs.value_tier() == ValueTier::Container {
                    stack.push((lhs, rhs));
                }
            }
        } else if !containers.is_empty() {
            stack.extend(containers.iter());
        }

        true
    }

    /// Pass-1 classification & cheap comparison over a `(lhs, rhs)` value pair.
    ///
    /// Outer match on `lhs.value_type` is intentionally exhaustive so adding a new `ValueType`
    /// variant fails to compile here alongside [`Self::value_tier`].
    fn storage_eq_pass1_check(lhs: &Self, rhs: &Self) -> Pass1Outcome {
        match lhs.value_type.as_ref() {
            None => Pass1Outcome::from_bool(rhs.value_type.is_none()),
            Some(ValueType::NullValue(a)) => Pass1Outcome::from_bool(matches!(
                rhs.value_type.as_ref(),
                Some(ValueType::NullValue(b)) if a == b
            )),
            Some(ValueType::BooleanValue(a)) => Pass1Outcome::from_bool(matches!(
                rhs.value_type.as_ref(),
                Some(ValueType::BooleanValue(b)) if a == b
            )),
            Some(ValueType::IntegerValue(a)) => Pass1Outcome::from_bool(matches!(
                rhs.value_type.as_ref(),
                Some(ValueType::IntegerValue(b)) if a == b
            )),
            Some(ValueType::DoubleValue(a)) => Pass1Outcome::from_bool(matches!(
                rhs.value_type.as_ref(),
                Some(ValueType::DoubleValue(b)) if a.to_bits() == b.to_bits()
            )),
            Some(ValueType::TimestampValue(a)) => Pass1Outcome::from_bool(matches!(
                rhs.value_type.as_ref(),
                Some(ValueType::TimestampValue(b)) if a == b
            )),
            Some(ValueType::GeoPointValue(a)) => Pass1Outcome::from_bool(matches!(
                rhs.value_type.as_ref(),
                Some(ValueType::GeoPointValue(b))
                    if a.latitude.to_bits() == b.latitude.to_bits()
                        && a.longitude.to_bits() == b.longitude.to_bits()
            )),
            Some(ValueType::StringValue(a)) => match rhs.value_type.as_ref() {
                Some(ValueType::StringValue(b)) => bytes_pass1_check(a.as_bytes(), b.as_bytes()),
                _ => Pass1Outcome::NotEqual,
            },
            Some(ValueType::BytesValue(a)) => match rhs.value_type.as_ref() {
                Some(ValueType::BytesValue(b)) => bytes_pass1_check(a.as_ref(), b.as_ref()),
                _ => Pass1Outcome::NotEqual,
            },
            Some(ValueType::ReferenceValue(a)) => match rhs.value_type.as_ref() {
                Some(ValueType::ReferenceValue(b)) => bytes_pass1_check(a.as_bytes(), b.as_bytes()),
                _ => Pass1Outcome::NotEqual,
            },
            Some(ValueType::FieldReferenceValue(a)) => match rhs.value_type.as_ref() {
                Some(ValueType::FieldReferenceValue(b)) => {
                    bytes_pass1_check(a.as_bytes(), b.as_bytes())
                }
                _ => Pass1Outcome::NotEqual,
            },
            Some(ValueType::VariableReferenceValue(a)) => match rhs.value_type.as_ref() {
                Some(ValueType::VariableReferenceValue(b)) => {
                    bytes_pass1_check(a.as_bytes(), b.as_bytes())
                }
                _ => Pass1Outcome::NotEqual,
            },
            Some(ValueType::ArrayValue(a)) => match rhs.value_type.as_ref() {
                Some(ValueType::ArrayValue(b)) if a.values.len() == b.values.len() => {
                    if a.values.is_empty() {
                        Pass1Outcome::Equal
                    } else {
                        Pass1Outcome::DeferContainer
                    }
                }
                _ => Pass1Outcome::NotEqual,
            },
            Some(ValueType::MapValue(a)) => match rhs.value_type.as_ref() {
                Some(ValueType::MapValue(b)) => match (a.as_fields(), b.as_fields()) {
                    (Some(fa), Some(fb)) => {
                        if fa.len() != fb.len() {
                            Pass1Outcome::NotEqual
                        } else if fa.is_empty() {
                            Pass1Outcome::Equal
                        } else {
                            Pass1Outcome::DeferContainer
                        }
                    }
                    (None, None) => match (a.as_vector_arc(), b.as_vector_arc()) {
                        (Some(va), Some(vb)) => {
                            if va.len() != vb.len() {
                                Pass1Outcome::NotEqual
                            } else if Arc::ptr_eq(va, vb) {
                                Pass1Outcome::Equal
                            } else {
                                Pass1Outcome::DeferLeaf
                            }
                        }
                        _ => Pass1Outcome::NotEqual,
                    },
                    _ => Pass1Outcome::NotEqual,
                },
                _ => Pass1Outcome::NotEqual,
            },
            Some(ValueType::FunctionValue(a)) => match rhs.value_type.as_ref() {
                Some(ValueType::FunctionValue(b))
                    if a.args.len() == b.args.len()
                        && a.options.len() == b.options.len()
                        && bytes_eq_fast(a.name.as_bytes(), b.name.as_bytes()) =>
                {
                    if a.args.is_empty() && a.options.is_empty() {
                        Pass1Outcome::Equal
                    } else {
                        Pass1Outcome::DeferContainer
                    }
                }
                _ => Pass1Outcome::NotEqual,
            },
            Some(ValueType::PipelineValue(a)) => match rhs.value_type.as_ref() {
                Some(ValueType::PipelineValue(b)) if a.stages.len() == b.stages.len() => {
                    if a.stages.is_empty() {
                        Pass1Outcome::Equal
                    } else {
                        Pass1Outcome::DeferContainer
                    }
                }
                _ => Pass1Outcome::NotEqual,
            },
        }
    }

    /// Exhaustive tier classification coupled in lockstep with [`Self::storage_eq_pass1_check`],
    /// [`Self::compare_deferred_leaf`], and [`Self::expand_deferred_container`] (see
    /// [`ValueTier`]).
    #[inline]
    fn value_tier(&self) -> ValueTier {
        match self.value_type.as_ref() {
            None
            | Some(
                ValueType::NullValue(_)
                | ValueType::BooleanValue(_)
                | ValueType::IntegerValue(_)
                | ValueType::DoubleValue(_)
                | ValueType::TimestampValue(_)
                | ValueType::GeoPointValue(_),
            ) => ValueTier::Inline,
            Some(
                ValueType::StringValue(s)
                | ValueType::ReferenceValue(s)
                | ValueType::FieldReferenceValue(s)
                | ValueType::VariableReferenceValue(s),
            ) => {
                if s.len() > INLINE_STORAGE_EQ_BYTES {
                    ValueTier::DeferredLeaf
                } else {
                    ValueTier::Inline
                }
            }
            Some(ValueType::BytesValue(b)) => {
                if b.len() > INLINE_STORAGE_EQ_BYTES {
                    ValueTier::DeferredLeaf
                } else {
                    ValueTier::Inline
                }
            }
            Some(ValueType::ArrayValue(a)) => {
                if a.values.is_empty() {
                    ValueTier::Inline
                } else {
                    ValueTier::Container
                }
            }
            Some(ValueType::MapValue(m)) => match m.as_fields() {
                Some(fields) => {
                    if fields.is_empty() {
                        ValueTier::Inline
                    } else {
                        ValueTier::Container
                    }
                }
                None => ValueTier::DeferredLeaf,
            },
            Some(ValueType::FunctionValue(f)) => {
                if f.args.is_empty() && f.options.is_empty() {
                    ValueTier::Inline
                } else {
                    ValueTier::Container
                }
            }
            Some(ValueType::PipelineValue(p)) => {
                if p.stages.is_empty() {
                    ValueTier::Inline
                } else {
                    ValueTier::Container
                }
            }
        }
    }

    /// Verifies a deferred leaf pair from Pass 1 (`> INLINE_STORAGE_EQ_BYTES` variable-length
    /// leaves and compact vectors). Must stay in lockstep with [`Self::storage_eq_pass1_check`]
    /// and [`Self::value_tier`] (see [`ValueTier`]); unmatched variants fall through to `false`.
    fn compare_deferred_leaf(lhs: &Self, rhs: &Self) -> bool {
        match (lhs.value_type.as_ref(), rhs.value_type.as_ref()) {
            (Some(ValueType::StringValue(a)), Some(ValueType::StringValue(b))) => {
                bytes_eq_fast(a.as_bytes(), b.as_bytes())
            }
            (Some(ValueType::BytesValue(a)), Some(ValueType::BytesValue(b))) => {
                bytes_eq_fast(a.as_ref(), b.as_ref())
            }
            (Some(ValueType::ReferenceValue(a)), Some(ValueType::ReferenceValue(b))) => {
                bytes_eq_fast(a.as_bytes(), b.as_bytes())
            }
            (Some(ValueType::FieldReferenceValue(a)), Some(ValueType::FieldReferenceValue(b))) => {
                bytes_eq_fast(a.as_bytes(), b.as_bytes())
            }
            (
                Some(ValueType::VariableReferenceValue(a)),
                Some(ValueType::VariableReferenceValue(b)),
            ) => bytes_eq_fast(a.as_bytes(), b.as_bytes()),
            (Some(ValueType::MapValue(a)), Some(ValueType::MapValue(b))) => {
                match (a.as_vector_arc(), b.as_vector_arc()) {
                    (Some(va), Some(vb)) => MapValue::vector_storage_eq(va, vb),
                    _ => false,
                }
            }
            _ => false,
        }
    }

    /// Expands a `(lhs, rhs)` pair that already passed [`Self::storage_eq_pass1_check`] with
    /// [`Pass1Outcome::DeferContainer`] (so variant, top-level lengths, and `FunctionValue.name`
    /// are already verified). Must stay in lockstep with [`Self::storage_eq_pass1_check`] and
    /// [`Self::value_tier`] (see [`ValueTier`]); unmatched variants fall through to `false`.
    fn expand_deferred_container<'a>(
        lhs: &'a Self,
        rhs: &'a Self,
        stack: &mut Vec<(&'a Value, &'a Value)>,
    ) -> bool {
        match (lhs.value_type.as_ref(), rhs.value_type.as_ref()) {
            (Some(ValueType::ArrayValue(a)), Some(ValueType::ArrayValue(b))) => {
                Self::push_slice_storage_eq(&a.values, &b.values, stack)
            }
            (Some(ValueType::MapValue(a)), Some(ValueType::MapValue(b))) => {
                a.storage_eq_with_stack(b, stack)
            }
            (Some(ValueType::FunctionValue(a)), Some(ValueType::FunctionValue(b))) => {
                Self::push_fields_storage_eq(&a.options, &b.options, stack)
                    && Self::push_slice_storage_eq(&a.args, &b.args, stack)
            }
            (Some(ValueType::PipelineValue(a)), Some(ValueType::PipelineValue(b))) => {
                if a.stages.len() != b.stages.len()
                    || !a.stages.iter().zip(&b.stages).all(|(x, y)| {
                        bytes_eq_fast(x.name.as_bytes(), y.name.as_bytes())
                            && x.args.len() == y.args.len()
                            && x.options.len() == y.options.len()
                    })
                {
                    return false;
                }
                for (x, y) in a.stages.iter().zip(&b.stages) {
                    if !Self::push_fields_storage_eq(&x.options, &y.options, stack)
                        || !Self::push_slice_storage_eq(&x.args, &y.args, stack)
                    {
                        return false;
                    }
                }
                true
            }
            _ => false,
        }
    }

    fn storage_eq_step<'a>(
        lhs: &'a Self,
        rhs: &'a Self,
        stack: &mut Vec<(&'a Value, &'a Value)>,
    ) -> bool {
        match Self::storage_eq_pass1_check(lhs, rhs) {
            Pass1Outcome::Equal => true,
            Pass1Outcome::NotEqual => false,
            Pass1Outcome::DeferLeaf => Self::compare_deferred_leaf(lhs, rhs),
            Pass1Outcome::DeferContainer => Self::expand_deferred_container(lhs, rhs, stack),
        }
    }

    /// Drains deferred container pairs pushed onto `stack` by [`Self::push_fields_storage_eq`]
    /// and [`Self::push_slice_storage_eq`]. Every queued pair has already passed
    /// [`Self::storage_eq_pass1_check`] with [`Pass1Outcome::DeferContainer`], so
    /// [`Self::expand_deferred_container`] can skip re-checking discriminants, top-level lengths,
    /// and `FunctionValue.name`.
    fn drain_storage_eq<'a>(stack: &mut Vec<(&'a Value, &'a Value)>) -> bool {
        while let Some((lhs, rhs)) = stack.pop() {
            if !Self::expand_deferred_container(lhs, rhs, stack) {
                return false;
            }
        }
        true
    }

    fn value_type_order(&self) -> u8 {
        value_type_rank(self.value_type.as_ref())
    }
}

fn value_type_rank(vt: Option<&ValueType>) -> u8 {
    // See: https://firebase.google.com/docs/firestore/manage-data/data-types#value_type_ordering
    match vt {
        None => 0,
        Some(ValueType::NullValue(_)) => 1,
        Some(ValueType::BooleanValue(_)) => 2,
        Some(ValueType::DoubleValue(value)) if value.is_nan() => 3,
        Some(ValueType::IntegerValue(_)) => 4,
        Some(ValueType::DoubleValue(_)) => 4,
        Some(ValueType::TimestampValue(_)) => 5,
        Some(ValueType::StringValue(_)) => 6,
        Some(ValueType::BytesValue(_)) => 7,
        Some(ValueType::ReferenceValue(_)) => 8,
        Some(ValueType::GeoPointValue(_)) => 9,
        Some(ValueType::ArrayValue(_)) => 10,
        Some(ValueType::MapValue(map)) => {
            if map.is_vector() {
                11
            } else {
                12
            }
        }
        // The following are not allowed to be used when writing documents.
        Some(ValueType::FieldReferenceValue(_)) => u8::MAX - 3,
        Some(ValueType::VariableReferenceValue(_)) => u8::MAX - 2,
        Some(ValueType::FunctionValue(_)) => u8::MAX - 1,
        Some(ValueType::PipelineValue(_)) => u8::MAX,
    }
}

/// Datastore allowed numeric IDs where Firestore only allows strings.
/// Numeric IDs are exposed to Firestore as
/// `__idNUM__`, so this is the lowest possible
/// negative numeric value expressed in that format. It should be lower than
/// everything else.
///
/// This constant is used to specify startAt/endAt values when querying for
/// all descendants in a single collection.
const REFERENCE_NAME_MIN_ID: &str = "__id-9223372036854775808__";

fn process_numeric_ids(s: &str) -> &str {
    // TODO: Maybe support all numeric IDs? We need this one at least,
    // because it is used by the JavaScript SDK,
    // but we could try to support all numeric IDs here
    // for fun and profit.
    match s {
        REFERENCE_NAME_MIN_ID => "",
        _ => s,
    }
}

pub fn cmp_reference_segments<'a>(
    a: impl IntoIterator<Item = &'a str>,
    b: impl IntoIterator<Item = &'a str>,
) -> cmp::Ordering {
    a.into_iter()
        .map(process_numeric_ids)
        .cmp(b.into_iter().map(process_numeric_ids))
}

pub fn cmp_reference_paths(a: &str, b: &str) -> cmp::Ordering {
    cmp_reference_segments(a.split('/'), b.split('/'))
}

fn cmp_f64(a: f64, b: f64) -> cmp::Ordering {
    match (a.is_nan(), b.is_nan()) {
        (true, true) => cmp::Ordering::Equal,
        (true, false) => cmp::Ordering::Less,
        (false, true) => cmp::Ordering::Greater,
        (false, false) => {
            let a = if a == 0.0 { 0.0 } else { a };
            let b = if b == 0.0 { 0.0 } else { b };
            a.total_cmp(&b)
        }
    }
}

fn cmp_i64_f64(i: i64, d: f64) -> cmp::Ordering {
    // -2^63 is exactly representable as f64.
    const MIN_I64_AS_F64: f64 = i64::MIN as f64;
    // +2^63 is the first f64 strictly greater than i64::MAX (2^63 - 1).
    const EXCLUSIVE_MAX_I64_AS_F64: f64 = 9_223_372_036_854_775_808.0_f64;

    if d < MIN_I64_AS_F64 {
        return cmp::Ordering::Greater;
    }
    if d >= EXCLUSIVE_MAX_I64_AS_F64 {
        return cmp::Ordering::Less;
    }
    let d_floor = d.floor();
    let d_int = d_floor as i64;
    match i.cmp(&d_int) {
        cmp::Ordering::Equal => {
            if d == d_floor {
                cmp::Ordering::Equal
            } else {
                cmp::Ordering::Less
            }
        }
        ord => ord,
    }
}

fn cmp_value_type(a: &ValueType, b: &ValueType) -> cmp::Ordering {
    let rank_a = value_type_rank(Some(a));
    let rank_b = value_type_rank(Some(b));
    rank_a.cmp(&rank_b).then_with(|| {
        // See: https://cloud.google.com/firestore/docs/concepts/data-types#data_types
        match (a, b) {
            (ValueType::NullValue(_), ValueType::NullValue(_)) => cmp::Ordering::Equal,
            (ValueType::BooleanValue(a), ValueType::BooleanValue(b)) => a.cmp(b),
            (ValueType::DoubleValue(a), ValueType::DoubleValue(b)) => cmp_f64(*a, *b),
            (ValueType::DoubleValue(a), ValueType::IntegerValue(b)) => {
                cmp_i64_f64(*b, *a).reverse()
            }
            (ValueType::IntegerValue(a), ValueType::DoubleValue(b)) => cmp_i64_f64(*a, *b),
            (ValueType::IntegerValue(a), ValueType::IntegerValue(b)) => a.cmp(b),
            (ValueType::TimestampValue(a), ValueType::TimestampValue(b)) => a.cmp(b),
            (ValueType::StringValue(a), ValueType::StringValue(b)) => a.cmp(b),
            (ValueType::BytesValue(a), ValueType::BytesValue(b)) => a.cmp(b),
            (ValueType::ReferenceValue(a), ValueType::ReferenceValue(b)) => {
                cmp_reference_paths(a, b)
            }
            (ValueType::GeoPointValue(a), ValueType::GeoPointValue(b)) => a.cmp(b),
            (ValueType::ArrayValue(a), ValueType::ArrayValue(b)) => a.values.cmp(&b.values),
            (ValueType::MapValue(a), ValueType::MapValue(b)) => {
                match (a.as_vector_arc(), b.as_vector_arc()) {
                    (Some(va), Some(vb)) => {
                        if Arc::ptr_eq(va, vb) {
                            cmp::Ordering::Equal
                        } else {
                            va.len().cmp(&vb.len()).then_with(|| {
                                for (&x, &y) in va.iter().zip(vb.iter()) {
                                    let ord = cmp_f64(x, y);
                                    if ord != cmp::Ordering::Equal {
                                        return ord;
                                    }
                                }
                                cmp::Ordering::Equal
                            })
                        }
                    }
                    (None, None) => {
                        let fa = a.as_fields().expect("non-vector MapValue must hold Fields");
                        let fb = b.as_fields().expect("non-vector MapValue must hold Fields");
                        fa.iter().sorted().cmp(fb.iter().sorted())
                    }
                    _ => unreachable!("logic error in Ord implementation of Value"),
                }
            }
            (ValueType::FieldReferenceValue(a), ValueType::FieldReferenceValue(b)) => a.cmp(b),
            (ValueType::VariableReferenceValue(a), ValueType::VariableReferenceValue(b)) => {
                a.cmp(b)
            }
            (ValueType::FunctionValue(a), ValueType::FunctionValue(b)) => a.cmp(b),
            (ValueType::PipelineValue(a), ValueType::PipelineValue(b)) => a.cmp(b),
            // Only the above types should need to be compared here, because of the type
            // ordering above.
            _ => unreachable!("logic error in Ord implementation of Value"),
        }
    })
}

impl PartialEq for ValueType {
    fn eq(&self, other: &Self) -> bool {
        match (self, other) {
            (ValueType::MapValue(a), ValueType::MapValue(b)) => a == b,
            (ValueType::ArrayValue(a), ValueType::ArrayValue(b)) => a.values == b.values,
            (ValueType::StringValue(a), ValueType::StringValue(b)) => a == b,
            (ValueType::BytesValue(a), ValueType::BytesValue(b)) => a == b,
            _ => cmp_value_type(self, other).is_eq(),
        }
    }
}

impl Eq for ValueType {}

impl PartialEq for Value {
    fn eq(&self, other: &Self) -> bool {
        match (&self.value_type, &other.value_type) {
            (None, None) => true,
            (Some(a), Some(b)) => a == b,
            _ => false,
        }
    }
}

impl Eq for Value {}

impl PartialOrd for Value {
    fn partial_cmp(&self, other: &Self) -> Option<cmp::Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for Value {
    fn cmp(&self, other: &Self) -> cmp::Ordering {
        match (&self.value_type, &other.value_type) {
            (None, None) => cmp::Ordering::Equal,
            (None, Some(_)) => cmp::Ordering::Less,
            (Some(_), None) => cmp::Ordering::Greater,
            (Some(a), Some(b)) => cmp_value_type(a, b),
        }
    }
}

// This is the implementation specific to: server side increment with the following rules:
//
// This must be an integer or a double value.
// If the field is not an integer or double, or if the field does not yet exist, the transformation
// will set the field to the given value. If either of the given value or the current field value
// are doubles, both values will be interpreted as doubles. Double arithmetic and representation of
// double values follow IEEE 754 semantics. If there is positive/negative integer overflow, the
// field is resolved to the largest magnitude positive/negative integer.
impl Add for Value {
    type Output = Self;

    fn add(self, rhs: Self) -> Self::Output {
        use ValueType::*;
        match (self.value_type.as_ref(), rhs.value_type.as_ref()) {
            (Some(IntegerValue(a)), Some(IntegerValue(b))) => Self::integer(a.saturating_add(*b)),
            (Some(IntegerValue(a)), Some(DoubleValue(b))) => Self::double(*a as f64 + b),
            (Some(DoubleValue(a)), Some(IntegerValue(b))) => Self::double(a + *b as f64),
            (Some(DoubleValue(a)), Some(DoubleValue(b))) => Self::double(a + b),
            _ => rhs,
        }
    }
}

// This is the implementation specific to: server side sum and avg aggregation with the following
// rules (Standard Edition):
//
// * Only numeric values will be aggregated. All non-numeric values including `NULL` are skipped.
//
// * If the aggregated values contain `NaN`, returns `NaN`. Infinity math follows IEEE-754
//   standards.
//
// * If the aggregated value set is empty, returns 0.
//
// * Returns a 64-bit integer if all aggregated numbers are integers and the exact integer sum fits
//   within a 64-bit signed integer (regardless of intermediate 64-bit overflow). Otherwise, the
//   result is returned as a double with single-rounding conversion from the accumulated integer
//   sum.
//
// * When underflow occurs, floating-point aggregation is non-deterministic. This means that running
//   the same query repeatedly without any changes to the underlying values could produce slightly
//   different results each time. In those cases, values should be stored as integers over
//   floating-point numbers.
impl Sum for Value {
    fn sum<I: Iterator<Item = Self>>(iter: I) -> Self {
        use ValueType::*;
        let mut int_sum: i128 = 0;
        let mut float_sum: f64 = 0.0;
        let mut has_double = false;

        for vt in iter.filter_map(|v| v.value_type) {
            match vt {
                IntegerValue(x) => match int_sum.checked_add(i128::from(x)) {
                    Some(next) => int_sum = next,
                    None => {
                        has_double = true;
                        float_sum += int_sum as f64 + x as f64;
                        int_sum = 0;
                    }
                },
                DoubleValue(x) => {
                    has_double = true;
                    float_sum += x;
                }
                _ => {}
            }
        }

        let value_type = if has_double {
            DoubleValue(int_sum as f64 + float_sum)
        } else {
            i64::try_from(int_sum)
                .map(IntegerValue)
                .unwrap_or_else(|_| DoubleValue(int_sum as f64))
        };
        Self {
            value_type: Some(value_type),
        }
    }
}

fn cmp_named_args_options(
    name_a: &str,
    args_a: &[Value],
    options_a: &HashMap<String, Value>,
    name_b: &str,
    args_b: &[Value],
    options_b: &HashMap<String, Value>,
) -> cmp::Ordering {
    name_a
        .cmp(name_b)
        .then_with(|| args_a.cmp(args_b))
        .then_with(|| options_a.iter().sorted().cmp(options_b.iter().sorted()))
}

impl Eq for Function {}

impl Ord for Function {
    fn cmp(&self, other: &Self) -> cmp::Ordering {
        cmp_named_args_options(
            &self.name,
            &self.args,
            &self.options,
            &other.name,
            &other.args,
            &other.options,
        )
    }
}

impl PartialOrd for Function {
    fn partial_cmp(&self, other: &Self) -> Option<cmp::Ordering> {
        Some(self.cmp(other))
    }
}

impl Eq for Stage {}

impl Ord for Stage {
    fn cmp(&self, other: &Self) -> cmp::Ordering {
        cmp_named_args_options(
            &self.name,
            &self.args,
            &self.options,
            &other.name,
            &other.args,
            &other.options,
        )
    }
}

impl PartialOrd for Stage {
    fn partial_cmp(&self, other: &Self) -> Option<cmp::Ordering> {
        Some(self.cmp(other))
    }
}

impl Eq for Pipeline {}

impl Ord for Pipeline {
    fn cmp(&self, other: &Self) -> cmp::Ordering {
        self.stages.cmp(&other.stages)
    }
}

impl PartialOrd for Pipeline {
    fn partial_cmp(&self, other: &Self) -> Option<cmp::Ordering> {
        Some(self.cmp(other))
    }
}

impl PartialEq for LatLng {
    fn eq(&self, other: &Self) -> bool {
        self.cmp(other).is_eq()
    }
}

impl Eq for LatLng {}

impl Ord for LatLng {
    fn cmp(&self, other: &Self) -> cmp::Ordering {
        cmp_f64(self.latitude, other.latitude)
            .then_with(|| cmp_f64(self.longitude, other.longitude))
    }
}

impl PartialOrd for LatLng {
    fn partial_cmp(&self, other: &Self) -> Option<cmp::Ordering> {
        Some(self.cmp(other))
    }
}

impl From<bool> for Value {
    fn from(value: bool) -> Self {
        Self::boolean(value)
    }
}

impl From<i32> for Value {
    fn from(value: i32) -> Self {
        Self::integer(i64::from(value))
    }
}

impl From<i64> for Value {
    fn from(value: i64) -> Self {
        Self::integer(value)
    }
}

impl From<f64> for Value {
    fn from(value: f64) -> Self {
        Self::double(value)
    }
}

impl From<&str> for Value {
    fn from(value: &str) -> Self {
        Self::string(value)
    }
}

impl From<String> for Value {
    fn from(value: String) -> Self {
        Self::string(value)
    }
}

impl From<Bytes> for Value {
    fn from(value: Bytes) -> Self {
        Self::bytes(value)
    }
}

impl From<Vec<u8>> for Value {
    fn from(value: Vec<u8>) -> Self {
        Self::bytes(value)
    }
}

impl From<&[u8]> for Value {
    fn from(value: &[u8]) -> Self {
        Self::bytes(Bytes::copy_from_slice(value))
    }
}

impl<const N: usize> From<&[u8; N]> for Value {
    fn from(value: &[u8; N]) -> Self {
        Self::bytes(Bytes::copy_from_slice(value))
    }
}

impl<const N: usize> From<[u8; N]> for Value {
    fn from(value: [u8; N]) -> Self {
        Self::bytes(Bytes::copy_from_slice(&value))
    }
}

impl From<Timestamp> for Value {
    fn from(value: Timestamp) -> Self {
        Self::timestamp(value)
    }
}

impl From<LatLng> for Value {
    fn from(value: LatLng) -> Self {
        Self {
            value_type: Some(ValueType::GeoPointValue(value)),
        }
    }
}

impl From<Vec<Value>> for Value {
    fn from(values: Vec<Value>) -> Self {
        Self::array(values)
    }
}

impl From<HashMap<String, Value>> for Value {
    fn from(fields: HashMap<String, Value>) -> Self {
        Self::map(fields)
    }
}

impl<T: Into<Value>> From<Option<T>> for Value {
    fn from(value: Option<T>) -> Self {
        match value {
            Some(v) => v.into(),
            None => Self::null(),
        }
    }
}

#[cfg(test)]
mod tests {
    use std::{cmp::Ordering, collections::HashMap, sync::Arc};

    use bytes::Bytes;
    use googletest::prelude::*;
    use itertools::Itertools;

    use super::{cmp_reference_paths, cmp_reference_segments};
    use crate::{
        google::{
            firestore::v1::{Function, Pipeline, Value, pipeline::Stage, value::ValueType},
            r#type::LatLng,
        },
        vector_ext::{VECTOR_MAP_TYPE_KEY, VECTOR_MAP_TYPE_SENTINEL, VECTOR_MAP_VALUE_KEY},
    };

    #[gtest]
    fn reference_ordering() {
        let ordered_refs = [
            "/cola",
            "/cola/__id-9223372036854775808__",
            "/cola/\0",
            "/cola/_",
            "/cola\0/doca",
            "/cola\0/doca/colb/__id-9223372036854775808__",
            "/cola\0/doca/colb/\0",
            "/cola\0/doca/colb/docb",
            "/cola\0/doca\0",
            "/cola\0/docb",
            "/colb/doca",
        ];
        for (a, b) in ordered_refs
            .into_iter()
            .map(str::to_string)
            .map(Value::reference)
            .tuple_windows()
        {
            expect_lt!(a, &b);
        }
    }

    #[gtest]
    fn partial_eq_and_ord_coherence_across_numeric_and_special_values() {
        let pos_nan = f64::from_bits(0x7ff8_0000_0000_0001);
        let neg_nan = f64::from_bits(0xfff8_0000_0000_0002);

        let equivalence_classes: Vec<Vec<Value>> = vec![
            vec![Value::default()],
            vec![Value::null()],
            vec![Value::boolean(false)],
            vec![Value::boolean(true)],
            vec![
                Value::double(f64::NAN),
                Value::double(pos_nan),
                Value::double(neg_nan),
            ],
            vec![Value::double(f64::NEG_INFINITY)],
            vec![Value::integer(i64::MIN), Value::double(i64::MIN as f64)],
            vec![Value::integer(-42), Value::double(-42.0)],
            vec![Value::double(-0.5)],
            vec![Value::integer(0), Value::double(0.0), Value::double(-0.0)],
            vec![Value::double(0.5)],
            vec![Value::integer(42), Value::double(42.0)],
            vec![Value::integer(i64::MAX - 1)],
            vec![Value::integer(i64::MAX)],
            vec![Value::double(i64::MAX as f64)], // +2^63
            vec![Value::double(f64::INFINITY)],
            vec![Value::string("abc")],
            vec![Value::bytes(&b"abc"[..])],
            vec![
                Value::reference(
                    "projects/p/databases/d/documents/c/__id-9223372036854775808__".to_string(),
                ),
                Value::reference("projects/p/databases/d/documents/c/".to_string()),
            ],
            vec![
                Value {
                    value_type: Some(ValueType::GeoPointValue(LatLng {
                        latitude:  -0.0,
                        longitude: 0.0,
                    })),
                },
                Value {
                    value_type: Some(ValueType::GeoPointValue(LatLng {
                        latitude:  0.0,
                        longitude: -0.0,
                    })),
                },
            ],
            vec![
                Value::array(vec![Value::integer(1), Value::double(f64::NAN)]),
                Value::array(vec![Value::double(1.0), Value::double(neg_nan)]),
            ],
            vec![Value::vector([f64::NEG_INFINITY])],
            vec![Value::vector([-0.0]), Value::vector([0.0])],
            vec![Value::vector([1.0])],
            vec![Value::vector([f64::INFINITY])],
            vec![Value::vector([0.0, 0.0]), Value::vector([-0.0, 0.0])],
            vec![Value::vector([1.0, 2.0])],
            vec![Value::vector([0.0, 0.0, 0.0])],
            vec![Value::map(HashMap::from([
                (
                    VECTOR_MAP_TYPE_KEY.to_string(),
                    Value::string(VECTOR_MAP_TYPE_SENTINEL),
                ),
                (
                    VECTOR_MAP_VALUE_KEY.to_string(),
                    Value::array(vec![Value::integer(1)]),
                ),
            ]))],
            vec![
                Value::map(HashMap::from([("k".to_string(), Value::integer(7))])),
                Value::map(HashMap::from([("k".to_string(), Value::double(7.0))])),
            ],
            vec![Value {
                value_type: Some(ValueType::FieldReferenceValue("a".to_string())),
            }],
            vec![Value {
                value_type: Some(ValueType::FieldReferenceValue("b".to_string())),
            }],
            vec![Value {
                value_type: Some(ValueType::VariableReferenceValue("a".to_string())),
            }],
            vec![Value {
                value_type: Some(ValueType::VariableReferenceValue("b".to_string())),
            }],
            vec![
                Value {
                    value_type: Some(ValueType::FunctionValue(Box::new(Function {
                        name:    "eq".to_string(),
                        args:    vec![Value::integer(1)],
                        options: HashMap::from([("opt".to_string(), Value::integer(2))]),
                    }))),
                },
                Value {
                    value_type: Some(ValueType::FunctionValue(Box::new(Function {
                        name:    "eq".to_string(),
                        args:    vec![Value::double(1.0)],
                        options: HashMap::from([("opt".to_string(), Value::double(2.0))]),
                    }))),
                },
            ],
            vec![
                Value {
                    value_type: Some(ValueType::PipelineValue(Pipeline {
                        stages: vec![Stage {
                            name:    "where".to_string(),
                            args:    vec![Value::integer(3)],
                            options: HashMap::new(),
                        }],
                    })),
                },
                Value {
                    value_type: Some(ValueType::PipelineValue(Pipeline {
                        stages: vec![Stage {
                            name:    "where".to_string(),
                            args:    vec![Value::double(3.0)],
                            options: HashMap::new(),
                        }],
                    })),
                },
            ],
        ];

        for (i, class_a) in equivalence_classes.iter().enumerate() {
            for (j, class_b) in equivalence_classes.iter().enumerate() {
                let expected_ord = i.cmp(&j);
                for a in class_a {
                    for b in class_b {
                        expect_eq!(a.cmp(b), expected_ord, "failed cmp for {a:?} vs {b:?}");
                        expect_eq!(a == b, expected_ord == Ordering::Equal);
                        expect_eq!(a != b, expected_ord != Ordering::Equal);
                    }
                }
            }
        }
    }

    #[gtest]
    fn lat_lng_nan_transitivity() {
        let neg_nan = f64::from_bits(0xfff8_0000_0000_0001);
        let pos_nan = f64::from_bits(0x7ff8_0000_0000_0001);
        let a = LatLng {
            latitude:  neg_nan,
            longitude: 0.0,
        };
        let b = LatLng {
            latitude:  pos_nan,
            longitude: 0.0,
        };
        let c = LatLng {
            latitude:  0.0,
            longitude: 0.0,
        };
        expect_eq!(a.cmp(&b), Ordering::Equal);
        expect_eq!(a.cmp(&c), Ordering::Less);
        expect_eq!(b.cmp(&c), Ordering::Less);

        expect_eq!(a, a);
        expect_eq!(a, b);
        expect_ne!(a, c);
        expect_eq!(a.partial_cmp(&b), Some(Ordering::Equal));

        let neg_zero = LatLng {
            latitude:  -0.0,
            longitude: -0.0,
        };
        expect_eq!(neg_zero, c);
        expect_eq!(neg_zero.cmp(&c), Ordering::Equal);

        let samples = [
            a,
            b,
            LatLng {
                latitude:  0.0,
                longitude: neg_nan,
            },
            LatLng {
                latitude:  0.0,
                longitude: pos_nan,
            },
            neg_zero,
            c,
            LatLng {
                latitude:  52.37,
                longitude: 4.89,
            },
        ];
        for x in &samples {
            for y in &samples {
                expect_eq!(x == y, x.cmp(y) == Ordering::Equal);
                expect_eq!(x.partial_cmp(y), Some(x.cmp(y)));
            }
        }
    }

    #[gtest]
    fn storage_eq_distinguishes_representations() {
        expect_that!(Value::integer(1).storage_eq(&Value::integer(1)), eq(true));
        expect_that!(Value::integer(1).storage_eq(&Value::double(1.0)), eq(false));
        expect_that!(
            Value::double(0.0).storage_eq(&Value::double(-0.0)),
            eq(false)
        );
        expect_that!(
            Value::double(f64::NAN).storage_eq(&Value::double(f64::NAN)),
            eq(true)
        );

        // Nested array and map
        let map_int =
            HashMap::from([("nested".to_string(), Value::array(vec![Value::integer(5)]))]);
        let map_double =
            HashMap::from([("nested".to_string(), Value::array(vec![Value::double(5.0)]))]);
        expect_that!(map_int == map_double, eq(true));
        expect_that!(Value::fields_storage_eq(&map_int, &map_double), eq(false));
        expect_that!(Value::fields_storage_eq(&map_int, &map_int), eq(true));

        // ReferenceValue with sentinel vs empty segment
        let ref_sentinel = Value::reference(
            "projects/p/databases/d/documents/c/__id-9223372036854775808__".into(),
        );
        let ref_empty = Value::reference("projects/p/databases/d/documents/c/".into());
        expect_that!(ref_sentinel == ref_empty, eq(true));
        expect_that!(ref_sentinel.storage_eq(&ref_empty), eq(false));

        // VariableReferenceValue storage equality
        let var_a1 = Value {
            value_type: Some(ValueType::VariableReferenceValue("x".to_string())),
        };
        let var_a2 = Value {
            value_type: Some(ValueType::VariableReferenceValue("x".to_string())),
        };
        let var_b = Value {
            value_type: Some(ValueType::VariableReferenceValue("y".to_string())),
        };
        expect_that!(var_a1.storage_eq(&var_a2), eq(true));
        expect_that!(var_a1.storage_eq(&var_b), eq(false));
    }

    #[gtest]
    fn storage_eq_bytes_fast_path_and_distinct_allocations() {
        let shared = Bytes::from(vec![1_u8, 2, 3, 4, 5]);
        let cloned = shared.clone();
        expect_eq!(shared.as_ptr(), cloned.as_ptr());
        expect_eq!(shared.len(), cloned.len());

        let v_shared = Value::bytes(shared.clone());
        let v_cloned = Value::bytes(cloned);
        let mut stack = Vec::new();
        expect_true!(v_shared.storage_eq(&v_cloned));
        expect_true!(v_shared.storage_eq_with_stack(&v_cloned, &mut stack));
        expect_true!(stack.is_empty());

        // Same starting pointer, different slice lengths must not match.
        let short = Value::bytes(shared.slice(0..2));
        let long = Value::bytes(shared.slice(0..4));
        expect_false!(short.storage_eq(&long));
        expect_false!(short.storage_eq_with_stack(&long, &mut stack));

        // Empty slices with distinct pointers compare equal.
        let empty_a = Value::bytes(Bytes::new());
        let empty_b = Value::bytes(shared.slice(5..5));
        expect_true!(empty_a.storage_eq(&empty_b));
        expect_true!(empty_a.storage_eq_with_stack(&empty_b, &mut stack));

        // Distinct allocations with equal vs unequal bytes.
        let distinct_eq_a = Value::bytes(Bytes::from(vec![9_u8, 8, 7, 6]));
        let distinct_eq_b = Value::bytes(Bytes::from(vec![9_u8, 8, 7, 6]));
        let distinct_ne = Value::bytes(Bytes::from(vec![9_u8, 8, 7, 5]));
        if let (Some(ValueType::BytesValue(ba)), Some(ValueType::BytesValue(bb))) = (
            distinct_eq_a.value_type.as_ref(),
            distinct_eq_b.value_type.as_ref(),
        ) {
            expect_ne!(ba.as_ptr(), bb.as_ptr());
        } else {
            panic!("expected BytesValue");
        }
        expect_true!(distinct_eq_a.storage_eq(&distinct_eq_b));
        expect_true!(distinct_eq_a.storage_eq_with_stack(&distinct_eq_b, &mut stack));
        expect_false!(distinct_eq_a.storage_eq(&distinct_ne));
        expect_false!(distinct_eq_a.storage_eq_with_stack(&distinct_ne, &mut stack));
    }

    #[gtest]
    fn storage_eq_deeply_nested_containers_do_not_overflow_stack() {
        const DEPTH: usize = 600;

        fn build_deep_array_map(depth: usize, leaf: Value) -> Value {
            let mut current = leaf;
            for level in 0..depth {
                current = if level % 2 == 0 {
                    Value::array(vec![current])
                } else {
                    Value::map(HashMap::from([("child".to_string(), current)]))
                };
            }
            current
        }

        let deep_a = build_deep_array_map(DEPTH, Value::integer(42));
        let deep_a_copy = build_deep_array_map(DEPTH, Value::integer(42));
        let deep_b_diff_type = build_deep_array_map(DEPTH, Value::double(42.0));

        {
            let mut stack = Vec::new();
            expect_true!(deep_a.storage_eq(&deep_a_copy));
            expect_true!(deep_a.storage_eq_with_stack(&deep_a_copy, &mut stack));
            expect_true!(stack.is_empty());

            expect_false!(deep_a.storage_eq(&deep_b_diff_type));
            expect_false!(deep_a.storage_eq_with_stack(&deep_b_diff_type, &mut stack));
            expect_true!(stack.is_empty());
        }

        let fields_a = HashMap::from([("root".to_string(), deep_a)]);
        let fields_a_copy = HashMap::from([("root".to_string(), deep_a_copy)]);
        let fields_b_diff = HashMap::from([("root".to_string(), deep_b_diff_type)]);
        expect_true!(Value::fields_storage_eq(&fields_a, &fields_a_copy));
        expect_false!(Value::fields_storage_eq(&fields_a, &fields_b_diff));
        expect_true!(Value::fields_storage_eq(&HashMap::new(), &HashMap::new()));

        // Deeply nested FunctionValue / PipelineValue chains also run iteratively.
        let mut stack = Vec::new();
        let mut func_a = Value::integer(1);
        let mut func_b = Value::integer(1);
        for level in 0..DEPTH {
            func_a = Value {
                value_type: Some(ValueType::FunctionValue(Box::new(Function {
                    name:    "wrap".to_string(),
                    args:    vec![func_a],
                    options: HashMap::from([("k".to_string(), Value::integer(level as i64))]),
                }))),
            };
            func_b = Value {
                value_type: Some(ValueType::FunctionValue(Box::new(Function {
                    name:    "wrap".to_string(),
                    args:    vec![func_b],
                    options: HashMap::from([("k".to_string(), Value::integer(level as i64))]),
                }))),
            };
        }
        expect_true!(func_a.storage_eq(&func_b));
        expect_true!(func_a.storage_eq_with_stack(&func_b, &mut stack));

        let mut pipe_a = Value::integer(1);
        let mut pipe_b = Value::integer(1);
        for level in 0..DEPTH {
            pipe_a = Value {
                value_type: Some(ValueType::PipelineValue(Pipeline {
                    stages: vec![Stage {
                        name:    "stage".to_string(),
                        args:    vec![pipe_a],
                        options: HashMap::from([("k".to_string(), Value::integer(level as i64))]),
                    }],
                })),
            };
            pipe_b = Value {
                value_type: Some(ValueType::PipelineValue(Pipeline {
                    stages: vec![Stage {
                        name:    "stage".to_string(),
                        args:    vec![pipe_b],
                        options: HashMap::from([("k".to_string(), Value::integer(level as i64))]),
                    }],
                })),
            };
        }
        expect_true!(pipe_a.storage_eq(&pipe_b));
        expect_true!(pipe_a.storage_eq_with_stack(&pipe_b, &mut stack));
    }

    #[gtest]
    fn storage_eq_with_stack_clears_leftover_pairs_after_early_mismatch() {
        let mismatch_lhs = Value::array(vec![
            Value::array(vec![Value::integer(1), Value::integer(2)]),
            Value::array(vec![Value::integer(3), Value::integer(4)]),
        ]);
        let mismatch_rhs = Value::array(vec![
            Value::array(vec![Value::integer(1), Value::integer(2)]),
            Value::array(vec![Value::integer(99), Value::integer(4)]),
        ]);

        let mut stack = Vec::new();
        expect_false!(mismatch_lhs.storage_eq_with_stack(&mismatch_rhs, &mut stack));
        expect_false!(stack.is_empty());

        let equal_lhs = Value::map(HashMap::from([
            ("a".to_string(), Value::string("ok")),
            ("b".to_string(), Value::array(vec![Value::boolean(true)])),
        ]));
        let equal_rhs = equal_lhs.clone();
        expect_true!(equal_lhs.storage_eq_with_stack(&equal_rhs, &mut stack));
        expect_true!(stack.is_empty());

        // FunctionValue and PipelineValue metadata/options validation.
        let fn_base = Value {
            value_type: Some(ValueType::FunctionValue(Box::new(Function {
                name:    "add".to_string(),
                args:    vec![Value::integer(1), Value::integer(2)],
                options: HashMap::from([("mode".to_string(), Value::string("strict"))]),
            }))),
        };
        let fn_diff_name = Value {
            value_type: Some(ValueType::FunctionValue(Box::new(Function {
                name:    "sub".to_string(),
                args:    vec![Value::integer(1), Value::integer(2)],
                options: HashMap::from([("mode".to_string(), Value::string("strict"))]),
            }))),
        };
        let fn_diff_args_len = Value {
            value_type: Some(ValueType::FunctionValue(Box::new(Function {
                name:    "add".to_string(),
                args:    vec![Value::integer(1)],
                options: HashMap::from([("mode".to_string(), Value::string("strict"))]),
            }))),
        };
        let fn_diff_opt_len = Value {
            value_type: Some(ValueType::FunctionValue(Box::new(Function {
                name:    "add".to_string(),
                args:    vec![Value::integer(1), Value::integer(2)],
                options: HashMap::new(),
            }))),
        };
        let fn_diff_opt_key = Value {
            value_type: Some(ValueType::FunctionValue(Box::new(Function {
                name:    "add".to_string(),
                args:    vec![Value::integer(1), Value::integer(2)],
                options: HashMap::from([("other".to_string(), Value::string("strict"))]),
            }))),
        };
        let fn_clone = fn_base.clone();
        expect_false!(fn_base.storage_eq_with_stack(&fn_diff_name, &mut stack));
        expect_false!(fn_base.storage_eq_with_stack(&fn_diff_args_len, &mut stack));
        expect_false!(fn_base.storage_eq_with_stack(&fn_diff_opt_len, &mut stack));
        expect_false!(fn_base.storage_eq_with_stack(&fn_diff_opt_key, &mut stack));
        expect_true!(fn_base.storage_eq_with_stack(&fn_clone, &mut stack));
        expect_true!(stack.is_empty());

        let pipe_base = Value {
            value_type: Some(ValueType::PipelineValue(Pipeline {
                stages: vec![
                    Stage {
                        name:    "where".to_string(),
                        args:    vec![Value::boolean(true)],
                        options: HashMap::from([("opt".to_string(), Value::integer(1))]),
                    },
                    Stage {
                        name:    "limit".to_string(),
                        args:    vec![Value::integer(10)],
                        options: HashMap::new(),
                    },
                ],
            })),
        };
        let pipe_diff_stages_len = Value {
            value_type: Some(ValueType::PipelineValue(Pipeline {
                stages: vec![Stage {
                    name:    "where".to_string(),
                    args:    vec![Value::boolean(true)],
                    options: HashMap::from([("opt".to_string(), Value::integer(1))]),
                }],
            })),
        };
        let pipe_diff_stage_name = Value {
            value_type: Some(ValueType::PipelineValue(Pipeline {
                stages: vec![
                    Stage {
                        name:    "where".to_string(),
                        args:    vec![Value::boolean(true)],
                        options: HashMap::from([("opt".to_string(), Value::integer(1))]),
                    },
                    Stage {
                        name:    "offset".to_string(),
                        args:    vec![Value::integer(10)],
                        options: HashMap::new(),
                    },
                ],
            })),
        };
        let pipe_diff_opt_key = Value {
            value_type: Some(ValueType::PipelineValue(Pipeline {
                stages: vec![
                    Stage {
                        name:    "where".to_string(),
                        args:    vec![Value::boolean(true)],
                        options: HashMap::from([("wrong".to_string(), Value::integer(1))]),
                    },
                    Stage {
                        name:    "limit".to_string(),
                        args:    vec![Value::integer(10)],
                        options: HashMap::new(),
                    },
                ],
            })),
        };
        let pipe_clone = pipe_base.clone();
        expect_false!(pipe_base.storage_eq_with_stack(&pipe_diff_stages_len, &mut stack));
        expect_false!(pipe_base.storage_eq_with_stack(&pipe_diff_stage_name, &mut stack));
        expect_false!(pipe_base.storage_eq_with_stack(&pipe_diff_opt_key, &mut stack));
        expect_true!(pipe_base.storage_eq_with_stack(&pipe_clone, &mut stack));
        expect_true!(stack.is_empty());
    }

    #[gtest]
    fn storage_eq_with_stack_scalar_fast_path_does_not_allocate() {
        let int_a = Value::integer(7);
        let int_b = Value::integer(7);
        let dbl = Value::double(7.0);
        let str_a = Value::string("abc");
        let str_b = Value::string("abc");
        let mut stack = Vec::new();
        expect_true!(int_a.storage_eq_with_stack(&int_b, &mut stack));
        expect_false!(int_a.storage_eq_with_stack(&dbl, &mut stack));
        expect_true!(str_a.storage_eq_with_stack(&str_b, &mut stack));
        expect_eq!(stack.capacity(), 0);
    }

    #[gtest]
    fn from_conversions_preserve_exact_firestore_wire_types() {
        use bytes::Bytes;

        use crate::google::protobuf::Timestamp;

        expect_true!(Value::from(true).storage_eq(&Value::boolean(true)));
        expect_true!(Value::from(42_i32).storage_eq(&Value::integer(42)));
        expect_true!(Value::from(42_i64).storage_eq(&Value::integer(42)));
        expect_true!(Value::from(42.0_f64).storage_eq(&Value::double(42.0)));
        expect_false!(Value::from(42_i32).storage_eq(&Value::from(42.0_f64)));
        expect_true!(Value::from("abc").storage_eq(&Value::string("abc")));
        expect_true!(Value::from("abc".to_string()).storage_eq(&Value::string("abc")));
        expect_true!(
            Value::from(Bytes::from_static(b"xyz")).storage_eq(&Value::bytes(&b"xyz"[..]))
        );
        expect_true!(Value::from(vec![1_u8, 2, 3]).storage_eq(&Value::bytes(&[1_u8, 2, 3][..])));
        let slice: &[u8] = &[4, 5];
        expect_true!(Value::from(slice).storage_eq(&Value::bytes(&[4_u8, 5][..])));
        expect_true!(Value::from(b"hi").storage_eq(&Value::bytes(&b"hi"[..])));
        expect_true!(Value::from([9_u8, 8]).storage_eq(&Value::bytes(&[9_u8, 8][..])));
        let ts = Timestamp {
            seconds: 123,
            nanos:   456,
        };
        expect_true!(Value::from(ts).storage_eq(&Value::timestamp(ts)));
        let geo = LatLng {
            latitude:  52.0,
            longitude: 4.0,
        };
        expect_true!(Value::from(geo).storage_eq(&Value {
            value_type: Some(ValueType::GeoPointValue(geo)),
        }));
        expect_true!(
            Value::from(vec![Value::from(1_i32)])
                .storage_eq(&Value::array(vec![Value::integer(1)]))
        );
        let map = HashMap::from([("k".to_string(), Value::from("v"))]);
        expect_true!(Value::from(map.clone()).storage_eq(&Value::map(map)));
        expect_true!(Value::from(None::<i64>).storage_eq(&Value::null()));
        expect_true!(Value::from(Some(7_i32)).storage_eq(&Value::integer(7)));
    }

    #[gtest]
    fn none_value_type_accessors_and_arithmetic_are_total() {
        let mut empty = Value::default();
        expect_that!(empty.as_field_reference(), none());
        expect_that!(empty.as_function_value(), none());
        expect_that!(empty.as_reference(), none());
        expect_that!(empty.as_map(), none());
        expect_that!(empty.with_map_mut(|_| {}), none());
        expect_that!(empty.as_string(), none());
        expect_that!(empty.as_array(), none());
        expect_that!(empty.as_boolean(), none());
        expect_that!(empty.as_double(), none());
        expect_that!(empty.as_integer(), none());
        expect_false!(empty.is_nan());
        expect_false!(empty.is_number());
        expect_false!(empty.is_null());
        expect_false!(empty.is_vector());
        expect_true!(empty.is_compatible_with(&Value::default()));
        expect_false!(empty.is_compatible_with(&Value::null()));
        expect_that!(empty.clone().into_array(), none());

        let rhs = Value::integer(5);
        expect_true!((Value::default() + rhs.clone()).storage_eq(&rhs));
        expect_true!((rhs + Value::default()).storage_eq(&Value::default()));

        let summed: Value = [Value::default(), Value::integer(3), Value::default()]
            .into_iter()
            .sum();
        expect_true!(summed.storage_eq(&Value::integer(3)));

        let summed_empty: Value = [Value::default()].into_iter().sum();
        expect_true!(summed_empty.storage_eq(&Value::integer(0)));
    }

    #[gtest]
    fn as_map_treats_valid_vectors_atomically() {
        let mut vec_val = Value::vector([1.0, 2.0]);
        expect_true!(vec_val.is_vector());
        expect_that!(vec_val.as_map(), none());
        expect_that!(vec_val.with_map_mut(|_| {}), none());

        let mut regular_map = Value::map(HashMap::from([("a".to_string(), Value::integer(1))]));
        expect_false!(regular_map.is_vector());
        expect_that!(regular_map.as_map(), some(anything()));
        expect_that!(regular_map.with_map_mut(|m| m.len()), some(eq(1)));

        let mut malformed_vec = Value::map(HashMap::from([
            (
                VECTOR_MAP_TYPE_KEY.to_string(),
                Value::string(VECTOR_MAP_TYPE_SENTINEL),
            ),
            (
                VECTOR_MAP_VALUE_KEY.to_string(),
                Value::array(vec![Value::integer(1)]),
            ),
        ]));
        expect_false!(malformed_vec.is_vector());
        expect_that!(malformed_vec.as_map(), some(anything()));
        expect_that!(
            malformed_vec.with_map_mut(|fields| {
                fields.insert(
                    VECTOR_MAP_VALUE_KEY.to_string(),
                    Value::array(vec![Value::double(1.0)]),
                );
            }),
            some(anything())
        );
        expect_true!(malformed_vec.is_vector());
    }

    #[gtest]
    fn vector_extraction_and_ordering() {
        let v1 = Value::vector([1.0, 2.0, 3.0]);
        expect_true!(v1.is_vector());
        expect_eq!(v1.as_vector_f64(), Some(&[1.0, 2.0, 3.0][..]));

        let v1_clone = v1.clone();
        if let (Some(ValueType::MapValue(m1)), Some(ValueType::MapValue(m2))) =
            (v1.value_type.as_ref(), v1_clone.value_type.as_ref())
        {
            expect_true!(Arc::ptr_eq(
                m1.as_vector_arc().unwrap(),
                m2.as_vector_arc().unwrap()
            ));
        } else {
            panic!("expected MapValue");
        }
        expect_eq!(v1, v1_clone);
        expect_eq!(v1.cmp(&v1_clone), Ordering::Equal);
        expect_true!(v1.storage_eq(&v1_clone));

        let neg_zero = Value::vector([-0.0, 2.0]);
        let pos_zero = Value::vector([0.0, 2.0]);
        expect_eq!(neg_zero, pos_zero);
        expect_eq!(neg_zero.cmp(&pos_zero), Ordering::Equal);
        expect_false!(neg_zero.storage_eq(&pos_zero));

        // Array < Vector < Map, and vectors sort by dimension length before elements.
        let arr = Value::array(vec![Value::double(999.0)]);
        let short_larger = Value::vector([10.0]);
        let long_smaller = Value::vector([1.0, 2.0]);
        let long_larger = Value::vector([1.0, 3.0]);
        let map = Value::map(HashMap::from([("a".to_string(), Value::integer(1))]));

        expect_lt!(arr, &short_larger);
        expect_lt!(short_larger, &long_smaller);
        expect_lt!(long_smaller, &long_larger);
        expect_lt!(long_larger, &map);
    }

    #[gtest]
    fn reference_segment_and_path_comparison() {
        expect_eq!(
            cmp_reference_paths(
                "projects/p/databases/d/documents/c/__id-9223372036854775808__",
                "projects/p/databases/d/documents/c/",
            ),
            Ordering::Equal
        );
        expect_eq!(
            cmp_reference_segments(
                ["parents", "doc", "collection", "__id-9223372036854775808__"],
                ["parents", "doc", "collection", "\0"],
            ),
            Ordering::Less
        );
        expect_eq!(
            cmp_reference_segments(
                ["parents", "doc", "collection", "x"],
                ["parents", "doc-1", "collection", "x"],
            ),
            Ordering::Less
        );
    }

    #[gtest]
    fn sum_handles_intermediate_overflow_cancellation_and_single_rounding() {
        // Order-independent exact i128 accumulation prevents intermediate overflow promotion.
        for vals in [
            vec![
                Value::integer(i64::MAX),
                Value::integer(1),
                Value::integer(-1),
            ],
            vec![
                Value::integer(i64::MAX),
                Value::integer(-1),
                Value::integer(1),
            ],
            vec![
                Value::integer(1),
                Value::integer(i64::MAX),
                Value::integer(-1),
            ],
        ] {
            let sum: Value = vals.into_iter().sum();
            expect_true!(sum.storage_eq(&Value::integer(i64::MAX)));
        }

        let min_cancel: Value = [
            Value::integer(i64::MIN),
            Value::integer(-1),
            Value::integer(1),
        ]
        .into_iter()
        .sum();
        expect_true!(min_cancel.storage_eq(&Value::integer(i64::MIN)));

        let exact_neg_two: Value = [
            Value::integer(i64::MAX),
            Value::integer(i64::MAX),
            Value::integer(i64::MIN),
            Value::integer(i64::MIN),
        ]
        .into_iter()
        .sum();
        expect_true!(exact_neg_two.storage_eq(&Value::integer(-2)));

        // Final i64 overflow performs a single rounding from i128 to f64:
        // (2^63 - 513) + 1535 = 2^63 + 1022 -> rounds to 2^63, unlike double-rounded
        // (i64::MAX - 512) as f64 + 1535.0 == 2^63 + 2048.
        let single_round: Value = [Value::integer(i64::MAX - 512), Value::integer(1535)]
            .into_iter()
            .sum();
        expect_true!(single_round.storage_eq(&Value::double(9_223_372_036_854_775_808.0)));

        // Mixed int + double preserves floating-point promotion and +0.0 sign rules.
        let mixed_neg_zero: Value = [Value::integer(0), Value::double(-0.0)].into_iter().sum();
        expect_true!(mixed_neg_zero.storage_eq(&Value::double(0.0)));
    }

    #[gtest]
    fn try_checked_sum_matches_enterprise_sequential_overflow_semantics() {
        expect_true!(
            Value::try_checked_sum([])
                .unwrap()
                .storage_eq(&Value::integer(0))
        );
        expect_true!(
            Value::try_checked_sum([
                Value::null(),
                Value::integer(i64::MAX),
                Value::integer(-1),
                Value::integer(1),
            ])
            .unwrap()
            .storage_eq(&Value::integer(i64::MAX))
        );
        expect_true!(
            Value::try_checked_sum([
                Value::integer(i64::MAX),
                Value::integer(1),
                Value::integer(-1),
            ])
            .is_none()
        );
        expect_true!(
            Value::try_checked_sum([
                Value::integer(i64::MAX),
                Value::integer(i64::MAX),
                Value::double(1.5),
            ])
            .is_none()
        );
        expect_true!(
            Value::try_checked_sum([
                Value::double(1.5),
                Value::integer(i64::MAX),
                Value::integer(i64::MAX),
            ])
            .unwrap()
            .storage_eq(&Value::double(18_446_744_073_709_551_616.0))
        );
        expect_true!(
            Value::try_checked_sum([Value::integer(0), Value::double(-0.0)])
                .unwrap()
                .storage_eq(&Value::double(0.0))
        );
        expect_true!(
            Value::try_checked_sum([Value::integer(i64::MIN), Value::integer(-1)]).is_none()
        );
    }

    #[gtest]
    fn function_and_stage_ord_compare_name_args_and_sorted_options() {
        use crate::google::firestore::v1::{Function, pipeline::Stage};

        let f1 = Function {
            name:    "add".to_string(),
            args:    vec![Value::integer(1)],
            options: HashMap::from([
                ("b".to_string(), Value::integer(2)),
                ("a".to_string(), Value::integer(1)),
            ]),
        };
        let f2 = Function {
            name:    "add".to_string(),
            args:    vec![Value::integer(1)],
            options: HashMap::from([
                ("a".to_string(), Value::integer(1)),
                ("b".to_string(), Value::integer(3)),
            ]),
        };
        expect_eq!(f1.cmp(&f2), Ordering::Less);

        let s1 = Stage {
            name:    f1.name.clone(),
            args:    f1.args.clone(),
            options: f1.options.clone(),
        };
        let s2 = Stage {
            name:    f2.name.clone(),
            args:    f2.args.clone(),
            options: f2.options.clone(),
        };
        expect_eq!(s1.cmp(&s2), Ordering::Less);
    }

    #[gtest]
    fn as_function_value_returns_some_for_boxed_function_and_none_otherwise() {
        let func = Function {
            name:    "equal".to_string(),
            args:    vec![
                Value {
                    value_type: Some(ValueType::FieldReferenceValue("score".to_string())),
                },
                Value::integer(42),
            ],
            options: HashMap::from([("case_sensitive".to_string(), Value::boolean(true))]),
        };
        let val = Value {
            value_type: Some(ValueType::FunctionValue(Box::new(func.clone()))),
        };
        expect_eq!(val.as_function_value(), Some(&func));
        expect_that!(Value::integer(42).as_function_value(), none());
        expect_that!(Value::default().as_function_value(), none());
    }

    #[gtest]
    fn boxed_function_value_protobuf_roundtrip_repeated_tag_merge_and_clear() {
        use prost::Message;

        let fn_val = |name: &str, args: Vec<Value>, options: Vec<(&str, Value)>| Value {
            value_type: Some(ValueType::FunctionValue(Box::new(Function {
                name: name.to_string(),
                args,
                options: options
                    .into_iter()
                    .map(|(k, v)| (k.to_string(), v))
                    .collect(),
            }))),
        };

        let inner_arg = fn_val("add", vec![Value::integer(1), Value::double(-0.0)], vec![]);
        let inner_opt = fn_val(
            "coalesce",
            vec![Value::string("fallback")],
            vec![("mode", Value::string("strict"))],
        );
        let outer = fn_val(
            "and",
            vec![Value::boolean(true), inner_arg],
            vec![("guard", inner_opt), ("limit", Value::integer(10))],
        );

        let encoded = outer.encode_to_vec();
        // Tag 20 (`function_value`), length-delimited wire type: (20 << 3) | 2 = 162 -> varint
        // [0xa2, 0x01].
        expect_true!(encoded.starts_with(&[0xa2, 0x01]));
        expect_eq!(encoded.len(), outer.encoded_len());

        let mut decoded = Value::decode(encoded.as_slice()).unwrap();
        expect_true!(decoded.storage_eq(&outer));

        // Repeated tag-20 entries merge into the existing `Box<Function>`: unset `name` preserves
        // the prior name, `args` append, and `options` merge last-one-wins.
        let part1 = fn_val(
            "outer",
            vec![Value::integer(1)],
            vec![
                ("shared", Value::string("first")),
                ("keep", Value::boolean(true)),
            ],
        );
        let part2 = fn_val(
            "",
            vec![Value::integer(2)],
            vec![
                ("shared", Value::string("second")),
                ("added", Value::integer(3)),
            ],
        );
        let mut combined = part1.encode_to_vec();
        combined.extend_from_slice(&part2.encode_to_vec());
        let merged = Value::decode(combined.as_slice()).unwrap();
        let expected_merged = fn_val(
            "outer",
            vec![Value::integer(1), Value::integer(2)],
            vec![
                ("keep", Value::boolean(true)),
                ("shared", Value::string("second")),
                ("added", Value::integer(3)),
            ],
        );
        expect_true!(merged.storage_eq(&expected_merged));

        decoded.clear();
        expect_that!(decoded.value_type, none());
        expect_eq!(decoded.encoded_len(), 0);
    }

    /// Independent recursive bit-exact storage-equality oracle that does not call
    /// `Value::storage_eq`, `Value::fields_storage_eq`, or `MapValue::storage_eq`.
    fn reference_value_storage_eq(lhs: &Value, rhs: &Value) -> bool {
        match lhs.value_type.as_ref() {
            None => rhs.value_type.is_none(),
            Some(ValueType::NullValue(a)) => {
                matches!(rhs.value_type.as_ref(), Some(ValueType::NullValue(b)) if a == b)
            }
            Some(ValueType::BooleanValue(a)) => {
                matches!(rhs.value_type.as_ref(), Some(ValueType::BooleanValue(b)) if a == b)
            }
            Some(ValueType::IntegerValue(a)) => {
                matches!(rhs.value_type.as_ref(), Some(ValueType::IntegerValue(b)) if a == b)
            }
            Some(ValueType::DoubleValue(a)) => {
                matches!(
                    rhs.value_type.as_ref(),
                    Some(ValueType::DoubleValue(b)) if a.to_bits() == b.to_bits()
                )
            }
            Some(ValueType::TimestampValue(a)) => {
                matches!(rhs.value_type.as_ref(), Some(ValueType::TimestampValue(b)) if a == b)
            }
            Some(ValueType::StringValue(a)) => {
                matches!(rhs.value_type.as_ref(), Some(ValueType::StringValue(b)) if a == b)
            }
            Some(ValueType::BytesValue(a)) => {
                matches!(rhs.value_type.as_ref(), Some(ValueType::BytesValue(b)) if a == b)
            }
            Some(ValueType::ReferenceValue(a)) => {
                matches!(rhs.value_type.as_ref(), Some(ValueType::ReferenceValue(b)) if a == b)
            }
            Some(ValueType::GeoPointValue(a)) => {
                matches!(
                    rhs.value_type.as_ref(),
                    Some(ValueType::GeoPointValue(b))
                        if a.latitude.to_bits() == b.latitude.to_bits()
                            && a.longitude.to_bits() == b.longitude.to_bits()
                )
            }
            Some(ValueType::ArrayValue(a)) => match rhs.value_type.as_ref() {
                Some(ValueType::ArrayValue(b)) => {
                    a.values.len() == b.values.len()
                        && a.values
                            .iter()
                            .zip(&b.values)
                            .all(|(x, y)| reference_value_storage_eq(x, y))
                }
                _ => false,
            },
            Some(ValueType::MapValue(a)) => match rhs.value_type.as_ref() {
                Some(ValueType::MapValue(b)) => match (a.as_fields(), b.as_fields()) {
                    (Some(fa), Some(fb)) => reference_fields_storage_eq(fa, fb),
                    (None, None) => match (a.as_vector_arc(), b.as_vector_arc()) {
                        (Some(va), Some(vb)) => {
                            va.len() == vb.len()
                                && va
                                    .iter()
                                    .zip(vb.iter())
                                    .all(|(x, y)| x.to_bits() == y.to_bits())
                        }
                        _ => false,
                    },
                    _ => false,
                },
                _ => false,
            },
            Some(ValueType::FieldReferenceValue(a)) => {
                matches!(rhs.value_type.as_ref(), Some(ValueType::FieldReferenceValue(b)) if a == b)
            }
            Some(ValueType::VariableReferenceValue(a)) => {
                matches!(
                    rhs.value_type.as_ref(),
                    Some(ValueType::VariableReferenceValue(b)) if a == b
                )
            }
            Some(ValueType::FunctionValue(a)) => match rhs.value_type.as_ref() {
                Some(ValueType::FunctionValue(b)) => {
                    a.name == b.name
                        && a.args.len() == b.args.len()
                        && a.args
                            .iter()
                            .zip(&b.args)
                            .all(|(x, y)| reference_value_storage_eq(x, y))
                        && reference_fields_storage_eq(&a.options, &b.options)
                }
                _ => false,
            },
            Some(ValueType::PipelineValue(a)) => match rhs.value_type.as_ref() {
                Some(ValueType::PipelineValue(b)) => {
                    a.stages.len() == b.stages.len()
                        && a.stages.iter().zip(&b.stages).all(|(x, y)| {
                            x.name == y.name
                                && x.args.len() == y.args.len()
                                && x.args
                                    .iter()
                                    .zip(&y.args)
                                    .all(|(ax, ay)| reference_value_storage_eq(ax, ay))
                                && reference_fields_storage_eq(&x.options, &y.options)
                        })
                }
                _ => false,
            },
        }
    }

    fn reference_fields_storage_eq(a: &HashMap<String, Value>, b: &HashMap<String, Value>) -> bool {
        a.len() == b.len()
            && a.iter()
                .all(|(k, v)| b.get(k).is_some_and(|ov| reference_value_storage_eq(v, ov)))
    }

    #[gtest]
    fn fields_storage_eq_matches_storage_eq_across_all_value_types() {
        use crate::google::protobuf::Timestamp;

        let pos_nan = f64::from_bits(0x7ff8_0000_0000_0001);
        let neg_nan = f64::from_bits(0xfff8_0000_0000_0002);

        let str_64 = "a".repeat(64);
        let str_64_diff = format!("{}b", "a".repeat(63));
        let str_65 = "a".repeat(65);
        let str_65_diff = format!("{}b", "a".repeat(64));
        let str_16k = "z".repeat(16 * 1024);
        let str_16k_diff = format!("{}y", "z".repeat(16 * 1024 - 1));

        let shared_bytes_16k = Bytes::from(vec![0x5a_u8; 16 * 1024]);
        let distinct_bytes_16k_eq = Bytes::from(vec![0x5a_u8; 16 * 1024]);
        let mut diff_bytes_buf = vec![0x5a_u8; 16 * 1024];
        diff_bytes_buf[16 * 1024 - 1] = 0x5b;
        let distinct_bytes_16k_diff = Bytes::from(diff_bytes_buf);

        let long_ref = format!(
            "projects/p/databases/(default)/documents/c/{}",
            "r".repeat(64)
        );
        let long_ref_diff = format!(
            "projects/p/databases/(default)/documents/c/{}x",
            "r".repeat(63)
        );
        let long_field_ref = "f".repeat(80);
        let long_field_ref_diff = format!("{}x", "f".repeat(79));
        let long_var_ref = "v".repeat(80);
        let long_var_ref_diff = format!("{}x", "v".repeat(79));

        let shared_vec_16 = Value::vector([
            1.0, 2.0, 3.0, 4.0, 5.0, 6.0, 7.0, 8.0, 9.0, 10.0, 11.0, 12.0, 13.0, 14.0, 15.0, -0.0,
        ]);
        let distinct_vec_16_eq = Value::vector([
            1.0, 2.0, 3.0, 4.0, 5.0, 6.0, 7.0, 8.0, 9.0, 10.0, 11.0, 12.0, 13.0, 14.0, 15.0, -0.0,
        ]);
        let distinct_vec_16_pos_zero = Value::vector([
            1.0, 2.0, 3.0, 4.0, 5.0, 6.0, 7.0, 8.0, 9.0, 10.0, 11.0, 12.0, 13.0, 14.0, 15.0, 0.0,
        ]);

        let malformed_nan_vec = |nan_val: f64| {
            Value::map(HashMap::from([
                (
                    VECTOR_MAP_TYPE_KEY.to_string(),
                    Value::string(VECTOR_MAP_TYPE_SENTINEL),
                ),
                (
                    VECTOR_MAP_VALUE_KEY.to_string(),
                    Value::array(vec![Value::double(nan_val), Value::double(2.0)]),
                ),
            ]))
        };

        let make_fn = |name: &str, args: Vec<Value>, options: HashMap<String, Value>| Value {
            value_type: Some(ValueType::FunctionValue(Box::new(Function {
                name: name.to_string(),
                args,
                options,
            }))),
        };
        let make_pipe = |stages: Vec<Stage>| Value {
            value_type: Some(ValueType::PipelineValue(Pipeline { stages })),
        };

        // Each entry is `(label, a, b_equal, b_unequal)`.
        let cases: Vec<(&str, Value, Value, Value)> = vec![
            ("none", Value::default(), Value::default(), Value::null()),
            (
                "null",
                Value {
                    value_type: Some(ValueType::NullValue(0)),
                },
                Value {
                    value_type: Some(ValueType::NullValue(0)),
                },
                Value {
                    value_type: Some(ValueType::NullValue(1)),
                },
            ),
            (
                "boolean",
                Value::boolean(true),
                Value::boolean(true),
                Value::boolean(false),
            ),
            (
                "integer_vs_double",
                Value::integer(7),
                Value::integer(7),
                Value::double(7.0),
            ),
            (
                "double_neg_zero_vs_pos_zero",
                Value::double(-0.0),
                Value::double(-0.0),
                Value::double(0.0),
            ),
            (
                "double_nan_bits",
                Value::double(pos_nan),
                Value::double(pos_nan),
                Value::double(neg_nan),
            ),
            (
                "timestamp",
                Value::timestamp(Timestamp {
                    seconds: 1_700_000_000,
                    nanos:   123_456,
                }),
                Value::timestamp(Timestamp {
                    seconds: 1_700_000_000,
                    nanos:   123_456,
                }),
                Value::timestamp(Timestamp {
                    seconds: 1_700_000_000,
                    nanos:   123_457,
                }),
            ),
            (
                "geopoint_neg_zero",
                Value::from(LatLng {
                    latitude:  -0.0,
                    longitude: 4.89,
                }),
                Value::from(LatLng {
                    latitude:  -0.0,
                    longitude: 4.89,
                }),
                Value::from(LatLng {
                    latitude:  0.0,
                    longitude: 4.89,
                }),
            ),
            (
                "geopoint_nan_bits",
                Value::from(LatLng {
                    latitude:  pos_nan,
                    longitude: 0.0,
                }),
                Value::from(LatLng {
                    latitude:  pos_nan,
                    longitude: 0.0,
                }),
                Value::from(LatLng {
                    latitude:  neg_nan,
                    longitude: 0.0,
                }),
            ),
            (
                "string_empty",
                Value::string(""),
                Value::string(""),
                Value::string("x"),
            ),
            (
                "string_64b_boundary",
                Value::string(str_64.clone()),
                Value::string(str_64),
                Value::string(str_64_diff),
            ),
            (
                "string_65b_boundary",
                Value::string(str_65.clone()),
                Value::string(str_65),
                Value::string(str_65_diff),
            ),
            (
                "string_16k",
                Value::string(str_16k.clone()),
                Value::string(str_16k),
                Value::string(str_16k_diff),
            ),
            (
                "bytes_empty",
                Value::bytes(Bytes::new()),
                Value::bytes(shared_bytes_16k.slice(0..0)),
                Value::bytes(shared_bytes_16k.slice(0..1)),
            ),
            (
                "bytes_16k_shared_ptr",
                Value::bytes(shared_bytes_16k.clone()),
                Value::bytes(shared_bytes_16k.clone()),
                Value::bytes(shared_bytes_16k.slice(0..16 * 1024 - 1)),
            ),
            (
                "bytes_16k_distinct_alloc",
                Value::bytes(shared_bytes_16k.clone()),
                Value::bytes(distinct_bytes_16k_eq),
                Value::bytes(distinct_bytes_16k_diff),
            ),
            (
                "reference_short_sentinel",
                Value::reference(
                    "projects/p/databases/d/documents/c/__id-9223372036854775808__".into(),
                ),
                Value::reference(
                    "projects/p/databases/d/documents/c/__id-9223372036854775808__".into(),
                ),
                Value::reference("projects/p/databases/d/documents/c/".into()),
            ),
            (
                "reference_long",
                Value::reference(long_ref.clone()),
                Value::reference(long_ref),
                Value::reference(long_ref_diff),
            ),
            (
                "field_reference_long",
                Value {
                    value_type: Some(ValueType::FieldReferenceValue(long_field_ref.clone())),
                },
                Value {
                    value_type: Some(ValueType::FieldReferenceValue(long_field_ref)),
                },
                Value {
                    value_type: Some(ValueType::FieldReferenceValue(long_field_ref_diff)),
                },
            ),
            (
                "variable_reference_long",
                Value {
                    value_type: Some(ValueType::VariableReferenceValue(long_var_ref.clone())),
                },
                Value {
                    value_type: Some(ValueType::VariableReferenceValue(long_var_ref)),
                },
                Value {
                    value_type: Some(ValueType::VariableReferenceValue(long_var_ref_diff)),
                },
            ),
            (
                "array_empty",
                Value::array(vec![]),
                Value::array(vec![]),
                Value::array(vec![Value::null()]),
            ),
            (
                "array_nested",
                Value::array(vec![
                    Value::integer(1),
                    Value::map(HashMap::from([("x".to_string(), Value::double(-0.0))])),
                ]),
                Value::array(vec![
                    Value::integer(1),
                    Value::map(HashMap::from([("x".to_string(), Value::double(-0.0))])),
                ]),
                Value::array(vec![
                    Value::integer(1),
                    Value::map(HashMap::from([("x".to_string(), Value::double(0.0))])),
                ]),
            ),
            (
                "vector_small_8_dims",
                Value::vector([1.0, 2.0, 3.0, 4.0, 5.0, 6.0, 7.0, -0.0]),
                Value::vector([1.0, 2.0, 3.0, 4.0, 5.0, 6.0, 7.0, -0.0]),
                Value::vector([1.0, 2.0, 3.0, 4.0, 5.0, 6.0, 7.0, 0.0]),
            ),
            (
                "vector_large_16_dims_ptr_eq",
                shared_vec_16.clone(),
                shared_vec_16.clone(),
                Value::map(HashMap::new()),
            ),
            (
                "vector_large_16_dims_distinct_arc",
                shared_vec_16,
                distinct_vec_16_eq,
                distinct_vec_16_pos_zero,
            ),
            (
                "map_empty",
                Value::map(HashMap::new()),
                Value::map(HashMap::new()),
                Value::map(HashMap::from([("k".to_string(), Value::null())])),
            ),
            (
                "map_malformed_nan_vector",
                malformed_nan_vec(pos_nan),
                malformed_nan_vec(pos_nan),
                malformed_nan_vec(neg_nan),
            ),
            (
                "function_childless_short_name",
                make_fn("now", vec![], HashMap::new()),
                make_fn("now", vec![], HashMap::new()),
                make_fn("end", vec![], HashMap::new()),
            ),
            (
                "function_childless_long_name",
                make_fn(&"g".repeat(80), vec![], HashMap::new()),
                make_fn(&"g".repeat(80), vec![], HashMap::new()),
                make_fn(&format!("{}h", "g".repeat(79)), vec![], HashMap::new()),
            ),
            (
                "function_with_args_and_options",
                make_fn(
                    "add",
                    vec![Value::integer(1), Value::double(-0.0)],
                    HashMap::from([("mode".to_string(), Value::string("strict"))]),
                ),
                make_fn(
                    "add",
                    vec![Value::integer(1), Value::double(-0.0)],
                    HashMap::from([("mode".to_string(), Value::string("strict"))]),
                ),
                make_fn(
                    "add",
                    vec![Value::integer(1), Value::double(0.0)],
                    HashMap::from([("mode".to_string(), Value::string("strict"))]),
                ),
            ),
            (
                "function_long_name_with_args",
                make_fn(&"h".repeat(80), vec![Value::integer(1)], HashMap::new()),
                make_fn(&"h".repeat(80), vec![Value::integer(1)], HashMap::new()),
                make_fn(
                    &format!("{}x", "h".repeat(79)),
                    vec![Value::integer(1)],
                    HashMap::new(),
                ),
            ),
            (
                "pipeline_empty",
                make_pipe(vec![]),
                make_pipe(vec![]),
                make_pipe(vec![Stage {
                    name:    "limit".to_string(),
                    args:    vec![Value::integer(1)],
                    options: HashMap::new(),
                }]),
            ),
            (
                "pipeline_with_stages",
                make_pipe(vec![Stage {
                    name:    "where".to_string(),
                    args:    vec![Value::double(-0.0)],
                    options: HashMap::from([("opt".to_string(), Value::integer(1))]),
                }]),
                make_pipe(vec![Stage {
                    name:    "where".to_string(),
                    args:    vec![Value::double(-0.0)],
                    options: HashMap::from([("opt".to_string(), Value::integer(1))]),
                }]),
                make_pipe(vec![Stage {
                    name:    "where".to_string(),
                    args:    vec![Value::double(0.0)],
                    options: HashMap::from([("opt".to_string(), Value::integer(1))]),
                }]),
            ),
        ];

        for (label, a, b_eq, b_ne) in &cases {
            let map_a = HashMap::from([
                ("rev".to_string(), Value::integer(1)),
                ("val".to_string(), a.clone()),
            ]);
            let map_eq = HashMap::from([
                ("rev".to_string(), Value::integer(1)),
                ("val".to_string(), b_eq.clone()),
            ]);
            let map_ne = HashMap::from([
                ("rev".to_string(), Value::integer(1)),
                ("val".to_string(), b_ne.clone()),
            ]);

            expect_eq!(
                a.storage_eq(b_eq),
                reference_value_storage_eq(a, b_eq),
                "Value::storage_eq oracle mismatch (eq) for {label}"
            );
            expect_eq!(
                a.storage_eq(b_ne),
                reference_value_storage_eq(a, b_ne),
                "Value::storage_eq oracle mismatch (ne) for {label}"
            );

            expect_true!(
                Value::fields_storage_eq(&map_a, &map_a),
                "self equality failed for {label}"
            );
            expect_true!(
                Value::fields_storage_eq(&map_a, &map_eq),
                "equal pair failed for {label}"
            );
            expect_true!(
                Value::fields_storage_eq(&map_eq, &map_a),
                "equal symmetry failed for {label}"
            );
            expect_eq!(
                Value::fields_storage_eq(&map_a, &map_eq),
                reference_fields_storage_eq(&map_a, &map_eq),
                "oracle mismatch (eq) for {label}"
            );

            expect_false!(
                Value::fields_storage_eq(&map_a, &map_ne),
                "unequal pair returned true for {label}"
            );
            expect_false!(
                Value::fields_storage_eq(&map_ne, &map_a),
                "unequal symmetry failed for {label}"
            );
            expect_eq!(
                Value::fields_storage_eq(&map_a, &map_ne),
                reference_fields_storage_eq(&map_a, &map_ne),
                "oracle mismatch (ne) for {label}"
            );
        }
    }

    #[gtest]
    fn fields_storage_eq_partial_update_scenarios_and_zero_allocation_fast_paths() {
        let make_rich_fields = |rev: i64, body_last: char, nested_slot: i64| {
            let mut body = "b".repeat(16 * 1024 - 1);
            body.push(body_last);
            HashMap::from([
                ("rev".to_string(), Value::integer(rev)),
                ("status".to_string(), Value::string("pending")),
                ("body".to_string(), Value::string(body)),
                (
                    "meta".to_string(),
                    Value::map(HashMap::from([
                        ("service".to_string(), Value::string("svc_0")),
                        (
                            "flags".to_string(),
                            Value::map(HashMap::from([
                                ("encrypted".to_string(), Value::boolean(true)),
                                ("slot".to_string(), Value::integer(nested_slot)),
                            ])),
                        ),
                    ])),
                ),
                (
                    "tags".to_string(),
                    Value::array(vec![
                        Value::string("mvcc"),
                        Value::string("untouched"),
                        Value::array(vec![Value::integer(1), Value::integer(2)]),
                    ]),
                ),
                (
                    "expr".to_string(),
                    Value {
                        value_type: Some(ValueType::FunctionValue(Box::new(Function {
                            name:    "eq".to_string(),
                            args:    vec![Value::integer(1)],
                            options: HashMap::from([("k".to_string(), Value::boolean(true))]),
                        }))),
                    },
                ),
                (
                    "pipe".to_string(),
                    Value {
                        value_type: Some(ValueType::PipelineValue(Pipeline {
                            stages: vec![Stage {
                                name:    "limit".to_string(),
                                args:    vec![Value::integer(10)],
                                options: HashMap::new(),
                            }],
                        })),
                    },
                ),
            ])
        };

        // Repeat across many freshly constructed HashMaps to exercise RandomState iteration orders.
        for _ in 0..64 {
            let base = make_rich_fields(0, 'x', 5);
            let base_val = Value::map(base.clone());

            // 1. Scalar mismatch with untouched containers + 16 KiB string: false with zero stack
            //    alloc.
            let changed_scalar = make_rich_fields(1, 'x', 5);
            expect_false!(Value::fields_storage_eq(&base, &changed_scalar));
            let changed_scalar_val = Value::map(changed_scalar);
            let mut stack = Vec::new();
            expect_false!(base_val.storage_eq_with_stack(&changed_scalar_val, &mut stack));
            expect_eq!(stack.capacity(), 0);

            // 2. Large-string-only mismatch (16 KiB last byte changed) with untouched containers:
            //    caught in Pass 2 with zero stack alloc.
            let changed_body = make_rich_fields(0, 'y', 5);
            expect_false!(Value::fields_storage_eq(&base, &changed_body));
            let changed_body_val = Value::map(changed_body);
            let mut stack = Vec::new();
            expect_false!(base_val.storage_eq_with_stack(&changed_body_val, &mut stack));
            expect_eq!(stack.capacity(), 0);

            // 3. Key mismatch & length mismatch with untouched containers + 16 KiB string: zero
            //    alloc.
            let mut diff_key = make_rich_fields(0, 'x', 5);
            diff_key.remove("status");
            diff_key.insert("state".to_string(), Value::string("pending"));
            expect_false!(Value::fields_storage_eq(&base, &diff_key));
            let diff_key_val = Value::map(diff_key);
            let mut stack = Vec::new();
            expect_false!(base_val.storage_eq_with_stack(&diff_key_val, &mut stack));
            expect_eq!(stack.capacity(), 0);

            let mut extra_key = make_rich_fields(0, 'x', 5);
            extra_key.insert("extra".to_string(), Value::integer(0));
            expect_false!(Value::fields_storage_eq(&base, &extra_key));
        }

        // 4. Container-only mismatch & multi-container equal maps.
        let base = make_rich_fields(0, 'x', 5);
        let base_copy = make_rich_fields(0, 'x', 5);
        let nested_mismatch = make_rich_fields(0, 'x', 6);
        expect_true!(Value::fields_storage_eq(&base, &base_copy));
        expect_false!(Value::fields_storage_eq(&base, &nested_mismatch));

        let mut array_mismatch = make_rich_fields(0, 'x', 5);
        array_mismatch.insert(
            "tags".to_string(),
            Value::array(vec![
                Value::string("mvcc"),
                Value::string("untouched"),
                Value::array(vec![Value::integer(1), Value::integer(99)]),
            ]),
        );
        expect_false!(Value::fields_storage_eq(&base, &array_mismatch));

        // 5. Large BytesValue, ReferenceValue, FieldReferenceValue, VariableReferenceValue,
        //    distinct-Arc Vector (Pass 2), and childless long-name FunctionValue (Pass 1)
        //    mismatches all short-circuit before touching stack.
        let base_blob = vec![0x11_u8; 16 * 1024];
        let mut diff_blob = base_blob.clone();
        diff_blob[16 * 1024 - 1] = 0x22;
        let vec_neg: Vec<f64> = (0..15)
            .map(|i| i as f64)
            .chain(std::iter::once(-0.0))
            .collect();
        let vec_pos: Vec<f64> = (0..15)
            .map(|i| i as f64)
            .chain(std::iter::once(0.0))
            .collect();

        let make_deferred_leaves_and_container =
            |blob: Vec<u8>,
             ref_last: char,
             field_ref_last: char,
             var_ref_last: char,
             vec_coords: Vec<f64>,
             fn_last: char| {
                let mut ref_path = format!(
                    "projects/p/databases/(default)/documents/c/{}",
                    "r".repeat(64)
                );
                ref_path.push(ref_last);
                let mut field_ref = "d".repeat(79);
                field_ref.push(field_ref_last);
                let mut var_ref = "v".repeat(79);
                var_ref.push(var_ref_last);
                let mut fn_name = "f".repeat(79);
                fn_name.push(fn_last);
                HashMap::from([
                    ("blob".to_string(), Value::bytes(Bytes::from(blob))),
                    ("ref".to_string(), Value::reference(ref_path)),
                    (
                        "field_ref".to_string(),
                        Value {
                            value_type: Some(ValueType::FieldReferenceValue(field_ref)),
                        },
                    ),
                    (
                        "var_ref".to_string(),
                        Value {
                            value_type: Some(ValueType::VariableReferenceValue(var_ref)),
                        },
                    ),
                    ("vec".to_string(), Value::vector(vec_coords)),
                    (
                        "fn".to_string(),
                        Value {
                            value_type: Some(ValueType::FunctionValue(Box::new(Function {
                                name:    fn_name,
                                args:    vec![],
                                options: HashMap::new(),
                            }))),
                        },
                    ),
                    (
                        "nested".to_string(),
                        Value::map(HashMap::from([("k".to_string(), Value::integer(1))])),
                    ),
                ])
            };

        let dl_base = make_deferred_leaves_and_container(
            base_blob.clone(),
            'a',
            'a',
            'a',
            vec_neg.clone(),
            'a',
        );
        let dl_eq = make_deferred_leaves_and_container(
            base_blob.clone(),
            'a',
            'a',
            'a',
            vec_neg.clone(),
            'a',
        );
        let dl_diff_blob =
            make_deferred_leaves_and_container(diff_blob, 'a', 'a', 'a', vec_neg.clone(), 'a');
        let dl_diff_ref = make_deferred_leaves_and_container(
            base_blob.clone(),
            'b',
            'a',
            'a',
            vec_neg.clone(),
            'a',
        );
        let dl_diff_field_ref = make_deferred_leaves_and_container(
            base_blob.clone(),
            'a',
            'b',
            'a',
            vec_neg.clone(),
            'a',
        );
        let dl_diff_var_ref = make_deferred_leaves_and_container(
            base_blob.clone(),
            'a',
            'a',
            'b',
            vec_neg.clone(),
            'a',
        );
        let dl_diff_vec =
            make_deferred_leaves_and_container(base_blob.clone(), 'a', 'a', 'a', vec_pos, 'a');
        let dl_diff_fn = make_deferred_leaves_and_container(base_blob, 'a', 'a', 'a', vec_neg, 'b');

        let dl_base_val = Value::map(dl_base.clone());
        expect_true!(Value::fields_storage_eq(&dl_base, &dl_eq));
        for mismatch in [
            dl_diff_blob,
            dl_diff_ref,
            dl_diff_field_ref,
            dl_diff_var_ref,
            dl_diff_vec,
            dl_diff_fn,
        ] {
            expect_false!(Value::fields_storage_eq(&dl_base, &mismatch));
            let mismatch_val = Value::map(mismatch);
            let mut stack = Vec::new();
            expect_false!(dl_base_val.storage_eq_with_stack(&mismatch_val, &mut stack));
            expect_eq!(stack.capacity(), 0);
        }

        // 6. Equal map with scalars, short strings, cloned Bytes/Vector (ptr_eq), empty containers,
        //    and deferred >64 B leaf allocates zero stack memory.
        let shared_bytes = Bytes::from(vec![7_u8; 4096]);
        let shared_vec = Value::vector((0..16).map(|i| i as f64).collect::<Vec<_>>());
        let equal_no_containers_a = HashMap::from([
            ("rev".to_string(), Value::integer(42)),
            ("short".to_string(), Value::string("ok")),
            ("long".to_string(), Value::string("q".repeat(128))),
            ("blob".to_string(), Value::bytes(shared_bytes.clone())),
            ("vec".to_string(), shared_vec.clone()),
            ("empty_arr".to_string(), Value::array(vec![])),
            ("empty_map".to_string(), Value::map(HashMap::new())),
            (
                "empty_fn".to_string(),
                Value {
                    value_type: Some(ValueType::FunctionValue(Box::new(Function {
                        name:    "noop".to_string(),
                        args:    vec![],
                        options: HashMap::new(),
                    }))),
                },
            ),
            (
                "empty_pipe".to_string(),
                Value {
                    value_type: Some(ValueType::PipelineValue(Pipeline { stages: vec![] })),
                },
            ),
        ]);
        let equal_no_containers_b = HashMap::from([
            ("rev".to_string(), Value::integer(42)),
            ("short".to_string(), Value::string("ok")),
            ("long".to_string(), Value::string("q".repeat(128))),
            ("blob".to_string(), Value::bytes(shared_bytes)),
            ("vec".to_string(), shared_vec),
            ("empty_arr".to_string(), Value::array(vec![])),
            ("empty_map".to_string(), Value::map(HashMap::new())),
            (
                "empty_fn".to_string(),
                Value {
                    value_type: Some(ValueType::FunctionValue(Box::new(Function {
                        name:    "noop".to_string(),
                        args:    vec![],
                        options: HashMap::new(),
                    }))),
                },
            ),
            (
                "empty_pipe".to_string(),
                Value {
                    value_type: Some(ValueType::PipelineValue(Pipeline { stages: vec![] })),
                },
            ),
        ]);
        expect_true!(Value::fields_storage_eq(
            &equal_no_containers_a,
            &equal_no_containers_b
        ));
        let equal_a_val = Value::map(equal_no_containers_a);
        let equal_b_val = Value::map(equal_no_containers_b);
        let mut stack = Vec::new();
        expect_true!(equal_a_val.storage_eq_with_stack(&equal_b_val, &mut stack));
        expect_eq!(stack.capacity(), 0);

        // 7. Flat ArrayValue of scalars/short strings and large-string + changed-scalar array also
        //    allocate zero stack memory.
        let flat_arr_a = Value::array(vec![
            Value::string("mvcc"),
            Value::string("untouched"),
            Value::integer(3),
        ]);
        let flat_arr_eq = Value::array(vec![
            Value::string("mvcc"),
            Value::string("untouched"),
            Value::integer(3),
        ]);
        let flat_arr_ne = Value::array(vec![
            Value::string("mvcc"),
            Value::string("mutated"),
            Value::integer(3),
        ]);
        let arr_a = Value::array(vec![Value::string("w".repeat(128)), Value::integer(1)]);
        let arr_b = Value::array(vec![Value::string("w".repeat(128)), Value::integer(2)]);
        let arr_eq = Value::array(vec![Value::string("w".repeat(128)), Value::integer(1)]);
        let mut stack = Vec::new();
        expect_true!(flat_arr_a.storage_eq_with_stack(&flat_arr_eq, &mut stack));
        expect_false!(flat_arr_a.storage_eq_with_stack(&flat_arr_ne, &mut stack));
        expect_false!(arr_a.storage_eq_with_stack(&arr_b, &mut stack));
        expect_true!(arr_a.storage_eq_with_stack(&arr_eq, &mut stack));
        expect_eq!(stack.capacity(), 0);
    }

    #[gtest]
    fn fields_storage_eq_inline_defer_overflow_fallback_handles_many_leaves_and_containers() {
        let shared_blob = Bytes::from(vec![0xaa_u8; 256]);
        let shared_vec = Value::vector([1.0, 2.0, 3.0, 4.0]);

        let build_wide_map = |leaf_count: usize,
                              container_count: usize,
                              rev: i64,
                              diff_leaf: Option<usize>,
                              diff_container: Option<usize>| {
            let mut m = HashMap::new();
            m.insert("rev".to_string(), Value::integer(rev));
            // Pointer-identical deferred-tier leaves exercise overflow over-approximation fast
            // paths.
            m.insert("shared_blob".to_string(), Value::bytes(shared_blob.clone()));
            m.insert("shared_vec".to_string(), shared_vec.clone());

            for i in 0..leaf_count {
                let tail = if diff_leaf == Some(i) { 'Z' } else { 'a' };
                let val = match i % 4 {
                    0 => Value::string(format!("{}{tail}", "s".repeat(96 + i))),
                    1 => {
                        let mut buf = vec![0x33_u8; 96 + i];
                        buf.push(tail as u8);
                        Value::bytes(Bytes::from(buf))
                    }
                    2 => Value::reference(format!(
                        "projects/p/databases/(default)/documents/c/{}{tail}",
                        "r".repeat(64 + i)
                    )),
                    _ => Value::vector([i as f64, if diff_leaf == Some(i) { 0.0 } else { -0.0 }]),
                };
                m.insert(format!("leaf_{i:02}"), val);
            }

            for i in 0..container_count {
                let leaf = if diff_container == Some(i) {
                    Value::double(i as f64)
                } else {
                    Value::integer(i as i64)
                };
                let val = match i % 4 {
                    0 => Value::map(HashMap::from([("v".to_string(), leaf)])),
                    1 => Value::array(vec![leaf]),
                    2 => Value {
                        value_type: Some(ValueType::FunctionValue(Box::new(Function {
                            name:    "fn_item".to_string(),
                            args:    vec![leaf],
                            options: HashMap::new(),
                        }))),
                    },
                    _ => Value {
                        value_type: Some(ValueType::PipelineValue(Pipeline {
                            stages: vec![Stage {
                                name:    "stage_item".to_string(),
                                args:    vec![leaf],
                                options: HashMap::new(),
                            }],
                        })),
                    },
                };
                m.insert(format!("cont_{i:02}"), val);
            }

            m
        };

        let build_wide_array = |leaf_count: usize,
                                container_count: usize,
                                diff_leaf: Option<usize>,
                                diff_container: Option<usize>| {
            let mut elems = Vec::with_capacity(leaf_count + container_count);
            for i in 0..leaf_count {
                let tail = if diff_leaf == Some(i) { 'Z' } else { 'a' };
                elems.push(Value::string(format!("{}{tail}", "x".repeat(96 + i))));
            }
            for i in 0..container_count {
                let v = if diff_container == Some(i) {
                    Value::double(i as f64)
                } else {
                    Value::integer(i as i64)
                };
                elems.push(Value::array(vec![v]));
            }
            Value::array(elems)
        };

        // Exercise exact inline capacity (`INLINE_DEFER_CAP = 8`), first overflow (`9`),
        // multi-element overflow (`10`), and asymmetric single-tier overflow on both maps and
        // slices.
        for (leaf_count, container_count) in [
            (super::INLINE_DEFER_CAP, super::INLINE_DEFER_CAP),
            (super::INLINE_DEFER_CAP + 1, super::INLINE_DEFER_CAP + 1),
            (10, 10),
            (10, 2),
            (2, 10),
        ] {
            let last_leaf = leaf_count - 1;
            let last_cont = container_count - 1;
            let base = build_wide_map(leaf_count, container_count, 0, None, None);
            let eq_copy = build_wide_map(leaf_count, container_count, 0, None, None);
            let diff_scalar = build_wide_map(leaf_count, container_count, 1, None, None);
            let diff_leaf_last =
                build_wide_map(leaf_count, container_count, 0, Some(last_leaf), None);
            let diff_cont_last =
                build_wide_map(leaf_count, container_count, 0, None, Some(last_cont));

            // Top-level fields_storage_eq (equal + each mismatch tier vs independent oracle).
            expect_true!(Value::fields_storage_eq(&base, &base));
            expect_true!(Value::fields_storage_eq(&base, &eq_copy));
            expect_true!(reference_fields_storage_eq(&base, &eq_copy));
            expect_false!(Value::fields_storage_eq(&base, &diff_scalar));
            expect_false!(reference_fields_storage_eq(&base, &diff_scalar));
            expect_false!(Value::fields_storage_eq(&base, &diff_leaf_last));
            expect_false!(reference_fields_storage_eq(&base, &diff_leaf_last));
            expect_false!(Value::fields_storage_eq(&base, &diff_cont_last));
            expect_false!(reference_fields_storage_eq(&base, &diff_cont_last));

            // Nested push_fields_storage_eq path + zero stack alloc on scalar/leaf mismatches.
            let base_val = Value::map(base);
            let eq_val = Value::map(eq_copy);
            let diff_scalar_val = Value::map(diff_scalar);
            let diff_leaf_val = Value::map(diff_leaf_last);
            let diff_cont_val = Value::map(diff_cont_last);
            let mut stack = Vec::new();
            expect_true!(base_val.storage_eq_with_stack(&base_val, &mut stack));
            expect_false!(base_val.storage_eq_with_stack(&diff_scalar_val, &mut stack));
            expect_false!(base_val.storage_eq_with_stack(&diff_leaf_val, &mut stack));
            expect_eq!(stack.capacity(), 0);
            expect_true!(base_val.storage_eq_with_stack(&eq_val, &mut stack));
            expect_false!(base_val.storage_eq_with_stack(&diff_cont_val, &mut stack));

            // Slice (ArrayValue) inline & overflow paths.
            let arr_base = build_wide_array(leaf_count, container_count, None, None);
            let arr_eq = build_wide_array(leaf_count, container_count, None, None);
            let arr_diff_leaf =
                build_wide_array(leaf_count, container_count, Some(last_leaf), None);
            let arr_diff_cont =
                build_wide_array(leaf_count, container_count, None, Some(last_cont));
            let mut arr_stack = Vec::new();
            expect_true!(arr_base.storage_eq_with_stack(&arr_base, &mut arr_stack));
            expect_false!(arr_base.storage_eq_with_stack(&arr_diff_leaf, &mut arr_stack));
            expect_eq!(arr_stack.capacity(), 0);
            expect_true!(arr_base.storage_eq_with_stack(&arr_eq, &mut arr_stack));
            expect_true!(reference_value_storage_eq(&arr_base, &arr_eq));
            expect_false!(arr_base.storage_eq_with_stack(&arr_diff_cont, &mut arr_stack));
            expect_false!(reference_value_storage_eq(&arr_base, &arr_diff_cont));
        }

        // Leaf-only overflow (> 8 deferred leaves, 0 containers) allocates zero stack memory even
        // when equal.
        let leaves_only_a = Value::map(build_wide_map(10, 0, 0, None, None));
        let leaves_only_b = Value::map(build_wide_map(10, 0, 0, None, None));
        let mut stack = Vec::new();
        expect_true!(leaves_only_a.storage_eq_with_stack(&leaves_only_b, &mut stack));
        expect_eq!(stack.capacity(), 0);
    }

    #[gtest]
    fn fields_storage_eq_deeply_nested_containers_with_siblings_do_not_overflow_stack() {
        const DEPTH: usize = 600;

        let build_deep_map_arr = |leaf: Value| {
            let mut cur = leaf;
            for level in 0..DEPTH {
                cur = if level % 2 == 0 {
                    Value::array(vec![Value::integer(level as i64), cur])
                } else {
                    Value::map(HashMap::from([
                        ("level".to_string(), Value::integer(level as i64)),
                        ("child".to_string(), cur),
                    ]))
                };
            }
            cur
        };

        let build_deep_fn = |leaf: Value| {
            let mut cur = leaf;
            for level in 0..DEPTH {
                cur = Value {
                    value_type: Some(ValueType::FunctionValue(Box::new(Function {
                        name:    "wrap".to_string(),
                        args:    vec![cur],
                        options: HashMap::from([("lvl".to_string(), Value::integer(level as i64))]),
                    }))),
                };
            }
            cur
        };

        let build_deep_pipe = |leaf: Value| {
            let mut cur = leaf;
            for level in 0..DEPTH {
                cur = Value {
                    value_type: Some(ValueType::PipelineValue(Pipeline {
                        stages: vec![Stage {
                            name:    "step".to_string(),
                            args:    vec![cur],
                            options: HashMap::from([(
                                "lvl".to_string(),
                                Value::integer(level as i64),
                            )]),
                        }],
                    })),
                };
            }
            cur
        };

        let fields_a = HashMap::from([
            ("rev".to_string(), Value::integer(1)),
            ("body".to_string(), Value::string("p".repeat(16 * 1024))),
            (
                "deep_map".to_string(),
                build_deep_map_arr(Value::double(-0.0)),
            ),
            ("deep_fn".to_string(), build_deep_fn(Value::integer(7))),
            ("deep_pipe".to_string(), build_deep_pipe(Value::integer(9))),
        ]);
        let fields_eq = HashMap::from([
            ("rev".to_string(), Value::integer(1)),
            ("body".to_string(), Value::string("p".repeat(16 * 1024))),
            (
                "deep_map".to_string(),
                build_deep_map_arr(Value::double(-0.0)),
            ),
            ("deep_fn".to_string(), build_deep_fn(Value::integer(7))),
            ("deep_pipe".to_string(), build_deep_pipe(Value::integer(9))),
        ]);
        let fields_diff_map = HashMap::from([
            ("rev".to_string(), Value::integer(1)),
            ("body".to_string(), Value::string("p".repeat(16 * 1024))),
            (
                "deep_map".to_string(),
                build_deep_map_arr(Value::double(0.0)),
            ),
            ("deep_fn".to_string(), build_deep_fn(Value::integer(7))),
            ("deep_pipe".to_string(), build_deep_pipe(Value::integer(9))),
        ]);
        let fields_diff_fn = HashMap::from([
            ("rev".to_string(), Value::integer(1)),
            ("body".to_string(), Value::string("p".repeat(16 * 1024))),
            (
                "deep_map".to_string(),
                build_deep_map_arr(Value::double(-0.0)),
            ),
            ("deep_fn".to_string(), build_deep_fn(Value::double(7.0))),
            ("deep_pipe".to_string(), build_deep_pipe(Value::integer(9))),
        ]);
        let fields_diff_pipe = HashMap::from([
            ("rev".to_string(), Value::integer(1)),
            ("body".to_string(), Value::string("p".repeat(16 * 1024))),
            (
                "deep_map".to_string(),
                build_deep_map_arr(Value::double(-0.0)),
            ),
            ("deep_fn".to_string(), build_deep_fn(Value::integer(7))),
            ("deep_pipe".to_string(), build_deep_pipe(Value::double(9.0))),
        ]);

        expect_true!(Value::fields_storage_eq(&fields_a, &fields_eq));
        expect_false!(Value::fields_storage_eq(&fields_a, &fields_diff_map));
        expect_false!(Value::fields_storage_eq(&fields_a, &fields_diff_fn));
        expect_false!(Value::fields_storage_eq(&fields_a, &fields_diff_pipe));
    }

    mod proptests {
        use std::{cmp::Ordering, collections::HashMap};

        use bytes::Bytes;
        use proptest::prelude::*;

        use crate::{
            google::{
                firestore::v1::{Function, Pipeline, Value, pipeline::Stage, value::ValueType},
                protobuf::Timestamp,
                r#type::LatLng,
            },
            vector_ext::{VECTOR_MAP_TYPE_KEY, VECTOR_MAP_TYPE_SENTINEL, VECTOR_MAP_VALUE_KEY},
        };

        fn arb_f64() -> impl Strategy<Value = f64> {
            prop_oneof![
                Just(0.0),
                Just(-0.0),
                Just(1.0),
                Just(-1.0),
                Just(f64::NAN),
                Just(f64::from_bits(0x7ff8_0000_0000_0001)),
                Just(f64::from_bits(0xfff8_0000_0000_0002)),
                Just(f64::INFINITY),
                Just(f64::NEG_INFINITY),
                Just(i64::MIN as f64),
                Just(i64::MAX as f64),
                Just(9_007_199_254_740_992.0),
                any::<f64>(),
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
                Just(i64::MIN as f64),
                Just(i64::MAX as f64),
                (-10_000_i64..=10_000_i64).prop_map(|n| (n as f64) * 0.25),
            ]
        }

        fn arb_i64() -> impl Strategy<Value = i64> {
            prop_oneof![
                Just(0),
                Just(1),
                Just(-1),
                Just(i64::MIN),
                Just(i64::MIN + 1),
                Just(i64::MAX - 1),
                Just(i64::MAX),
                -1000_i64..=1000_i64,
                any::<i64>(),
            ]
        }

        fn arb_value() -> impl Strategy<Value = Value> {
            let leaf = prop_oneof![
                Just(Value::default()),
                Just(Value::null()),
                any::<bool>().prop_map(Value::boolean),
                arb_i64().prop_map(Value::integer),
                arb_f64().prop_map(Value::double),
                (
                    -62_135_596_800_i64..=253_402_300_799_i64,
                    0_i32..1_000_000_000_i32
                )
                    .prop_map(|(seconds, nanos)| Value::timestamp(Timestamp { seconds, nanos })),
                "[a-z0-9_/]{0,12}".prop_map(Value::string),
                prop::collection::vec(any::<u8>(), 0..8).prop_map(|v| Value::bytes(Bytes::from(v))),
                prop_oneof![
                    Just(Value::reference(
                        "projects/p/databases/(default)/documents/c/__id-9223372036854775808__"
                            .to_string(),
                    )),
                    Just(Value::reference(
                        "projects/p/databases/(default)/documents/c/".to_string()
                    )),
                    "[a-z]{1,4}/[a-z0-9]{1,4}".prop_map(|tail| {
                        Value::reference(format!("projects/p/databases/(default)/documents/{tail}"))
                    }),
                ],
                (arb_f64(), arb_f64()).prop_map(|(latitude, longitude)| Value {
                    value_type: Some(ValueType::GeoPointValue(LatLng {
                        latitude,
                        longitude,
                    })),
                }),
                prop::collection::vec(arb_non_nan_f64(), 1..=4).prop_map(Value::vector),
                Just(Value::map(HashMap::from([
                    (
                        VECTOR_MAP_TYPE_KEY.to_string(),
                        Value::string(VECTOR_MAP_TYPE_SENTINEL),
                    ),
                    (
                        VECTOR_MAP_VALUE_KEY.to_string(),
                        Value::array(vec![Value::integer(1)]),
                    ),
                ]))),
            ];
            leaf.prop_recursive(2, 16, 4, |inner| {
                prop_oneof![
                    prop::collection::vec(inner.clone(), 0..4).prop_map(Value::array),
                    prop::collection::hash_map("[a-d]{1,2}", inner, 0..4).prop_map(Value::map),
                ]
            })
        }

        fn arb_fields_value() -> impl Strategy<Value = Value> {
            let leaf = prop_oneof![
                arb_value(),
                prop_oneof![
                    "[a-z]{65,96}".prop_map(Value::string),
                    prop::collection::vec(any::<u8>(), 65..96)
                        .prop_map(|v| Value::bytes(Bytes::from(v))),
                    "[a-z]{65,96}".prop_map(|s| Value {
                        value_type: Some(ValueType::FieldReferenceValue(s)),
                    }),
                    "[a-z]{65,96}".prop_map(|s| Value {
                        value_type: Some(ValueType::VariableReferenceValue(s)),
                    }),
                    "[a-z]{65,96}".prop_map(Value::reference),
                    prop::collection::vec(arb_non_nan_f64(), 9..=12).prop_map(Value::vector),
                ],
            ];
            leaf.prop_recursive(2, 16, 4, |inner| {
                prop_oneof![
                    prop::collection::vec(inner.clone(), 0..4).prop_map(Value::array),
                    prop::collection::hash_map("[a-d]{1,2}", inner.clone(), 0..4)
                        .prop_map(Value::map),
                    (
                        prop_oneof!["[a-z]{0,8}", "[a-z]{65,72}"],
                        prop::collection::vec(inner.clone(), 0..3),
                        prop::collection::hash_map("[a-c]{1,2}", inner.clone(), 0..3),
                    )
                        .prop_map(|(name, args, options)| Value {
                            value_type: Some(ValueType::FunctionValue(Box::new(Function {
                                name,
                                args,
                                options,
                            }))),
                        }),
                    prop::collection::vec(
                        (
                            "[a-z]{1,6}",
                            prop::collection::vec(inner.clone(), 0..2),
                            prop::collection::hash_map("[a-c]{1,2}", inner.clone(), 0..2),
                        )
                            .prop_map(|(name, args, options)| Stage {
                                name,
                                args,
                                options,
                            }),
                        0..3
                    )
                    .prop_map(|stages| Value {
                        value_type: Some(ValueType::PipelineValue(Pipeline { stages })),
                    }),
                ]
            })
        }

        proptest! {
            #[test]
            fn proptest_value_total_order_and_eq_laws(
                a in arb_value(),
                b in arb_value(),
                c in arb_value(),
            ) {
                // Reflexivity
                prop_assert_eq!(a.cmp(&a), Ordering::Equal);
                prop_assert_eq!(&a, &a);
                prop_assert!(a.storage_eq(&a));

                // Antisymmetry & PartialEq coherence
                let ab = a.cmp(&b);
                let ba = b.cmp(&a);
                prop_assert_eq!(ab, ba.reverse());
                prop_assert_eq!(a == b, ab == Ordering::Equal);
                prop_assert_eq!(a.storage_eq(&b), b.storage_eq(&a));
                if a.storage_eq(&b) {
                    prop_assert_eq!(&a, &b);
                }

                // Transitivity across arbitrary triples (sort the triple to force x <= y <= z)
                let mut triple = [a, b, c];
                triple.sort();
                prop_assert!(triple[0] <= triple[1]);
                prop_assert!(triple[1] <= triple[2]);
                prop_assert!(triple[0] <= triple[2]);
            }

            #[test]
            fn proptest_numeric_add_saturates_and_sum_promotes_overflow(
                a in arb_i64(),
                b in arb_i64(),
            ) {
                let va = Value::integer(a);
                let vb = Value::integer(b);

                // Increment (`Add`) saturates integer overflow to i64::MIN / i64::MAX.
                let inc = va.clone() + vb.clone();
                prop_assert!(inc.storage_eq(&Value::integer(a.saturating_add(b))));

                // Non-numeric receiver on `Add` is overwritten by rhs.
                let overwritten = Value::string("not-a-number") + vb.clone();
                prop_assert!(overwritten.storage_eq(&vb));

                // Aggregation (`Sum`) accumulates integers in i128 and single-rounds final overflow.
                let seq = [
                    Value::null(),
                    va.clone(),
                    Value::string("skip"),
                    vb.clone(),
                    Value::map(HashMap::new()),
                ];
                let summed: Value = seq.clone().into_iter().sum();
                let checked = Value::try_checked_sum(seq);
                match a.checked_add(b) {
                    Some(exact) => {
                        prop_assert!(summed.storage_eq(&Value::integer(exact)));
                        prop_assert!(checked.is_some_and(|v| v.storage_eq(&Value::integer(exact))));
                    }
                    None => {
                        prop_assert!(summed.storage_eq(&Value::double(
                            (i128::from(a) + i128::from(b)) as f64
                        )));
                        prop_assert!(checked.is_none());
                    }
                }
            }

            #[test]
            fn proptest_fields_storage_eq_matches_reference_oracle(
                a in prop::collection::hash_map("[a-e]{1,2}", arb_fields_value(), 0..6),
                b in prop::collection::hash_map("[a-e]{1,2}", arb_fields_value(), 0..6),
                mutate_key in "[a-e]{1,2}",
                mutate_val in arb_fields_value(),
            ) {
                // Reflexivity & clone identity
                let a_clone = a.clone();
                prop_assert!(Value::fields_storage_eq(&a, &a));
                prop_assert!(Value::fields_storage_eq(&a, &a_clone));

                // Arbitrary pair parity + symmetry against independent recursive oracle
                let expected_ab = super::reference_fields_storage_eq(&a, &b);
                prop_assert_eq!(Value::fields_storage_eq(&a, &b), expected_ab);
                prop_assert_eq!(Value::fields_storage_eq(&b, &a), expected_ab);
                let map_a = Value::map(a.clone());
                let map_b = Value::map(b.clone());
                prop_assert_eq!(map_a.storage_eq(&map_b), expected_ab);
                let mut stack = Vec::new();
                prop_assert_eq!(map_a.storage_eq_with_stack(&map_b, &mut stack), expected_ab);

                // Single-field mutation parity + symmetry
                let mut mutated = a.clone();
                mutated.insert(mutate_key, mutate_val);
                let expected_mut = super::reference_fields_storage_eq(&a, &mutated);
                prop_assert_eq!(Value::fields_storage_eq(&a, &mutated), expected_mut);
                prop_assert_eq!(Value::fields_storage_eq(&mutated, &a), expected_mut);
            }
        }
    }
}
