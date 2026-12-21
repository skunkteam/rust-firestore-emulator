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

use std::{
    borrow::Borrow,
    cmp::Ordering,
    collections::{HashMap, HashSet, hash_set},
    fmt,
    hash::{Hash, Hasher},
    iter::FusedIterator,
    mem,
    ops::Index,
    slice,
    sync::Arc,
    vec,
};

use prost::{
    DecodeError, Message,
    bytes::{Buf, BufMut},
    encoding::{
        DecodeContext, WireType, encode_key, encode_varint, encoded_len_varint, key_len, message,
        skip_field, string,
    },
};
use serde::{
    Deserialize, Deserializer, Serialize, Serializer,
    de::{MapAccess, Visitor},
    ser::SerializeMap,
};

use crate::google::firestore::v1::{Value, value::ValueType};

const SMALL_LIMIT: usize = 32;
const LARGE_DEMOTE_THRESHOLD: usize = 16;
const DEDUP_MAX_DEPTH: usize = 64;

const MAP_ENTRY_KEY_TAG: u32 = 1;
const MAP_ENTRY_VALUE_TAG: u32 = 2;

/// Immutable copy-on-write field entry storing a Firestore field name and [`Value`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FieldEntry {
    key:   String,
    value: Value,
}

impl FieldEntry {
    /// Returns the field key name.
    pub fn key(&self) -> &str {
        &self.key
    }

    /// Returns the field [`Value`].
    pub fn value(&self) -> &Value {
        &self.value
    }
}

/// Wrapper around `Arc<FieldEntry>` keyed strictly by `entry.key` for zero-duplication
/// `HashSet` storage in [`FieldMapData::Large`].
#[derive(Clone, Debug)]
struct KeyedEntry(Arc<FieldEntry>);

impl Borrow<str> for KeyedEntry {
    fn borrow(&self) -> &str {
        &self.0.key
    }
}

impl Hash for KeyedEntry {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.0.key.hash(state);
    }
}

impl PartialEq for KeyedEntry {
    fn eq(&self, other: &Self) -> bool {
        self.0.key == other.0.key
    }
}

impl Eq for KeyedEntry {}

#[derive(Clone, Debug)]
enum FieldMapData {
    Small(Vec<Arc<FieldEntry>>),
    #[allow(clippy::box_collection)]
    Large(Box<HashSet<KeyedEntry>>),
}

impl FieldMapData {
    fn get_entry(&self, key: &str) -> Option<&Arc<FieldEntry>> {
        match self {
            Self::Small(vec) => vec
                .binary_search_by(|e| e.key.as_str().cmp(key))
                .ok()
                .map(|idx| &vec[idx]),
            Self::Large(set) => set.get(key).map(|ke| &ke.0),
        }
    }

    fn len(&self) -> usize {
        match self {
            Self::Small(vec) => vec.len(),
            Self::Large(set) => set.len(),
        }
    }
}

/// Copy-on-write Firestore field map sharing untouched [`FieldEntry`] handles across MVCC
/// versions and document reads.
///
/// # Iteration Order
///
/// Iteration order is tier-dependent: sorted lexicographically by key in the `Small` tier
/// (`<= 32` entries), and unspecified hash order in the `Large` tier (`> 32` entries, down to
/// `> 16` under demotion hysteresis). By contrast, [`Serialize`] always emits keys in sorted
/// order, and [`FieldMap::proto_encode`] follows iteration order (unsorted in `Large`).
///
/// # Recursion and Stack Safety
///
/// [`Drop`] and [`Value::storage_eq`] / [`Value::fields_storage_eq`] traverse nested containers
/// iteratively using explicit heap stacks. [`FieldMap::dedup_against`] stops recursing at depth
/// `64` (`DEDUP_MAX_DEPTH`), falling back to all-or-nothing iterative
/// [`Value::fields_storage_eq`]; `ArrayValue` entries are always compared all-or-nothing.
/// [`FieldMap::proto_merge_entry`] is bounded by `prost`'s `DecodeContext` recursion limit.
///
/// [`PartialEq`], [`FieldMap::cmp_semantic`], [`FieldMap::proto_encode`],
/// [`FieldMap::proto_encoded_len`], [`Serialize`], [`Deserialize`] (capped at `128` by default in
/// `serde_json`, unbounded for arbitrary deserializers), and [`fmt::Debug`] remain unboundedly
/// recursive under `[profile.release] panic = "abort"` (tracked as a follow-up alongside
/// write-depth caps).
#[derive(Clone, Default)]
pub struct FieldMap {
    inner: Option<Arc<FieldMapData>>,
}

impl fmt::Debug for FieldMap {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_map().entries(self.iter()).finish()
    }
}

#[cfg(target_pointer_width = "64")]
const _: () = {
    assert!(size_of::<FieldMap>() == 8);
    assert!(size_of::<FieldEntry>() == 64);
    assert!(size_of::<FieldMapData>() == 24);
};

struct ReinsertOnDrop<'a> {
    set:   &'a mut HashSet<KeyedEntry>,
    entry: Option<Arc<FieldEntry>>,
}

impl Drop for ReinsertOnDrop<'_> {
    fn drop(&mut self) {
        if let Some(entry) = self.entry.take() {
            drop(self.set.replace(KeyedEntry(entry)));
        }
    }
}

#[derive(Default)]
struct ProtoMapEntry {
    key:   String,
    value: Value,
}

impl Message for ProtoMapEntry {
    fn encode_raw(&self, buf: &mut impl BufMut) {
        encode_entry_fields(&self.key, &self.value, buf);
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
            MAP_ENTRY_VALUE_TAG => message::merge(wire_type, &mut self.value, buf, ctx),
            _ => skip_field(wire_type, tag, buf, ctx),
        }
    }

    fn encoded_len(&self) -> usize {
        entry_fields_encoded_len(&self.key, &self.value)
    }

    fn clear(&mut self) {
        self.key.clear();
        self.value.clear();
    }
}

// See `FieldMap::proto_encode` for the intentional `protoc` tag-2 (`0x12 0x00`) presence behavior.
fn encode_entry_fields(key: &String, value: &Value, buf: &mut impl BufMut) {
    if !key.is_empty() {
        string::encode(MAP_ENTRY_KEY_TAG, key, buf);
    }
    message::encode(MAP_ENTRY_VALUE_TAG, value, buf);
}

fn entry_fields_encoded_len(key: &String, value: &Value) -> usize {
    let key_bytes = if key.is_empty() {
        0
    } else {
        string::encoded_len(MAP_ENTRY_KEY_TAG, key)
    };
    key_bytes + message::encoded_len(MAP_ENTRY_VALUE_TAG, value)
}

fn unwrap_entry(entry: Arc<FieldEntry>) -> (String, Value) {
    Arc::try_unwrap(entry).map_or_else(
        |shared| (shared.key.clone(), shared.value.clone()),
        |owned| (owned.key, owned.value),
    )
}

fn push_if_container(val: Value, worklist: &mut Vec<Value>) {
    let is_container = match val.value_type.as_ref() {
        Some(ValueType::MapValue(m)) => m.as_fields().is_some_and(|f| !f.is_empty()),
        Some(ValueType::ArrayValue(a)) => !a.values.is_empty(),
        Some(ValueType::FunctionValue(f)) => !f.args.is_empty() || !f.options.is_empty(),
        Some(ValueType::PipelineValue(p)) => !p.stages.is_empty(),
        _ => false,
    };
    if is_container {
        worklist.push(val);
    }
}

fn drain_named_args_options(
    args: &mut Vec<Value>,
    options: &mut HashMap<String, Value>,
    worklist: &mut Vec<Value>,
) {
    for arg in args.drain(..) {
        push_if_container(arg, worklist);
    }
    for (_, v) in options.drain() {
        push_if_container(v, worklist);
    }
}

fn drain_field_map_data(data: FieldMapData, worklist: &mut Vec<Value>) {
    match data {
        FieldMapData::Small(vec) => {
            for entry_arc in vec {
                if let Ok(entry) = Arc::try_unwrap(entry_arc) {
                    push_if_container(entry.value, worklist);
                }
            }
        }
        FieldMapData::Large(set) => {
            for KeyedEntry(entry_arc) in *set {
                if let Ok(entry) = Arc::try_unwrap(entry_arc) {
                    push_if_container(entry.value, worklist);
                }
            }
        }
    }
}

impl Drop for FieldMap {
    fn drop(&mut self) {
        let Some(arc) = self.inner.take() else {
            return;
        };
        let Ok(data) = Arc::try_unwrap(arc) else {
            return;
        };
        let mut worklist = Vec::new();
        drain_field_map_data(data, &mut worklist);
        while let Some(mut val) = worklist.pop() {
            match val.value_type.take() {
                Some(ValueType::MapValue(mut map)) => {
                    if let Some(mut fields) = map.take_fields_inner()
                        && let Some(inner_arc) = fields.inner.take()
                        && let Ok(inner_data) = Arc::try_unwrap(inner_arc)
                    {
                        drain_field_map_data(inner_data, &mut worklist);
                    }
                }
                Some(ValueType::ArrayValue(mut arr)) => {
                    for elem in arr.values.drain(..) {
                        push_if_container(elem, &mut worklist);
                    }
                }
                Some(ValueType::FunctionValue(mut func)) => {
                    drain_named_args_options(&mut func.args, &mut func.options, &mut worklist);
                }
                Some(ValueType::PipelineValue(mut pipe)) => {
                    for mut stage in pipe.stages.drain(..) {
                        drain_named_args_options(
                            &mut stage.args,
                            &mut stage.options,
                            &mut worklist,
                        );
                    }
                }
                _ => {}
            }
        }
    }
}

impl FieldMap {
    /// Creates an empty [`FieldMap`].
    pub const fn new() -> Self {
        Self { inner: None }
    }

    /// Returns the number of entries in the map.
    pub fn len(&self) -> usize {
        self.debug_assert_invariants();
        self.inner.as_deref().map_or(0, FieldMapData::len)
    }

    /// Returns `true` if the map contains no entries.
    pub fn is_empty(&self) -> bool {
        self.debug_assert_invariants();
        self.inner.is_none()
    }

    /// Returns `true` if `self` and `other` share the exact same underlying map allocation (or are
    /// both empty).
    pub fn ptr_eq(&self, other: &Self) -> bool {
        match (&self.inner, &other.inner) {
            (None, None) => true,
            (Some(a), Some(b)) => Arc::ptr_eq(a, b),
            _ => false,
        }
    }

    /// Returns a reference to the value corresponding to `key`.
    pub fn get<Q: ?Sized + Borrow<str>>(&self, key: &Q) -> Option<&Value> {
        self.get_entry(key).map(|e| &e.value)
    }

    /// Returns a reference to the underlying shared [`FieldEntry`] handle for `key`.
    pub fn get_entry<Q: ?Sized + Borrow<str>>(&self, key: &Q) -> Option<&Arc<FieldEntry>> {
        self.debug_assert_invariants();
        self.inner.as_deref()?.get_entry(key.borrow())
    }

    /// Returns `true` if the map contains an entry for `key`.
    pub fn contains_key<Q: ?Sized + Borrow<str>>(&self, key: &Q) -> bool {
        self.get_entry(key).is_some()
    }

    /// Inserts a key-value pair into the map, returning the previous entry handle if `key` was
    /// already present.
    pub fn insert(&mut self, key: String, value: Value) -> Option<Arc<FieldEntry>> {
        self.insert_entry(Arc::new(FieldEntry { key, value }))
    }

    /// Inserts a shared [`FieldEntry`] handle into the map, acting as a zero-detach no-op if the
    /// exact same `Arc` pointer is already stored under the same key.
    pub fn insert_entry(&mut self, entry: Arc<FieldEntry>) -> Option<Arc<FieldEntry>> {
        self.debug_assert_invariants();
        let Some(arc) = self.inner.as_mut() else {
            self.inner = Some(Arc::new(FieldMapData::Small(vec![entry])));
            self.debug_assert_invariants();
            return None;
        };

        enum InsertPlan {
            Noop,
            ReplaceSmall(usize),
            InsertSmall(usize),
            PromoteToLarge,
            ReplaceOrInsertLarge,
        }

        let plan = match &**arc {
            FieldMapData::Small(vec) => {
                match vec.binary_search_by(|e| e.key.as_str().cmp(entry.key.as_str())) {
                    Ok(idx) if Arc::ptr_eq(&vec[idx], &entry) => InsertPlan::Noop,
                    Ok(idx) => InsertPlan::ReplaceSmall(idx),
                    Err(idx) if vec.len() < SMALL_LIMIT => InsertPlan::InsertSmall(idx),
                    Err(_) => InsertPlan::PromoteToLarge,
                }
            }
            FieldMapData::Large(set) => {
                if set
                    .get(entry.key.as_str())
                    .is_some_and(|existing| Arc::ptr_eq(&existing.0, &entry))
                {
                    InsertPlan::Noop
                } else {
                    InsertPlan::ReplaceOrInsertLarge
                }
            }
        };

        let result = match plan {
            InsertPlan::Noop => return Some(entry),
            InsertPlan::ReplaceSmall(idx) => {
                let FieldMapData::Small(vec_mut) = Arc::make_mut(arc) else {
                    unreachable!("inner remained Small");
                };
                Some(mem::replace(&mut vec_mut[idx], entry))
            }
            InsertPlan::InsertSmall(idx) => {
                if let Some(FieldMapData::Small(vec_mut)) = Arc::get_mut(arc) {
                    vec_mut.insert(idx, entry);
                } else {
                    let FieldMapData::Small(vec) = &**arc else {
                        unreachable!("inner remained Small");
                    };
                    let mut new_vec = Vec::with_capacity(vec.len() + 1);
                    new_vec.extend_from_slice(&vec[..idx]);
                    new_vec.push(entry);
                    new_vec.extend_from_slice(&vec[idx..]);
                    *arc = Arc::new(FieldMapData::Small(new_vec));
                }
                None
            }
            InsertPlan::PromoteToLarge => {
                let mut set = HashSet::with_capacity(SMALL_LIMIT + 1);
                if let Some(FieldMapData::Small(vec_mut)) = Arc::get_mut(arc) {
                    for e in mem::take(vec_mut) {
                        drop(set.replace(KeyedEntry(e)));
                    }
                } else {
                    let FieldMapData::Small(vec) = &**arc else {
                        unreachable!("inner remained Small");
                    };
                    for e in vec {
                        drop(set.replace(KeyedEntry(Arc::clone(e))));
                    }
                }
                drop(set.replace(KeyedEntry(entry)));
                *arc = Arc::new(FieldMapData::Large(Box::new(set)));
                None
            }
            InsertPlan::ReplaceOrInsertLarge => {
                let FieldMapData::Large(set_mut) = Arc::make_mut(arc) else {
                    unreachable!("inner remained Large");
                };
                set_mut.replace(KeyedEntry(entry)).map(|ke| ke.0)
            }
        };
        self.debug_assert_invariants();
        result
    }

    /// Removes `key` from the map and returns its entry handle without detaching if `key` is
    /// absent.
    pub fn remove_entry<Q: ?Sized + Borrow<str>>(&mut self, key: &Q) -> Option<Arc<FieldEntry>> {
        self.debug_assert_invariants();
        let key = key.borrow();
        let existing_len = {
            let data = self.inner.as_deref()?;
            data.get_entry(key)?;
            data.len()
        };

        if existing_len == 1 {
            let old = self.inner.take().expect("checked non-empty above");
            let removed = match Arc::try_unwrap(old) {
                Ok(FieldMapData::Small(mut vec)) => vec.pop().expect("len == 1"),
                Ok(FieldMapData::Large(_)) => unreachable!("Large always has > 16 entries"),
                Err(shared) => match &*shared {
                    FieldMapData::Small(vec) => Arc::clone(&vec[0]),
                    FieldMapData::Large(_) => unreachable!("Large always has > 16 entries"),
                },
            };
            self.debug_assert_invariants();
            return Some(removed);
        }

        let arc = self.inner.as_mut().expect("checked non-empty above");
        enum RemovePlan {
            Small(usize),
            LargeDemote,
            LargeKeep,
        }

        let plan = match &**arc {
            FieldMapData::Small(vec) => {
                let idx = vec
                    .binary_search_by(|e| e.key.as_str().cmp(key))
                    .expect("checked entry exists above");
                RemovePlan::Small(idx)
            }
            FieldMapData::Large(set) if set.len() - 1 <= LARGE_DEMOTE_THRESHOLD => {
                RemovePlan::LargeDemote
            }
            FieldMapData::Large(_) => RemovePlan::LargeKeep,
        };

        let removed = match plan {
            RemovePlan::Small(idx) => {
                if let Some(FieldMapData::Small(vec_mut)) = Arc::get_mut(arc) {
                    vec_mut.remove(idx)
                } else {
                    let FieldMapData::Small(vec) = &**arc else {
                        unreachable!("inner remained Small");
                    };
                    let removed = Arc::clone(&vec[idx]);
                    let mut new_vec = Vec::with_capacity(vec.len() - 1);
                    new_vec.extend_from_slice(&vec[..idx]);
                    new_vec.extend_from_slice(&vec[idx + 1..]);
                    *arc = Arc::new(FieldMapData::Small(new_vec));
                    removed
                }
            }
            RemovePlan::LargeDemote => {
                let (removed, mut vec) = if let Some(FieldMapData::Large(set_mut)) =
                    Arc::get_mut(arc)
                {
                    let removed = set_mut.take(key).expect("checked entry exists above").0;
                    let vec: Vec<Arc<FieldEntry>> = set_mut.drain().map(|ke| ke.0).collect();
                    (removed, vec)
                } else {
                    let FieldMapData::Large(set) = &**arc else {
                        unreachable!("inner remained Large");
                    };
                    let removed = Arc::clone(&set.get(key).expect("checked entry exists above").0);
                    let vec: Vec<Arc<FieldEntry>> = set
                        .iter()
                        .filter(|ke| ke.0.key != key)
                        .map(|ke| Arc::clone(&ke.0))
                        .collect();
                    (removed, vec)
                };
                vec.sort_unstable_by(|a, b| a.key.cmp(&b.key));
                *arc = Arc::new(FieldMapData::Small(vec));
                removed
            }
            RemovePlan::LargeKeep => {
                let FieldMapData::Large(set_mut) = Arc::make_mut(arc) else {
                    unreachable!("inner remained Large");
                };
                set_mut.take(key).expect("checked entry exists above").0
            }
        };
        self.debug_assert_invariants();
        Some(removed)
    }

    /// Removes `key` from the map and returns its owned [`Value`] without cloning the key string.
    pub fn remove_value<Q: ?Sized + Borrow<str>>(&mut self, key: &Q) -> Option<Value> {
        self.remove_entry(key).map(|entry| {
            Arc::try_unwrap(entry).map_or_else(|shared| shared.value.clone(), |owned| owned.value)
        })
    }

    /// Mutates the [`Value`] stored under `key` in place (detaching copy-on-write handles only if
    /// `key` exists) and preserves `Large` hash invariants across panic unwinds.
    pub fn with_value_mut<Q, R>(&mut self, key: &Q, f: impl FnOnce(&mut Value) -> R) -> Option<R>
    where
        Q: ?Sized + Borrow<str>,
    {
        self.debug_assert_invariants();
        let key_str = key.borrow();
        let small_idx = match self.inner.as_deref()? {
            FieldMapData::Small(vec) => {
                Some(vec.binary_search_by(|e| e.key.as_str().cmp(key_str)).ok()?)
            }
            FieldMapData::Large(set) => {
                if !set.contains(key_str) {
                    return None;
                }
                None
            }
        };

        let data = Arc::make_mut(self.inner.as_mut().expect("checked Some above"));
        let res = match (data, small_idx) {
            (FieldMapData::Small(vec), Some(idx)) => {
                let entry = Arc::make_mut(&mut vec[idx]);
                f(&mut entry.value)
            }
            (FieldMapData::Large(set), None) => {
                let keyed = set.take(key_str).expect("checked contains above");
                let mut guard = ReinsertOnDrop {
                    set,
                    entry: Some(keyed.0),
                };
                let entry = Arc::make_mut(guard.entry.as_mut().expect("entry initialized"));
                f(&mut entry.value)
            }
            _ => unreachable!("tier remained consistent across Arc::make_mut"),
        };
        self.debug_assert_invariants();
        Some(res)
    }

    /// Clears the map, releasing its backing storage iteratively.
    pub fn clear(&mut self) {
        drop(mem::take(self));
    }

    /// Visits all `(&String, &Value)` pairs in the map.
    ///
    /// See [`FieldMap`]'s `# Iteration Order` section for tier-dependent ordering semantics.
    pub fn iter(&self) -> Iter<'_> {
        Iter(self.iter_entries())
    }

    /// Visits all field keys in the map.
    ///
    /// See [`FieldMap`]'s `# Iteration Order` section for tier-dependent ordering semantics.
    pub fn keys(&self) -> Keys<'_> {
        Keys(self.iter_entries())
    }

    /// Visits all field values in the map.
    ///
    /// See [`FieldMap`]'s `# Iteration Order` section for tier-dependent ordering semantics.
    pub fn values(&self) -> Values<'_> {
        Values(self.iter_entries())
    }

    /// Visits all shared [`FieldEntry`] handles in the map.
    ///
    /// See [`FieldMap`]'s `# Iteration Order` section for tier-dependent ordering semantics.
    pub fn iter_entries(&self) -> EntryIter<'_> {
        self.debug_assert_invariants();
        let inner = match self.inner.as_deref() {
            None => EntryIterInner::Empty,
            Some(FieldMapData::Small(vec)) => EntryIterInner::Small(vec.iter()),
            Some(FieldMapData::Large(set)) => EntryIterInner::Large(set.iter()),
        };
        EntryIter(inner)
    }

    /// Compares two maps using Cloud Firestore's semantic key-sorted total order (`1 == 1.0`,
    /// `-0.0 == +0.0`, `NaN == NaN`).
    ///
    /// Note: comparison is unboundedly recursive on deeply nested maps under
    /// `[profile.release] panic = "abort"`; see [`FieldMap`]'s recursion and stack-safety notes.
    pub fn cmp_semantic(&self, other: &Self) -> Ordering {
        self.debug_assert_invariants();
        other.debug_assert_invariants();
        if self.ptr_eq(other) {
            return Ordering::Equal;
        }
        match (&self.inner, &other.inner) {
            (None, None) => Ordering::Equal,
            (None, Some(_)) => Ordering::Less,
            (Some(_), None) => Ordering::Greater,
            (Some(a), Some(b)) => match (&**a, &**b) {
                (FieldMapData::Small(va), FieldMapData::Small(vb)) => {
                    cmp_sorted_entries(va.iter(), vb.iter())
                }
                (FieldMapData::Small(va), FieldMapData::Large(sb)) => {
                    let sb_sorted = sorted_large_refs(sb);
                    cmp_sorted_entries(va.iter(), sb_sorted.into_iter())
                }
                (FieldMapData::Large(sa), FieldMapData::Small(vb)) => {
                    let sa_sorted = sorted_large_refs(sa);
                    cmp_sorted_entries(sa_sorted.into_iter(), vb.iter())
                }
                (FieldMapData::Large(sa), FieldMapData::Large(sb)) => {
                    let sa_sorted = sorted_large_refs(sa);
                    let sb_sorted = sorted_large_refs(sb);
                    cmp_sorted_entries(sa_sorted.into_iter(), sb_sorted.into_iter())
                }
            },
        }
    }

    /// Deduplicates `self` in place against `prev` using bit-exact storage equality (`1 != 1.0`,
    /// `-0.0 != +0.0`, `NaN` bit patterns), sharing identical entries and nested maps from `prev`.
    /// Returns `true` if the entire map matches `prev` bit-for-bit.
    ///
    /// Stops recursing at depth `64` (`DEDUP_MAX_DEPTH`), falling back to all-or-nothing iterative
    /// [`Value::fields_storage_eq`]; `ArrayValue` entries are always compared all-or-nothing.
    pub fn dedup_against(&mut self, prev: &Self) -> bool {
        let res = self.dedup_against_depth(prev, 0);
        self.debug_assert_invariants();
        res
    }

    pub(crate) fn dedup_against_depth(&mut self, prev: &Self, depth: usize) -> bool {
        self.debug_assert_invariants();
        prev.debug_assert_invariants();
        if self.ptr_eq(prev) {
            return true;
        }
        if self.is_empty() || prev.is_empty() {
            return false;
        }
        let is_unique = self
            .inner
            .as_mut()
            .is_some_and(|arc| Arc::get_mut(arc).is_some());
        if depth >= DEDUP_MAX_DEPTH || !is_unique {
            if Value::fields_storage_eq(self, prev) {
                self.inner = prev.inner.clone();
                return true;
            }
            return false;
        }

        let cur_len = self.len();
        let prev_len = prev.len();
        let cur_data = Arc::get_mut(self.inner.as_mut().expect("checked non-empty"))
            .expect("checked unique above");
        let prev_data = &**prev.inner.as_ref().expect("checked non-empty");

        let all_equal = match (cur_data, prev_data) {
            (FieldMapData::Small(cur_vec), FieldMapData::Small(prev_vec)) => {
                dedup_small_vs_small(cur_vec, prev_vec, depth)
            }
            (FieldMapData::Small(cur_vec), FieldMapData::Large(prev_set)) => {
                let mut eq = cur_vec.len() == prev_set.len();
                for cur_e in cur_vec.iter_mut() {
                    match prev_set.get(cur_e.key.as_str()) {
                        Some(prev_ke) => {
                            if !dedup_entry(cur_e, &prev_ke.0, depth) {
                                eq = false;
                            }
                        }
                        None => eq = false,
                    }
                }
                eq
            }
            (FieldMapData::Large(cur_set), prev_data) => {
                let mut eq = cur_set.len() == prev_len;
                let mut replace_with_prev: Vec<&Arc<FieldEntry>> = Vec::new();
                let mut nested_maps: Vec<&Arc<FieldEntry>> = Vec::new();
                for KeyedEntry(cur_e) in cur_set.iter() {
                    let Some(prev_e) = prev_data.get_entry(&cur_e.key) else {
                        eq = false;
                        continue;
                    };
                    if Arc::ptr_eq(cur_e, prev_e) {
                        continue;
                    }
                    if let (Some(cf), Some(pf)) = (cur_e.value.as_map(), prev_e.value.as_map()) {
                        if cf.ptr_eq(pf) {
                            replace_with_prev.push(prev_e);
                        } else if Arc::strong_count(cur_e) == 1 {
                            nested_maps.push(prev_e);
                        } else if cur_e.value.storage_eq(&prev_e.value) {
                            replace_with_prev.push(prev_e);
                        } else {
                            eq = false;
                        }
                    } else if cur_e.value.storage_eq(&prev_e.value) {
                        replace_with_prev.push(prev_e);
                    } else {
                        eq = false;
                    }
                }
                for prev_e in nested_maps {
                    let taken = cur_set
                        .take(prev_e.key.as_str())
                        .expect("key came from cur_set");
                    let mut guard = ReinsertOnDrop {
                        set:   cur_set,
                        entry: Some(taken.0),
                    };
                    let cur_ref = guard.entry.as_mut().expect("entry populated");
                    if !dedup_entry(cur_ref, prev_e, depth) {
                        eq = false;
                    }
                }
                // Skip `HashSet::replace` when `eq` stayed true: `self.inner = prev.inner.clone()`
                // immediately replaces the entire `Large` map below.
                if !eq {
                    for prev_e in replace_with_prev {
                        drop(cur_set.replace(KeyedEntry(Arc::clone(prev_e))));
                    }
                }
                eq
            }
        };

        if all_equal && cur_len == prev_len {
            self.inner = prev.inner.clone();
            true
        } else {
            false
        }
    }

    /// Encodes all map entries under protobuf field `tag` in iteration order (sorted in `Small`,
    /// unspecified hash order in `Large`).
    ///
    /// Valid Firestore `Value`s (`value_type: Some(_)`) match `prost-derive` byte-for-byte. For
    /// invalid empty `Value { value_type: None }`, this intentionally emits tag 2 with length 0
    /// (`0x12 0x00`), matching `protoc` message-presence semantics rather than
    /// `prost::encoding::hash_map::encode_with_default`'s omission (both decode identically).
    #[doc(hidden)]
    pub fn proto_encode(&self, tag: u32, buf: &mut impl BufMut) {
        for entry in self.iter_entries() {
            let entry_len = entry_fields_encoded_len(&entry.key, &entry.value);
            encode_key(tag, WireType::LengthDelimited, buf);
            encode_varint(entry_len as u64, buf);
            encode_entry_fields(&entry.key, &entry.value, buf);
        }
    }

    /// Computes the encoded protobuf byte length of all entries under field `tag`.
    #[doc(hidden)]
    pub fn proto_encoded_len(&self, tag: u32) -> usize {
        self.iter_entries()
            .map(|entry| {
                let entry_len = entry_fields_encoded_len(&entry.key, &entry.value);
                key_len(tag) + encoded_len_varint(entry_len as u64) + entry_len
            })
            .sum()
    }

    /// Merges one protobuf map-entry message from `buf` into `self` with last-wins key semantics.
    #[doc(hidden)]
    pub fn proto_merge_entry(
        &mut self,
        wire_type: WireType,
        buf: &mut impl Buf,
        ctx: DecodeContext,
    ) -> Result<(), DecodeError> {
        let mut entry = ProtoMapEntry::default();
        message::merge(wire_type, &mut entry, buf, ctx)?;
        self.insert(entry.key, entry.value);
        Ok(())
    }

    #[inline(always)]
    fn debug_assert_invariants(&self) {
        #[cfg(debug_assertions)]
        debug_assert!(self.check_invariants());
    }

    #[cfg(debug_assertions)]
    fn check_invariants(&self) -> bool {
        match self.inner.as_deref() {
            None => true,
            Some(FieldMapData::Small(vec)) => {
                !vec.is_empty()
                    && vec.len() <= SMALL_LIMIT
                    && vec.windows(2).all(|w| w[0].key < w[1].key)
            }
            Some(FieldMapData::Large(set)) => set.len() > LARGE_DEMOTE_THRESHOLD,
        }
    }
}

fn sorted_large_refs(set: &HashSet<KeyedEntry>) -> Vec<&Arc<FieldEntry>> {
    let mut refs: Vec<&Arc<FieldEntry>> = set.iter().map(|ke| &ke.0).collect();
    refs.sort_unstable_by(|a, b| a.key.cmp(&b.key));
    refs
}

fn cmp_sorted_entries<'a>(
    mut a: impl Iterator<Item = &'a Arc<FieldEntry>>,
    mut b: impl Iterator<Item = &'a Arc<FieldEntry>>,
) -> Ordering {
    loop {
        match (a.next(), b.next()) {
            (None, None) => return Ordering::Equal,
            (None, Some(_)) => return Ordering::Less,
            (Some(_), None) => return Ordering::Greater,
            (Some(ea), Some(eb)) => {
                if Arc::ptr_eq(ea, eb) {
                    continue;
                }
                let ord = ea.key.cmp(&eb.key).then_with(|| ea.value.cmp(&eb.value));
                if ord != Ordering::Equal {
                    return ord;
                }
            }
        }
    }
}

fn dedup_small_vs_small(
    cur_vec: &mut [Arc<FieldEntry>],
    prev_vec: &[Arc<FieldEntry>],
    depth: usize,
) -> bool {
    let mut all_equal = cur_vec.len() == prev_vec.len();
    let mut i = 0;
    let mut j = 0;
    while i < cur_vec.len() && j < prev_vec.len() {
        match cur_vec[i].key.cmp(&prev_vec[j].key) {
            Ordering::Less => {
                all_equal = false;
                i += 1;
            }
            Ordering::Greater => {
                all_equal = false;
                j += 1;
            }
            Ordering::Equal => {
                if !dedup_entry(&mut cur_vec[i], &prev_vec[j], depth) {
                    all_equal = false;
                }
                i += 1;
                j += 1;
            }
        }
    }
    all_equal
}

fn dedup_entry(cur_e: &mut Arc<FieldEntry>, prev_e: &Arc<FieldEntry>, depth: usize) -> bool {
    if Arc::ptr_eq(cur_e, prev_e) {
        return true;
    }
    let is_both_fields = matches!(
        (&cur_e.value.value_type, &prev_e.value.value_type),
        (Some(ValueType::MapValue(c)), Some(ValueType::MapValue(p)))
            if !c.is_vector() && !p.is_vector()
    );
    if is_both_fields && let Some(cur_entry_mut) = Arc::get_mut(cur_e) {
        let (Some(ValueType::MapValue(cur_map)), Some(ValueType::MapValue(prev_map))) = (
            &mut cur_entry_mut.value.value_type,
            &prev_e.value.value_type,
        ) else {
            unreachable!("checked MapValue::Fields above");
        };
        if cur_map.dedup_fields_against(prev_map, depth + 1) {
            *cur_e = Arc::clone(prev_e);
            return true;
        }
        return false;
    }
    if cur_e.value.storage_eq(&prev_e.value) {
        *cur_e = Arc::clone(prev_e);
        return true;
    }
    false
}

impl<Q: ?Sized + Borrow<str>> Index<&Q> for FieldMap {
    type Output = Value;

    #[track_caller]
    fn index(&self, key: &Q) -> &Self::Output {
        self.get(key).expect("no entry found for key")
    }
}

impl PartialEq for FieldMap {
    fn eq(&self, other: &Self) -> bool {
        self.debug_assert_invariants();
        other.debug_assert_invariants();
        if self.ptr_eq(other) {
            return true;
        }
        if self.len() != other.len() {
            return false;
        }
        let (Some(a), Some(b)) = (&self.inner, &other.inner) else {
            return false;
        };
        match (&**a, &**b) {
            (FieldMapData::Small(va), FieldMapData::Small(vb)) => va
                .iter()
                .zip(vb.iter())
                .all(|(ea, eb)| Arc::ptr_eq(ea, eb) || (ea.key == eb.key && ea.value == eb.value)),
            (FieldMapData::Small(va), FieldMapData::Large(sb)) => va.iter().all(|ea| {
                sb.get(ea.key.as_str())
                    .is_some_and(|eb| Arc::ptr_eq(ea, &eb.0) || ea.value == eb.0.value)
            }),
            (FieldMapData::Large(sa), FieldMapData::Small(vb)) => vb.iter().all(|eb| {
                sa.get(eb.key.as_str())
                    .is_some_and(|ea| Arc::ptr_eq(&ea.0, eb) || ea.0.value == eb.value)
            }),
            (FieldMapData::Large(sa), FieldMapData::Large(sb)) => sa.iter().all(|ea| {
                sb.get(ea.0.key.as_str())
                    .is_some_and(|eb| Arc::ptr_eq(&ea.0, &eb.0) || ea.0.value == eb.0.value)
            }),
        }
    }
}

impl Eq for FieldMap {}

impl From<HashMap<String, Value>> for FieldMap {
    fn from(map: HashMap<String, Value>) -> Self {
        if map.is_empty() {
            return Self::new();
        }
        if map.len() <= SMALL_LIMIT {
            let mut entries: Vec<Arc<FieldEntry>> = map
                .into_iter()
                .map(|(key, value)| Arc::new(FieldEntry { key, value }))
                .collect();
            entries.sort_unstable_by(|a, b| a.key.cmp(&b.key));
            return Self {
                inner: Some(Arc::new(FieldMapData::Small(entries))),
            };
        }
        let mut set = HashSet::with_capacity(map.len());
        for (key, value) in map {
            drop(set.replace(KeyedEntry(Arc::new(FieldEntry { key, value }))));
        }
        Self {
            inner: Some(Arc::new(FieldMapData::Large(Box::new(set)))),
        }
    }
}

impl<const N: usize> From<[(String, Value); N]> for FieldMap {
    fn from(entries: [(String, Value); N]) -> Self {
        entries.into_iter().collect()
    }
}

impl FromIterator<(String, Value)> for FieldMap {
    fn from_iter<T: IntoIterator<Item = (String, Value)>>(iter: T) -> Self {
        let mut map = Self::new();
        map.extend(iter);
        map
    }
}

impl Extend<(String, Value)> for FieldMap {
    fn extend<T: IntoIterator<Item = (String, Value)>>(&mut self, iter: T) {
        for (key, value) in iter {
            self.insert(key, value);
        }
    }
}

impl Serialize for FieldMap {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        self.debug_assert_invariants();
        match self.inner.as_deref() {
            None => serializer.serialize_map(Some(0))?.end(),
            Some(FieldMapData::Small(vec)) => {
                let mut map = serializer.serialize_map(Some(vec.len()))?;
                for entry in vec {
                    map.serialize_entry(&entry.key, &entry.value)?;
                }
                map.end()
            }
            Some(FieldMapData::Large(set)) => {
                let refs = sorted_large_refs(set);
                let mut map = serializer.serialize_map(Some(refs.len()))?;
                for entry in refs {
                    map.serialize_entry(&entry.key, &entry.value)?;
                }
                map.end()
            }
        }
    }
}

impl<'de> Deserialize<'de> for FieldMap {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct FieldMapVisitor;

        impl<'de> Visitor<'de> for FieldMapVisitor {
            type Value = FieldMap;

            fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
                formatter.write_str("a map")
            }

            fn visit_map<A: MapAccess<'de>>(self, mut access: A) -> Result<Self::Value, A::Error> {
                let mut map = FieldMap::new();
                while let Some((key, value)) = access.next_entry::<String, Value>()? {
                    map.insert(key, value);
                }
                Ok(map)
            }
        }

        deserializer.deserialize_map(FieldMapVisitor)
    }
}

#[derive(Clone, Debug)]
enum EntryIterInner<'a> {
    Empty,
    Small(slice::Iter<'a, Arc<FieldEntry>>),
    Large(hash_set::Iter<'a, KeyedEntry>),
}

/// Iterator over shared [`FieldEntry`] references in a [`FieldMap`].
///
/// See [`FieldMap`]'s `# Iteration Order` section for ordering semantics.
#[derive(Clone, Debug)]
pub struct EntryIter<'a>(EntryIterInner<'a>);

impl<'a> Iterator for EntryIter<'a> {
    type Item = &'a Arc<FieldEntry>;

    fn next(&mut self) -> Option<Self::Item> {
        match &mut self.0 {
            EntryIterInner::Empty => None,
            EntryIterInner::Small(it) => it.next(),
            EntryIterInner::Large(it) => it.next().map(|ke| &ke.0),
        }
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        match &self.0 {
            EntryIterInner::Empty => (0, Some(0)),
            EntryIterInner::Small(it) => it.size_hint(),
            EntryIterInner::Large(it) => it.size_hint(),
        }
    }
}

impl ExactSizeIterator for EntryIter<'_> {}
impl FusedIterator for EntryIter<'_> {}

/// Iterator over `(&String, &Value)` references in a [`FieldMap`].
///
/// See [`FieldMap`]'s `# Iteration Order` section for ordering semantics.
#[derive(Clone, Debug)]
pub struct Iter<'a>(EntryIter<'a>);

impl<'a> Iterator for Iter<'a> {
    type Item = (&'a String, &'a Value);

    fn next(&mut self) -> Option<Self::Item> {
        self.0.next().map(|e| (&e.key, &e.value))
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        self.0.size_hint()
    }
}

impl ExactSizeIterator for Iter<'_> {}
impl FusedIterator for Iter<'_> {}

/// Iterator over `&String` keys in a [`FieldMap`].
///
/// See [`FieldMap`]'s `# Iteration Order` section for ordering semantics.
#[derive(Clone, Debug)]
pub struct Keys<'a>(EntryIter<'a>);

impl<'a> Iterator for Keys<'a> {
    type Item = &'a String;

    fn next(&mut self) -> Option<Self::Item> {
        self.0.next().map(|e| &e.key)
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        self.0.size_hint()
    }
}

impl ExactSizeIterator for Keys<'_> {}
impl FusedIterator for Keys<'_> {}

/// Iterator over `&Value` references in a [`FieldMap`].
///
/// See [`FieldMap`]'s `# Iteration Order` section for ordering semantics.
#[derive(Clone, Debug)]
pub struct Values<'a>(EntryIter<'a>);

impl<'a> Iterator for Values<'a> {
    type Item = &'a Value;

    fn next(&mut self) -> Option<Self::Item> {
        self.0.next().map(|e| &e.value)
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        self.0.size_hint()
    }
}

impl ExactSizeIterator for Values<'_> {}
impl FusedIterator for Values<'_> {}

#[derive(Debug)]
enum IntoIterInner {
    Empty,
    Small(vec::IntoIter<Arc<FieldEntry>>),
    Large(hash_set::IntoIter<KeyedEntry>),
}

/// Owning iterator over `(String, Value)` pairs moved or cloned out of a [`FieldMap`].
///
/// See [`FieldMap`]'s `# Iteration Order` section for ordering semantics.
#[derive(Debug)]
pub struct IntoIter(IntoIterInner);

impl Iterator for IntoIter {
    type Item = (String, Value);

    fn next(&mut self) -> Option<Self::Item> {
        let entry = match &mut self.0 {
            IntoIterInner::Empty => return None,
            IntoIterInner::Small(it) => it.next()?,
            IntoIterInner::Large(it) => it.next()?.0,
        };
        Some(unwrap_entry(entry))
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        match &self.0 {
            IntoIterInner::Empty => (0, Some(0)),
            IntoIterInner::Small(it) => it.size_hint(),
            IntoIterInner::Large(it) => it.size_hint(),
        }
    }
}

impl ExactSizeIterator for IntoIter {}
impl FusedIterator for IntoIter {}

impl<'a> IntoIterator for &'a FieldMap {
    type Item = (&'a String, &'a Value);
    type IntoIter = Iter<'a>;

    fn into_iter(self) -> Self::IntoIter {
        self.iter()
    }
}

impl IntoIterator for FieldMap {
    type Item = (String, Value);
    type IntoIter = IntoIter;

    fn into_iter(mut self) -> Self::IntoIter {
        let Some(arc) = self.inner.take() else {
            return IntoIter(IntoIterInner::Empty);
        };
        match Arc::try_unwrap(arc) {
            Ok(FieldMapData::Small(vec)) => IntoIter(IntoIterInner::Small(vec.into_iter())),
            Ok(FieldMapData::Large(set)) => IntoIter(IntoIterInner::Large(set.into_iter())),
            Err(shared) => {
                let entries: Vec<Arc<FieldEntry>> = match &*shared {
                    FieldMapData::Small(vec) => vec.clone(),
                    FieldMapData::Large(set) => set.iter().map(|ke| Arc::clone(&ke.0)).collect(),
                };
                IntoIter(IntoIterInner::Small(entries.into_iter()))
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use std::{
        collections::BTreeMap,
        panic::{AssertUnwindSafe, catch_unwind},
        thread,
    };

    use googletest::prelude::*;

    use super::*;
    use crate::google::firestore::v1::{Function, Pipeline, pipeline::Stage};

    fn make_small_or_large(n: usize, offset: i64) -> FieldMap {
        let mut map = FieldMap::new();
        for i in 0..n {
            map.insert(format!("k_{i:03}"), Value::integer(i as i64 + offset));
        }
        map
    }

    fn force_large_map(n: usize, offset: i64) -> FieldMap {
        assert!(n > LARGE_DEMOTE_THRESHOLD);
        let mut map = make_small_or_large(SMALL_LIMIT + 1, offset);
        for i in n..(SMALL_LIMIT + 1) {
            map.remove_entry(&format!("k_{i:03}"));
        }
        assert!(matches!(map.inner.as_deref(), Some(FieldMapData::Large(_))));
        map
    }

    fn make_deep_pure_map(levels: usize, leaf: Value) -> FieldMap {
        let mut cur = FieldMap::from([("leaf".to_string(), leaf)]);
        for _ in 1..levels {
            cur = FieldMap::from([("next".to_string(), Value::map(cur))]);
        }
        cur
    }

    fn make_deep_alternating_map_array(levels: usize, leaf: Value) -> FieldMap {
        let mut cur = FieldMap::from([("leaf".to_string(), leaf)]);
        for _ in 1..levels {
            let arr = Value::array(vec![Value::map(cur)]);
            cur = FieldMap::from([("arr".to_string(), arr)]);
        }
        cur
    }

    fn wrap_next_levels(levels: usize, inner: FieldMap) -> FieldMap {
        let mut cur = inner;
        for _ in 0..levels {
            cur = FieldMap::from([("next".to_string(), Value::map(cur))]);
        }
        cur
    }

    fn descend_next(mut map: &FieldMap, hops: usize) -> &FieldMap {
        for _ in 0..hops {
            map = map["next"].as_map().unwrap();
        }
        map
    }

    #[gtest]
    fn empty_canonical_state_and_constructors() {
        const EMPTY: FieldMap = FieldMap::new();
        expect_true!(EMPTY.is_empty());
        expect_eq!(EMPTY.len(), 0);
        expect_true!(EMPTY.inner.is_none());
        expect_true!(EMPTY.ptr_eq(&FieldMap::default()));

        let from_hm_empty = FieldMap::from(HashMap::new());
        expect_true!(from_hm_empty.is_empty());
        expect_true!(from_hm_empty.ptr_eq(&EMPTY));

        let from_arr_empty = FieldMap::from([]);
        expect_true!(from_arr_empty.is_empty());
        expect_true!(from_arr_empty.ptr_eq(&EMPTY));

        // Duplicate keys in array literal / iterator follow last-wins semantics.
        let dup_arr = FieldMap::from([
            ("a".to_string(), Value::integer(1)),
            ("b".to_string(), Value::string("first")),
            ("a".to_string(), Value::double(1.0)),
        ]);
        expect_eq!(dup_arr.len(), 2);
        expect_true!(dup_arr["a"].storage_eq(&Value::double(1.0)));

        // Extending an empty shared map with an empty iterator does not detach.
        let mut shared_empty = EMPTY.clone();
        shared_empty.extend(std::iter::empty());
        expect_true!(shared_empty.ptr_eq(&EMPTY));

        // Removing the sole entry returns to canonical None.
        let mut single = FieldMap::from([("only".to_string(), Value::integer(7))]);
        expect_eq!(single.remove_value("only"), Some(Value::integer(7)));
        expect_true!(single.inner.is_none());
        expect_true!(single.ptr_eq(&EMPTY));

        // Removing sole entry from a shared map leaves the sibling untouched.
        let shared_a = FieldMap::from([("only".to_string(), Value::integer(9))]);
        let mut shared_b = shared_a.clone();
        expect_true!(shared_a.ptr_eq(&shared_b));
        expect_eq!(
            shared_b.remove_entry("only").map(|e| e.value().clone()),
            Some(Value::integer(9))
        );
        expect_true!(shared_b.is_empty());
        expect_eq!(shared_a.len(), 1);
        expect_eq!(shared_a.get("only"), Some(&Value::integer(9)));
    }

    #[gtest]
    fn small_large_promotion_and_hysteresis_demotion() {
        let mut map = FieldMap::new();
        for i in 0..SMALL_LIMIT {
            expect_that!(
                map.insert(format!("k_{i:02}"), Value::integer(i as i64)),
                none()
            );
        }
        expect_eq!(map.len(), SMALL_LIMIT);
        expect_true!(matches!(map.inner.as_deref(), Some(FieldMapData::Small(_))));

        // Overwriting an existing key at Small limit stays in Small.
        expect_true!(
            map.insert("k_00".to_string(), Value::integer(999))
                .is_some()
        );
        expect_eq!(map.len(), SMALL_LIMIT);
        expect_true!(matches!(map.inner.as_deref(), Some(FieldMapData::Small(_))));

        // 33rd unique key promotes to Large.
        expect_that!(map.insert("k_32".to_string(), Value::integer(32)), none());
        expect_eq!(map.len(), SMALL_LIMIT + 1);
        expect_true!(matches!(map.inner.as_deref(), Some(FieldMapData::Large(_))));

        // Removing down to 17 keeps Large (hysteresis).
        for i in (LARGE_DEMOTE_THRESHOLD + 1)..=(SMALL_LIMIT) {
            expect_true!(map.remove_value(&format!("k_{i:02}")).is_some());
        }
        expect_eq!(map.len(), LARGE_DEMOTE_THRESHOLD + 1);
        expect_true!(matches!(map.inner.as_deref(), Some(FieldMapData::Large(_))));

        // Shared clone demotion at 17 -> 16 leaves original Large and demotes clone to Small.
        let shared_orig = map.clone();
        expect_true!(map.remove_entry("k_16").is_some());
        expect_eq!(map.len(), LARGE_DEMOTE_THRESHOLD);
        expect_true!(matches!(map.inner.as_deref(), Some(FieldMapData::Small(_))));
        expect_eq!(shared_orig.len(), LARGE_DEMOTE_THRESHOLD + 1);
        expect_true!(matches!(
            shared_orig.inner.as_deref(),
            Some(FieldMapData::Large(_))
        ));

        // Unique owner demotion at 17 -> 16 also demotes to Small.
        let mut unique_large = force_large_map(LARGE_DEMOTE_THRESHOLD + 1, 0);
        expect_true!(unique_large.remove_value("k_016").is_some());
        expect_eq!(unique_large.len(), LARGE_DEMOTE_THRESHOLD);
        expect_true!(matches!(
            unique_large.inner.as_deref(),
            Some(FieldMapData::Small(_))
        ));

        // Shared promotion at 32 -> 33 leaves original Small and promotes clone to Large.
        let small_32 = make_small_or_large(SMALL_LIMIT, 0);
        let mut clone_33 = small_32.clone();
        clone_33.insert("extra".to_string(), Value::integer(1));
        expect_true!(matches!(
            small_32.inner.as_deref(),
            Some(FieldMapData::Small(_))
        ));
        expect_true!(matches!(
            clone_33.inner.as_deref(),
            Some(FieldMapData::Large(_))
        ));

        // Large overwrite returns previous entry and preserves len > 32.
        let old_large = clone_33
            .insert("extra".to_string(), Value::integer(2))
            .unwrap();
        expect_eq!(old_large.value(), &Value::integer(1));
        expect_eq!(clone_33.get("extra"), Some(&Value::integer(2)));
        expect_eq!(clone_33.len(), SMALL_LIMIT + 1);
    }

    #[gtest]
    fn zero_detach_invariants_and_remove_value_behavior() {
        for base in [make_small_or_large(4, 0), make_small_or_large(40, 0)] {
            let mut copy = base.clone();
            expect_true!(copy.ptr_eq(&base));

            expect_that!(copy.remove_entry("missing"), none());
            expect_true!(copy.ptr_eq(&base));

            expect_that!(copy.remove_value("missing"), none());
            expect_true!(copy.ptr_eq(&base));

            expect_that!(copy.with_value_mut("missing", |_| 1), none());
            expect_true!(copy.ptr_eq(&base));

            let existing_entry = Arc::clone(base.get_entry("k_001").unwrap());
            let prev = copy.insert_entry(Arc::clone(&existing_entry)).unwrap();
            expect_true!(Arc::ptr_eq(&prev, &existing_entry));
            expect_true!(copy.ptr_eq(&base));
        }

        // Removing an entry from a shared Small/Large map leaves sibling intact and other entries
        // pointer-shared.
        let base_small = make_small_or_large(4, 0);
        let mut mut_small = base_small.clone();
        expect_eq!(mut_small.remove_value("k_001"), Some(Value::integer(1)));
        expect_false!(mut_small.ptr_eq(&base_small));
        expect_eq!(base_small.len(), 4);
        expect_eq!(mut_small.len(), 3);
        expect_true!(Arc::ptr_eq(
            mut_small.get_entry("k_000").unwrap(),
            base_small.get_entry("k_000").unwrap()
        ));

        // Unique owner remove_value unwraps owned Value when entry is unshared.
        let mut unique = make_small_or_large(3, 10);
        expect_eq!(unique.remove_value("k_001"), Some(Value::integer(11)));
        expect_eq!(unique.len(), 2);

        // Removing shared entry via remove_value clones Value without mutating sibling.
        let shared_holder = make_small_or_large(3, 10);
        let mut shared_remover = shared_holder.clone();
        expect_eq!(
            shared_remover.remove_value("k_001"),
            Some(Value::integer(11))
        );
        expect_eq!(shared_holder.get("k_001"), Some(&Value::integer(11)));
        expect_eq!(shared_remover.get("k_001"), None);

        // insert_entry with distinct Arc on same key detaches and replaces in both Small & Large.
        for base in [make_small_or_large(3, 0), make_small_or_large(40, 0)] {
            let mut copy = base.clone();
            let replacement = Arc::new(FieldEntry {
                key:   "k_001".to_string(),
                value: Value::integer(777),
            });
            let old = copy.insert_entry(Arc::clone(&replacement)).unwrap();
            expect_eq!(old.value(), &Value::integer(1));
            expect_false!(copy.ptr_eq(&base));
            expect_eq!(copy.get("k_001"), Some(&Value::integer(777)));
            expect_eq!(base.get("k_001"), Some(&Value::integer(1)));
        }
    }

    #[gtest]
    fn large_with_value_mut_reinserts_on_panic_unwind() {
        let base = make_small_or_large(40, 0);
        let mut map = base.clone();

        let result = catch_unwind(AssertUnwindSafe(|| {
            map.with_value_mut("k_015", |val| {
                *val = Value::integer(9_999);
                panic!("simulated transform panic");
            });
        }));
        expect_true!(result.is_err());
        expect_eq!(map.len(), 40);
        expect_eq!(map.get("k_015"), Some(&Value::integer(9_999)));
        expect_eq!(base.get("k_015"), Some(&Value::integer(15)));
        for i in 0..40 {
            if i != 15 {
                expect_true!(Arc::ptr_eq(
                    map.get_entry(&format!("k_{i:03}")).unwrap(),
                    base.get_entry(&format!("k_{i:03}")).unwrap()
                ));
            }
        }
    }

    #[gtest]
    fn accessors_index_iterators_and_debug() {
        let empty = FieldMap::new();
        expect_eq!(empty.iter().len(), 0);
        expect_eq!(empty.keys().len(), 0);
        expect_eq!(empty.values().len(), 0);
        expect_eq!(empty.iter_entries().len(), 0);
        expect_eq!(empty.clone().into_iter().len(), 0);
        let _dbg = format!(
            "{:?} {:?} {:?} {:?} {:?} {:?}",
            empty,
            empty.iter(),
            empty.keys(),
            empty.values(),
            empty.iter_entries(),
            empty.clone().into_iter()
        );

        let small = make_small_or_large(5, 100);
        expect_true!(small.contains_key("k_002"));
        expect_false!(small.contains_key("nope"));
        expect_eq!(small["k_002"], Value::integer(102));
        expect_eq!(small.get_entry("k_002").unwrap().key(), "k_002");
        expect_eq!(small.keys().count(), 5);
        expect_eq!(small.values().count(), 5);
        expect_eq!((&small).into_iter().count(), 5);

        // Shared IntoIterator and partial iteration + drop.
        let large = make_small_or_large(40, 0);
        let large_clone = large.clone();
        let mut shared_into = large_clone.into_iter();
        expect_eq!(shared_into.len(), 40);
        expect_true!(shared_into.next().is_some());
        drop(shared_into);
        expect_eq!(large.len(), 40);

        // Uniquely owned Large IntoIterator.
        let collected: BTreeMap<String, Value> = large.into_iter().collect();
        expect_eq!(collected.len(), 40);
        expect_eq!(collected.get("k_039"), Some(&Value::integer(39)));

        // Small IntoIterator (unique and shared) and exact size hints.
        let small2 = make_small_or_large(4, 10);
        let small2_clone = small2.clone();
        let mut it_shared = small2_clone.into_iter();
        expect_eq!(it_shared.len(), 4);
        expect_eq!(
            it_shared.next(),
            Some(("k_000".to_string(), Value::integer(10)))
        );
        expect_eq!(it_shared.len(), 3);
        drop(it_shared);
        let small2_collected: BTreeMap<String, Value> = small2.into_iter().collect();
        expect_eq!(small2_collected.len(), 4);

        // Exact `.len()` and `.size_hint()` across Empty, Small, and Large for all iterators.
        fn assert_exact_iter<I: ExactSizeIterator>(mut it: I, expected: usize) {
            expect_eq!(it.len(), expected);
            expect_eq!(it.size_hint(), (expected, Some(expected)));
            for rem in (0..expected).rev() {
                expect_true!(it.next().is_some());
                expect_eq!(it.len(), rem);
                expect_eq!(it.size_hint(), (rem, Some(rem)));
            }
            expect_true!(it.next().is_none());
            expect_eq!(it.len(), 0);
            expect_eq!(it.size_hint(), (0, Some(0)));
            expect_true!(it.next().is_none());
        }

        for map in [
            FieldMap::new(),
            make_small_or_large(5, 100),
            make_small_or_large(40, 0),
        ] {
            let n = map.len();
            assert_exact_iter(map.iter_entries(), n);
            assert_exact_iter(map.iter(), n);
            assert_exact_iter(map.keys(), n);
            assert_exact_iter(map.values(), n);
        }
    }

    #[gtest]
    fn field_map_debug_formats_as_map_across_all_tiers() {
        expect_eq!(format!("{:?}", FieldMap::new()), "{}");

        let small = FieldMap::from([
            ("b".to_string(), Value::integer(2)),
            ("a".to_string(), Value::integer(1)),
        ]);
        let small_dbg = format!("{small:?}");
        expect_eq!(
            small_dbg,
            format!(
                r#"{{"a": {:?}, "b": {:?}}}"#,
                Value::integer(1),
                Value::integer(2)
            )
        );

        let large = make_small_or_large(40, 0);
        let large_dbg = format!("{large:?}");
        expect_that!(large_dbg.as_str(), starts_with("{"));
        expect_that!(large_dbg.as_str(), ends_with("}"));
        expect_that!(large_dbg.as_str(), not(contains_substring("FieldMap")));
        expect_that!(large_dbg.as_str(), not(contains_substring("KeyedEntry")));
        for i in 0..40 {
            let entry = format!(r#""k_{i:03}": {:?}"#, Value::integer(i));
            expect_that!(large_dbg.as_str(), contains_substring(entry.as_str()));
        }
    }

    #[gtest]
    #[should_panic(expected = "no entry found for key")]
    fn index_panics_on_missing_key() {
        let map = make_small_or_large(2, 0);
        let _ = &map["missing"];
    }

    #[gtest]
    fn iterative_drop_handles_5000_levels_on_512kib_stack() {
        const DEPTH: usize = 5_000;

        // 1. Pure Map -> Map chain (drop + clear + shared drop).
        let h1 = thread::Builder::new()
            .stack_size(512 * 1024)
            .spawn(|| {
                let mut pure = make_deep_pure_map(DEPTH, Value::integer(42));
                let cloned = pure.clone();
                // Shared drop exits in O(1).
                drop(cloned);
                // clear() delegates to iterative Drop.
                pure.clear();
                assert!(pure.is_empty());

                let pure2 = make_deep_pure_map(DEPTH, Value::string("end"));
                drop(pure2);
            })
            .unwrap();
        h1.join().unwrap();

        // 2. Alternating Map -> Array -> Map chain.
        let h2 = thread::Builder::new()
            .stack_size(512 * 1024)
            .spawn(|| {
                let alt = make_deep_alternating_map_array(DEPTH, Value::integer(7));
                drop(alt);
            })
            .unwrap();
        h2.join().unwrap();

        // 3. Alternating Map -> FunctionValue -> Map -> PipelineValue -> Map chain.
        let h3 = thread::Builder::new()
            .stack_size(512 * 1024)
            .spawn(|| {
                let mut cur = FieldMap::from([("leaf".to_string(), Value::boolean(true))]);
                for i in 0..2_500 {
                    let pipe = Value {
                        value_type: Some(ValueType::PipelineValue(Pipeline {
                            stages: vec![Stage {
                                name:    "s".to_string(),
                                args:    vec![Value::map(cur)],
                                options: HashMap::from([("opt".to_string(), Value::integer(i))]),
                            }],
                        })),
                    };
                    let func = Value {
                        value_type: Some(ValueType::FunctionValue(Box::new(Function {
                            name:    "f".to_string(),
                            args:    vec![pipe],
                            options: HashMap::new(),
                        }))),
                    };
                    cur = FieldMap::from([("wrap".to_string(), func)]);
                }
                drop(cur);
            })
            .unwrap();
        h3.join().unwrap();

        // 4. FunctionValue with empty `args` and 5,000-level MapValue inside `options`.
        let h4 = thread::Builder::new()
            .stack_size(512 * 1024)
            .spawn(|| {
                let mut cur = FieldMap::from([("leaf".to_string(), Value::boolean(true))]);
                for _ in 0..DEPTH {
                    let func = Value {
                        value_type: Some(ValueType::FunctionValue(Box::new(Function {
                            name:    "f".to_string(),
                            args:    vec![],
                            options: HashMap::from([("opt".to_string(), Value::map(cur))]),
                        }))),
                    };
                    cur = FieldMap::from([("wrap".to_string(), func)]);
                }
                drop(cur);
            })
            .unwrap();
        h4.join().unwrap();
    }

    #[gtest]
    fn semantic_equality_and_cmp_across_all_tiers_and_numeric_edge_cases() {
        // Never delegate to HashSet::eq (same keys, different values in Large must be !=).
        let large_a = make_small_or_large(40, 0);
        let large_b = make_small_or_large(40, 1);
        expect_ne!(large_a, large_b);
        expect_eq!(large_a.cmp_semantic(&large_b), Ordering::Less);

        // Separately built equal Large (> 32 keys) maps with distinct Arcs & numeric equivalence.
        let mut large_eq_a = make_small_or_large(40, 0);
        let mut large_eq_b = make_small_or_large(40, 0);
        large_eq_a.insert("k_001".to_string(), Value::integer(1));
        large_eq_b.insert("k_001".to_string(), Value::double(1.0));
        expect_true!(matches!(
            large_eq_a.inner.as_deref(),
            Some(FieldMapData::Large(_))
        ));
        expect_true!(matches!(
            large_eq_b.inner.as_deref(),
            Some(FieldMapData::Large(_))
        ));
        expect_false!(large_eq_a.ptr_eq(&large_eq_b));
        expect_eq!(large_eq_a, large_eq_b);
        expect_eq!(large_eq_b, large_eq_a);
        expect_eq!(large_eq_a.cmp_semantic(&large_eq_b), Ordering::Equal);
        expect_false!(Value::fields_storage_eq(&large_eq_a, &large_eq_b));

        // Cross-tier 17..=32 (Small vs Large) semantic equality & ordering.
        let small_20 = make_small_or_large(20, 0);
        let large_20 = force_large_map(20, 0);
        expect_true!(matches!(
            small_20.inner.as_deref(),
            Some(FieldMapData::Small(_))
        ));
        expect_true!(matches!(
            large_20.inner.as_deref(),
            Some(FieldMapData::Large(_))
        ));
        expect_eq!(small_20, large_20);
        expect_eq!(large_20, small_20);
        expect_eq!(small_20.cmp_semantic(&large_20), Ordering::Equal);
        expect_eq!(large_20.cmp_semantic(&small_20), Ordering::Equal);

        let large_20_diff = force_large_map(20, 1);
        expect_ne!(small_20, large_20_diff);
        expect_ne!(large_20_diff, small_20);
        expect_eq!(small_20.cmp_semantic(&large_20_diff), Ordering::Less);
        expect_eq!(large_20_diff.cmp_semantic(&small_20), Ordering::Greater);

        // 1 vs 1.0, -0.0 vs +0.0, distinct NaN bit patterns.
        let pos_nan = f64::from_bits(0x7ff8_0000_0000_0001);
        let neg_nan = f64::from_bits(0xfff8_0000_0000_0002);
        let m1 = FieldMap::from([
            ("num".to_string(), Value::integer(1)),
            ("zero".to_string(), Value::double(-0.0)),
            ("nan".to_string(), Value::double(pos_nan)),
        ]);
        let m2 = FieldMap::from([
            ("num".to_string(), Value::double(1.0)),
            ("zero".to_string(), Value::double(0.0)),
            ("nan".to_string(), Value::double(neg_nan)),
        ]);
        expect_eq!(m1, m2);
        expect_eq!(m1.cmp_semantic(&m2), Ordering::Equal);
        expect_false!(Value::fields_storage_eq(&m1, &m2));
        expect_eq!(m1, m1);
        expect_eq!(m1.cmp_semantic(&m1), Ordering::Equal);

        // Prefix, key, and empty ordering checks across Small & Large.
        let prefix_s = make_small_or_large(19, 0);
        let prefix_l = force_large_map(20, 0);
        expect_eq!(prefix_s.cmp_semantic(&prefix_l), Ordering::Less);
        expect_eq!(prefix_l.cmp_semantic(&prefix_s), Ordering::Greater);
        expect_eq!(FieldMap::new().cmp_semantic(&prefix_s), Ordering::Less);
        expect_eq!(prefix_l.cmp_semantic(&FieldMap::new()), Ordering::Greater);
        expect_ne!(
            FieldMap::from([
                ("a".to_string(), Value::integer(1)),
                ("b".to_string(), Value::integer(2))
            ]),
            FieldMap::from([
                ("a".to_string(), Value::integer(1)),
                ("c".to_string(), Value::integer(2))
            ])
        );
    }

    #[gtest]
    fn dedup_against_handles_tiers_depth_sharing_storage_fidelity_and_vectors() {
        // 1. Empty and pointer-equal fast paths.
        let mut empty = FieldMap::new();
        let non_empty = make_small_or_large(2, 0);
        expect_true!(empty.dedup_against(&FieldMap::new()));
        expect_false!(empty.dedup_against(&non_empty));
        let mut non_empty_unique = make_small_or_large(2, 0);
        expect_false!(non_empty_unique.dedup_against(&FieldMap::new()));
        expect_eq!(non_empty_unique.len(), 2);
        let mut non_empty_copy = non_empty.clone();
        expect_true!(non_empty_copy.dedup_against(&non_empty));
        expect_true!(non_empty_copy.ptr_eq(&non_empty));

        // 2. Small <-> Small and cross-tier 20-entry Small <-> Large full, partial, and
        //    unequal-length dedup.
        let small_4 = make_small_or_large(4, 0);
        let mut small_4_eq = make_small_or_large(4, 0);
        expect_true!(small_4_eq.dedup_against(&small_4));
        expect_true!(small_4_eq.ptr_eq(&small_4));

        let small_20 = make_small_or_large(20, 0);
        let mut large_20_eq = force_large_map(20, 0);
        expect_true!(large_20_eq.dedup_against(&small_20));
        expect_true!(large_20_eq.ptr_eq(&small_20));

        let large_20 = force_large_map(20, 0);
        let mut small_20_eq = make_small_or_large(20, 0);
        expect_true!(small_20_eq.dedup_against(&large_20));
        expect_true!(small_20_eq.ptr_eq(&large_20));

        let mut large_20_partial = force_large_map(20, 0);
        large_20_partial.insert("k_000".to_string(), Value::integer(999));
        expect_false!(large_20_partial.dedup_against(&small_20));
        expect_true!(Arc::ptr_eq(
            large_20_partial.get_entry("k_001").unwrap(),
            small_20.get_entry("k_001").unwrap()
        ));

        // Unequal lengths across Small/Small, Small/Large, Large/Small, Large/Large still dedup
        // matching entries without returning true.
        let prev_3 = make_small_or_large(3, 0);
        let mut cur_2 = make_small_or_large(2, 0);
        expect_false!(cur_2.dedup_against(&prev_3));
        expect_true!(Arc::ptr_eq(
            cur_2.get_entry("k_000").unwrap(),
            prev_3.get_entry("k_000").unwrap()
        ));

        let mut cur_4_extra = FieldMap::from([
            ("a_extra".to_string(), Value::integer(1)),
            ("k_000".to_string(), Value::integer(0)),
            ("k_001".to_string(), Value::integer(1)),
            ("z_extra".to_string(), Value::integer(2)),
        ]);
        expect_false!(cur_4_extra.dedup_against(&prev_3));
        expect_true!(Arc::ptr_eq(
            cur_4_extra.get_entry("k_000").unwrap(),
            prev_3.get_entry("k_000").unwrap()
        ));

        let large_40 = make_small_or_large(40, 0);
        let mut large_40_eq = make_small_or_large(40, 0);
        expect_true!(large_40_eq.dedup_against(&large_40));
        expect_true!(large_40_eq.ptr_eq(&large_40));

        let mut large_41 = make_small_or_large(41, 0);
        expect_false!(large_41.dedup_against(&large_40));
        expect_true!(Arc::ptr_eq(
            large_41.get_entry("k_039").unwrap(),
            large_40.get_entry("k_039").unwrap()
        ));

        // Nested partial MapValue::Fields dedup shares matching deep subtree while returning false.
        let nested_prev = FieldMap::from([(
            "outer".to_string(),
            Value::map(FieldMap::from([
                ("stay".to_string(), Value::string("heavy")),
                ("chg".to_string(), Value::integer(1)),
            ])),
        )]);
        let mut nested_cur = FieldMap::from([(
            "outer".to_string(),
            Value::map(FieldMap::from([
                ("stay".to_string(), Value::string("heavy")),
                ("chg".to_string(), Value::integer(2)),
            ])),
        )]);
        expect_false!(nested_cur.dedup_against(&nested_prev));
        expect_true!(Arc::ptr_eq(
            nested_cur["outer"]
                .as_map()
                .unwrap()
                .get_entry("stay")
                .unwrap(),
            nested_prev["outer"]
                .as_map()
                .unwrap()
                .get_entry("stay")
                .unwrap()
        ));

        // 3. Same-length disjoint and partially-overlapping keys (Small and Large) must never
        //    return true.
        let d1 = FieldMap::from([
            ("a".to_string(), Value::integer(1)),
            ("b".to_string(), Value::integer(2)),
        ]);
        let mut d2 = FieldMap::from([
            ("c".to_string(), Value::integer(1)),
            ("d".to_string(), Value::integer(2)),
        ]);
        expect_false!(d2.dedup_against(&d1));
        let mut d1_cur = FieldMap::from([
            ("a".to_string(), Value::integer(1)),
            ("b".to_string(), Value::integer(2)),
        ]);
        expect_false!(d1_cur.dedup_against(&d2));

        let overlap_prev = FieldMap::from([
            ("b".to_string(), Value::integer(1)),
            ("c".to_string(), Value::integer(9)),
        ]);
        let mut overlap_cur = FieldMap::from([
            ("a".to_string(), Value::integer(1)),
            ("c".to_string(), Value::integer(9)),
        ]);
        expect_false!(overlap_cur.dedup_against(&overlap_prev));
        expect_true!(Arc::ptr_eq(
            overlap_cur.get_entry("c").unwrap(),
            overlap_prev.get_entry("c").unwrap(),
        ));

        let mut large_disjoint_a = FieldMap::new();
        let mut large_disjoint_b = FieldMap::new();
        for i in 0..40 {
            large_disjoint_a.insert(format!("a_{i:02}"), Value::integer(i));
            large_disjoint_b.insert(format!("b_{i:02}"), Value::integer(i));
        }
        expect_false!(large_disjoint_b.dedup_against(&large_disjoint_a));

        // 4. Storage fidelity: 1 vs 1.0, -0.0 vs +0.0, distinct NaN bits do NOT dedup.
        let pos_nan = f64::from_bits(0x7ff8_0000_0000_0001);
        let neg_nan = f64::from_bits(0xfff8_0000_0000_0002);
        let prev_fidelity = FieldMap::from([
            ("int".to_string(), Value::integer(1)),
            ("zero".to_string(), Value::double(-0.0)),
            ("nan".to_string(), Value::double(pos_nan)),
            ("same".to_string(), Value::string("shared")),
        ]);
        let mut cur_fidelity = FieldMap::from([
            ("int".to_string(), Value::double(1.0)),
            ("zero".to_string(), Value::double(0.0)),
            ("nan".to_string(), Value::double(neg_nan)),
            ("same".to_string(), Value::string("shared")),
        ]);
        expect_false!(cur_fidelity.dedup_against(&prev_fidelity));
        expect_true!(Arc::ptr_eq(
            cur_fidelity.get_entry("same").unwrap(),
            prev_fidelity.get_entry("same").unwrap()
        ));
        expect_false!(Arc::ptr_eq(
            cur_fidelity.get_entry("int").unwrap(),
            prev_fidelity.get_entry("int").unwrap()
        ));
        expect_true!(cur_fidelity["int"].storage_eq(&Value::double(1.0)));
        expect_true!(cur_fidelity["zero"].storage_eq(&Value::double(0.0)));
        expect_true!(cur_fidelity["nan"].storage_eq(&Value::double(neg_nan)));

        // 5. Depth >= 64 iterative fallback and boundary depth 63 vs 64.
        let deep_prev = make_deep_pure_map(72, Value::integer(5));
        let mut deep_same = make_deep_pure_map(72, Value::integer(5));
        expect_true!(deep_same.dedup_against(&deep_prev));
        expect_true!(deep_same.ptr_eq(&deep_prev));

        let mut deep_diff = make_deep_pure_map(72, Value::double(5.0));
        expect_false!(deep_diff.dedup_against(&deep_prev));
        expect_false!(Value::fields_storage_eq(&deep_diff, &deep_prev));

        let branch_prev = FieldMap::from([
            (
                "same".to_string(),
                Value::map(make_deep_pure_map(4, Value::integer(1))),
            ),
            (
                "deep".to_string(),
                Value::map(make_deep_pure_map(66, Value::integer(1))),
            ),
        ]);
        let mut branch_cur = FieldMap::from([
            (
                "same".to_string(),
                Value::map(make_deep_pure_map(4, Value::integer(1))),
            ),
            (
                "deep".to_string(),
                Value::map(make_deep_pure_map(66, Value::integer(2))),
            ),
        ]);
        expect_false!(branch_cur.dedup_against(&branch_prev));
        expect_true!(Arc::ptr_eq(
            branch_cur.get_entry("same").unwrap(),
            branch_prev.get_entry("same").unwrap()
        ));

        // Exact depth = 63 vs depth = 64 boundary for partially equal nested siblings.
        let make_boundary_leaf = |diff_val: i64| {
            FieldMap::from([
                (
                    "keep".to_string(),
                    Value::map(FieldMap::from([("v".to_string(), Value::integer(1))])),
                ),
                ("diff".to_string(), Value::integer(diff_val)),
            ])
        };
        let prev_63 = wrap_next_levels(63, make_boundary_leaf(1));
        let mut cur_63 = wrap_next_levels(63, make_boundary_leaf(2));
        expect_false!(cur_63.dedup_against(&prev_63));
        expect_true!(Arc::ptr_eq(
            descend_next(&cur_63, 63).get_entry("keep").unwrap(),
            descend_next(&prev_63, 63).get_entry("keep").unwrap(),
        ));

        let prev_64 = wrap_next_levels(64, make_boundary_leaf(1));
        let mut cur_64 = wrap_next_levels(64, make_boundary_leaf(2));
        expect_false!(cur_64.dedup_against(&prev_64));
        expect_false!(Arc::ptr_eq(
            descend_next(&cur_64, 64).get_entry("keep").unwrap(),
            descend_next(&prev_64, 64).get_entry("keep").unwrap(),
        ));

        // Unequal 5,000-level MapValue dedup_against on a 512 KiB worker stack.
        let deep_dedup_handle = thread::Builder::new()
            .stack_size(512 * 1024)
            .spawn(|| {
                let deep_a = make_deep_pure_map(5_000, Value::integer(1));
                let mut deep_b = make_deep_pure_map(5_000, Value::integer(2));
                assert!(!deep_b.dedup_against(&deep_a));
                assert!(!Value::fields_storage_eq(&deep_b, &deep_a));
            })
            .unwrap();
        deep_dedup_handle.join().unwrap();

        // 6. strong_count > 1 outer map handle and inner FieldEntry handle.
        let prev_shared = FieldMap::from([
            ("a".to_string(), Value::integer(1)),
            (
                "sub".to_string(),
                Value::map(FieldMap::from([("x".to_string(), Value::integer(10))])),
            ),
        ]);
        let cur_orig = FieldMap::from([
            ("a".to_string(), Value::integer(1)),
            (
                "sub".to_string(),
                Value::map(FieldMap::from([("x".to_string(), Value::integer(10))])),
            ),
        ]);
        let mut cur_outer_shared = cur_orig.clone();
        expect_true!(cur_outer_shared.dedup_against(&prev_shared));
        expect_true!(cur_outer_shared.ptr_eq(&prev_shared));
        expect_false!(cur_orig.ptr_eq(&prev_shared));

        let mut cur_diff_outer_shared = FieldMap::from([
            ("a".to_string(), Value::integer(2)),
            ("b".to_string(), Value::integer(3)),
        ]);
        let sibling_ref = cur_diff_outer_shared.clone();
        expect_false!(cur_diff_outer_shared.dedup_against(&prev_shared));
        expect_true!(cur_diff_outer_shared.ptr_eq(&sibling_ref));

        // Shared inner FieldEntry holding a partially equal sub-map must not mutate sibling.
        let shared_sub_entry_holder = FieldMap::from([(
            "sub".to_string(),
            Value::map(FieldMap::from([
                ("keep".to_string(), Value::string("big")),
                ("chg".to_string(), Value::integer(99)),
            ])),
        )]);
        let shared_sub_entry = Arc::clone(shared_sub_entry_holder.get_entry("sub").unwrap());
        let mut outer_with_shared_entry = FieldMap::new();
        outer_with_shared_entry.insert_entry(Arc::clone(&shared_sub_entry));
        let prev_with_sub = FieldMap::from([(
            "sub".to_string(),
            Value::map(FieldMap::from([
                ("keep".to_string(), Value::string("big")),
                ("chg".to_string(), Value::integer(1)),
            ])),
        )]);
        expect_false!(outer_with_shared_entry.dedup_against(&prev_with_sub));
        expect_true!(Arc::ptr_eq(
            outer_with_shared_entry.get_entry("sub").unwrap(),
            &shared_sub_entry
        ));

        // 7. MapValue::Vector dedup at parent FieldEntry and mismatch preservation.
        let prev_vec = FieldMap::from([
            ("v".to_string(), Value::vector([1.0, -0.0, 3.0])),
            ("other".to_string(), Value::integer(1)),
        ]);
        let mut cur_vec_eq = FieldMap::from([
            ("v".to_string(), Value::vector([1.0, -0.0, 3.0])),
            ("other".to_string(), Value::integer(2)),
        ]);
        expect_false!(cur_vec_eq.dedup_against(&prev_vec));
        expect_true!(Arc::ptr_eq(
            cur_vec_eq.get_entry("v").unwrap(),
            prev_vec.get_entry("v").unwrap()
        ));

        let mut cur_vec_neg_mismatch = FieldMap::from([
            ("v".to_string(), Value::vector([1.0, 0.0, 3.0])),
            ("other".to_string(), Value::integer(1)),
        ]);
        expect_false!(cur_vec_neg_mismatch.dedup_against(&prev_vec));
        expect_false!(Arc::ptr_eq(
            cur_vec_neg_mismatch.get_entry("v").unwrap(),
            prev_vec.get_entry("v").unwrap()
        ));
    }

    #[gtest]
    fn dedup_against_large_two_phase_covers_all_branches() {
        // Build a Large prev map (35 entries) exercising ptr_eq entry, equal scalar, changed
        // scalar, missing key, unique nested partial match, unique nested exact match, nested
        // ptr_eq FieldMap in a distinct FieldEntry, and strong_count > 1 nested maps (both equal
        // and unequal).
        let shared_inner_map = FieldMap::from([("s".to_string(), Value::integer(10))]);
        let mut prev = make_small_or_large(35, 0);
        prev.insert("eq_scalar".to_string(), Value::string("same"));
        prev.insert("chg_scalar".to_string(), Value::integer(1));
        prev.insert("only_prev".to_string(), Value::integer(2));
        prev.insert(
            "nested_partial".to_string(),
            Value::map(FieldMap::from([
                ("stay".to_string(), Value::string("heavy")),
                ("chg".to_string(), Value::integer(1)),
            ])),
        );
        prev.insert(
            "nested_exact".to_string(),
            Value::map(FieldMap::from([("x".to_string(), Value::integer(7))])),
        );
        prev.insert(
            "nested_ptr_eq".to_string(),
            Value::map(shared_inner_map.clone()),
        );
        prev.insert(
            "shared_nested_eq".to_string(),
            Value::map(FieldMap::from([("v".to_string(), Value::integer(5))])),
        );
        prev.insert(
            "shared_nested_diff".to_string(),
            Value::map(FieldMap::from([
                ("keep".to_string(), Value::string("k")),
                ("chg".to_string(), Value::integer(1)),
            ])),
        );

        // 1. Exact Large match shares the entire outer Arc<FieldMapData> (skips replace loop).
        let mut exact = FieldMap::new();
        for (k, v) in prev.iter() {
            exact.insert(k.clone(), v.clone());
        }
        expect_true!(matches!(
            exact.inner.as_deref(),
            Some(FieldMapData::Large(_))
        ));
        expect_false!(exact.ptr_eq(&prev));
        expect_true!(exact.dedup_against(&prev));
        expect_true!(exact.ptr_eq(&prev));

        // 2. Partial Large match exercising every branch.
        let ptr_eq_entry = Arc::clone(prev.get_entry("k_000").unwrap());
        let shared_eq_entry = Arc::new(FieldEntry {
            key:   "shared_nested_eq".to_string(),
            value: Value::map(FieldMap::from([("v".to_string(), Value::integer(5))])),
        });
        let shared_diff_entry = Arc::new(FieldEntry {
            key:   "shared_nested_diff".to_string(),
            value: Value::map(FieldMap::from([
                ("keep".to_string(), Value::string("k")),
                ("chg".to_string(), Value::integer(99)),
            ])),
        });

        let mut cur = make_small_or_large(35, 0);
        cur.insert_entry(Arc::clone(&ptr_eq_entry));
        cur.insert("eq_scalar".to_string(), Value::string("same"));
        cur.insert("chg_scalar".to_string(), Value::integer(2));
        cur.insert("only_cur".to_string(), Value::integer(3));
        cur.insert(
            "nested_partial".to_string(),
            Value::map(FieldMap::from([
                ("stay".to_string(), Value::string("heavy")),
                ("chg".to_string(), Value::integer(2)),
            ])),
        );
        cur.insert(
            "nested_exact".to_string(),
            Value::map(FieldMap::from([("x".to_string(), Value::integer(7))])),
        );
        cur.insert("nested_ptr_eq".to_string(), Value::map(shared_inner_map));
        cur.insert_entry(Arc::clone(&shared_eq_entry));
        cur.insert_entry(Arc::clone(&shared_diff_entry));

        // Keep sibling strong_count > 1 on the two shared nested entries.
        let eq_sibling = Arc::clone(&shared_eq_entry);
        let diff_sibling = Arc::clone(&shared_diff_entry);
        expect_eq!(Arc::strong_count(&shared_eq_entry), 3);
        expect_eq!(Arc::strong_count(&shared_diff_entry), 3);
        expect_false!(Arc::ptr_eq(
            cur.get_entry("nested_ptr_eq").unwrap(),
            prev.get_entry("nested_ptr_eq").unwrap()
        ));

        expect_false!(cur.dedup_against(&prev));
        expect_false!(cur.ptr_eq(&prev));
        expect_true!(Arc::ptr_eq(cur.get_entry("k_000").unwrap(), &ptr_eq_entry));
        expect_true!(Arc::ptr_eq(
            cur.get_entry("k_001").unwrap(),
            prev.get_entry("k_001").unwrap()
        ));
        expect_true!(Arc::ptr_eq(
            cur.get_entry("eq_scalar").unwrap(),
            prev.get_entry("eq_scalar").unwrap()
        ));
        expect_eq!(cur.get("chg_scalar"), Some(&Value::integer(2)));
        expect_eq!(cur.get("only_cur"), Some(&Value::integer(3)));
        expect_that!(cur.get("only_prev"), none());
        // Unique nested partial match shares inner entry while outer nested map stays unique.
        expect_false!(
            cur["nested_partial"]
                .as_map()
                .unwrap()
                .ptr_eq(prev["nested_partial"].as_map().unwrap())
        );
        expect_true!(Arc::ptr_eq(
            cur["nested_partial"]
                .as_map()
                .unwrap()
                .get_entry("stay")
                .unwrap(),
            prev["nested_partial"]
                .as_map()
                .unwrap()
                .get_entry("stay")
                .unwrap()
        ));
        // Unique nested exact match replaces the whole nested FieldEntry with prev's handle.
        expect_true!(Arc::ptr_eq(
            cur.get_entry("nested_exact").unwrap(),
            prev.get_entry("nested_exact").unwrap()
        ));
        // Nested ptr_eq FieldMap inside a distinct FieldEntry is replaced with prev's handle.
        expect_true!(Arc::ptr_eq(
            cur.get_entry("nested_ptr_eq").unwrap(),
            prev.get_entry("nested_ptr_eq").unwrap()
        ));
        // strong_count > 1 equal nested map is replaced with prev's handle without mutating
        // sibling.
        expect_true!(Arc::ptr_eq(
            cur.get_entry("shared_nested_eq").unwrap(),
            prev.get_entry("shared_nested_eq").unwrap()
        ));
        expect_false!(Arc::ptr_eq(
            &eq_sibling,
            prev.get_entry("shared_nested_eq").unwrap()
        ));
        // strong_count > 1 unequal nested map stays untouched so the shared sibling is not mutated.
        expect_true!(Arc::ptr_eq(
            cur.get_entry("shared_nested_diff").unwrap(),
            &diff_sibling
        ));
        expect_false!(Arc::ptr_eq(
            diff_sibling
                .value()
                .as_map()
                .unwrap()
                .get_entry("keep")
                .unwrap(),
            prev["shared_nested_diff"]
                .as_map()
                .unwrap()
                .get_entry("keep")
                .unwrap()
        ));

        // 3. Large with cur_len == prev_len where only one unique nested map differs must return
        //    false and preserve the mutated nested value (kills `delete !` on `dedup_entry`).
        let mut only_nested_prev = make_small_or_large(35, 0);
        only_nested_prev.insert(
            "only_nested".to_string(),
            Value::map(FieldMap::from([("v".to_string(), Value::integer(1))])),
        );
        let mut only_nested_cur = make_small_or_large(35, 0);
        only_nested_cur.insert(
            "only_nested".to_string(),
            Value::map(FieldMap::from([("v".to_string(), Value::integer(2))])),
        );
        expect_false!(only_nested_cur.dedup_against(&only_nested_prev));
        expect_false!(only_nested_cur.ptr_eq(&only_nested_prev));
        expect_eq!(
            only_nested_cur["only_nested"].as_map().unwrap().get("v"),
            Some(&Value::integer(2))
        );

        // 4. Large with cur_len != prev_len (both fewer keys and extra keys).
        let large_base = make_small_or_large(40, 0);
        let mut large_fewer = make_small_or_large(39, 0);
        expect_false!(large_fewer.dedup_against(&large_base));
        expect_eq!(large_fewer.len(), 39);
        expect_true!(Arc::ptr_eq(
            large_fewer.get_entry("k_038").unwrap(),
            large_base.get_entry("k_038").unwrap()
        ));

        let mut large_extra = make_small_or_large(41, 0);
        expect_false!(large_extra.dedup_against(&large_base));
        expect_eq!(large_extra.len(), 41);
        expect_true!(Arc::ptr_eq(
            large_extra.get_entry("k_039").unwrap(),
            large_base.get_entry("k_039").unwrap()
        ));
        expect_eq!(large_extra.get("k_040"), Some(&Value::integer(40)));
    }

    #[gtest]
    fn proto_helpers_and_serde_large_last_wins() {
        let mut map = FieldMap::new();
        let decode_err = map
            .proto_merge_entry(WireType::Varint, &mut &[1_u8][..], DecodeContext::default())
            .unwrap_err();
        expect_that!(
            decode_err.to_string(),
            contains_substring("invalid wire type")
        );
        expect_true!(map.is_empty());

        let json_dups =
            r#"{"b":{"integerValue":"1"},"a":{"integerValue":"2"},"b":{"doubleValue":1.0}}"#;
        let parsed: FieldMap = serde_json::from_str(json_dups).unwrap();
        expect_eq!(parsed.len(), 2);
        expect_true!(parsed["b"].storage_eq(&Value::double(1.0)));
        expect_eq!(
            serde_json::to_string(&parsed).unwrap(),
            r#"{"a":{"integerValue":"2"},"b":{"doubleValue":1.0}}"#
        );
        expect_eq!(serde_json::to_string(&FieldMap::new()).unwrap(), "{}");
        expect_that!(
            serde_json::from_str::<FieldMap>(r#"{"k":null}"#),
            err(anything())
        );
        let type_err = serde_json::from_str::<FieldMap>("[]").unwrap_err();
        expect_that!(type_err.to_string(), contains_substring("a map"));

        // ProtoMapEntry encode_raw, encoded_len, clear, and unknown tag skipping.
        let mut raw_entry = ProtoMapEntry {
            key:   "k".to_string(),
            value: Value::integer(9),
        };
        let encoded_entry = raw_entry.encode_to_vec();
        expect_eq!(encoded_entry.len(), raw_entry.encoded_len());
        let mut with_unknown = encoded_entry.clone();
        encode_key(99, WireType::Varint, &mut with_unknown);
        encode_varint(1, &mut with_unknown);
        let decoded_entry = ProtoMapEntry::decode(with_unknown.as_slice()).unwrap();
        expect_eq!(decoded_entry.key, "k");
        expect_true!(decoded_entry.value.storage_eq(&Value::integer(9)));
        raw_entry.clear();
        expect_eq!(raw_entry.key, "");
        expect_eq!(raw_entry.value, Value::default());
        expect_eq!(raw_entry.encoded_len(), 2);

        let empty_key_entry = ProtoMapEntry::default();
        expect_eq!(empty_key_entry.encoded_len(), 2);
        expect_eq!(empty_key_entry.encode_to_vec(), vec![18, 0]);
    }

    mod proptests {
        use std::collections::BTreeMap;

        use proptest::prelude::*;

        use super::*;

        fn arb_val() -> impl Strategy<Value = Value> {
            let leaf = prop_oneof![
                Just(Value::null()),
                any::<bool>().prop_map(Value::boolean),
                (-10_i64..=10_i64).prop_map(Value::integer),
                prop_oneof![Just(0.0), Just(-0.0), Just(1.0), Just(f64::NAN)]
                    .prop_map(Value::double),
                "[a-z]{0,5}".prop_map(Value::string),
                prop::collection::vec(prop_oneof![Just(1.0), Just(-0.0), Just(2.5)], 1..=3)
                    .prop_map(Value::vector),
            ];
            leaf.prop_recursive(2, 12, 4, |inner| {
                prop_oneof![
                    prop::collection::vec(inner.clone(), 0..3).prop_map(Value::array),
                    prop::collection::hash_map("[a-d]{1,2}", inner, 0..4).prop_map(Value::map),
                ]
            })
        }

        #[derive(Clone, Debug)]
        enum Op {
            Insert(String, Value),
            Remove(String),
            Mutate(String, i64),
            CloneSnapshot,
            DedupAgainstSnapshot,
            Clear,
        }

        fn arb_key() -> impl Strategy<Value = String> {
            (0_u8..48_u8).prop_map(|i| format!("k_{i:02}"))
        }

        fn arb_op() -> impl Strategy<Value = Op> {
            prop_oneof![
                5 => (arb_key(), arb_val()).prop_map(|(k, v)| Op::Insert(k, v)),
                3 => arb_key().prop_map(Op::Remove),
                2 => (arb_key(), -5_i64..=5_i64).prop_map(|(k, d)| Op::Mutate(k, d)),
                1 => Just(Op::CloneSnapshot),
                1 => Just(Op::DedupAgainstSnapshot),
                1 => Just(Op::Clear),
            ]
        }

        fn assert_matches_ref(
            map: &FieldMap,
            model: &BTreeMap<String, Value>,
        ) -> Result<(), TestCaseError> {
            prop_assert_eq!(map.len(), model.len());
            prop_assert_eq!(map.is_empty(), model.is_empty());
            for (k, v) in model {
                prop_assert!(map.contains_key(k));
                let got = map.get(k);
                prop_assert!(got.is_some());
                prop_assert!(got.unwrap().storage_eq(v));
            }
            let collected: BTreeMap<String, Value> =
                map.iter().map(|(k, v)| (k.clone(), v.clone())).collect();
            prop_assert_eq!(collected.len(), model.len());
            for (k, v) in &collected {
                prop_assert!(v.storage_eq(&model[k]));
            }
            Ok(())
        }

        proptest! {
            #[test]
            fn proptest_field_map_differential_against_btree_model(
                ops in prop::collection::vec(arb_op(), 1..80),
            ) {
                let mut map = FieldMap::new();
                let mut model = BTreeMap::new();
                let mut snap_map = FieldMap::new();
                let mut snap_model = BTreeMap::new();

                for op in ops {
                    match op {
                        Op::Insert(k, v) => {
                            let prev_got = map.insert(k.clone(), v.clone());
                            let prev_exp = model.insert(k, v);
                            prop_assert_eq!(prev_got.is_some(), prev_exp.is_some());
                            if let (Some(g), Some(e)) = (prev_got, prev_exp) {
                                prop_assert!(g.value().storage_eq(&e));
                            }
                        }
                        Op::Remove(k) => {
                            let prev_got = map.remove_value(&k);
                            let prev_exp = model.remove(&k);
                            prop_assert_eq!(prev_got.is_some(), prev_exp.is_some());
                            if let (Some(g), Some(e)) = (prev_got, prev_exp) {
                                prop_assert!(g.storage_eq(&e));
                            }
                        }
                        Op::Mutate(k, delta) => {
                            let next = Value::integer(delta);
                            let got = map.with_value_mut(&k, |v| {
                                *v = next.clone();
                            });
                            let exp = model.get_mut(&k).map(|v| {
                                *v = next;
                            });
                            prop_assert_eq!(got.is_some(), exp.is_some());
                        }
                        Op::CloneSnapshot => {
                            snap_map = map.clone();
                            snap_model = model.clone();
                        }
                        Op::DedupAgainstSnapshot => {
                            let pre_dedup = map.clone();
                            let eq = map.dedup_against(&snap_map);
                            prop_assert_eq!(eq, Value::fields_storage_eq(&pre_dedup, &snap_map));
                            prop_assert!(Value::fields_storage_eq(&map, &pre_dedup));
                            prop_assert_eq!(eq, map.ptr_eq(&snap_map) || map.is_empty() && snap_map.is_empty());
                            let _ = &snap_model;
                        }
                        Op::Clear => {
                            map.clear();
                            model.clear();
                        }
                    }
                    assert_matches_ref(&map, &model)?;
                    assert_matches_ref(&snap_map, &snap_model)?;
                }
            }

            #[test]
            fn proptest_partial_eq_and_cmp_semantic_laws_across_tiers(
                a_entries in prop::collection::vec((arb_key(), arb_val()), 0..45),
                b_entries in prop::collection::vec((arb_key(), arb_val()), 0..45),
                c_entries in prop::collection::vec((arb_key(), arb_val()), 0..45),
            ) {
                let a: FieldMap = a_entries.into_iter().collect();
                let b: FieldMap = b_entries.into_iter().collect();
                let c: FieldMap = c_entries.into_iter().collect();

                prop_assert_eq!(&a, &a);
                prop_assert_eq!(a.cmp_semantic(&a), Ordering::Equal);

                let ab = a.cmp_semantic(&b);
                let ba = b.cmp_semantic(&a);
                prop_assert_eq!(ab, ba.reverse());
                prop_assert_eq!(a == b, ab == Ordering::Equal);

                let mut triple = [&a, &b, &c];
                triple.sort_by(|x, y| x.cmp_semantic(y));
                prop_assert_ne!(triple[0].cmp_semantic(triple[1]), Ordering::Greater);
                prop_assert_ne!(triple[1].cmp_semantic(triple[2]), Ordering::Greater);
                prop_assert_ne!(triple[0].cmp_semantic(triple[2]), Ordering::Greater);
            }
        }
    }
}
