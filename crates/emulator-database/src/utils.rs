use std::{borrow::Borrow, collections::HashMap, hash::Hash};

use tokio::sync::RwLock;

#[macro_export]
macro_rules! unimplemented {
    ($name:expr) => {{
        use $crate::GenericDatabaseError;
        let msg = format!("{} is not supported yet ({}:{})", $name, file!(), line!());
        $crate::__tracing::warn!("{msg}");
        return Err(GenericDatabaseError::not_implemented(msg));
    }};
}

#[macro_export]
macro_rules! required_option {
    ($var:ident) => {
        let Some($var) = $var else {
            return Err($crate::GenericDatabaseError::invalid_argument(concat!(
                "missing ",
                stringify!($var)
            )));
        };
    };
}

#[macro_export]
macro_rules! unimplemented_option {
    ($val:expr) => {
        if $val.is_some() {
            $crate::unimplemented!(stringify!($val))
        }
    };
}

#[macro_export]
macro_rules! unimplemented_collection {
    ($val:expr) => {
        if !$val.is_empty() {
            $crate::unimplemented!(stringify!($val))
        }
    };
}

#[macro_export]
macro_rules! unimplemented_bool {
    ($val:expr) => {
        if $val {
            $crate::unimplemented!(stringify!($val))
        }
    };
}

/// Encapsulates a `tokio::sync::RwLock<HashMap<K, V>>` whose production API enforces the
/// **synchronous leaf write-lock invariant** at compile time.
///
/// Production callers only interact with synchronous closures (`FnOnce(&Q) -> K + Send`,
/// `FnOnce() -> V + Send`, `FnOnce(&HashMap<K, V>) -> R`, `FnMut(&V) -> bool`) and cloned handles
/// (`Arc` wrappers), and never receive an `RwLockWriteGuard` or `RwLockReadGuard`. Consequently,
/// production code cannot hold a lock guard across an `.await` point.
///
/// # Why `tokio::sync::RwLock` Instead of `std::sync::RwLock` (For Now)
///
/// Four existing unit tests hold an async write lock across `poll!` / `yield_now().await` as a
/// deterministic pause barrier (in `database/commit.rs` and `database/pipeline/mod.rs`). Keeping
/// `tokio::sync::RwLock` privately inside this wrapper preserves those test barriers via
/// `#[cfg(test)]` `write_guard_for_test` without injecting `#[cfg(test)]` pause hooks into
/// production lookup paths. A future migration to `std::sync::RwLock` is isolated to this struct
/// and those four test barriers.
///
/// # Blocking Read Invariant
///
/// [`Self::values_cloned_blocking`] and [`Self::copy_values_into_blocking`] invoke
/// [`RwLock::blocking_read`]. They **must only** be called from blocking threads (such as
/// `tokio::task::spawn_blocking` workers), never from Tokio async runtime threads.
#[derive(Debug)]
pub(crate) struct SyncWriteMap<K, V> {
    inner: RwLock<HashMap<K, V>>,
}

impl<K, V> Default for SyncWriteMap<K, V> {
    fn default() -> Self {
        Self {
            inner: RwLock::new(HashMap::new()),
        }
    }
}

impl<K, V> SyncWriteMap<K, V> {
    pub(crate) fn new(map: HashMap<K, V>) -> Self {
        Self {
            inner: RwLock::new(map),
        }
    }

    pub(crate) async fn get_or_insert_cloned(
        &self,
        key: &K,
        default: impl FnOnce() -> V + Send,
    ) -> V
    where
        K: Clone + Eq + Hash + Sync + Send,
        V: Clone + Sync + Send,
    {
        self.get_or_insert_cloned_with(key, K::clone, default).await
    }

    /// Returns the cloned value for `key` if present (probing under a read lock with zero key
    /// allocation), or inserts `make_key(key) -> default()` under a write lock if absent.
    pub(crate) async fn get_or_insert_cloned_with<'a, Q>(
        &self,
        key: &'a Q,
        make_key: impl FnOnce(&'a Q) -> K + Send,
        default: impl FnOnce() -> V + Send,
    ) -> V
    where
        K: Borrow<Q> + Eq + Hash + Sync + Send,
        Q: ?Sized + Eq + Hash + Sync,
        V: Clone + Sync + Send,
    {
        {
            let guard = self.inner.read().await;
            if let Some(value) = guard.get(key) {
                return value.clone();
            }
        }
        let mut guard = self.inner.write().await;
        if let Some(value) = guard.get(key) {
            return value.clone();
        }
        let value = default();
        guard.insert(make_key(key), value.clone());
        value
    }

    pub(crate) async fn get_cloned<Q>(&self, key: &Q) -> Option<V>
    where
        K: Borrow<Q> + Eq + Hash,
        Q: ?Sized + Eq + Hash,
        V: Clone,
    {
        self.inner.read().await.get(key).cloned()
    }

    /// Runs a synchronous closure against a shared read view of the underlying map under a single
    /// read lock, preventing callers from holding the read guard across `.await` points.
    pub(crate) async fn read_with<R>(&self, f: impl FnOnce(&HashMap<K, V>) -> R) -> R {
        let guard = self.inner.read().await;
        f(&guard)
    }

    pub(crate) async fn values_cloned(&self) -> Vec<V>
    where
        V: Clone,
    {
        self.inner.read().await.values().cloned().collect()
    }

    pub(crate) async fn filter_values_cloned(&self, mut pred: impl FnMut(&V) -> bool) -> Vec<V>
    where
        V: Clone,
    {
        self.inner
            .read()
            .await
            .values()
            .filter(|value| pred(value))
            .cloned()
            .collect()
    }

    pub(crate) async fn any_value(&self, pred: impl FnMut(&V) -> bool) -> bool {
        self.inner.read().await.values().any(pred)
    }

    /// Snapshots cloned map values synchronously without async parking.
    ///
    /// # Panics
    ///
    /// Panics (aborting release builds under `panic = "abort"`) if called from within a Tokio
    /// async runtime worker thread; invoke only from `tokio::task::spawn_blocking`.
    pub(crate) fn values_cloned_blocking(&self) -> Vec<V>
    where
        V: Clone,
    {
        self.inner.blocking_read().values().cloned().collect()
    }

    /// Copies cloned map values into `out` synchronously after clearing `out`.
    ///
    /// # Panics
    ///
    /// Panics (aborting release builds under `panic = "abort"`) if called from within a Tokio
    /// async runtime worker thread; invoke only from `tokio::task::spawn_blocking`.
    pub(crate) fn copy_values_into_blocking(&self, out: &mut Vec<V>)
    where
        V: Clone,
    {
        out.clear();
        out.extend(self.inner.blocking_read().values().cloned());
    }

    #[cfg(test)]
    pub(crate) async fn is_empty(&self) -> bool {
        self.inner.read().await.is_empty()
    }

    /// Exposes an async write guard solely for `#[cfg(test)]` pause-barrier synchronization.
    /// Never combine with concurrent `*_blocking()` scans in the same test.
    #[cfg(test)]
    pub(crate) async fn write_guard_for_test(
        &self,
    ) -> tokio::sync::RwLockWriteGuard<'_, HashMap<K, V>> {
        self.inner.write().await
    }
}

#[cfg(test)]
mod tests {
    use std::sync::{Arc, Mutex};

    use tracing::{
        Event, Level, Metadata,
        field::{Field, Visit},
        span,
    };

    use crate::GenericDatabaseError;

    struct MessageVisitor(Option<String>);

    impl Visit for MessageVisitor {
        fn record_debug(&mut self, field: &Field, value: &dyn std::fmt::Debug) {
            if field.name() == "message" {
                self.0 = Some(format!("{value:?}"));
            }
        }
    }

    struct WarnCollector {
        messages: Arc<Mutex<Vec<String>>>,
    }

    impl tracing::Subscriber for WarnCollector {
        fn enabled(&self, metadata: &Metadata<'_>) -> bool {
            *metadata.level() <= Level::WARN
        }

        fn new_span(&self, _span: &span::Attributes<'_>) -> span::Id {
            span::Id::from_u64(1)
        }

        fn record(&self, _span: &span::Id, _values: &span::Record<'_>) {}

        fn record_follows_from(&self, _span: &span::Id, _follows: &span::Id) {}

        fn event(&self, event: &Event<'_>) {
            if *event.metadata().level() == Level::WARN {
                let mut visitor = MessageVisitor(None);
                event.record(&mut visitor);
                if let Some(msg) = visitor.0 {
                    self.messages.lock().unwrap().push(msg);
                }
            }
        }

        fn enter(&self, _span: &span::Id) {}

        fn exit(&self, _span: &span::Id) {}
    }

    fn trigger_unimplemented() -> Result<(), GenericDatabaseError> {
        crate::unimplemented!("demo_feature");
    }

    #[test]
    fn unimplemented_macro_returns_not_implemented_error() {
        let messages = Arc::new(Mutex::new(Vec::new()));
        let _tracing_guard = tracing::subscriber::set_default(WarnCollector {
            messages: Arc::clone(&messages),
        });

        let err = trigger_unimplemented().unwrap_err();
        assert!(
            matches!(
                err,
                GenericDatabaseError::NotImplemented(ref msg)
                    if msg.contains("demo_feature is not supported yet")
            ),
            "unexpected error: {err:?}"
        );

        let recorded = messages.lock().unwrap();
        assert!(
            recorded
                .iter()
                .any(|msg| msg.contains("demo_feature is not supported yet")),
            "expected a WARN tracing event containing 'demo_feature is not supported yet', got: \
             {recorded:?}"
        );
    }

    #[tokio::test]
    async fn sync_write_map_supports_async_and_spawn_blocking_snapshots() {
        let map = Arc::new(super::SyncWriteMap::<&'static str, i32>::default());
        assert!(map.is_empty().await);
        assert_eq!(map.get_cloned(&"missing").await, None);

        let inserted = map.get_or_insert_cloned(&"a", || 10).await;
        assert_eq!(inserted, 10);
        // Existing key uses the read fast path without invoking `default`.
        let existing = map
            .get_or_insert_cloned(&"a", || panic!("unexpected default call"))
            .await;
        assert_eq!(existing, 10);
        assert_eq!(map.get_cloned(&"a").await, Some(10));
        assert_eq!(map.get_or_insert_cloned(&"b", || 20).await, 20);
        assert_eq!(
            map.read_with(|inner| (
                inner.len(),
                inner.get(&"b").copied(),
                inner.get(&"missing").copied()
            ))
            .await,
            (2, Some(20), None)
        );

        let borrowed_map = super::SyncWriteMap::<Box<str>, i32>::default();
        assert_eq!(borrowed_map.get_cloned("missing").await, None);
        assert_eq!(
            borrowed_map
                .get_or_insert_cloned_with("users/u1/orders", Box::from, || 42)
                .await,
            42
        );
        // Existing borrowed key hits the read fast path without invoking `make_key` or `default`.
        assert_eq!(
            borrowed_map
                .get_or_insert_cloned_with(
                    "users/u1/orders",
                    |_| panic!("unexpected make_key call"),
                    || panic!("unexpected default call"),
                )
                .await,
            42
        );
        assert_eq!(borrowed_map.get_cloned("users/u1/orders").await, Some(42));
        assert_eq!(
            borrowed_map
                .read_with(|inner| inner.get("users/u1/orders").copied())
                .await,
            Some(42)
        );

        let mut async_vals = map.values_cloned().await;
        async_vals.sort_unstable();
        assert_eq!(async_vals, vec![10, 20]);
        assert_eq!(map.filter_values_cloned(|v| *v > 15).await, vec![20]);
        assert!(map.any_value(|v| *v == 20).await);
        assert!(!map.any_value(|v| *v == 99).await);

        let map_for_blocking = Arc::clone(&map);
        let (mut snap, mut copied) = tokio::task::spawn_blocking(move || {
            let snap = map_for_blocking.values_cloned_blocking();
            let mut copied = vec![999];
            map_for_blocking.copy_values_into_blocking(&mut copied);
            (snap, copied)
        })
        .await
        .unwrap();
        snap.sort_unstable();
        copied.sort_unstable();
        assert_eq!(snap, vec![10, 20]);
        assert_eq!(copied, vec![10, 20]);
    }
}
