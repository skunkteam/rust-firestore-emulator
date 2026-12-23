use std::{collections::HashMap, sync::Arc};

use googleapis::google::protobuf::Timestamp;
use string_cache::DefaultAtom;
use tracing::{Level, instrument};

use super::{
    document::DocumentMeta,
    reference::{CollectionRef, DocumentRef},
};
use crate::{error::Result, utils::SyncWriteMap};

#[derive(Debug)]
pub(crate) struct Collection {
    pub name:  CollectionRef,
    /// Document map wrapped in [`SyncWriteMap`] so production callers cannot hold lock guards
    /// across `.await` points, keeping [`Self::copy_docs_into_blocking`] deadlock-free from
    /// `spawn_blocking` usage summary scans.
    documents: SyncWriteMap<DefaultAtom, Arc<DocumentMeta>>,
}

impl Collection {
    #[instrument(level = Level::DEBUG, skip_all)]
    pub(super) fn new(name: CollectionRef) -> Self {
        Self {
            name,
            documents: Default::default(),
        }
    }

    pub(crate) fn from_docs(
        name: CollectionRef,
        documents: HashMap<DefaultAtom, Arc<DocumentMeta>>,
    ) -> Self {
        debug_assert!(
            documents
                .iter()
                .all(|(id, doc)| *id == doc.name.document_id && doc.name.collection_ref == name)
        );
        Self {
            name,
            documents: SyncWriteMap::new(documents),
        }
    }

    pub(crate) async fn get_doc(self: &Arc<Self>, name: &DocumentRef) -> Arc<DocumentMeta> {
        debug_assert_eq!(self.name, name.collection_ref);
        self.documents
            .get_or_insert_cloned(&name.document_id, || {
                Arc::new(DocumentMeta::new(name.clone()))
            })
            .await
    }

    pub(crate) async fn peek_doc(&self, name: &DocumentRef) -> Option<Arc<DocumentMeta>> {
        debug_assert_eq!(self.name, name.collection_ref);
        self.documents.get_cloned(&name.document_id).await
    }

    /// Get all documents in an allocated Vec, not using Iterator to keep the lock time minimal.
    pub(crate) async fn docs(&self) -> Vec<Arc<DocumentMeta>> {
        self.documents.values_cloned().await
    }

    /// Copies cloned document handles into `out` synchronously after clearing `out`.
    ///
    /// # Panics
    ///
    /// Delegates to [`SyncWriteMap::copy_values_into_blocking`]; must only be called from a
    /// blocking thread (`tokio::task::spawn_blocking`), never from a Tokio async worker thread.
    pub(crate) fn copy_docs_into_blocking(&self, out: &mut Vec<Arc<DocumentMeta>>) {
        self.documents.copy_values_into_blocking(out);
    }

    /// Checks if this collection has a document with a current version without entering lock wait
    /// queues.
    pub(crate) async fn has_doc(&self) -> Result<bool> {
        Ok(self
            .documents
            .any_value(|doc| doc.read_latest_uncontended(|c| c.exists()))
            .await)
    }

    /// Test-only pause barrier hook; delegates to [`SyncWriteMap::write_guard_for_test`].
    #[cfg(test)]
    pub(super) async fn documents_write(
        &self,
    ) -> tokio::sync::RwLockWriteGuard<'_, HashMap<DefaultAtom, Arc<DocumentMeta>>> {
        self.documents.write_guard_for_test().await
    }

    /// Checks if this collection has a document existing at `time` without acquiring `LockTable`
    /// locks.
    pub(crate) async fn has_doc_at(&self, time: Timestamp) -> bool {
        self.documents
            .any_value(|doc| doc.read_mvcc_at(time).is_some())
            .await
    }
}

#[cfg(test)]
mod tests {
    use std::{collections::HashMap, sync::Arc};

    use googleapis::{
        FieldMap,
        google::{firestore::v1::Value, protobuf::Timestamp},
    };
    use string_cache::DefaultAtom;

    use super::Collection;
    use crate::{
        database::document::DocumentMeta,
        reference::{CollectionRef, DocumentRef},
    };

    #[tokio::test]
    async fn from_docs_populates_empty_and_non_empty_collections() {
        let col_ref: CollectionRef = "projects/p/databases/(default)/documents/items"
            .parse()
            .unwrap();

        let empty = Collection::from_docs(col_ref.clone(), HashMap::new());
        assert_eq!(empty.name, col_ref);
        assert!(!empty.has_doc().await.unwrap());
        assert!(empty.docs().await.is_empty());

        let doc_ref: DocumentRef = "projects/p/databases/(default)/documents/items/d1"
            .parse()
            .unwrap();
        let ts = Timestamp {
            seconds: 123,
            nanos:   456,
        };
        let meta = Arc::new(DocumentMeta::from_imported_version(
            doc_ref.clone(),
            FieldMap::from([("v".to_string(), Value::integer(7))]),
            ts,
        ));
        let populated = Collection::from_docs(
            col_ref.clone(),
            HashMap::from([(DefaultAtom::from("d1"), Arc::clone(&meta))]),
        );

        assert!(populated.has_doc().await.unwrap());
        assert_eq!(populated.docs().await.len(), 1);
        let peeked = populated.peek_doc(&doc_ref).await.unwrap();
        assert!(Arc::ptr_eq(&peeked, &meta));
        let snap = peeked.read_mvcc_at(ts).unwrap();
        assert_eq!(snap.fields["v"].as_integer(), Some(7));
    }
}
