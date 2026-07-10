use async_trait::async_trait;
use overleaf_ot::{AppliedShareJsUpdate, OtError, ShareJsUpdate, apply_sharejs_update};
use overleaf_redis::{
    DocumentLock, DocumentUpdate, PublishedUpdate, RedisStore, RedisStoreError, StoredDoc,
};
use serde_json::Value;

const MAX_AGE_OF_OP: i64 = 80;

#[derive(Debug, Clone)]
pub struct CommittedDocumentUpdate {
    pub project_id: String,
    pub doc_id: String,
    pub doc_lines: Value,
    pub new_version: i64,
    pub applied_ops: Vec<ShareJsUpdate>,
    pub ranges: Value,
    pub update_user_id: Option<String>,
}

#[derive(Debug, Clone)]
pub struct DocumentUpdateSettings {
    pub max_doc_utf16_len: Option<usize>,
    pub timestamp_millis: Option<i64>,
    pub publish_on_individual_channels: bool,
}

#[async_trait]
pub trait DocumentUpdateStore {
    async fn try_lock_doc(&self, doc_id: &str) -> Result<Option<DocumentLock>, RedisStoreError>;

    async fn release_doc_lock(&self, lock: &DocumentLock) -> Result<(), RedisStoreError>;

    async fn get_doc_for_update(
        &self,
        project_id: &str,
        doc_id: &str,
    ) -> Result<Option<StoredDoc>, RedisStoreError>;

    async fn get_previous_updates(
        &self,
        doc_id: &str,
        start: i64,
        end: i64,
    ) -> Result<Vec<ShareJsUpdate>, RedisStoreError>;

    async fn commit_document_update(
        &self,
        update: CommittedDocumentUpdate,
    ) -> Result<(), RedisStoreError>;

    async fn publish_applied_update(
        &self,
        project_id: &str,
        doc_id: &str,
        op: &ShareJsUpdate,
        publish_on_individual_channels: bool,
    ) -> Result<PublishedUpdate, RedisStoreError>;
}

#[async_trait]
impl DocumentUpdateStore for RedisStore {
    async fn try_lock_doc(&self, doc_id: &str) -> Result<Option<DocumentLock>, RedisStoreError> {
        RedisStore::try_lock_doc(self, doc_id).await
    }

    async fn release_doc_lock(&self, lock: &DocumentLock) -> Result<(), RedisStoreError> {
        RedisStore::release_doc_lock(self, lock).await
    }

    async fn get_doc_for_update(
        &self,
        project_id: &str,
        doc_id: &str,
    ) -> Result<Option<StoredDoc>, RedisStoreError> {
        self.get_doc(project_id, doc_id).await
    }

    async fn get_previous_updates(
        &self,
        doc_id: &str,
        start: i64,
        end: i64,
    ) -> Result<Vec<ShareJsUpdate>, RedisStoreError> {
        self.get_previous_sharejs_updates(doc_id, start, end).await
    }

    async fn commit_document_update(
        &self,
        update: CommittedDocumentUpdate,
    ) -> Result<(), RedisStoreError> {
        self.update_document(DocumentUpdate {
            project_id: &update.project_id,
            doc_id: &update.doc_id,
            doc_lines: &update.doc_lines,
            new_version: update.new_version,
            applied_ops: &update.applied_ops,
            ranges: &update.ranges,
            update_user_id: update.update_user_id.as_deref(),
        })
        .await
    }

    async fn publish_applied_update(
        &self,
        project_id: &str,
        doc_id: &str,
        op: &ShareJsUpdate,
        publish_on_individual_channels: bool,
    ) -> Result<PublishedUpdate, RedisStoreError> {
        RedisStore::publish_applied_update(
            self,
            project_id,
            doc_id,
            op,
            publish_on_individual_channels,
        )
        .await
    }
}

pub async fn apply_sharejs_update_to_store<S>(
    store: &S,
    project_id: &str,
    doc_id: &str,
    update: ShareJsUpdate,
    settings: DocumentUpdateSettings,
) -> Result<AppliedShareJsUpdate, DocumentUpdateError>
where
    S: DocumentUpdateStore + Sync,
{
    let lock = store
        .try_lock_doc(doc_id)
        .await?
        .ok_or(DocumentUpdateError::DocumentLocked)?;
    let result =
        apply_sharejs_update_to_store_with_lock(store, project_id, doc_id, update, &settings).await;
    let release_result = store.release_doc_lock(&lock).await;
    match (result, release_result) {
        (Ok(applied), Ok(())) => Ok(applied),
        (Err(error), Ok(())) => Err(error),
        (Ok(_), Err(error)) => Err(DocumentUpdateError::Redis(error)),
        (Err(error), Err(_release_error)) => Err(error),
    }
}

async fn apply_sharejs_update_to_store_with_lock<S>(
    store: &S,
    project_id: &str,
    doc_id: &str,
    update: ShareJsUpdate,
    settings: &DocumentUpdateSettings,
) -> Result<AppliedShareJsUpdate, DocumentUpdateError>
where
    S: DocumentUpdateStore + Sync,
{
    let doc = store
        .get_doc_for_update(project_id, doc_id)
        .await?
        .ok_or(DocumentUpdateError::NotFound)?;
    if doc.ot_type() != "sharejs-text-ot" {
        return Err(DocumentUpdateError::UnsupportedOtType(
            doc.ot_type().to_string(),
        ));
    }

    let lines: Vec<String> = serde_json::from_value(doc.lines.clone())
        .map_err(DocumentUpdateError::InvalidStoredLines)?;
    let previous_ops = store
        .get_previous_updates(doc_id, update.v, doc.version)
        .await?;
    let applied = apply_sharejs_update(
        &lines,
        doc.version,
        update,
        &previous_ops,
        MAX_AGE_OF_OP,
        settings.max_doc_utf16_len,
        settings.timestamp_millis,
    )?;

    let update_user_id = applied
        .applied_ops
        .last()
        .and_then(|update| update.meta.as_ref())
        .and_then(|meta| meta.user_id.clone());
    store
        .commit_document_update(CommittedDocumentUpdate {
            project_id: project_id.to_string(),
            doc_id: doc_id.to_string(),
            doc_lines: serde_json::to_value(&applied.updated_doc_lines)
                .expect("Vec<String> serializes"),
            new_version: applied.version,
            applied_ops: applied.applied_ops.clone(),
            ranges: doc.ranges,
            update_user_id,
        })
        .await?;

    for op in &applied.applied_ops {
        store
            .publish_applied_update(
                project_id,
                doc_id,
                op,
                settings.publish_on_individual_channels,
            )
            .await?;
    }

    Ok(applied)
}

#[derive(Debug, thiserror::Error)]
pub enum DocumentUpdateError {
    #[error("document not found")]
    NotFound,
    #[error("document is locked")]
    DocumentLocked,
    #[error("unsupported OT type: {0}")]
    UnsupportedOtType(String),
    #[error("stored document lines are invalid: {0}")]
    InvalidStoredLines(serde_json::Error),
    #[error(transparent)]
    Redis(#[from] RedisStoreError),
    #[error(transparent)]
    Ot(#[from] OtError),
}

#[cfg(test)]
mod tests {
    use super::*;
    use overleaf_ot::{TextComponent, UpdateMeta, sharejs_hash};
    use std::sync::Mutex;

    #[derive(Default)]
    struct FakeStore {
        doc: Mutex<Option<StoredDoc>>,
        previous: Mutex<Vec<ShareJsUpdate>>,
        committed: Mutex<Option<CommittedDocumentUpdate>>,
        published: Mutex<Vec<PublishedUpdate>>,
        lock_available: Mutex<bool>,
        released_locks: Mutex<usize>,
    }

    #[async_trait]
    impl DocumentUpdateStore for FakeStore {
        async fn try_lock_doc(
            &self,
            doc_id: &str,
        ) -> Result<Option<DocumentLock>, RedisStoreError> {
            if !*self.lock_available.lock().unwrap() {
                return Ok(None);
            }
            Ok(Some(DocumentLock {
                doc_id: doc_id.to_string(),
                key: format!("Blocking:{{{doc_id}}}"),
                token: "fake-token".to_string(),
            }))
        }

        async fn release_doc_lock(&self, _lock: &DocumentLock) -> Result<(), RedisStoreError> {
            *self.released_locks.lock().unwrap() += 1;
            Ok(())
        }

        async fn get_doc_for_update(
            &self,
            _project_id: &str,
            _doc_id: &str,
        ) -> Result<Option<StoredDoc>, RedisStoreError> {
            Ok(self.doc.lock().unwrap().clone())
        }

        async fn get_previous_updates(
            &self,
            _doc_id: &str,
            _start: i64,
            _end: i64,
        ) -> Result<Vec<ShareJsUpdate>, RedisStoreError> {
            Ok(self.previous.lock().unwrap().clone())
        }

        async fn commit_document_update(
            &self,
            update: CommittedDocumentUpdate,
        ) -> Result<(), RedisStoreError> {
            *self.committed.lock().unwrap() = Some(update);
            Ok(())
        }

        async fn publish_applied_update(
            &self,
            project_id: &str,
            doc_id: &str,
            op: &ShareJsUpdate,
            publish_on_individual_channels: bool,
        ) -> Result<PublishedUpdate, RedisStoreError> {
            let published = PublishedUpdate {
                message_id: "fake-message-id".to_string(),
                applied_channel: if publish_on_individual_channels {
                    format!("applied-ops:{doc_id}")
                } else {
                    "applied-ops".to_string()
                },
                applied_blob: serde_json::json!({
                    "project_id": project_id,
                    "doc_id": doc_id,
                    "op": op,
                    "_id": "fake-message-id"
                })
                .to_string(),
                canary_channel: if publish_on_individual_channels {
                    format!("editor-events:{project_id}")
                } else {
                    "editor-events".to_string()
                },
                canary_blob: serde_json::json!({
                    "message": "canary-applied-op"
                })
                .to_string(),
            };
            self.published.lock().unwrap().push(published.clone());
            Ok(published)
        }
    }

    fn stored_doc(lines: Vec<&str>, version: i64) -> StoredDoc {
        StoredDoc {
            id: "doc-id".to_string(),
            lines: serde_json::json!(lines),
            version,
            ranges: serde_json::json!({}),
            pathname: Some("main.tex".to_string()),
            project_history_id: Some("history-id".to_string()),
            unflushed_time: None,
            last_updated_at: None,
            last_updated_by: None,
            history_ranges_support: false,
            resolved_comment_ids: Vec::new(),
        }
    }

    fn insert(text: &str, position: usize) -> TextComponent {
        TextComponent::Insert {
            i: text.to_string(),
            p: position,
            u: None,
        }
    }

    fn update(op: Vec<TextComponent>, version: i64) -> ShareJsUpdate {
        ShareJsUpdate {
            doc: Some("doc-id".to_string()),
            op,
            v: version,
            hash: None,
            dup_if_source: Vec::new(),
            dup: None,
            meta: Some(UpdateMeta {
                user_id: Some("user-1".to_string()),
                ..UpdateMeta::default()
            }),
        }
    }

    #[tokio::test]
    async fn applies_current_update_and_commits_to_store() {
        let store = FakeStore::default();
        *store.lock_available.lock().unwrap() = true;
        *store.doc.lock().unwrap() = Some(stored_doc(vec!["one", "two"], 34));
        let hash = sharejs_hash("onefoo\ntwo");
        let mut incoming = update(vec![insert("foo", 3)], 34);
        incoming.hash = Some(hash);

        let applied = apply_sharejs_update_to_store(
            &store,
            "project-id",
            "doc-id",
            incoming,
            DocumentUpdateSettings {
                max_doc_utf16_len: None,
                timestamp_millis: Some(123),
                publish_on_individual_channels: false,
            },
        )
        .await
        .unwrap();

        assert_eq!(applied.updated_doc_lines, vec!["onefoo", "two"]);
        assert_eq!(applied.version, 35);
        let committed = store.committed.lock().unwrap().clone().unwrap();
        assert_eq!(committed.project_id, "project-id");
        assert_eq!(committed.doc_id, "doc-id");
        assert_eq!(committed.doc_lines, serde_json::json!(["onefoo", "two"]));
        assert_eq!(committed.new_version, 35);
        assert_eq!(committed.update_user_id.as_deref(), Some("user-1"));
        let published = store.published.lock().unwrap();
        assert_eq!(published.len(), 1);
        assert_eq!(published[0].applied_channel, "applied-ops");
        assert_eq!(published[0].canary_channel, "editor-events");
        assert_eq!(*store.released_locks.lock().unwrap(), 1);
    }

    #[tokio::test]
    async fn transforms_stale_update_before_commit() {
        let store = FakeStore::default();
        *store.lock_available.lock().unwrap() = true;
        *store.doc.lock().unwrap() = Some(stored_doc(vec!["aXbc"], 2));
        *store.previous.lock().unwrap() = vec![update(vec![insert("X", 1)], 1)];

        let applied = apply_sharejs_update_to_store(
            &store,
            "project-id",
            "doc-id",
            update(vec![insert("Y", 3)], 1),
            DocumentUpdateSettings {
                max_doc_utf16_len: None,
                timestamp_millis: None,
                publish_on_individual_channels: true,
            },
        )
        .await
        .unwrap();

        assert_eq!(applied.updated_doc_lines, vec!["aXbcY"]);
        assert_eq!(applied.applied_ops[0].v, 2);
        assert_eq!(applied.applied_ops[0].op, vec![insert("Y", 4)]);
        assert_eq!(
            store.published.lock().unwrap()[0].applied_channel,
            "applied-ops:doc-id"
        );
    }

    #[tokio::test]
    async fn does_not_commit_on_duplicate_update() {
        let store = FakeStore::default();
        *store.lock_available.lock().unwrap() = true;
        *store.doc.lock().unwrap() = Some(stored_doc(vec!["aXbc"], 2));
        let mut previous = update(vec![insert("X", 1)], 1);
        previous.meta.as_mut().unwrap().source = Some("source-1".to_string());
        *store.previous.lock().unwrap() = vec![previous];
        let mut incoming = update(vec![insert("Y", 3)], 1);
        incoming.dup_if_source = vec!["source-1".to_string()];

        let error = apply_sharejs_update_to_store(
            &store,
            "project-id",
            "doc-id",
            incoming,
            DocumentUpdateSettings {
                max_doc_utf16_len: None,
                timestamp_millis: None,
                publish_on_individual_channels: false,
            },
        )
        .await
        .unwrap_err();

        assert!(matches!(
            error,
            DocumentUpdateError::Ot(OtError::OpAlreadySubmitted(_))
        ));
        assert!(store.committed.lock().unwrap().is_none());
        assert!(store.published.lock().unwrap().is_empty());
        assert_eq!(*store.released_locks.lock().unwrap(), 1);
    }

    #[tokio::test]
    async fn does_not_read_or_commit_when_document_is_locked() {
        let store = FakeStore::default();
        *store.lock_available.lock().unwrap() = false;

        let error = apply_sharejs_update_to_store(
            &store,
            "project-id",
            "doc-id",
            update(vec![insert("Y", 0)], 1),
            DocumentUpdateSettings {
                max_doc_utf16_len: None,
                timestamp_millis: None,
                publish_on_individual_channels: false,
            },
        )
        .await
        .unwrap_err();

        assert!(matches!(error, DocumentUpdateError::DocumentLocked));
        assert!(store.committed.lock().unwrap().is_none());
        assert_eq!(*store.released_locks.lock().unwrap(), 0);
    }
}
