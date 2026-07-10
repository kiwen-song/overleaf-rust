use overleaf_config::RedisConfig;
use overleaf_ot::ShareJsUpdate;
use redis::aio::ConnectionManager;
use redis::{AsyncCommands, RedisResult};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use sha1::{Digest, Sha1};

pub const DOC_OPS_TTL_SECONDS: u64 = 60 * 60;
pub const DOC_OPS_MAX_LENGTH: isize = 100;
const PROJECT_BLOCK_TTL_SECONDS: u64 = 30;
const DOC_LOCK_TTL_SECONDS: u64 = 30;
const LOCK_ACQUIRE_SLOW_MS: i64 = 5_000;
const UNLOCK_SCRIPT: &str = r#"
if redis.call("get", KEYS[1]) == ARGV[1] then
  return redis.call("del", KEYS[1])
else
  return 0
end
"#;

#[derive(Clone)]
pub struct RedisStore {
    connection: ConnectionManager,
    pubsub_connection: ConnectionManager,
}

impl RedisStore {
    pub async fn connect(config: &RedisConfig) -> RedisResult<Self> {
        Self::connect_with_pubsub(config, config).await
    }

    pub async fn connect_with_pubsub(
        config: &RedisConfig,
        pubsub_config: &RedisConfig,
    ) -> RedisResult<Self> {
        let client = redis::Client::open(config.url())?;
        let connection = client.get_connection_manager().await?;
        let pubsub_client = redis::Client::open(pubsub_config.url())?;
        let pubsub_connection = pubsub_client.get_connection_manager().await?;
        Ok(Self {
            connection,
            pubsub_connection,
        })
    }

    pub async fn health_check(&self) -> RedisResult<()> {
        let mut connection = self.connection.clone();
        let pong: String = redis::cmd("PING").query_async(&mut connection).await?;
        if pong == "PONG" {
            Ok(())
        } else {
            Err(redis::RedisError::from((
                redis::ErrorKind::ResponseError,
                "unexpected Redis PING response",
            )))
        }
    }

    pub async fn try_lock_doc(
        &self,
        doc_id: &str,
    ) -> Result<Option<DocumentLock>, RedisStoreError> {
        let token = new_lock_token(doc_id);
        let key = blocking_key(doc_id);
        let started_at = current_unix_millis();
        let mut connection = self.connection.clone();
        let result: Option<String> = redis::cmd("SET")
            .arg(&key)
            .arg(&token)
            .arg("EX")
            .arg(DOC_LOCK_TTL_SECONDS)
            .arg("NX")
            .query_async(&mut connection)
            .await?;

        if result.as_deref() != Some("OK") {
            return Ok(None);
        }

        let lock = DocumentLock {
            doc_id: doc_id.to_string(),
            key,
            token,
        };
        if current_unix_millis() - started_at > LOCK_ACQUIRE_SLOW_MS {
            self.release_doc_lock(&lock).await?;
            return Ok(None);
        }
        Ok(Some(lock))
    }

    pub async fn release_doc_lock(&self, lock: &DocumentLock) -> Result<(), RedisStoreError> {
        let mut connection = self.connection.clone();
        let released: i64 = redis::cmd("EVAL")
            .arg(UNLOCK_SCRIPT)
            .arg(1)
            .arg(&lock.key)
            .arg(&lock.token)
            .query_async(&mut connection)
            .await?;
        if released == 1 {
            Ok(())
        } else {
            Err(RedisStoreError::LockExpired {
                doc_id: lock.doc_id.clone(),
            })
        }
    }

    pub async fn check_doc_lock_free(&self, doc_id: &str) -> RedisResult<bool> {
        let mut connection = self.connection.clone();
        let exists: bool = connection.exists(blocking_key(doc_id)).await?;
        Ok(!exists)
    }

    pub async fn get_doc(
        &self,
        project_id: &str,
        doc_id: &str,
    ) -> Result<Option<StoredDoc>, RedisStoreError> {
        let mut connection = self.connection.clone();
        let keys = [
            doc_lines(doc_id),
            doc_version(doc_id),
            doc_hash(doc_id),
            project_key(doc_id),
            ranges(doc_id),
            pathname(doc_id),
            project_history_id(doc_id),
            unflushed_time(doc_id),
            last_updated_at(doc_id),
            last_updated_by(doc_id),
        ];

        let values: Vec<Option<String>> = redis::cmd("MGET")
            .arg(&keys[..])
            .query_async(&mut connection)
            .await?;

        let Some(lines_json) = values.first().and_then(Clone::clone) else {
            return Ok(None);
        };

        let version = values
            .get(1)
            .and_then(Clone::clone)
            .and_then(|value| value.parse::<i64>().ok())
            .unwrap_or(0);
        if version == 0 {
            return Ok(None);
        }

        if let Some(doc_project_id) = values.get(3).and_then(Clone::clone)
            && doc_project_id != project_id
        {
            return Ok(None);
        }

        let lines = serde_json::from_str(&lines_json)?;
        let ranges = deserialize_ranges(values.get(4).and_then(Clone::clone))?;
        let history_ranges_support: bool = connection
            .sismember(history_ranges_support(), doc_id)
            .await
            .unwrap_or(false);
        let resolved_comment_ids: Vec<String> = connection
            .smembers(resolved_comment_ids(doc_id))
            .await
            .unwrap_or_default();

        Ok(Some(StoredDoc {
            id: doc_id.to_string(),
            lines,
            version,
            ranges,
            pathname: values.get(5).and_then(Clone::clone),
            project_history_id: values.get(6).and_then(Clone::clone),
            unflushed_time: values.get(7).and_then(Clone::clone),
            last_updated_at: values.get(8).and_then(Clone::clone),
            last_updated_by: values.get(9).and_then(Clone::clone),
            history_ranges_support,
            resolved_comment_ids,
        }))
    }

    pub async fn put_doc_in_memory(
        &self,
        project_id: &str,
        doc_id: &str,
        doc: &PersistedDoc,
    ) -> Result<(), RedisStoreError> {
        let mut connection = self.connection.clone();
        let doc_lines_json = serde_json::to_string(&doc.lines)?;
        let ranges_json = serialize_ranges(&doc.ranges)?;
        let hash = compute_hash(&doc_lines_json);
        let project_blocked: bool = connection.exists(project_block(project_id)).await?;
        let _: usize = connection.sadd(docs_in_project(project_id), doc_id).await?;
        if project_blocked {
            return Err(RedisStoreError::ProjectBlocked);
        }

        let mut pipe = redis::pipe();
        pipe.atomic()
            .cmd("MSET")
            .arg(doc_lines(doc_id))
            .arg(doc_lines_json)
            .arg(project_key(doc_id))
            .arg(project_id)
            .arg(doc_version(doc_id))
            .arg(doc.version)
            .arg(doc_hash(doc_id))
            .arg(hash)
            .arg(pathname(doc_id))
            .arg(doc.pathname.as_deref().unwrap_or_default())
            .arg(project_history_id(doc_id))
            .arg(doc.project_history_id.as_deref().unwrap_or_default())
            .ignore();

        match ranges_json {
            Some(json) => {
                pipe.cmd("SET").arg(ranges(doc_id)).arg(json).ignore();
            }
            None => {
                pipe.cmd("DEL").arg(ranges(doc_id)).ignore();
            }
        }

        if doc.history_ranges_support {
            pipe.cmd("SADD")
                .arg(history_ranges_support())
                .arg(doc_id)
                .ignore();
            if !doc.resolved_comment_ids.is_empty() {
                pipe.cmd("SADD")
                    .arg(resolved_comment_ids(doc_id))
                    .arg(&doc.resolved_comment_ids)
                    .ignore();
            }
        } else {
            pipe.cmd("SREM")
                .arg(history_ranges_support())
                .arg(doc_id)
                .ignore();
        }

        pipe.query_async::<()>(&mut connection).await?;
        Ok(())
    }

    pub async fn get_previous_doc_ops(
        &self,
        doc_id: &str,
        start: i64,
        end: i64,
    ) -> Result<Vec<Value>, RedisStoreError> {
        if start == end {
            return Ok(Vec::new());
        }

        let mut connection = self.connection.clone();
        let length: i64 = connection.llen(doc_ops(doc_id)).await?;
        let version: i64 = connection
            .get::<_, Option<String>>(doc_version(doc_id))
            .await?
            .and_then(|value| value.parse().ok())
            .unwrap_or(0);
        let first_version_in_redis = version - length;
        if start < first_version_in_redis || end > version {
            return Err(RedisStoreError::OpRangeNotAvailable);
        }

        let redis_start = start - first_version_in_redis;
        let redis_end = if end > -1 {
            end - first_version_in_redis
        } else {
            end
        };
        let json_ops: Vec<String> = connection
            .lrange(doc_ops(doc_id), redis_start as isize, redis_end as isize)
            .await?;
        json_ops
            .into_iter()
            .map(|op| serde_json::from_str(&op).map_err(RedisStoreError::from))
            .collect()
    }

    pub async fn get_previous_sharejs_updates(
        &self,
        doc_id: &str,
        start: i64,
        end: i64,
    ) -> Result<Vec<ShareJsUpdate>, RedisStoreError> {
        let ops = self.get_previous_doc_ops(doc_id, start, end).await?;
        ops.into_iter()
            .map(serde_json::from_value)
            .collect::<Result<Vec<_>, _>>()
            .map_err(RedisStoreError::from)
    }

    pub async fn update_document(&self, update: DocumentUpdate<'_>) -> Result<(), RedisStoreError> {
        let current_version = self.get_doc_version(update.doc_id).await?;
        if current_version + update.applied_ops.len() as i64 != update.new_version {
            return Err(RedisStoreError::VersionMismatch {
                current_version,
                new_version: update.new_version,
                ops_length: update.applied_ops.len(),
            });
        }

        let doc_lines_json = serde_json::to_string(update.doc_lines)?;
        let ranges_json = serialize_ranges(update.ranges)?;
        let new_hash = compute_hash(&doc_lines_json);
        let json_ops = update
            .applied_ops
            .iter()
            .map(serde_json::to_string)
            .collect::<Result<Vec<_>, _>>()?;

        let mut connection = self.connection.clone();
        let now = current_unix_millis();
        let mut pipe = redis::pipe();
        pipe.atomic()
            .cmd("MSET")
            .arg(doc_lines(update.doc_id))
            .arg(doc_lines_json)
            .arg(doc_version(update.doc_id))
            .arg(update.new_version)
            .arg(doc_hash(update.doc_id))
            .arg(new_hash)
            .arg(last_updated_at(update.doc_id))
            .arg(now)
            .arg(last_updated_by(update.doc_id))
            .arg(update.update_user_id.unwrap_or_default())
            .ignore();

        match ranges_json {
            Some(json) => {
                pipe.cmd("SET")
                    .arg(ranges(update.doc_id))
                    .arg(json)
                    .ignore();
            }
            None => {
                pipe.cmd("DEL").arg(ranges(update.doc_id)).ignore();
            }
        }

        pipe.cmd("LTRIM")
            .arg(doc_ops(update.doc_id))
            .arg(-DOC_OPS_MAX_LENGTH)
            .arg(-1)
            .ignore();
        if !json_ops.is_empty() {
            pipe.cmd("RPUSH")
                .arg(doc_ops(update.doc_id))
                .arg(json_ops)
                .ignore();
            pipe.cmd("EXPIRE")
                .arg(doc_ops(update.doc_id))
                .arg(DOC_OPS_TTL_SECONDS)
                .ignore();
        }
        pipe.cmd("SET")
            .arg(unflushed_time(update.doc_id))
            .arg(now)
            .arg("NX")
            .ignore();

        pipe.query_async::<()>(&mut connection).await?;

        // Keep the project/doc mapping fresh for callers that list project docs.
        let _: usize = connection
            .sadd(docs_in_project(update.project_id), update.doc_id)
            .await?;
        Ok(())
    }

    pub async fn publish_applied_update(
        &self,
        project_id: &str,
        doc_id: &str,
        op: &ShareJsUpdate,
        publish_on_individual_channels: bool,
    ) -> Result<PublishedUpdate, RedisStoreError> {
        let message_id = new_message_id();
        let applied_payload = AppliedOpsPayload {
            project_id,
            doc_id,
            op,
            id: &message_id,
        };
        let applied_blob = serde_json::to_string(&applied_payload)?;
        let applied_channel = if publish_on_individual_channels {
            format!("applied-ops:{doc_id}")
        } else {
            "applied-ops".to_string()
        };

        let canary_payload = CanaryEnvelope {
            message: "canary-applied-op",
            payload: CanaryPayload {
                ack: serde_json::to_string(&CanaryAck {
                    v: op.v,
                    doc: doc_id,
                })?
                .len(),
                broadcast: if op.dup == Some(true) {
                    0
                } else {
                    serde_json::to_string(op)?.len()
                },
                doc_id,
                project_id,
                source: op.meta.as_ref().and_then(|meta| meta.source.as_deref()),
            },
        };
        let canary_blob = serde_json::to_string(&canary_payload)?;
        let canary_channel = if publish_on_individual_channels {
            format!("editor-events:{project_id}")
        } else {
            "editor-events".to_string()
        };

        let mut connection = self.pubsub_connection.clone();
        let _: usize = connection
            .publish(applied_channel.clone(), applied_blob.clone())
            .await?;
        let _: usize = connection
            .publish(canary_channel.clone(), canary_blob.clone())
            .await?;

        Ok(PublishedUpdate {
            message_id,
            applied_channel,
            applied_blob,
            canary_channel,
            canary_blob,
        })
    }

    pub async fn clear_project_state(&self, project_id: &str) -> RedisResult<()> {
        let mut connection = self.connection.clone();
        connection.del(project_state(project_id)).await
    }

    pub async fn check_or_set_project_state(
        &self,
        project_id: &str,
        new_state: Option<&str>,
    ) -> RedisResult<bool> {
        let Some(new_state) = new_state else {
            return Ok(false);
        };
        let mut connection = self.connection.clone();
        let old_state: Option<String> = redis::cmd("GETSET")
            .arg(project_state(project_id))
            .arg(new_state)
            .query_async(&mut connection)
            .await?;
        let _: bool = connection
            .expire(project_state(project_id), 30 * 60)
            .await?;
        Ok(old_state.as_deref().is_some_and(|old| old != new_state))
    }

    pub async fn get_project_doc_ids(&self, project_id: &str) -> RedisResult<Vec<String>> {
        let mut connection = self.connection.clone();
        connection.smembers(docs_in_project(project_id)).await
    }

    pub async fn get_project_last_updated_at(&self, project_id: &str) -> RedisResult<Option<i64>> {
        let doc_ids = self.get_project_doc_ids(project_id).await?;
        let mut timestamps = Vec::new();
        let mut connection = self.connection.clone();
        for doc_id in doc_ids {
            if let Some(timestamp) = connection
                .get::<_, Option<String>>(last_updated_at(&doc_id))
                .await?
                .and_then(|value| value.parse::<i64>().ok())
            {
                timestamps.push(timestamp);
            }
        }
        timestamps.sort_unstable();
        Ok(timestamps.pop())
    }

    pub async fn get_project_ranges(
        &self,
        project_id: &str,
    ) -> Result<Vec<ProjectRanges>, RedisStoreError> {
        let doc_ids = self.get_project_doc_ids(project_id).await?;
        let mut connection = self.connection.clone();
        let mut docs = Vec::with_capacity(doc_ids.len());
        for doc_id in doc_ids {
            let raw: Option<String> = connection.get(ranges(&doc_id)).await?;
            docs.push(ProjectRanges {
                id: doc_id,
                ranges: deserialize_ranges(raw)?,
            });
        }
        Ok(docs)
    }

    pub async fn block_project(&self, project_id: &str) -> RedisResult<bool> {
        let mut connection = self.connection.clone();
        let _: () = connection
            .set_ex(project_block(project_id), "1", PROJECT_BLOCK_TTL_SECONDS)
            .await?;
        let docs_in_project: usize = connection.scard(docs_in_project(project_id)).await?;
        if docs_in_project > 0 {
            let _: usize = connection.del(project_block(project_id)).await?;
            return Ok(false);
        }
        Ok(true)
    }

    pub async fn unblock_project(&self, project_id: &str) -> RedisResult<bool> {
        let mut connection = self.connection.clone();
        let removed: usize = connection.del(project_block(project_id)).await?;
        Ok(removed == 1)
    }

    async fn get_doc_version(&self, doc_id: &str) -> RedisResult<i64> {
        let mut connection = self.connection.clone();
        Ok(connection
            .get::<_, Option<String>>(doc_version(doc_id))
            .await?
            .and_then(|value| value.parse().ok())
            .unwrap_or(0))
    }
}

#[derive(Debug, Clone, Serialize)]
pub struct StoredDoc {
    pub id: String,
    pub lines: Value,
    pub version: i64,
    pub ranges: Value,
    pub pathname: Option<String>,
    pub project_history_id: Option<String>,
    pub unflushed_time: Option<String>,
    pub last_updated_at: Option<String>,
    pub last_updated_by: Option<String>,
    pub history_ranges_support: bool,
    pub resolved_comment_ids: Vec<String>,
}

impl StoredDoc {
    pub fn ot_type(&self) -> &'static str {
        if self.lines.is_array() {
            "sharejs-text-ot"
        } else {
            "history-ot"
        }
    }
}

#[derive(Debug, Clone, Deserialize)]
pub struct PersistedDoc {
    pub lines: Value,
    pub version: i64,
    #[serde(default)]
    pub ranges: Value,
    #[serde(default)]
    pub pathname: Option<String>,
    #[serde(rename = "projectHistoryId", default)]
    pub project_history_id: Option<String>,
    #[serde(rename = "historyRangesSupport", default)]
    pub history_ranges_support: bool,
    #[serde(rename = "resolvedCommentIds", default)]
    pub resolved_comment_ids: Vec<String>,
}

#[derive(Debug, Serialize)]
pub struct ProjectRanges {
    pub id: String,
    pub ranges: Value,
}

pub struct DocumentUpdate<'a> {
    pub project_id: &'a str,
    pub doc_id: &'a str,
    pub doc_lines: &'a Value,
    pub new_version: i64,
    pub applied_ops: &'a [ShareJsUpdate],
    pub ranges: &'a Value,
    pub update_user_id: Option<&'a str>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DocumentLock {
    pub doc_id: String,
    pub key: String,
    pub token: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PublishedUpdate {
    pub message_id: String,
    pub applied_channel: String,
    pub applied_blob: String,
    pub canary_channel: String,
    pub canary_blob: String,
}

#[derive(Serialize)]
struct AppliedOpsPayload<'a> {
    project_id: &'a str,
    doc_id: &'a str,
    op: &'a ShareJsUpdate,
    #[serde(rename = "_id")]
    id: &'a str,
}

#[derive(Serialize)]
struct CanaryEnvelope<'a> {
    message: &'a str,
    payload: CanaryPayload<'a>,
}

#[derive(Serialize)]
struct CanaryPayload<'a> {
    ack: usize,
    broadcast: usize,
    #[serde(rename = "docId")]
    doc_id: &'a str,
    #[serde(rename = "projectId")]
    project_id: &'a str,
    source: Option<&'a str>,
}

#[derive(Serialize)]
struct CanaryAck<'a> {
    v: i64,
    doc: &'a str,
}

#[derive(Debug, thiserror::Error)]
pub enum RedisStoreError {
    #[error(transparent)]
    Redis(#[from] redis::RedisError),
    #[error(transparent)]
    Json(#[from] serde_json::Error),
    #[error("document ops range is not loaded in redis")]
    OpRangeNotAvailable,
    #[error("project is blocked from loading docs")]
    ProjectBlocked,
    #[error("version mismatch: current {current_version}, new {new_version}, ops {ops_length}")]
    VersionMismatch {
        current_version: i64,
        new_version: i64,
        ops_length: usize,
    },
    #[error("document lock expired before release: {doc_id}")]
    LockExpired { doc_id: String },
}

pub fn doc_lines(doc_id: &str) -> String {
    format!("doclines:{{{doc_id}}}")
}

pub fn doc_ops(doc_id: &str) -> String {
    format!("DocOps:{{{doc_id}}}")
}

pub fn doc_version(doc_id: &str) -> String {
    format!("DocVersion:{{{doc_id}}}")
}

pub fn doc_hash(doc_id: &str) -> String {
    format!("DocHash:{{{doc_id}}}")
}

pub fn project_key(doc_id: &str) -> String {
    format!("ProjectId:{{{doc_id}}}")
}

pub fn docs_in_project(project_id: &str) -> String {
    format!("DocsIn:{{{project_id}}}")
}

pub fn ranges(doc_id: &str) -> String {
    format!("Ranges:{{{doc_id}}}")
}

pub fn unflushed_time(doc_id: &str) -> String {
    format!("UnflushedTime:{{{doc_id}}}")
}

pub fn pathname(doc_id: &str) -> String {
    format!("Pathname:{{{doc_id}}}")
}

pub fn project_history_id(doc_id: &str) -> String {
    format!("ProjectHistoryId:{{{doc_id}}}")
}

pub fn project_state(project_id: &str) -> String {
    format!("ProjectState:{{{project_id}}}")
}

pub fn project_block(project_id: &str) -> String {
    format!("ProjectBlock:{{{project_id}}}")
}

pub fn blocking_key(doc_id: &str) -> String {
    format!("Blocking:{{{doc_id}}}")
}

pub fn pending_updates(doc_id: &str) -> String {
    format!("PendingUpdates:{{{doc_id}}}")
}

pub fn last_updated_by(doc_id: &str) -> String {
    format!("lastUpdatedBy:{{{doc_id}}}")
}

pub fn last_updated_at(doc_id: &str) -> String {
    format!("lastUpdatedAt:{{{doc_id}}}")
}

pub fn resolved_comment_ids(doc_id: &str) -> String {
    format!("ResolvedCommentIds:{{{doc_id}}}")
}

pub fn history_ranges_support() -> &'static str {
    "HistoryRangesSupport"
}

fn serialize_ranges(ranges: &Value) -> Result<Option<String>, serde_json::Error> {
    if ranges.is_null() || ranges.as_object().is_some_and(|object| object.is_empty()) {
        return Ok(None);
    }
    serde_json::to_string(ranges).map(Some)
}

fn deserialize_ranges(raw: Option<String>) -> Result<Value, serde_json::Error> {
    match raw.as_deref() {
        None | Some("") => Ok(serde_json::json!({})),
        Some(value) => serde_json::from_str(value),
    }
}

fn compute_hash(doc_lines: &str) -> String {
    format!("{:x}", Sha1::digest(doc_lines.as_bytes()))
}

fn current_unix_millis() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .expect("system clock is before Unix epoch")
        .as_millis() as i64
}

fn new_lock_token(doc_id: &str) -> String {
    static COUNTER: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
    let count = COUNTER.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    let mut hasher = Sha1::new();
    hasher.update(doc_id.as_bytes());
    hasher.update(current_unix_millis().to_string().as_bytes());
    hasher.update(std::process::id().to_string().as_bytes());
    hasher.update(count.to_string().as_bytes());
    format!("{:x}", hasher.finalize())
}

fn new_message_id() -> String {
    static COUNTER: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
    let count = COUNTER.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    let host = std::env::var("HOSTNAME")
        .or_else(|_| std::env::var("COMPUTERNAME"))
        .unwrap_or_else(|_| "unknown-host".to_string());
    format!("doc:{host}:{}-{count}", std::process::id())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn key_schema_matches_node_document_updater() {
        assert_eq!(doc_lines("abc"), "doclines:{abc}");
        assert_eq!(doc_ops("abc"), "DocOps:{abc}");
        assert_eq!(doc_version("abc"), "DocVersion:{abc}");
        assert_eq!(docs_in_project("project"), "DocsIn:{project}");
        assert_eq!(pending_updates("abc"), "PendingUpdates:{abc}");
        assert_eq!(blocking_key("abc"), "Blocking:{abc}");
    }

    #[test]
    fn empty_ranges_are_not_serialized() {
        assert_eq!(serialize_ranges(&serde_json::json!({})).unwrap(), None);
        assert_eq!(deserialize_ranges(None).unwrap(), serde_json::json!({}));
    }

    #[test]
    fn redis_doc_hash_matches_node_sha1_of_serialized_lines() {
        assert_eq!(
            compute_hash("[\"onefoo\",\"two\"]"),
            "01537a3b4438a6e4dc8dd161d083241442f73917"
        );
    }

    #[test]
    fn lock_tokens_are_unique_for_repeated_attempts() {
        assert_ne!(new_lock_token("doc-id"), new_lock_token("doc-id"));
    }
}
