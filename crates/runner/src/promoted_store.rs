//! Promoted document schemas, in the state store (schema sensing design
//! section 5.1).
//!
//! One slot per pipeline and document key (`namespace.table:column`) holds
//! the key's versions, oldest first, written with compare-and-set so two
//! writers (the API and the automatic policy, or an active and a standby
//! server) never give one sequence twice. A version is immutable once stored.

use anyhow::{Context, Result, anyhow};
use schema_sensing::DocSchema;
use serde::{Deserialize, Serialize};
use storage::ArcStorageBackend;

/// The state-store namespace of promoted schemas.
pub const PROMOTED_NS: &str = "sensing_promoted";

/// How many times a promotion retries a lost compare-and-set.
const CAS_RETRIES: usize = 16;

/// Who promoted a version.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum PromotedBy {
    Operator,
    Auto,
}

/// One promoted version of a document key.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PromotedVersion {
    /// 1 for the key's first version, then one more per version.
    pub sequence: u32,
    /// [`DocSchema::fingerprint`].
    pub fingerprint: String,
    pub schema: DocSchema,
    /// The first event commit version this version applies to: an event
    /// uses the last version whose `from_version` is at or below its own
    /// commit version, so a replay uses the version its first delivery
    /// used.
    pub from_version: u64,
    pub promoted_at_ms: i64,
    pub by: PromotedBy,
}

/// The versions of one key, oldest first.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
struct Versions {
    versions: Vec<PromotedVersion>,
}

/// The promoted schemas of one pipeline.
#[derive(Clone)]
pub struct PromotedStore {
    backend: ArcStorageBackend,
    pipeline: String,
}

impl PromotedStore {
    pub fn new(
        backend: ArcStorageBackend,
        pipeline: impl Into<String>,
    ) -> Self {
        Self {
            backend,
            pipeline: pipeline.into(),
        }
    }

    /// The pipeline whose schemas these are.
    pub fn pipeline(&self) -> &str {
        &self.pipeline
    }

    fn slot_key(&self, key: &str) -> String {
        format!("{}/{key}", self.pipeline)
    }

    async fn load(&self, key: &str) -> Result<Option<(u64, Versions)>> {
        let Some((v, bytes)) = self
            .backend
            .slot_get(PROMOTED_NS, &self.slot_key(key))
            .await?
        else {
            return Ok(None);
        };
        let versions = serde_json::from_slice(&bytes)
            .with_context(|| format!("promoted schemas of {key}"))?;
        Ok(Some((v, versions)))
    }

    /// Every version of `key`, oldest first.
    pub async fn versions(&self, key: &str) -> Result<Vec<PromotedVersion>> {
        Ok(self
            .load(key)
            .await?
            .map(|(_, v)| v.versions)
            .unwrap_or_default())
    }

    /// The version an event of `key` at `commit_version` uses.
    pub async fn version_for(
        &self,
        key: &str,
        commit_version: u64,
    ) -> Result<Option<PromotedVersion>> {
        Ok(self
            .versions(key)
            .await?
            .into_iter()
            .rev()
            .find(|v| v.from_version <= commit_version))
    }

    /// Promote `schema` for `key` from `from_version` on. The same schema
    /// as the latest version is not stored again: that version is
    /// returned.
    pub async fn promote(
        &self,
        key: &str,
        schema: DocSchema,
        from_version: u64,
        by: PromotedBy,
    ) -> Result<PromotedVersion> {
        let fingerprint = schema.fingerprint();
        let slot = self.slot_key(key);
        for _ in 0..CAS_RETRIES {
            let current = self.load(key).await?;
            let mut versions =
                current.as_ref().map(|(_, v)| v.clone()).unwrap_or_default();
            if let Some(last) = versions.versions.last() {
                if last.fingerprint == fingerprint {
                    return Ok(last.clone());
                }
            }
            let sequence = versions
                .versions
                .last()
                .map_or(1, |l| l.sequence.saturating_add(1));
            let version = PromotedVersion {
                sequence,
                fingerprint: fingerprint.clone(),
                schema: schema.clone(),
                // Never before the last version's: versions apply in
                // sequence order.
                from_version: versions
                    .versions
                    .last()
                    .map_or(from_version, |l| from_version.max(l.from_version)),
                promoted_at_ms: chrono::Utc::now().timestamp_millis(),
                by,
            };
            versions.versions.push(version.clone());
            let bytes = serde_json::to_vec(&versions)?;
            let written = match current {
                Some((v, _)) => {
                    self.backend.slot_cas(PROMOTED_NS, &slot, v, &bytes).await?
                }
                None => self
                    .backend
                    .slot_create(PROMOTED_NS, &slot, &bytes)
                    .await?
                    .is_some(),
            };
            if written {
                return Ok(version);
            }
        }
        Err(anyhow!(
            "promote {key}: another writer changed its versions {CAS_RETRIES} \
             times in a row"
        ))
    }

    /// Every key of the pipeline with its latest version.
    pub async fn latest(&self) -> Result<Vec<(String, PromotedVersion)>> {
        let prefix = format!("{}/", self.pipeline);
        let mut out = Vec::new();
        let mut cursor: Option<String> = None;
        loop {
            let page = self
                .backend
                .slot_list(
                    PROMOTED_NS,
                    Some(&prefix),
                    cursor.as_deref(),
                    storage::SLOT_LIST_MAX_LIMIT,
                )
                .await?;
            for r in page.records {
                let versions: Versions = serde_json::from_slice(&r.value)
                    .with_context(|| format!("promoted schemas {}", r.key))?;
                if let Some(last) = versions.versions.last() {
                    let key = r.key[prefix.len()..].to_string();
                    out.push((key, last.clone()));
                }
            }
            match page.next_cursor {
                Some(c) => cursor = Some(c),
                None => return Ok(out),
            }
        }
    }

    /// Remove every promoted schema of the pipeline (the pipeline is
    /// deleted).
    pub async fn delete_all(&self) -> Result<()> {
        for (key, _) in self.latest().await? {
            self.backend
                .slot_delete(PROMOTED_NS, &self.slot_key(&key))
                .await?;
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;
    use storage::MemoryStorageBackend;

    fn schema(field: &str) -> DocSchema {
        serde_json::from_value(serde_json::json!({
            "type": "object",
            "fields": {field: {"type": "string"}}
        }))
        .unwrap()
    }

    fn store() -> PromotedStore {
        PromotedStore::new(Arc::new(MemoryStorageBackend::new()), "p")
    }

    /// Sequences count 1, 2, 3 per key; the same schema again is the
    /// latest version, not a new one.
    #[tokio::test]
    async fn sequences_count_per_key_and_a_repeat_is_not_stored() {
        let s = store();
        let a = s.promote("db.t:doc", schema("a"), 10, PromotedBy::Operator);
        assert_eq!(a.await.unwrap().sequence, 1);
        let again = s
            .promote("db.t:doc", schema("a"), 20, PromotedBy::Auto)
            .await
            .unwrap();
        assert_eq!((again.sequence, again.from_version), (1, 10));
        let b = s
            .promote("db.t:doc", schema("b"), 30, PromotedBy::Auto)
            .await
            .unwrap();
        assert_eq!(b.sequence, 2);
        let other = s
            .promote("db.u:doc", schema("a"), 5, PromotedBy::Operator)
            .await
            .unwrap();
        assert_eq!(other.sequence, 1);
        assert_eq!(s.versions("db.t:doc").await.unwrap().len(), 2);
        let latest = s.latest().await.unwrap();
        assert_eq!(latest.len(), 2);
    }

    /// An event uses the last version whose start is at or below its commit
    /// version: the same one on a replay.
    #[tokio::test]
    async fn an_event_uses_the_version_of_its_commit_version() {
        let s = store();
        s.promote("k", schema("a"), 100, PromotedBy::Operator)
            .await
            .unwrap();
        s.promote("k", schema("b"), 200, PromotedBy::Operator)
            .await
            .unwrap();
        let seq = |v: Option<PromotedVersion>| v.map(|v| v.sequence);
        assert_eq!(seq(s.version_for("k", 99).await.unwrap()), None);
        assert_eq!(seq(s.version_for("k", 100).await.unwrap()), Some(1));
        assert_eq!(seq(s.version_for("k", 199).await.unwrap()), Some(1));
        assert_eq!(seq(s.version_for("k", 500).await.unwrap()), Some(2));
    }

    /// Writers racing on one key never share a sequence.
    #[tokio::test]
    async fn concurrent_promotions_never_share_a_sequence() {
        let s = store();
        let tasks: Vec<_> = (0..8)
            .map(|i| {
                let s = s.clone();
                tokio::spawn(async move {
                    s.promote(
                        "k",
                        schema(&format!("f{i}")),
                        i,
                        PromotedBy::Auto,
                    )
                    .await
                    .unwrap()
                    .sequence
                })
            })
            .collect();
        let mut seqs = Vec::new();
        for t in tasks {
            seqs.push(t.await.unwrap());
        }
        seqs.sort();
        assert_eq!(seqs, (1..=8).collect::<Vec<u32>>());
    }
}
