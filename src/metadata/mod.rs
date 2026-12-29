mod memory;
mod postgres;

use crate::model::{ActionResult, Digest, TaskActionManifest};
use crate::storage::PutOutcome;
use async_trait::async_trait;

pub use memory::MemoryMetadata;
pub use postgres::PostgresMetadata;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CommitOutcome {
    Created,
    AlreadyExists,
    Conflict,
}

pub struct ManifestRecord {
    pub etag: String,
    pub manifest: TaskActionManifest,
}

/// What a metadata sweep removed.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct SweepOutcome {
    pub blobs: u64,
    pub action_results: u64,
    pub manifests: u64,
}

/// Connections of a metadata pool, read when metrics are scraped.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct PoolStats {
    pub max: u32,
    pub open: u32,
    pub idle: usize,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ManifestCommitOutcome {
    Created,
    Updated,
    PreconditionFailed,
}

#[async_trait]
pub trait MetadataStore: Send + Sync {
    async fn visible_blobs(
        &self,
        namespace: &str,
        digests: &[Digest],
    ) -> jdx_err::Result<Vec<Digest>>;
    async fn blob_visible(&self, namespace: &str, digest: &Digest) -> jdx_err::Result<bool> {
        Ok(!self
            .visible_blobs(namespace, std::slice::from_ref(digest))
            .await?
            .is_empty())
    }
    /// Record that a namespace holds this blob.
    ///
    /// `stored` is what the upload did to the object, and it decides whether
    /// the recorded age restarts. A `Created` object's age in storage starts
    /// now; an `AlreadyExists` one keeps the age it already had, because the
    /// put was refused and the object was not rewritten. Moving metadata
    /// forward for an object that did not move is what leaves a row outliving
    /// the object a lifecycle rule expires.
    async fn register_blob(
        &self,
        namespace: &str,
        digest: &Digest,
        stored: PutOutcome,
    ) -> jdx_err::Result<()>;
    /// Forget that a namespace holds a blob storage no longer has.
    ///
    /// A lifecycle rule or an operator can delete an object while its row
    /// still says it is there, and a client told a blob exists never uploads
    /// it again. Dropping the row makes the next missing-blob query report it,
    /// whatever the retention and sweep ages are.
    async fn forget_blob(&self, namespace: &str, digest: &Digest) -> jdx_err::Result<()>;
    /// Record that these blobs were served to a client.
    ///
    /// `namespace_blobs.last_accessed_at` otherwise only ever holds the time a
    /// blob was uploaded, which would make a future garbage collector evict the
    /// blobs a build depends on most. Recording an access is best-effort and
    /// must never fail a read; stores without durable metadata do nothing.
    async fn touch_blobs(&self, _namespace: &str, _digests: &[Digest]) -> jdx_err::Result<()> {
        Ok(())
    }
    async fn get(&self, namespace: &str, action: &Digest) -> jdx_err::Result<Option<ActionResult>>;
    /// Look up several action results at once, returning only the ones held.
    ///
    /// A client asking about a whole build's actions would otherwise cost one
    /// query per action. The default implementation is the loop that describes,
    /// which a store with no way to ask for many rows at once cannot improve on.
    async fn get_batch(
        &self,
        namespace: &str,
        actions: &[Digest],
    ) -> jdx_err::Result<Vec<ActionResult>> {
        let mut results = Vec::new();
        for action in actions {
            if let Some(result) = self.get(namespace, action).await? {
                results.push(result);
            }
        }
        Ok(results)
    }
    /// Which of these actions have a result in this namespace.
    ///
    /// The same question as [`Self::get_batch`] without reading the results,
    /// for a manifest that can name thousands of actions.
    async fn held_actions(
        &self,
        namespace: &str,
        actions: &[Digest],
    ) -> jdx_err::Result<Vec<Digest>> {
        let mut held = Vec::new();
        for action in actions {
            if self.get(namespace, action).await?.is_some() {
                held.push(action.clone());
            }
        }
        Ok(held)
    }
    async fn commit(
        &self,
        namespace: &str,
        action: &Digest,
        result: &ActionResult,
    ) -> jdx_err::Result<CommitOutcome>;
    async fn get_manifest(
        &self,
        namespace: &str,
        key: &Digest,
    ) -> jdx_err::Result<Option<ManifestRecord>>;
    async fn commit_manifest(
        &self,
        namespace: &str,
        key: &Digest,
        expected_etag: Option<&str>,
        etag: &str,
        manifest: &TaskActionManifest,
    ) -> jdx_err::Result<ManifestCommitOutcome>;
    /// Drop metadata for objects storage has already expired.
    ///
    /// Stores without durable metadata have nothing to sweep.
    async fn sweep(&self, _older_than_days: u32) -> jdx_err::Result<SweepOutcome> {
        Ok(SweepOutcome::default())
    }
    /// Stores without a connection pool have nothing to report.
    fn pool_stats(&self) -> Option<PoolStats> {
        None
    }
}

pub async fn from_url(
    url: &str,
    max_connections: u32,
    acquire_timeout: std::time::Duration,
    max_lifetime: Option<std::time::Duration>,
) -> jdx_err::Result<std::sync::Arc<dyn MetadataStore>> {
    if url == "memory://" {
        Ok(std::sync::Arc::new(MemoryMetadata::default()))
    } else {
        Ok(std::sync::Arc::new(
            PostgresMetadata::connect(url, max_connections, acquire_timeout, max_lifetime).await?,
        ))
    }
}
