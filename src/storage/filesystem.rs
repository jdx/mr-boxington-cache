use async_trait::async_trait;
use futures_util::StreamExt;
use std::path::{Path, PathBuf};
use tokio_util::io::ReaderStream;

use super::{Blob, BlobStore, PutOutcome};
use crate::model::Digest;

pub struct FilesystemStore {
    root: PathBuf,
}

impl FilesystemStore {
    pub async fn new(root: &Path) -> jdx_err::Result<Self> {
        tokio::fs::create_dir_all(root.join("blobs")).await?;
        Ok(Self {
            root: root.to_owned(),
        })
    }

    fn path(&self, digest: &Digest) -> jdx_err::Result<PathBuf> {
        digest
            .validate()
            .map_err(|error| jdx_err::err!(error.to_string()))?;
        let algorithm = digest
            .algorithm_kind()
            .map_err(|error| jdx_err::err!(error.to_string()))?;
        Ok(self
            .root
            .join("blobs")
            .join(algorithm.as_str())
            .join(&digest.hash[..2])
            .join(&digest.hash)
            .join(digest.size.to_string()))
    }
}

#[async_trait]
impl BlobStore for FilesystemStore {
    async fn get(&self, digest: &Digest) -> jdx_err::Result<Option<Blob>> {
        let file = match tokio::fs::File::open(self.path(digest)?).await {
            Ok(file) => file,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(None),
            Err(error) => return Err(error.into()),
        };
        let size = file.metadata().await?.len();
        Ok(Some(Blob {
            size,
            stream: ReaderStream::new(file).boxed(),
        }))
    }

    async fn contains(&self, digest: &Digest) -> jdx_err::Result<bool> {
        match tokio::fs::metadata(self.path(digest)?).await {
            Ok(metadata) => Ok(metadata.len() == digest.size),
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(false),
            Err(error) => Err(error.into()),
        }
    }

    async fn put(&self, digest: &Digest, source: &Path) -> jdx_err::Result<PutOutcome> {
        let destination = self.path(digest)?;
        if tokio::fs::try_exists(&destination).await? {
            return Ok(PutOutcome::AlreadyExists);
        }
        tokio::fs::create_dir_all(destination.parent().expect("blob path has parent")).await?;
        let staging =
            tempfile::NamedTempFile::new_in(destination.parent().expect("blob path has parent"))?;
        tokio::fs::copy(source, staging.path()).await?;
        // Without this, a crash can leave the rename durable but the data not,
        // and a truncated file under its final name is never replaced: every
        // later put sees it and answers AlreadyExists. The handle opened before
        // the copy also reports write errors the copy's own handle hit, and it
        // is writable, which Windows needs to flush.
        tokio::fs::File::from_std(staging.as_file().try_clone()?)
            .sync_all()
            .await?;
        match staging.persist_noclobber(&destination) {
            Ok(_) => Ok(PutOutcome::Created),
            Err(error) if error.error.kind() == std::io::ErrorKind::AlreadyExists => {
                Ok(PutOutcome::AlreadyExists)
            }
            Err(error) => Err(error.error.into()),
        }
    }
}
