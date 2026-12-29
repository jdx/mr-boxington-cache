use async_trait::async_trait;
use aws_sdk_s3::{
    Client,
    error::ProvideErrorMetadata,
    primitives::{ByteStream, Length},
    types::{ChecksumAlgorithm, CompletedMultipartUpload, CompletedPart},
};
use futures_util::{StreamExt, TryStreamExt, stream};
use std::path::Path;
use tokio_util::io::ReaderStream;

use super::{Blob, BlobStore, PutOutcome};
use crate::{config::Config, model::Digest};

/// Blobs at least this large are uploaded in parts. One `PutObject` stream
/// moves a few hundred MB slowly enough that the client, still waiting for its
/// answer, gives up.
const MULTIPART_THRESHOLD: u64 = 64 * 1024 * 1024;
/// The smallest part of a multipart upload, unless the blob needs larger ones
/// to fit in the most parts S3 accepts.
const PART_BYTES: u64 = 16 * 1024 * 1024;
const MAX_PARTS: u64 = 10_000;
/// Parts of one blob in flight at once.
const PART_CONCURRENCY: usize = 8;

pub struct S3Store {
    client: Client,
    bucket: String,
    prefix: String,
    multipart_threshold: u64,
    part_bytes: u64,
}

impl S3Store {
    pub async fn new(config: &Config) -> jdx_err::Result<Self> {
        let bucket = config
            .s3_bucket
            .clone()
            .ok_or_else(|| jdx_err::err!("--s3-bucket is required with S3 storage"))?;
        let mut loader = aws_config::defaults(aws_config::BehaviorVersion::latest())
            .region(aws_config::Region::new(config.s3_region.clone()));
        if let Some(endpoint) = &config.s3_endpoint {
            loader = loader.endpoint_url(endpoint);
        }
        let sdk_config = loader.load().await;
        let s3_config = aws_sdk_s3::config::Builder::from(&sdk_config)
            .force_path_style(config.s3_path_style)
            .build();
        Ok(Self {
            client: Client::from_conf(s3_config),
            bucket,
            prefix: config.s3_prefix.trim_matches('/').to_owned(),
            multipart_threshold: MULTIPART_THRESHOLD,
            part_bytes: PART_BYTES,
        })
    }

    fn key(&self, digest: &Digest) -> String {
        format!("{}/blobs/{}", self.prefix, digest.key())
    }

    async fn put_multipart(&self, digest: &Digest, source: &Path) -> jdx_err::Result<PutOutcome> {
        // S3 refuses a conditional write only after receiving all of it, so ask
        // first. An error here, such as the 403 a role without `s3:ListBucket`
        // gets for a missing key, leaves the upload to decide.
        if matches!(self.contains(digest).await, Ok(true)) {
            return Ok(PutOutcome::AlreadyExists);
        }
        let key = self.key(digest);
        let upload = self
            .client
            .create_multipart_upload()
            .bucket(&self.bucket)
            .key(&key)
            .checksum_algorithm(ChecksumAlgorithm::Crc32)
            .send()
            .await?;
        let upload_id = upload
            .upload_id()
            .ok_or_else(|| jdx_err::err!("S3 multipart upload has no upload ID"))?;
        let result = self.upload_parts(digest, source, &key, upload_id).await;
        if !matches!(result, Ok(PutOutcome::Created))
            && let Err(error) = self
                .client
                .abort_multipart_upload()
                .bucket(&self.bucket)
                .key(&key)
                .upload_id(upload_id)
                .send()
                .await
        {
            // A completion that succeeded before its response was lost leaves
            // nothing to abort.
            if !error
                .as_service_error()
                .is_some_and(|error| error.is_no_such_upload())
            {
                tracing::warn!(
                    error = %aws_sdk_s3::error::DisplayErrorContext(&error),
                    %key,
                    "could not abort an S3 multipart upload"
                );
            }
        }
        result
    }

    /// Upload every part of `source` and publish them with a create-only
    /// completion.
    async fn upload_parts(
        &self,
        digest: &Digest,
        source: &Path,
        key: &str,
        upload_id: &str,
    ) -> jdx_err::Result<PutOutcome> {
        let part_bytes = self.part_bytes.max(digest.size.div_ceil(MAX_PARTS));
        let parts = stream::iter(0..digest.size.div_ceil(part_bytes))
            .map(|index| async move {
                let offset = index * part_bytes;
                let body = ByteStream::read_from()
                    .path(source)
                    .offset(offset)
                    .length(Length::Exact(part_bytes.min(digest.size - offset)))
                    .build()
                    .await?;
                let number = i32::try_from(index + 1)?;
                let part = self
                    .client
                    .upload_part()
                    .bucket(&self.bucket)
                    .key(key)
                    .upload_id(upload_id)
                    .part_number(number)
                    .checksum_algorithm(ChecksumAlgorithm::Crc32)
                    .body(body)
                    .send()
                    .await?;
                jdx_err::Ok(
                    CompletedPart::builder()
                        .part_number(number)
                        .set_e_tag(part.e_tag)
                        .set_checksum_crc32(part.checksum_crc32)
                        .build(),
                )
            })
            .buffered(PART_CONCURRENCY)
            .try_collect::<Vec<_>>()
            .await?;
        match self
            .client
            .complete_multipart_upload()
            .bucket(&self.bucket)
            .key(key)
            .upload_id(upload_id)
            .if_none_match("*")
            .multipart_upload(
                CompletedMultipartUpload::builder()
                    .set_parts(Some(parts))
                    .build(),
            )
            .send()
            .await
        {
            Ok(_) => Ok(PutOutcome::Created),
            // Another upload of this blob finished first. S3 answers 412, or
            // 409 while the two overlap, and a retried completion whose first
            // attempt succeeded finds no upload.
            Err(error) => {
                if error
                    .raw_response()
                    .is_some_and(|response| response.status().as_u16() == 412)
                    || matches!(self.contains(digest).await, Ok(true))
                {
                    Ok(PutOutcome::AlreadyExists)
                } else {
                    Err(error.into())
                }
            }
        }
    }
}

#[async_trait]
impl BlobStore for S3Store {
    async fn get(&self, digest: &Digest) -> jdx_err::Result<Option<Blob>> {
        let output = match self
            .client
            .get_object()
            .bucket(&self.bucket)
            .key(self.key(digest))
            .send()
            .await
        {
            Ok(output) => output,
            // Also a 404, but a missing bucket says nothing about the object,
            // and reporting it missing would make the server forget its row.
            Err(error)
                if error.as_service_error().and_then(|e| e.code()) == Some("NoSuchBucket") =>
            {
                return Err(error.into());
            }
            Err(error)
                if error.as_service_error().is_some_and(|e| e.is_no_such_key())
                    || error
                        .raw_response()
                        .is_some_and(|response| response.status().as_u16() == 404) =>
            {
                return Ok(None);
            }
            Err(error) => return Err(error.into()),
        };
        let size = output
            .content_length()
            .and_then(|size| u64::try_from(size).ok())
            .ok_or_else(|| jdx_err::err!("S3 object response is missing content length"))?;
        let stream = ReaderStream::new(output.body.into_async_read()).boxed();
        Ok(Some(Blob { size, stream }))
    }

    async fn contains(&self, digest: &Digest) -> jdx_err::Result<bool> {
        match self
            .client
            .head_object()
            .bucket(&self.bucket)
            .key(self.key(digest))
            .send()
            .await
        {
            Ok(output) => Ok(output
                .content_length()
                .and_then(|size| u64::try_from(size).ok())
                == Some(digest.size)),
            Err(error)
                if error
                    .as_service_error()
                    .is_some_and(|error| error.is_not_found()) =>
            {
                Ok(false)
            }
            Err(error) => Err(error.into()),
        }
    }

    async fn put(&self, digest: &Digest, source: &Path) -> jdx_err::Result<PutOutcome> {
        if digest.size >= self.multipart_threshold {
            return self.put_multipart(digest, source).await;
        }
        let body = ByteStream::from_path(source).await?;
        match self
            .client
            .put_object()
            .bucket(&self.bucket)
            .key(self.key(digest))
            .if_none_match("*")
            .body(body)
            .send()
            .await
        {
            Ok(_) => Ok(PutOutcome::Created),
            Err(error)
                if error
                    .raw_response()
                    .is_some_and(|response| response.status().as_u16() == 412) =>
            {
                Ok(PutOutcome::AlreadyExists)
            }
            Err(error) => Err(error.into()),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::model::Algorithm;
    use aws_sdk_s3::config::{BehaviorVersion, Credentials, Region};

    #[tokio::test]
    async fn writes_large_blobs_in_parts_when_configured() {
        let Ok(endpoint) = std::env::var("MBX_CACHE_TEST_S3_ENDPOINT") else {
            return;
        };
        let client = Client::from_conf(
            aws_sdk_s3::Config::builder()
                .behavior_version(BehaviorVersion::latest())
                .region(Region::new("us-east-1"))
                .endpoint_url(endpoint)
                .credentials_provider(Credentials::new("test", "test", None, None, "test"))
                .force_path_style(true)
                .build(),
        );
        let bucket = format!("mbx-cache-{}", uuid::Uuid::new_v4());
        client.create_bucket().bucket(&bucket).send().await.unwrap();
        // 5 MiB is the smallest part S3 accepts before the last one.
        let part_bytes = 5 * 1024 * 1024;
        let store = S3Store {
            client: client.clone(),
            bucket: bucket.clone(),
            prefix: "v1".to_owned(),
            multipart_threshold: part_bytes,
            part_bytes,
        };
        let content = (0..2 * part_bytes + 1)
            .map(|index| (index % 251) as u8)
            .collect::<Vec<_>>();
        let source = tempfile::NamedTempFile::new().unwrap();
        std::fs::write(source.path(), &content).unwrap();
        let digest = Digest {
            algorithm: Algorithm::Blake3.into(),
            hash: blake3::hash(&content).to_hex().to_string(),
            size: content.len() as u64,
        };

        assert!(!store.contains(&digest).await.unwrap());
        assert_eq!(
            store.put(&digest, source.path()).await.unwrap(),
            PutOutcome::Created
        );
        assert!(store.contains(&digest).await.unwrap());
        let blob = store.get(&digest).await.unwrap().unwrap();
        assert_eq!(blob.size, digest.size);
        let stored = blob.stream.try_collect::<Vec<_>>().await.unwrap().concat();
        assert!(stored == content, "parts were stored out of place");
        assert_eq!(
            store.put(&digest, source.path()).await.unwrap(),
            PutOutcome::AlreadyExists
        );

        // Lose the race: complete an upload after the object already exists.
        let key = store.key(&digest);
        let upload = client
            .create_multipart_upload()
            .bucket(&bucket)
            .key(&key)
            .checksum_algorithm(ChecksumAlgorithm::Crc32)
            .send()
            .await
            .unwrap();
        assert_eq!(
            store
                .upload_parts(&digest, source.path(), &key, upload.upload_id().unwrap())
                .await
                .unwrap(),
            PutOutcome::AlreadyExists
        );
    }
}
