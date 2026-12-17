//! Where packed files go. `object_store` gives one API for a local folder (task 2) and B2's
//! S3-compatible endpoint (task 5): multipart upload, HEAD, range reads, list/abort uploads.

use std::sync::Arc;

use object_store::ObjectStore;

use crate::error::Result;

/// TODO(2.1): `out` is a local folder → `object_store::local::LocalFileSystem::new_with_prefix(out)`
///            (create the folder first).
/// TODO(5.1): `out` starts with `s3://bucket` → `AmazonS3Builder::from_env().with_bucket_name(..)`
///            with B2's endpoint and region from env (AWS_ENDPOINT, AWS_REGION, AWS_ACCESS_KEY_ID,
///            AWS_SECRET_ACCESS_KEY). Never log the key.
pub fn open_store(out: &str) -> Result<Arc<dyn ObjectStore>> {
    let _ = out;
    todo!("2.1, 5.1")
}
