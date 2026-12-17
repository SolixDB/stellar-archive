use std::sync::Arc;

use object_store::ObjectStore;
use object_store::aws::AmazonS3Builder;
use object_store::local::LocalFileSystem;

use crate::error::Result;

pub fn open_store(out: &str) -> Result<Arc<dyn ObjectStore>> {
    // 1. A bucket: endpoint, region and key come from the environment, never from flags or files.
    if let Some(bucket) = out.strip_prefix("s3://") {
        return Ok(Arc::new(
            AmazonS3Builder::from_env()
                .with_bucket_name(bucket)
                .build()?,
        ));
    }
    // 2. Anything else is a folder.
    std::fs::create_dir_all(out)?;
    Ok(Arc::new(LocalFileSystem::new_with_prefix(out)?))
}
