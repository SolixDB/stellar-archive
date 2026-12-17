use std::sync::Arc;

use object_store::ObjectStore;
use object_store::local::LocalFileSystem;

use crate::error::Result;
use crate::header::format_err;

pub fn open_store(out: &str) -> Result<Arc<dyn ObjectStore>> {
    if out.starts_with("s3://") {
        return Err(format_err("--out", "s3:// isn't supported yet".into()));
    }
    std::fs::create_dir_all(out)?;
    Ok(Arc::new(LocalFileSystem::new_with_prefix(out)?))
}
