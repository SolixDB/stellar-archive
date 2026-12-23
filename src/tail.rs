use std::time::SystemTime;

use futures_util::{StreamExt, stream};
use object_store::{ObjectStore, ObjectStoreExt, path::Path};

use crate::base::{manifest_path, read_manifest};
use crate::chunk::{CHUNK_LEDGERS, chunk_of, first_ledger};
use crate::error::{Error, Result};
use crate::header::format_err;
use crate::lake::Lake;
use crate::ledgers::parse_hash;
use crate::manifest::{Latest, Manifest, TailFile};
use crate::pack::pack_range;

/// Ledgers fetched at once, as `pack` does by default.
const CONCURRENCY: usize = 32;

/// Copies the ledgers the lake has after the manifest's `latest` into one new tail file, then names
/// it in the manifest. Stops at the first missing ledger or the end of the chunk. Nothing new:
/// nothing is written and the manifest comes back as it is. Any error: the manifest stays as it was.
pub async fn write_tail(
    lake: &Lake,
    store: &dyn ObjectStore,
    network_dir: &str,
) -> Result<Manifest> {
    // 1. From the ledger after `latest`, up to the last one before a gap, in the same chunk.
    let mut manifest = read_manifest(store, network_dir).await?;
    let first = manifest.latest.ledger + 1;
    let end = first_ledger(chunk_of(first)) + CHUNK_LEDGERS - 1;
    let Some(last) = newest_ledger(first, end, async |l| lake.exists(l).await).await? else {
        return Ok(manifest);
    };

    // 2. The same five files as a chunk; `latest.hash` checks the chain across the join.
    let prev = parse_hash(&manifest.latest.hash)
        .ok_or_else(|| format_err("manifest", "bad latest.hash".into()))?;
    let tail_path = format!("tail/{first:010}-{last:010}");
    let path = |ext: &str| Path::from(format!("{network_dir}/v1/{tail_path}.{ext}"));
    let packed = pack_range(lake, store, path, first, last, Some(prev), CONCURRENCY).await?;

    // 3. The manifest last, unless someone else wrote it meanwhile.
    if read_manifest(store, network_dir).await?.generation != manifest.generation {
        return Err(format_err("manifest", "changed during the tail".into()));
    }
    manifest.generation += 1;
    manifest.updated_at = humantime::format_rfc3339_seconds(SystemTime::now()).to_string();
    manifest.tail.push(TailFile {
        first,
        last,
        path: tail_path,
        files: packed.files,
    });
    manifest.latest = Latest {
        ledger: last,
        hash: packed.last_hash,
        close_time: packed.close_time,
    };
    let json = serde_json::to_vec_pretty(&manifest).expect("Manifest serializes");
    store.put(&manifest_path(network_dir), json.into()).await?;
    Ok(manifest)
}

/// The newest of `first..=end` with every ledger from `first` up to it there; None if `first` isn't.
/// Checks each one in order: the lake can have a later ledger up to an hour before an earlier one.
pub async fn newest_ledger(
    first: u32,
    end: u32,
    exists: impl AsyncFn(u32) -> Result<bool>,
) -> Result<Option<u32>> {
    let exists = &exists;
    let mut checks = stream::iter(first..=end)
        .map(|ledger| async move { Ok::<_, Error>((ledger, exists(ledger).await?)) })
        .buffered(CONCURRENCY);
    let mut newest = None;
    while let Some(check) = checks.next().await {
        let (ledger, found) = check?;
        if !found {
            break;
        }
        newest = Some(ledger);
    }
    Ok(newest)
}
