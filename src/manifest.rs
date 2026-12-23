use std::time::SystemTime;

use futures_util::TryStreamExt;
use object_store::{ObjectStore, ObjectStoreExt, path::Path};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

use crate::chunk::{CHUNK_LEDGERS, ChunkInfo, Files, chunk_path, first_ledger};
use crate::error::{Error, Result};
use crate::header::format_err;
use crate::lake::Lake;
use crate::ledgers::{parse_hash, read_hdr};
use crate::tail::newest_ledger;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Manifest {
    pub format: String,
    pub version: String,
    pub network: String,
    pub chunk_size: u32,
    pub generation: u64,
    pub updated_at: String,
    /// Inclusive chunk-id ranges.
    pub sealed: Vec<[u32; 2]>,
    /// Ledgers newer than the last sealed chunk, oldest first.
    pub tail: Vec<TailFile>,
    pub latest: Latest,
    pub size_bytes: u64,
    /// Index (`tx`, `account`) → level (`base`, `recent`, `tail`). Left out until one is built.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub indexes: BTreeMap<String, BTreeMap<String, Level>>,
}

/// One tail file: the same five files as a chunk, for fewer ledgers, all in one chunk.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TailFile {
    pub first: u32,
    pub last: u32,
    /// Relative to `v1/`, without extension.
    pub path: String,
    #[serde(flatten)]
    pub files: Files,
}

/// The current generation of one index level.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Level {
    /// Its folder, relative to `v1/`.
    pub path: String,
    pub shard_bits: u32,
    /// Inclusive chunk-id ranges it covers.
    pub chunks: Vec<[u32; 2]>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Latest {
    pub ledger: u32,
    pub hash: String,
    pub close_time: u64,
}

/// Reads every `chunks/*.json`, checks the hash chain between neighbouring chunks, writes the
/// manifest. Any error: nothing written.
pub async fn write_manifest(
    store: &dyn ObjectStore,
    network_dir: &str,
    network: &str,
) -> Result<Manifest> {
    let manifest_path = Path::from(format!("{network_dir}/v1/manifest.json"));

    // 1. Every chunk's .json, in chunk order.
    let listed: Vec<_> = store
        .list(Some(&Path::from(format!("{network_dir}/v1/chunks"))))
        .try_collect()
        .await?;
    let mut chunks = Vec::new();
    for meta in listed
        .iter()
        .filter(|m| m.location.extension() == Some("json"))
    {
        let bytes = store.get(&meta.location).await?.bytes().await?;
        let info: ChunkInfo = serde_json::from_slice(&bytes)
            .map_err(|e| format_err("json", format!("{}: {e}", meta.location)))?;
        chunks.push(info);
    }
    chunks.sort_by_key(|c| c.chunk);
    let Some(top) = chunks.last() else {
        return Err(format_err("manifest", "no chunks in the store".into()));
    };

    // 2. Whole chunks only; neighbours must chain: chunk n's prev_hash = chunk n-1's last_hash.
    for (i, c) in chunks.iter().enumerate() {
        if c.last != c.first + CHUNK_LEDGERS - 1 {
            return Err(format_err(
                "json",
                format!("chunk {} ends at {}, not a whole chunk", c.chunk, c.last),
            ));
        }
        if let Some(p) = i.checked_sub(1).map(|j| &chunks[j])
            && p.chunk + 1 == c.chunk
            && p.last_hash != c.prev_hash
        {
            return Err(Error::HashChain {
                ledger: c.first,
                reason: "chunk prev_hash != previous chunk's last_hash",
            });
        }
    }

    // 3. Ranges of consecutive ids; gaps are allowed (backfill order).
    let sealed = ranges(chunks.iter().map(|c| c.chunk));
    let chunk_bytes: u64 = chunks.iter().map(|c| c.files.size()).sum();

    // 4. Close time of the newest ledger: last entry of the top chunk's .hdr, bound to its .lcm.
    let hdr = store
        .get(&Path::from(chunk_path(network_dir, top.chunk, "hdr")))
        .await?
        .bytes()
        .await?;
    let lcm_sha = parse_hash(&top.files.lcm.sha256)
        .ok_or_else(|| format_err("json", format!("chunk {}: bad lcm sha256", top.chunk)))?;
    let entries = read_hdr(&hdr, network, top.first, Some(&lcm_sha))?;
    let close_time = entries.last().map_or(0, |e| e.close_time);
    let mut latest = Latest {
        ledger: top.last,
        hash: top.last_hash.clone(),
        close_time,
    };

    // 5. generation = stored + 1, indexes kept as they are: a new chunk isn't in them yet. Tail
    //    files past the newest sealed chunk stay, and `latest` with them; a backfill changes neither.
    let (generation, indexes, tail) = match store.get(&manifest_path).await {
        Ok(got) => {
            let mut old: Manifest = serde_json::from_slice(&got.bytes().await?)
                .map_err(|e| format_err("manifest", e.to_string()))?;
            old.tail.retain(|t| t.first > top.last);
            if !old.tail.is_empty() {
                latest = old.latest;
            }
            (old.generation + 1, old.indexes, old.tail)
        }
        Err(object_store::Error::NotFound { .. }) => (1, BTreeMap::new(), Vec::new()),
        Err(e) => return Err(e.into()),
    };

    // 6. The manifest is written last. Content-Type comes from the Worker.
    let size_bytes = chunk_bytes + index_bytes(store, network_dir, &indexes).await?;
    let manifest = Manifest {
        format: "solixdb-archive".into(),
        version: "1.0".into(),
        network: network.into(),
        chunk_size: CHUNK_LEDGERS,
        generation,
        updated_at: humantime::format_rfc3339_seconds(SystemTime::now()).to_string(),
        sealed,
        tail,
        latest,
        size_bytes,
        indexes,
    };
    let json = serde_json::to_vec_pretty(&manifest).expect("Manifest serializes");
    store.put(&manifest_path, json.into()).await?;
    Ok(manifest)
}

/// Ascending chunk ids as inclusive ranges.
pub(crate) fn ranges(ids: impl IntoIterator<Item = u32>) -> Vec<[u32; 2]> {
    let mut out: Vec<[u32; 2]> = Vec::new();
    for id in ids {
        match out.last_mut() {
            Some(r) if r[1] + 1 == id => r[1] = id,
            _ => out.push([id, id]),
        }
    }
    out
}

/// The chunk after the newest sealed one. Gaps lower down (backfills) don't matter.
pub fn after_sealed(sealed: &[[u32; 2]]) -> Option<u32> {
    sealed.last().map(|r| r[1] + 1)
}

/// The next chunk to seal, if the lake has all of it; None if not yet. No manifest: error.
pub async fn next_chunk(
    store: &dyn ObjectStore,
    network_dir: &str,
    lake: &Lake,
) -> Result<Option<u32>> {
    // 1. The manifest; the backfill must have written one.
    let path = Path::from(format!("{network_dir}/v1/manifest.json"));
    let bytes = store.get(&path).await?.bytes().await?;
    let manifest: Manifest =
        serde_json::from_slice(&bytes).map_err(|e| format_err("manifest", e.to_string()))?;

    // 2. The chunk after the newest sealed one.
    let next = after_sealed(&manifest.sealed)
        .ok_or_else(|| format_err("manifest", "no sealed chunks".into()))?;

    // 3. Its last ledger first: one request answers for most hours.
    let last = first_ledger(next) + CHUNK_LEDGERS - 1;
    if !lake.exists(last).await? {
        return Ok(None);
    }

    // 4. Then the ones before it, as the lake can have gaps. Those up to `latest` were copied from it.
    let from = first_ledger(next).max(manifest.latest.ledger + 1);
    let whole = from > last
        || newest_ledger(from, last, async |l| lake.exists(l).await).await? == Some(last);
    Ok(whole.then_some(next))
}

/// Bytes stored in the current generation of every index level. Older generations don't count.
pub(crate) async fn index_bytes(
    store: &dyn ObjectStore,
    network_dir: &str,
    indexes: &BTreeMap<String, BTreeMap<String, Level>>,
) -> Result<u64> {
    let mut total = 0;
    for level in indexes.values().flat_map(|levels| levels.values()) {
        let folder = Path::from(format!("{network_dir}/v1/{}", level.path));
        total += store
            .list(Some(&folder))
            .try_fold(0, |sum, file| async move { Ok(sum + file.size) })
            .await?;
    }
    Ok(total)
}
