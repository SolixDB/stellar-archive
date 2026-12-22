use std::collections::BTreeMap;
use std::time::SystemTime;

use futures_util::{StreamExt, TryStreamExt, stream};
use object_store::{ObjectStore, ObjectStoreExt, path::Path};

use crate::PACKER;
use crate::chunk::{ChunkInfo, chunk_path};
use crate::entries::{BLOCK, ENTRY, EXTRACT, Entry, Shard, parse_entries, shard_of, write_shard};
use crate::error::Result;
use crate::header::{Header, format_err};
use crate::manifest::{Level, Manifest, index_bytes, ranges};

/// 16 passes over the key range: one pass holds 1/16 of all entries in memory.
const PASS_BITS: u32 = 4;
/// More than any index header needs (under 400 bytes).
const HEAD: u64 = 1024;
const READS: usize = 32;
const WRITES: usize = 16;

/// The two lookup indexes: same files and same merge, different entries.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Index {
    Tx,
    Account,
}

impl Index {
    /// Its name in the manifest, its `kind`, and its folder (also the chunk files' extension).
    fn names(self) -> (&'static str, &'static str, &'static str) {
        match self {
            Index::Tx => ("tx", "tx-ledger", "txidx"),
            Index::Account => ("account", "account-ledger", "acctidx"),
        }
    }
}

/// One chunk's `.txidx` or `.acctidx`, checked and ready for ranged reads.
struct Source {
    path: Path,
    first: u32,
    last: u32,
    count: usize,
    /// Where the entries start: after the header and the fence table.
    body: usize,
    /// First entry of each block.
    fence: Vec<Entry>,
}

/// The level a build writes: its name, shard count and chunks.
struct Target {
    level: &'static str,
    shard_bits: u32,
    chunks: Vec<[u32; 2]>,
}

/// Merges every sealed chunk's entries of one index into a new `base` level and publishes it in the
/// manifest. Any error: the manifest stays as it was.
pub async fn build_base(
    store: &dyn ObjectStore,
    network_dir: &str,
    network: &str,
    index: Index,
) -> Result<Manifest> {
    let manifest = read_manifest(store, network_dir).await?;
    if manifest.sealed.is_empty() {
        return Err(format_err("manifest", "no sealed chunks".into()));
    }
    let target = Target {
        level: "base",
        shard_bits: 12,
        chunks: manifest.sealed.clone(),
    };
    build(store, network_dir, network, index, manifest, target).await
}

/// The same for `recent`: the sealed chunks `base` doesn't cover. Already up to date: nothing is
/// written and the manifest comes back as it is.
pub async fn build_recent(
    store: &dyn ObjectStore,
    network_dir: &str,
    network: &str,
    index: Index,
) -> Result<Manifest> {
    let (name, ..) = index.names();

    // 1. What `base` covers; without one, `recent` would have to hold the whole archive.
    let manifest = read_manifest(store, network_dir).await?;
    let levels = manifest.indexes.get(name);
    let Some(base) = levels.and_then(|l| l.get("base")) else {
        let reason = format!("no {name} base yet: run `index {name}` first");
        return Err(format_err("manifest", reason));
    };

    // 2. The sealed chunks it doesn't. The same as `recent` holds now: nothing to do.
    let in_base = |id: &u32| base.chunks.iter().any(|r| (r[0]..=r[1]).contains(id));
    let sealed = manifest.sealed.iter().flat_map(|r| r[0]..=r[1]);
    let chunks = ranges(sealed.filter(|id| !in_base(id)));
    let recent = levels.and_then(|l| l.get("recent"));
    if recent.map_or(&[][..], |r| &r.chunks) == chunks {
        return Ok(manifest);
    }
    let target = Target {
        level: "recent",
        shard_bits: 8,
        chunks,
    };
    build(store, network_dir, network, index, manifest, target).await
}

/// Merges the target's chunks into a new generation of its level, then names it in the manifest.
async fn build(
    store: &dyn ObjectStore,
    network_dir: &str,
    network: &str,
    index: Index,
    mut manifest: Manifest,
    target: Target,
) -> Result<Manifest> {
    let (name, kind, ext) = index.names();
    let Target {
        level,
        shard_bits,
        chunks,
    } = target;

    // 1. A new folder, named after the generation that will publish it.
    let generation = manifest.generation + 1;
    let level_path = format!("{ext}/{level}/g{generation:06}");
    let folder = format!("{network_dir}/v1/{level_path}");

    // 2. Every chunk's index, checked against its {id}.json.
    let ids = chunks.iter().flat_map(|r| r[0]..=r[1]);
    let sources: Vec<Source> = stream::iter(ids)
        .map(|id| open_source(store, network_dir, network, index, id))
        .buffered(READS)
        .try_collect()
        .await?;

    // 3. Pass by pass: read that part of the key range from every chunk, then write its shards.
    let mut sizes = BTreeMap::new();
    let mut written = 0;
    let per_pass = 1 << (shard_bits - PASS_BITS);
    for pass in 0..1 << PASS_BITS {
        let shards = read_shards(store, &sources, pass, shard_bits).await?;
        let mut puts = stream::iter((pass * per_pass..).zip(shards))
            .map(|(shard, mut entries)| {
                let path = Path::from(format!("{folder}/{shard:03x}.idx"));
                async move {
                    let id = Shard {
                        level,
                        generation,
                        shard,
                        shard_bits,
                    };
                    let bytes = write_shard(kind, network, &id, Some(PACKER), &mut entries);
                    let size = bytes.len() as u64;
                    store.put(&path, bytes.into()).await?;
                    Ok::<_, crate::Error>((path, size, entries.len()))
                }
            })
            .buffer_unordered(WRITES);
        while let Some((path, size, count)) = puts.try_next().await? {
            sizes.insert(path, size);
            written += count;
        }
    }

    // 4. No entry lost or doubled, and every shard stored at the size we wrote.
    let expected: usize = sources.iter().map(|s| s.count).sum();
    if written != expected {
        return Err(format_err(
            level,
            format!("{written} entries written, the chunks hold {expected}"),
        ));
    }
    let stored: BTreeMap<Path, u64> = store
        .list(Some(&Path::from(folder)))
        .map_ok(|m| (m.location, m.size))
        .try_collect()
        .await?;
    if stored != sizes {
        return Err(format_err(
            level,
            format!("{level_path}: stored files differ from those written"),
        ));
    }

    // 5. The manifest last, unless someone else wrote it meanwhile.
    if read_manifest(store, network_dir).await?.generation != manifest.generation {
        return Err(format_err("manifest", "changed during the build".into()));
    }
    manifest.generation = generation;
    manifest.updated_at = humantime::format_rfc3339_seconds(SystemTime::now()).to_string();
    let old_bytes = index_bytes(store, network_dir, &manifest.indexes).await?;
    let levels = manifest.indexes.entry(name.into()).or_default();
    if level == "base" {
        // `base` now covers every sealed chunk, and a chunk may be in only one level.
        levels.remove("recent");
    }
    let new = Level {
        path: level_path,
        shard_bits,
        chunks,
    };
    levels.insert(level.into(), new);
    // Only index levels changed: the chunks' share of `size_bytes` stays.
    let new_bytes = index_bytes(store, network_dir, &manifest.indexes).await?;
    manifest.size_bytes = manifest.size_bytes + new_bytes - old_bytes;
    let json = serde_json::to_vec_pretty(&manifest).expect("Manifest serializes");
    store.put(&manifest_path(network_dir), json.into()).await?;
    Ok(manifest)
}

pub(crate) fn manifest_path(network_dir: &str) -> Path {
    Path::from(format!("{network_dir}/v1/manifest.json"))
}

pub(crate) async fn read_manifest(store: &dyn ObjectStore, network_dir: &str) -> Result<Manifest> {
    let bytes = store
        .get(&manifest_path(network_dir))
        .await?
        .bytes()
        .await?;
    serde_json::from_slice(&bytes).map_err(|e| format_err("manifest", e.to_string()))
}

/// Checks a chunk index file's header and size, and reads its fence table.
async fn open_source(
    store: &dyn ObjectStore,
    network_dir: &str,
    network: &str,
    index: Index,
    chunk: u32,
) -> Result<Source> {
    let (_, kind, ext) = index.names();

    // 1. {id}.json: which .lcm the index must come from, and how big the index is.
    let json = Path::from(chunk_path(network_dir, chunk, "json"));
    let json = store.get(&json).await?.bytes().await?;
    let info: ChunkInfo = serde_json::from_slice(&json)
        .map_err(|e| format_err("json", format!("chunk {chunk}: {e}")))?;
    let file = match index {
        Index::Tx => &info.files.txidx,
        Index::Account => &info.files.acctidx,
    };

    // 2. The header: the right kind, network, rules, chunk and data.
    let path = Path::from(chunk_path(network_dir, chunk, ext));
    let head = store.get_range(&path, 0..HEAD).await?;
    let (header, h) = Header::parse(&head, ext)?;
    for (key, want) in [
        ("kind", kind),
        ("network", network),
        ("extract", EXTRACT),
        ("level", "chunk"),
        ("block", &BLOCK.to_string()),
        ("first", &info.first.to_string()),
        ("data_sha256", &info.files.lcm.sha256),
    ] {
        header.expect(key, want, ext)?;
    }

    // 3. The size must match count exactly.
    let count: usize = header
        .get("count")
        .and_then(|c| c.parse().ok())
        .ok_or_else(|| format_err(ext, "missing or bad `count`".into()))?;
    let size = count
        .checked_add(count.div_ceil(BLOCK))
        .and_then(|n| n.checked_mul(ENTRY))
        .and_then(|n| n.checked_add(h));
    if size.map(|n| n as u64) != Some(file.size) {
        return Err(format_err(
            ext,
            format!("chunk {chunk}: {count} entries don't give the size in its .json"),
        ));
    }

    // 4. The fence table; a chunk without entries has none.
    let body = h + ENTRY * count.div_ceil(BLOCK);
    let fence = if count == 0 {
        Vec::new()
    } else {
        read_entries(store, &path, h, body).await?
    };
    Ok(Source {
        path,
        first: info.first,
        last: info.last,
        count,
        body,
        fence,
    })
}

/// Every chunk's entries for one pass, split into its shards (unsorted).
async fn read_shards(
    store: &dyn ObjectStore,
    sources: &[Source],
    pass: u32,
    shard_bits: u32,
) -> Result<Vec<Vec<Entry>>> {
    let per_pass = 1 << (shard_bits - PASS_BITS);
    let mut shards = vec![Vec::new(); per_pass as usize];
    let mut reads = stream::iter(sources)
        .map(|s| read_pass(store, s, pass))
        .buffer_unordered(READS);
    while let Some(entries) = reads.try_next().await? {
        for e in entries {
            shards[(shard_of(e.key, shard_bits) % per_pass) as usize].push(e);
        }
    }
    Ok(shards)
}

/// One chunk's entries whose top `PASS_BITS` key bits are `pass`, read as one range.
async fn read_pass(store: &dyn ObjectStore, s: &Source, pass: u32) -> Result<Vec<Entry>> {
    // 1. From the last block that starts below this pass (its tail may reach into it) through the
    //    last block that starts in or below it.
    let pass_of = |e: &Entry| shard_of(e.key, PASS_BITS);
    let from = s.fence.partition_point(|f| pass_of(f) < pass);
    let from = from.saturating_sub(1);
    let to = s.fence.partition_point(|f| pass_of(f) <= pass);
    if to == 0 {
        return Ok(Vec::new());
    }
    let start = s.body + ENTRY * BLOCK * from;
    let end = s.body + ENTRY * s.count.min(BLOCK * to);
    let mut entries = read_entries(store, &s.path, start, end).await?;

    // 2. Drop the neighbouring passes' entries; the rest must be ledgers of this chunk.
    entries.retain(|e| pass_of(e) == pass);
    if let Some(e) = entries
        .iter()
        .find(|e| !(s.first..=s.last).contains(&e.ledger))
    {
        return Err(format_err(
            "chunk index file",
            format!("{}: ledger {} is outside the chunk", s.path, e.ledger),
        ));
    }
    Ok(entries)
}

/// The entries in bytes `start..end` of a file.
async fn read_entries(
    store: &dyn ObjectStore,
    path: &Path,
    start: usize,
    end: usize,
) -> Result<Vec<Entry>> {
    let bytes = store.get_range(path, start as u64..end as u64).await?;
    if bytes.len() != end - start {
        return Err(format_err(
            "chunk index file",
            format!("{path}: shorter than its header says"),
        ));
    }
    Ok(parse_entries(&bytes))
}
