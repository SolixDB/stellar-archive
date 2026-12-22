use std::time::SystemTime;

use bytes::Bytes;
use futures_util::{StreamExt, stream};
use object_store::{ObjectStore, ObjectStoreExt, WriteMultipart, path::Path};
use sha2::{Digest, Sha256};
use stellar_xdr::{Limits, WriteXdr};

use crate::PACKER;
use crate::chunk::{CHUNK_LEDGERS, ChunkInfo, FileInfo, Files, chunk_path, first_ledger};
use crate::entries::{Entry, ledger_entries};
use crate::error::{Error, Result};
use crate::header::format_err;
use crate::lake::Lake;
use crate::lcm::write_file_header;
use crate::ledgers::{HeaderEntry, Offset, header_entry, hex};
use crate::reindex::Derived;
use crate::xdr::{decode_batch, history_entry, ledger_sequence, network_id};

const PART_SIZE: usize = 64 << 20;
const UPLOADS: usize = 4;

pub struct PackOptions {
    pub chunk: u32,
    /// `pubnet`: the top folder of the tree.
    pub network_dir: String,
    /// Ledgers fetched at once. Writes stay in ledger order.
    pub concurrency: usize,
    /// Hash of ledger `first - 1`, when known: checks the chain across chunks.
    pub prev_hash: Option<[u8; 32]>,
    /// Stop at this ledger instead of the chunk's last (tests).
    pub last: Option<u32>,
}

/// What `pack_range` wrote. Hashes are lowercase hex.
pub(crate) struct Packed {
    pub files: Files,
    /// Hash of the ledger before the range.
    pub prev_hash: String,
    pub first_hash: String,
    pub last_hash: String,
    /// Of the last ledger.
    pub close_time: u64,
}

/// One ledger as fetched and checked: its record, `.hdr` entry, `previousLedgerHash` and index entries.
struct Fetched {
    record: Bytes,
    entry: HeaderEntry,
    prev_hash: [u8; 32],
    tx: Vec<Entry>,
    accounts: Vec<Entry>,
}

/// What writing the `.lcm` produced.
struct Lcm {
    derived: Derived,
    /// `previousLedgerHash` of ledger `first`: the hash of the ledger before the chunk (zero for chunk 0).
    prev_hash: [u8; 32],
    sha256: [u8; 32],
    size: u64,
}

pub async fn pack_chunk(
    lake: &Lake,
    store: &dyn ObjectStore,
    opts: &PackOptions,
) -> Result<ChunkInfo> {
    let first = first_ledger(opts.chunk);
    let last = opts.last.unwrap_or(u32::MAX).min(first + CHUNK_LEDGERS - 1);
    let path = |ext: &str| Path::from(chunk_path(&opts.network_dir, opts.chunk, ext));

    if let Some(info) = existing(store, &opts.network_dir, opts.chunk, last).await? {
        return Ok(info);
    }

    // The five files, then {id}.json last: it marks a finished chunk.
    let (prev, threads) = (opts.prev_hash, opts.concurrency);
    let packed = pack_range(lake, store, path, first, last, prev, threads).await?;
    let info = ChunkInfo {
        chunk: opts.chunk,
        first,
        last,
        prev_hash: packed.prev_hash,
        first_hash: packed.first_hash,
        last_hash: packed.last_hash,
        files: packed.files,
        packer: PACKER.into(),
        packed_at: humantime::format_rfc3339_seconds(SystemTime::now()).to_string(),
    };
    let json = serde_json::to_vec_pretty(&info).expect("ChunkInfo serializes");
    store.put(&path("json"), json.into()).await?;
    Ok(info)
}

/// Writes ledgers `first..=last` from the lake as `.lcm`, `.idx`, `.hdr`, `.txidx` and `.acctidx`,
/// each at `path(extension)`. `prev_hash` and `concurrency` as in `PackOptions`.
pub(crate) async fn pack_range(
    lake: &Lake,
    store: &dyn ObjectStore,
    path: impl Fn(&str) -> Path,
    first: u32,
    last: u32,
    prev_hash: Option<[u8; 32]>,
    concurrency: usize,
) -> Result<Packed> {
    // 1. The .lcm, streamed into a multipart upload; aborted on any error so nothing is left behind.
    let mut upload =
        WriteMultipart::new_with_chunk_size(store.put_multipart(&path("lcm")).await?, PART_SIZE);
    let lcm = match write_lcm(lake, &mut upload, first, last, prev_hash, concurrency).await {
        Ok(lcm) => lcm,
        Err(e) => {
            let _ = upload.abort().await;
            return Err(e);
        }
    };
    upload.finish().await?;

    // 2. The derived files, bound to the .lcm by its sha256: written through the same code as
    //    `reindex`, so a rebuild from the .lcm alone gives the same bytes.
    let headers = &lcm.derived.headers;
    let newest = &headers[headers.len() - 1];
    let (first_hash, last_hash) = (hex(&headers[0].hash), hex(&newest.hash));
    let close_time = newest.close_time;
    let derived = lcm
        .derived
        .files(lake.passphrase(), first, &lcm.sha256, Some(PACKER));
    let info = |i: usize| file_info(&derived[i].1);
    let files = Files {
        lcm: FileInfo {
            size: lcm.size,
            sha256: hex(&lcm.sha256),
        },
        idx: info(0),
        hdr: info(1),
        txidx: info(2),
        acctidx: info(3),
    };
    for (ext, bytes) in derived {
        store.put(&path(ext), bytes.into()).await?;
    }

    // 3. Every object has the size we wrote.
    for (ext, size) in [
        ("lcm", files.lcm.size),
        ("idx", files.idx.size),
        ("hdr", files.hdr.size),
        ("txidx", files.txidx.size),
        ("acctidx", files.acctidx.size),
    ] {
        let stored = store.head(&path(ext)).await?.size;
        if stored != size {
            return Err(format_err(
                "store",
                format!("{} is {stored} bytes, wrote {size}", path(ext)),
            ));
        }
    }
    Ok(Packed {
        files,
        prev_hash: hex(&lcm.prev_hash),
        first_hash,
        last_hash,
        close_time,
    })
}

/// The stored `{id}.json` if this chunk is already complete: same `last`, every file at its size.
async fn existing(
    store: &dyn ObjectStore,
    network_dir: &str,
    chunk: u32,
    last: u32,
) -> Result<Option<ChunkInfo>> {
    let path = |ext| Path::from(chunk_path(network_dir, chunk, ext));
    // 1. No .json: not done. It is written last, so it marks a finished chunk.
    let json = match store.get(&path("json")).await {
        Ok(got) => got.bytes().await?,
        Err(object_store::Error::NotFound { .. }) => return Ok(None),
        Err(e) => return Err(e.into()),
    };
    let info: ChunkInfo =
        serde_json::from_slice(&json).map_err(|e| format_err("json", e.to_string()))?;
    // 2. A pack to a different last is not this one.
    if info.last != last {
        return Ok(None);
    }
    // 3. Every file there, at the size the .json lists.
    let f = &info.files;
    for (ext, size) in [
        ("lcm", f.lcm.size),
        ("idx", f.idx.size),
        ("hdr", f.hdr.size),
        ("txidx", f.txidx.size),
        ("acctidx", f.acctidx.size),
    ] {
        match store.head(&path(ext)).await {
            Ok(meta) if meta.size == size => {}
            Ok(_) | Err(object_store::Error::NotFound { .. }) => return Ok(None),
            Err(e) => return Err(e.into()),
        }
    }
    Ok(Some(info))
}

async fn write_lcm(
    lake: &Lake,
    upload: &mut WriteMultipart,
    first: u32,
    last: u32,
    prev_hash: Option<[u8; 32]>,
    concurrency: usize,
) -> Result<Lcm> {
    let network = lake.passphrase();

    // 1. File header first: it's part of the .lcm, so it counts in the sha256 and in every offset.
    let header = write_file_header(network, first, last - first + 1);
    let mut sha = Sha256::new();
    sha.update(&header);
    let mut size = header.len() as u64;
    upload.write(&header);

    // 2. Fetch in parallel; `buffered` hands results back in ledger order.
    let count = (last - first + 1) as usize;
    let mut d = Derived {
        offsets: Vec::with_capacity(count),
        headers: Vec::with_capacity(count),
        ..Derived::default()
    };
    let mut prev = prev_hash;
    let mut first_prev = [0u8; 32];
    let net = network_id(network);
    let mut fetches = stream::iter(first..=last)
        .map(|ledger| fetch_one(lake, net, ledger))
        .buffered(concurrency);

    for ledger in first..=last {
        // 3. Ledgers 0 and 1 don't exist: empty entries, offset where the next record starts.
        let fetched = fetches.next().await.expect("one result per ledger")?;
        let Some(Fetched {
            record,
            entry,
            prev_hash,
            tx: ledger_tx,
            accounts: ledger_accounts,
        }) = fetched
        else {
            d.offsets.push(Offset {
                offset: size,
                len: 0,
            });
            d.headers.push(HeaderEntry::default());
            continue;
        };
        // 4. Hash chain: this ledger's previousLedgerHash = the hash of the one before.
        if prev.is_some_and(|p| p != prev_hash) {
            return Err(Error::HashChain {
                ledger,
                reason: "previousLedgerHash != previous ledger's hash",
            });
        }
        prev = Some(entry.hash);
        if ledger == first {
            first_prev = prev_hash;
        }

        // 5. Record the entry and stream the bytes out; at most UPLOADS parts in flight.
        d.offsets.push(Offset {
            offset: size,
            len: record.len() as u32,
        });
        d.headers.push(entry);
        d.tx.extend(ledger_tx);
        d.accounts.extend(ledger_accounts);
        sha.update(&record);
        size += record.len() as u64;
        upload.wait_for_capacity(UPLOADS).await?;
        upload.put(record);
    }
    Ok(Lcm {
        derived: d,
        prev_hash: first_prev,
        sha256: sha.finalize().into(),
        size,
    })
}

/// Fetches one ledger (MD5 checked against the lake's ETag), then decodes and checks it off the async threads.
async fn fetch_one(lake: &Lake, net: [u8; 32], ledger: u32) -> Result<Option<Fetched>> {
    // 1. Fetch; a missing ledger is fine only for ledgers 0 and 1, which never existed.
    let Some(record) = lake.fetch(ledger).await? else {
        return if ledger < 2 {
            Ok(None)
        } else {
            Err(Error::MissingLedger(ledger))
        };
    };
    // 2. Decoding is CPU work: off the async threads, so many ledgers decode at once.
    tokio::task::spawn_blocking(move || check_ledger(record, net, ledger))
        .await
        .map_err(std::io::Error::other)?
        .map(Some)
}

/// One ledger, this sequence, and sha256 of its header = its hash; plus its index entries.
fn check_ledger(record: Bytes, net: [u8; 32], ledger: u32) -> Result<Fetched> {
    // 1. Exactly one ledger, and the one we asked for.
    let batch = decode_batch(&record)?;
    let [meta] = batch.ledger_close_metas.as_slice() else {
        return Err(Error::HashChain {
            ledger,
            reason: "record doesn't hold exactly one ledger",
        });
    };
    if ledger_sequence(meta) != ledger {
        return Err(Error::HashChain {
            ledger,
            reason: "record holds another ledger",
        });
    }
    // 2. sha256 of the header must equal the hash it claims.
    let history = history_entry(meta);
    if Sha256::digest(history.header.to_xdr(Limits::none())?).as_slice() != history.hash.0 {
        return Err(Error::HashChain {
            ledger,
            reason: "sha256(header) != hash",
        });
    }
    // 3. Index entries while the ledger is decoded: no second pass over the .lcm.
    let (tx, accounts) = ledger_entries(meta, net)?;

    // 4. Hand back the .hdr entry and previousLedgerHash; the caller checks the chain in order.
    Ok(Fetched {
        entry: header_entry(meta),
        prev_hash: history.header.previous_ledger_hash.0,
        record,
        tx,
        accounts,
    })
}

fn file_info(bytes: &[u8]) -> FileInfo {
    FileInfo {
        size: bytes.len() as u64,
        sha256: hex(&Sha256::digest(bytes)),
    }
}
