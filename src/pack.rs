use std::time::SystemTime;

use bytes::Bytes;
use futures_util::{StreamExt, stream};
use md5::Md5;
use object_store::http::{HttpBuilder, HttpStore};
use object_store::{ObjectStore, ObjectStoreExt, WriteMultipart, path::Path};
use sha2::{Digest, Sha256};
use stellar_engine::{DataLake, PUBNET_URL, decode_batch, ledger_sequence, network_id};
use stellar_xdr::{LedgerCloseMeta, Limits, WriteXdr};

use crate::PACKER;
use crate::chunk::{CHUNK_LEDGERS, ChunkInfo, FileInfo, Files, chunk_path, first_ledger};
use crate::entries::{Entry, ledger_entries, write_work_file};
use crate::error::{Error, Result};
use crate::header::format_err;
use crate::lcm::write_file_header;
use crate::ledgers::{HeaderEntry, Offset, header_entry, hex, write_hdr, write_idx};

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
    /// Stop at this ledger instead of the chunk's last (tests; tail files later).
    pub last: Option<u32>,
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
    offsets: Vec<Offset>,
    headers: Vec<HeaderEntry>,
    sha256: [u8; 32],
    size: u64,
    tx: Vec<Entry>,
    accounts: Vec<Entry>,
}

pub async fn pack_chunk(
    lake: &DataLake,
    store: &dyn ObjectStore,
    opts: &PackOptions,
) -> Result<ChunkInfo> {
    let first = first_ledger(opts.chunk);
    let last = opts.last.unwrap_or(u32::MAX).min(first + CHUNK_LEDGERS - 1);
    let network = &lake.config().network_passphrase;
    let path = |ext| Path::from(chunk_path(&opts.network_dir, opts.chunk, ext));

    // 1. The .lcm, streamed into a multipart upload; aborted on any error so nothing is left behind.
    let mut upload =
        WriteMultipart::new_with_chunk_size(store.put_multipart(&path("lcm")).await?, PART_SIZE);
    let lcm = match write_lcm(lake, &mut upload, network, first, last, opts).await {
        Ok(lcm) => lcm,
        Err(e) => {
            let _ = upload.abort().await;
            return Err(e);
        }
    };
    upload.finish().await?;

    // 2. The small files, bound to the .lcm by its sha256.
    let idx = write_idx(network, first, &lcm.sha256, Some(PACKER), &lcm.offsets);
    let hdr = write_hdr(network, first, &lcm.sha256, Some(PACKER), &lcm.headers);
    let files = Files {
        lcm: FileInfo {
            size: lcm.size,
            sha256: hex(&lcm.sha256),
        },
        idx: file_info(&idx),
        hdr: file_info(&hdr),
    };
    store.put(&path("idx"), idx.into()).await?;
    store.put(&path("hdr"), hdr.into()).await?;

    // 3. The chunk's index entries as work files, outside the public tree, bound to the .lcm too.
    let (mut tx, mut accounts) = (lcm.tx, lcm.accounts);
    let txidx = write_work_file("tx-ledger", network, first, &lcm.sha256, PACKER, &mut tx);
    let acctidx = write_work_file(
        "account-ledger",
        network,
        first,
        &lcm.sha256,
        PACKER,
        &mut accounts,
    );
    let (txidx_size, acctidx_size) = (txidx.len() as u64, acctidx.len() as u64);
    store
        .put(&work_path("txidx", opts.chunk), txidx.into())
        .await?;
    store
        .put(&work_path("acctidx", opts.chunk), acctidx.into())
        .await?;

    // 4. Every object has the size we wrote, then {id}.json last.
    for (object, size) in [
        (path("lcm"), files.lcm.size),
        (path("idx"), files.idx.size),
        (path("hdr"), files.hdr.size),
        (work_path("txidx", opts.chunk), txidx_size),
        (work_path("acctidx", opts.chunk), acctidx_size),
    ] {
        let stored = store.head(&object).await?.size;
        if stored != size {
            return Err(format_err(
                "store",
                format!("{object} is {stored} bytes, wrote {size}"),
            ));
        }
    }
    let info = ChunkInfo {
        chunk: opts.chunk,
        first,
        last,
        prev_hash: hex(&opts.prev_hash.unwrap_or_default()),
        first_hash: hex(&lcm.headers[0].hash),
        last_hash: hex(&lcm.headers[lcm.headers.len() - 1].hash),
        files,
        packer: PACKER.into(),
        packed_at: humantime::format_rfc3339_seconds(SystemTime::now()).to_string(),
    };
    let json = serde_json::to_vec_pretty(&info).expect("ChunkInfo serializes");
    store.put(&path("json"), json.into()).await?;
    Ok(info)
}

async fn write_lcm(
    lake: &DataLake,
    upload: &mut WriteMultipart,
    network: &str,
    first: u32,
    last: u32,
    opts: &PackOptions,
) -> Result<Lcm> {
    // 1. File header first: it's part of the .lcm, so it counts in the sha256 and in every offset.
    let header = write_file_header(network, first, last - first + 1);
    let mut sha = Sha256::new();
    sha.update(&header);
    let mut size = header.len() as u64;
    upload.write(&header);

    // 2. Fetch in parallel; `buffered` hands results back in ledger order.
    let mut offsets = Vec::with_capacity((last - first + 1) as usize);
    let mut headers = Vec::with_capacity(offsets.capacity());
    let (mut tx, mut accounts) = (Vec::new(), Vec::new());
    let mut prev = opts.prev_hash;
    let net = network_id(network);
    // shortcut: pubnet's lake URL; take it from PackOptions when another network is packed.
    let lake_http = HttpBuilder::new().with_url(PUBNET_URL).build()?;
    let mut fetches = stream::iter(first..=last)
        .map(|ledger| fetch_one(lake, &lake_http, net, ledger))
        .buffered(opts.concurrency);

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
            offsets.push(Offset {
                offset: size,
                len: 0,
            });
            headers.push(HeaderEntry::default());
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

        // 5. Record the entry and stream the bytes out; at most UPLOADS parts in flight.
        offsets.push(Offset {
            offset: size,
            len: record.len() as u32,
        });
        headers.push(entry);
        tx.extend(ledger_tx);
        accounts.extend(ledger_accounts);
        sha.update(&record);
        size += record.len() as u64;
        upload.wait_for_capacity(UPLOADS).await?;
        upload.put(record);
    }
    Ok(Lcm {
        offsets,
        headers,
        sha256: sha.finalize().into(),
        size,
        tx,
        accounts,
    })
}

/// Fetches one ledger, checks MD5 against the lake's ETag, then decodes and checks it off the async threads.
async fn fetch_one(
    lake: &DataLake,
    lake_http: &HttpStore,
    net: [u8; 32],
    ledger: u32,
) -> Result<Option<Fetched>> {
    // 1. Fetch; a 404 is fine only for ledgers 0 and 1. The engine gives the key, object_store the ETag.
    let got = match lake_http.get(&Path::from(lake.object_key(ledger))).await {
        Ok(got) => got,
        Err(object_store::Error::NotFound { .. }) if ledger < 2 => return Ok(None),
        Err(object_store::Error::NotFound { .. }) => return Err(Error::MissingLedger(ledger)),
        Err(e) => return Err(e.into()),
    };
    let etag = got
        .meta
        .e_tag
        .clone()
        .map(|e| e.trim_matches('"').to_string());
    let record = got.bytes().await?;
    // 2. The lake's ETag is the object's MD5: proves we got the bytes it stored.
    let md5 = hex(&Md5::digest(&record));
    if etag.as_deref() != Some(md5.as_str()) {
        return Err(Error::Md5Mismatch {
            ledger,
            got: md5,
            etag: etag.unwrap_or_default(),
        });
    }
    // 3. Decoding is CPU work: off the async threads, so many ledgers decode at once.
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
    let history = match meta {
        LedgerCloseMeta::V0(m) => &m.ledger_header,
        LedgerCloseMeta::V1(m) => &m.ledger_header,
        LedgerCloseMeta::V2(m) => &m.ledger_header,
    };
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

/// `work/txidx/004092.idx`: merged into the public indexes later, then deleted.
fn work_path(index: &str, chunk: u32) -> Path {
    Path::from(format!("work/{index}/{chunk:06}.idx"))
}

fn file_info(bytes: &[u8]) -> FileInfo {
    FileInfo {
        size: bytes.len() as u64,
        sha256: hex(&Sha256::digest(bytes)),
    }
}
