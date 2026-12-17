//! Speed test: read the same ledgers from the archive (one streamed range request per thread) and
//! from the SDF lake (one request per ledger, `threads` at a time); print ledgers/sec per source.
//!
//! `cargo run --release --example speed -- --chunk 4092 --store s3://bucket [--threads 16] [--ledgers 2000]`
//!
//! `--store` is anything `pack --out` takes: `s3://bucket` (AWS_* from the environment) or a folder
//! holding a packed chunk. Output is a markdown table (it goes into the workflow summary).

use std::time::Instant;

use anyhow::{Context, ensure};
use futures_util::{StreamExt, TryStreamExt, stream};
use object_store::{GetOptions, ObjectStore, ObjectStoreExt, path::Path};
use stellar_archive::{
    Lake, Offset, PUBNET_PASSPHRASE, PUBNET_URL, chunk_path, first_ledger, open_store, read_idx,
};

const USAGE: &str =
    "usage: speed --chunk N --store s3://BUCKET|DIR [--threads 16] [--ledgers 2000]";

struct Args {
    chunk: u32,
    store: String,
    threads: usize,
    ledgers: usize,
}

/// Ledgers that exist, and their bytes.
type Count = (u64, u64);

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let Some(args) = parse(std::env::args().skip(1)) else {
        eprintln!("{USAGE}");
        std::process::exit(2);
    };

    // 1. The chunk's .idx: where each ledger sits in the .lcm. The test covers its first `ledgers`.
    let store = open_store(&args.store)?;
    let first = first_ledger(args.chunk);
    let path = |ext| Path::from(chunk_path("pubnet", args.chunk, ext));
    let idx = store
        .get(&path("idx"))
        .await
        .with_context(|| format!("no packed chunk {} in {}", args.chunk, args.store))?
        .bytes()
        .await?;
    let offsets = read_idx(&idx, PUBNET_PASSPHRASE, first, None)?;
    let offsets = &offsets[..args.ledgers.min(offsets.len())];
    let n = offsets.len();
    println!(
        "Chunk {}, ledgers {first}–{}, {} threads\n",
        args.chunk,
        first + n as u32 - 1,
        args.threads
    );
    println!("| Source | Requests | Ledgers | MB | Seconds | Ledgers/s | MB/s |");
    println!("|---|---|---|---|---|---|---|");

    // 2. Archive: `threads` contiguous pieces, one streamed range request each (a reader's replay).
    let started = Instant::now();
    let lcm = path("lcm");
    let pieces = offsets.chunks(n.div_ceil(args.threads));
    let requests = pieces.len();
    let archive: Vec<Count> = stream::iter(pieces)
        .map(|piece| read_piece(store.as_ref(), &lcm, piece))
        .buffer_unordered(args.threads)
        .try_collect()
        .await?;
    let archive = report("archive", requests, &archive, started);

    // 3. Lake: one request per ledger, `threads` at a time, MD5 checked: how `pack` reads it.
    let lake = Lake::connect(PUBNET_URL, PUBNET_PASSPHRASE).await?;
    let started = Instant::now();
    let lake_counts: Vec<Count> = stream::iter(first..first + n as u32)
        .map(|ledger| {
            let lake = &lake;
            async move {
                let record = lake.fetch(ledger).await?;
                anyhow::Ok(record.map_or((0, 0), |r| (1, r.len() as u64)))
            }
        })
        .buffer_unordered(args.threads)
        .try_collect()
        .await?;
    let lake_total = report("lake", n, &lake_counts, started);

    // 4. The archive's records are the lake's objects: both reads must agree.
    ensure!(
        archive == lake_total,
        "archive read {archive:?} (ledgers, bytes), lake {lake_total:?}"
    );
    Ok(())
}

/// Streams one byte range covering `piece`; checks the records tile it exactly, with no gap.
async fn read_piece(
    store: &dyn ObjectStore,
    lcm: &Path,
    piece: &[Offset],
) -> anyhow::Result<Count> {
    // 1. Records sit back to back: each starts where the one before ends (ledgers 0 and 1 have len 0).
    for w in piece.windows(2) {
        ensure!(
            w[1].offset == w[0].offset + w[0].len as u64,
            "records not contiguous at offset {}",
            w[1].offset
        );
    }
    let (start, last) = (piece[0].offset, piece[piece.len() - 1]);
    let end = last.offset + last.len as u64;
    let ledgers = piece.iter().filter(|o| o.len > 0).count() as u64;
    if start == end {
        return Ok((0, 0));
    }
    // 2. One request; count the bytes as they stream in, nothing kept.
    let options = GetOptions::new().with_range(Some(start..end));
    let mut body = store.get_opts(lcm, options).await?.into_stream();
    let mut bytes = 0;
    while let Some(part) = body.try_next().await? {
        bytes += part.len() as u64;
    }
    ensure!(
        bytes == end - start,
        "range {start}..{end} returned {bytes} bytes"
    );
    Ok((ledgers, bytes))
}

/// Prints one table row; returns the totals.
fn report(source: &str, requests: usize, counts: &[Count], started: Instant) -> Count {
    let secs = started.elapsed().as_secs_f64();
    let (ledgers, bytes) = counts
        .iter()
        .fold((0, 0), |(l, b), (cl, cb)| (l + cl, b + cb));
    let mb = bytes as f64 / 1e6;
    println!(
        "| {source} | {requests} | {ledgers} | {mb:.0} | {secs:.1} | {:.0} | {:.1} |",
        ledgers as f64 / secs,
        mb / secs
    );
    (ledgers, bytes)
}

/// None on anything unexpected: main prints usage.
fn parse(mut args: impl Iterator<Item = String>) -> Option<Args> {
    let (mut chunk, mut store) = (None, None);
    let (mut threads, mut ledgers) = (16, 2000);
    while let Some(flag) = args.next() {
        let value = args.next()?;
        match flag.as_str() {
            "--chunk" => chunk = Some(value.parse().ok()?),
            "--store" => store = Some(value),
            "--threads" => threads = value.parse().ok().filter(|&t| t > 0)?,
            "--ledgers" => ledgers = value.parse().ok().filter(|&l| l > 0)?,
            _ => return None,
        }
    }
    Some(Args {
        chunk: chunk?,
        store: store?,
        threads,
        ledgers,
    })
}
