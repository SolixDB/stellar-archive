//! Live (hits the SDF lake). Run: `cargo test --test pack_live -- --ignored`.

use std::path::{Path, PathBuf};

use sha2::{Digest, Sha256};
use stellar_archive::{
    ChunkInfo, Error, Lake, PACKER, PUBNET_PASSPHRASE, PUBNET_URL, PackOptions, decode_batch,
    header_entry, hex, open_store, pack_chunk, read_chunk_index, read_hdr, read_idx, reindex,
};

const LAST: u32 = 499;

fn opts(chunk: u32, last: u32) -> PackOptions {
    PackOptions {
        chunk,
        network_dir: "pubnet".into(),
        concurrency: 32,
        prev_hash: None,
        last: Some(last),
    }
}

fn temp_dir(name: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!("stellar-archive-{name}-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    dir
}

async fn pack(dir: &Path, chunk: u32, last: u32) -> Result<ChunkInfo, Error> {
    let lake = Lake::connect(PUBNET_URL, PUBNET_PASSPHRASE).await.unwrap();
    let store = open_store(dir.to_str().unwrap()).unwrap();
    pack_chunk(&lake, store.as_ref(), &opts(chunk, last)).await
}

fn read(dir: &Path, ext: &str) -> Vec<u8> {
    std::fs::read(dir.join(format!("pubnet/v1/chunks/000000.{ext}"))).unwrap()
}

#[tokio::test]
#[ignore = "live: SDF lake"]
async fn short_range_packs_deterministically() {
    let (a, b) = (temp_dir("a"), temp_dir("b"));
    pack(&a, 0, LAST).await.unwrap();
    pack(&b, 0, LAST).await.unwrap();
    for ext in ["lcm", "idx", "hdr", "txidx", "acctidx"] {
        assert_eq!(
            read(&a, ext),
            read(&b, ext),
            ".{ext} differs between two packs"
        );
    }

    // Every record is the lake object, byte for byte; the readers accept what pack wrote.
    let lcm = read(&a, "lcm");
    let sha: [u8; 32] = Sha256::digest(&lcm).into();
    let offsets = read_idx(&read(&a, "idx"), PUBNET_PASSPHRASE, 0, Some(&sha)).unwrap();
    let headers = read_hdr(&read(&a, "hdr"), PUBNET_PASSPHRASE, 0, Some(&sha)).unwrap();
    assert_eq!(
        (offsets.len(), headers.len()),
        (LAST as usize + 1, LAST as usize + 1)
    );
    let lake = Lake::connect(PUBNET_URL, PUBNET_PASSPHRASE).await.unwrap();
    for ledger in [2, 3, 250, LAST] {
        let o = offsets[ledger as usize];
        let record = &lcm[o.offset as usize..][..o.len as usize];
        assert_eq!(
            record,
            &lake.fetch(ledger).await.unwrap().unwrap()[..],
            "ledger {ledger}"
        );
    }
    let _ = std::fs::remove_dir_all(&a);
    let _ = std::fs::remove_dir_all(&b);
}

#[tokio::test]
#[ignore = "live: SDF lake"]
async fn json_matches_files() {
    let dir = temp_dir("json");
    let info = pack(&dir, 0, LAST).await.unwrap();
    let on_disk: ChunkInfo = serde_json::from_slice(&read(&dir, "json")).unwrap();
    assert_eq!(on_disk, info);
    for (ext, file) in [
        ("lcm", &info.files.lcm),
        ("idx", &info.files.idx),
        ("hdr", &info.files.hdr),
        ("txidx", &info.files.txidx),
        ("acctidx", &info.files.acctidx),
    ] {
        let bytes = read(&dir, ext);
        assert_eq!(bytes.len() as u64, file.size, ".{ext} size");
        assert_eq!(hex(&Sha256::digest(&bytes)), file.sha256, ".{ext} sha256");
    }
    assert_eq!((info.first, info.last), (0, LAST));
    assert_eq!(
        info.prev_hash,
        "0".repeat(64),
        "chunk 0 has no ledger before it"
    );
    let _ = std::fs::remove_dir_all(&dir);
}

/// The packed `.lcm` alone rebuilds all four derived files pack wrote, byte for byte.
#[tokio::test]
#[ignore = "live: SDF lake"]
async fn reindex_matches_pack() {
    let dir = temp_dir("reindex");
    pack(&dir, 0, LAST).await.unwrap();
    let lcm = read(&dir, "lcm");
    let sha: [u8; 32] = Sha256::digest(&lcm).into();
    let rebuilt = reindex(lcm.as_slice()).unwrap();
    assert_eq!(rebuilt.data_sha256, sha);
    for (ext, bytes) in rebuilt.files(Some(PACKER)) {
        assert_eq!(bytes, read(&dir, ext), ".{ext} differs from a rebuild");
    }
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
#[ignore = "live: SDF lake"]
async fn missing_ledger_writes_nothing() {
    // Chunk 9000 starts at ledger 144,000,000: years past the lake's tip.
    let dir = temp_dir("missing");
    let err = pack(&dir, 9000, 144_000_010).await.unwrap_err();
    assert!(matches!(err, Error::MissingLedger(144_000_000)), "{err}");
    let files = walk(&dir);
    assert!(files.is_empty(), "left behind: {files:?}");
    let _ = std::fs::remove_dir_all(&dir);
}

/// A second pack of a complete chunk returns its `.json` and leaves every file alone.
#[tokio::test]
#[ignore = "live: SDF lake"]
async fn second_pack_skips() {
    let dir = temp_dir("skip");
    let info = pack(&dir, 0, LAST).await.unwrap();
    // Same size, different bytes: only a skip leaves this in place (a repack would restore it).
    let lcm = dir.join("pubnet/v1/chunks/000000.lcm");
    std::fs::write(&lcm, vec![0u8; info.files.lcm.size as usize]).unwrap();
    let again = pack(&dir, 0, LAST).await.unwrap();
    assert_eq!(again, info, "skip returns the stored .json");
    assert!(
        read(&dir, "lcm").iter().all(|&b| b == 0),
        ".lcm was repacked"
    );
    let _ = std::fs::remove_dir_all(&dir);
}

/// A chunk whose `.json` is there but a file is missing, or that was packed to a different
/// `last`, is packed again.
#[tokio::test]
#[ignore = "live: SDF lake"]
async fn incomplete_chunk_repacks() {
    let dir = temp_dir("repack");
    let info = pack(&dir, 0, LAST).await.unwrap();
    let hdr = read(&dir, "hdr");
    std::fs::remove_file(dir.join("pubnet/v1/chunks/000000.hdr")).unwrap();
    let again = pack(&dir, 0, LAST).await.unwrap();
    assert_eq!(again.files, info.files);
    assert_eq!(read(&dir, "hdr"), hdr, ".hdr not rewritten");

    let longer = pack(&dir, 0, LAST + 10).await.unwrap();
    assert_eq!(longer.last, LAST + 10, "a different last must not skip");
    let _ = std::fs::remove_dir_all(&dir);
}

/// `{id}.json` `prev_hash` is the hash of ledger `first - 1`, read from the ledger's own header:
/// chunks packed in parallel (no `--prev-hash`) can still be chained.
#[tokio::test]
#[ignore = "live: SDF lake"]
async fn prev_hash_is_the_ledger_before() {
    let dir = temp_dir("prev");
    let info = pack(&dir, 1, 16_001).await.unwrap();
    let lake = Lake::connect(PUBNET_URL, PUBNET_PASSPHRASE).await.unwrap();
    let record = lake.fetch(15_999).await.unwrap().expect("ledger 15999");
    let batch = decode_batch(&record).unwrap();
    assert_eq!(
        info.prev_hash,
        hex(&header_entry(&batch.ledger_close_metas[0]).hash)
    );
    let _ = std::fs::remove_dir_all(&dir);
}

/// Every file under `dir` (empty folders don't count).
fn walk(dir: &Path) -> Vec<PathBuf> {
    let Ok(entries) = std::fs::read_dir(dir) else {
        return Vec::new();
    };
    entries
        .flatten()
        .flat_map(|e| {
            if e.path().is_dir() {
                walk(&e.path())
            } else {
                vec![e.path()]
            }
        })
        .collect()
}

/// On recent ledgers: the chunk index files `pack` writes equal a rebuild from the `.lcm` alone,
/// hold real entries, and nothing is written outside the chunk folder.
#[tokio::test]
#[ignore = "live: SDF lake"]
async fn chunk_index_files_match_rebuild_from_lcm() {
    // 1. 100 recent ledgers: chunk 0's early ledgers have almost no transactions.
    const CHUNK: u32 = 4092;
    const FIRST: u32 = CHUNK * 16_000;
    let dir = temp_dir("chunkidx");
    pack(&dir, CHUNK, FIRST + 99).await.unwrap();
    let chunk = dir.join("pubnet/v1/chunks");
    let lcm = std::fs::read(chunk.join("004092.lcm")).unwrap();
    let sha: [u8; 32] = Sha256::digest(&lcm).into();

    // 2. Same bytes as a rebuild, and the reader accepts them.
    let net = PUBNET_PASSPHRASE;
    let rebuilt = reindex(lcm.as_slice()).unwrap().files(Some(PACKER));
    for (ext, bytes) in rebuilt {
        let file = std::fs::read(chunk.join(format!("004092.{ext}"))).unwrap();
        assert_eq!(bytes, file, ".{ext} differs from a rebuild");
        let kind = match ext {
            "txidx" => "tx-ledger",
            "acctidx" => "account-ledger",
            _ => continue,
        };
        let entries = read_chunk_index(&file, kind, net, FIRST, Some(&sha)).unwrap();
        assert!(
            entries.len() > 100 * 300,
            ".{ext}: only {} entries",
            entries.len()
        );
    }

    // 3. Six files, all in the chunk folder.
    let mut files = walk(&dir);
    files.sort();
    let names: Vec<_> = files
        .iter()
        .map(|f| f.strip_prefix(&chunk).unwrap())
        .collect();
    assert_eq!(
        names,
        [
            "004092.acctidx",
            "004092.hdr",
            "004092.idx",
            "004092.json",
            "004092.lcm",
            "004092.txidx"
        ]
        .map(Path::new)
    );
    let _ = std::fs::remove_dir_all(&dir);
}
