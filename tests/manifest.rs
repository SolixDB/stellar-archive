//! Offline: fake chunks in a temp folder (`.json` + `.hdr` only; the manifest reads nothing else).

use std::path::{Path, PathBuf};

use stellar_archive::{
    ChunkInfo, Error, FileInfo, Files, HeaderEntry, PUBNET_PASSPHRASE, chunk_path, first_ledger,
    hex, open_store, write_hdr, write_manifest,
};

fn temp_dir(name: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!("sa-manifest-{name}-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    dir
}

/// Hash of ledger `n` in the fake chain: every byte = n % 251 + 1 (never zero).
fn hash(n: u32) -> [u8; 32] {
    [(n % 251 + 1) as u8; 32]
}

fn file(size: u64) -> FileInfo {
    FileInfo {
        size,
        sha256: hex(&[7u8; 32]),
    }
}

/// Writes chunk `id`'s `.json` and `.hdr`; `prev` overrides its prev_hash.
fn fake_chunk(dir: &Path, id: u32, prev: Option<[u8; 32]>) {
    let first = first_ledger(id);
    let last = first + 15_999;
    let entries: Vec<HeaderEntry> = (first..=last)
        .map(|n| HeaderEntry {
            hash: hash(n),
            close_time: 1_700_000_000 + n as u64,
        })
        .collect();
    let info = ChunkInfo {
        chunk: id,
        first,
        last,
        prev_hash: hex(&prev.unwrap_or(hash(first - 1))),
        first_hash: hex(&hash(first)),
        last_hash: hex(&hash(last)),
        files: Files {
            lcm: file(1000),
            idx: file(100),
            hdr: file(10),
            txidx: file(1),
            acctidx: file(2),
        },
        packer: "test".into(),
        packed_at: "2026-12-18T00:00:00Z".into(),
    };
    let put = |ext: &str, bytes: Vec<u8>| {
        let p = dir.join(chunk_path("pubnet", id, ext));
        std::fs::create_dir_all(p.parent().unwrap()).unwrap();
        std::fs::write(p, bytes).unwrap();
    };
    put(
        "hdr",
        write_hdr(PUBNET_PASSPHRASE, first, &[7u8; 32], None, &entries),
    );
    put("json", serde_json::to_vec(&info).unwrap());
}

async fn run(dir: &Path) -> Result<stellar_archive::Manifest, Error> {
    let store = open_store(dir.to_str().unwrap()).unwrap();
    write_manifest(store.as_ref(), "pubnet", PUBNET_PASSPHRASE).await
}

fn manifest_file(dir: &Path) -> PathBuf {
    dir.join("pubnet/v1/manifest.json")
}

#[tokio::test]
async fn ranges_gaps_latest_and_rerun() {
    let dir = temp_dir("ok");
    for id in [3, 4, 5, 9] {
        fake_chunk(&dir, id, None);
    }
    let m = run(&dir).await.unwrap();
    assert_eq!(m.sealed, vec![[3, 5], [9, 9]]);
    assert_eq!(m.size_bytes, 4 * 1113);
    assert_eq!(m.generation, 1);
    assert_eq!(m.latest.ledger, 159_999);
    assert_eq!(m.latest.hash, hex(&hash(159_999)));
    assert_eq!(m.latest.close_time, 1_700_000_000 + 159_999);
    assert!(m.tail.is_empty());
    let on_disk: serde_json::Value =
        serde_json::from_slice(&std::fs::read(manifest_file(&dir)).unwrap()).unwrap();
    assert!(on_disk.get("indexes").is_none(), "indexes must be absent");

    // Rerun: same content, generation + 1.
    let again = run(&dir).await.unwrap();
    assert_eq!(again.generation, 2);
    assert_eq!(
        (again.sealed, again.size_bytes, again.latest),
        (m.sealed, m.size_bytes, m.latest)
    );
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn broken_chain_writes_nothing() {
    let dir = temp_dir("chain");
    fake_chunk(&dir, 3, None);
    fake_chunk(&dir, 4, Some([0u8; 32]));
    let err = run(&dir).await.unwrap_err();
    assert!(
        matches!(err, Error::HashChain { ledger: 64_000, .. }),
        "{err}"
    );
    assert!(!manifest_file(&dir).exists());
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn partial_chunk_is_an_error() {
    let dir = temp_dir("partial");
    fake_chunk(&dir, 3, None);
    let p = dir.join(chunk_path("pubnet", 3, "json"));
    let mut info: ChunkInfo = serde_json::from_slice(&std::fs::read(&p).unwrap()).unwrap();
    info.last -= 1;
    std::fs::write(&p, serde_json::to_vec(&info).unwrap()).unwrap();
    assert!(run(&dir).await.is_err());
    assert!(!manifest_file(&dir).exists());
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn empty_store_is_an_error() {
    let dir = temp_dir("empty");
    std::fs::create_dir_all(&dir).unwrap();
    assert!(run(&dir).await.is_err());
    let _ = std::fs::remove_dir_all(&dir);
}

/// Sealing a chunk rewrites the manifest from the chunk files: the published indexes must survive
/// it, still naming only the chunks they cover, and count in `size_bytes`.
#[tokio::test]
async fn indexes_survive_a_new_chunk() {
    let dir = temp_dir("indexes");
    fake_chunk(&dir, 3, None);
    run(&dir).await.unwrap();

    // 1. An index over chunk 3 is published.
    let read = || -> serde_json::Value {
        serde_json::from_slice(&std::fs::read(manifest_file(&dir)).unwrap()).unwrap()
    };
    let indexes = serde_json::json!({ "tx": { "base": {
        "path": "txidx/base/g000002", "shard_bits": 12, "chunks": [[3, 3]]
    } } });
    let mut published = read();
    published["indexes"] = indexes.clone();
    std::fs::write(manifest_file(&dir), published.to_string()).unwrap();
    // Its files, and an older generation's: no reader is sent there, so it doesn't count.
    for (path, size) in [
        ("g000002/000", 500),
        ("g000002/001", 70),
        ("g000001/000", 9),
    ] {
        let p = dir.join(format!("pubnet/v1/txidx/base/{path}.idx"));
        std::fs::create_dir_all(p.parent().unwrap()).unwrap();
        std::fs::write(p, vec![0u8; size]).unwrap();
    }

    // 2. Chunk 4 is sealed.
    fake_chunk(&dir, 4, None);
    run(&dir).await.unwrap();
    let after = read();
    assert_eq!(after["sealed"], serde_json::json!([[3, 4]]));
    assert_eq!(after["indexes"], indexes);
    assert_eq!(after["size_bytes"], 2 * 1113 + 570);
    let _ = std::fs::remove_dir_all(&dir);
}

/// A tail file as the manifest lists it.
fn tail_file(first: u32, last: u32) -> serde_json::Value {
    let file = serde_json::json!({ "size": 50, "sha256": hex(&[7u8; 32]) });
    serde_json::json!({
        "first": first, "last": last, "path": format!("tail/{first:010}-{last:010}"),
        "lcm": file, "idx": file, "hdr": file, "txidx": file, "acctidx": file
    })
}

/// Chunk 3 sealed, and `tail` published after it with `latest` at its last ledger.
async fn with_tail(name: &str, tail: &[serde_json::Value]) -> (PathBuf, serde_json::Value) {
    let dir = temp_dir(name);
    fake_chunk(&dir, 3, None);
    run(&dir).await.unwrap();
    let mut m = read(&dir);
    let last = tail.last().unwrap()["last"].as_u64().unwrap() as u32;
    m["tail"] = tail.into();
    m["latest"] = serde_json::json!({
        "ledger": last, "hash": hex(&hash(last)), "close_time": 1_700_000_000 + last as u64
    });
    std::fs::write(manifest_file(&dir), m.to_string()).unwrap();
    (dir, m)
}

fn read(dir: &Path) -> serde_json::Value {
    serde_json::from_slice(&std::fs::read(manifest_file(dir)).unwrap()).unwrap()
}

#[tokio::test]
async fn sealing_a_chunk_drops_its_tail_files() {
    // 1. All of the tail is in chunk 4: gone once 4 is sealed, and `latest` is the chunk's end.
    let tail = [tail_file(64_000, 64_719), tail_file(64_720, 79_999)];
    let (dir, _) = with_tail("tail-sealed", &tail).await;
    fake_chunk(&dir, 4, None);
    let m = run(&dir).await.unwrap();
    assert!(m.tail.is_empty());
    assert_eq!(m.latest.ledger, 79_999);
    assert_eq!(m.latest.hash, hex(&hash(79_999)));
    let _ = std::fs::remove_dir_all(&dir);

    // 2. Sealing was late and the tail already reaches into chunk 5: that part stays.
    let tail = [tail_file(64_000, 79_999), tail_file(80_000, 80_719)];
    let (dir, before) = with_tail("tail-late", &tail).await;
    fake_chunk(&dir, 4, None);
    run(&dir).await.unwrap();
    let after = read(&dir);
    assert_eq!(after["sealed"], serde_json::json!([[3, 4]]));
    assert_eq!(after["tail"], serde_json::json!([tail[1]]));
    assert_eq!(after["latest"], before["latest"]);
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn a_backfill_keeps_the_tail() {
    let tail = [tail_file(64_000, 64_719), tail_file(64_720, 65_439)];
    let (dir, before) = with_tail("tail-backfill", &tail).await;
    fake_chunk(&dir, 2, None);
    run(&dir).await.unwrap();
    let after = read(&dir);
    assert_eq!(after["sealed"], serde_json::json!([[2, 3]]));
    assert_eq!(after["tail"], before["tail"]);
    assert_eq!(after["latest"], before["latest"]);
    // Tail files aren't sealed chunks: not in size_bytes.
    assert_eq!(after["size_bytes"], 2 * 1113);
    let _ = std::fs::remove_dir_all(&dir);
}
