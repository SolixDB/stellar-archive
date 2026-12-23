//! Which ledgers a tail file covers (offline), and real tail files in a temp folder.
//! Live (hits the SDF lake): `cargo test --release --test tail -- --ignored`.

use std::cell::Cell;
use std::path::{Path, PathBuf};

use stellar_archive::{
    Error, Lake, PUBNET_PASSPHRASE, PUBNET_URL, decode_batch, hex, history_entry, newest_ledger,
    open_store, parse_hash, read_chunk_index, read_file_header, read_hdr, read_idx, write_tail,
};

const NET: &str = PUBNET_PASSPHRASE;
/// Last ledger of chunk 4092.
const END: u32 = 65_487_999;

/// Searches 100..=`end` when the ledgers up to `tip` exist; also how many it asked for.
async fn search(tip: u32, end: u32) -> (Option<u32>, u32) {
    let asked = Cell::new(0);
    let exists = async |ledger: u32| {
        assert!((100..=end).contains(&ledger), "asked for {ledger}");
        asked.set(asked.get() + 1);
        Ok(ledger <= tip)
    };
    (newest_ledger(100, end, exists).await.unwrap(), asked.get())
}

#[tokio::test]
async fn finds_the_newest_ledger() {
    // 1. Every possible tip, for a few lengths: nothing new, some, all, and past the end.
    for end in [100, 101, 102, 107, 163] {
        for tip in 99..=end + 5 {
            let want = (tip >= 100).then_some(tip.min(end));
            assert_eq!(search(tip, end).await.0, want, "tip {tip}, end {end}");
        }
    }
    // 2. A whole chunk ahead: stops soon after the tip, not at the end of the chunk.
    let (found, asked) = search(820, 16_099).await;
    assert_eq!(found, Some(820));
    assert!(asked <= 800, "{asked}");
}

/// The lake doesn't always upload in order: a ledger can be missing for an hour while later ones exist.
#[tokio::test]
async fn stops_before_a_gap() {
    for gap in 100..=163 {
        let exists = async |ledger| Ok(ledger != gap);
        let want = (gap > 100).then(|| gap - 1);
        assert_eq!(newest_ledger(100, 163, exists).await.unwrap(), want);
    }
}

#[tokio::test]
async fn a_failed_fetch_is_an_error() {
    let fails = async |_| Err(Error::MissingLedger(100));
    assert!(newest_ledger(100, 200, fails).await.is_err());
}

fn temp_dir(name: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!("sa-tail-{name}-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    dir
}

/// A manifest whose newest ledger is `ledger`.
fn put_manifest(dir: &Path, ledger: u32, hash: &str) {
    let m = serde_json::json!({
        "format": "solixdb-archive", "version": "1.0", "network": NET, "chunk_size": 16000,
        "generation": 7, "updated_at": "2026-12-22T00:00:00Z", "sealed": [[4091, 4091]],
        "tail": [], "latest": { "ledger": ledger, "hash": hash, "close_time": 1 },
        "size_bytes": 5
    });
    std::fs::create_dir_all(dir.join("pubnet/v1")).unwrap();
    std::fs::write(manifest_file(dir), m.to_string()).unwrap();
}

fn manifest_file(dir: &Path) -> PathBuf {
    dir.join("pubnet/v1/manifest.json")
}

async fn lake() -> Lake {
    Lake::connect(PUBNET_URL, NET).await.unwrap()
}

async fn hash_of(lake: &Lake, ledger: u32) -> String {
    let record = lake.fetch(ledger).await.unwrap().unwrap();
    let batch = decode_batch(&record).unwrap();
    hex(&history_entry(&batch.ledger_close_metas[0]).hash.0)
}

#[tokio::test]
#[ignore = "live: SDF lake"]
async fn tail_file_runs_to_the_end_of_the_chunk() {
    let (dir, lake) = (temp_dir("files"), lake().await);
    let first = END - 9;
    put_manifest(&dir, first - 1, &hash_of(&lake, first - 1).await);
    let store = open_store(dir.to_str().unwrap()).unwrap();
    let m = write_tail(&lake, store.as_ref(), "pubnet").await.unwrap();

    // 1. The manifest: one file, up to the chunk's last ledger though the lake has more.
    let on_disk = std::fs::read(manifest_file(&dir)).unwrap();
    assert_eq!(on_disk, serde_json::to_vec_pretty(&m).unwrap());
    assert_eq!((m.generation, m.size_bytes), (8, 5));
    let [t] = m.tail.as_slice() else {
        panic!("{:?}", m.tail)
    };
    assert_eq!((t.first, t.last), (first, END));
    assert_eq!(t.path, "tail/0065487990-0065487999");
    assert_eq!(m.latest.ledger, END);
    assert_eq!(m.latest.hash, hash_of(&lake, END).await);

    // 2. The five files, at the listed sizes, readable by the same readers as a chunk's.
    let read = |ext: &str, size: u64| {
        let bytes = std::fs::read(dir.join(format!("pubnet/v1/{}.{ext}", t.path))).unwrap();
        assert_eq!(bytes.len() as u64, size, "{ext}");
        bytes
    };
    let f = &t.files;
    let sha = parse_hash(&f.lcm.sha256).unwrap();
    let lcm = read("lcm", f.lcm.size);
    let (header, _) = read_file_header(&lcm).unwrap();
    assert_eq!(header.get("first"), Some("65487990"));
    assert_eq!(header.get("count"), Some("10"));
    let hdr = read_hdr(&read("hdr", f.hdr.size), NET, first, Some(&sha)).unwrap();
    assert_eq!(hdr.len(), 10);
    assert_eq!(hdr[9].close_time, m.latest.close_time);
    for (kind, bytes) in [
        ("tx-ledger", read("txidx", f.txidx.size)),
        ("account-ledger", read("acctidx", f.acctidx.size)),
    ] {
        let entries = read_chunk_index(&bytes, kind, NET, first, Some(&sha)).unwrap();
        assert!(!entries.is_empty());
        assert!(entries.iter().all(|e| (first..=END).contains(&e.ledger)));
    }

    // 3. Every record is the lake's object, byte for byte.
    let idx = read_idx(&read("idx", f.idx.size), NET, first, Some(&sha)).unwrap();
    for (ledger, o) in (first..).zip(&idx) {
        let record = &lcm[o.offset as usize..][..o.len as usize];
        assert_eq!(record, &lake.fetch(ledger).await.unwrap().unwrap()[..]);
    }
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
#[ignore = "live: SDF lake"]
async fn nothing_new_or_a_broken_chain_changes_nothing() {
    let lake = lake().await;
    for (name, ledger, ok) in [("idle", 4_000_000_000, true), ("chain", END - 3, false)] {
        let dir = temp_dir(name);
        // No ledger has this hash, so the chain can't hold.
        put_manifest(&dir, ledger, &hex(&[7; 32]));
        let before = std::fs::read(manifest_file(&dir)).unwrap();
        let store = open_store(dir.to_str().unwrap()).unwrap();
        let result = write_tail(&lake, store.as_ref(), "pubnet").await;
        assert_eq!(result.is_ok(), ok, "{name}");
        assert_eq!(
            std::fs::read(manifest_file(&dir)).unwrap(),
            before,
            "{name}"
        );
        let left = std::fs::read_dir(dir.join("pubnet/v1/tail")).map_or(0, |d| d.count());
        assert_eq!(left, 0, "{name}: files left");
        let _ = std::fs::remove_dir_all(&dir);
    }
}
