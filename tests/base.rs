//! The tx index `base` level: every chunk's entries merged into 4,096 shards, then the manifest.
//! Lookups here follow docs/format.md ("Lookup") on their own, with ranged reads only.
//! Offline: `cargo test --test base`. Ignored ones say what they need.

use std::path::{Path as FsPath, PathBuf};

use futures_util::{StreamExt, stream};
use object_store::http::{HttpBuilder, HttpStore};
use object_store::{ObjectStore, ObjectStoreExt, path::Path};
use stellar_archive::{
    ChunkInfo, Entry, FileInfo, Files, Header, Lake, PUBNET_PASSPHRASE, PUBNET_URL, build_base,
    chunk_of, chunk_path, decode_batch, first_ledger, hex, ledger_sequence, open_store, parse_hash,
    read_chunk_index, read_idx, tx_key, write_chunk_index,
};
use stellar_xdr::{LedgerCloseMeta, TransactionResultPair, TransactionResultResult};

const NET: &str = PUBNET_PASSPHRASE;
const SHA: [u8; 32] = [7; 32];
/// In chunks 3 and 4: two transactions that share their first 8 hash bytes.
const SHARED_KEY: u64 = 0x5555_0000_0000_0001;
/// In 3,000 ledgers of chunk 9: a run over several blocks.
const LONG_KEY: u64 = 0x9999_0000_0000_0001;

fn temp_dir(name: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!("sa-base-{name}-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    dir
}

fn write(dir: &FsPath, path: &str, bytes: &[u8]) {
    let p = dir.join(path);
    std::fs::create_dir_all(p.parent().unwrap()).unwrap();
    std::fs::write(p, bytes).unwrap();
}

/// Well-spread keys, like hash bytes (splitmix64).
fn mix(n: u64) -> u64 {
    let z = n.wrapping_add(1).wrapping_mul(0x9e37_79b9_7f4a_7c15);
    let z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
    let z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
    z ^ (z >> 31)
}

/// Writes chunk `id`'s `.json` and `.txidx` (the base reads nothing else).
fn fake_chunk(dir: &FsPath, id: u32, entries: &mut Vec<Entry>) {
    let first = first_ledger(id);
    let txidx = write_chunk_index("tx-ledger", NET, first, &SHA, None, entries);
    let file = |size: usize| FileInfo {
        size: size as u64,
        sha256: hex(&SHA),
    };
    let info = ChunkInfo {
        chunk: id,
        first,
        last: first + 15_999,
        prev_hash: hex(&SHA),
        first_hash: hex(&SHA),
        last_hash: hex(&SHA),
        files: Files {
            lcm: file(1),
            idx: file(1),
            hdr: file(1),
            txidx: file(txidx.len()),
            acctidx: file(1),
        },
        packer: "test".into(),
        packed_at: "2026-12-20T00:00:00Z".into(),
    };
    write(dir, &chunk_path("pubnet", id, "txidx"), &txidx);
    let json = serde_json::to_vec(&info).unwrap();
    write(dir, &chunk_path("pubnet", id, "json"), &json);
}

fn fake_manifest(dir: &FsPath, sealed: &[[u32; 2]]) {
    let m = serde_json::json!({
        "format": "solixdb-archive", "version": "1.0", "network": NET, "chunk_size": 16000,
        "generation": 3, "updated_at": "2026-12-18T07:08:09Z", "sealed": sealed, "tail": [],
        "latest": { "ledger": 159999, "hash": hex(&SHA), "close_time": 1700000000u64 },
        "size_bytes": 123
    });
    let json = serde_json::to_vec(&m).unwrap();
    write(dir, "pubnet/v1/manifest.json", &json);
}

/// Chunks 3, 4 and 9 (a gap, as in a backfill); returns every entry, sorted.
fn fake_archive(dir: &FsPath) -> Vec<Entry> {
    let mut all = Vec::new();
    for id in [3u32, 4, 9] {
        let first = first_ledger(id);
        let mut entries: Vec<Entry> = (0..5000u64)
            .map(|i| Entry {
                key: mix(id as u64 * 10_000 + i),
                ledger: first + (i % 16_000) as u32,
            })
            .collect();
        // The ends of the key range, and both sides of every 1/16th of it (shards 000, 0ff, 100, …).
        entries.push(Entry {
            key: 0,
            ledger: first,
        });
        entries.push(Entry {
            key: u64::MAX,
            ledger: first + 15_999,
        });
        for top in 1..16u64 {
            entries.push(Entry {
                key: top << 60,
                ledger: first + top as u32,
            });
            entries.push(Entry {
                key: (top << 60) - 1,
                ledger: first + top as u32,
            });
        }
        if id != 9 {
            entries.push(Entry {
                key: SHARED_KEY,
                ledger: first + 77,
            });
        } else {
            entries.extend((0..3000).map(|i| Entry {
                key: LONG_KEY,
                ledger: first + i,
            }));
        }
        fake_chunk(dir, id, &mut entries);
        all.extend(entries);
    }
    all.sort_unstable();
    fake_manifest(dir, &[[3, 4], [9, 9]]);
    all
}

async fn run(dir: &FsPath) -> stellar_archive::Result<stellar_archive::Manifest> {
    let store = open_store(dir.to_str().unwrap()).unwrap();
    build_base(store.as_ref(), "pubnet", NET).await
}

fn manifest(dir: &FsPath) -> serde_json::Value {
    serde_json::from_slice(&std::fs::read(dir.join("pubnet/v1/manifest.json")).unwrap()).unwrap()
}

fn parse_entries(bytes: &[u8]) -> Vec<Entry> {
    let (entries, _) = bytes.as_chunks::<12>();
    entries
        .iter()
        .map(|e| Entry {
            key: u64::from_le_bytes(e[..8].try_into().unwrap()),
            ledger: u32::from_le_bytes(e[8..].try_into().unwrap()),
        })
        .collect()
}

/// Every entry of a level in shard order; checks each shard's name, header and key range.
fn read_level(dir: &FsPath, level_path: &str, generation: &str) -> Vec<Entry> {
    let folder = dir.join("pubnet/v1").join(level_path);
    assert_eq!(std::fs::read_dir(&folder).unwrap().count(), 4096);
    let mut all = Vec::new();
    for shard in 0..4096u64 {
        let file = std::fs::read(folder.join(format!("{shard:03x}.idx"))).unwrap();
        let (header, h) = Header::parse(&file, "shard").unwrap();
        assert_eq!(header.get("kind"), Some("tx-ledger"));
        assert_eq!(header.get("network"), Some(NET));
        assert_eq!(header.get("level"), Some("base"));
        assert_eq!(header.get("generation"), Some(generation));
        assert_eq!(header.get("shard"), Some(shard.to_string().as_str()));
        assert_eq!(header.get("shard_bits"), Some("12"));
        let count: usize = header.get("count").unwrap().parse().unwrap();
        let body = h + 12 * count.div_ceil(1024);
        assert_eq!(file.len(), body + 12 * count, "shard {shard:03x}");
        let entries = parse_entries(&file[body..]);
        assert!(entries.iter().all(|e| e.key >> 52 == shard), "{shard:03x}");
        all.extend(entries);
    }
    all
}

/// docs/format.md "Lookup", steps 1 and 2: candidate ledgers for `key`, and how many blocks were
/// read. `level` is the shard folder's path in `store`.
async fn lookup(store: &dyn ObjectStore, level: &str, key: u64) -> (Vec<u32>, usize) {
    // 1. Shard = top 12 bits; its header, then its fence table.
    let path = Path::from(format!("{level}/{:03x}.idx", key >> 52));
    let head = store.get_range(&path, 0..1024).await.unwrap();
    let (header, h) = Header::parse(&head, "shard").unwrap();
    let count: usize = header.get("count").unwrap().parse().unwrap();
    if count == 0 {
        return (Vec::new(), 0);
    }
    let fences = count.div_ceil(1024);
    let body = h + 12 * fences;
    let range = |from: usize, to: usize| from as u64..to as u64;
    let fence = parse_entries(&store.get_range(&path, range(h, body)).await.unwrap());

    // 2. Last block that starts below (key, 0) through last block that starts at or below (key, max).
    let from = fence.partition_point(|f| f.key < key).saturating_sub(1);
    let to = fence.partition_point(|f| f.key <= key);
    if to == 0 {
        return (Vec::new(), 0);
    }
    let blocks = range(body + 12 * 1024 * from, body + 12 * count.min(1024 * to));
    let entries = parse_entries(&store.get_range(&path, blocks).await.unwrap());
    let found = entries.iter().filter(|e| e.key == key).map(|e| e.ledger);
    (found.collect(), to - from)
}

#[tokio::test]
async fn every_entry_lands_once_in_its_shard() {
    let dir = temp_dir("merge");
    let all = fake_archive(&dir);
    run(&dir).await.unwrap();
    // Shards are in key order, so the level read end to end is the one sorted list.
    assert!(read_level(&dir, "txidx/base/g000004", "4") == all);
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn lookups_find_every_key_and_nothing_else() {
    let dir = temp_dir("lookup");
    let all = fake_archive(&dir);
    run(&dir).await.unwrap();
    let store = open_store(dir.to_str().unwrap()).unwrap();
    let level = "pubnet/v1/txidx/base/g000004";

    // 1. Every 50th entry, and the key both chunks hold.
    for e in all.iter().step_by(50).filter(|e| e.key != LONG_KEY) {
        let (ledgers, _) = lookup(store.as_ref(), level, e.key).await;
        assert!(ledgers.contains(&e.ledger), "{e:?}");
    }
    let (shared, _) = lookup(store.as_ref(), level, SHARED_KEY).await;
    assert_eq!(shared, [first_ledger(3) + 77, first_ledger(4) + 77]);

    // 2. A run over several blocks comes back whole, oldest first.
    let (long, blocks) = lookup(store.as_ref(), level, LONG_KEY).await;
    let want: Vec<u32> = (0..3000).map(|i| first_ledger(9) + i).collect();
    assert!(long == want);
    assert!(blocks >= 3, "{blocks} blocks");

    // 3. Keys nobody has.
    for n in 0..500 {
        let (ledgers, _) = lookup(store.as_ref(), level, mix(1_000_000 + n)).await;
        assert!(ledgers.is_empty());
    }
    let _ = std::fs::remove_dir_all(&dir);
}

/// Bytes of the three fake chunks' files: the real `.txidx`, and 1 byte for each of the other four.
fn chunk_bytes(dir: &FsPath) -> u64 {
    let txidx = |id| dir.join(chunk_path("pubnet", id, "txidx"));
    [3, 4, 9]
        .map(|id| std::fs::metadata(txidx(id)).unwrap().len() + 4)
        .iter()
        .sum()
}

fn folder_bytes(dir: &FsPath, level_path: &str) -> u64 {
    std::fs::read_dir(dir.join("pubnet/v1").join(level_path))
        .unwrap()
        .map(|f| f.unwrap().metadata().unwrap().len())
        .sum()
}

#[tokio::test]
async fn manifest_names_the_level_and_what_it_covers() {
    let dir = temp_dir("manifest");
    fake_archive(&dir);
    let before = manifest(&dir);
    let returned = run(&dir).await.unwrap();
    let after = manifest(&dir);

    // 1. The new level, under the generation that publishes it.
    assert_eq!(after["generation"], 4);
    let level = serde_json::json!({
        "path": "txidx/base/g000004", "shard_bits": 12, "chunks": [[3, 4], [9, 9]]
    });
    assert_eq!(
        after["indexes"],
        serde_json::json!({ "tx": { "base": level } })
    );
    assert_eq!(serde_json::to_value(&returned).unwrap(), after);

    // 2. size_bytes = the chunks' files + the new level. Nothing else moved, except updated_at.
    let total = chunk_bytes(&dir) + folder_bytes(&dir, "txidx/base/g000004");
    assert_eq!(after["size_bytes"], total);
    for field in [
        "format",
        "version",
        "network",
        "chunk_size",
        "sealed",
        "tail",
        "latest",
    ] {
        assert_eq!(after[field], before[field], "{field}");
    }

    // 3. Again: a new folder; the old one stays for readers that hold the old manifest, uncounted.
    run(&dir).await.unwrap();
    let again = manifest(&dir);
    assert_eq!(again["indexes"]["tx"]["base"]["path"], "txidx/base/g000005");
    assert!(dir.join("pubnet/v1/txidx/base/g000004/fff.idx").exists());
    let total = chunk_bytes(&dir) + folder_bytes(&dir, "txidx/base/g000005");
    assert_eq!(again["size_bytes"], total);
    let _ = std::fs::remove_dir_all(&dir);
}

/// Damages the fake archive, then expects an error and an untouched manifest.
async fn fails_cleanly(name: &str, damage: impl Fn(&FsPath)) {
    let dir = temp_dir(name);
    fake_archive(&dir);
    damage(&dir);
    let manifest = dir.join("pubnet/v1/manifest.json");
    let before = std::fs::read(&manifest).ok();
    assert!(run(&dir).await.is_err(), "{name}: no error");
    assert_eq!(std::fs::read(&manifest).ok(), before, "{name}: manifest");
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn a_bad_source_changes_nothing() {
    let txidx = |dir: &FsPath, id| dir.join(chunk_path("pubnet", id, "txidx"));

    fails_cleanly("no-manifest", |dir| {
        std::fs::remove_file(dir.join("pubnet/v1/manifest.json")).unwrap()
    })
    .await;
    fails_cleanly("nothing-sealed", |dir| fake_manifest(dir, &[])).await;
    fails_cleanly("missing-file", |dir| {
        std::fs::remove_file(txidx(dir, 4)).unwrap()
    })
    .await;
    fails_cleanly("short-file", |dir| {
        let bytes = std::fs::read(txidx(dir, 4)).unwrap();
        std::fs::write(txidx(dir, 4), &bytes[..bytes.len() - 12]).unwrap()
    })
    .await;
    // Chunk 3's index under chunk 4's name.
    fails_cleanly("wrong-chunk", |dir| {
        std::fs::copy(txidx(dir, 3), txidx(dir, 4))
            .map(drop)
            .unwrap()
    })
    .await;
    // An index built from another .lcm than the one {id}.json lists.
    fails_cleanly("wrong-data", |dir| {
        let first = first_ledger(4);
        let bytes = std::fs::read(txidx(dir, 4)).unwrap();
        let mut entries = read_chunk_index(&bytes, "tx-ledger", NET, first, None).unwrap();
        let other = write_chunk_index("tx-ledger", NET, first, &[8; 32], None, &mut entries);
        std::fs::write(txidx(dir, 4), other).unwrap()
    })
    .await;
    // The account index where the tx index should be, at the size {id}.json lists: only its kind is wrong.
    fails_cleanly("wrong-kind", |dir| {
        let first = first_ledger(4);
        let bytes = std::fs::read(txidx(dir, 4)).unwrap();
        let mut entries = read_chunk_index(&bytes, "tx-ledger", NET, first, None).unwrap();
        let other = write_chunk_index("account-ledger", NET, first, &SHA, None, &mut entries);
        let json = dir.join(chunk_path("pubnet", 4, "json"));
        let mut info: ChunkInfo = serde_json::from_slice(&std::fs::read(&json).unwrap()).unwrap();
        info.files.txidx.size = other.len() as u64;
        std::fs::write(json, serde_json::to_vec(&info).unwrap()).unwrap();
        std::fs::write(txidx(dir, 4), other).unwrap()
    })
    .await;
}

/// Every transaction hash of a ledger, read from its results here; a fee-bump's inner one too.
fn hashes(meta: &LedgerCloseMeta) -> Vec<[u8; 32]> {
    let results: Vec<&TransactionResultPair> = match meta {
        LedgerCloseMeta::V0(m) => m.tx_processing.iter().map(|t| &t.result).collect(),
        LedgerCloseMeta::V1(m) => m.tx_processing.iter().map(|t| &t.result).collect(),
        LedgerCloseMeta::V2(m) => m.tx_processing.iter().map(|t| &t.result).collect(),
    };
    let mut out = Vec::new();
    for pair in results {
        out.push(pair.transaction_hash.0);
        if let TransactionResultResult::TxFeeBumpInnerSuccess(inner)
        | TransactionResultResult::TxFeeBumpInnerFailed(inner) = &pair.result.result
        {
            out.push(inner.transaction_hash.0);
        }
    }
    out
}

/// Needs `out/` with chunk 4092, as `chunk_rules` does.
/// Run: `cargo test --release --test base real_chunk -- --ignored --nocapture`.
#[tokio::test]
#[ignore = "needs out/ with chunk 4092"]
async fn real_chunk_finds_every_transaction() {
    // 1. Only the chunk's .json and .txidx, in a fresh folder; build the level.
    let out = FsPath::new(env!("CARGO_MANIFEST_DIR")).join("out");
    let chunk = |ext| out.join(chunk_path("pubnet", 4092, ext));
    let dir = temp_dir("real");
    for ext in ["json", "txidx"] {
        let bytes = std::fs::read(chunk(ext)).unwrap();
        write(&dir, &chunk_path("pubnet", 4092, ext), &bytes);
    }
    fake_manifest(&dir, &[[4092, 4092]]);
    let start = std::time::Instant::now();
    run(&dir).await.unwrap();
    println!("built in {:.1?}", start.elapsed());

    // 2. The level holds exactly the chunk's entries.
    let first = first_ledger(4092);
    let txidx = std::fs::read(chunk("txidx")).unwrap();
    let entries = read_chunk_index(&txidx, "tx-ledger", NET, first, None).unwrap();
    assert!(read_level(&dir, "txidx/base/g000004", "4") == entries);

    // 3. Every hash of 100 ledgers spread over the chunk, from the .lcm itself.
    let store = open_store(dir.to_str().unwrap()).unwrap();
    let packed = open_store(out.to_str().unwrap()).unwrap();
    let idx = read_idx(&std::fs::read(chunk("idx")).unwrap(), NET, first, None).unwrap();
    let (mut looked_up, mut one_block) = (0usize, 0usize);
    for i in (0..16_000u32).step_by(160) {
        let o = idx[i as usize];
        let lcm = Path::from(chunk_path("pubnet", 4092, "lcm"));
        let range = o.offset..o.offset + o.len as u64;
        let record = packed.get_range(&lcm, range).await.unwrap();
        for hash in hashes(&decode_batch(&record).unwrap().ledger_close_metas[0]) {
            let level = "pubnet/v1/txidx/base/g000004";
            let (ledgers, blocks) = lookup(store.as_ref(), level, tx_key(&hash)).await;
            assert!(ledgers.contains(&(first + i)), "tx {}", hex(&hash));
            looked_up += 1;
            one_block += (blocks == 1) as usize;
        }
    }
    println!("{looked_up} hashes found, {one_block} with one block read");
    assert!(looked_up > 10_000);
    let _ = std::fs::remove_dir_all(&dir);
}

/// The public archive, and its manifest's tx `base`: its folder and the chunks it covers.
async fn published() -> (HttpStore, String, Vec<u32>) {
    let url = "https://archive.solixdb.com/pubnet/v1";
    let archive = HttpBuilder::new().with_url(url).build().unwrap();
    let json = archive.get(&Path::from("manifest.json")).await.unwrap();
    let m: serde_json::Value = serde_json::from_slice(&json.bytes().await.unwrap()).unwrap();
    let base = &m["indexes"]["tx"]["base"];
    let level = base["path"].as_str().expect("no tx base in the manifest");
    assert_eq!(base["shard_bits"], 12);
    let ranges: Vec<[u32; 2]> = serde_json::from_value(base["chunks"].clone()).unwrap();
    let chunks = ranges.iter().flat_map(|r| r[0]..=r[1]).collect();
    (archive, level.to_string(), chunks)
}

/// One ledger from the published chunk files: its `.idx` entry, then that range of the `.lcm`.
async fn archived_ledger(archive: &HttpStore, ledger: u32) -> LedgerCloseMeta {
    // 1. Where the ledger is: a 12-byte entry after the header.
    let chunk = chunk_of(ledger);
    let idx = Path::from(format!("chunks/{chunk:06}.idx"));
    let head = archive.get_range(&idx, 0..1024).await.unwrap();
    let (header, h) = Header::parse(&head, "idx").unwrap();
    let first = first_ledger(chunk);
    assert_eq!(header.get("first"), Some(first.to_string().as_str()));
    let at = h as u64 + 12 * (ledger - first) as u64;
    let entry = archive.get_range(&idx, at..at + 12).await.unwrap();
    let offset = u64::from_le_bytes(entry[..8].try_into().unwrap());
    let len = u32::from_le_bytes(entry[8..].try_into().unwrap()) as u64;

    // 2. The record itself: one ledger, the one asked for.
    let lcm = Path::from(format!("chunks/{chunk:06}.lcm"));
    let record = archive.get_range(&lcm, offset..offset + len).await.unwrap();
    let metas = decode_batch(&record).unwrap().ledger_close_metas;
    assert_eq!(metas.len(), 1);
    assert_eq!(ledger_sequence(&metas[0]), ledger);
    metas[0].clone()
}

/// docs/format.md "Lookup", every step: the index's candidates, and those that really hold `hash`.
async fn find(archive: &HttpStore, level: &str, hash: &[u8; 32]) -> (Vec<u32>, Vec<u32>) {
    let (candidates, _) = lookup(archive, level, tx_key(hash)).await;
    let mut confirmed = Vec::new();
    for &ledger in &candidates {
        if hashes(&archived_ledger(archive, ledger).await).contains(hash) {
            confirmed.push(ledger);
        }
    }
    (candidates, confirmed)
}

/// Transactions as Horizon lists them (`/ledgers/{n}/transactions?include_failed=true`, read
/// 2026-12-20): the first ledger of Protocol 25, the last one of chunk 4127, and two
/// between. Each: a successful one, a failed one, a fee-bump and the transaction inside it.
const HORIZON: [(u32, [&str; 4]); 4] = [
    (
        60_889_907,
        [
            "ecd02e4992f06318f7b8ef1a816dafdc2270be94fc3cb4b46bf70e0fa5721ba5",
            "82275d460f769fca4f8cb30f78edd2bad810758f6887a9402d091104c43c32d3",
            "ac38c2a56817d09776a7513d52219e5ce9a67b310df72627ca7e5cd0c9811b32",
            "d1a92568f1292b2fcb2a5b03d41d4920a5ab28760cbbd293333b4a1dc5aa5549",
        ],
    ),
    (
        63_000_000,
        [
            "dbcdaea52ba7b955dab71510ec3081f04bfc178845c3a3b0c47528a4b044aefe",
            "9b21911ab5d140fe5afdef4e06edec5b38e718c2eaf0135658f3756fe77a6208",
            "df0efa2dcf530e44b0143705b0035b1cb37710a6a20cc6de8af4cb8a51320c7b",
            "279e33dff3b2a09db053298ebed062c67da240f0f6e2f888174dd2824b393567",
        ],
    ),
    (
        65_473_815,
        [
            "d3892d162d3bc1f3c65f3b203543e06f20fb5a551ea7210cadae332134514a40",
            "52b311b385c66825e0e0b34d358bbb7e5bd0a92d7c2a6eb2e032a1139d81f245",
            "41ffd050b96bf48ed66aba5b6d61ec62c369ee4e24f0d79a2de3355f2622624b",
            "1810f4169efaeee7fcbc9f896f7674b94516dd2aac0199f15ad206dd3547f368",
        ],
    ),
    (
        66_047_999,
        [
            "99cd3a61d523b462cbec664f123e7beb2f5f9d5a6dd433bac8722e73048aafaf",
            "81b5c1b03ea30163ea811488ff4e1eff8188cf929ad9368557fb818819aa09e6",
            "b164ba5f312569541251f9a5e9624eb6741a4a4dacc3cf482b17c34a80c83c1a",
            "a7925f1860c7d55c79f69953ad2964572095cacc87c71285c25521e88419ff0b",
        ],
    ),
];

/// From nothing but a hash to its ledger, with public archive files only.
/// Run: `cargo test --release --test base hash_alone -- --ignored --nocapture`.
#[tokio::test]
#[ignore = "live: archive.solixdb.com with a published tx base"]
async fn hash_alone_leads_to_its_ledger() {
    let (archive, level, _) = published().await;
    let (archive, level) = (&archive, level.as_str());
    let known = HORIZON
        .iter()
        .flat_map(|(ledger, all)| all.map(|hash| (*ledger, parse_hash(hash).unwrap())));
    let done: Vec<()> = stream::iter(known)
        .map(|(ledger, hash)| async move {
            // 1. The hash leads to the ledger Horizon names, and to no other.
            let (candidates, confirmed) = find(archive, level, &hash).await;
            assert_eq!(confirmed, [ledger], "tx {}", hex(&hash));
            println!("{} in {ledger}, candidates {candidates:?}", hex(&hash));

            // 2. Same first 8 bytes, another hash: the index alone can't tell them apart, the
            //    decoded ledger does.
            let mut twin = hash;
            twin[31] ^= 1;
            assert_eq!(find(archive, level, &twin).await, (candidates, vec![]));
        })
        .buffer_unordered(8)
        .collect()
        .await;
    assert_eq!(done.len(), 16);
}

/// The published index, through the public URL, against ledgers from the SDF lake.
/// Run: `cargo test --release --test base published -- --ignored --nocapture`.
#[tokio::test]
#[ignore = "live: archive.solixdb.com with a published tx base, and the SDF lake"]
async fn published_base_finds_real_transactions() {
    let (archive, level, chunks) = published().await;
    let lake = Lake::connect(PUBNET_URL, NET).await.unwrap();

    // 1. 20 ledgers spread over the covered chunks, the first and last ledger included.
    let total = chunks.len() * 16_000;
    let (mut looked_up, mut one_block) = (0usize, 0usize);
    for s in 0..20 {
        let at = (total - 1) * s / 19;
        let ledger = first_ledger(chunks[at / 16_000]) + (at % 16_000) as u32;
        let record = lake
            .fetch(ledger)
            .await
            .unwrap()
            .expect("ledger in the lake");
        let batch = decode_batch(&record).unwrap();
        // 2. Five hashes of each.
        let all = hashes(&batch.ledger_close_metas[0]);
        for hash in all.iter().step_by(all.len().div_ceil(5).max(1)) {
            let (ledgers, blocks) = lookup(&archive, &level, tx_key(hash)).await;
            assert!(ledgers.contains(&ledger), "tx {} in {ledger}", hex(hash));
            looked_up += 1;
            one_block += (blocks == 1) as usize;
        }
    }
    println!("{looked_up} hashes found, {one_block} with one block read");
    assert!(looked_up > 50);

    // 3. Made-up hashes find nothing.
    for n in 0..20 {
        assert!(lookup(&archive, &level, mix(n)).await.0.is_empty());
    }
}
