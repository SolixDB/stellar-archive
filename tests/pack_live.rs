//! Live (hits the SDF lake). Run: `cargo test --test pack_live -- --ignored`.

use std::path::{Path, PathBuf};

use sha2::{Digest, Sha256};
use stellar_archive::{
    ChunkInfo, Error, PACKER, PackOptions, hex, open_store, pack_chunk, read_hdr, read_idx,
    reindex, write_hdr, write_idx,
};
use stellar_engine::{DataLake, PUBNET_PASSPHRASE, PUBNET_URL};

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
    let lake = DataLake::connect(PUBNET_URL, PUBNET_PASSPHRASE)
        .await
        .unwrap();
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
    for ext in ["lcm", "idx", "hdr"] {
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
    let lake = DataLake::connect(PUBNET_URL, PUBNET_PASSPHRASE)
        .await
        .unwrap();
    for ledger in [2, 3, 250, LAST] {
        let o = offsets[ledger as usize];
        let record = &lcm[o.offset as usize..][..o.len as usize];
        assert_eq!(
            record,
            &lake.fetch_compressed(ledger).await.unwrap()[..],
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
    ] {
        let bytes = read(&dir, ext);
        assert_eq!(bytes.len() as u64, file.size, ".{ext} size");
        assert_eq!(hex(&Sha256::digest(&bytes)), file.sha256, ".{ext} sha256");
    }
    assert_eq!((info.first, info.last), (0, LAST));
    let _ = std::fs::remove_dir_all(&dir);
}

/// The packed `.lcm` alone rebuilds the `.idx` and `.hdr` pack wrote, byte for byte.
#[tokio::test]
#[ignore = "live: SDF lake"]
async fn reindex_matches_pack() {
    let dir = temp_dir("reindex");
    pack(&dir, 0, LAST).await.unwrap();
    let lcm = read(&dir, "lcm");
    let sha: [u8; 32] = Sha256::digest(&lcm).into();
    let (offsets, headers) = reindex(&lcm).unwrap();
    let net = PUBNET_PASSPHRASE;
    assert_eq!(
        write_idx(net, 0, &sha, Some(PACKER), &offsets),
        read(&dir, "idx")
    );
    assert_eq!(
        write_hdr(net, 0, &sha, Some(PACKER), &headers),
        read(&dir, "hdr")
    );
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
