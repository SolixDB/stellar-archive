//! Live (hits the SDF lake). Run: `cargo test --test next_live -- --ignored`.

use std::path::{Path, PathBuf};

use stellar_archive::{
    Lake, Latest, Manifest, PUBNET_PASSPHRASE, PUBNET_URL, next_chunk, open_store,
};

fn temp_dir(name: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!("sa-next-{name}-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    dir
}

/// Writes `pubnet/v1/manifest.json` with these `sealed` ranges and `latest` ledger; the other
/// fields don't matter here.
fn write_manifest_with(dir: &Path, sealed: Vec<[u32; 2]>, latest: u32) {
    let m = Manifest {
        format: "solixdb-archive".into(),
        version: "1.0".into(),
        network: PUBNET_PASSPHRASE.into(),
        chunk_size: 16_000,
        generation: 1,
        updated_at: "2026-12-19T00:00:00Z".into(),
        sealed,
        tail: Vec::new(),
        latest: Latest {
            ledger: latest,
            hash: "00".repeat(32),
            close_time: 0,
        },
        size_bytes: 0,
        indexes: Default::default(),
    };
    let p = dir.join("pubnet/v1/manifest.json");
    std::fs::create_dir_all(p.parent().unwrap()).unwrap();
    std::fs::write(p, serde_json::to_vec(&m).unwrap()).unwrap();
}

async fn next(dir: &Path) -> stellar_archive::Result<Option<u32>> {
    let lake = Lake::connect(PUBNET_URL, PUBNET_PASSPHRASE).await.unwrap();
    let store = open_store(dir.to_str().unwrap()).unwrap();
    next_chunk(store.as_ref(), "pubnet", &lake).await
}

#[tokio::test]
#[ignore = "live: SDF lake"]
async fn whole_chunk_is_ready() {
    // Chunk 3805 was packed from the lake in D18, so the lake has all of it.
    let dir = temp_dir("ready");
    // Chunk 3805 is ledgers 60,880,000 to 60,895,999: the tail has most of it, then all of it.
    for latest in [60_895_899, 60_895_999] {
        write_manifest_with(&dir, vec![[0, 3804]], latest);
        assert_eq!(next(&dir).await.unwrap(), Some(3805), "latest {latest}");
    }
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
#[ignore = "live: SDF lake"]
async fn future_chunk_is_not_ready() {
    // Chunk 10000 ends at ledger 160,015,999: years past the tip.
    let dir = temp_dir("future");
    write_manifest_with(&dir, vec![[0, 9_999]], 0);
    assert_eq!(next(&dir).await.unwrap(), None);
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
#[ignore = "live: SDF lake"]
async fn missing_manifest_is_an_error() {
    let dir = temp_dir("missing");
    std::fs::create_dir_all(&dir).unwrap();
    assert!(next(&dir).await.is_err());
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
#[ignore = "live: SDF lake"]
async fn nothing_sealed_is_an_error() {
    let dir = temp_dir("empty");
    write_manifest_with(&dir, Vec::new(), 0);
    assert!(next(&dir).await.is_err());
    let _ = std::fs::remove_dir_all(&dir);
}
