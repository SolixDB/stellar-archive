//! Live (needs the SDF lake and a B2 test bucket). Credentials from env only, never committed:
//! AWS_ENDPOINT (e.g. https://s3.us-west-004.backblazeb2.com), AWS_REGION (e.g. us-west-004),
//! AWS_ACCESS_KEY_ID, AWS_SECRET_ACCESS_KEY, B2_TEST_BUCKET.
//! Run: `cargo test --release --test b2_live -- --ignored --nocapture`.

use std::path::PathBuf;

use object_store::aws::AmazonS3Builder;
use object_store::multipart::MultipartStore;
use object_store::{ObjectStoreExt, path::Path};
use stellar_archive::{ChunkInfo, PackOptions, open_store, pack_chunk, read_idx};
use stellar_engine::{DataLake, PUBNET_PASSPHRASE, PUBNET_URL};

const CHUNK: u32 = 4092;
const FIRST: u32 = CHUNK * 16_000;

fn bucket() -> String {
    std::env::var("B2_TEST_BUCKET").expect(
        "set B2_TEST_BUCKET, AWS_ENDPOINT, AWS_REGION, AWS_ACCESS_KEY_ID, AWS_SECRET_ACCESS_KEY",
    )
}

async fn pack(out: &str) -> ChunkInfo {
    let lake = DataLake::connect(PUBNET_URL, PUBNET_PASSPHRASE)
        .await
        .unwrap();
    let store = open_store(out).unwrap();
    let opts = PackOptions {
        chunk: CHUNK,
        network_dir: "pubnet".into(),
        concurrency: 32,
        prev_hash: None,
        // 500 recent ledgers: a ~78 MB .lcm, so two 64 MiB parts with a short last one.
        last: Some(FIRST + 499),
    };
    pack_chunk(&lake, store.as_ref(), &opts).await.unwrap()
}

/// The same chunk packed to B2 and to a folder gives the same files; B2 serves ranges of them.
#[tokio::test]
#[ignore = "live: B2"]
async fn chunk_on_b2_matches_local_pack() {
    // 1. Pack twice: B2 (multipart, short last part) and a local folder.
    let b2_out = format!("s3://{}", bucket());
    let local = std::env::temp_dir().join(format!("stellar-archive-b2-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&local);
    let on_b2 = pack(&b2_out).await;
    let on_disk = pack(local.to_str().unwrap()).await;
    assert_eq!(on_b2.files, on_disk.files, "sizes and sha256 differ");

    // 2. Read back from B2: whole .idx, then 3 records by range, as a reader would.
    let b2 = open_store(&b2_out).unwrap();
    let file = |ext: &str| Path::from(format!("pubnet/v1/chunks/004092.{ext}"));
    let local_file =
        |ext: &str| std::fs::read(local.join(format!("pubnet/v1/chunks/004092.{ext}"))).unwrap();
    let idx = b2.get(&file("idx")).await.unwrap().bytes().await.unwrap();
    assert_eq!(idx, local_file("idx"));
    let lcm = local_file("lcm");
    let offsets = read_idx(&idx, PUBNET_PASSPHRASE, FIRST, None).unwrap();
    for i in [0, 250, 499] {
        let o = offsets[i];
        let range = o.offset..o.offset + o.len as u64;
        let record = b2.get_range(&file("lcm"), range.clone()).await.unwrap();
        assert_eq!(
            record,
            lcm[range.start as usize..range.end as usize],
            "record {i}"
        );
    }
    let _ = std::fs::remove_dir_all(PathBuf::from(&local));
}

/// A crashed pack leaves an unfinished upload; aborting it leaves no object behind.
/// shortcut: doesn't list unfinished uploads (object_store has no call for it); add a raw
/// ListMultipartUploads check when the hourly cleanup job is written.
#[tokio::test]
#[ignore = "live: B2"]
async fn aborted_upload_leaves_nothing() {
    let s3 = AmazonS3Builder::from_env()
        .with_bucket_name(bucket())
        .build()
        .unwrap();
    let path = Path::from(format!("test/aborted-{}.bin", std::process::id()));

    // 1. Start an upload and send one 5 MiB part (B2's minimum for a part that isn't last).
    let id = s3.create_multipart(&path).await.unwrap();
    s3.put_part(&path, &id, 0, vec![7u8; 5 << 20].into())
        .await
        .unwrap();

    // 2. Abort: no object may appear.
    s3.abort_multipart(&path, &id).await.unwrap();
    assert!(matches!(
        s3.head(&path).await,
        Err(object_store::Error::NotFound { .. })
    ));
}
