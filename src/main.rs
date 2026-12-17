//! `stellar-archive pack --chunk N --out <folder | s3://bucket> [--prev-hash HEX] [--concurrency 32]`
//! Prints the chunk's `.json` to stdout (the manifest writer, D19, reads it).

use stellar_archive::{PackOptions, open_store, pack_chunk};
use stellar_engine::{DataLake, PUBNET_PASSPHRASE, PUBNET_URL};

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    // TODO(2.8): parse args from std::env::args (no clap for 4 flags); usage on anything else.
    let (chunk, out): (u32, String) = todo!("2.8");
    let opts = PackOptions {
        chunk,
        network_dir: "pubnet".into(),
        concurrency: 32,
        prev_hash: None,
    };

    let lake = DataLake::connect(PUBNET_URL, PUBNET_PASSPHRASE).await?;
    let store = open_store(&out)?;
    let info = pack_chunk(&lake, store.as_ref(), &opts).await?;
    println!("{}", serde_json::to_string_pretty(&info)?);
    Ok(())
}
