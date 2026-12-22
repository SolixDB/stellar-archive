use anyhow::Context;
use std::path::Path;
use stellar_archive::{
    Index, Lake, PACKER, PUBNET_PASSPHRASE, PUBNET_URL, PackOptions, build_base, build_recent,
    next_chunk, open_store, pack_chunk, parse_hash, reindex, write_manifest, write_tail,
};

const USAGE: &str = "usage: stellar-archive pack --chunk N --out DIR [--last L] [--concurrency C] [--prev-hash HEX] stellar-archive reindex FILE.lcm OUT_DIR | stellar-archive manifest --store DIR | stellar-archive next --store DIR | stellar-archive index tx|account --store DIR | stellar-archive recent tx|account --store DIR | stellar-archive tail --store DIR";

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let args: Vec<String> = std::env::args().skip(1).collect();
    if let [cmd, lcm, out] = args.as_slice()
        && cmd == "reindex"
    {
        return reindex_file(lcm, out);
    }
    if let [cmd, flag, out] = args.as_slice()
        && cmd == "manifest"
        && flag == "--store"
    {
        let store = open_store(out)?;
        let manifest = write_manifest(store.as_ref(), "pubnet", PUBNET_PASSPHRASE).await?;
        println!("{}", serde_json::to_string_pretty(&manifest)?);
        return Ok(());
    }

    if let [cmd, flag, out] = args.as_slice()
        && cmd == "next"
        && flag == "--store"
    {
        // The chunk id, or nothing when the lake doesn't have all of it yet.
        let lake = Lake::connect(PUBNET_URL, PUBNET_PASSPHRASE).await?;
        let store = open_store(out)?;
        if let Some(id) = next_chunk(store.as_ref(), "pubnet", &lake).await? {
            println!("{id}");
        }
        return Ok(());
    }

    if let [cmd, flag, out] = args.as_slice()
        && cmd == "tail"
        && flag == "--store"
    {
        // The manifest comes back unchanged when the lake has nothing new.
        let lake = Lake::connect(PUBNET_URL, PUBNET_PASSPHRASE).await?;
        let store = open_store(out)?;
        let manifest = write_tail(&lake, store.as_ref(), "pubnet").await?;
        println!("{}", serde_json::to_string_pretty(&manifest)?);
        return Ok(());
    }

    if let [cmd, name, flag, out] = args.as_slice()
        && (cmd == "index" || cmd == "recent")
        && let Some(index) = parse_index(name)
        && flag == "--store"
    {
        let store = open_store(out)?;
        // `recent` prints the manifest unchanged when it is already up to date.
        let manifest = if cmd == "index" {
            build_base(store.as_ref(), "pubnet", PUBNET_PASSPHRASE, index).await?
        } else {
            build_recent(store.as_ref(), "pubnet", PUBNET_PASSPHRASE, index).await?
        };
        println!("{}", serde_json::to_string_pretty(&manifest)?);
        return Ok(());
    }

    // 1. Flags; anything unexpected prints usage and exits 2.
    let Some((opts, out)) = parse_args(std::env::args().skip(1)) else {
        eprintln!("{USAGE}");
        std::process::exit(2);
    };
    // 2. Lake in, folder out, pack.
    let lake = Lake::connect(PUBNET_URL, PUBNET_PASSPHRASE).await?;
    let store = open_store(&out)?;
    let info = pack_chunk(&lake, store.as_ref(), &opts).await?;
    // 3. The chunk's .json on stdout, for whoever runs us next.
    println!("{}", serde_json::to_string_pretty(&info)?);
    Ok(())
}

/// Writes `<out>/<stem>.idx`, `.hdr`, `.txidx` and `.acctidx`, rebuilt from the `.lcm` alone.
fn reindex_file(lcm_path: &str, out: &str) -> anyhow::Result<()> {
    // 1. Stream the data file: its own header names the network and range, its sha256 binds the rest.
    let lcm = std::fs::File::open(lcm_path).with_context(|| format!("open {lcm_path}"))?;
    let rebuilt = reindex(lcm)?;
    // 2. Named like the input, in `out`.
    let stem = Path::new(lcm_path).file_stem().context("no file name")?;
    let base = Path::new(out).join(stem);
    std::fs::create_dir_all(out)?;
    for (ext, bytes) in rebuilt.files(Some(PACKER)) {
        std::fs::write(base.with_extension(ext), bytes)?;
    }
    Ok(())
}

fn parse_index(name: &str) -> Option<Index> {
    match name {
        "tx" => Some(Index::Tx),
        "account" => Some(Index::Account),
        _ => None,
    }
}

/// None on anything unexpected: main prints usage.
fn parse_args(mut args: impl Iterator<Item = String>) -> Option<(PackOptions, String)> {
    if args.next()? != "pack" {
        return None;
    }
    let mut opts = PackOptions {
        chunk: 0,
        network_dir: "pubnet".into(),
        concurrency: 32,
        prev_hash: None,
        last: None,
    };
    let (mut chunk, mut out) = (None, None);
    while let Some(flag) = args.next() {
        let value = args.next()?;
        match flag.as_str() {
            "--chunk" => chunk = Some(value.parse().ok()?),
            "--out" => out = Some(value),
            "--last" => opts.last = Some(value.parse().ok()?),
            "--concurrency" => opts.concurrency = value.parse().ok().filter(|&c| c > 0)?,
            "--prev-hash" => opts.prev_hash = Some(parse_hash(&value)?),
            _ => return None,
        }
    }
    opts.chunk = chunk?;
    Some((opts, out?))
}
