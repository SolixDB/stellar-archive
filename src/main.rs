use anyhow::Context;
use sha2::{Digest, Sha256};
use std::path::Path;
use stellar_archive::{
    PACKER, PackOptions, open_store, pack_chunk, read_file_header, reindex, write_hdr, write_idx,
};
use stellar_engine::{DataLake, PUBNET_PASSPHRASE, PUBNET_URL};

const USAGE: &str = "usage: stellar-archive pack --chunk N --out DIR [--last L] [--concurrency C] [--prev-hash HEX] stellar-archive reindex FILE.lcm OUT_DIR";

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let args: Vec<String> = std::env::args().skip(1).collect();
    if let [cmd, lcm, out] = args.as_slice()
        && cmd == "reindex"
    {
        return reindex_file(lcm, out);
    }

    // 1. Flags; anything unexpected prints usage and exits 2.
    let Some((opts, out)) = parse_args(std::env::args().skip(1)) else {
        eprintln!("{USAGE}");
        std::process::exit(2);
    };
    // 2. Lake in, folder out, pack.
    let lake = DataLake::connect(PUBNET_URL, PUBNET_PASSPHRASE).await?;
    let store = open_store(&out)?;
    let info = pack_chunk(&lake, store.as_ref(), &opts).await?;
    // 3. The chunk's .json on stdout, for whoever runs us next.
    println!("{}", serde_json::to_string_pretty(&info)?);
    Ok(())
}

/// Writes `<out>/<stem>.idx` and `.hdr`, rebuilt from the `.lcm` alone.
fn reindex_file(lcm_path: &str, out: &str) -> anyhow::Result<()> {
    // 1. The data file, and what its own header says about it.
    let lcm = std::fs::read(lcm_path)?;
    let (header, _) = read_file_header(&lcm)?;
    let network = header.get("network").context("no network in .lcm header")?;
    let first: u32 = header
        .get("first")
        .context("no first in .lcm header")?
        .parse()?;
    // 2. Entries from the records, tied to this exact file by its sha256.
    let (offsets, headers) = reindex(&lcm)?;
    let sha: [u8; 32] = Sha256::digest(&lcm).into();
    // 3. Named like the input, in `out`.
    let stem = Path::new(lcm_path).file_stem().context("no file name")?;
    let base = Path::new(out).join(stem);
    std::fs::create_dir_all(out)?;
    std::fs::write(
        base.with_extension("idx"),
        write_idx(network, first, &sha, Some(PACKER), &offsets),
    )?;
    std::fs::write(
        base.with_extension("hdr"),
        write_hdr(network, first, &sha, Some(PACKER), &headers),
    )?;
    Ok(())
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

fn parse_hash(hex: &str) -> Option<[u8; 32]> {
    let mut hash = [0u8; 32];
    for (i, byte) in hash.iter_mut().enumerate() {
        *byte = u8::from_str_radix(hex.get(2 * i..2 * i + 2)?, 16).ok()?;
    }
    (hex.len() == 64).then_some(hash)
}
