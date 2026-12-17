use stellar_archive::{PackOptions, open_store, pack_chunk};
use stellar_engine::{DataLake, PUBNET_PASSPHRASE, PUBNET_URL};

const USAGE: &str = "usage: stellar-archive pack --chunk N --out DIR [--last L] [--concurrency C] [--prev-hash HEX]";

#[tokio::main]
async fn main() -> anyhow::Result<()> {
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
