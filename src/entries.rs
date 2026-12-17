use sha2::{Digest, Sha256};
use stellar_xdr::LedgerCloseMeta;

use crate::error::Result;
use crate::header::{Header, format_err};
use crate::ledgers::hex;

pub const ENTRY: usize = 12;
pub const BLOCK: usize = 1024;
const EXTRACT: &str = "1";
const FILE: &str = "work file";

/// Field order = sort order: key first, then ledger.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Entry {
    pub key: u64,
    pub ledger: u32,
}

/// First 8 bytes of the tx hash, read big-endian.
pub fn tx_key(hash: &[u8; 32]) -> u64 {
    u64::from_be_bytes(hash[..8].try_into().unwrap())
}

/// First 8 bytes of sha256(address text: G…, C… or M…), read big-endian.
pub fn account_key(address: &str) -> u64 {
    tx_key(&Sha256::digest(address).into())
}

/// One ledger's (tx entries, account entries), per docs/format.md "What goes in" (extract = 1). The spec wins over the engine.
/// TODO(4.3): tx: every TransactionResultPair.transaction_hash (failed ones too), plus for fee-bumps the
///            inner hash (InnerTransactionResultPair.transaction_hash in TxFeeBumpInnerSuccess/Failed).
/// TODO(4.4): account: `stellar_engine::addresses(meta, &rows, network_id)` with `rows` from
///            `Rows::default()` + `rows.add(meta, network_id)`; muxed M… already gives its G… too.
///            Dedupe per ledger (one entry per address).
/// TODO(4.7): rule 7 (op target accounts) and TODO(4.8): muxed ScAddress in event topics: not in
///            `addresses()`; add them here on top of it.
pub fn ledger_entries(
    meta: &LedgerCloseMeta,
    network_id: [u8; 32],
) -> Result<(Vec<Entry>, Vec<Entry>)> {
    let _ = (meta, network_id);
    todo!("4.3, 4.4")
}

/// Sorts and dedups `entries`, then writes header, fence table and entries.
pub fn write_work_file(
    kind: &str,
    network: &str,
    first: u32,
    data_sha256: &[u8; 32],
    packer: &str,
    entries: &mut Vec<Entry>,
) -> Vec<u8> {
    // 1. Sorted by (key, ledger), each once: lookups search it, merges walk it once.
    entries.sort_unstable();
    entries.dedup();

    // 2. Header: spec keys in spec order, so the same entries always give the same bytes.
    let (count, block) = (entries.len().to_string(), BLOCK.to_string());
    let (first, sha) = (first.to_string(), hex(data_sha256));
    let header = Header::from_pairs(&[
        ("kind", kind),
        ("network", network),
        ("extract", EXTRACT),
        ("level", "work"),
        ("generation", "0"),
        ("shard", "0"),
        ("shard_bits", "0"),
        ("count", &count),
        ("block", &block),
        ("first", &first),
        ("data_sha256", &sha),
        ("packer", packer),
    ])
    .expect("work header fits");

    // 3. Fence table (first entry of each block), then every entry.
    let fences = entries.len().div_ceil(BLOCK);
    let mut out = Vec::with_capacity(header.len() + ENTRY * (fences + entries.len()));
    header.write(&mut out);
    for e in entries.iter().step_by(BLOCK).chain(entries.iter()) {
        out.extend_from_slice(&e.key.to_le_bytes());
        out.extend_from_slice(&e.ledger.to_le_bytes());
    }
    out
}

/// Checks the header and size; returns the entries (the fence table is for readers that seek).
pub fn read_work_file(
    bytes: &[u8],
    kind: &str,
    network: &str,
    first: u32,
    data_sha256: Option<&[u8; 32]>,
) -> Result<Vec<Entry>> {
    // 1. Right kind, network, rules, layout, range and data file.
    let (header, h) = Header::parse(bytes, FILE)?;
    header.expect("kind", kind, FILE)?;
    header.expect("network", network, FILE)?;
    header.expect("extract", EXTRACT, FILE)?;
    header.expect("level", "work", FILE)?;
    header.expect("block", &BLOCK.to_string(), FILE)?;
    header.expect("first", &first.to_string(), FILE)?;
    if let Some(sha) = data_sha256 {
        header.expect("data_sha256", &hex(sha), FILE)?;
    }

    // 2. The size must match count exactly: no short or padded files.
    let count: usize = header
        .get("count")
        .and_then(|c| c.parse().ok())
        .ok_or_else(|| format_err(FILE, "missing or bad `count`".into()))?;
    let fences = count.div_ceil(BLOCK);
    if count.checked_add(fences).and_then(|n| n.checked_mul(ENTRY)) != Some(bytes.len() - h) {
        return Err(format_err(
            FILE,
            format!("{} bytes don't hold {count} entries", bytes.len()),
        ));
    }

    // 3. Entries start after the fence table.
    let (entries, _) = bytes[h + ENTRY * fences..].as_chunks::<ENTRY>();
    Ok(entries
        .iter()
        .map(|e| Entry {
            key: u64::from_le_bytes(e[..8].try_into().unwrap()),
            ledger: u32::from_le_bytes(e[8..].try_into().unwrap()),
        })
        .collect())
}
