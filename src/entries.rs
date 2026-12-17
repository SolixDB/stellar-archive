//! Tx and account index entries, and the per-chunk work files (docs/format.md, "Lookup indexes").
//!
//! Entry: key u64 LE, ledger u32 LE (12 bytes). Sorted by (key, ledger), no duplicates.
//! Work file: shared header in spec order (kind = tx-ledger | account-ledger, network, extract = 1,
//! level = work, generation = 0, shard = 0, shard_bits = 0, count, block = 1024, first, data_sha256, packer),
//! then the fence table (first entry of each 1,024-entry block), then the entries.
//! Paths: `work/txidx/{chunk:06}.idx`, `work/acctidx/{chunk:06}.idx` (outside `{network}/v1/`).

use stellar_xdr::LedgerCloseMeta;

use crate::error::Result;

pub const ENTRY: usize = 12;
pub const BLOCK: usize = 1024;

/// Field order = sort order: key first, then ledger.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Entry {
    pub key: u64,
    pub ledger: u32,
}

/// TODO(4.1): first 8 bytes of the tx hash, read big-endian.
pub fn tx_key(hash: &[u8; 32]) -> u64 {
    let _ = hash;
    todo!("4.1")
}

/// TODO(4.2): first 8 bytes of sha256(address text: G…, C… or M…), read big-endian.
pub fn account_key(address: &str) -> u64 {
    let _ = address;
    todo!("4.2")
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

/// TODO(4.5): sort + dedup `entries`, then header + fence table + entries as described above.
pub fn write_work_file(
    kind: &str,
    network: &str,
    first: u32,
    data_sha256: &[u8; 32],
    packer: &str,
    entries: &mut Vec<Entry>,
) -> Vec<u8> {
    let _ = (kind, network, first, data_sha256, packer, entries);
    todo!("4.5")
}
