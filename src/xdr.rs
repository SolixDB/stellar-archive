//! Reading Stellar's own XDR: lake records and the ledgers inside them.
//! Only `stellar-xdr` types: the archive depends on no other SolixDB repo.

use std::collections::HashMap;

use sha2::{Digest, Sha256};
use stellar_xdr::{
    GeneralizedTransactionSet, LedgerCloseMeta, LedgerCloseMetaBatch, LedgerHeaderHistoryEntry,
    Limits, ReadXdr, TransactionEnvelope, TransactionPhase, TransactionResultPair, TxSetComponent,
};

use crate::error::{Error, Result};

/// Bounds recursion on hostile input; real ledgers stay far below it.
const XDR_DEPTH: u32 = 500;

/// sha256 of the passphrase: what every transaction hash is computed over.
pub fn network_id(passphrase: &str) -> [u8; 32] {
    Sha256::digest(passphrase.as_bytes()).into()
}

/// A lake object or `.lcm` record: one zstd frame of XDR `LedgerCloseMetaBatch`.
pub fn decode_batch(record: &[u8]) -> Result<LedgerCloseMetaBatch> {
    let xdr = zstd::stream::decode_all(record).map_err(Error::Decompress)?;
    Ok(LedgerCloseMetaBatch::from_xdr(
        xdr,
        Limits::depth(XDR_DEPTH),
    )?)
}

pub fn history_entry(meta: &LedgerCloseMeta) -> &LedgerHeaderHistoryEntry {
    match meta {
        LedgerCloseMeta::V0(m) => &m.ledger_header,
        LedgerCloseMeta::V1(m) => &m.ledger_header,
        LedgerCloseMeta::V2(m) => &m.ledger_header,
    }
}

pub fn ledger_sequence(meta: &LedgerCloseMeta) -> u32 {
    history_entry(meta).header.ledger_seq
}

/// Each result's envelope, in result (apply) order. The tx set is ordered by hash, not by apply
/// order, so envelopes are matched to results by their hash under `network_id`.
pub fn match_envelopes(
    meta: &LedgerCloseMeta,
    network_id: [u8; 32],
) -> Result<Vec<&TransactionEnvelope>> {
    // 1. Every envelope in the tx set, by its hash.
    let mut by_hash = HashMap::new();
    for envelope in envelopes(meta) {
        by_hash.insert(envelope.hash(network_id)?, envelope);
    }
    // 2. One per result; a result without its envelope means a broken ledger or the wrong network.
    results(meta)
        .into_iter()
        .map(|pair| {
            by_hash
                .get(&pair.transaction_hash.0)
                .copied()
                .ok_or_else(|| Error::MissingEnvelope {
                    ledger: ledger_sequence(meta),
                    hash: pair.transaction_hash.to_string(),
                })
        })
        .collect()
}

fn envelopes(meta: &LedgerCloseMeta) -> Vec<&TransactionEnvelope> {
    let set = match meta {
        LedgerCloseMeta::V0(m) => return m.tx_set.txs.iter().collect(),
        LedgerCloseMeta::V1(m) => &m.tx_set,
        LedgerCloseMeta::V2(m) => &m.tx_set,
    };
    let GeneralizedTransactionSet::V1(set) = set;
    set.phases
        .iter()
        .flat_map(|phase| -> Vec<&TransactionEnvelope> {
            match phase {
                TransactionPhase::V0(components) => components
                    .iter()
                    .flat_map(|TxSetComponent::TxsetCompTxsMaybeDiscountedFee(c)| c.txs.iter())
                    .collect(),
                TransactionPhase::V1(parallel) => parallel
                    .execution_stages
                    .iter()
                    .flat_map(|stage| stage.0.iter())
                    .flat_map(|cluster| cluster.0.iter())
                    .collect(),
            }
        })
        .collect()
}

fn results(meta: &LedgerCloseMeta) -> Vec<&TransactionResultPair> {
    match meta {
        LedgerCloseMeta::V0(m) => m.tx_processing.iter().map(|t| &t.result).collect(),
        LedgerCloseMeta::V1(m) => m.tx_processing.iter().map(|t| &t.result).collect(),
        LedgerCloseMeta::V2(m) => m.tx_processing.iter().map(|t| &t.result).collect(),
    }
}
