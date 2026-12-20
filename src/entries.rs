use sha2::{Digest, Sha256};
use stellar_xdr::{
    AccountId, Claimant, ContractEvent, ContractEventBody, FeeBumpTransactionInnerTx, HostFunction,
    LedgerCloseMeta, LedgerKey, MuxedAccount, Operation, OperationBody, PublicKey,
    RevokeSponsorshipOp, ScAddress, ScVal, TransactionEnvelope, TransactionMeta,
    TransactionResultPair, TransactionResultResult,
};

use crate::error::Result;
use crate::header::{Header, format_err};
use crate::ledgers::hex;
use crate::xdr::{ledger_sequence, match_envelopes};

pub const ENTRY: usize = 12;
pub const BLOCK: usize = 1024;
pub(crate) const EXTRACT: &str = "1";
const FILE: &str = "chunk index file";
const LEVEL: &str = "chunk";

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

/// One ledger's (tx entries, account entries), per docs/format.md "What goes in" (`extract = 1`).
/// Each list sorted, one entry per hash / address.
pub fn ledger_entries(
    meta: &LedgerCloseMeta,
    network_id: [u8; 32],
) -> Result<(Vec<Entry>, Vec<Entry>)> {
    let ledger = ledger_sequence(meta);
    let txs = tx_processing(meta);

    // 1. Tx index: every result hash, failed ones too; a fee-bump adds its inner hash.
    let mut hashes = Vec::with_capacity(txs.len());
    for (pair, _) in &txs {
        hashes.push(pair.transaction_hash.0);
        if let TransactionResultResult::TxFeeBumpInnerSuccess(inner)
        | TransactionResultResult::TxFeeBumpInnerFailed(inner) = &pair.result.result
        {
            hashes.push(inner.transaction_hash.0);
        }
    }

    // 2. Account index: rules 1-5 and 7 from each envelope, rule 6 from its events.
    let mut addresses = Vec::new();
    for (envelope, (_, tx_meta)) in match_envelopes(meta, network_id)?.into_iter().zip(&txs) {
        envelope_addresses(envelope, &mut addresses);
        event_addresses(tx_meta, &mut addresses);
    }

    // 3. Keys, sorted, one entry each.
    let mut tx: Vec<Entry> = hashes
        .iter()
        .map(|h| Entry {
            key: tx_key(h),
            ledger,
        })
        .collect();
    let mut accounts: Vec<Entry> = addresses
        .iter()
        .map(|a| Entry {
            key: account_key(a),
            ledger,
        })
        .collect();
    for list in [&mut tx, &mut accounts] {
        list.sort_unstable();
        list.dedup();
    }
    Ok((tx, accounts))
}

/// Each transaction's result and meta, in apply order (the order `match_envelopes` follows).
fn tx_processing(meta: &LedgerCloseMeta) -> Vec<(&TransactionResultPair, &TransactionMeta)> {
    match meta {
        LedgerCloseMeta::V0(m) => m
            .tx_processing
            .iter()
            .map(|t| (&t.result, &t.tx_apply_processing))
            .collect(),
        LedgerCloseMeta::V1(m) => m
            .tx_processing
            .iter()
            .map(|t| (&t.result, &t.tx_apply_processing))
            .collect(),
        LedgerCloseMeta::V2(m) => m
            .tx_processing
            .iter()
            .map(|t| (&t.result, &t.tx_apply_processing))
            .collect(),
    }
}

/// Rules 1-5 and 7.
fn envelope_addresses(envelope: &TransactionEnvelope, out: &mut Vec<String>) {
    // 1. Rules 1-2: the tx source (a fee-bump's inner one) and a fee-bump's fee source.
    let (source, fee_source, ops): (MuxedAccount, Option<&MuxedAccount>, &[Operation]) =
        match envelope {
            TransactionEnvelope::TxV0(e) => (
                MuxedAccount::Ed25519(e.tx.source_account_ed25519.clone()),
                None,
                &e.tx.operations,
            ),
            TransactionEnvelope::Tx(e) => (e.tx.source_account.clone(), None, &e.tx.operations),
            TransactionEnvelope::TxFeeBump(e) => {
                let FeeBumpTransactionInnerTx::Tx(inner) = &e.tx.inner_tx;
                (
                    inner.tx.source_account.clone(),
                    Some(&e.tx.fee_source),
                    &inner.tx.operations,
                )
            }
        };
    muxed(&source, out);
    fee_source.into_iter().for_each(|f| muxed(f, out));

    // 2. Rule 3: each op's source, or the tx source when it has none; then what the op names.
    for op in ops {
        muxed(op.source_account.as_ref().unwrap_or(&source), out);
        op_addresses(&op.body, out);
    }
}

/// Rules 4, 5 and 7: accounts and contracts an operation names.
fn op_addresses(body: &OperationBody, out: &mut Vec<String>) {
    match body {
        // Rule 4: destinations.
        OperationBody::Payment(p) => muxed(&p.destination, out),
        OperationBody::PathPaymentStrictReceive(p) => muxed(&p.destination, out),
        OperationBody::PathPaymentStrictSend(p) => muxed(&p.destination, out),
        OperationBody::AccountMerge(to) => muxed(to, out),
        OperationBody::CreateAccount(c) => out.push(c.destination.to_string()),
        OperationBody::CreateClaimableBalance(c) => out.extend(
            c.claimants
                .iter()
                .map(|Claimant::ClaimantTypeV0(v)| v.destination.to_string()),
        ),
        // Rule 5: the contract an InvokeContract calls.
        OperationBody::InvokeHostFunction(f) => {
            if let HostFunction::InvokeContract(args) = &f.host_function {
                out.push(args.contract_address.to_string());
            }
        }
        // Rule 7: the account an operation acts on.
        OperationBody::AllowTrust(o) => out.push(o.trustor.to_string()),
        OperationBody::SetTrustLineFlags(o) => out.push(o.trustor.to_string()),
        OperationBody::Clawback(o) => muxed(&o.from, out),
        OperationBody::BeginSponsoringFutureReserves(o) => out.push(o.sponsored_id.to_string()),
        OperationBody::RevokeSponsorship(RevokeSponsorshipOp::Signer(s)) => {
            out.push(s.account_id.to_string())
        }
        OperationBody::RevokeSponsorship(RevokeSponsorshipOp::LedgerEntry(key)) => match key {
            LedgerKey::Account(k) => out.push(k.account_id.to_string()),
            LedgerKey::Trustline(k) => out.push(k.account_id.to_string()),
            LedgerKey::Offer(k) => out.push(k.seller_id.to_string()),
            LedgerKey::Data(k) => out.push(k.account_id.to_string()),
            _ => {}
        },
        _ => {}
    }
}

/// Rule 6: event topics that are addresses, in the tx's non-diagnostic contract events.
fn event_addresses(meta: &TransactionMeta, out: &mut Vec<String>) {
    let events: Vec<&ContractEvent> = match meta {
        TransactionMeta::V3(m) => m
            .soroban_meta
            .iter()
            .flat_map(|s| s.events.iter())
            .collect(),
        TransactionMeta::V4(m) => m
            .operations
            .iter()
            .flat_map(|op| op.events.iter())
            .chain(m.events.iter().map(|e| &e.event))
            .collect(),
        _ => Vec::new(),
    };
    for event in events {
        let ContractEventBody::V0(body) = &event.body;
        for topic in body.topics.iter() {
            match topic {
                ScVal::Address(a @ (ScAddress::Account(_) | ScAddress::Contract(_))) => {
                    out.push(a.to_string())
                }
                ScVal::Address(a @ ScAddress::MuxedAccount(m)) => {
                    out.push(a.to_string());
                    out.push(
                        AccountId(PublicKey::PublicKeyTypeEd25519(m.ed25519.clone())).to_string(),
                    );
                }
                _ => {}
            }
        }
    }
}

/// A muxed account counts under its `M…` and its base `G…`; a plain one under its `G…`.
fn muxed(account: &MuxedAccount, out: &mut Vec<String>) {
    if let MuxedAccount::MuxedEd25519(_) = account {
        out.push(account.to_string());
    }
    out.push(account.clone().account_id().to_string());
}

/// Which file of a lookup index: the header keys that differ between levels and shards.
pub struct Shard<'a> {
    pub level: &'a str,
    pub generation: u64,
    pub shard: u32,
    pub shard_bits: u32,
}

/// The shard a key belongs to: its top `shard_bits` bits (0 bits = one shard for every key).
pub fn shard_of(key: u64, shard_bits: u32) -> u32 {
    key.checked_shr(64 - shard_bits).unwrap_or(0) as u32
}

/// One shard file of a level. Sorts and dedups `entries`.
pub fn write_shard(
    kind: &str,
    network: &str,
    shard: &Shard,
    packer: Option<&str>,
    entries: &mut Vec<Entry>,
) -> Vec<u8> {
    write_index(kind, network, shard, &[], packer, entries)
}

/// A chunk's own index file: one shard, bound to its `.lcm`. Sorts and dedups `entries`.
pub fn write_chunk_index(
    kind: &str,
    network: &str,
    first: u32,
    data_sha256: &[u8; 32],
    packer: Option<&str>,
    entries: &mut Vec<Entry>,
) -> Vec<u8> {
    let shard = Shard {
        level: LEVEL,
        generation: 0,
        shard: 0,
        shard_bits: 0,
    };
    let (first, sha) = (first.to_string(), hex(data_sha256));
    let source = [("first", first.as_str()), ("data_sha256", sha.as_str())];
    write_index(kind, network, &shard, &source, packer, entries)
}

/// Sorts and dedups `entries`, then writes header, fence table and entries.
fn write_index(
    kind: &str,
    network: &str,
    shard: &Shard,
    source: &[(&str, &str)],
    packer: Option<&str>,
    entries: &mut Vec<Entry>,
) -> Vec<u8> {
    // 1. Sorted by (key, ledger), each once: lookups search it, merges walk it once.
    entries.sort_unstable();
    entries.dedup();

    // 2. Header: spec keys in spec order, so the same entries always give the same bytes.
    let (count, block) = (entries.len().to_string(), BLOCK.to_string());
    let generation = shard.generation.to_string();
    let (number, bits) = (shard.shard.to_string(), shard.shard_bits.to_string());
    let mut pairs = vec![
        ("kind", kind),
        ("network", network),
        ("extract", EXTRACT),
        ("level", shard.level),
        ("generation", &generation),
        ("shard", &number),
        ("shard_bits", &bits),
        ("count", &count),
        ("block", &block),
    ];
    pairs.extend_from_slice(source);
    pairs.extend(packer.map(|p| ("packer", p)));
    // Our own keys and a network passphrase: always within the 255-byte limits.
    let header = Header::from_pairs(&pairs).expect("index header fits");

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
pub fn read_chunk_index(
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
    header.expect("level", LEVEL, FILE)?;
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
    Ok(parse_entries(&bytes[h + ENTRY * fences..]))
}

/// 12 bytes each: key u64, ledger u32, little-endian.
pub(crate) fn parse_entries(bytes: &[u8]) -> Vec<Entry> {
    let (entries, _) = bytes.as_chunks::<ENTRY>();
    entries
        .iter()
        .map(|e| Entry {
            key: u64::from_le_bytes(e[..8].try_into().unwrap()),
            ledger: u32::from_le_bytes(e[8..].try_into().unwrap()),
        })
        .collect()
}
