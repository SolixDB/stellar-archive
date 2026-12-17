//! Offline, on a real packed chunk: the rare `extract = 1` rules hold on every ledger of it.
//! Needs `out/` from `cargo run --release -- pack --chunk 4092 --out out` (2.9 GB, ~25 min).
//! Run: `cargo test --release --test chunk_rules -- --ignored --nocapture`.

use std::collections::{BTreeMap, HashSet};

use sha2::{Digest, Sha256};
use stellar_archive::{
    Entry, PUBNET_PASSPHRASE, account_key, decode_batch, match_envelopes, network_id, read_idx,
    read_work_file, tx_key,
};
use stellar_xdr::{
    AccountId, ContractEventBody, FeeBumpTransactionInnerTx, LedgerCloseMeta, LedgerKey,
    MuxedAccount, OperationBody, PublicKey, RevokeSponsorshipOp, ScAddress, ScVal,
    TransactionEnvelope, TransactionMeta, TransactionResultResult,
};

const CHUNK: &str = "004092";
const FIRST: u32 = 65_472_000;

/// What one ledger must list, worked out here from the XDR, apart from `entries.rs`.
#[derive(Default)]
struct Expected {
    tx: Vec<([u8; 32], &'static str)>,
    accounts: Vec<(String, &'static str)>,
}

impl Expected {
    fn account(&mut self, address: String, rule: &'static str) {
        self.accounts.push((address, rule));
    }

    /// Only muxed accounts are interesting here: they must give both `M…` and `G…`.
    fn muxed(&mut self, account: &MuxedAccount, rule: &'static str) {
        if let MuxedAccount::MuxedEd25519(m) = account {
            self.account(account.to_string(), rule);
            self.account(g(&m.ed25519.0), rule);
        }
    }
}

fn g(key: &[u8; 32]) -> String {
    AccountId(PublicKey::PublicKeyTypeEd25519(stellar_xdr::Uint256(*key))).to_string()
}

fn expected(meta: &LedgerCloseMeta) -> Expected {
    let mut want = Expected::default();
    let processing: Vec<_> = match meta {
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
    };

    // 1. Every result hash, failed ones too; a fee-bump also its inner hash.
    for (pair, _) in &processing {
        let rule = if let TransactionResultResult::TxFeeBumpInnerSuccess(inner)
        | TransactionResultResult::TxFeeBumpInnerFailed(inner) = &pair.result.result
        {
            want.tx.push((inner.transaction_hash.0, "fee-bump inner"));
            "fee-bump outer"
        } else {
            "tx result"
        };
        want.tx.push((pair.transaction_hash.0, rule));
    }

    // 2. Envelopes: muxed accounts anywhere, and every rule 7 target.
    let envelopes = match_envelopes(meta, network_id(PUBNET_PASSPHRASE)).unwrap();
    for envelope in envelopes {
        let ops = match envelope {
            TransactionEnvelope::TxV0(e) => e.tx.operations.to_vec(),
            TransactionEnvelope::Tx(e) => {
                want.muxed(&e.tx.source_account, "muxed tx source");
                e.tx.operations.to_vec()
            }
            TransactionEnvelope::TxFeeBump(e) => {
                want.muxed(&e.tx.fee_source, "muxed fee source");
                let FeeBumpTransactionInnerTx::Tx(inner) = &e.tx.inner_tx;
                want.muxed(&inner.tx.source_account, "muxed tx source");
                inner.tx.operations.to_vec()
            }
        };
        for op in ops {
            if let Some(source) = &op.source_account {
                want.muxed(source, "muxed op source");
            }
            match &op.body {
                OperationBody::Payment(p) => want.muxed(&p.destination, "muxed destination"),
                OperationBody::PathPaymentStrictReceive(p) => {
                    want.muxed(&p.destination, "muxed destination")
                }
                OperationBody::PathPaymentStrictSend(p) => {
                    want.muxed(&p.destination, "muxed destination")
                }
                OperationBody::AccountMerge(to) => want.muxed(to, "muxed destination"),
                OperationBody::AllowTrust(o) => want.account(o.trustor.to_string(), "AllowTrust"),
                OperationBody::SetTrustLineFlags(o) => {
                    want.account(o.trustor.to_string(), "SetTrustLineFlags")
                }
                OperationBody::Clawback(o) => {
                    want.account(o.from.clone().account_id().to_string(), "Clawback");
                    want.muxed(&o.from, "Clawback muxed");
                }
                OperationBody::BeginSponsoringFutureReserves(o) => {
                    want.account(o.sponsored_id.to_string(), "BeginSponsoring")
                }
                OperationBody::RevokeSponsorship(RevokeSponsorshipOp::Signer(s)) => {
                    want.account(s.account_id.to_string(), "Revoke signer")
                }
                OperationBody::RevokeSponsorship(RevokeSponsorshipOp::LedgerEntry(key)) => {
                    let (account, rule) = match key {
                        LedgerKey::Account(k) => (&k.account_id, "Revoke account"),
                        LedgerKey::Trustline(k) => (&k.account_id, "Revoke trustline"),
                        LedgerKey::Offer(k) => (&k.seller_id, "Revoke offer"),
                        LedgerKey::Data(k) => (&k.account_id, "Revoke data"),
                        _ => continue,
                    };
                    want.account(account.to_string(), rule);
                }
                _ => {}
            }
        }
    }

    // 3. Muxed accounts in event topics.
    for (_, tx_meta) in &processing {
        let events: Vec<_> = match tx_meta {
            TransactionMeta::V3(m) => m
                .soroban_meta
                .iter()
                .flat_map(|s| s.events.to_vec())
                .collect(),
            TransactionMeta::V4(m) => m
                .operations
                .iter()
                .flat_map(|op| op.events.to_vec())
                .chain(m.events.iter().map(|e| e.event.clone()))
                .collect(),
            _ => Vec::new(),
        };
        for event in events {
            let ContractEventBody::V0(body) = &event.body;
            for topic in body.topics.iter() {
                if let ScVal::Address(a @ ScAddress::MuxedAccount(m)) = topic {
                    want.account(a.to_string(), "muxed event topic");
                    want.account(g(&m.ed25519.0), "muxed event topic");
                }
            }
        }
    }
    want
}

#[test]
#[ignore = "needs out/ from pack --chunk 4092"]
fn rare_rules_hold_on_a_full_chunk() {
    // 1. The packed files, each bound to the .lcm by its sha256.
    let dir = "out/pubnet/v1/chunks";
    let lcm = std::fs::read(format!("{dir}/{CHUNK}.lcm")).unwrap();
    let sha: [u8; 32] = Sha256::digest(&lcm).into();
    let net = PUBNET_PASSPHRASE;
    let idx = std::fs::read(format!("{dir}/{CHUNK}.idx")).unwrap();
    let offsets = read_idx(&idx, net, FIRST, Some(&sha)).unwrap();
    let work = |index: &str, kind: &str| -> HashSet<Entry> {
        let file = std::fs::read(format!("out/work/{index}/{CHUNK}.idx")).unwrap();
        read_work_file(&file, kind, net, FIRST, Some(&sha))
            .unwrap()
            .into_iter()
            .collect()
    };
    let (tx, accounts) = (
        work("txidx", "tx-ledger"),
        work("acctidx", "account-ledger"),
    );

    // 2. Every ledger, split across threads: what it must list vs what the work files hold.
    let threads = std::thread::available_parallelism().map_or(8, |n| n.get());
    let parts: Vec<_> = offsets
        .chunks(offsets.len().div_ceil(threads))
        .enumerate()
        .collect();
    let results: Vec<(BTreeMap<&str, usize>, Vec<String>)> = std::thread::scope(|scope| {
        let handles: Vec<_> = parts
            .iter()
            .map(|(part, slice)| {
                let (lcm, tx, accounts) = (&lcm, &tx, &accounts);
                let base = FIRST + (part * offsets.len().div_ceil(threads)) as u32;
                scope.spawn(move || {
                    let (mut seen, mut missing) = (BTreeMap::new(), Vec::new());
                    for (i, o) in slice.iter().enumerate() {
                        let ledger = base + i as u32;
                        let record = &lcm[o.offset as usize..][..o.len as usize];
                        let meta = &decode_batch(record).unwrap().ledger_close_metas[0];
                        let want = expected(meta);
                        for (hash, rule) in want.tx {
                            *seen.entry(rule).or_default() += 1;
                            if !tx.contains(&Entry {
                                key: tx_key(&hash),
                                ledger,
                            }) {
                                missing.push(format!(
                                    "{ledger} {rule} {}",
                                    stellar_archive::hex(&hash)
                                ));
                            }
                        }
                        for (address, rule) in want.accounts {
                            *seen.entry(rule).or_default() += 1;
                            if !accounts.contains(&Entry {
                                key: account_key(&address),
                                ledger,
                            }) {
                                missing.push(format!("{ledger} {rule} {address}"));
                            }
                        }
                    }
                    (seen, missing)
                })
            })
            .collect();
        handles.into_iter().map(|h| h.join().unwrap()).collect()
    });

    // 3. Report what was covered, then fail on anything missing.
    let mut seen: BTreeMap<&str, usize> = BTreeMap::new();
    let mut missing = Vec::new();
    for (s, m) in results {
        s.into_iter()
            .for_each(|(rule, n)| *seen.entry(rule).or_default() += n);
        missing.extend(m);
    }
    println!("checked on {} ledgers:", offsets.len());
    seen.iter()
        .for_each(|(rule, n)| println!("  {rule:<20} {n}"));
    assert!(
        missing.is_empty(),
        "{} missing, first: {:?}",
        missing.len(),
        &missing[..missing.len().min(10)]
    );
}
