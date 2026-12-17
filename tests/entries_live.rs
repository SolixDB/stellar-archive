//! Live (hits the SDF lake): what goes into the tx and account indexes, on real recent ledgers.
//! Run: `cargo test --release --test entries_live -- --ignored --nocapture`.

use std::collections::{BTreeMap, HashSet};

use futures_util::{StreamExt, stream};
use stellar_archive::{Entry, account_key, ledger_entries, tx_key};
use stellar_engine::{
    DataLake, PUBNET_PASSPHRASE, PUBNET_URL, Rows, addresses, decode_batch, network_id,
};
use stellar_xdr::{LedgerCloseMeta, OperationBody, TransactionEnvelope};

const FROM: u32 = 65_473_800;
const LEDGERS: u32 = 200;

async fn recent_ledgers() -> Vec<LedgerCloseMeta> {
    let lake = DataLake::connect(PUBNET_URL, PUBNET_PASSPHRASE)
        .await
        .unwrap();
    stream::iter(FROM..FROM + LEDGERS)
        .map(|l| {
            let lake = &lake;
            async move { lake.fetch_compressed(l).await.unwrap() }
        })
        .buffered(32)
        .map(|record| {
            decode_batch(&record)
                .unwrap()
                .ledger_close_metas
                .to_vec()
                .remove(0)
        })
        .collect()
        .await
}

#[tokio::test]
#[ignore = "live: SDF lake"]
async fn recent_ledgers_match_spec_and_prototype() {
    let net = network_id(PUBNET_PASSPHRASE);
    let (mut tx_total, mut acct_total, mut engine_total) = (0usize, 0usize, 0usize);
    let mut extra_roles: BTreeMap<String, usize> = BTreeMap::new();
    let mut rule7: BTreeMap<&str, usize> = BTreeMap::new();

    for meta in recent_ledgers().await {
        let ledger = stellar_engine::ledger_sequence(&meta);
        let (tx, accounts) = ledger_entries(&meta, net).unwrap();

        // 1. Sorted, no repeats, all for this ledger.
        for list in [&tx, &accounts] {
            assert!(
                list.windows(2).all(|w| w[0] < w[1]),
                "ledger {ledger}: not sorted/unique"
            );
            assert!(list.iter().all(|e| e.ledger == ledger));
        }

        // 2. Every result hash is in the tx entries.
        let mut rows = Rows::default();
        rows.add(&meta, net).unwrap();
        let keys: HashSet<u64> = tx.iter().map(|e| e.key).collect();
        for t in &rows.transactions {
            let hash: [u8; 32] =
                std::array::from_fn(|i| u8::from_str_radix(&t.hash[2 * i..2 * i + 2], 16).unwrap());
            assert!(
                keys.contains(&tx_key(&hash)),
                "ledger {ledger}: tx {} missing",
                t.hash
            );
        }

        // 3. Every address the engine finds is ours too (ours adds muxed M…, rule 7, muxed topics).
        let ours: HashSet<Entry> = accounts.iter().copied().collect();
        let engine = addresses(&meta, &rows, net).unwrap();
        engine_total += engine
            .iter()
            .map(|r| &r.address)
            .collect::<HashSet<_>>()
            .len();
        for row in engine {
            let entry = Entry {
                key: account_key(&row.address),
                ledger,
            };
            if !ours.contains(&entry) {
                *extra_roles
                    .entry(row.role.as_str().to_string())
                    .or_default() += 1;
            }
        }

        // 4. Rule 7 ops seen, for the record.
        for envelope in stellar_engine::match_envelopes(&meta, net).unwrap() {
            let ops = match envelope {
                TransactionEnvelope::TxV0(e) => e.tx.operations.to_vec(),
                TransactionEnvelope::Tx(e) => e.tx.operations.to_vec(),
                TransactionEnvelope::TxFeeBump(e) => {
                    let stellar_xdr::FeeBumpTransactionInnerTx::Tx(i) = &e.tx.inner_tx;
                    i.tx.operations.to_vec()
                }
            };
            for op in ops {
                // The account the op acts on must be listed (rule 7).
                let target = match &op.body {
                    OperationBody::AllowTrust(o) => Some(o.trustor.to_string()),
                    OperationBody::SetTrustLineFlags(o) => Some(o.trustor.to_string()),
                    OperationBody::Clawback(o) => Some(o.from.clone().account_id().to_string()),
                    OperationBody::BeginSponsoringFutureReserves(o) => {
                        Some(o.sponsored_id.to_string())
                    }
                    _ => None,
                };
                if let Some(t) = target {
                    assert!(
                        ours.contains(&Entry {
                            key: account_key(&t),
                            ledger
                        }),
                        "ledger {ledger}: {t}"
                    );
                }
                let name = match op.body {
                    OperationBody::AllowTrust(_) => "AllowTrust",
                    OperationBody::SetTrustLineFlags(_) => "SetTrustLineFlags",
                    OperationBody::Clawback(_) => "Clawback",
                    OperationBody::BeginSponsoringFutureReserves(_) => "BeginSponsoring",
                    OperationBody::RevokeSponsorship(_) => "RevokeSponsorship",
                    _ => continue,
                };
                *rule7.entry(name).or_default() += 1;
            }
        }
        tx_total += tx.len();
        acct_total += accounts.len();
    }

    let n = LEDGERS as usize;
    println!(
        "per ledger: {} tx keys, {} account entries",
        tx_total / n,
        acct_total / n
    );
    println!("engine: {} distinct addresses per ledger", engine_total / n);
    println!("engine addresses we don't have, by role: {extra_roles:?}");
    println!("rule 7 ops seen: {rule7:?}");
    assert!(
        extra_roles.is_empty(),
        "spec must cover every engine address: {extra_roles:?}"
    );
}
