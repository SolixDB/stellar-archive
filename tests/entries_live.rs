//! Live (hits the SDF lake): what goes into the tx and account indexes, on real recent ledgers.
//! Run: `cargo test --release --test entries_live -- --ignored --nocapture`.

use std::collections::{BTreeMap, HashSet};

use futures_util::{StreamExt, stream};
use stellar_archive::{
    Entry, Lake, PUBNET_PASSPHRASE, PUBNET_URL, account_key, decode_batch, ledger_entries,
    ledger_sequence, match_envelopes, network_id, tx_key,
};
use stellar_xdr::{LedgerCloseMeta, OperationBody, TransactionEnvelope, TransactionResultPair};

const FROM: u32 = 65_473_800;
const LEDGERS: u32 = 200;

async fn recent_ledgers() -> Vec<LedgerCloseMeta> {
    let lake = Lake::connect(PUBNET_URL, PUBNET_PASSPHRASE).await.unwrap();
    stream::iter(FROM..FROM + LEDGERS)
        .map(|l| {
            let lake = &lake;
            async move {
                lake.fetch(l)
                    .await
                    .unwrap()
                    .expect("recent ledger in the lake")
            }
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

fn results(meta: &LedgerCloseMeta) -> Vec<&TransactionResultPair> {
    match meta {
        LedgerCloseMeta::V0(m) => m.tx_processing.iter().map(|t| &t.result).collect(),
        LedgerCloseMeta::V1(m) => m.tx_processing.iter().map(|t| &t.result).collect(),
        LedgerCloseMeta::V2(m) => m.tx_processing.iter().map(|t| &t.result).collect(),
    }
}

#[tokio::test]
#[ignore = "live: SDF lake"]
async fn recent_ledgers_match_spec() {
    let net = network_id(PUBNET_PASSPHRASE);
    let (mut tx_total, mut acct_total) = (0usize, 0usize);
    let mut rule7: BTreeMap<&str, usize> = BTreeMap::new();

    for meta in recent_ledgers().await {
        let ledger = ledger_sequence(&meta);
        let (tx, accounts) = ledger_entries(&meta, net).unwrap();

        // 1. Sorted, no repeats, all for this ledger.
        for list in [&tx, &accounts] {
            assert!(
                list.windows(2).all(|w| w[0] < w[1]),
                "ledger {ledger}: not sorted/unique"
            );
            assert!(list.iter().all(|e| e.ledger == ledger));
        }

        // 2. Every result hash is in the tx entries, failed ones too.
        let keys: HashSet<u64> = tx.iter().map(|e| e.key).collect();
        for pair in results(&meta) {
            assert!(
                keys.contains(&tx_key(&pair.transaction_hash.0)),
                "ledger {ledger}: tx {} missing",
                pair.transaction_hash
            );
        }

        // 3. Rule 7 ops seen, for the record.
        let ours: HashSet<Entry> = accounts.iter().copied().collect();
        for envelope in match_envelopes(&meta, net).unwrap() {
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
    println!("rule 7 ops seen: {rule7:?}");
}
