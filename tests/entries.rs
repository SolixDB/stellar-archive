//! Offline: index keys and the chunk index file layout.

use stellar_archive::PUBNET_PASSPHRASE;
use stellar_archive::{Entry, Header, account_key, read_chunk_index, tx_key, write_chunk_index};

const NET: &str = PUBNET_PASSPHRASE;
const FIRST: u32 = 65_472_000;
const SHA: [u8; 32] = [7; 32];

#[test]
fn keys_match_reference_values() {
    // Computed with Python's hashlib, independent of this crate.
    let hash: [u8; 32] = std::array::from_fn(|i| i as u8);
    assert_eq!(tx_key(&hash), 0x0001_0203_0405_0607);
    assert_eq!(
        account_key("GAAZI4TCR3TY5OJHCTJC2A4QSY6CJWJH5IAJTGKIN2ER7LBNVKOCCWN7"),
        0xd381_2905_bc05_2c33
    );
}

/// 2,500 distinct entries, shuffled, with 500 repeats mixed in.
fn messy_entries() -> (Vec<Entry>, Vec<Entry>) {
    let sorted: Vec<Entry> = (0..2500u64)
        .map(|i| Entry {
            key: i / 3 * 0x0123_4567_89ab,
            ledger: FIRST + (i % 3) as u32,
        })
        .collect();
    let mut messy = sorted.clone();
    messy.extend_from_slice(&sorted[..500]);
    // Deterministic shuffle: a fixed multiplier permutes 3,000 slots.
    let n = messy.len();
    let messy = (0..n).map(|i| messy[i * 7 % n]).collect();
    (messy, sorted)
}

#[test]
fn chunk_index_is_sorted_deduped_with_fence_table() {
    let (mut messy, sorted) = messy_entries();
    let file = write_chunk_index("account-ledger", NET, FIRST, &SHA, Some("p"), &mut messy);

    // 1. Header: spec keys in spec order.
    let (header, h) = Header::parse(&file, "chunk index").unwrap();
    let sha_hex = "07".repeat(32);
    let expected = [
        ("kind", "account-ledger"),
        ("network", NET),
        ("extract", "1"),
        ("level", "chunk"),
        ("generation", "0"),
        ("shard", "0"),
        ("shard_bits", "0"),
        ("count", "2500"),
        ("block", "1024"),
        ("first", "65472000"),
        ("data_sha256", sha_hex.as_str()),
        ("packer", "p"),
    ];
    assert_eq!(header, Header::from_pairs(&expected).unwrap());

    // 2. Size: header + 3 fences + 2,500 entries, 12 bytes each.
    assert_eq!(file.len(), h + 12 * 3 + 12 * 2500);

    // 3. Fences are the first entry of each 1,024 block; entries sorted, no repeats.
    let entry = |at: usize| Entry {
        key: u64::from_le_bytes(file[at..at + 8].try_into().unwrap()),
        ledger: u32::from_le_bytes(file[at + 8..at + 12].try_into().unwrap()),
    };
    let body = h + 36;
    for (i, block) in [0, 1024, 2048].into_iter().enumerate() {
        assert_eq!(entry(h + 12 * i), sorted[block], "fence {i}");
    }
    let entries: Vec<Entry> = (0..2500).map(|i| entry(body + 12 * i)).collect();
    assert_eq!(entries, sorted);

    // 4. The reader gives the same entries back.
    let read = read_chunk_index(&file, "account-ledger", NET, FIRST, Some(&SHA)).unwrap();
    assert_eq!(read, sorted);
}

#[test]
fn chunk_index_without_entries_or_packer_is_header_only() {
    let file = write_chunk_index("tx-ledger", NET, 0, &SHA, None, &mut Vec::new());
    let (header, h) = Header::parse(&file, "chunk index").unwrap();
    assert_eq!(header.get("count"), Some("0"));
    assert_eq!(header.get("packer"), None, "packer is optional provenance");
    assert_eq!(file.len(), h);
    assert_eq!(
        read_chunk_index(&file, "tx-ledger", NET, 0, None).unwrap(),
        vec![]
    );
}

#[test]
fn reader_rejects_the_wrong_file() {
    let (mut messy, _) = messy_entries();
    let file = write_chunk_index("tx-ledger", NET, FIRST, &SHA, Some("p"), &mut messy);
    let read = |bytes: &[u8], kind, first, sha| read_chunk_index(bytes, kind, NET, first, sha);
    assert!(
        read(&file, "tx-ledger", FIRST, Some(&SHA)).is_ok(),
        "control"
    );
    assert!(read(&file, "account-ledger", FIRST, None).is_err(), "kind");
    assert!(read(&file, "tx-ledger", FIRST + 1, None).is_err(), "first");
    assert!(
        read(&file, "tx-ledger", FIRST, Some(&[0; 32])).is_err(),
        "data_sha256"
    );
    assert!(
        read(&file[..file.len() - 1], "tx-ledger", FIRST, None).is_err(),
        "size"
    );
    assert!(
        read_chunk_index(&file, "tx-ledger", "other", FIRST, None).is_err(),
        "network"
    );

    // A file from before chunk index files (`level = work`): same layout, refused.
    let (header, h) = Header::parse(&file, "chunk index").unwrap();
    let pairs = header
        .pairs
        .into_iter()
        .map(|(k, v)| {
            if k == "level" {
                (k, "work".into())
            } else {
                (k, v)
            }
        })
        .collect();
    let mut old = Vec::new();
    Header::new(pairs).unwrap().write(&mut old);
    old.extend_from_slice(&file[h..]);
    assert!(read(&old, "tx-ledger", FIRST, None).is_err(), "level");
}
