//! Offline: which shard a key belongs to, and the bytes of one shard file.

use stellar_archive::{Entry, Header, PUBNET_PASSPHRASE, Shard, shard_of, write_shard};

const NET: &str = PUBNET_PASSPHRASE;

#[test]
fn shard_is_the_top_bits_of_the_key() {
    assert_eq!(shard_of(0, 12), 0);
    assert_eq!(shard_of(u64::MAX, 12), 0xfff);
    assert_eq!(
        shard_of(0x0010_0000_0000_0000, 12),
        1,
        "first key of shard 1"
    );
    assert_eq!(
        shard_of(0x000f_ffff_ffff_ffff, 12),
        0,
        "last key of shard 0"
    );
    assert_eq!(shard_of(0xabcd_ef01_2345_6789, 12), 0xabc);
    assert_eq!(shard_of(0xabcd_ef01_2345_6789, 8), 0xab);
    assert_eq!(shard_of(0xabcd_ef01_2345_6789, 4), 0xa);
    // Chunk index files have `shard_bits` = 0: one shard holds every key.
    assert_eq!(shard_of(u64::MAX, 0), 0);
}

#[test]
fn shard_file_layout() {
    // 1. 2,500 distinct entries of shard 0xabc, given in reverse order.
    let sorted: Vec<Entry> = (0..2500u64)
        .map(|i| Entry {
            key: 0xabc0_0000_0000_0000 + i / 3,
            ledger: 65_472_000 + (i % 3) as u32,
        })
        .collect();
    let mut reversed: Vec<Entry> = sorted.iter().rev().copied().collect();
    let shard = Shard {
        level: "base",
        generation: 4,
        shard: 0xabc,
        shard_bits: 12,
    };
    let file = write_shard("tx-ledger", NET, &shard, Some("p"), &mut reversed);

    // 2. Header: the spec's keys in the spec's order; numbers are decimal text. No `first` and no
    //    `data_sha256`: a shard covers many chunks.
    let (header, h) = Header::parse(&file, "shard").unwrap();
    let expected = [
        ("kind", "tx-ledger"),
        ("network", NET),
        ("extract", "1"),
        ("level", "base"),
        ("generation", "4"),
        ("shard", "2748"),
        ("shard_bits", "12"),
        ("count", "2500"),
        ("block", "1024"),
        ("packer", "p"),
    ];
    assert_eq!(header, Header::from_pairs(&expected).unwrap());

    // 3. Fence table (first entry of each 1,024 block), then the entries sorted.
    assert_eq!(file.len(), h + 12 * 3 + 12 * 2500);
    let entry = |at: usize| Entry {
        key: u64::from_le_bytes(file[at..at + 8].try_into().unwrap()),
        ledger: u32::from_le_bytes(file[at + 8..at + 12].try_into().unwrap()),
    };
    for (i, block) in [0, 1024, 2048].into_iter().enumerate() {
        assert_eq!(entry(h + 12 * i), sorted[block], "fence {i}");
    }
    let entries: Vec<Entry> = (0..2500).map(|i| entry(h + 36 + 12 * i)).collect();
    assert_eq!(entries, sorted);
}

#[test]
fn empty_shard_is_header_only() {
    let shard = Shard {
        level: "base",
        generation: 1,
        shard: 0,
        shard_bits: 12,
    };
    let file = write_shard("tx-ledger", NET, &shard, None, &mut Vec::new());
    let (header, h) = Header::parse(&file, "shard").unwrap();
    assert_eq!(header.get("count"), Some("0"));
    assert_eq!(header.get("packer"), None);
    assert_eq!(file.len(), h);
}
