//! Task 1 acceptance, offline. The golden files are made by `fixtures/make_golden.py`, an
//! independent implementation of the spec (TODO(1.0)); the Rust writers must match it byte for byte.
//! Two implementations agreeing from the spec alone = the spec is complete.

use stellar_archive::{read_file_header, read_idx, reindex};
use stellar_engine::PUBNET_PASSPHRASE;

const LCM: &[u8] = include_bytes!("../fixtures/ledgers-0-4.lcm");
const IDX: &[u8] = include_bytes!("../fixtures/ledgers-0-4.idx");

/// TODO(1.14): write_file_header + records (cut from the golden .lcm) + write_idx/write_hdr
///             == the golden .lcm, .idx, .hdr.
#[test]
fn rust_writers_match_golden_files() {
    todo!("1.14")
}

#[test]
fn golden_lcm_is_self_describing() {
    let (header, _) = read_file_header(LCM).unwrap();
    assert_eq!(header.get("network"), Some(PUBNET_PASSPHRASE));
    // Task 3: rebuilding the indexes from the .lcm alone gives the golden .idx entries.
    let (offsets, _) = reindex(LCM).unwrap();
    assert_eq!(offsets, read_idx(IDX, PUBNET_PASSPHRASE, 0).unwrap());
}

#[test]
fn rejects_bad_files() {
    // TODO(1.10): also: version 2 (byte 12), wrong network, wrong data_sha256.
    let mut bad = IDX.to_vec();
    bad[0] ^= 1;
    assert!(read_idx(&bad, PUBNET_PASSPHRASE, 0).is_err());
    assert!(read_idx(IDX, PUBNET_PASSPHRASE, 16_000).is_err());
    assert!(read_idx(&IDX[..IDX.len() - 1], PUBNET_PASSPHRASE, 0).is_err());
}
