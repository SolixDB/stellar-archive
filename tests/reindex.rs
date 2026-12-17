//! Offline: the `.lcm` alone rebuilds `.idx` and `.hdr`, byte for byte.

use sha2::{Digest, Sha256};
use stellar_archive::PUBNET_PASSPHRASE;
use stellar_archive::{
    frame_len, read_file_header, read_hdr, read_idx, reindex, write_file_header, write_hdr,
    write_idx,
};

const LCM: &[u8] = include_bytes!("../fixtures/ledgers-0-4.lcm");
const IDX: &[u8] = include_bytes!("../fixtures/ledgers-0-4.idx");
const HDR: &[u8] = include_bytes!("../fixtures/ledgers-0-4.hdr");

/// Records of ledgers 2, 3, 4, found by walking zstd frames.
fn records() -> Vec<&'static [u8]> {
    let (_, mut pos) = read_file_header(LCM).unwrap();
    let mut out = Vec::new();
    while pos < LCM.len() {
        let len = frame_len(&LCM[pos..]).unwrap();
        out.push(&LCM[pos..pos + len]);
        pos += len;
    }
    out
}

/// A `.lcm` claiming `count` ledgers from 0, holding the given records.
fn lcm_of(count: u32, records: &[&[u8]]) -> Vec<u8> {
    let mut out = write_file_header(PUBNET_PASSPHRASE, 0, count);
    records.iter().for_each(|r| out.extend_from_slice(r));
    out
}

#[test]
fn golden_lcm_rebuilds_golden_idx_and_hdr() {
    let (offsets, headers) = reindex(LCM).unwrap();
    assert_eq!(offsets, read_idx(IDX, PUBNET_PASSPHRASE, 0, None).unwrap());
    assert_eq!(headers, read_hdr(HDR, PUBNET_PASSPHRASE, 0, None).unwrap());

    // And the files themselves, byte for byte (golden files carry no `packer`).
    let sha: [u8; 32] = Sha256::digest(LCM).into();
    assert_eq!(write_idx(PUBNET_PASSPHRASE, 0, &sha, None, &offsets), IDX);
    assert_eq!(write_hdr(PUBNET_PASSPHRASE, 0, &sha, None, &headers), HDR);
}

#[test]
fn rejects_lcm_that_doesnt_match_its_header() {
    let r = records();
    assert_eq!(r.len(), 3, "golden holds ledgers 2, 3, 4");
    assert!(reindex(&lcm_of(5, &r)).is_ok(), "control: rebuilt golden");

    assert!(reindex(&LCM[..LCM.len() - 1]).is_err(), "truncated record");
    assert!(
        reindex(&lcm_of(5, &[r[0], r[2]])).is_err(),
        "gap: ledger 3 missing"
    );
    assert!(
        reindex(&lcm_of(5, &[r[1], r[0], r[2]])).is_err(),
        "out of order"
    );
    assert!(
        reindex(&lcm_of(5, &[r[0], r[1], r[1], r[2]])).is_err(),
        "duplicate"
    );
    assert!(reindex(&lcm_of(4, &r)).is_err(), "ledger 4 past count");
    assert!(
        reindex(&lcm_of(6, &r)).is_err(),
        "ledger 5 missing at the end"
    );
    assert!(reindex(&LCM[1..]).is_err(), "no file header");
}
