//! Task 1 acceptance, offline. The golden files are made by `fixtures/make_golden.py`, an independent
//! implementation of the spec; the Rust writers must match it byte for byte.

use sha2::{Digest, Sha256};
use stellar_archive::{
    HeaderEntry, Offset, frame_len, header_entry, read_file_header, read_hdr, read_idx, reindex,
    write_file_header, write_hdr, write_idx,
};
use stellar_engine::{PUBNET_PASSPHRASE, decode_batch, ledger_sequence};

const LCM: &[u8] = include_bytes!("../fixtures/ledgers-0-4.lcm");
const IDX: &[u8] = include_bytes!("../fixtures/ledgers-0-4.idx");
const HDR: &[u8] = include_bytes!("../fixtures/ledgers-0-4.hdr");
const FIRST: u32 = 0;
const COUNT: u32 = 5;

fn sha256(bytes: &[u8]) -> [u8; 32] {
    Sha256::digest(bytes).into()
}

/// The golden records, found by walking zstd frames (not by trusting the golden .idx).
fn golden_records() -> Vec<&'static [u8]> {
    let (_, mut pos) = read_file_header(LCM).unwrap();
    let mut records = Vec::new();
    while pos < LCM.len() {
        let len = frame_len(&LCM[pos..]).unwrap();
        records.push(&LCM[pos..pos + len]);
        pos += len;
    }
    records
}

#[test]
fn rust_writers_match_golden_files() {
    let mut lcm = write_file_header(PUBNET_PASSPHRASE, FIRST, COUNT);
    let mut offsets = vec![Offset::default(); COUNT as usize];
    let mut headers = vec![HeaderEntry::default(); COUNT as usize];
    let mut next = FIRST;
    for record in golden_records() {
        let batch = decode_batch(record).unwrap();
        let meta = &batch.ledger_close_metas[0];
        let seq = ledger_sequence(meta);
        // Absent ledgers before this one start where this record starts.
        for absent in next..seq {
            offsets[(absent - FIRST) as usize].offset = lcm.len() as u64;
        }
        let i = (seq - FIRST) as usize;
        offsets[i] = Offset {
            offset: lcm.len() as u64,
            len: record.len() as u32,
        };
        headers[i] = header_entry(meta);
        lcm.extend_from_slice(record);
        next = seq + 1;
    }
    let sha = sha256(&lcm);

    assert_eq!(lcm, LCM, ".lcm");
    assert_eq!(
        write_idx(PUBNET_PASSPHRASE, FIRST, &sha, None, &offsets),
        IDX,
        ".idx"
    );
    assert_eq!(
        write_hdr(PUBNET_PASSPHRASE, FIRST, &sha, None, &headers),
        HDR,
        ".hdr"
    );
}

#[test]
fn readers_accept_golden_files() {
    let sha = sha256(LCM);
    let offsets = read_idx(IDX, PUBNET_PASSPHRASE, FIRST, Some(&sha)).unwrap();
    let headers = read_hdr(HDR, PUBNET_PASSPHRASE, FIRST, Some(&sha)).unwrap();
    assert_eq!(offsets.len(), 5);
    assert_eq!((offsets[0].len, offsets[1].len), (0, 0));
    assert_eq!(headers[0], HeaderEntry::default());
    let last = offsets[4];
    assert_eq!(last.offset + last.len as u64, LCM.len() as u64);
    // Ledger 2 closed on 2015-09-30, the day pubnet launched.
    assert_eq!(headers[2].close_time, 1_443_631_614);
}

#[test]
fn rejects_bad_files() {
    let net = PUBNET_PASSPHRASE;
    let sha = sha256(LCM);
    let flip = |i: usize| {
        let mut b = IDX.to_vec();
        b[i] ^= 1;
        b
    };
    assert!(read_idx(&flip(0), net, FIRST, None).is_err(), "magic");
    assert!(read_idx(&flip(12), net, FIRST, None).is_err(), "version");
    assert!(
        read_idx(IDX, "Test SDF Network ; September 2015", FIRST, None).is_err(),
        "network"
    );
    assert!(read_idx(IDX, net, 16_000, None).is_err(), "first");
    assert!(
        read_idx(IDX, net, FIRST, Some(&[0; 32])).is_err(),
        "data_sha256"
    );
    assert!(
        read_idx(&IDX[..IDX.len() - 1], net, FIRST, None).is_err(),
        "size"
    );
    assert!(
        read_hdr(IDX, net, FIRST, None).is_err(),
        "kind: .idx read as .hdr"
    );
    assert!(read_hdr(HDR, net, FIRST, Some(&sha)).is_ok());
    assert!(read_file_header(&LCM[1..]).is_err(), "lcm magic");
}

#[test]
#[ignore = "task 3: reindex"]
fn golden_lcm_is_self_describing() {
    let (header, _) = read_file_header(LCM).unwrap();
    assert_eq!(header.get("network"), Some(PUBNET_PASSPHRASE));
    let (offsets, _) = reindex(LCM).unwrap();
    assert_eq!(
        offsets,
        read_idx(IDX, PUBNET_PASSPHRASE, FIRST, None).unwrap()
    );
}
