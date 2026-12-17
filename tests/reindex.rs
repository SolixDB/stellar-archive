//! Offline: the `.lcm` alone rebuilds `.idx` and `.hdr` byte for byte, and its index entries.

use sha2::{Digest, Sha256};
use stellar_archive::PUBNET_PASSPHRASE;
use stellar_archive::{
    frame_len, read_chunk_index, read_file_header, read_hdr, read_idx, reindex, write_file_header,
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
    let net = PUBNET_PASSPHRASE;
    let rebuilt = reindex(LCM).unwrap();
    let sha: [u8; 32] = Sha256::digest(LCM).into();
    assert_eq!(
        (rebuilt.network.as_str(), rebuilt.first, rebuilt.data_sha256),
        (net, 0, sha),
        "header and sha256 come from the stream"
    );
    let derived = rebuilt.derived;
    assert_eq!(derived.offsets, read_idx(IDX, net, 0, None).unwrap());
    assert_eq!(derived.headers, read_hdr(HDR, net, 0, None).unwrap());

    // And the files themselves, byte for byte (golden files carry no `packer`).
    let sorted = |mut v: Vec<_>| {
        v.sort_unstable();
        v.dedup();
        v
    };
    let (tx, accounts) = (sorted(derived.tx.clone()), sorted(derived.accounts.clone()));
    let [idx, hdr, txidx, acctidx] = derived.files(net, 0, &sha, None);
    assert_eq!((idx.0, idx.1.as_slice()), ("idx", IDX));
    assert_eq!((hdr.0, hdr.1.as_slice()), ("hdr", HDR));

    // The index files hold exactly the rebuilt entries, bound to this .lcm (ledger 3 has a tx).
    assert!(!tx.is_empty() && !accounts.is_empty());
    for ((ext, file), kind, want) in [
        (txidx, "tx-ledger", tx),
        (acctidx, "account-ledger", accounts),
    ] {
        let got = read_chunk_index(&file, kind, net, 0, Some(&sha)).unwrap();
        assert!(got.iter().all(|e| (2..=4).contains(&e.ledger)), ".{ext}");
        assert_eq!(got, want, ".{ext}");
    }
}

#[test]
fn rejects_lcm_that_doesnt_match_its_header() {
    let r = records();
    assert_eq!(r.len(), 3, "golden holds ledgers 2, 3, 4");
    assert!(reindex(&*lcm_of(5, &r)).is_ok(), "control: rebuilt golden");

    assert!(reindex(&LCM[..LCM.len() - 1]).is_err(), "truncated record");
    assert!(
        reindex(&*lcm_of(5, &[r[0], r[2]])).is_err(),
        "gap: ledger 3 missing"
    );
    assert!(
        reindex(&*lcm_of(5, &[r[1], r[0], r[2]])).is_err(),
        "out of order"
    );
    assert!(
        reindex(&*lcm_of(5, &[r[0], r[1], r[1], r[2]])).is_err(),
        "duplicate"
    );
    assert!(reindex(&*lcm_of(4, &r)).is_err(), "ledger 4 past count");
    assert!(
        reindex(&*lcm_of(6, &r)).is_err(),
        "ledger 5 missing at the end"
    );
    assert!(reindex(&LCM[1..]).is_err(), "no file header");
}

/// Hands out at most `step` bytes per read: every record and the file header span many reads.
struct Trickle<'a> {
    bytes: &'a [u8],
    step: usize,
}

impl std::io::Read for Trickle<'_> {
    fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
        let n = self.step.min(buf.len()).min(self.bytes.len());
        buf[..n].copy_from_slice(&self.bytes[..n]);
        self.bytes = &self.bytes[n..];
        Ok(n)
    }
}

#[test]
fn short_reads_give_the_same_files() {
    let whole = reindex(LCM).unwrap().files(None);
    for step in [1, 7, 4096] {
        let rebuilt = reindex(Trickle { bytes: LCM, step }).unwrap();
        assert_eq!(
            rebuilt.data_sha256,
            <[u8; 32]>::from(Sha256::digest(LCM)),
            "step {step}"
        );
        assert_eq!(rebuilt.files(None), whole, "step {step}");
    }
    let truncated = &LCM[..LCM.len() - 1];
    assert!(
        reindex(Trickle {
            bytes: truncated,
            step: 7
        })
        .is_err(),
        "truncated, short reads"
    );
}
