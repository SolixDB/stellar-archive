//! `.idx` (`ledger-offsets`, 12 B/entry) and `.hdr` (`ledger-headers`, 40 B/entry).
//! One entry per ledger number from `first`; length 0 / all-zero = no such ledger (0 and 1).
//!
//! Key order and keys come from the frozen spec (task 0). Both files carry `data_sha256`: the sha256 of
//! the `.lcm` they describe, so an index can never be paired with the wrong data file (Old Faithful
//! puts the CAR's root CID in every index for the same reason).
//! The old golden files predate this; task 1.0 regenerates them from the spec.

use stellar_xdr::LedgerCloseMeta;

use crate::error::Result;

pub const IDX_ENTRY: usize = 12;
pub const HDR_ENTRY: usize = 40;

/// Where one ledger sits in the `.lcm`. `len == 0` = no such ledger.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Offset {
    pub offset: u64,
    pub len: u32,
}

/// One ledger's hash and close time. All zero = no such ledger.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct HeaderEntry {
    pub hash: [u8; 32],
    pub close_time: u64,
}

/// TODO(1.5): header (kind = ledger-offsets, network, first, count, data_sha256 hex, packer) then
/// each entry: offset u64 LE, len u32 LE.
pub fn write_idx(network: &str, first: u32, data_sha256: &[u8; 32], packer: &str, entries: &[Offset]) -> Vec<u8> {
    let _ = (network, first, data_sha256, packer, entries);
    todo!("1.5")
}

/// TODO(1.6): header (kind = ledger-headers, network, first, count, data_sha256 hex, packer) then
/// each entry: 32-byte hash, close time u64 LE.
pub fn write_hdr(network: &str, first: u32, data_sha256: &[u8; 32], packer: &str, entries: &[HeaderEntry]) -> Vec<u8> {
    let _ = (network, first, data_sha256, packer, entries);
    todo!("1.6")
}

/// TODO(1.7): parse; check kind, network, first, data_sha256 when the caller knows it (Header::expect); file size == H + 12 * count;
/// offsets contiguous (each = previous offset + previous len, first = 0).
pub fn read_idx(bytes: &[u8], network: &str, first: u32) -> Result<Vec<Offset>> {
    let _ = (bytes, network, first);
    todo!("1.7")
}

/// TODO(1.8): same checks as read_idx with 40-byte entries.
pub fn read_hdr(bytes: &[u8], network: &str, first: u32) -> Result<Vec<HeaderEntry>> {
    let _ = (bytes, network, first);
    todo!("1.8")
}

/// TODO(1.9): hash and close time from the ledger header (`ledger_header` in V0/V1/V2,
/// see stellar-engine src/decode.rs for the match). Close time = header.scp_value.close_time.
pub fn header_entry(meta: &LedgerCloseMeta) -> HeaderEntry {
    let _ = meta;
    todo!("1.9")
}
