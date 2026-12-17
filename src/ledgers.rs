//! `.idx` (`ledger-offsets`, 12 B/entry) and `.hdr` (`ledger-headers`, 40 B/entry).
//! One entry per ledger number from `first`; length 0 / all-zero = no such ledger (0 and 1).
//!
//! Both files carry `data_sha256`: the sha256 of the `.lcm` they describe, so an index can never be
//! paired with the wrong data file (Old Faithful puts the CAR's root CID in every index for the same reason).
//! Keys, in spec order: kind, network, first, count, data_sha256, then `packer` when given.

use stellar_xdr::LedgerCloseMeta;

use crate::error::Result;
use crate::header::{Header, format_err};

pub const IDX_ENTRY: usize = 12;
pub const HDR_ENTRY: usize = 40;
const IDX_KIND: &str = "ledger-offsets";
const HDR_KIND: &str = "ledger-headers";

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

pub fn write_idx(
    network: &str,
    first: u32,
    data_sha256: &[u8; 32],
    packer: Option<&str>,
    entries: &[Offset],
) -> Vec<u8> {
    let mut out = ledger_header(
        IDX_KIND,
        network,
        first,
        entries.len(),
        data_sha256,
        packer,
        IDX_ENTRY,
    );
    for e in entries {
        out.extend_from_slice(&e.offset.to_le_bytes());
        out.extend_from_slice(&e.len.to_le_bytes());
    }
    out
}

pub fn write_hdr(
    network: &str,
    first: u32,
    data_sha256: &[u8; 32],
    packer: Option<&str>,
    entries: &[HeaderEntry],
) -> Vec<u8> {
    let mut out = ledger_header(
        HDR_KIND,
        network,
        first,
        entries.len(),
        data_sha256,
        packer,
        HDR_ENTRY,
    );
    for e in entries {
        out.extend_from_slice(&e.hash);
        out.extend_from_slice(&e.close_time.to_le_bytes());
    }
    out
}

/// Reads a `.idx`. Pass `data_sha256` when the `.lcm` it must describe is known.
pub fn read_idx(
    bytes: &[u8],
    network: &str,
    first: u32,
    data_sha256: Option<&[u8; 32]>,
) -> Result<Vec<Offset>> {
    let body = ledger_body(
        bytes,
        IDX_KIND,
        network,
        first,
        data_sha256,
        IDX_ENTRY,
        ".idx",
    )?;
    let (chunks, _) = body.as_chunks::<IDX_ENTRY>();
    let entries: Vec<Offset> = chunks
        .iter()
        .map(|e| Offset {
            offset: u64::from_le_bytes(e[..8].try_into().unwrap()),
            len: u32::from_le_bytes(e[8..].try_into().unwrap()),
        })
        .collect();
    for (i, pair) in entries.windows(2).enumerate() {
        if pair[1].offset != pair[0].offset + pair[0].len as u64 {
            return Err(format_err(
                ".idx",
                format!("entry {} not contiguous with entry {i}", i + 1),
            ));
        }
    }
    Ok(entries)
}

/// Reads a `.hdr`. Pass `data_sha256` when the `.lcm` it must describe is known.
pub fn read_hdr(
    bytes: &[u8],
    network: &str,
    first: u32,
    data_sha256: Option<&[u8; 32]>,
) -> Result<Vec<HeaderEntry>> {
    let body = ledger_body(
        bytes,
        HDR_KIND,
        network,
        first,
        data_sha256,
        HDR_ENTRY,
        ".hdr",
    )?;
    let (chunks, _) = body.as_chunks::<HDR_ENTRY>();
    Ok(chunks
        .iter()
        .map(|e| HeaderEntry {
            hash: e[..32].try_into().unwrap(),
            close_time: u64::from_le_bytes(e[32..].try_into().unwrap()),
        })
        .collect())
}

/// The ledger's hash and close time, straight from its header.
pub fn header_entry(meta: &LedgerCloseMeta) -> HeaderEntry {
    let entry = match meta {
        LedgerCloseMeta::V0(m) => &m.ledger_header,
        LedgerCloseMeta::V1(m) => &m.ledger_header,
        LedgerCloseMeta::V2(m) => &m.ledger_header,
    };
    HeaderEntry {
        hash: entry.hash.0,
        close_time: entry.header.scp_value.close_time.0,
    }
}

pub fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}

fn ledger_header(
    kind: &str,
    network: &str,
    first: u32,
    count: usize,
    data_sha256: &[u8; 32],
    packer: Option<&str>,
    entry_size: usize,
) -> Vec<u8> {
    let (first_s, count_s, sha) = (first.to_string(), count.to_string(), hex(data_sha256));
    let mut pairs = vec![
        ("kind", kind),
        ("network", network),
        ("first", &first_s),
        ("count", &count_s),
        ("data_sha256", &sha),
    ];
    pairs.extend(packer.map(|p| ("packer", p)));
    // Our own keys and a network passphrase: always within the 255-byte limits.
    let header = Header::from_pairs(&pairs).expect("ledger header fits");
    let mut out = Vec::with_capacity(header.len() + entry_size * count);
    header.write(&mut out);
    out
}

/// Checks the header and size; returns the entry bytes.
fn ledger_body<'a>(
    bytes: &'a [u8],
    kind: &str,
    network: &str,
    first: u32,
    data_sha256: Option<&[u8; 32]>,
    entry_size: usize,
    file: &'static str,
) -> Result<&'a [u8]> {
    // 1. Right kind of file, network, range and data file.
    let (header, h) = Header::parse(bytes, file)?;
    header.expect("kind", kind, file)?;
    header.expect("network", network, file)?;
    header.expect("first", &first.to_string(), file)?;
    if let Some(sha) = data_sha256 {
        header.expect("data_sha256", &hex(sha), file)?;
    }
    // 2. The size must match count exactly: no short or padded files.
    let count: usize = header
        .get("count")
        .and_then(|c| c.parse().ok())
        .ok_or_else(|| format_err(file, "missing or bad count".into()))?;
    let body = &bytes[h..];
    if body.len() != count * entry_size {
        return Err(format_err(
            file,
            format!(
                "{} entry bytes, count {count} needs {}",
                body.len(),
                count * entry_size
            ),
        ));
    }
    Ok(body)
}
