//! `.lcm` data file (docs/format.md, ".lcm").
//!
//! File = one zstd *skippable frame* holding the shared header (so `zstd -d` still decodes the whole
//! file and ignores it), then one record per present ledger, in ledger order.
//! Skippable frame: magic u32 LE 0x184D2A50, size u32 LE, then `size` bytes (the shared header).
//! Record: one zstd frame (with content checksum) whose content is the XDR of a `LedgerCloseMetaBatch`
//! holding exactly one `LedgerCloseMeta`. Defined by Stellar's XDR, not by any tool that writes it.
//!
//! The file is self-describing: `.idx` and `.hdr` can be rebuilt from it alone (task 3), like
//! Old Faithful rebuilding indexes from a CAR.

use crate::error::Result;
use crate::header::{Header, format_err};

pub const SKIPPABLE_MAGIC: u32 = 0x184D_2A50;
const KIND: &str = "ledgers";
const CODEC: &str = "zstd";

/// The skippable frame that starts every `.lcm`. The first record's offset is this frame's length.
pub fn write_file_header(network: &str, first: u32, count: u32) -> Vec<u8> {
    let (first, count) = (first.to_string(), count.to_string());
    let header = Header::from_pairs(&[
        ("kind", KIND),
        ("network", network),
        ("first", &first),
        ("count", &count),
        ("codec", CODEC),
    ])
    .expect("lcm header fits");
    let mut out = Vec::with_capacity(8 + header.len());
    out.extend_from_slice(&SKIPPABLE_MAGIC.to_le_bytes());
    out.extend_from_slice(&(header.len() as u32).to_le_bytes());
    header.write(&mut out);
    out
}

/// Parses the skippable frame at the start of a `.lcm`; returns the header and where records start.
/// Rejects a file that isn't `kind = ledgers` with `codec = zstd`; the caller checks network and range.
pub fn read_file_header(bytes: &[u8]) -> Result<(Header, usize)> {
    let file = ".lcm";
    if bytes.len() < 8 || u32::from_le_bytes(bytes[..4].try_into().unwrap()) != SKIPPABLE_MAGIC {
        return Err(format_err(file, "no skippable-frame header".into()));
    }
    let size = u32::from_le_bytes(bytes[4..8].try_into().unwrap()) as usize;
    let frame = bytes.get(8..8 + size).ok_or_else(|| {
        format_err(
            file,
            format!("header frame of {size} bytes runs past the end"),
        )
    })?;
    let (header, h) = Header::parse(frame, file)?;
    if h != size {
        return Err(format_err(
            file,
            format!("header length {h} != frame size {size}"),
        ));
    }
    header.expect("kind", KIND, file)?;
    header.expect("codec", CODEC, file)?;
    Ok((header, 8 + size))
}

/// Length of the zstd frame starting at `bytes[0]`. Walks records without an `.idx`.
pub fn frame_len(bytes: &[u8]) -> Result<usize> {
    zstd::zstd_safe::find_frame_compressed_size(bytes).map_err(|code| {
        format_err(
            ".lcm",
            format!("bad zstd frame: {}", zstd::zstd_safe::get_error_name(code)),
        )
    })
}
