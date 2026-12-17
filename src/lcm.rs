//! `.lcm` data file (docs/format.md, ".lcm", frozen in task 0).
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
use crate::header::Header;

pub const SKIPPABLE_MAGIC: u32 = 0x184D_2A50;

/// TODO(1.11): skippable frame around `header` (header pairs per spec: kind = ledgers, network, first,
///             count, codec = zstd). Goes first in the file; record offsets in `.idx` count from 0
///             of the file, so the first record's offset = this frame's length.
pub fn write_file_header(header: &Header) -> Vec<u8> {
    let _ = header;
    todo!("1.11")
}

/// TODO(1.12): parse the skippable frame at the start of `bytes`; return the header and where records start.
pub fn read_file_header(bytes: &[u8]) -> Result<(Header, usize)> {
    let _ = bytes;
    todo!("1.12")
}

/// TODO(1.13): length of the zstd frame starting at `bytes[0]` (`zstd::zstd_safe::find_frame_compressed_size`,
///             add `zstd` as a dependency). Used to walk records without an `.idx`.
pub fn frame_len(bytes: &[u8]) -> Result<usize> {
    let _ = bytes;
    todo!("1.13")
}
