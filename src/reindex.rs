//! Rebuild `.idx` and `.hdr` from a `.lcm` alone, no lake (task 3).
//! Proves the data file is self-sufficient: index formats can change later (new kind/version, new
//! files next to the old) without ever touching `.lcm`. Old Faithful replaced three index formats
//! this way while its CAR files stayed the same.

use crate::error::Result;
use crate::ledgers::{HeaderEntry, Offset};

/// TODO(3.1): read the file header (lcm::read_file_header) → network, first, count.
/// TODO(3.2): walk records with lcm::frame_len; decompress each, read its ledger sequence from the XDR,
///            and place it at entry `seq - first`. Sequences must rise; gaps get empty entries.
/// TODO(3.3): HeaderEntry from each ledger (ledgers::header_entry); return both vectors.
pub fn reindex(lcm: &[u8]) -> Result<(Vec<Offset>, Vec<HeaderEntry>)> {
    let _ = lcm;
    todo!("3.1 - 3.3")
}
