//! Rebuild `.idx` and `.hdr` from a `.lcm` alone, no lake.
//! Proves the data file is self-sufficient: index formats can change later (new kind/version, new
//! files next to the old) without ever touching `.lcm`.

use crate::error::{Error, Result};
use crate::header::{Header, format_err};
use crate::lcm::{frame_len, read_file_header};
use crate::ledgers::{HeaderEntry, Offset, header_entry};
use crate::xdr::{decode_batch, ledger_sequence};

// TODO(8.4): also rebuild `.txidx` / `.acctidx` (network id from the `.lcm` header); main writes them.
/// The entries `pack` writes: one per ledger from `first`; only ledgers 0 and 1 may be missing.
pub fn reindex(lcm: &[u8]) -> Result<(Vec<Offset>, Vec<HeaderEntry>)> {
    // 1. File header: which ledgers the file claims, and where records start.
    let (header, mut pos) = read_file_header(lcm)?;
    let first = number(&header, "first")?;
    let count = number(&header, "count")?;
    let mut offsets = Vec::with_capacity(count as usize);
    let mut headers = Vec::with_capacity(count as usize);

    while pos < lcm.len() {
        // 2. One record = one zstd frame = exactly one ledger.
        let len = frame_len(&lcm[pos..])?;
        let record = lcm
            .get(pos..pos + len)
            .ok_or_else(|| bad(format!("record at {pos} runs past the end")))?;
        let batch = decode_batch(record)?;
        let [meta] = batch.ledger_close_metas.as_slice() else {
            return Err(bad(format!(
                "record at {pos} doesn't hold exactly one ledger"
            )));
        };
        let ledger = ledger_sequence(meta);

        // 3. Empty entries for ledgers 0 and 1 only; any other gap, reorder or duplicate fails.
        let mut next = first + offsets.len() as u32;
        while next < ledger && next < 2 {
            offsets.push(Offset {
                offset: pos as u64,
                len: 0,
            });
            headers.push(HeaderEntry::default());
            next += 1;
        }
        if ledger != next || offsets.len() >= count as usize {
            return Err(bad(format!("ledger {ledger} at {pos}, expected {next}")));
        }
        offsets.push(Offset {
            offset: pos as u64,
            len: len as u32,
        });
        headers.push(header_entry(meta));
        pos += len;
    }
    // 4. Every ledger the header claims: no more, no less.
    if offsets.len() != count as usize {
        return Err(bad(format!(
            "{} ledgers, header says {count}",
            offsets.len()
        )));
    }
    Ok((offsets, headers))
}

fn number(header: &Header, key: &str) -> Result<u32> {
    header
        .get(key)
        .and_then(|v| v.parse().ok())
        .ok_or_else(|| bad(format!("missing or bad `{key}`")))
}

fn bad(reason: String) -> Error {
    format_err(".lcm", reason)
}
