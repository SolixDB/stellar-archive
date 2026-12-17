//! Rebuild every derived chunk file (`.idx`, `.hdr`, `.txidx`, `.acctidx`) from a `.lcm` alone, no lake.
//! Proves the data file is self-sufficient: index formats can change later (new kind/version, new
//! files next to the old) without ever touching `.lcm`.
//! Streams the `.lcm`: memory holds the entries and about one record, not the file.

use std::io::Read;

use sha2::{Digest, Sha256};

use crate::entries::{Entry, ledger_entries, write_chunk_index};
use crate::error::{Error, Result};
use crate::header::{Header, format_err};
use crate::lcm::{frame_len, read_file_header};
use crate::ledgers::{HeaderEntry, Offset, header_entry, write_hdr, write_idx};
use crate::xdr::{decode_batch, ledger_sequence, network_id};

/// What one `.lcm` gives: `pack` builds it while streaming, `reindex` from the file alone.
/// Both write it through `files`, so the two can't drift apart.
#[derive(Debug, Default)]
pub struct Derived {
    pub offsets: Vec<Offset>,
    pub headers: Vec<HeaderEntry>,
    /// Unsorted, as collected; `files` sorts and dedups.
    pub tx: Vec<Entry>,
    pub accounts: Vec<Entry>,
}

impl Derived {
    /// `[.idx, .hdr, .txidx, .acctidx]` as (extension, bytes), bound to the `.lcm` by `data_sha256`.
    pub fn files(
        mut self,
        network: &str,
        first: u32,
        data_sha256: &[u8; 32],
        packer: Option<&str>,
    ) -> [(&'static str, Vec<u8>); 4] {
        let (sha, tx, accounts) = (data_sha256, &mut self.tx, &mut self.accounts);
        [
            ("idx", write_idx(network, first, sha, packer, &self.offsets)),
            ("hdr", write_hdr(network, first, sha, packer, &self.headers)),
            (
                "txidx",
                write_chunk_index("tx-ledger", network, first, sha, packer, tx),
            ),
            (
                "acctidx",
                write_chunk_index("account-ledger", network, first, sha, packer, accounts),
            ),
        ]
    }
}

/// Bytes read from the `.lcm` at a time.
const READ: usize = 1 << 20;
/// No file header or record comes near this (a ledger is under 1 MB): a frame still incomplete past
/// it is damage, not a short read, so a broken file can't make us buffer the rest of it.
const MAX_FRAME: usize = 64 << 20;

/// A `.lcm` rebuilt: what its header names, its sha256 (the `data_sha256` of every derived file),
/// and the derived entries.
#[derive(Debug)]
pub struct Reindexed {
    pub network: String,
    pub first: u32,
    pub data_sha256: [u8; 32],
    pub derived: Derived,
}

impl Reindexed {
    /// `[.idx, .hdr, .txidx, .acctidx]`, as `pack` writes them.
    pub fn files(self, packer: Option<&str>) -> [(&'static str, Vec<u8>); 4] {
        self.derived
            .files(&self.network, self.first, &self.data_sha256, packer)
    }
}

/// What `pack` derives: one `.idx` / `.hdr` entry per ledger from `first` (only ledgers 0 and 1 may
/// be missing), and the chunk's tx and account entries under the network the file names.
pub fn reindex(lcm: impl Read) -> Result<Reindexed> {
    // 1. File header: which network and ledgers the file claims, and where records start.
    let mut s = Stream::new(lcm);
    s.want(8)?;
    let frame = s
        .bytes()
        .get(4..8)
        .map_or(0, |b| u32::from_le_bytes(b.try_into().unwrap()) as usize);
    s.want((8 + frame).min(MAX_FRAME))?;
    let (header, h) = read_file_header(s.bytes())?;
    s.consume(h);
    let first = number(&header, "first")?;
    let count = number(&header, "count")?;
    let network = header
        .get("network")
        .ok_or_else(|| bad("missing `network`".into()))?
        .to_string();
    let net = network_id(&network);
    let mut d = Derived {
        offsets: Vec::with_capacity(count as usize),
        headers: Vec::with_capacity(count as usize),
        ..Derived::default()
    };

    while s.want(1)? {
        // 2. One record = one zstd frame = exactly one ledger; read on until zstd finds its end.
        let pos = s.pos;
        let len = loop {
            let err = match frame_len(s.bytes()) {
                Ok(len) => break len,
                Err(e) => e,
            };
            if s.bytes().len() >= MAX_FRAME || !s.fill()? {
                return Err(err);
            }
        };
        let batch = decode_batch(&s.bytes()[..len])?;
        s.consume(len);
        let [meta] = batch.ledger_close_metas.as_slice() else {
            return Err(bad(format!(
                "record at {pos} doesn't hold exactly one ledger"
            )));
        };
        let ledger = ledger_sequence(meta);

        // 3. Empty entries for ledgers 0 and 1 only; any other gap, reorder or duplicate fails.
        let mut next = first + d.offsets.len() as u32;
        while next < ledger && next < 2 {
            d.offsets.push(Offset {
                offset: pos,
                len: 0,
            });
            d.headers.push(HeaderEntry::default());
            next += 1;
        }
        if ledger != next || d.offsets.len() >= count as usize {
            return Err(bad(format!("ledger {ledger} at {pos}, expected {next}")));
        }
        d.offsets.push(Offset {
            offset: pos,
            len: len as u32,
        });
        d.headers.push(header_entry(meta));
        let (tx, accounts) = ledger_entries(meta, net)?;
        d.tx.extend(tx);
        d.accounts.extend(accounts);
    }
    // 4. Every ledger the header claims: no more, no less.
    if d.offsets.len() != count as usize {
        return Err(bad(format!(
            "{} ledgers, header says {count}",
            d.offsets.len()
        )));
    }
    Ok(Reindexed {
        network,
        first,
        data_sha256: s.sha.finalize().into(),
        derived: d,
    })
}

/// A window on the `.lcm`: bytes read but not yet consumed, and the sha256 of everything read.
struct Stream<R> {
    reader: R,
    buf: Vec<u8>,
    /// Where the unconsumed bytes start in `buf`.
    start: usize,
    /// File offset of `buf[start]`.
    pos: u64,
    sha: Sha256,
}

impl<R: Read> Stream<R> {
    fn new(reader: R) -> Self {
        Self {
            reader,
            buf: Vec::with_capacity(2 * READ),
            start: 0,
            pos: 0,
            sha: Sha256::new(),
        }
    }

    fn bytes(&self) -> &[u8] {
        &self.buf[self.start..]
    }

    fn consume(&mut self, n: usize) {
        self.start += n;
        self.pos += n as u64;
    }

    /// Reads up to `READ` more bytes; false at the end of the file.
    fn fill(&mut self) -> Result<bool> {
        // 1. Drop consumed bytes first, so the buffer holds about one record, never the file.
        self.buf.drain(..self.start);
        self.start = 0;
        // 2. Up to READ bytes (short reads are retried, nothing zero-filled); each byte hashed once.
        let old = self.buf.len();
        let n = (&mut self.reader)
            .take(READ as u64)
            .read_to_end(&mut self.buf)?;
        self.sha.update(&self.buf[old..]);
        Ok(n > 0)
    }

    /// Reads until at least `n` bytes are unconsumed; false if the file ends first.
    fn want(&mut self, n: usize) -> Result<bool> {
        while self.bytes().len() < n {
            if !self.fill()? {
                return Ok(false);
            }
        }
        Ok(true)
    }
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
