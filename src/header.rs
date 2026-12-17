//! Shared index header, after Old Faithful's `indexmeta` (docs/format.md, "Shared index header").
//!
//! | 0  | 8 | magic `SLXDBIDX`                                  |
//! | 8  | 4 | header length H, u32 LE (entries start at H)      |
//! | 12 | 2 | version, u16 LE = 1                               |
//! | 14 | 1 | number of pairs                                   |
//! | 15 | … | pairs: key len u8, key, value len u8, value       |
//! No padding: H = 15 + sum of (2 + key + value). Golden `.idx` has H = 0x91.

use crate::error::{Error, Result};

pub const MAGIC: &[u8; 8] = b"SLXDBIDX";
pub const VERSION: u16 = 1;

/// Key/value pairs in file order. Order is part of the bytes: keep it as given.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Header {
    pub pairs: Vec<(String, String)>,
}

impl Header {
    /// TODO(1.1): build from pairs; reject > 255 pairs, any key or value > 255 bytes (Error::Format).
    pub fn new(pairs: Vec<(String, String)>) -> Result<Self> {
        let _ = pairs;
        todo!("1.1")
    }

    pub fn get(&self, key: &str) -> Option<&str> {
        self.pairs.iter().find(|(k, _)| k == key).map(|(_, v)| v.as_str())
    }

    /// TODO(1.2): append magic, H, version, pair count, pairs to `out`. All integers little-endian.
    pub fn write(&self, out: &mut Vec<u8>) {
        let _ = out;
        todo!("1.2")
    }

    /// TODO(1.3): parse from the start of `bytes`; return the header and H.
    /// Reject wrong magic, version != 1, H past the end, a pair running past H. Unknown keys are kept, not errors.
    pub fn parse(bytes: &[u8], file: &'static str) -> Result<(Self, usize)> {
        let _ = (bytes, file);
        todo!("1.3")
    }

    /// TODO(1.4): Error::Format unless `get(key) == Some(want)`. Used for kind, network, first.
    pub fn expect(&self, key: &str, want: &str, file: &'static str) -> Result<()> {
        let _ = (key, want, file);
        let _ = Error::Format { file, reason: String::new() };
        todo!("1.4")
    }
}
