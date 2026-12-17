//! Shared index header, after Old Faithful's `indexmeta` (docs/format.md, "Shared index header").
//!
//! | 0  | 8 | magic `SLXDBIDX`                                  |
//! | 8  | 4 | header length H, u32 LE (entries start at H)      |
//! | 12 | 2 | version, u16 LE = 1                               |
//! | 14 | 1 | number of pairs                                   |
//! | 15 | … | pairs: key len u8, key, value len u8, value       |
//! No padding: H = 15 + sum of (2 + key + value). Golden `.idx` has H = 183.

use crate::error::{Error, Result};

pub const MAGIC: &[u8; 8] = b"SLXDBIDX";
pub const VERSION: u16 = 1;
const FIXED: usize = 15;

/// Key/value pairs in file order. Order is part of the bytes: keep it as given.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Header {
    pub pairs: Vec<(String, String)>,
}

impl Header {
    pub fn new(pairs: Vec<(String, String)>) -> Result<Self> {
        if pairs.len() > 255 {
            return Err(format_err(
                "header",
                format!("{} pairs, max 255", pairs.len()),
            ));
        }
        if let Some((k, _)) = pairs.iter().find(|(k, v)| k.len() > 255 || v.len() > 255) {
            return Err(format_err(
                "header",
                format!("pair {k:?} longer than 255 bytes"),
            ));
        }
        Ok(Self { pairs })
    }

    /// Shorthand for `new` from string slices.
    pub fn from_pairs(pairs: &[(&str, &str)]) -> Result<Self> {
        Self::new(
            pairs
                .iter()
                .map(|(k, v)| (k.to_string(), v.to_string()))
                .collect(),
        )
    }

    pub fn get(&self, key: &str) -> Option<&str> {
        self.pairs
            .iter()
            .find(|(k, _)| k == key)
            .map(|(_, v)| v.as_str())
    }

    /// Header length H.
    pub fn len(&self) -> usize {
        FIXED
            + self
                .pairs
                .iter()
                .map(|(k, v)| 2 + k.len() + v.len())
                .sum::<usize>()
    }

    pub fn is_empty(&self) -> bool {
        self.pairs.is_empty()
    }

    pub fn write(&self, out: &mut Vec<u8>) {
        out.extend_from_slice(MAGIC);
        out.extend_from_slice(&(self.len() as u32).to_le_bytes());
        out.extend_from_slice(&VERSION.to_le_bytes());
        out.push(self.pairs.len() as u8);
        for (k, v) in &self.pairs {
            out.push(k.len() as u8);
            out.extend_from_slice(k.as_bytes());
            out.push(v.len() as u8);
            out.extend_from_slice(v.as_bytes());
        }
    }

    /// Parses the header at the start of `bytes`; returns it and H. Untrusted input: never panics.
    pub fn parse(bytes: &[u8], file: &'static str) -> Result<(Self, usize)> {
        // 1. Fixed part: magic, H and version; nothing else is trusted until these check out.
        if bytes.len() < FIXED || &bytes[..8] != MAGIC {
            return Err(format_err(file, "no SLXDBIDX header".into()));
        }
        let h = u32::from_le_bytes(bytes[8..12].try_into().unwrap()) as usize;
        let version = u16::from_le_bytes(bytes[12..14].try_into().unwrap());
        if version != VERSION {
            return Err(format_err(
                file,
                format!("header version {version}, want {VERSION}"),
            ));
        }
        // 2. H must fit inside the bytes we have.
        if h < FIXED || h > bytes.len() {
            return Err(format_err(file, format!("header length {h} out of range")));
        }
        // 3. Pairs, each read with a bounds check; any byte left before H means a damaged header.
        let mut rest = &bytes[FIXED..h];
        let mut pairs = Vec::with_capacity(bytes[14] as usize);
        for _ in 0..bytes[14] {
            let k = take_str(&mut rest, file)?;
            let v = take_str(&mut rest, file)?;
            pairs.push((k, v));
        }
        if !rest.is_empty() {
            return Err(format_err(
                file,
                format!("{} stray bytes in header", rest.len()),
            ));
        }
        Ok((Self { pairs }, h))
    }

    pub fn expect(&self, key: &str, want: &str, file: &'static str) -> Result<()> {
        match self.get(key) {
            Some(got) if got == want => Ok(()),
            got => Err(format_err(file, format!("{key} = {got:?}, want {want:?}"))),
        }
    }
}

/// One length-prefixed UTF-8 string from the front of `rest`.
fn take_str(rest: &mut &[u8], file: &'static str) -> Result<String> {
    let (&len, tail) = rest
        .split_first()
        .ok_or_else(|| format_err(file, "header pairs run past H".into()))?;
    let (s, tail) = tail
        .split_at_checked(len as usize)
        .ok_or_else(|| format_err(file, "header pairs run past H".into()))?;
    *rest = tail;
    String::from_utf8(s.to_vec()).map_err(|_| format_err(file, "header text is not UTF-8".into()))
}

pub(crate) fn format_err(file: &'static str, reason: String) -> Error {
    Error::Format { file, reason }
}
