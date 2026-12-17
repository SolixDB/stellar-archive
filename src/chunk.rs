//! Chunk arithmetic, object paths and `chunks/{id}.json` (docs/format.md, "Chunks" and "Manifest").

use serde::{Deserialize, Serialize};

pub const CHUNK_LEDGERS: u32 = 16_000;

pub fn chunk_of(ledger: u32) -> u32 {
    ledger / CHUNK_LEDGERS
}

pub fn first_ledger(chunk: u32) -> u32 {
    chunk * CHUNK_LEDGERS
}

/// `pubnet/v1/chunks/004092.lcm`. `ext` is `lcm`, `idx`, `hdr` or `json`.
pub fn chunk_path(network_dir: &str, chunk: u32, ext: &str) -> String {
    format!("{network_dir}/v1/chunks/{chunk:06}.{ext}")
}

/// `chunks/{id}.json`. Field order = spec example order (serde keeps struct order).
/// Hashes are lowercase hex. `packed_at` is RFC 3339 UTC (`humantime::format_rfc3339_seconds`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ChunkInfo {
    pub chunk: u32,
    pub first: u32,
    pub last: u32,
    /// Hash of ledger `first - 1`; all zero for chunk 0.
    pub prev_hash: String,
    pub first_hash: String,
    pub last_hash: String,
    pub files: Files,
    pub packer: String,
    pub packed_at: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Files {
    pub lcm: FileInfo,
    pub idx: FileInfo,
    pub hdr: FileInfo,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct FileInfo {
    pub size: u64,
    pub sha256: String,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn chunk_math_matches_spec_example() {
        assert_eq!(chunk_of(65_473_815), 4092);
        assert_eq!(first_ledger(4092), 65_472_000);
        assert_eq!(chunk_path("pubnet", 4092, "lcm"), "pubnet/v1/chunks/004092.lcm");
    }
}
