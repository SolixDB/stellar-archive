mod base;
mod chunk;
mod entries;
mod error;
mod header;
mod lake;
mod lcm;
mod ledgers;
mod manifest;
mod pack;
mod reindex;
mod store;
mod tail;
mod xdr;

pub use base::{Index, build_base, build_recent};
pub use chunk::{CHUNK_LEDGERS, ChunkInfo, FileInfo, Files, chunk_of, chunk_path, first_ledger};
pub use entries::{
    Entry, Shard, account_key, ledger_entries, read_chunk_index, shard_of, tx_key,
    write_chunk_index, write_shard,
};
pub use error::{Error, Result};
pub use header::{Header, MAGIC, VERSION};
pub use lake::{Lake, PUBNET_PASSPHRASE, PUBNET_URL};
pub use lcm::{frame_len, read_file_header, write_file_header};
pub use ledgers::{
    HeaderEntry, Offset, header_entry, hex, parse_hash, read_hdr, read_idx, write_hdr, write_idx,
};
pub use manifest::{Latest, Level, Manifest, TailFile, after_sealed, next_chunk, write_manifest};
pub use pack::{PackOptions, pack_chunk};
pub use reindex::{Derived, Reindexed, reindex};
pub use store::open_store;
pub use tail::{newest_ledger, write_tail};
pub use xdr::{decode_batch, history_entry, ledger_sequence, match_envelopes, network_id};

/// Provenance only (`packer` key). Readers never depend on it: the spec defines the files, not this tool.
pub const PACKER: &str = concat!("stellar-archive ", env!("CARGO_PKG_VERSION"));
