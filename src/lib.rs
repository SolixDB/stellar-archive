//! SolixDB archive v1: the file format and the packer.
//! Spec (the contract with every reader and the gateway): `docs/format.md`.

mod chunk;
mod entries;
mod error;
mod header;
mod lake;
mod lcm;
mod ledgers;
mod pack;
mod reindex;
mod store;
mod xdr;

pub use chunk::{CHUNK_LEDGERS, ChunkInfo, FileInfo, Files, chunk_of, chunk_path, first_ledger};
pub use entries::{
    Entry, account_key, ledger_entries, read_chunk_index, tx_key, write_chunk_index,
};
pub use error::{Error, Result};
pub use header::{Header, MAGIC, VERSION};
pub use lake::{Lake, PUBNET_PASSPHRASE, PUBNET_URL};
pub use lcm::{frame_len, read_file_header, write_file_header};
pub use ledgers::{
    HeaderEntry, Offset, header_entry, hex, read_hdr, read_idx, write_hdr, write_idx,
};
pub use pack::{PackOptions, pack_chunk};
pub use reindex::{Derived, Reindexed, reindex};
pub use store::open_store;
pub use xdr::{decode_batch, history_entry, ledger_sequence, match_envelopes, network_id};

/// Provenance only (`packer` key). Readers never depend on it: the spec defines the files, not this tool.
pub const PACKER: &str = concat!("stellar-archive ", env!("CARGO_PKG_VERSION"));
