//! `pack --chunk N`: lake → `.lcm` `.idx` `.hdr` `.json` + work files, in one pass, no local disk
//! for `.lcm` (docs/format.md, "Updating: pack"). Nothing is published if any check fails.

use object_store::ObjectStore;
use stellar_engine::DataLake;

use crate::chunk::ChunkInfo;
use crate::error::Result;

pub struct PackOptions {
    pub chunk: u32,
    /// `pubnet`: the top folder of the tree.
    pub network_dir: String,
    /// Ledgers fetched at once. Writes stay in ledger order.
    pub concurrency: usize,
    /// Hash of ledger `first - 1` (last `.hdr` entry of chunk N-1), when that chunk exists.
    /// None for chunk 0, and when packing a chunk whose predecessor isn't packed yet.
    pub prev_hash: Option<[u8; 32]>,
}

/// Steps, in order:
/// TODO(2.2): ledgers first..=first+15999 (skip 0 and 1 in chunk 0: empty Offset/HeaderEntry).
///            Fetch `concurrency` at a time, keep order (`futures_util::stream::iter(..).buffered(n)`).
/// TODO(2.3): lake ETag: needs `DataLake::fetch_with_etag` in stellar-engine (src/datalake.rs, return
///            the `ETag` header without quotes). MD5(bytes) != ETag → Error::Md5Mismatch.
///            404 (stellar_engine::Error::NotFound) → Error::MissingLedger. Write nothing.
/// TODO(2.4): decode (`stellar_engine::decode_batch`, one ledger per batch). Check
///            sha256(XDR of the LedgerHeader) == hash and previous_ledger_hash == previous hash
///            (first ledger: against `prev_hash` when given) → Error::HashChain.
/// TODO(2.5): write lcm::write_file_header first, then stream the records into a multipart upload of `.lcm` (`object_store::WriteMultipart`,
///            64 MiB parts), sha256 on the way, Offset per ledger. Abort the upload on any error.
/// TODO(2.6): after the last ledger: finish `.lcm`; put `.idx`, `.hdr` (write_idx/write_hdr with the
///            .lcm sha256 and crate::PACKER), and the work files (task 4).
/// TODO(2.7): HEAD every object, compare sizes; then put `{id}.json` last and return it.
pub async fn pack_chunk(
    lake: &DataLake,
    store: &dyn ObjectStore,
    opts: &PackOptions,
) -> Result<ChunkInfo> {
    let _ = (lake, store, opts);
    todo!("2.2 - 2.7")
}
