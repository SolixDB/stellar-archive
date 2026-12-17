use thiserror::Error;

pub type Result<T, E = Error> = std::result::Result<T, E>;

#[derive(Debug, Error)]
pub enum Error {
    /// A file that doesn't match the format (bad magic, version, kind, network, first, size).
    #[error("bad {file}: {reason}")]
    Format { file: &'static str, reason: String },

    /// A ledger other than 0 or 1 that the lake doesn't have: the whole chunk fails.
    #[error("ledger {0} missing from the lake")]
    MissingLedger(u32),

    #[error("ledger {ledger}: MD5 {got} != lake ETag {etag}")]
    Md5Mismatch {
        ledger: u32,
        got: String,
        etag: String,
    },

    /// sha256(header) != hash, or previousLedgerHash != the previous ledger's hash.
    #[error("ledger {ledger}: hash chain broken ({reason})")]
    HashChain { ledger: u32, reason: &'static str },

    #[error(transparent)]
    Engine(#[from] stellar_engine::Error),

    #[error(transparent)]
    Store(#[from] object_store::Error),

    #[error(transparent)]
    Xdr(#[from] stellar_xdr::Error),

    #[error(transparent)]
    Io(#[from] std::io::Error),
}
