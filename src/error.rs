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

    /// The lake's `.config.json` is missing fields or describes a lake the archive can't copy.
    #[error("data lake: {0}")]
    Lake(String),

    #[error("zstd decode failed")]
    Decompress(#[source] std::io::Error),

    /// A result whose envelope isn't in the tx set: a broken ledger or the wrong network id.
    #[error("ledger {ledger}: no envelope for tx {hash}")]
    MissingEnvelope { ledger: u32, hash: String },

    #[error(transparent)]
    Store(#[from] object_store::Error),

    #[error(transparent)]
    Xdr(#[from] stellar_xdr::Error),

    #[error(transparent)]
    Io(#[from] std::io::Error),
}
