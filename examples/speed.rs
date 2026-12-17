//! Task 6: read the same ledger range from B2 and from the lake with N threads; print ledgers/sec.
//! `cargo run --release --example speed -- --chunk N --threads 16`
//!
//! TODO(6.1): B2: fetch the chunk's .idx, split the range into `threads` pieces, one ranged GET each
//!            (`store.get_range`), cut records with the .idx.
//! TODO(6.2): lake: `DataLake::fetch_compressed` per ledger, `threads` at a time.
//! TODO(6.3): print one line per source: ledgers, bytes, seconds, ledgers/sec (goes into tasks/archive-notes.md O1).

fn main() {
    todo!("6.1 - 6.3")
}
