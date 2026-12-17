//! Chunk arithmetic and paths (docs/format.md, "Chunks").

use stellar_archive::{chunk_of, chunk_path, first_ledger};

#[test]
fn chunk_math_matches_spec_example() {
    assert_eq!(chunk_of(65_473_815), 4092);
    assert_eq!(first_ledger(4092), 65_472_000);
    assert_eq!(
        chunk_path("pubnet", 4092, "lcm"),
        "pubnet/v1/chunks/004092.lcm"
    );
}
