//! Tasks 2–4 acceptance, live (hits the SDF lake). Run: `cargo test --test pack_live -- --ignored`.

/// TODO(2.9): pack chunk 0 into two temp folders; .lcm/.idx/.hdr identical in both;
///            every record (cut with the .idx) == the lake object for that ledger;
///            .json sizes and sha256 match the files.
#[tokio::test]
#[ignore = "live: SDF lake"]
async fn chunk_0_packs_deterministically() {
    todo!("2.9")
}

/// TODO(2.10): a lake that 404s one ledger (point DataLake at a local test server, or a
///             `PackOptions` range hook if simpler) → Error::MissingLedger and an empty folder.
#[tokio::test]
#[ignore = "live: SDF lake"]
async fn missing_ledger_writes_nothing() {
    todo!("2.10")
}

/// TODO(4.6): work files of chunk 0: sorted, no duplicates, every tx hash and (address, ledger) present.
///            200 recent ledgers (e.g. from 65473800): ~346–415 tx keys and ~450–470 account
///            entries per ledger (D16 prototype numbers).
#[tokio::test]
#[ignore = "live: SDF lake"]
async fn work_files_match_prototype_counts() {
    todo!("4.6")
}
