//! Offline: which chunk the hourly job seals next, from the manifest's `sealed` ranges.

use stellar_archive::after_sealed;

#[test]
fn next_after_one_range() {
    assert_eq!(after_sealed(&[[3805, 4127]]), Some(4128));
}

#[test]
fn gaps_below_are_ignored() {
    // A backfill lower down leaves a gap; only the top moves forward.
    assert_eq!(after_sealed(&[[3000, 3100], [3805, 4127]]), Some(4128));
}

#[test]
fn single_chunk_range() {
    assert_eq!(after_sealed(&[[9, 9]]), Some(10));
}

#[test]
fn nothing_sealed_is_none() {
    assert_eq!(after_sealed(&[]), None);
}
