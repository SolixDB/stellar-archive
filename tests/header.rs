//! Shared index header: round trip and rejection of damaged input (docs/format.md, "Shared index header").

use stellar_archive::Header;

fn sample() -> Header {
    Header::from_pairs(&[("kind", "ledgers"), ("first", "0")]).unwrap()
}

#[test]
fn write_then_parse_round_trips() {
    let h = sample();
    let mut out = Vec::new();
    h.write(&mut out);
    assert_eq!(out.len(), h.len());
    assert_eq!(Header::parse(&out, "test").unwrap(), (h, out.len()));
}

#[test]
fn parse_rejects_damage_without_panicking() {
    let mut good = Vec::new();
    sample().write(&mut good);
    for cut in 0..good.len() {
        assert!(Header::parse(&good[..cut], "test").is_err(), "cut at {cut}");
    }
    let mut v2 = good.clone();
    v2[12] = 2;
    assert!(Header::parse(&v2, "test").is_err(), "version 2");
    let mut long_pair = good.clone();
    long_pair[15] = 200; // key length runs past H
    assert!(Header::parse(&long_pair, "test").is_err(), "pair past H");
}

#[test]
fn new_rejects_oversized_pairs() {
    assert!(Header::from_pairs(&[("k", &"x".repeat(256))]).is_err());
    assert!(Header::new(vec![("k".into(), "v".into()); 256]).is_err());
}
