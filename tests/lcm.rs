//! `.lcm` file header and record walking (docs/format.md, ".lcm").

use stellar_archive::{frame_len, read_file_header, write_file_header};

#[test]
fn file_header_round_trips() {
    let bytes = write_file_header("net", 16_000, 16_000);
    let (header, start) = read_file_header(&bytes).unwrap();
    assert_eq!(start, bytes.len());
    assert_eq!(header.get("first"), Some("16000"));
}

#[test]
fn frame_len_finds_frame_end() {
    let frame = zstd::encode_all(&b"ledger"[..], 3).unwrap();
    let mut two = frame.clone();
    two.extend_from_slice(&frame);
    assert_eq!(frame_len(&two).unwrap(), frame.len());
    assert!(frame_len(&frame[..frame.len() - 1]).is_err());
}
