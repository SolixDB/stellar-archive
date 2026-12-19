<p align="center"><img src="docs/images/banner.svg" alt="stellar-archive" width="100%"></p>

Packs Stellar's ledger history into the SolixDB archive: one file per 16,000 ledgers plus small index files, served as plain files over HTTP. Any reader can jump to a ledger or stream a range with HTTP range requests, from B2, any S3-compatible store, a mirror or a local folder.

The format is the contract, not this tool: [`docs/format.md`](docs/format.md) (v1, frozen). Every byte is defined there in Stellar's own XDR terms, so readers and other packers can be written without this code.

## What one chunk is

```
pubnet/v1/chunks/004092.lcm      the ledgers: the SDF data lake's records, unchanged, behind a small header
pubnet/v1/chunks/004092.idx      where each ledger starts in the .lcm (12 bytes per ledger)
pubnet/v1/chunks/004092.hdr      each ledger's hash and close time (40 bytes per ledger)
pubnet/v1/chunks/004092.txidx    the chunk's tx-hash index entries
pubnet/v1/chunks/004092.acctidx  the chunk's account index entries
pubnet/v1/chunks/004092.json     sizes and sha256 of the five files above
```

`zstd -d` reads a `.lcm` as-is. The `.idx`, `.hdr`, `.txidx` and `.acctidx` can always be rebuilt from the `.lcm` alone (`reindex`). The index files are kept, never deleted: the archive-wide lookup indexes are merged from them.

## Use

```
cargo run --release -- pack --chunk 4092 --out ./out          # to a folder
cargo run --release -- pack --chunk 4092 --out s3://bucket    # to B2 or any S3-compatible store
cargo run --release -- reindex out/pubnet/v1/chunks/004092.lcm ./rebuilt
```

`pack` checks every ledger as it goes: the lake object's MD5 against its ETag, one ledger per object, sha256 of the header against the ledger hash, and the `previousLedgerHash` chain. Any failure writes nothing. `--prev-hash HEX` also checks the link to the previous chunk.

For `s3://`, credentials come from the environment only: `AWS_ENDPOINT` (e.g. `https://s3.us-east-005.backblazeb2.com`), `AWS_REGION`, `AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY`.

A recent chunk is ~2.9 GB and ~16 M index entries; packing one needs ~450 MB of memory, and its time is set by network speed.

## Build

Rust 2024 edition. The repo builds on its own: no other SolixDB repo is needed.

## Tests

```
cargo test                                                  # offline: format, golden files, keys, rebuilds
cargo test --release -- --ignored --test pack_live          # live: packs from the SDF lake
cargo test --release -- --ignored --test entries_live       # live: index rules on 200 recent ledgers
cargo test --release -- --ignored --test chunk_rules        # offline, needs ./out from packing chunk 4092
cargo test --release -- --ignored --test b2_live            # live: needs B2_TEST_BUCKET and the AWS_* variables
```

The golden files in [`fixtures/`](fixtures) are made by [`fixtures/make_golden.py`](fixtures/make_golden.py), a second, independent implementation of the spec; the Rust writers must match them byte for byte.

## Prior art

The design follows Triton's [Old Faithful](https://github.com/rpcpool/yellowstone-faithful) for Solana: immutable data files that describe themselves, with indexes derived from them and rebuildable at any time.

Dual-licensed under MIT or Apache-2.0.
