Golden files for `docs/format.md`: pubnet ledgers 0–4 in one file. Ledgers 0 and 1 don't exist (zero-length `.idx` entries, all-zero `.hdr` entries); 2–4 are the lake's objects unchanged.

Made by `make_golden.py` from the spec alone. Any reader or writer of the format must reproduce these bytes.

To rebuild them, fetch the lake objects into `lake/` (not committed), then run the script from the repo root:

```
mkdir -p fixtures/lake && cd fixtures/lake
B=https://aws-public-blockchain.s3.us-east-2.amazonaws.com/v1.1/stellar/ledgers/pubnet/FFFFFFFF--0-63999
curl -sO $B/FFFFFFFD--2.xdr.zst; curl -sO $B/FFFFFFFC--3.xdr.zst; curl -sO $B/FFFFFFFB--4.xdr.zst
cd ../.. && python3 fixtures/make_golden.py
```

| File | Size |
|---|---|
| `ledgers-0-4.lcm` | 1381 |
| `ledgers-0-4.idx` | 243 |
| `ledgers-0-4.hdr` | 383 |
