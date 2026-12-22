# Archive format (v1)

Every Stellar ledger from genesis to the live tip, repacked from the SDF data lake into one big file per ~day, so a reader can jump to any ledger or stream any range with HTTP range requests. The same file tree works on local disk, Backblaze B2 (behind a Cloudflare Worker), S3 or any HTTP mirror; a mirror is a plain copy.

Status: v1, frozen 2026-12-17. Layouts and `extract = 1` change only as [Versions](#versions) allows. What has been tested: [Verification](#verification).

## At a glance

**What:** every Stellar pubnet ledger (genesis → now), copied from the SDF data lake into one big file per ~day, with indexes to find any ledger, transaction or account history in one small read. Plain files over HTTP: no database, no servers.

```
pubnet/v1/
├── manifest.json                         what exists now (the only file that changes; cached 60 s)
├── chunks/{id}.lcm .idx .hdr .json       16,000 ledgers per chunk (~22 h, ~2.9 GB), never change
│   chunks/{id}.txidx .acctidx            the chunk's own lookup entries, never change
├── tail/{first}-{last}.lcm .idx .hdr     newest ledgers, one file per hour, until the chunk is sealed
│   tail/{first}-{last}.txidx .acctidx    the tail file's own lookup entries
├── txidx/{base|recent}/g{n}/…            transaction hash → ledger
└── acctidx/{base|recent}/g{n}/…          account → ledgers
```

**Reading**

- **A ledger:** chunk = ledger / 16000 → its entry in `.idx` → one range read of `.lcm`.
- **A range:** one streamed request per chunk, split across threads (Jetstreamer's approach), instead of one request per ledger as with the lake.
- **A transaction:** look up its hash in both index levels and the tail files' own indexes at once → candidate ledger → decode it and confirm the full hash.
- **An account's history:** same index format, read backwards from "before ledger X", newest first, 50 per page.

**Updating** (one command, the packer, run only by GitHub Actions)

- **Hourly:** new ledgers → one tail file, with its own indexes.
- **When a chunk fills (~daily):** repack it from the lake, check every ledger's hash chain, rebuild `recent` with it.
- **Monthly:** merge `recent` into `base`. **Weekly:** read chunks back through the public URL and re-check them.
- The manifest is always written last, so readers never see half-written data.

**Storage**

- Private Backblaze B2 bucket; the only door is a Cloudflare Worker at `archive.solixdb.com` (its own repo, `archive-gateway`). Big `.lcm` files stream through; small files cache for a year.

**Tested** on real data on 2026-12-16: formats, hash chain, history-archive match, both indexes, Horizon match, sizes across all of history. See [Verification](#verification). The rest of this document is the byte-level reference.

## Principles

Learned from Old Faithful, which replaced three index formats over the years while its CAR files never changed.

1. **Data is frozen.** A `.lcm` file, once published, never changes, and the `.lcm` layout never changes within v1. Everything else is derived from it.
2. **Derived files are rebuildable and replaceable.** `.idx`, `.hdr` and the lookup indexes can be rebuilt from the `.lcm` files alone, with no other source. A better index is a new file next to the old one, never a rewrite of the data.
3. **Derived files name their data.** A file built from one `.lcm` carries that file's sha256 (`data_sha256`), as Old Faithful puts the CAR's root CID in every index. An index can't be paired with the wrong data.
4. **Defined in Stellar's terms.** Every byte is defined in this document by tables and Stellar XDR type names. No tool, library or data source is part of the format: the packer, the source of the ledgers and any decoder can be replaced.
5. **Readers check before they trust.** Magic, version, kind, network, range and size on every file; a zstd checksum on every record; sha256 on every file through `{id}.json` and the manifest.

## Scope

- **Network:** pubnet only. The network is still the top folder and is stored in every index header, so another network would be the same tree in its own folder.
- **History:** ledger 2 to now (ledger 1 is genesis and has no close meta; 0 doesn't exist). That's ~4,127 chunks today (ledger 66,027,455), +~395 per year (6.3M ledgers/year at 5 s).
- **Size (measured, 14 samples every 5M ledgers, ledger 2 to 66,027,455):** ~5.6 TB of ledgers, ~11.8B tx index keys (~141 GB), ~19.4B account index entries (~233 GB); ~6 TB in all. Protocol 25 to now alone: ~0.97 TB. Busiest era: 2021–2024 (up to ~205 KB and ~730 account entries per ledger).
- **Coverage:** chunks can be published in any order; the manifest's `sealed` ranges say which exist. Nothing in the format depends on where packing started.

## Chunks

A chunk holds 16,000 consecutive ledger numbers.

```
chunk id     = ledger / 16000
first ledger = id * 16000
entry        = ledger - first ledger      (0..15999)
```

- Finding the file for a ledger is arithmetic, with no lookup, at any history length.
- 16,000 = 250 × 64, so **every chunk ends on a history-archive checkpoint ledger** (Stellar checkpoints every 64 ledgers). A chunk's last ledger hash can be checked against the validator-signed history archives.
- 16,000 divides the lake's 64,000-ledger partitions, so a chunk never spans two of them.
- Size today: ~22 h, ~2.9 GB. Early chunks (2015–2017) are a few MB.
- **Missing ledgers:** only 0 and 1 may be absent. A chunk with any other ledger missing must not be written: a silent gap would also break the hash chain.

Each chunk is six objects:

```
{network}/v1/chunks/{id:06}.lcm      ledgers
{network}/v1/chunks/{id:06}.idx      where each ledger sits in the .lcm   (needed for every read)
{network}/v1/chunks/{id:06}.hdr      each ledger's hash and close time    (verification, time and hash lookups)
{network}/v1/chunks/{id:06}.txidx    the chunk's tx index entries         (see Lookup indexes)
{network}/v1/chunks/{id:06}.acctidx  the chunk's account index entries    (see Lookup indexes)
{network}/v1/chunks/{id:06}.json     sizes, sha256, boundary hashes     (see Manifest)
```

`v1` is the format's major version; a breaking change gets a new prefix and old files stay readable. All six are written once and never change.

## `.lcm`: the ledgers

```
[ file header: zstd skippable frame ][ record ][ record ] … [ record ]
```

**File header:** one zstd skippable frame (RFC 8878, §3.1.2), so zstd tools skip it:

| Offset | Size | Field |
|---|---|---|
| 0 | 4 | magic `0x184D2A50`, u32 LE |
| 4 | 4 | size `S` of what follows, u32 LE |
| 8 | S | the [shared header](#shared-index-header) (`kind` = `ledgers`); its length `H` equals `S` |

**Records:** one per ledger that exists in `first ..= first + count − 1`, in ledger order, back to back, no padding.

- A record is one zstd frame (RFC 8878) with the content checksum flag set.
- Its content is the XDR encoding of one `LedgerCloseMetaBatch` with `startSequence` = `endSequence` = the ledger number and exactly one `LedgerCloseMeta`.
- Ledgers that don't exist (only 0 and 1) have no record.

What this gives:

- `zstd -d < 004092.lcm` decodes the whole file: it skips the header and prints the XDR batches in order.
- Any record decodes on its own: one range read returns a complete zstd frame, and its checksum catches damage.
- **Self-describing:** walking the frames rebuilds the `.idx` (each zstd frame's length follows from its own headers), and decoding each record rebuilds the `.hdr`. Nothing outside the file is needed.
- `LedgerCloseMetaBatch` is Stellar's own XDR type for exported ledgers. Ledgers exported one per file (as in SDF's public data lake) already have exactly this form, so a packer can copy them unchanged and check them against their source.
- `codec` is `zstd` in v1; a reader rejects any other value.

## Shared index header

Every file except the JSON ones starts with the same self-describing header, after Old Faithful's `indexmeta` (in `.lcm` it sits inside the skippable frame):

| Offset | Size | Field |
|---|---|---|
| 0 | 8 | magic `SLXDBIDX` |
| 8 | 4 | header length `H` in bytes (entries start at `H`) |
| 12 | 2 | header version, `1` |
| 14 | 1 | number of key/value pairs |
| 15 | … | pairs: key length (1 byte), key, value length (1 byte), value |

All integers little-endian. Keys and values are UTF-8 text, at most 255 bytes each, at most 255 pairs. No padding: `H` = 15 + the pairs' bytes.

| Key | Example | Meaning |
|---|---|---|
| `kind` | `ledger-offsets` | What the file is; one `kind` names one entry layout forever |
| `network` | `Public Global Stellar Network ; September 2015` | Network passphrase |
| `first` | `65472000` | First ledger covered (decimal text) |
| `count` | `16000` | Entries in the file (ledger files: ledger numbers covered) |
| `codec` | `zstd` | How records are encoded |
| `data_sha256` | 64 lowercase hex chars | sha256 of the whole `.lcm` the file was built from |
| `extract` | `1` | Which version of the [rules for what goes in](#what-goes-in) built a lookup index |
| `packer` | `stellar-archive 0.1.0` | Optional provenance; readers must not depend on it |

Keys per kind, written in this order (so the same input gives the same bytes); `packer` may follow last:

| `kind` | File | Keys |
|---|---|---|
| `ledgers` | `.lcm` | `kind`, `network`, `first`, `count`, `codec` |
| `ledger-offsets` | `.idx` | `kind`, `network`, `first`, `count`, `data_sha256` |
| `ledger-headers` | `.hdr` | `kind`, `network`, `first`, `count`, `data_sha256` |
| `tx-ledger`, `account-ledger` | lookup index shards | `kind`, `network`, `extract`, `level`, `generation`, `shard`, `shard_bits`, `count`, `block` (chunk index files add `first`, `data_sha256`) |

A reader rejects a file whose magic, header version, `kind`, `network` or `codec` it doesn't expect, whose `first` (or `shard`) isn't what it asked for, whose `data_sha256` doesn't match the data it is used with, or whose size doesn't match its `count`. Readers don't depend on key order, and ignore unknown keys, so adding a key never breaks them.

### Versions

- **Data:** the `.lcm` layout has no successor in v1. A different data layout would be a new tree (`{network}/v2/`), and v1 stays readable as it is.
- **Derived files:** a new layout is a new `kind`, in new files written next to the old ones (a new extension such as `.idx2` for chunk files, a new folder such as `txidx2/` for lookup indexes). The manifest says which exist; old ones are deleted only after readers have moved.
- **What goes in a lookup index:** a change to the rules is a new `extract` number, built into new generations. The layout stays the same.
- **Header version:** the layout of this header; a reader rejects any value but `1`.
- **JSON files:** fields are only ever added; readers ignore unknown ones.

## `.idx`: where each ledger is (`ledger-offsets`)

One 12-byte entry per ledger number:

| Offset | Size | Field |
|---|---|---|
| H + 12·i | 8 | offset of ledger `first + i` in the `.lcm` |
| H + 12·i + 8 | 4 | length in bytes; **0 = no such ledger** |

- Offsets count from byte 0 of the `.lcm`, so the first record starts right after the file header (offset `8 + S`). Entries are contiguous: each offset = previous offset + previous length; the `.lcm` size = last offset + last length.
- Length 0 marks ledgers that don't exist (0 and 1 in chunk 0), Jetstreamer's convention for skipped slots; their offset is where the next record starts. It keeps the arithmetic the same for every chunk.
- 8-byte offsets because a busy chunk can pass 4 GB (476 KB max ledger × 16,000 = 7.6 GB).
- ~192 KB per chunk; readers fetch it once and cache it.
- Hourly tail files use the same format with their own `first` and `count`.

## `.hdr`: hash and close time (`ledger-headers`)

One 40-byte entry per ledger number:

| Offset | Size | Field |
|---|---|---|
| H + 40·i | 32 | ledger hash, raw bytes as in the XDR (`LedgerHeaderHistoryEntry.hash` = sha256 of the header); all zero = no such ledger |
| H + 40·i + 32 | 8 | close time, unix seconds (`LedgerHeader.scpValue.closeTime`); zero = no such ledger |

- **Checkpoint check without decoding:** each chunk's last hash can be compared with the validator-signed history-archive checkpoint for that ledger, using only this file.
- **Full chain check needs decoding:** `.hdr` holds each ledger's hash, not its previous hash, so proving the links means decoding each header from the `.lcm` (sha256 of the header = the hash; its `previousLedgerHash` = the previous hash). The packer does this for every ledger it writes.
- **Time → ledger:** binary search on close times (Old Faithful's `blocktimeindex`).
- **Ledger hash → ledger:** would need its own index (not in v1). Transaction hashes have one: [Lookup indexes](#lookup-indexes).
- ~640 KB per chunk. Not needed for plain reads, so it's a separate file.

## Reading

One ledger, e.g. 65473815:

1. Chunk 65473815 / 16000 = **4092**, first ledger 65472000, entry **1815**.
2. Read entry 1815 from `004092.idx`: bytes `H + 12 × 1815` to `H + 12 × 1815 + 11` (or use the cached `.idx`).
3. Read `offset .. offset + length − 1` from `004092.lcm`, zstd-decompress it, XDR-decode the `LedgerCloseMetaBatch`.

A range `a..=b`: one request per chunk for `offset(a) .. offset(b) + length(b) − 1`, cut into records with the `.idx` lengths. A replay splits the range across threads, each streaming its own piece and taking work from slow ones (Jetstreamer's firehose), instead of one request per ledger as with the lake.

## Lookup indexes

Two indexes, one file format and one lookup rule:

- **Tx index:** "which ledger holds transaction `a3f9c1…`?" ~11.8B keys at full history.
- **Account index:** "which ledgers did account `GABC…` appear in, newest first?" ~19.4B entries at full history.

Both answer in one small read per level and per tail file, all in parallel: one round trip.

### What goes in

Rules version `extract = 1`. Both indexes are defined on the ledger's XDR alone.

- **Tx index:** for every transaction in the ledger, failed ones too, its `TransactionResultPair.transactionHash`. For a fee-bump (result code `txFEE_BUMP_INNER_SUCCESS` or `txFEE_BUMP_INNER_FAILED`), also the inner transaction's `InnerTransactionResultPair.transactionHash`. Both point at the ledger.
- **Account index:** the ledger is listed under every address that appears, for any transaction in it, as:
  1. the transaction's source account (for a fee-bump, the inner transaction's source);
  2. a fee-bump's `feeSource`;
  3. each operation's `sourceAccount`, or the transaction's source when it has none;
  4. an operation destination: `Payment`, `PathPaymentStrictReceive` and `PathPaymentStrictSend` `destination`; `AccountMerge`'s destination; `CreateAccount.destination`; each `CreateClaimableBalance` claimant's `destination`;
  5. the `contractAddress` of an `InvokeHostFunction` operation of type `InvokeContract`;
  6. a contract event topic that is an `ScVal` address of an account (`G…`), a muxed account (`M…`) or a contract (`C…`), in the transaction's non-diagnostic contract events (`TransactionMeta` v3: `sorobanMeta.events`; v4: each operation's `events` and the transaction-level `events`). This is how token transfers to an account show up.
  7. an account an operation acts on: `AllowTrust.trustor`; `SetTrustLineFlags.trustor`; `Clawback.from`; `BeginSponsoringFutureReserves.sponsoredID`; for `RevokeSponsorship`, the account in a ledger key of type account, trustline, offer (`sellerID`) or data, or the `accountID` of a signer.

  An address is its strkey text (`G…`, `C…`, `M…`). A muxed account counts under its `M…` strkey **and** its base `G…` account. One entry per (address, ledger).

  Not in `extract = 1` (candidates for `extract = 2`, built from the same `.lcm` files): claimable balance (`B…`) and liquidity pool (`L…`) IDs, muxed contract addresses (`ScAddress` of type muxed contract), and counterparties of offers filled by someone else's trade.

### Entries and shards

- **Entry (12 bytes):** `key` u64 then ledger u32, little-endian. Tx index: `key` = first 8 bytes of the tx hash read big-endian. Account index: `key` = first 8 bytes of sha256 of the address text (`G…`, `C…`, `M…`) read big-endian.
- Entries are sorted by (`key`, ledger), so one account's ledgers sit together, oldest to newest.
- **Shards:** the top `shard_bits` of `key` pick the shard file.
- **Shard file** (shared header; `kind` = `tx-ledger` or `account-ledger`, plus keys `extract`, `level`, `generation`, `shard`, `shard_bits`, `count`, `block` = 1024):

| Offset | Size | Field |
|---|---|---|
| H | 12 × ⌈count / 1024⌉ | fence table: the first entry (key, ledger) of each block of 1,024 entries |
| after the fence | 12 × count | entries, sorted by (key, ledger) |

### Two levels, and the tail files

| Level | Covers | Rebuilt | `shard_bits` | Size at full history (tx + account) |
|---|---|---|---|---|
| `base` | Sealed chunks up to the last monthly rebuild | Monthly | 12 (4,096 shards) | ~374 GB, shards ~34–57 MB |
| `recent` | Sealed chunks since then (≤ ~31) | When a chunk seals (daily) | 8 (256 shards) | ~5–7 GB |

```
{network}/v1/{txidx|acctidx}/{level}/g{generation:06}/{shard:03x}.idx
```

Every sealed chunk's entries are in exactly one level. Ledgers in tail files are in no level: each tail file has its own `.txidx` and `.acctidx`, in the same format as a chunk's (one shard, `shard_bits` = 0), at most ~24 files of a few MB. A level's `generation` is the manifest generation that first published it; each generation is a new folder, written once and never changed, so shards cache for a year. The manifest's `indexes` field names the current generation of each level and the chunks it covers.

### Lookup

For each level, and each tail file's own index, in parallel:

1. Shard = top `shard_bits` of `key`. Read its header and fence table (once; cached).
2. **Tx:** read the blocks from the last block whose first entry is below (`key`, 0) through the last block whose first entry is at or below (`key`, max): one block (12 KB) almost always. Each entry with that key is a candidate ledger.
3. **Account, a page of `limit` ledgers before ledger `X`** (first page: `X` = max): start at the block holding the last entry below (`key`, `X`) and read backwards until `limit` entries with that key are found or the key's run ends. Pages come out newest first; the next page uses the last ledger returned as `X`. Join them newest first: the tail files from last to first, then recent, then base.
4. Decode each candidate ledger and keep only what really matches: a transaction with the full 32-byte hash, or a ledger in which the account appears under the `extract` rules. This makes a shared 8-byte key harmless (expected about once in all tx history).

### Updating

- **Chunk index files are the source; the levels are built from them.** The packer writes each chunk's tx and account entries, sorted, in the same shard file format (`level` = `chunk`, `generation` = 0, `shard` = 0, `shard_bits` = 0, plus `first` and `data_sha256` of the chunk): `chunks/{id:06}.txidx` and `chunks/{id:06}.acctidx`. Like Old Faithful's per-epoch indexes, they are written once and kept: any level can be rebuilt by merging them, without decoding a `.lcm`, and a reader that has the files locally can look up one chunk at a time without the levels. Both can always be rebuilt from the `.lcm` alone.
- **Sealing a chunk:** rebuild `recent` from the `.txidx` / `.acctidx` of every sealed chunk `base` doesn't cover. The old `recent` is never an input, so damage in it can't carry over. The hourly job compares `sealed` with what the levels cover, so a build that failed is retried an hour later.
- **Monthly:** merge `recent` into `base` (one linear pass per shard, shards in parallel across runners); `recent` starts empty. A lost or damaged level, or a new `shard_bits`, is rebuilt the same way from the chunk index files.
- **Hourly:** nothing to merge: a tail file's indexes are written with it, and leave the manifest with it when its chunk is sealed.
- Merging is not the bottleneck (556M entries/s on one core); moving the files is.

### Prototype results

- **Tx index, 200 real ledgers** (69,225 hashes, 15,417 fee-bumps): every hash found its ledger; every inner hash matched the one in the transaction result; 100,000 made-up hashes found nothing; a merge of two halves gave the same bytes as one full build; a key repeated 3,000 times across blocks returned every ledger (this caught and fixed a block-range bug).
- **Account index, 2,500 real ledgers** (1.1M entries, 60,401 addresses): every address's full history paged back newest first, 50 per page, exactly; first page ≤ 2 blocks; the busiest account (2,448 of 2,500 ledgers) paged "before X" in 1 block; 10,000 made-up accounts found nothing; no key collisions.
- **Against Horizon:** 22 sample accounts matched Horizon's transaction history ledger for ledger; Horizon had none we lacked. One account was ours only: it appeared only in a token-transfer event, which Horizon's history doesn't track.

## Serving

Readers take a **base URL** (or a local folder) and append the paths above, like Jetstreamer's `JETSTREAMER_HTTP_BASE_URL`. The official base is `https://archive.solixdb.com`:

```
https://archive.solixdb.com/pubnet/v1/chunks/004092.lcm
```

A mirror is a plain copy of the tree on another host (`rclone sync`); nothing in the files names a host.

- **Storage:** a **private** Backblaze B2 bucket. The only way in is a Cloudflare Worker (Workers Paid) holding a **read-only** B2 key as a secret. No one can download from B2 directly, so B2's paid egress (free only up to 3× stored per month) is never triggered; B2 → Cloudflare is free. Cloudflare's CDN terms require a paid service such as Workers to serve large files hosted outside Cloudflare.
- **Worker rules:** `GET` and `HEAD` only, paths under `pubnet/v1/` only (anything else is 404); `Range` passed through unchanged; responses streamed, never buffered; CORS open (`Access-Control-Allow-Origin: *`, exposes `Content-Range`, `Content-Length`, `ETag`, `Accept-Ranges`) so the site can read files from the browser; `Content-Type` set by extension (`.json` → `application/json`, everything else `application/octet-stream`), since objects are stored without one.
- **Caching:**

| Files | Cached at Cloudflare | Why |
|---|---|---|
| `.lcm` | No | Larger than Cloudflare's 512 MB cacheable limit; streamed from B2 each time |
| `.idx`, `.hdr`, index shards | 1 year, `immutable` | Written once, never changed |
| `manifest.json` | 60 s | Changes every hour; readers see new ledgers within ~1 min |

- **B2 bucket:** lifecycle "keep only the last version" (an overwritten or deleted file is removed after 1 day; only the manifest is overwritten, tail files are deleted after sealing).
- **Fixing a published file** (should never happen): rewrite it, then purge that URL from Cloudflare's cache.
- The Worker is its own repo (`SolixDB/archive-gateway`, TypeScript, deployed with `wrangler`). It shares no code with the packer; this path layout is the only contract between them.

## Updating: packing, tail files, sealing *(operations)*

One command writes every file: `stellar-archive pack`. It does in one pass what Old Faithful's `create-cars.sh` does with several tools, big servers and a second indexing pass. Everything runs on GitHub Actions; no servers.

### `pack --chunk N`

1. Fetch the chunk's ledgers from the lake, in parallel, in order. Check each object's MD5 against its ETag.
2. Decode each ledger's header: sha256 of the header = its hash; its `previousLedgerHash` = the previous ledger's hash (for the first ledger, the last entry of chunk N−1's `.hdr`, when that chunk exists).
3. Write the file header, then stream the records straight into a B2 multipart upload of `.lcm` in fixed 64 MiB parts (the largest possible chunk, 7.6 GB, is ~120 parts; the limit is 10,000), computing its sha256 on the way. No local disk.
4. Build `.idx`, `.hdr`, `.txidx` and `.acctidx` (the chunk's tx and account entries, sorted) in memory, in the same pass (no second read of the `.lcm`).
5. Upload `.idx`, `.hdr`, `.txidx` and `.acctidx`; check every object's size with `HEAD`.
6. Return the files' sizes and sha256 for the manifest. `pack` never writes the manifest itself.

- **Deterministic:** the same chunk always gives the same bytes (`fixtures/archive` tests this).
- **Re-runnable:** a chunk whose `chunks/{id}.json` exists, covers the same ledgers and lists the sizes its files have is skipped (that file is written last, so it marks a finished chunk). A crashed run publishes nothing; its unfinished multipart upload is aborted, and the hourly job aborts any older than a day.
- **Missing ledgers:** as in [Chunks](#chunks): network errors are retried, any missing ledger (other than 0, 1) fails the chunk.

### Tail files

Ledgers newer than the last sealed chunk live in tail files, same formats as a chunk:

```
{network}/v1/tail/{first:010}-{last:010}.lcm   .idx   .hdr   .txidx   .acctidx
```

- Written by `stellar-archive tail`: from the manifest's latest ledger + 1 to the lake's tip, stopping at the first ledger the lake doesn't have yet (the tip, not an error) or at the chunk's last ledger, whichever comes first. **A tail file never crosses a chunk boundary.**
- One tail file per hour, ~720 ledgers, ~130 MB.

### Sealing

When the manifest's latest ledger reaches a chunk's last ledger, the chunk is sealed:

1. `pack --chunk N` rebuilds the whole chunk **from the lake**: the same code as the backfill, so every sealed chunk is made and checked the same way. The tail files are not joined.
2. The manifest gains the chunk and drops its tail files.
3. New `recent` generations are built from the chunk index files, with the chunk's tx and account entries (see [Lookup indexes](#lookup-indexes)), and the manifest names them. Until then the chunk's own `.txidx` and `.acctidx` answer for it.
4. The tail objects and old index generations are deleted a day later, so readers holding an old manifest (cached 60 s) never hit a missing file.

### Order of writes

Data objects (`.lcm`) → small objects (`.idx`, `.hdr`, `.txidx`, `.acctidx`) → index generations → size checks → **manifest last**. A reader that follows the manifest never sees a half-written chunk or tail file. The manifest's latest ledger is also the restart point: a failed or late run is simply run again.

### Workflows (GitHub Actions, in `stellar-archive`)

| Workflow | When | Does |
|---|---|---|
| `archive-hourly` | Every hour (cron) | Seal any finished chunk, write one tail file, rebuild `recent` if a sealed chunk is in no level, abort stale multipart uploads, write the manifest |
| `archive-backfill` | By hand, with a chunk range | Matrix of `pack --chunk N` jobs in parallel; a final job adds the chunks to the manifest in one write |
| `archive-index` | By hand, for one index | Merges the `.txidx` or `.acctidx` files of every sealed chunk into a new `base` of that index, on one runner, 1/16 of the key range at a time; then writes the manifest |
| `archive-monthly` | Monthly | Merge `recent` into a new `base` (shards in parallel); empty `recent`; write the manifest |
| `archive-verify` | Weekly | Read random chunks back through the public URL: sha256, hash chain, chunk-end hashes against Stellar's history-archive checkpoints |

- **One writer:** every workflow that writes the manifest shares one concurrency group, so two runs never write it at once.
- **Late or doubled runs** (GitHub cron can start late): the next run continues from the manifest's latest ledger; nothing is written twice.
- **Failures:** a failed run opens a GitHub issue; each run writes a job summary. The site's status panel reads the manifest.

## Manifest

Two kinds of JSON file: one small manifest that changes, and one small file per sealed chunk that never does (like Old Faithful's per-epoch configs). A single list of every chunk with checksums would reach ~1.2 MB at full history and be re-fetched every minute.

### `{network}/v1/manifest.json` (changes; cached 60 s; ~1 KB forever)

```json
{
  "format": "solixdb-archive",
  "version": "1.0",
  "network": "Public Global Stellar Network ; September 2015",
  "chunk_size": 16000,
  "generation": 1234,
  "updated_at": "2026-12-16T17:00:00Z",
  "sealed": [[3805, 4092]],
  "tail": [
    { "first": 65488000, "last": 65488719, "path": "tail/0065488000-0065488719",
      "lcm": { "size": 131000000, "sha256": "…" },
      "idx": { "size": 8811, "sha256": "…" },
      "hdr": { "size": 28951, "sha256": "…" },
      "txidx": { "size": 3400000, "sha256": "…" },
      "acctidx": { "size": 5300000, "sha256": "…" } }
  ],
  "latest": { "ledger": 65488719, "hash": "…", "close_time": 1794743617 },
  "size_bytes": 830000000000,
  "indexes": {
    "tx":      { "base":   { "path": "txidx/base/g001100",   "shard_bits": 12, "chunks": [[3805, 4089]] },
                 "recent": { "path": "txidx/recent/g001234", "shard_bits": 8,  "chunks": [[4090, 4092]] } },
    "account": { "base":   { "path": "acctidx/base/g001100",   "shard_bits": 12, "chunks": [[3805, 4089]] },
                 "recent": { "path": "acctidx/recent/g001234", "shard_bits": 8,  "chunks": [[4090, 4092]] } }
  }
}
```

| Field | Read by | Why |
|---|---|---|
| `format`, `version` | every reader | `major.minor`; a reader rejects an unknown major and ignores unknown fields, so a minor bump only adds fields |
| `network`, `chunk_size` | every reader | Right archive; chunk arithmetic |
| `generation` | readers, hourly job | +1 on every write: readers see a change, the writer sees nothing raced it |
| `updated_at` | site | "Last update" |
| `sealed` | every reader | Inclusive chunk-id ranges; stays tiny even with backfill gaps |
| `tail` | every reader | Unsealed ledgers, oldest first, with each file's size and sha256 (at most ~24 entries) |
| `latest` | hourly job, site | Restart point and hash-chain link for the next tail; freshness on the site. Hashes are lowercase hex |
| `size_bytes` | site | Total size of the sealed chunks' files (`.lcm`, `.idx`, `.hdr`, `.txidx`, `.acctidx`) and of the current index levels |
| `indexes` | API, hourly and monthly jobs | Current generation of each level of each index: its folder, shard count and `chunks`: the inclusive chunk-id ranges it covers. No chunk is in two levels of one index. A chunk in `sealed` but in no level isn't indexed yet, so a key that isn't found may still be in it: read its own `.txidx` or `.acctidx`. Tail files are in no level either. Absent until the first index is built |

### `{network}/v1/chunks/{id:06}.json` (written once; cached 1 year)

```json
{
  "chunk": 4092, "first": 65472000, "last": 65487999,
  "prev_hash": "…", "first_hash": "…", "last_hash": "…",
  "files": {
    "lcm": { "size": 2863000000, "sha256": "…" },
    "idx": { "size": 192150, "sha256": "…" },
    "hdr": { "size": 640130, "sha256": "…" },
    "txidx": { "size": 77063914, "sha256": "…" },
    "acctidx": { "size": 94213311, "sha256": "…" }
  },
  "packer": "stellar-archive 0.1.0",
  "packed_at": "2026-12-16T17:00:00Z"
}
```

- `prev_hash` is the hash of the ledger before `first` (all zero for chunk 0); with `last_hash` it links chunks without reading their `.hdr` files.
- `packer` and `packed_at` are provenance only.
- The verify job and anyone checking a chunk read it; plain reads don't need it (chunk arithmetic + `sealed` locate everything).

### Rules

- Written **last**, after every file it points to (see [Order of writes](#order-of-writes)). A B2 overwrite swaps the whole object, so readers see the old or the new manifest, never a mix.
- One writer: the GitHub Actions concurrency group.
- Tail cleanup needs no state: the hourly job deletes tail files of chunks whose `chunks/{id}.json` is more than a day old.
- Each index level names its current generation in `indexes`; old generations are deleted a day after they stop being current.
- Not in v1: a mirrors list, a JSON Schema file.

## Checks

- **Pack time:** the MD5 of each record equals the lake object's ETag (the lake uses single-part uploads), so every record is verified without a second download. Each ledger's header is decoded: sha256 of the header must equal its hash, and its `previousLedgerHash` must equal the previous ledger's hash (also across chunk boundaries).
- **Read time:** zstd's frame checksum on every record; the manifest's sha256 per file.
- **`archive-verify` workflow (weekly):** reads chunks back through the public URL, re-runs the pack-time checks and compares chunk ends with history-archive checkpoints.
- **Two implementations:** the golden files are written by `fixtures/make_golden.py` from this document alone; the packer must produce the same bytes, and rebuilding `.idx`/`.hdr` from a packed `.lcm` must give the files the packer wrote.
- **Golden files:** `fixtures/ledgers-0-4.*` (ledgers 0–1 absent, 2–4 real) for any reader or packer to test against.

## Verification

Every claim this design rests on, tested on real data on 2026-12-16.

### Tested

| # | Claim | Result |
|---|---|---|
| V1 | The `.lcm` / `.idx` / `.hdr` layouts and shared header work | Prototype on ledgers 0–4 (0, 1 absent) and 65473814–16: every field, size and record checked; golden files in `fixtures/` |
| V2 | Ledger hash = sha256 of the header; `previousLedgerHash` links ledgers | Ledgers 2–4 (2015) and 65473814–16 (2026) |
| V3 | Lake ETag = MD5 of the object | 3 ledgers; all objects sampled held one ledger |
| V4 | Our hashes match Stellar's history archive | 64 of 64 for checkpoint 65473855 (`history.stellar.org`, `core_live_001`) |
| V5 | Tx index finds every hash, rejects unknown ones, merges exactly | 200 ledgers, 69,225 hashes (see [Prototype results](#prototype-results)) |
| V6 | Fee-bump inner hash is computed right | 15,417 of 15,417 matched the transaction results |
| V7 | Account index pages every history exactly, newest first | 2,500 ledgers, 60,401 addresses |
| V8 | Account index covers what users expect | 22 of 22 sample accounts matched Horizon; extra only for token-transfer events (by design) |
| V9 | 8-byte keys are enough | 0 collisions in 60,401 addresses and 69,225 tx hashes; API filters anyway |
| V10 | Merging is cheap | 556M entries/s on one core |
| V11 | API CPU per ledger | 2.5 ms decode + 4.3 ms address extraction; a 50-ledger page ≈ 0.35 s CPU |
| V12 | Sizes across all of history | 14 samples, ledger 2 to 65M; totals in [Scope](#scope). Replaced an earlier guess that was ~3× too low for the account index |
| V13 | Every era decodes | All 7,000 sampled ledgers from 2015 to 2026 decoded with `stellar-xdr` 30 |
| V14 | Platform limits | Read from Cloudflare and Backblaze docs: Workers 128 MB, cache limit 512 MB, CDN terms for large files, R2 equal part sizes, B2 pricing |
| V15 | Packing is deterministic and checks every ledger | Chunk 0 (16,000 ledgers) packed 3 times: identical bytes. Chunk 4092 (16,000 ledgers of 2026, 2.88 GB): one ledger per object, ETag = MD5, sha256 of the header = hash, `previousLedgerHash` chain, on every ledger |
| V16 | `.idx` and `.hdr` rebuild from the `.lcm` alone | Byte for byte for the whole of chunks 0 and 4092 |
| V17 | Lookup entries follow `extract = 1` | Chunk 4092: entries built while packing equal a rebuild from the `.lcm`; each one worked out independently from the XDR is present: 1,347,701 fee-bump inner hashes, 22,384 muxed accounts (`M…` and `G…`), 35,359 rule 7 targets. ~400 tx keys and ~490 account entries per ledger. Not yet seen in real ledgers: muxed event topics; `RevokeSponsorship` of an account, offer, data entry or signer |
| V18 | B2 multipart and ranged reads | A short last part is accepted; an aborted upload leaves no object; ranged reads return the packed bytes exactly |

## Why this shape

- **Records defined by Stellar's XDR, copied unchanged when possible:** a record is "a zstd frame of one `LedgerCloseMetaBatch`", which today's lake objects already are. No recompression cost, byte-identical and checkable against the lake, any ledger readable on its own. If a source ever batches differently, the packer re-frames; the format doesn't change.
- **Fixed-width entries** (Jetstreamer's `slot-ranges`) instead of a hash index: ledger numbers have no gaps, so the entry number is the ledger number minus `first`. Old Faithful's 6 + 3 byte packing would save 64 KB per chunk; not worth odd integer sizes.
- **Separate small files** (`.idx`, `.hdr`) instead of footers in the `.lcm`: each reader fetches only what it needs, small files cache well, and the `.lcm` stays a plain zstd stream.
- **Self-describing headers** (Old Faithful's `indexmeta`): every file says what it is, which network and which range, so mirrors, local copies and mixed tools can't confuse files.
- **Data frozen, derived files replaceable** (Old Faithful's lesson): writing terabytes again is the one thing we must never need. Every index can be rebuilt from `.lcm` and replaced next to the old one.
- **Sorted, sharded indexes** instead of Old Faithful's per-epoch `sig-to-cid` / `gsfa` + epoch-by-epoch search: one read per level instead of one per chunk, for transactions and for quiet accounts alike. The per-chunk entries are kept too (`.txidx`, `.acctidx`), as Old Faithful keeps its per-epoch indexes: the levels are a cache built from them, not the only copy. Instead of its compactindex (perfect hashing, ~7 B/entry): our 12 B entries cost a little more storage but merge in one linear pass, where a compactindex must be rebuilt from scratch.
- **Two levels** (`base` monthly, `recent` daily) instead of one: same lookups (both in parallel), same space, but the daily rewrite is ~5–7 GB instead of ~374 GB at full history. The newest hours have no level of their own: reading each tail file's small index costs a few more parallel reads and saves a rebuild every hour.
- **One format for both indexes:** the tx and account indexes share entries, shards, fences and merge code.
- **Chunk id from arithmetic** instead of a list of chunks: readers need the manifest only to learn how far the archive goes.
