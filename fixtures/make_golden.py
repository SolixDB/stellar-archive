#!/usr/bin/env python3
import hashlib
import struct
import subprocess
from pathlib import Path

NETWORK = "Public Global Stellar Network ; September 2015"
FIRST, COUNT = 0, 5
DIR = Path(__file__).parent
FILES = {2: "FFFFFFFD--2.xdr.zst", 3: "FFFFFFFC--3.xdr.zst", 4: "FFFFFFFB--4.xdr.zst"}


def header(pairs):
    body = b"".join(
        bytes([len(k)]) + k + bytes([len(v)]) + v
        for k, v in ((k.encode(), v.encode()) for k, v in pairs)
    )
    return b"SLXDBIDX" + struct.pack("<IHB", 15 + len(body), 1, len(pairs)) + body


def hash_and_close_time(record):
    xdr = subprocess.run(
        ["zstd", "-dcq"], input=record, capture_output=True, check=True
    ).stdout
    tag = struct.unpack(">i", xdr[12:16])[0]
    base = 16 if tag == 0 else 20  # V1/V2 have a 4-byte ext before the header
    return xdr[base : base + 32], struct.unpack(">Q", xdr[base + 100 : base + 108])[0]


records = {n: (DIR / "lake" / f).read_bytes() for n, f in FILES.items()}
lcm_head = header(
    [
        ("kind", "ledgers"),
        ("network", NETWORK),
        ("first", str(FIRST)),
        ("count", str(COUNT)),
        ("codec", "zstd"),
    ]
)
lcm = struct.pack("<II", 0x184D2A50, len(lcm_head)) + lcm_head
idx, hdr = b"", b""
for n in range(FIRST, FIRST + COUNT):
    rec = records.get(n, b"")
    idx += struct.pack(
        "<QI", len(lcm), len(rec)
    )  # offset = where the .lcm ends right now
    if rec:
        h, t = hash_and_close_time(rec)
        hdr += h + struct.pack("<Q", t)
        lcm += rec
    else:
        hdr += bytes(40)  # absent ledger: all zero

sha = hashlib.sha256(lcm).hexdigest()

def keys(kind):
    return [
        ("kind", kind),
        ("network", NETWORK),
        ("first", str(FIRST)),
        ("count", str(COUNT)),
        ("data_sha256", sha),
    ]


(DIR / "ledgers-0-4.lcm").write_bytes(lcm)
(DIR / "ledgers-0-4.idx").write_bytes(header(keys("ledger-offsets")) + idx)
(DIR / "ledgers-0-4.hdr").write_bytes(header(keys("ledger-headers")) + hdr)
