#!/usr/bin/env python3
"""Golden files for docs/format.md, written from the spec alone (no Rust, no stellar-engine).

Input: lake objects for ledgers 2-4 (fetch once with curl; see TODO(1.0)). Output: ledgers-0-4.{lcm,idx,hdr}.
Standard library only, plus `zstandard` for reading ledger headers out of the records.

TODO(1.0): implement after the spec is frozen (task 0):
  - header(pairs): magic, H, version, pairs (spec "Shared index header")
  - .lcm: skippable frame with the file header, then the three lake records unchanged
  - .idx / .hdr: entries for ledgers 0-4 (0, 1 absent), data_sha256 = sha256 of the .lcm
  - hash/close time: parse the LedgerHeaderHistoryEntry from the XDR by offset (fixed layout up to the
    header), or read them from Horizon /ledgers/{n} and check sha256(header XDR) == hash
"""
raise SystemExit("TODO(1.0)")
