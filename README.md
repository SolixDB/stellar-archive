# stellar-archive

Packs the Stellar data lake into the SolixDB archive: one big file per 16,000 ledgers plus indexes, served as plain files over HTTP. Reads the lake through [`stellar-engine`](../stellar-engine) (used as a library).

- Format spec: [`docs/format.md`](docs/format.md)
- Golden files: [`fixtures/`](fixtures)
- Today's work: [`tasks/plan.md`](tasks/plan.md)

```
cargo run --release -- pack --chunk 0 --out ./out
```

Dual-licensed under MIT or Apache-2.0.
