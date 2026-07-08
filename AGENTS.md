# AGENTS.md — Guide for AI Agents Working on tickr

## Project Overview

tickr is a lightweight, embeddable time series database engine in Rust. It
implements Gorilla compression (delta-of-delta timestamps, XOR float values)
with tag-based series indexing, aggregation, downsampling, and optional WAL
persistence.

## Build & Test

```bash
# Build
cargo build

# Run all tests (unit + doc)
cargo test

# Lint (must be clean)
cargo clippy -- -D warnings

# Format check (must be clean)
cargo fmt --check

# Run CLI
cargo run -- --help
cargo run -- write cpu --tag host=s1 1000:42.0 2000:50.0
cargo run -- query cpu --format json
cargo run -- stats
cargo run -- bench --points 10000
```

## Architecture

- `compression.rs` — Gorilla codec (BitWriter/BitReader, timestamp & value
  compression, CompressedBlock). This is the core algorithm.
- `engine.rs` — Engine struct: in-memory storage with HashMap<SeriesKey,
  Series>, measurement index, WAL, retention, query execution.
- `query.rs` — QueryBuilder pattern for constructing queries, QueryResult
  model, apply_transformations pipeline.
- `aggregation.rs` — Aggregation enum (Sum/Avg/Min/Max/Count/First/Last/
  StdDev/Percentile), downsample function.
- `series.rs` — DataPoint, SeriesId, SeriesKey, TagSet (BTreeMap for
  deterministic ordering).
- `wal.rs` — Write-ahead log: append-only JSON lines, truncate on
  checkpoint, recover on open.
- `main.rs` — CLI with clap: write, query, list-measurements, list-series,
  stats, bench, checkpoint, gen-sample.

## Key Design Decisions

- **BTreeMap for tags**: Ensures deterministic SeriesKey generation regardless
  of tag insertion order.
- **CompressedBlock**: Stores timestamps and values in separate compressed
  streams for independent access.
- **Buffer + flush**: Points are buffered and compressed into blocks when the
  buffer reaches MAX_BLOCK_SIZE (4096) or on explicit flush.
- **WAL format**: JSON lines (one entry per line) for simplicity and
  debuggability. Truncated on checkpoint.

## Compression Algorithm

The Gorilla XOR encoding for values uses three paths:
1. `0` bit — XOR is zero (value unchanged)
2. `10` + meaningful bits — Reuse previous leading/trailing zero range
3. `11` + 5-bit leading + 6-bit meaningful length + bits — New range

The reuse path (2) is the key optimization: when consecutive XORs have
similar leading/trailing zero patterns, only the meaningful bits are stored,
saving 11 bits of metadata per value.

## Common Tasks

- **Add aggregation function**: Add variant to `Aggregation` enum in
  `aggregation.rs`, implement in `apply()`, add to `parse()`, add test.
- **Add CLI command**: Add variant to `Commands` enum in `main.rs`, add
  handler function, wire in `main()`.
- **Change block size**: Modify `MAX_BLOCK_SIZE` constant in `engine.rs`.

## Security Notes

- WAL files contain raw data points. Secure the file permissions if storing
  sensitive data.
- No network access required. All operations are local.
- Input validation: CLI parses timestamps as i64 and values as f64 with
  proper error handling.
