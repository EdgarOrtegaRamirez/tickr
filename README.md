# tickr — Lightweight Time Series Database Engine

A lightweight, embeddable time series database engine written in Rust with
[Gorilla compression](https://www.vldb.org/pvldb/vol8/p1816-teller.pdf),
tag-based series indexing, aggregation, downsampling, and optional WAL
persistence.

## Features

- **Gorilla Compression** — Delta-of-delta timestamp encoding and XOR float
  value encoding with leading/trailing zero reuse. Achieves 10–50x compression
  on typical metrics data (step-like values with plateaus).
- **Tag-based Series** — Series identified by measurement name + sorted
  tag key-value pairs (e.g., `cpu,host=server1,region=us-east`).
- **In-memory Storage** — Fast in-memory storage with compressed blocks.
  Optional WAL (write-ahead log) for crash recovery.
- **Aggregation** — `sum`, `avg`, `min`, `max`, `count`, `first`, `last`,
  `stddev`, and `percentile` (p0–p100).
- **Downsampling** — Group results into time buckets (e.g., 5-minute windows)
  with any aggregation function.
- **Query Engine** — Time range queries with tag filters, ordering, and
  limits.
- **Retention Policies** — Auto-expire data older than a configurable
  retention period.
- **CLI** — Ingest, query, list, benchmark, and manage time series data from
  the terminal.

## Quick Start

### CLI

```bash
# Write data points (timestamp:value format, timestamps are Unix ms)
tickr write cpu --tag host=server1 1609459200000:45.5 1609459260000:52.3

# Query data
tickr query cpu --tag host=server1 --format table

# Query with aggregation and downsampling
tickr query cpu --agg avg --group 5m --format json

# Generate sample data
tickr gen-sample cpu --count 100 --tag host=server1 --interval 60

# Show engine statistics
tickr stats

# Run compression benchmark
tickr bench --points 10000
```

### Library

```rust
use tickr::{Engine, DataPoint, QueryBuilder, Aggregation};

let mut engine = Engine::new();

// Write data points
engine.write("cpu", &[("host", "server1")], &[
    DataPoint::new(1609459200000, 45.5),
    DataPoint::new(1609459260000, 52.3),
    DataPoint::new(1609459320000, 48.1),
]).unwrap();

// Query data
let result = QueryBuilder::new("cpu")
    .tag("host", "server1")
    .time_range(1609459200000, 1609459320000)
    .execute(&engine)
    .unwrap();

println!("Got {} data points", result.points.len());

// Query with aggregation
let result = QueryBuilder::new("cpu")
    .aggregate(Aggregation::Avg)
    .group_by(300000) // 5-minute buckets
    .execute(&engine)
    .unwrap();
```

### Persistence (WAL)

```rust
use tickr::Engine;

// Create engine with WAL persistence
let mut engine = Engine::with_wal("/path/to/wal.log").unwrap();

engine.write("cpu", &[("host", "s1")], &[
    tickr::DataPoint::new(1000, 42.0),
]).unwrap();

// On restart, recover from WAL
let engine = Engine::recover("/path/to/wal.log").unwrap();
```

## Architecture

```
src/
├── main.rs         — CLI entry point (clap-based)
├── lib.rs          — Public API re-exports
├── compression.rs  — Gorilla codec: BitWriter/BitReader, timestamp & value compression
├── series.rs       — DataPoint, SeriesId, SeriesKey, TagSet models
├── engine.rs       — Core engine: in-memory storage, block management, query execution
├── query.rs        — QueryBuilder, QueryResult, transformation pipeline
├── aggregation.rs  — Aggregation functions and downsampling
└── wal.rs          — Write-ahead log for crash recovery
```

### Compression

tickr implements the Gorilla compression algorithm from Facebook's 2015 VLDB
paper:

- **Timestamps**: Delta-of-delta encoding. For regularly-spaced timestamps
  (common in metrics), each timestamp after the first two is encoded in a
  single bit.
- **Values**: XOR encoding with leading/trailing zero optimization. When the
  XOR between consecutive values has leading/trailing zeros within the
  previous range, only the meaningful bits are stored (no metadata overhead).

Typical compression ratios on realistic metrics data (step-like values with
plateaus):

| Data Pattern | Raw Size | Compressed | Ratio |
|---|---|---|---|
| Step function (10-sample plateaus) | 16,000 B | 364 B | 44x |
| Counter (integer increments) | 16,000 B | 1,352 B | 11.8x |
| Jumps every 50 samples | 16,000 B | 292 B | 54.8x |

### Storage Model

Data points are buffered in memory and compressed into `CompressedBlock`s
when the buffer reaches `MAX_BLOCK_SIZE` (4096 points) or when explicitly
flushed (e.g., during `stats()` or `checkpoint()`). Each block stores
timestamps and values in separate compressed streams.

## Installation

```bash
cargo install --path .
```

Or build from source:

```bash
git clone https://github.com/EdgarOrtegaRamirez/tickr
cd tickr
cargo build --release
./target/release/tickr --help
```

## Testing

```bash
cargo test
cargo clippy -- -D warnings
cargo fmt --check
```

## License

MIT — See [LICENSE](LICENSE).
