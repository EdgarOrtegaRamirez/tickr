//! # tickr — Lightweight Time Series Database Engine
//!
//! A lightweight, embeddable time series database engine with Gorilla compression,
//! tag-based indexing, and aggregation.
//!
//! ## Features
//!
//! - **Gorilla Compression**: Delta-of-delta timestamp encoding and XOR float value
//!   encoding for 5-15x compression ratios on typical metrics data
//! - **Tag-based Series**: Series identified by measurement name + tag key-value pairs
//! - **In-memory Storage**: Fast in-memory storage with optional WAL persistence
//! - **Aggregation**: sum, avg, min, max, count, first, last, stddev, percentile
//! - **Downsampling**: Group by time buckets for long-range queries
//! - **Query Engine**: Time range queries with tag filters
//! - **Retention Policies**: Auto-expire old data
//! - **CLI**: Ingest, query, list, and manage time series data
//!
//! ## Quick Start
//!
//! ```rust
//! use tickr::{Engine, DataPoint, QueryBuilder};
//!
//! let mut engine = Engine::new();
//!
//! // Write data points
//! engine.write("cpu", &[("host", "server1")], &[
//!     DataPoint::new(1609459200000, 45.5),
//!     DataPoint::new(1609459260000, 52.3),
//!     DataPoint::new(1609459320000, 48.1),
//! ]).unwrap();
//!
//! // Query data
//! let result = QueryBuilder::new("cpu")
//!     .tag("host", "server1")
//!     .time_range(1609459200000, 1609459320000)
//!     .execute(&engine)
//!     .unwrap();
//!
//! println!("Got {} data points", result.points.len());
//! ```

pub mod aggregation;
pub mod compression;
pub mod engine;
pub mod query;
pub mod series;
pub mod wal;

pub use aggregation::Aggregation;
pub use compression::{BitReader, BitWriter, CompressedBlock};
pub use engine::{Engine, EngineStats, WriteResult};
pub use query::{Order, QueryBuilder, QueryError, QueryResult, TagFilter};
pub use series::{DataPoint, SeriesId, SeriesKey, TagSet};
pub use wal::Wal;
