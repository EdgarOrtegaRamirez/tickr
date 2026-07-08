//! Core database engine: in-memory storage with Gorilla compression,
//! tag-based indexing, and query execution.

use crate::compression::CompressedBlock;
use crate::query::{apply_transformations, QueryBuilder, QueryError, QueryResult};
use crate::series::{DataPoint, SeriesId, SeriesKey, TagSet};
use crate::wal::{Wal, WalEntry};
use std::collections::HashMap;
use std::path::Path;

/// Maximum points per compressed block before starting a new one.
const MAX_BLOCK_SIZE: usize = 4096;

/// Result of a write operation.
#[derive(Debug, Clone, serde::Serialize)]
pub struct WriteResult {
    pub series_key: String,
    pub points_written: usize,
    pub wal_seq: Option<u64>,
}

/// A compressed series containing one or more blocks of data points.
struct Series {
    #[allow(dead_code)]
    id: SeriesId,
    blocks: Vec<CompressedBlock>,
    /// Uncompressed buffer for the current block being built.
    buffer: Vec<(i64, f64)>,
    /// Total point count across all blocks.
    total_count: usize,
    /// Minimum timestamp across all blocks.
    min_ts: i64,
    /// Maximum timestamp across all blocks.
    max_ts: i64,
}

impl Series {
    fn new(id: SeriesId) -> Self {
        Self {
            id,
            blocks: Vec::new(),
            buffer: Vec::with_capacity(MAX_BLOCK_SIZE),
            total_count: 0,
            min_ts: i64::MAX,
            max_ts: i64::MIN,
        }
    }

    fn add_points(&mut self, points: &[(i64, f64)]) {
        for &(ts, val) in points {
            self.buffer.push((ts, val));
            self.min_ts = self.min_ts.min(ts);
            self.max_ts = self.max_ts.max(ts);

            if self.buffer.len() >= MAX_BLOCK_SIZE {
                self.flush_buffer();
            }
        }
        self.total_count += points.len();
    }

    fn flush_buffer(&mut self) {
        if self.buffer.is_empty() {
            return;
        }
        self.buffer.sort_by_key(|(ts, _)| *ts);
        let block = CompressedBlock::from_points(&self.buffer);
        self.blocks.push(block);
        self.buffer.clear();
    }

    #[allow(dead_code)]
    fn get_all_points(&mut self) -> Vec<DataPoint> {
        self.flush_buffer();
        let mut result = Vec::with_capacity(self.total_count);
        for block in &self.blocks {
            if let Ok(points) = block.to_points() {
                for (ts, val) in points {
                    result.push(DataPoint::new(ts, val));
                }
            }
        }
        result.sort_by_key(|p| p.timestamp);
        result
    }

    #[allow(dead_code)]
    fn get_points_in_range(&mut self, start: i64, end: i64) -> Vec<DataPoint> {
        let all = self.get_all_points();
        all.into_iter()
            .filter(|p| p.timestamp >= start && p.timestamp < end)
            .collect()
    }
    fn compressed_size(&self) -> usize {
        self.blocks.iter().map(|b| b.compressed_size()).sum()
    }

    fn uncompressed_size(&self) -> usize {
        self.total_count * 16
    }

    fn block_count(&self) -> usize {
        self.blocks.len()
    }
}

/// The main time series database engine.
pub struct Engine {
    /// Series storage, indexed by SeriesKey.
    series: HashMap<SeriesKey, Series>,
    /// Index: measurement name -> set of series keys.
    measurement_index: HashMap<String, Vec<SeriesKey>>,
    /// Write-ahead log for durability.
    wal: Wal,
    /// Retention period in milliseconds (0 = infinite).
    retention_ms: i64,
    /// Whether WAL is enabled.
    wal_enabled: bool,
}

impl Engine {
    /// Create a new in-memory engine (no persistence).
    pub fn new() -> Self {
        Self {
            series: HashMap::new(),
            measurement_index: HashMap::new(),
            wal: Wal::in_memory(),
            retention_ms: 0,
            wal_enabled: false,
        }
    }

    /// Create an engine with WAL persistence at the given path.
    pub fn with_wal(path: impl AsRef<Path>) -> std::io::Result<Self> {
        let wal = Wal::open(path)?;
        Ok(Self {
            series: HashMap::new(),
            measurement_index: HashMap::new(),
            wal,
            retention_ms: 0,
            wal_enabled: true,
        })
    }

    /// Load and replay WAL entries to restore state.
    pub fn recover(path: impl AsRef<Path>) -> std::io::Result<Self> {
        let wal_path = path.as_ref().to_path_buf();
        let wal = Wal::open(&wal_path)?;
        let entries = wal.read_all()?;

        let mut engine = Self {
            series: HashMap::new(),
            measurement_index: HashMap::new(),
            wal,
            retention_ms: 0,
            wal_enabled: true,
        };

        for entry in entries {
            let raw_points: Vec<(i64, f64)> = entry
                .points
                .iter()
                .map(|p| (p.timestamp, p.value))
                .collect();
            let _ = engine.write_internal(&entry.measurement, entry.tags, &raw_points, true);
        }

        Ok(engine)
    }

    /// Set the retention period in milliseconds.
    /// Data older than `now - retention_ms` will be expired on the next
    /// `expire_old()` call.
    pub fn set_retention(&mut self, retention_ms: i64) {
        self.retention_ms = retention_ms;
    }

    /// Write data points to a series.
    pub fn write(
        &mut self,
        measurement: &str,
        tags: &[(&str, &str)],
        points: &[DataPoint],
    ) -> Result<WriteResult, std::io::Error> {
        let tag_set: TagSet = tags
            .iter()
            .map(|(k, v)| (k.to_string(), v.to_string()))
            .collect();
        let raw_points: Vec<(i64, f64)> = points.iter().map(|p| (p.timestamp, p.value)).collect();

        let wal_seq = if self.wal_enabled {
            let entry = WalEntry::new(measurement, tag_set.clone(), points.to_vec());
            Some(self.wal.append(&entry)?)
        } else {
            None
        };

        self.write_internal(measurement, tag_set, &raw_points, true)?;

        let id = SeriesId::new(
            measurement,
            tags.iter()
                .map(|(k, v)| (k.to_string(), v.to_string()))
                .collect(),
        );
        let key = SeriesKey::from_id(&id);

        Ok(WriteResult {
            series_key: key.as_str().to_string(),
            points_written: points.len(),
            wal_seq,
        })
    }

    fn write_internal(
        &mut self,
        measurement: &str,
        tags: TagSet,
        points: &[(i64, f64)],
        update_index: bool,
    ) -> Result<(), std::io::Error> {
        let id = SeriesId {
            measurement: measurement.to_string(),
            tags,
        };
        let key = SeriesKey::from_id(&id);

        let series = self
            .series
            .entry(key.clone())
            .or_insert_with(|| Series::new(id));
        series.add_points(points);

        if update_index {
            let keys = self
                .measurement_index
                .entry(measurement.to_string())
                .or_default();
            if !keys.contains(&key) {
                keys.push(key);
            }
        }

        Ok(())
    }

    /// Execute a query.
    pub fn execute_query(&self, query: &QueryBuilder) -> Result<QueryResult, QueryError> {
        let measurement = query.measurement();

        // Find all series for this measurement
        let series_keys = self
            .measurement_index
            .get(measurement)
            .ok_or_else(|| QueryError::MeasurementNotFound(measurement.to_string()))?;

        // Filter by tag filters
        let filters = query.tag_filters();
        let matching_keys: Vec<&SeriesKey> = series_keys
            .iter()
            .filter(|key| {
                if filters.is_empty() {
                    return true;
                }
                // Parse the key back to check tag filters
                let parts: Vec<&str> = key.as_str().split(',').collect();
                let tag_map: HashMap<&str, &str> = parts
                    .iter()
                    .skip(1)
                    .filter_map(|p| {
                        let (k, v) = p.split_once('=')?;
                        Some((k, v))
                    })
                    .collect();
                filters
                    .iter()
                    .all(|(fk, fv)| tag_map.get(fk.as_str()).is_some_and(|v| *v == fv.as_str()))
            })
            .collect();

        if matching_keys.is_empty() {
            return Ok(QueryResult {
                measurement: measurement.to_string(),
                points: Vec::new(),
                series: Vec::new(),
                aggregation: query.aggregation().map(|a| a.name()),
                group_interval: query.group_interval(),
            });
        }

        // Collect points from all matching series
        let mut all_points = Vec::new();
        let mut series_names = Vec::new();

        for key in &matching_keys {
            if let Some(series) = self.series.get(*key) {
                // We need mutable access to flush the buffer, but we only have &self.
                // Work around by checking if there are points in blocks.
                for block in &series.blocks {
                    if let Ok(points) = block.to_points() {
                        for (ts, val) in points {
                            // Apply time range filter
                            let ts_val = ts;
                            if let Some(start) = query.start_time() {
                                if ts_val < start {
                                    continue;
                                }
                            }
                            if let Some(end) = query.end_time() {
                                if ts_val >= end {
                                    continue;
                                }
                            }
                            all_points.push(DataPoint::new(ts, val));
                        }
                    }
                }
                // Also check the buffer (uncompressed points)
                for &(ts, val) in &series.buffer {
                    if let Some(start) = query.start_time() {
                        if ts < start {
                            continue;
                        }
                    }
                    if let Some(end) = query.end_time() {
                        if ts >= end {
                            continue;
                        }
                    }
                    all_points.push(DataPoint::new(ts, val));
                }
                series_names.push(key.as_str().to_string());
            }
        }

        // Sort by timestamp
        all_points.sort_by_key(|p| p.timestamp);

        // Apply transformations (aggregation, downsampling, ordering, limit)
        let points = apply_transformations(
            all_points,
            query.aggregation(),
            query.group_interval(),
            query.get_order(),
            query.get_limit(),
        );

        Ok(QueryResult {
            measurement: measurement.to_string(),
            points,
            series: series_names,
            aggregation: query.aggregation().map(|a| a.name()),
            group_interval: query.group_interval(),
        })
    }

    /// List all measurements in the database.
    pub fn list_measurements(&self) -> Vec<String> {
        self.measurement_index.keys().cloned().collect()
    }

    /// List all series for a measurement.
    pub fn list_series(&self, measurement: &str) -> Vec<String> {
        self.measurement_index
            .get(measurement)
            .map(|keys| keys.iter().map(|k| k.as_str().to_string()).collect())
            .unwrap_or_default()
    }

    /// Get statistics about the engine.
    pub fn stats(&mut self) -> EngineStats {
        // Flush all buffers so compressed sizes are accurate
        for series in self.series.values_mut() {
            series.flush_buffer();
        }

        let mut total_points = 0;
        let mut total_compressed = 0;
        let mut total_uncompressed = 0;
        let mut total_blocks = 0;
        let mut min_ts = i64::MAX;
        let mut max_ts = i64::MIN;

        for series in self.series.values() {
            total_points += series.total_count;
            total_compressed += series.compressed_size();
            total_uncompressed += series.uncompressed_size();
            total_blocks += series.block_count();
            min_ts = min_ts.min(series.min_ts);
            max_ts = max_ts.max(series.max_ts);
        }

        EngineStats {
            series_count: self.series.len(),
            measurement_count: self.measurement_index.len(),
            total_points,
            total_blocks,
            compressed_bytes: total_compressed,
            uncompressed_bytes: total_uncompressed,
            compression_ratio: if total_compressed > 0 {
                total_uncompressed as f64 / total_compressed as f64
            } else {
                0.0
            },
            min_timestamp: if min_ts == i64::MAX {
                None
            } else {
                Some(min_ts)
            },
            max_timestamp: if max_ts == i64::MIN {
                None
            } else {
                Some(max_ts)
            },
            wal_enabled: self.wal_enabled,
            wal_sequence: self.wal.sequence(),
        }
    }

    /// Expire data older than the retention period.
    pub fn expire_old(&mut self) -> usize {
        if self.retention_ms <= 0 {
            return 0;
        }

        let now = current_unix_millis();
        let cutoff = now - self.retention_ms;
        let mut expired = 0;

        for series in self.series.values_mut() {
            series.flush_buffer();
            let original_count = series.total_count;

            // Rebuild blocks, keeping only points >= cutoff
            let mut new_blocks = Vec::new();
            let mut new_count = 0;
            let mut new_min = i64::MAX;
            let mut new_max = i64::MIN;

            for block in series.blocks.drain(..) {
                if let Ok(points) = block.to_points() {
                    let kept: Vec<(i64, f64)> =
                        points.into_iter().filter(|(ts, _)| *ts >= cutoff).collect();
                    if !kept.is_empty() {
                        for &(ts, _) in &kept {
                            new_min = new_min.min(ts);
                            new_max = new_max.max(ts);
                        }
                        new_count += kept.len();
                        new_blocks.push(CompressedBlock::from_points(&kept));
                    }
                }
            }

            expired += original_count - new_count;
            series.blocks = new_blocks;
            series.total_count = new_count;
            series.min_ts = new_min;
            series.max_ts = new_max;
        }

        expired
    }

    /// Checkpoint: flush all buffers and optionally truncate WAL.
    pub fn checkpoint(&mut self) -> std::io::Result<()> {
        for series in self.series.values_mut() {
            series.flush_buffer();
        }
        if self.wal_enabled {
            self.wal.truncate()?;
        }
        Ok(())
    }

    /// Get the WAL sequence number.
    pub fn wal_sequence(&self) -> u64 {
        self.wal.sequence()
    }
}

impl Default for Engine {
    fn default() -> Self {
        Self::new()
    }
}

/// Statistics about the engine state.
#[derive(Debug, Clone, serde::Serialize)]
pub struct EngineStats {
    pub series_count: usize,
    pub measurement_count: usize,
    pub total_points: usize,
    pub total_blocks: usize,
    pub compressed_bytes: usize,
    pub uncompressed_bytes: usize,
    pub compression_ratio: f64,
    pub min_timestamp: Option<i64>,
    pub max_timestamp: Option<i64>,
    pub wal_enabled: bool,
    pub wal_sequence: u64,
}

fn current_unix_millis() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or(0)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::query::QueryBuilder;
    use crate::Aggregation;
    use crate::Order;

    #[test]
    fn test_engine_write_and_query() {
        let mut engine = Engine::new();

        let points = vec![
            DataPoint::new(1000, 45.0),
            DataPoint::new(2000, 52.0),
            DataPoint::new(3000, 48.0),
        ];

        let result = engine
            .write("cpu", &[("host", "server1")], &points)
            .unwrap();
        assert_eq!(result.points_written, 3);
        assert_eq!(result.series_key, "cpu,host=server1");

        // Query all points
        let query = QueryBuilder::new("cpu").execute(&engine).unwrap();
        assert_eq!(query.points.len(), 3);
        assert_eq!(query.points[0].value, 45.0);
        assert_eq!(query.points[2].value, 48.0);
    }

    #[test]
    fn test_engine_query_with_tag_filter() {
        let mut engine = Engine::new();

        engine
            .write("cpu", &[("host", "s1")], &[DataPoint::new(1000, 10.0)])
            .unwrap();
        engine
            .write("cpu", &[("host", "s2")], &[DataPoint::new(1000, 20.0)])
            .unwrap();

        let query = QueryBuilder::new("cpu")
            .tag("host", "s1")
            .execute(&engine)
            .unwrap();
        assert_eq!(query.points.len(), 1);
        assert_eq!(query.points[0].value, 10.0);
    }

    #[test]
    fn test_engine_query_time_range() {
        let mut engine = Engine::new();

        let points: Vec<DataPoint> = (0..10)
            .map(|i| DataPoint::new(i * 1000, i as f64))
            .collect();
        engine.write("cpu", &[("host", "s1")], &points).unwrap();

        let query = QueryBuilder::new("cpu")
            .time_range(3000, 7000)
            .execute(&engine)
            .unwrap();
        assert_eq!(query.points.len(), 4); // 3000, 4000, 5000, 6000
        assert_eq!(query.points[0].timestamp, 3000);
        assert_eq!(query.points[3].timestamp, 6000);
    }

    #[test]
    fn test_engine_query_aggregation() {
        let mut engine = Engine::new();

        let points: Vec<DataPoint> = (0..5)
            .map(|i| DataPoint::new(i * 1000, (i + 1) as f64))
            .collect();
        engine.write("cpu", &[("host", "s1")], &points).unwrap();

        let query = QueryBuilder::new("cpu")
            .aggregate(Aggregation::Sum)
            .execute(&engine)
            .unwrap();
        assert_eq!(query.points.len(), 1);
        assert_eq!(query.points[0].value, 15.0);
    }

    #[test]
    fn test_engine_query_downsample() {
        let mut engine = Engine::new();

        let points: Vec<DataPoint> = (0..10)
            .map(|i| DataPoint::new(i * 1000, i as f64))
            .collect();
        engine.write("cpu", &[("host", "s1")], &points).unwrap();

        let query = QueryBuilder::new("cpu")
            .aggregate(Aggregation::Avg)
            .group_by(5000)
            .execute(&engine)
            .unwrap();
        assert_eq!(query.points.len(), 2);
        assert_eq!(query.points[0].value, 2.0);
        assert_eq!(query.points[1].value, 7.0);
    }

    #[test]
    fn test_engine_query_limit_and_order() {
        let mut engine = Engine::new();

        let points: Vec<DataPoint> = (0..10)
            .map(|i| DataPoint::new(i * 1000, i as f64))
            .collect();
        engine.write("cpu", &[("host", "s1")], &points).unwrap();

        let query = QueryBuilder::new("cpu")
            .limit(3)
            .order(Order::Desc)
            .execute(&engine)
            .unwrap();
        assert_eq!(query.points.len(), 3);
        assert_eq!(query.points[0].timestamp, 9000);
        assert_eq!(query.points[2].timestamp, 7000);
    }

    #[test]
    fn test_engine_list_measurements() {
        let mut engine = Engine::new();

        engine
            .write("cpu", &[("host", "s1")], &[DataPoint::new(1000, 1.0)])
            .unwrap();
        engine
            .write("mem", &[("host", "s1")], &[DataPoint::new(1000, 2.0)])
            .unwrap();

        let mut measurements = engine.list_measurements();
        measurements.sort();
        assert_eq!(measurements, vec!["cpu", "mem"]);
    }

    #[test]
    fn test_engine_list_series() {
        let mut engine = Engine::new();

        engine
            .write("cpu", &[("host", "s1")], &[DataPoint::new(1000, 1.0)])
            .unwrap();
        engine
            .write("cpu", &[("host", "s2")], &[DataPoint::new(1000, 2.0)])
            .unwrap();

        let series = engine.list_series("cpu");
        assert_eq!(series.len(), 2);
    }

    #[test]
    fn test_engine_stats() {
        let mut engine = Engine::new();

        let points: Vec<DataPoint> = (0..100)
            .map(|i| DataPoint::new(i * 60000, 50.0 + i as f64 * 0.1))
            .collect();
        engine.write("cpu", &[("host", "s1")], &points).unwrap();

        let stats = engine.stats();
        assert_eq!(stats.series_count, 1);
        assert_eq!(stats.measurement_count, 1);
        assert_eq!(stats.total_points, 100);
        assert!(stats.compression_ratio > 1.0);
    }

    #[test]
    fn test_engine_query_not_found() {
        let engine = Engine::new();
        let result = QueryBuilder::new("nonexistent").execute(&engine);
        assert!(result.is_err());
    }

    #[test]
    fn test_engine_multiple_series_query() {
        let mut engine = Engine::new();

        engine
            .write("cpu", &[("host", "s1")], &[DataPoint::new(1000, 10.0)])
            .unwrap();
        engine
            .write("cpu", &[("host", "s2")], &[DataPoint::new(1000, 20.0)])
            .unwrap();
        engine
            .write("cpu", &[("host", "s3")], &[DataPoint::new(1000, 30.0)])
            .unwrap();

        // Query without tag filter should return all
        let query = QueryBuilder::new("cpu").execute(&engine).unwrap();
        assert_eq!(query.points.len(), 3);
        assert_eq!(query.series.len(), 3);

        // Query with aggregation
        let query = QueryBuilder::new("cpu")
            .aggregate(Aggregation::Avg)
            .execute(&engine)
            .unwrap();
        assert_eq!(query.points.len(), 1);
        assert_eq!(query.points[0].value, 20.0);
    }

    #[test]
    fn test_engine_wal_persistence() {
        let dir = tempfile::tempdir().unwrap();
        let wal_path = dir.path().join("wal.log");

        // Write data
        {
            let mut engine = Engine::with_wal(&wal_path).unwrap();
            engine
                .write("cpu", &[("host", "s1")], &[DataPoint::new(1000, 42.0)])
                .unwrap();
            engine
                .write("cpu", &[("host", "s1")], &[DataPoint::new(2000, 50.0)])
                .unwrap();
        }

        // Recover
        let engine = Engine::recover(&wal_path).unwrap();

        let query = QueryBuilder::new("cpu").execute(&engine).unwrap();
        assert_eq!(query.points.len(), 2);
        assert_eq!(query.points[0].value, 42.0);
        assert_eq!(query.points[1].value, 50.0);
    }

    #[test]
    fn test_engine_checkpoint() {
        let dir = tempfile::tempdir().unwrap();
        let wal_path = dir.path().join("wal.log");

        let mut engine = Engine::with_wal(&wal_path).unwrap();
        engine
            .write("cpu", &[("host", "s1")], &[DataPoint::new(1000, 42.0)])
            .unwrap();
        assert!(engine.wal_sequence() > 0);

        engine.checkpoint().unwrap();
        assert_eq!(engine.wal_sequence(), 0);

        // Data should still be queryable
        let query = QueryBuilder::new("cpu").execute(&engine).unwrap();
        assert_eq!(query.points.len(), 1);
    }

    #[test]
    fn test_engine_large_dataset() {
        let mut engine = Engine::new();

        // Write 10000 points with realistic metrics pattern (step changes with plateaus)
        let points: Vec<DataPoint> = (0..10000)
            .map(|i| DataPoint::new(i * 60000, 50.0 + ((i / 10) as f64)))
            .collect();
        engine.write("cpu", &[("host", "s1")], &points).unwrap();

        let query = QueryBuilder::new("cpu").execute(&engine).unwrap();
        assert_eq!(query.points.len(), 10000);

        let stats = engine.stats();
        assert!(
            stats.compression_ratio > 3.0,
            "expected ratio > 3.0, got {}",
            stats.compression_ratio
        );
    }
}
