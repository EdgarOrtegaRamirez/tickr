//! Query builder and execution for time series data.

use crate::aggregation::{downsample, Aggregation};
use crate::engine::Engine;
use crate::series::DataPoint;

/// A tag filter for queries: (key, value) pairs that must match.
pub type TagFilter = (String, String);

/// A builder for constructing time series queries.
///
/// # Example
/// ```rust,no_run
/// use tickr::{Engine, QueryBuilder, Aggregation};
///
/// let mut engine = Engine::new();
/// let result = QueryBuilder::new("cpu")
///     .tag("host", "server1")
///     .time_range(0, 9999999999999)
/// .execute(&engine).unwrap();
/// ```
pub struct QueryBuilder {
    measurement: String,
    tag_filters: Vec<TagFilter>,
    start_time: Option<i64>,
    end_time: Option<i64>,
    aggregation: Option<Aggregation>,
    group_interval: Option<i64>,
    limit: Option<usize>,
    order: Order,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Order {
    Asc,
    Desc,
}

impl QueryBuilder {
    pub fn new(measurement: impl Into<String>) -> Self {
        Self {
            measurement: measurement.into(),
            tag_filters: Vec::new(),
            start_time: None,
            end_time: None,
            aggregation: None,
            group_interval: None,
            limit: None,
            order: Order::Asc,
        }
    }

    /// Add a tag filter (key=value). Multiple filters are ANDed.
    pub fn tag(mut self, key: impl Into<String>, value: impl Into<String>) -> Self {
        self.tag_filters.push((key.into(), value.into()));
        self
    }

    /// Add multiple tag filters.
    pub fn tags(mut self, filters: Vec<TagFilter>) -> Self {
        self.tag_filters.extend(filters);
        self
    }

    /// Set the time range [start, end) in milliseconds since epoch.
    pub fn time_range(mut self, start: i64, end: i64) -> Self {
        self.start_time = Some(start);
        self.end_time = Some(end);
        self
    }

    /// Set the start time (milliseconds since epoch).
    pub fn start(mut self, start: i64) -> Self {
        self.start_time = Some(start);
        self
    }

    /// Set the end time (milliseconds since epoch).
    pub fn end(mut self, end: i64) -> Self {
        self.end_time = Some(end);
        self
    }

    /// Set the aggregation function.
    pub fn aggregate(mut self, agg: Aggregation) -> Self {
        self.aggregation = Some(agg);
        self
    }

    /// Group results into time buckets of `interval_ms` milliseconds.
    pub fn group_by(mut self, interval_ms: i64) -> Self {
        self.group_interval = Some(interval_ms);
        self
    }

    /// Limit the number of results.
    pub fn limit(mut self, n: usize) -> Self {
        self.limit = Some(n);
        self
    }

    /// Set the result ordering.
    pub fn order(mut self, order: Order) -> Self {
        self.order = order;
        self
    }

    /// Execute the query against an engine.
    pub fn execute(&self, engine: &Engine) -> Result<QueryResult, QueryError> {
        engine.execute_query(self)
    }

    // Accessors for the engine
    pub fn measurement(&self) -> &str {
        &self.measurement
    }
    pub fn tag_filters(&self) -> &[TagFilter] {
        &self.tag_filters
    }
    pub fn start_time(&self) -> Option<i64> {
        self.start_time
    }
    pub fn end_time(&self) -> Option<i64> {
        self.end_time
    }
    pub fn aggregation(&self) -> Option<&Aggregation> {
        self.aggregation.as_ref()
    }
    pub fn group_interval(&self) -> Option<i64> {
        self.group_interval
    }
    pub fn get_limit(&self) -> Option<usize> {
        self.limit
    }
    pub fn get_order(&self) -> Order {
        self.order
    }
}

/// Result of a time series query.
#[derive(Debug, Clone, serde::Serialize)]
pub struct QueryResult {
    /// The measurement name queried.
    pub measurement: String,
    /// All data points matching the query (sorted by timestamp).
    pub points: Vec<DataPoint>,
    /// The series that matched the query (tag sets).
    pub series: Vec<String>,
    /// Aggregation applied (if any).
    pub aggregation: Option<String>,
    /// Group interval in ms (if downsampling).
    pub group_interval: Option<i64>,
}

impl QueryResult {
    pub fn point_count(&self) -> usize {
        self.points.len()
    }

    /// Get the minimum value in the results.
    pub fn min_value(&self) -> Option<f64> {
        self.points
            .iter()
            .map(|p| p.value)
            .fold(None, |acc, v| match acc {
                Some(a) => Some(a.min(v)),
                None => Some(v),
            })
    }

    /// Get the maximum value in the results.
    pub fn max_value(&self) -> Option<f64> {
        self.points
            .iter()
            .map(|p| p.value)
            .fold(None, |acc, v| match acc {
                Some(a) => Some(a.max(v)),
                None => Some(v),
            })
    }

    /// Get the time span of the results [min_ts, max_ts].
    pub fn time_span(&self) -> Option<(i64, i64)> {
        if self.points.is_empty() {
            return None;
        }
        let min_ts = self.points.iter().map(|p| p.timestamp).min().unwrap();
        let max_ts = self.points.iter().map(|p| p.timestamp).max().unwrap();
        Some((min_ts, max_ts))
    }
}

/// Apply query transformations (aggregation, downsampling, ordering, limit) to raw points.
pub fn apply_transformations(
    mut points: Vec<DataPoint>,
    aggregation: Option<&Aggregation>,
    group_interval: Option<i64>,
    order: Order,
    limit: Option<usize>,
) -> Vec<DataPoint> {
    // Sort by timestamp
    points.sort_by_key(|p| p.timestamp);

    // Apply downsampling if requested
    if let (Some(agg), Some(interval)) = (aggregation, group_interval) {
        points = downsample(&points, interval, agg);
    } else if let Some(agg) = aggregation {
        // Apply aggregation to entire result set
        if let Some(val) = agg.apply(&points) {
            let ts = points.first().map(|p| p.timestamp).unwrap_or(0);
            points = vec![DataPoint::new(ts, val)];
        }
    }

    // Apply ordering
    if order == Order::Desc {
        points.reverse();
    }

    // Apply limit
    if let Some(n) = limit {
        if n < points.len() {
            points.truncate(n);
        }
    }

    points
}

/// Error type for query execution.
#[derive(Debug, Clone)]
pub enum QueryError {
    MeasurementNotFound(String),
    StorageError(String),
}

impl std::fmt::Display for QueryError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            QueryError::MeasurementNotFound(m) => write!(f, "measurement '{}' not found", m),
            QueryError::StorageError(msg) => write!(f, "storage error: {}", msg),
        }
    }
}

impl std::error::Error for QueryError {}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_query_builder() {
        let qb = QueryBuilder::new("cpu")
            .tag("host", "server1")
            .tag("region", "us-east")
            .time_range(0, 100000)
            .aggregate(Aggregation::Avg)
            .group_by(60000)
            .limit(100)
            .order(Order::Desc);

        assert_eq!(qb.measurement(), "cpu");
        assert_eq!(qb.tag_filters().len(), 2);
        assert_eq!(qb.start_time(), Some(0));
        assert_eq!(qb.end_time(), Some(100000));
        assert_eq!(qb.aggregation(), Some(&Aggregation::Avg));
        assert_eq!(qb.group_interval(), Some(60000));
        assert_eq!(qb.get_limit(), Some(100));
        assert_eq!(qb.get_order(), Order::Desc);
    }

    #[test]
    fn test_apply_transformations_order() {
        let points: Vec<DataPoint> = (0..5).map(|i| DataPoint::new(i * 1000, i as f64)).collect();

        let asc = apply_transformations(points.clone(), None, None, Order::Asc, None);
        assert_eq!(asc[0].timestamp, 0);
        assert_eq!(asc[4].timestamp, 4000);

        let desc = apply_transformations(points, None, None, Order::Desc, None);
        assert_eq!(desc[0].timestamp, 4000);
        assert_eq!(desc[4].timestamp, 0);
    }

    #[test]
    fn test_apply_transformations_limit() {
        let points: Vec<DataPoint> = (0..10)
            .map(|i| DataPoint::new(i * 1000, i as f64))
            .collect();

        let limited = apply_transformations(points, None, None, Order::Asc, Some(3));
        assert_eq!(limited.len(), 3);
        assert_eq!(limited[0].timestamp, 0);
    }

    #[test]
    fn test_apply_transformations_aggregation() {
        let points: Vec<DataPoint> = (0..5)
            .map(|i| DataPoint::new(i * 1000, (i + 1) as f64))
            .collect();

        let result = apply_transformations(points, Some(&Aggregation::Sum), None, Order::Asc, None);
        assert_eq!(result.len(), 1);
        assert_eq!(result[0].value, 15.0); // 1+2+3+4+5
    }

    #[test]
    fn test_apply_transformations_downsample() {
        let points: Vec<DataPoint> = (0..10)
            .map(|i| DataPoint::new(i * 1000, i as f64))
            .collect();

        let result = apply_transformations(
            points,
            Some(&Aggregation::Avg),
            Some(5000),
            Order::Asc,
            None,
        );
        assert_eq!(result.len(), 2);
        assert_eq!(result[0].value, 2.0);
        assert_eq!(result[1].value, 7.0);
    }
}
