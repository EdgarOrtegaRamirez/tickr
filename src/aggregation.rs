//! Aggregation functions for time series data.

use crate::series::DataPoint;

/// Aggregation function type.
#[derive(Clone, Copy, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub enum Aggregation {
    Sum,
    Avg,
    Min,
    Max,
    Count,
    First,
    Last,
    StdDev,
    Percentile(u8),
}

impl Aggregation {
    /// Apply the aggregation to a slice of data points.
    pub fn apply(&self, points: &[DataPoint]) -> Option<f64> {
        if points.is_empty() {
            return None;
        }

        match self {
            Aggregation::Sum => Some(points.iter().map(|p| p.value).sum()),
            Aggregation::Avg => {
                Some(points.iter().map(|p| p.value).sum::<f64>() / points.len() as f64)
            }
            Aggregation::Min => points
                .iter()
                .map(|p| p.value)
                .fold(None, |acc, v| match acc {
                    Some(a) => Some(a.min(v)),
                    None => Some(v),
                }),
            Aggregation::Max => points
                .iter()
                .map(|p| p.value)
                .fold(None, |acc, v| match acc {
                    Some(a) => Some(a.max(v)),
                    None => Some(v),
                }),
            Aggregation::Count => Some(points.len() as f64),
            Aggregation::First => Some(points[0].value),
            Aggregation::Last => Some(points[points.len() - 1].value),
            Aggregation::StdDev => {
                let n = points.len() as f64;
                let mean = points.iter().map(|p| p.value).sum::<f64>() / n;
                let variance = points.iter().map(|p| (p.value - mean).powi(2)).sum::<f64>() / n;
                Some(variance.sqrt())
            }
            Aggregation::Percentile(p) => {
                let p = (*p as f64).clamp(0.0, 100.0);
                let mut sorted: Vec<f64> = points.iter().map(|p| p.value).collect();
                sorted.sort_by(|a, b| a.partial_cmp(b).unwrap_or(std::cmp::Ordering::Equal));
                let idx = ((p / 100.0) * (sorted.len() as f64 - 1.0)).round() as usize;
                let idx = idx.min(sorted.len() - 1);
                Some(sorted[idx])
            }
        }
    }

    /// Get the name of this aggregation for display.
    pub fn name(&self) -> String {
        match self {
            Aggregation::Sum => "sum".to_string(),
            Aggregation::Avg => "avg".to_string(),
            Aggregation::Min => "min".to_string(),
            Aggregation::Max => "max".to_string(),
            Aggregation::Count => "count".to_string(),
            Aggregation::First => "first".to_string(),
            Aggregation::Last => "last".to_string(),
            Aggregation::StdDev => "stddev".to_string(),
            Aggregation::Percentile(p) => format!("p{}", p),
        }
    }

    /// Parse an aggregation from a string.
    pub fn parse(s: &str) -> Result<Self, String> {
        let s = s.to_lowercase();
        match s.as_str() {
            "sum" => Ok(Aggregation::Sum),
            "avg" | "mean" => Ok(Aggregation::Avg),
            "min" => Ok(Aggregation::Min),
            "max" => Ok(Aggregation::Max),
            "count" => Ok(Aggregation::Count),
            "first" => Ok(Aggregation::First),
            "last" => Ok(Aggregation::Last),
            "stddev" | "std" => Ok(Aggregation::StdDev),
            s if s.starts_with('p') && s[1..].chars().all(|c| c.is_ascii_digit()) => {
                let p: u8 = s[1..].parse().map_err(|_| "invalid percentile")?;
                if p > 100 {
                    return Err("percentile must be 0-100".to_string());
                }
                Ok(Aggregation::Percentile(p))
            }
            _ => Err(format!("unknown aggregation: {}", s)),
        }
    }
}

/// Downsample a series of data points into time buckets.
///
/// Each bucket covers `[bucket_start, bucket_start + interval)` and the
/// aggregation function is applied to all points within that bucket.
/// The result contains one data point per bucket with the bucket start
/// timestamp and the aggregated value.
pub fn downsample(points: &[DataPoint], interval_ms: i64, agg: &Aggregation) -> Vec<DataPoint> {
    if points.is_empty() || interval_ms <= 0 {
        return Vec::new();
    }

    let mut result = Vec::new();
    let mut bucket_start = points[0].timestamp;
    let mut bucket_end = bucket_start + interval_ms;
    let mut current_bucket: Vec<DataPoint> = Vec::new();

    for point in points {
        if point.timestamp >= bucket_end {
            // Flush current bucket
            if let Some(val) = agg.apply(&current_bucket) {
                result.push(DataPoint::new(bucket_start, val));
            }
            // Advance to the correct bucket
            while point.timestamp >= bucket_end {
                bucket_start = bucket_end;
                bucket_end = bucket_start + interval_ms;
            }
            current_bucket.clear();
        }
        current_bucket.push(*point);
    }

    // Flush last bucket
    if let Some(val) = agg.apply(&current_bucket) {
        result.push(DataPoint::new(bucket_start, val));
    }

    result
}

#[cfg(test)]
mod tests {
    use super::*;

    fn make_points(values: &[f64]) -> Vec<DataPoint> {
        values
            .iter()
            .enumerate()
            .map(|(i, &v)| DataPoint::new(i as i64 * 1000, v))
            .collect()
    }

    #[test]
    fn test_sum() {
        let points = make_points(&[1.0, 2.0, 3.0, 4.0, 5.0]);
        assert_eq!(Aggregation::Sum.apply(&points), Some(15.0));
    }

    #[test]
    fn test_avg() {
        let points = make_points(&[1.0, 2.0, 3.0, 4.0, 5.0]);
        assert_eq!(Aggregation::Avg.apply(&points), Some(3.0));
    }

    #[test]
    fn test_min_max() {
        let points = make_points(&[3.0, 1.0, 4.0, 1.0, 5.0]);
        assert_eq!(Aggregation::Min.apply(&points), Some(1.0));
        assert_eq!(Aggregation::Max.apply(&points), Some(5.0));
    }

    #[test]
    fn test_count() {
        let points = make_points(&[1.0, 2.0, 3.0]);
        assert_eq!(Aggregation::Count.apply(&points), Some(3.0));
    }

    #[test]
    fn test_first_last() {
        let points = make_points(&[10.0, 20.0, 30.0]);
        assert_eq!(Aggregation::First.apply(&points), Some(10.0));
        assert_eq!(Aggregation::Last.apply(&points), Some(30.0));
    }

    #[test]
    fn test_stddev() {
        let points = make_points(&[2.0, 4.0, 4.0, 4.0, 5.0, 5.0, 7.0, 9.0]);
        let result = Aggregation::StdDev.apply(&points).unwrap();
        assert!(
            (result - 2.0).abs() < 0.001,
            "expected ~2.0, got {}",
            result
        );
    }

    #[test]
    fn test_percentile() {
        let points = make_points(&[1.0, 2.0, 3.0, 4.0, 5.0, 6.0, 7.0, 8.0, 9.0, 10.0]);
        assert_eq!(Aggregation::Percentile(50).apply(&points), Some(6.0));
        assert_eq!(Aggregation::Percentile(0).apply(&points), Some(1.0));
        assert_eq!(Aggregation::Percentile(100).apply(&points), Some(10.0));
    }

    #[test]
    fn test_empty() {
        let points: Vec<DataPoint> = vec![];
        assert_eq!(Aggregation::Sum.apply(&points), None);
        assert_eq!(Aggregation::Avg.apply(&points), None);
    }

    #[test]
    fn test_parse() {
        assert_eq!(Aggregation::parse("sum").unwrap(), Aggregation::Sum);
        assert_eq!(Aggregation::parse("avg").unwrap(), Aggregation::Avg);
        assert_eq!(
            Aggregation::parse("p95").unwrap(),
            Aggregation::Percentile(95)
        );
        assert!(Aggregation::parse("unknown").is_err());
        assert!(Aggregation::parse("p101").is_err());
    }

    #[test]
    fn test_downsample() {
        let points: Vec<DataPoint> = (0..10)
            .map(|i| DataPoint::new(i * 1000, i as f64))
            .collect();

        // 5-second buckets, avg
        let result = downsample(&points, 5000, &Aggregation::Avg);
        assert_eq!(result.len(), 2);
        assert_eq!(result[0].timestamp, 0);
        assert_eq!(result[0].value, 2.0); // avg of 0,1,2,3,4
        assert_eq!(result[1].timestamp, 5000);
        assert_eq!(result[1].value, 7.0); // avg of 5,6,7,8,9
    }

    #[test]
    fn test_downsample_sum() {
        let points: Vec<DataPoint> = (0..6)
            .map(|i| DataPoint::new(i * 1000, i as f64 + 1.0))
            .collect();

        let result = downsample(&points, 2000, &Aggregation::Sum);
        assert_eq!(result.len(), 3);
        assert_eq!(result[0].value, 3.0); // 1+2
        assert_eq!(result[1].value, 7.0); // 3+4
        assert_eq!(result[2].value, 11.0); // 5+6
    }

    #[test]
    fn test_downsample_empty() {
        let points: Vec<DataPoint> = vec![];
        let result = downsample(&points, 1000, &Aggregation::Avg);
        assert!(result.is_empty());
    }

    #[test]
    fn test_downsample_single_bucket() {
        let points = make_points(&[1.0, 2.0, 3.0]);
        let result = downsample(&points, 10000, &Aggregation::Sum);
        assert_eq!(result.len(), 1);
        assert_eq!(result[0].value, 6.0);
    }
}
