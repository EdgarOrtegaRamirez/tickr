//! Series identification and data point models.

use std::collections::BTreeMap;
use std::fmt;

/// A single time series data point: (timestamp, value).
#[derive(Clone, Copy, Debug, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct DataPoint {
    pub timestamp: i64,
    pub value: f64,
}

impl DataPoint {
    pub fn new(timestamp: i64, value: f64) -> Self {
        Self { timestamp, value }
    }
}

/// An ordered set of tag key-value pairs that identifies a series within a measurement.
///
/// Uses BTreeMap for deterministic ordering (important for hashing and serialization).
pub type TagSet = BTreeMap<String, String>;

/// A unique identifier for a time series: measurement name + sorted tags.
#[derive(Clone, Debug, PartialEq, Eq, Hash, serde::Serialize, serde::Deserialize)]
pub struct SeriesId {
    pub measurement: String,
    pub tags: TagSet,
}

impl SeriesId {
    pub fn new(measurement: impl Into<String>, tags: TagSet) -> Self {
        Self {
            measurement: measurement.into(),
            tags,
        }
    }

    pub fn without_tags(measurement: impl Into<String>) -> Self {
        Self {
            measurement: measurement.into(),
            tags: TagSet::new(),
        }
    }

    /// Create a SeriesId from a slice of (key, value) tag pairs.
    pub fn from_tags(measurement: impl Into<String>, tags: &[(&str, &str)]) -> Self {
        let mut map = TagSet::new();
        for (k, v) in tags {
            map.insert(k.to_string(), v.to_string());
        }
        Self {
            measurement: measurement.into(),
            tags: map,
        }
    }

    /// Check if this series matches a set of tag filters.
    pub fn matches(&self, filters: &[(String, String)]) -> bool {
        for (key, value) in filters {
            match self.tags.get(key) {
                Some(v) if v == value => {}
                _ => return false,
            }
        }
        true
    }
}

impl fmt::Display for SeriesId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.measurement)?;
        for (k, v) in &self.tags {
            write!(f, ",{}={}", k, v)?;
        }
        Ok(())
    }
}

/// A compact key for hashing and comparing series.
///
/// This is a string representation: "measurement,key1=val1,key2=val2"
#[derive(Clone, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct SeriesKey(String);

impl SeriesKey {
    pub fn from_id(id: &SeriesId) -> Self {
        Self(id.to_string())
    }

    pub fn from_measurement(measurement: &str) -> Self {
        Self(measurement.to_string())
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl fmt::Display for SeriesKey {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.0)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_series_id_display() {
        let id = SeriesId::from_tags("cpu", &[("host", "server1"), ("region", "us-east")]);
        assert_eq!(id.to_string(), "cpu,host=server1,region=us-east");
    }

    #[test]
    fn test_series_id_matching() {
        let id = SeriesId::from_tags("cpu", &[("host", "server1"), ("region", "us-east")]);

        assert!(id.matches(&[("host".to_string(), "server1".to_string())]));
        assert!(id.matches(&[
            ("host".to_string(), "server1".to_string()),
            ("region".to_string(), "us-east".to_string())
        ]));
        assert!(!id.matches(&[("host".to_string(), "server2".to_string())]));
        assert!(id.matches(&[])); // no filters = match all
    }

    #[test]
    fn test_series_key_deterministic() {
        // Same tags in different order should produce same key
        let id1 = SeriesId::from_tags("cpu", &[("host", "s1"), ("region", "us")]);
        let id2 = SeriesId::from_tags("cpu", &[("region", "us"), ("host", "s1")]);
        assert_eq!(SeriesKey::from_id(&id1), SeriesKey::from_id(&id2));
    }

    #[test]
    fn test_data_point() {
        let dp = DataPoint::new(1609459200000, 42.5);
        assert_eq!(dp.timestamp, 1609459200000);
        assert_eq!(dp.value, 42.5);
    }
}
