//! Write-Ahead Log (WAL) for crash recovery.
//!
//! The WAL records all write operations before they are applied to the in-memory
//! storage. On restart, the WAL is replayed to restore the engine state.
//!
//! Format: sequence of WAL entries, each with a 4-byte length prefix and JSON body.

use crate::series::DataPoint;
use std::collections::BTreeMap;
use std::fs::{self, File, OpenOptions};
use std::io::{self, BufRead, BufReader, Write};
use std::path::{Path, PathBuf};

/// A single WAL entry representing a write operation.
#[derive(Clone, Debug, serde::Serialize, serde::Deserialize)]
pub struct WalEntry {
    pub measurement: String,
    pub tags: BTreeMap<String, String>,
    pub points: Vec<DataPoint>,
    pub timestamp: u64,
}

impl WalEntry {
    pub fn new(
        measurement: impl Into<String>,
        tags: BTreeMap<String, String>,
        points: Vec<DataPoint>,
    ) -> Self {
        Self {
            measurement: measurement.into(),
            tags,
            points,
            timestamp: current_unix_millis(),
        }
    }
}

/// Write-Ahead Log for durable storage.
pub struct Wal {
    path: PathBuf,
    file: Option<File>,
    seq: u64,
}

impl Wal {
    /// Create a new WAL at the given path.
    /// If the file exists, it will be opened for appending.
    pub fn open(path: impl AsRef<Path>) -> io::Result<Self> {
        let path = path.as_ref().to_path_buf();

        // Ensure parent directory exists
        if let Some(parent) = path.parent() {
            fs::create_dir_all(parent)?;
        }

        let file = OpenOptions::new()
            .create(true)
            .append(true)
            .read(true)
            .open(&path)?;

        // Count existing entries for sequence number
        let seq = count_lines(&path)?;

        Ok(Self {
            path,
            file: Some(file),
            seq,
        })
    }

    /// Create an in-memory WAL (no persistence).
    pub fn in_memory() -> Self {
        Self {
            path: PathBuf::new(),
            file: None,
            seq: 0,
        }
    }

    /// Append a WAL entry.
    pub fn append(&mut self, entry: &WalEntry) -> io::Result<u64> {
        self.seq += 1;
        let line = serde_json::to_string(entry)
            .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?;

        if let Some(ref mut file) = self.file {
            writeln!(file, "{}", line)?;
            file.flush()?;
        }

        Ok(self.seq)
    }

    /// Read all entries from the WAL (for replay).
    pub fn read_all(&self) -> io::Result<Vec<WalEntry>> {
        if self.path.as_os_str().is_empty() {
            return Ok(Vec::new());
        }

        let file = File::open(&self.path)?;
        let reader = BufReader::new(file);
        let mut entries = Vec::new();

        for line in reader.lines() {
            let line = line?;
            if line.is_empty() {
                continue;
            }
            let entry: WalEntry = serde_json::from_str(&line)
                .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?;
            entries.push(entry);
        }

        Ok(entries)
    }

    /// Truncate the WAL (after a snapshot or checkpoint).
    pub fn truncate(&mut self) -> io::Result<()> {
        if self.path.as_os_str().is_empty() {
            self.seq = 0;
            return Ok(());
        }

        // Close current file
        self.file = None;

        // Truncate the file
        OpenOptions::new()
            .write(true)
            .truncate(true)
            .create(true)
            .open(&self.path)?;

        // Reopen for appending
        self.file = Some(
            OpenOptions::new()
                .create(true)
                .append(true)
                .open(&self.path)?,
        );

        self.seq = 0;
        Ok(())
    }

    /// Get the current sequence number.
    pub fn sequence(&self) -> u64 {
        self.seq
    }

    /// Get the WAL file path.
    pub fn path(&self) -> &Path {
        &self.path
    }

    /// Get the WAL file size in bytes.
    pub fn file_size(&self) -> io::Result<u64> {
        if self.path.as_os_str().is_empty() {
            return Ok(0);
        }
        Ok(fs::metadata(&self.path)?.len())
    }
}

fn count_lines(path: &Path) -> io::Result<u64> {
    if !path.exists() {
        return Ok(0);
    }
    let file = File::open(path)?;
    let reader = BufReader::new(file);
    Ok(reader.lines().map_while(Result::ok).count() as u64)
}

/// Get the current Unix timestamp in milliseconds.
pub fn current_unix_millis() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or(0)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_wal_in_memory() {
        let mut wal = Wal::in_memory();
        let mut tags = BTreeMap::new();
        tags.insert("host".to_string(), "server1".to_string());

        let entry = WalEntry::new("cpu", tags, vec![DataPoint::new(1000, 42.0)]);
        let seq = wal.append(&entry).unwrap();
        assert_eq!(seq, 1);

        // In-memory WAL has no file to read back
        let entries = wal.read_all().unwrap();
        assert!(entries.is_empty());
    }

    #[test]
    fn test_wal_persistence() {
        let dir = tempfile::tempdir().unwrap();
        let wal_path = dir.path().join("wal.log");

        let mut wal = Wal::open(&wal_path).unwrap();
        let mut tags = BTreeMap::new();
        tags.insert("host".to_string(), "server1".to_string());

        let entry1 = WalEntry::new("cpu", tags.clone(), vec![DataPoint::new(1000, 42.0)]);
        wal.append(&entry1).unwrap();

        let entry2 = WalEntry::new("mem", tags, vec![DataPoint::new(2000, 80.0)]);
        wal.append(&entry2).unwrap();

        // Read back
        let entries = wal.read_all().unwrap();
        assert_eq!(entries.len(), 2);
        assert_eq!(entries[0].measurement, "cpu");
        assert_eq!(entries[0].points[0].value, 42.0);
        assert_eq!(entries[1].measurement, "mem");
        assert_eq!(entries[1].points[0].value, 80.0);
    }

    #[test]
    fn test_wal_truncate() {
        let dir = tempfile::tempdir().unwrap();
        let wal_path = dir.path().join("wal.log");

        let mut wal = Wal::open(&wal_path).unwrap();
        let mut tags = BTreeMap::new();
        tags.insert("host".to_string(), "s1".to_string());
        let entry = WalEntry::new("cpu", tags, vec![DataPoint::new(1000, 42.0)]);
        wal.append(&entry).unwrap();
        assert_eq!(wal.sequence(), 1);

        wal.truncate().unwrap();
        assert_eq!(wal.sequence(), 0);

        let entries = wal.read_all().unwrap();
        assert!(entries.is_empty());
    }

    #[test]
    fn test_wal_append_after_truncate() {
        let dir = tempfile::tempdir().unwrap();
        let wal_path = dir.path().join("wal.log");

        let mut wal = Wal::open(&wal_path).unwrap();
        let mut tags = BTreeMap::new();
        tags.insert("host".to_string(), "s1".to_string());

        wal.append(&WalEntry::new(
            "cpu",
            tags.clone(),
            vec![DataPoint::new(1000, 1.0)],
        ))
        .unwrap();
        wal.truncate().unwrap();
        wal.append(&WalEntry::new("cpu", tags, vec![DataPoint::new(2000, 2.0)]))
            .unwrap();

        let entries = wal.read_all().unwrap();
        assert_eq!(entries.len(), 1);
        assert_eq!(entries[0].points[0].timestamp, 2000);
    }
}
