//! Gorilla compression codec for time series data.
//!
//! Implements the compression algorithm from Facebook's "Gorilla: A Fast,
//! Scalable, In-Memory Time Series Database" paper (VLDB 2015).
//!
//! Two compression schemes:
//! - **Timestamps**: Delta-of-delta encoding
//! - **Float values**: XOR encoding with leading/trailing zero optimization
//!
//! Typical compression ratios: 10-15x for timestamps, 8-12x for float values
//! compared to storing raw 64-bit values.

use std::io::{self, Read, Write};

// ============================================================================
// Bit Reader / Writer
// ============================================================================

/// A bit-level writer that packs bits into bytes (big-endian bit order).
pub struct BitWriter {
    buffer: Vec<u8>,
    current_byte: u64,
    bits_used: u8,
}

impl Default for BitWriter {
    fn default() -> Self {
        Self::new()
    }
}

impl BitWriter {
    pub fn new() -> Self {
        Self {
            buffer: Vec::new(),
            current_byte: 0,
            bits_used: 0,
        }
    }

    pub fn with_capacity(capacity: usize) -> Self {
        Self {
            buffer: Vec::with_capacity(capacity),
            current_byte: 0,
            bits_used: 0,
        }
    }

    /// Write `nbits` bits from `value` (MSB first).
    pub fn write_bits(&mut self, value: u64, nbits: u8) {
        for i in (0..nbits).rev() {
            let bit = (value >> i) & 1;
            self.current_byte = (self.current_byte << 1) | bit;
            self.bits_used += 1;
            if self.bits_used == 8 {
                self.buffer.push(self.current_byte as u8);
                self.current_byte = 0;
                self.bits_used = 0;
            }
        }
    }

    /// Write a single bit.
    pub fn write_bit(&mut self, bit: bool) {
        self.current_byte = (self.current_byte << 1) | (bit as u64);
        self.bits_used += 1;
        if self.bits_used == 8 {
            self.buffer.push(self.current_byte as u8);
            self.current_byte = 0;
            self.bits_used = 0;
        }
    }

    /// Flush remaining bits, padding with zeros.
    pub fn flush(&mut self) {
        if self.bits_used > 0 {
            self.current_byte <<= 8 - self.bits_used;
            self.buffer.push(self.current_byte as u8);
            self.current_byte = 0;
            self.bits_used = 0;
        }
    }

    pub fn into_bytes(mut self) -> Vec<u8> {
        self.flush();
        self.buffer
    }

    pub fn len(&self) -> usize {
        self.buffer.len() + if self.bits_used > 0 { 1 } else { 0 }
    }

    pub fn is_empty(&self) -> bool {
        self.buffer.is_empty() && self.bits_used == 0
    }
}

/// A bit-level reader that unpacks bits from bytes (big-endian bit order).
pub struct BitReader<'a> {
    data: &'a [u8],
    byte_pos: usize,
    bit_pos: u8,
}

impl<'a> BitReader<'a> {
    pub fn new(data: &'a [u8]) -> Self {
        Self {
            data,
            byte_pos: 0,
            bit_pos: 0,
        }
    }

    /// Read `nbits` bits and return as u64 (MSB first).
    pub fn read_bits(&mut self, nbits: u8) -> io::Result<u64> {
        let mut result: u64 = 0;
        for _ in 0..nbits {
            if self.byte_pos >= self.data.len() {
                return Err(io::Error::new(
                    io::ErrorKind::UnexpectedEof,
                    "bit stream ended unexpectedly",
                ));
            }
            let bit = (self.data[self.byte_pos] >> (7 - self.bit_pos)) & 1;
            result = (result << 1) | (bit as u64);
            self.bit_pos += 1;
            if self.bit_pos == 8 {
                self.bit_pos = 0;
                self.byte_pos += 1;
            }
        }
        Ok(result)
    }

    /// Read a single bit.
    pub fn read_bit(&mut self) -> io::Result<bool> {
        if self.byte_pos >= self.data.len() {
            return Err(io::Error::new(
                io::ErrorKind::UnexpectedEof,
                "bit stream ended unexpectedly",
            ));
        }
        let bit = (self.data[self.byte_pos] >> (7 - self.bit_pos)) & 1;
        self.bit_pos += 1;
        if self.bit_pos == 8 {
            self.bit_pos = 0;
            self.byte_pos += 1;
        }
        Ok(bit == 1)
    }

    pub fn at_end(&self) -> bool {
        self.byte_pos >= self.data.len()
    }

    pub fn remaining_bits(&self) -> usize {
        let total_bits = self.data.len() * 8;
        let consumed = self.byte_pos * 8 + self.bit_pos as usize;
        total_bits.saturating_sub(consumed)
    }
}

// ============================================================================
// Timestamp Compression (Delta-of-Delta)
// ============================================================================

/// Compresses a sequence of timestamps using delta-of-delta encoding.
///
/// The delta-of-delta is the second derivative of the timestamp sequence.
/// When timestamps are evenly spaced (common in metrics), the delta-of-delta
/// is zero and can be encoded in a single bit.
///
/// Encoding scheme:
/// - First timestamp: raw 64 bits
/// - Second timestamp: 48-bit signed delta (handles up to ±140 trillion ms)
/// - Subsequent: delta-of-delta with prefix encoding:
///   - dod == 0:                    single bit `0`
///   - -63 <= dod <= 64:            `10` + 7 bits
///   - -255 <= dod <= 256:          `110` + 9 bits
///   - -2047 <= dod <= 2048:        `1110` + 12 bits
///   - else:                        `1111` + 32 bits
pub fn compress_timestamps(timestamps: &[i64]) -> Vec<u8> {
    let mut writer = BitWriter::with_capacity(timestamps.len() * 4);

    match timestamps.len() {
        0 => return writer.into_bytes(),
        1 => {
            // Store single timestamp as raw 64 bits
            writer.write_bits(timestamps[0] as u64, 64);
            return writer.into_bytes();
        }
        _ => {}
    }

    // First timestamp: raw 64 bits
    writer.write_bits(timestamps[0] as u64, 64);

    // Second timestamp: 48-bit signed delta
    let delta1 = timestamps[1] - timestamps[0];
    let abs_delta1 = delta1.unsigned_abs();
    let sign_bit = if delta1 < 0 { 1u64 } else { 0u64 };
    writer.write_bit(sign_bit == 1);
    writer.write_bits(abs_delta1, 48);

    // Subsequent: delta-of-delta
    let mut prev_delta = delta1;
    for i in 2..timestamps.len() {
        let delta = timestamps[i] - timestamps[i - 1];
        let dod = delta - prev_delta;

        if dod == 0 {
            writer.write_bit(false);
        } else if (-63..=64).contains(&dod) {
            writer.write_bit(true);
            writer.write_bit(false);
            writer.write_bits((dod + 64) as u64, 7);
        } else if (-255..=256).contains(&dod) {
            writer.write_bit(true);
            writer.write_bit(true);
            writer.write_bit(false);
            writer.write_bits((dod + 256) as u64, 9);
        } else if (-2047..=2048).contains(&dod) {
            writer.write_bit(true);
            writer.write_bit(true);
            writer.write_bit(true);
            writer.write_bit(false);
            writer.write_bits((dod + 2048) as u64, 12);
        } else {
            writer.write_bit(true);
            writer.write_bit(true);
            writer.write_bit(true);
            writer.write_bit(true);
            writer.write_bits(dod as u32 as u64, 32);
        }
        prev_delta = delta;
    }

    writer.into_bytes()
}

/// Decompresses timestamps from a Gorilla-compressed byte stream.
///
/// Returns the decoded timestamps. The `count` parameter specifies how many
/// timestamps to decode.
pub fn decompress_timestamps(data: &[u8], count: usize) -> io::Result<Vec<i64>> {
    if count == 0 {
        return Ok(Vec::new());
    }

    let mut reader = BitReader::new(data);
    let mut result = Vec::with_capacity(count);

    // First timestamp: raw 64 bits
    let first = reader.read_bits(64)? as i64;
    result.push(first);

    if count == 1 {
        return Ok(result);
    }

    // Second timestamp: 48-bit signed delta
    let sign = reader.read_bit()?;
    let abs_delta1 = reader.read_bits(48)? as i64;
    let delta1 = if sign { -abs_delta1 } else { abs_delta1 };
    let mut prev_delta = delta1;
    result.push(first + delta1);

    // Remaining timestamps: delta-of-delta encoding
    for _ in 2..count {
        let bit = reader.read_bit()?;
        if !bit {
            // dod == 0, same delta
            let ts = result.last().unwrap() + prev_delta;
            result.push(ts);
        } else {
            let bit2 = reader.read_bit()?;
            if !bit2 {
                // '10' prefix: 7-bit dod
                let dod = reader.read_bits(7)? as i64;
                let dod = dod - 64;
                let delta = prev_delta + dod;
                result.push(result.last().unwrap() + delta);
                prev_delta = delta;
            } else {
                let bit3 = reader.read_bit()?;
                if !bit3 {
                    // '110' prefix: 9-bit dod
                    let dod = reader.read_bits(9)? as i64;
                    let dod = dod - 256;
                    let delta = prev_delta + dod;
                    result.push(result.last().unwrap() + delta);
                    prev_delta = delta;
                } else {
                    let bit4 = reader.read_bit()?;
                    if !bit4 {
                        // '1110' prefix: 12-bit dod
                        let dod = reader.read_bits(12)? as i64;
                        let dod = dod - 2048;
                        let delta = prev_delta + dod;
                        result.push(result.last().unwrap() + delta);
                        prev_delta = delta;
                    } else {
                        // '1111' prefix: 32-bit dod
                        let dod = reader.read_bits(32)? as u32 as i32 as i64;
                        let delta = prev_delta + dod;
                        result.push(result.last().unwrap() + delta);
                        prev_delta = delta;
                    }
                }
            }
        }
    }

    Ok(result)
}

// ============================================================================
// Float Value Compression (XOR Encoding)
// ============================================================================

/// Compresses a sequence of f64 values using XOR encoding.
///
/// Each value is XORed with the previous value. If the XOR is zero (value
/// unchanged), a single `0` bit is written. Otherwise, the leading and
/// trailing zero counts are used to minimize the number of bits stored.
///
/// For the first value, the raw 64-bit IEEE 754 representation is stored.
/// For subsequent values, if the leading/trailing zero counts fall within
/// the range of the previous non-zero XOR, only the meaningful bits are
/// stored (no leading/trailing count). Otherwise, a `1` prefix is followed
/// by 5-bit leading zero count, 6-bit meaningful bit length, and the bits.
///
/// Encoding scheme (per value after the first):
/// - `0`           — XOR is zero (value unchanged)
/// - `10` + bits   — Reuse previous leading/trailing; write meaningful bits only
/// - `11` + 5+6+bits — New range: 5-bit leading, 6-bit meaningful length, bits
pub fn compress_values(values: &[f64]) -> Vec<u8> {
    let mut writer = BitWriter::with_capacity(values.len() * 4);

    if values.is_empty() {
        return writer.into_bytes();
    }

    // First value: raw 64 bits
    writer.write_bits(values[0].to_bits(), 64);

    let mut prev_bits = values[0].to_bits();
    // Initialize to impossible values to force first non-zero XOR to use new-range encoding
    let mut prev_leading: u8 = 65;
    let mut prev_trailing: u8 = 0;

    for &val in values.iter().skip(1) {
        let cur_bits = val.to_bits();
        let xor = cur_bits ^ prev_bits;

        if xor == 0 {
            // Value unchanged: single 0 bit
            writer.write_bit(false);
        } else {
            let leading = xor.leading_zeros() as u8;
            let trailing = xor.trailing_zeros() as u8;

            if leading >= prev_leading && trailing >= prev_trailing {
                // Reuse previous leading/trailing range — only write meaningful bits
                writer.write_bit(true);
                writer.write_bit(false);
                let meaningful = 64 - prev_leading as u32 - prev_trailing as u32;
                let shifted = xor >> prev_trailing;
                writer.write_bits(shifted, meaningful as u8);
            } else {
                // New range: write leading count, meaningful length, and bits
                writer.write_bit(true);
                writer.write_bit(true);
                let leading_enc = leading.min(31);
                let meaningful = 64 - leading_enc as u32 - trailing as u32;
                // Store meaningful as 6 bits; 64 wraps to 0 (interpreted as 64 on read)
                let meaningful_stored = if meaningful == 64 {
                    0u64
                } else {
                    meaningful as u64
                };
                writer.write_bits(leading_enc as u64, 5);
                writer.write_bits(meaningful_stored, 6);
                let shifted = xor >> trailing;
                writer.write_bits(shifted, meaningful as u8);
                prev_leading = leading_enc;
                prev_trailing = trailing;
            }
        }
        prev_bits = cur_bits;
    }

    writer.into_bytes()
}

/// Decompresses f64 values from a Gorilla XOR-compressed byte stream.
pub fn decompress_values(data: &[u8], count: usize) -> io::Result<Vec<f64>> {
    if count == 0 {
        return Ok(Vec::new());
    }

    let mut reader = BitReader::new(data);
    let mut result = Vec::with_capacity(count);

    // First value: raw 64 bits
    let first_bits = reader.read_bits(64)?;
    result.push(f64::from_bits(first_bits));

    let mut prev_bits = first_bits;
    let mut prev_leading: u8 = 65;
    let mut prev_trailing: u8 = 0;

    for _ in 1..count {
        let bit = reader.read_bit()?;
        if !bit {
            // Value unchanged
            result.push(f64::from_bits(prev_bits));
        } else {
            let bit2 = reader.read_bit()?;
            if !bit2 {
                // '10' prefix: reuse previous leading/trailing
                let meaningful = 64 - prev_leading as u32 - prev_trailing as u32;
                let meaningful_bits = reader.read_bits(meaningful as u8)?;
                let xor = meaningful_bits << prev_trailing;
                let new_bits = prev_bits ^ xor;
                result.push(f64::from_bits(new_bits));
                prev_bits = new_bits;
            } else {
                // '11' prefix: new range with leading/trailing
                let leading = reader.read_bits(5)? as u8;
                let meaningful_raw = reader.read_bits(6)? as u32;
                let meaningful = if meaningful_raw == 0 {
                    64
                } else {
                    meaningful_raw
                };
                let trailing = 64 - leading as u32 - meaningful;
                let meaningful_bits = reader.read_bits(meaningful as u8)?;
                let xor = meaningful_bits << trailing;
                let new_bits = prev_bits ^ xor;
                result.push(f64::from_bits(new_bits));
                prev_bits = new_bits;
                prev_leading = leading;
                prev_trailing = trailing as u8;
            }
        }
    }

    Ok(result)
}

// ============================================================================
// Combined Compression (Timestamps + Values)
// ============================================================================

/// A compressed block of time series data points.
///
/// Stores timestamps and values in separate compressed streams for
/// efficient independent access.
#[derive(serde::Serialize, serde::Deserialize, Clone)]
pub struct CompressedBlock {
    pub count: usize,
    pub ts_data: Vec<u8>,
    pub val_data: Vec<u8>,
}

impl CompressedBlock {
    pub fn new() -> Self {
        Self {
            count: 0,
            ts_data: Vec::new(),
            val_data: Vec::new(),
        }
    }

    /// Compress a sequence of (timestamp, value) pairs into a single block.
    pub fn from_points(points: &[(i64, f64)]) -> Self {
        let timestamps: Vec<i64> = points.iter().map(|(t, _)| *t).collect();
        let values: Vec<f64> = points.iter().map(|(_, v)| *v).collect();

        Self {
            count: points.len(),
            ts_data: compress_timestamps(&timestamps),
            val_data: compress_values(&values),
        }
    }

    /// Decompress the block back into (timestamp, value) pairs.
    pub fn to_points(&self) -> io::Result<Vec<(i64, f64)>> {
        let timestamps = decompress_timestamps(&self.ts_data, self.count)?;
        let values = decompress_values(&self.val_data, self.count)?;
        Ok(timestamps.into_iter().zip(values).collect())
    }

    /// Compressed size in bytes.
    pub fn compressed_size(&self) -> usize {
        self.ts_data.len() + self.val_data.len()
    }

    /// Uncompressed size in bytes (count * 16 bytes per point).
    pub fn uncompressed_size(&self) -> usize {
        self.count * 16
    }

    /// Compression ratio (uncompressed / compressed).
    pub fn compression_ratio(&self) -> f64 {
        if self.compressed_size() == 0 {
            return 0.0;
        }
        self.uncompressed_size() as f64 / self.compressed_size() as f64
    }
}

impl Default for CompressedBlock {
    fn default() -> Self {
        Self::new()
    }
}

// ============================================================================
// I/O Helpers
// ============================================================================

/// Write a compressed block to a writer.
pub fn write_block<W: Write>(writer: &mut W, block: &CompressedBlock) -> io::Result<()> {
    // Format: [count:u32][ts_len:u32][ts_data][val_len:u32][val_data]
    writer.write_all(&(block.count as u32).to_le_bytes())?;
    writer.write_all(&(block.ts_data.len() as u32).to_le_bytes())?;
    writer.write_all(&block.ts_data)?;
    writer.write_all(&(block.val_data.len() as u32).to_le_bytes())?;
    writer.write_all(&block.val_data)?;
    Ok(())
}

/// Read a compressed block from a reader.
pub fn read_block<R: Read>(reader: &mut R) -> io::Result<CompressedBlock> {
    let mut buf4 = [0u8; 4];

    reader.read_exact(&mut buf4)?;
    let count = u32::from_le_bytes(buf4) as usize;

    reader.read_exact(&mut buf4)?;
    let ts_len = u32::from_le_bytes(buf4) as usize;
    let mut ts_data = vec![0u8; ts_len];
    reader.read_exact(&mut ts_data)?;

    reader.read_exact(&mut buf4)?;
    let val_len = u32::from_le_bytes(buf4) as usize;
    let mut val_data = vec![0u8; val_len];
    reader.read_exact(&mut val_data)?;

    Ok(CompressedBlock {
        count,
        ts_data,
        val_data,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_bit_writer_reader_roundtrip() {
        let mut writer = BitWriter::new();
        writer.write_bits(0b1010_1010, 8);
        writer.write_bits(0b1100, 4);
        writer.write_bit(true);
        writer.write_bit(false);
        let data = writer.into_bytes();

        let mut reader = BitReader::new(&data);
        assert_eq!(reader.read_bits(8).unwrap(), 0b1010_1010);
        assert_eq!(reader.read_bits(4).unwrap(), 0b1100);
        assert_eq!(reader.read_bit().unwrap(), true);
        assert_eq!(reader.read_bit().unwrap(), false);
    }

    #[test]
    fn test_bit_writer_single_bits() {
        let mut writer = BitWriter::new();
        for i in 0..16 {
            writer.write_bit(i % 2 == 0);
        }
        let data = writer.into_bytes();
        assert_eq!(data.len(), 2);
        assert_eq!(data[0], 0b1010_1010);
        assert_eq!(data[1], 0b1010_1010);
    }

    #[test]
    fn test_timestamp_compression_empty() {
        let data = compress_timestamps(&[]);
        assert!(data.is_empty());
        let result = decompress_timestamps(&data, 0).unwrap();
        assert!(result.is_empty());
    }

    #[test]
    fn test_timestamp_compression_single() {
        let ts = vec![1000i64];
        let data = compress_timestamps(&ts);
        let result = decompress_timestamps(&data, 1).unwrap();
        assert_eq!(result, ts);
    }

    #[test]
    fn test_timestamp_compression_regular() {
        // Evenly spaced timestamps (common in metrics) — should compress very well
        let ts: Vec<i64> = (0..100).map(|i| 1000 + i * 60).collect();
        let data = compress_timestamps(&ts);
        let result = decompress_timestamps(&data, ts.len()).unwrap();
        assert_eq!(result, ts);

        // Should compress to much less than raw (100 * 8 = 800 bytes)
        let raw_size = ts.len() * 8;
        let compressed_size = data.len();
        assert!(
            compressed_size < raw_size / 2,
            "expected < {}, got {}",
            raw_size / 2,
            compressed_size
        );
    }

    #[test]
    fn test_timestamp_compression_irregular() {
        let ts = vec![1000, 1065, 1100, 1200, 5000, 5001, 5002, 10000];
        let data = compress_timestamps(&ts);
        let result = decompress_timestamps(&data, ts.len()).unwrap();
        assert_eq!(result, ts);
    }

    #[test]
    fn test_timestamp_compression_negative_deltas() {
        let ts = vec![10000, 9000, 8000, 7000, 6000];
        let data = compress_timestamps(&ts);
        let result = decompress_timestamps(&data, ts.len()).unwrap();
        assert_eq!(result, ts);
    }

    #[test]
    fn test_value_compression_empty() {
        let data = compress_values(&[]);
        assert!(data.is_empty());
        let result = decompress_values(&data, 0).unwrap();
        assert!(result.is_empty());
    }

    #[test]
    fn test_value_compression_single() {
        let vals = vec![3.14159];
        let data = compress_values(&vals);
        let result = decompress_values(&data, 1).unwrap();
        assert_eq!(result, vals);
    }

    #[test]
    fn test_value_compression_constant() {
        // All same value — should compress to nearly nothing
        let vals = vec![42.0; 100];
        let data = compress_values(&vals);
        let result = decompress_values(&data, vals.len()).unwrap();
        assert_eq!(result, vals);

        // 100 identical values should compress to ~9 bytes (64 bits for first + 99 bits)
        let compressed_size = data.len();
        assert!(
            compressed_size < 30,
            "expected < 30 bytes, got {}",
            compressed_size
        );
    }

    #[test]
    fn test_value_compression_small_changes() {
        // Values that differ only in low bits — good XOR compression
        let vals: Vec<f64> = (0..50).map(|i| 100.0 + i as f64 * 0.001).collect();
        let data = compress_values(&vals);
        let result = decompress_values(&data, vals.len()).unwrap();
        assert_eq!(result, vals);
    }

    #[test]
    fn test_value_compression_large_changes() {
        let vals = vec![1.0, 1e100, -1e-100, 0.0, f64::INFINITY, -0.0, 999.999];
        let data = compress_values(&vals);
        let result = decompress_values(&data, vals.len()).unwrap();
        assert_eq!(result, vals);
    }

    #[test]
    fn test_value_compression_nan() {
        let vals = vec![f64::NAN, 1.0, f64::NAN];
        let data = compress_values(&vals);
        let result = decompress_values(&data, vals.len()).unwrap();
        assert!(result[0].is_nan());
        assert_eq!(result[1], 1.0);
        assert!(result[2].is_nan());
    }

    #[test]
    fn test_compressed_block_roundtrip() {
        let points: Vec<(i64, f64)> = (0..200)
            .map(|i| {
                (
                    1609459200000 + i * 60000,
                    20.0 + (i as f64 * 0.1).sin() * 5.0,
                )
            })
            .collect();

        let block = CompressedBlock::from_points(&points);
        let decoded = block.to_points().unwrap();

        assert_eq!(decoded.len(), points.len());
        for (i, (ts, val)) in decoded.iter().enumerate() {
            assert_eq!(*ts, points[i].0);
            assert!((val - points[i].1).abs() < f64::EPSILON);
        }

        // Verify compression ratio
        let ratio = block.compression_ratio();
        assert!(
            ratio > 2.0,
            "expected compression ratio > 2.0, got {:.2}",
            ratio
        );
    }

    #[test]
    fn test_block_io_roundtrip() {
        let points: Vec<(i64, f64)> = (0..50).map(|i| (1000 + i * 10, (i as f64) * 1.5)).collect();
        let block = CompressedBlock::from_points(&points);

        let mut buf = Vec::new();
        write_block(&mut buf, &block).unwrap();

        let mut cursor = std::io::Cursor::new(buf);
        let restored = read_block(&mut cursor).unwrap();

        assert_eq!(restored.count, block.count);
        let decoded = restored.to_points().unwrap();
        assert_eq!(decoded, points);
    }

    #[test]
    fn test_compression_ratio_realistic() {
        // Simulate realistic metrics: 1-minute intervals, step changes with plateaus.
        // Real metrics (CPU, memory, request rates) tend to hold values constant
        // for several samples then change by small amounts, not smooth sinusoids.
        let points: Vec<(i64, f64)> = (0..1000)
            .map(|i| {
                let ts = 1609459200000 + i * 60000;
                // Step function: value changes by 1.0 every 10 samples
                let val = 50.0 + ((i / 10) as f64);
                (ts, val)
            })
            .collect();

        let block = CompressedBlock::from_points(&points);
        let ratio = block.compression_ratio();

        // Realistic metrics with plateaus should achieve good compression
        assert!(
            ratio > 5.0,
            "expected compression ratio > 5.0 for realistic data, got {:.2}",
            ratio
        );

        // Verify data integrity
        let decoded = block.to_points().unwrap();
        for (i, (ts, val)) in decoded.iter().enumerate() {
            assert_eq!(*ts, points[i].0);
            assert!((val - points[i].1).abs() < f64::EPSILON);
        }
    }
}
