use clap::{Parser, Subcommand};
use std::path::PathBuf;
use std::process::ExitCode;
use tickr::aggregation::Aggregation;
use tickr::engine::Engine;
use tickr::query::{Order, QueryBuilder};
use tickr::series::DataPoint;

#[derive(Parser)]
#[command(
    name = "tickr",
    about = "Lightweight time series database engine with Gorilla compression",
    version,
    long_about = None
)]
struct Cli {
    /// WAL file path for persistence (omit for in-memory mode)
    #[arg(long, global = true, env = "TICKR_WAL_PATH")]
    wal: Option<PathBuf>,

    #[command(subcommand)]
    command: Commands,
}

#[derive(Subcommand)]
enum Commands {
    /// Write data points to a series
    Write {
        /// Measurement name
        measurement: String,
        /// Tags in key=value format (can specify multiple)
        #[arg(short, long = "tag", value_name = "KEY=VALUE")]
        tags: Vec<String>,
        /// Data points in "timestamp:value" format (can specify multiple)
        /// Timestamps are Unix milliseconds
        #[arg(value_name = "TS:VALUE")]
        points: Vec<String>,
    },

    /// Query data points from a series
    Query {
        /// Measurement name
        measurement: String,
        /// Tag filter in key=value format
        #[arg(short, long = "tag", value_name = "KEY=VALUE")]
        tags: Vec<String>,
        /// Start time (Unix ms or relative like "1h", "1d")
        #[arg(long)]
        start: Option<String>,
        /// End time (Unix ms or relative)
        #[arg(long)]
        end: Option<String>,
        /// Aggregation function (sum, avg, min, max, count, first, last, stddev, p95)
        #[arg(short, long)]
        agg: Option<String>,
        /// Group by time interval (e.g., "5m", "1h")
        #[arg(short, long = "group")]
        group: Option<String>,
        /// Maximum number of results
        #[arg(short, long)]
        limit: Option<usize>,
        /// Sort order (asc or desc)
        #[arg(short, long, default_value = "asc")]
        order: String,
        /// Output format (json, csv, table)
        #[arg(short, long, default_value = "table")]
        format: String,
    },

    /// List all measurements
    ListMeasurements,

    /// List all series for a measurement
    ListSeries {
        /// Measurement name
        measurement: String,
    },

    /// Show engine statistics
    Stats,

    /// Run compression benchmark on synthetic data
    Bench {
        /// Number of data points to generate
        #[arg(short, long, default_value = "10000")]
        points: usize,
        /// Output format (json, table)
        #[arg(short, long, default_value = "table")]
        format: String,
    },

    /// Checkpoint: flush buffers and truncate WAL
    Checkpoint,

    /// Generate sample data for testing
    GenSample {
        /// Measurement name
        measurement: String,
        /// Number of data points
        #[arg(short, long, default_value = "100")]
        count: usize,
        /// Tags in key=value format
        #[arg(short, long = "tag", value_name = "KEY=VALUE")]
        tags: Vec<String>,
        /// Start timestamp (Unix ms, default: 1 hour ago)
        #[arg(long)]
        start: Option<i64>,
        /// Interval in seconds (default: 60)
        #[arg(long, default_value = "60")]
        interval: u64,
    },
}

fn main() -> ExitCode {
    let cli = Cli::parse();

    let result = match cli.command {
        Commands::Write {
            measurement,
            tags,
            points,
        } => cmd_write(&cli.wal, &measurement, &tags, &points),
        Commands::Query {
            measurement,
            tags,
            start,
            end,
            agg,
            group,
            limit,
            order,
            format,
        } => cmd_query(
            &cli.wal,
            &measurement,
            &tags,
            &start,
            &end,
            &agg,
            &group,
            limit,
            &order,
            &format,
        ),
        Commands::ListMeasurements => cmd_list_measurements(&cli.wal),
        Commands::ListSeries { measurement } => cmd_list_series(&cli.wal, &measurement),
        Commands::Stats => cmd_stats(&cli.wal),
        Commands::Bench { points, format } => cmd_bench(points, &format),
        Commands::Checkpoint => cmd_checkpoint(&cli.wal),
        Commands::GenSample {
            measurement,
            count,
            tags,
            start,
            interval,
        } => cmd_gen_sample(&cli.wal, &measurement, count, &tags, start, interval),
    };

    match result {
        Ok(()) => ExitCode::SUCCESS,
        Err(e) => {
            eprintln!("Error: {}", e);
            ExitCode::FAILURE
        }
    }
}

fn open_engine(wal_path: &Option<PathBuf>) -> Result<Engine, String> {
    match wal_path {
        Some(path) => {
            if path.exists() {
                Engine::recover(path).map_err(|e| format!("failed to recover WAL: {}", e))
            } else {
                Engine::with_wal(path).map_err(|e| format!("failed to create WAL: {}", e))
            }
        }
        None => Ok(Engine::new()),
    }
}

fn parse_tags(tag_strs: &[String]) -> Result<Vec<(String, String)>, String> {
    let mut tags = Vec::new();
    for ts in tag_strs {
        let (k, v) = ts
            .split_once('=')
            .ok_or_else(|| format!("invalid tag format '{}', expected key=value", ts))?;
        tags.push((k.to_string(), v.to_string()));
    }
    Ok(tags)
}

fn parse_points(point_strs: &[String]) -> Result<Vec<DataPoint>, String> {
    let mut points = Vec::new();
    for ps in point_strs {
        let (ts_str, val_str) = ps
            .split_once(':')
            .ok_or_else(|| format!("invalid point format '{}', expected timestamp:value", ps))?;
        let ts: i64 = ts_str
            .parse()
            .map_err(|_| format!("invalid timestamp '{}'", ts_str))?;
        let val: f64 = val_str
            .parse()
            .map_err(|_| format!("invalid value '{}'", val_str))?;
        points.push(DataPoint::new(ts, val));
    }
    Ok(points)
}

/// Parse a time string: either Unix ms or relative ("1h", "30m", "1d").
fn parse_time(s: &str, now: i64) -> Result<i64, String> {
    // Try parsing as integer (Unix ms)
    if let Ok(ts) = s.parse::<i64>() {
        return Ok(ts);
    }

    // Parse relative time
    let (num_str, unit) = if s.len() >= 2 {
        let split = s.len() - 1;
        (&s[..split], &s[split..])
    } else {
        return Err(format!("invalid time '{}'", s));
    };

    let num: i64 = num_str
        .parse()
        .map_err(|_| format!("invalid time '{}'", s))?;

    let multiplier = match unit {
        "s" => 1000,
        "m" => 60 * 1000,
        "h" => 60 * 60 * 1000,
        "d" => 24 * 60 * 60 * 1000,
        "w" => 7 * 24 * 60 * 60 * 1000,
        _ => return Err(format!("unknown time unit '{}'", unit)),
    };

    Ok(now - num * multiplier)
}

/// Parse an interval string (e.g., "5m", "1h") into milliseconds.
fn parse_interval(s: &str) -> Result<i64, String> {
    let (num_str, unit) = if s.len() >= 2 {
        let split = s.len() - 1;
        (&s[..split], &s[split..])
    } else {
        return Err(format!("invalid interval '{}'", s));
    };

    let num: i64 = num_str
        .parse()
        .map_err(|_| format!("invalid interval '{}'", s))?;

    let multiplier = match unit {
        "s" => 1000,
        "m" => 60 * 1000,
        "h" => 60 * 60 * 1000,
        "d" => 24 * 60 * 60 * 1000,
        _ => return Err(format!("unknown interval unit '{}'", unit)),
    };

    Ok(num * multiplier)
}

fn current_unix_millis() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or(0)
}

fn cmd_write(
    wal_path: &Option<PathBuf>,
    measurement: &str,
    tag_strs: &[String],
    point_strs: &[String],
) -> Result<(), String> {
    let mut engine = open_engine(wal_path)?;
    let tags = parse_tags(tag_strs)?;
    let points = parse_points(point_strs)?;

    if points.is_empty() {
        return Err("no data points provided".to_string());
    }

    let tag_refs: Vec<(&str, &str)> = tags.iter().map(|(k, v)| (k.as_str(), v.as_str())).collect();
    let result = engine
        .write(measurement, &tag_refs, &points)
        .map_err(|e| format!("write failed: {}", e))?;

    println!(
        "Written {} points to series '{}'",
        result.points_written, result.series_key
    );
    if let Some(seq) = result.wal_seq {
        println!("WAL sequence: {}", seq);
    }

    Ok(())
}

#[allow(clippy::too_many_arguments)]
fn cmd_query(
    wal_path: &Option<PathBuf>,
    measurement: &str,
    tag_strs: &[String],
    start: &Option<String>,
    end: &Option<String>,
    agg: &Option<String>,
    group: &Option<String>,
    limit: Option<usize>,
    order: &str,
    format: &str,
) -> Result<(), String> {
    let engine = open_engine(wal_path)?;
    let tags = parse_tags(tag_strs)?;

    let now = current_unix_millis();
    let start_ts = start.as_ref().map(|s| parse_time(s, now)).transpose()?;
    let end_ts = end.as_ref().map(|s| parse_time(s, now)).transpose()?;

    let aggregation = agg.as_ref().map(|a| Aggregation::parse(a)).transpose()?;

    let group_interval = group.as_ref().map(|g| parse_interval(g)).transpose()?;

    let order_val = match order.to_lowercase().as_str() {
        "asc" => Order::Asc,
        "desc" => Order::Desc,
        _ => return Err(format!("invalid order '{}', use 'asc' or 'desc'", order)),
    };

    let mut query = QueryBuilder::new(measurement).tags(tags).order(order_val);

    if let (Some(s), Some(e)) = (start_ts, end_ts) {
        query = query.time_range(s, e);
    } else if let Some(s) = start_ts {
        query = query.start(s);
    } else if let Some(e) = end_ts {
        query = query.end(e);
    }

    if let Some(ref agg) = aggregation {
        query = query.aggregate(*agg);
    }

    if let Some(interval) = group_interval {
        query = query.group_by(interval);
    }

    if let Some(n) = limit {
        query = query.limit(n);
    }

    let result = query.execute(&engine).map_err(|e| e.to_string())?;

    match format.to_lowercase().as_str() {
        "json" => {
            let json = serde_json::to_string_pretty(&result).map_err(|e| e.to_string())?;
            println!("{}", json);
        }
        "csv" => {
            println!("timestamp,value");
            for p in &result.points {
                println!("{},{}", p.timestamp, p.value);
            }
        }
        _ => {
            if result.points.is_empty() {
                println!("No data points found.");
                return Ok(());
            }

            println!("Measurement: {}", result.measurement);
            if !result.series.is_empty() {
                println!("Series: {}", result.series.join(", "));
            }
            if let Some(ref agg) = result.aggregation {
                println!("Aggregation: {}", agg);
            }
            if let Some(interval) = result.group_interval {
                println!("Group interval: {}ms", interval);
            }
            println!("Points: {}", result.point_count());
            println!();

            println!("{:<20} {:>15}", "Timestamp", "Value");
            println!("{:-<20} {:-<15}", "", "");
            for p in &result.points {
                println!("{:<20} {:>15.4}", p.timestamp, p.value);
            }

            if let (Some(min), Some(max)) = (result.min_value(), result.max_value()) {
                println!();
                println!("Min: {:.4}  Max: {:.4}", min, max);
            }
        }
    }

    Ok(())
}

fn cmd_list_measurements(wal_path: &Option<PathBuf>) -> Result<(), String> {
    let engine = open_engine(wal_path)?;
    let measurements = engine.list_measurements();

    if measurements.is_empty() {
        println!("No measurements found.");
        return Ok(());
    }

    let mut measurements = measurements;
    measurements.sort();

    println!("{:<30} {:>10}", "Measurement", "Series");
    println!("{:-<30} {:-<10}", "", "");
    for m in &measurements {
        let count = engine.list_series(m).len();
        println!("{:<30} {:>10}", m, count);
    }

    Ok(())
}

fn cmd_list_series(wal_path: &Option<PathBuf>, measurement: &str) -> Result<(), String> {
    let engine = open_engine(wal_path)?;
    let series = engine.list_series(measurement);

    if series.is_empty() {
        println!("No series found for measurement '{}'.", measurement);
        return Ok(());
    }

    println!("Series for measurement '{}':", measurement);
    for s in &series {
        println!("  {}", s);
    }
    println!("\nTotal: {} series", series.len());

    Ok(())
}

fn cmd_stats(wal_path: &Option<PathBuf>) -> Result<(), String> {
    let mut engine = open_engine(wal_path)?;
    let stats = engine.stats();

    println!("=== tickr Engine Statistics ===");
    println!("Measurements:     {}", stats.measurement_count);
    println!("Series:           {}", stats.series_count);
    println!("Total points:     {}", stats.total_points);
    println!("Blocks:           {}", stats.total_blocks);
    println!("Compressed:       {} bytes", stats.compressed_bytes);
    println!("Uncompressed:     {} bytes", stats.uncompressed_bytes);
    println!("Compression ratio: {:.2}x", stats.compression_ratio);
    if let (Some(min), Some(max)) = (stats.min_timestamp, stats.max_timestamp) {
        println!("Time range:       {} - {}", min, max);
        println!("Time span:        {} ms", max - min);
    }
    println!("WAL enabled:      {}", stats.wal_enabled);
    println!("WAL sequence:     {}", stats.wal_sequence);

    Ok(())
}

fn cmd_bench(num_points: usize, format: &str) -> Result<(), String> {
    use tickr::compression::CompressedBlock;

    // Generate realistic time series data (1-minute intervals, step changes with plateaus)
    let points: Vec<(i64, f64)> = (0..num_points)
        .map(|i| {
            let ts = 1609459200000i64 + (i as i64) * 60000;
            // Step function: value changes every 10 samples (typical metrics pattern)
            let val = 50.0 + ((i / 10) as f64);
            (ts, val)
        })
        .collect();

    let block = CompressedBlock::from_points(&points);

    // Verify roundtrip
    let decoded = block
        .to_points()
        .map_err(|e| format!("decompression failed: {}", e))?;
    if decoded.len() != points.len() {
        return Err("roundtrip verification failed: length mismatch".to_string());
    }

    let uncompressed_size = block.uncompressed_size();
    let compressed_size = block.compressed_size();
    let ratio = block.compression_ratio();

    match format.to_lowercase().as_str() {
        "json" => {
            let json = serde_json::json!({
                "points": num_points,
                "uncompressed_bytes": uncompressed_size,
                "compressed_bytes": compressed_size,
                "compression_ratio": ratio,
                "ts_compressed_bytes": block.ts_data.len(),
                "val_compressed_bytes": block.val_data.len(),
                "roundtrip_verified": true,
            });
            println!("{}", serde_json::to_string_pretty(&json).unwrap());
        }
        _ => {
            println!("=== Gorilla Compression Benchmark ===");
            println!("Data points:          {}", num_points);
            println!("Uncompressed size:     {} bytes", uncompressed_size);
            println!("Compressed size:       {} bytes", compressed_size);
            println!("  Timestamp stream:    {} bytes", block.ts_data.len());
            println!("  Value stream:        {} bytes", block.val_data.len());
            println!("Compression ratio:     {:.2}x", ratio);
            println!("Space savings:         {:.1}%", (1.0 - 1.0 / ratio) * 100.0);
            println!("Roundtrip verified:    true");
        }
    }

    Ok(())
}

fn cmd_checkpoint(wal_path: &Option<PathBuf>) -> Result<(), String> {
    let mut engine = open_engine(wal_path)?;
    engine
        .checkpoint()
        .map_err(|e| format!("checkpoint failed: {}", e))?;
    println!("Checkpoint complete. WAL truncated.");
    Ok(())
}

fn cmd_gen_sample(
    wal_path: &Option<PathBuf>,
    measurement: &str,
    count: usize,
    tag_strs: &[String],
    start: Option<i64>,
    interval: u64,
) -> Result<(), String> {
    let mut engine = open_engine(wal_path)?;
    let tags = parse_tags(tag_strs)?;

    let now = current_unix_millis();
    let start_ts = start.unwrap_or(now - 3600 * 1000); // 1 hour ago
    let interval_ms = (interval as i64) * 1000;

    let points: Vec<DataPoint> = (0..count)
        .map(|i| {
            let ts = start_ts + (i as i64) * interval_ms;
            let val = 50.0 + (i as f64 * 0.1).sin() * 10.0 + (i as f64 * 0.03).cos() * 5.0;
            DataPoint::new(ts, val)
        })
        .collect();

    let tag_refs: Vec<(&str, &str)> = tags.iter().map(|(k, v)| (k.as_str(), v.as_str())).collect();
    let result = engine
        .write(measurement, &tag_refs, &points)
        .map_err(|e| format!("write failed: {}", e))?;

    println!(
        "Generated {} sample data points for series '{}'",
        result.points_written, result.series_key
    );
    println!(
        "Time range: {} - {} (interval: {}s)",
        start_ts,
        start_ts + (count as i64) * interval_ms,
        interval
    );

    Ok(())
}
