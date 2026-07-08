# Security Policy

## Reporting Issues

If you discover a security vulnerability in tickr, please report it by
opening a GitHub issue with the `security` label.

## Security Considerations

### WAL Files

WAL files contain raw data points in JSON format. If your time series data
includes sensitive information:

- Set appropriate file permissions on the WAL file path
- Store WAL files in encrypted directories
- Use `checkpoint()` to truncate the WAL after sensitive operations

### Input Validation

- All CLI inputs (timestamps, values, tags) are validated with proper error
  handling
- Timestamps are parsed as `i64` (Unix milliseconds)
- Values are parsed as `f64`
- Tags are parsed as `key=value` pairs with format validation

### No Network Access

tickr operates entirely locally. No network connections are made. All data
stays in memory or in local WAL files.

### Dependencies

tickr has minimal dependencies:
- `clap` — CLI argument parsing
- `serde` / `serde_json` — Serialization for WAL and output formats
- `tempfile` — Test-only dependency

No dependencies with known security vulnerabilities.
