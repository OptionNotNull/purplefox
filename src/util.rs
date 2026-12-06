//! Small shared helpers: time and price encoding.

/// Round length of the markets this process records/serves: Polymarket's `{coin}-updown-5m-*` or `-15m-*`.
/// Set once at startup from `--tf` (default 5m); one process handles one timeframe.
static TIMEFRAME: std::sync::OnceLock<(&'static str, u64)> = std::sync::OnceLock::new();

pub fn set_timeframe(tf: &str) -> anyhow::Result<()> {
    let v = match tf {
        "5m" => ("5m", 300),
        "15m" => ("15m", 900),
        _ => anyhow::bail!("unknown timeframe {tf} (5m or 15m)"),
    };
    if TIMEFRAME.set(v).is_err() && TIMEFRAME.get() != Some(&v) {
        anyhow::bail!("timeframe already set");
    }
    Ok(())
}

/// `5m` or `15m`, as in the market slugs.
pub fn tf() -> &'static str {
    TIMEFRAME.get().map_or("5m", |v| v.0)
}

/// Round length in seconds (300 or 900).
pub fn round_secs() -> u64 {
    TIMEFRAME.get().map_or(300, |v| v.1)
}
/// Prices are stored as integers: price * SCALE (0.5123 -> 5123).
pub const SCALE: f64 = 10_000.0;

pub fn now_ms() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_millis() as i64
}

pub fn now_secs() -> u64 {
    (now_ms() / 1000) as u64
}

pub fn round_start(now: u64) -> u64 {
    now - now % round_secs()
}

pub fn price_key(p: f64) -> i64 {
    (p * SCALE).round() as i64
}

pub fn price_f(k: i64) -> f64 {
    k as f64 / SCALE
}

/// Round a price to 4dp so equal prices compare equal.
pub fn round4(p: f64) -> f64 {
    price_f(price_key(p))
}

/// Parse a numeric string (Polymarket sends numbers as strings).
pub fn num(s: &str) -> f64 {
    s.trim().parse().unwrap_or(0.0)
}

/// Format unix ms as RFC3339 UTC (millisecond precision).
pub fn fmt_ms(ms: i64) -> String {
    let t = std::time::UNIX_EPOCH + std::time::Duration::from_millis(ms.max(0) as u64);
    humantime::format_rfc3339_millis(t).to_string()
}

/// Parse a user time spec into unix ms. Accepts:
/// unix seconds or ms (number), RFC3339 (`2026-11-29T10:00:00Z`, `2026-11-29 10:00`),
/// or a relative duration back from now (`10m`, `2h`, `1d`).
pub fn parse_time(s: &str) -> anyhow::Result<i64> {
    let s = s.trim();
    if let Ok(n) = s.parse::<i64>() {
        return Ok(if n < 100_000_000_000 { n * 1000 } else { n });
    }
    if let Ok(d) = humantime::parse_duration(s) {
        return Ok(now_ms() - d.as_millis() as i64);
    }
    let t = humantime::parse_rfc3339_weak(s.trim_end_matches('Z'))
        .map_err(|_| anyhow::anyhow!("bad time '{s}': use unix ts, RFC3339, or e.g. 10m/2h"))?;
    Ok(t.duration_since(std::time::UNIX_EPOCH)?.as_millis() as i64)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn price_roundtrip() {
        assert_eq!(price_key(0.1 + 0.2), 3000);
        assert_eq!(price_f(5123), 0.5123);
    }

    #[test]
    fn time_specs() {
        assert_eq!(parse_time("1700000000").unwrap(), 1_700_000_000_000);
        assert_eq!(parse_time("1700000000123").unwrap(), 1_700_000_000_123);
        assert_eq!(
            parse_time("2023-11-14T22:13:20Z").unwrap(),
            1_700_000_000_000
        );
        let rel = parse_time("10m").unwrap();
        assert!((now_ms() - rel - 600_000).abs() < 1000);
    }
}
