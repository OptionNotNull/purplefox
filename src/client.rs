//! CLI side: gRPC client, table output, and `pull` into local Parquet files.
use std::collections::BTreeMap;
use std::path::Path;
use std::time::Duration;

use anyhow::{Context, Result};
use indicatif::{HumanBytes, MultiProgress, ProgressBar, ProgressFinish, ProgressStyle};
use serde::Serialize;
use tokio::io::AsyncWriteExt;
use tonic::codec::CompressionEncoding;
use tonic::service::interceptor::InterceptedService;
use tonic::transport::{Channel, ClientTlsConfig, Endpoint};
use tonic::{Request, Status, metadata::MetadataValue};

use crate::db::EXPORT_TABLES;
use crate::pb::{self, purplefox_client::PurplefoxClient};
use crate::util::fmt_ms;

pub type Grpc = PurplefoxClient<InterceptedService<Channel, Auth>>;

#[derive(Clone)]
pub struct Auth(Option<MetadataValue<tonic::metadata::Ascii>>);

impl tonic::service::Interceptor for Auth {
    fn call(&mut self, mut req: Request<()>) -> Result<Request<()>, Status> {
        if let Some(v) = &self.0 {
            req.metadata_mut().insert("authorization", v.clone());
        }
        Ok(req)
    }
}

/// Connect to `host` (`localhost:8000`, `http://..`, or `https://..`).
pub async fn connect(host: &str, token: Option<&str>) -> Result<Grpc> {
    let url = if host.starts_with("http://") || host.starts_with("https://") {
        host.to_string()
    } else {
        format!("http://{host}")
    };
    let mut ep = Endpoint::from_shared(url.clone())?;
    if url.starts_with("https://") {
        ep = ep.tls_config(ClientTlsConfig::new().with_webpki_roots())?;
    }
    let ch = ep
        .connect()
        .await
        .with_context(|| format!("connect {url}"))?;
    let auth = Auth(token.map(|t| format!("Bearer {t}").parse()).transpose()?);
    Ok(PurplefoxClient::with_interceptor(ch, auth)
        .send_compressed(CompressionEncoding::Zstd)
        .accept_compressed(CompressionEncoding::Zstd)
        .max_decoding_message_size(256 << 20))
}

// ---------------------------------------------------------------- config file

/// CLI defaults from `~/.purplefox.json` (or `$PURPLEFOX_CONFIG`):
/// `{"host": "https://purplefox.estradax.com", "token": "..."}`.
#[derive(serde::Deserialize, Default)]
#[serde(deny_unknown_fields)]
pub struct Config {
    pub host: Option<String>,
    pub token: Option<String>,
}

impl Config {
    pub fn path() -> Option<std::path::PathBuf> {
        std::env::var_os("PURPLEFOX_CONFIG")
            .map(Into::into)
            .or_else(|| std::env::var_os("HOME").map(|h| Path::new(&h).join(".purplefox.json")))
    }

    /// Missing file = empty config; a file that exists but doesn't parse is an error.
    pub fn load() -> Result<Self> {
        let Some(p) = Self::path() else {
            return Ok(Self::default());
        };
        match std::fs::read(&p) {
            Ok(b) => serde_json::from_slice(&b).with_context(|| format!("parse {}", p.display())),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(Self::default()),
            Err(e) => Err(e).with_context(|| format!("read {}", p.display())),
        }
    }
}

// ---------------------------------------------------------------- output

pub fn print_json<T: Serialize>(v: &T) -> Result<()> {
    println!("{}", serde_json::to_string_pretty(v)?);
    Ok(())
}

pub fn table(headers: &[&str], rows: Vec<Vec<String>>) {
    let mut w: Vec<usize> = headers.iter().map(|h| h.len()).collect();
    for r in &rows {
        for (i, c) in r.iter().enumerate() {
            w[i] = w[i].max(c.len());
        }
    }
    let line = |cells: Vec<&str>| {
        let s: Vec<String> = cells
            .iter()
            .enumerate()
            .map(|(i, c)| format!("{c:<width$}", width = w[i]))
            .collect();
        println!("{}", s.join("  ").trim_end());
    };
    line(headers.to_vec());
    for r in &rows {
        line(r.iter().map(String::as_str).collect());
    }
}

pub fn cents(p: f64) -> String {
    format!("{:.2}", p * 100.0)
}

pub fn opt_cents(p: Option<f64>) -> String {
    p.map_or("-".into(), cents)
}

pub fn n2(x: f64) -> String {
    format!("{x:.2}")
}

pub fn time(ms: i64) -> String {
    fmt_ms(ms)
}

pub fn opt_time(ms: Option<i64>) -> String {
    ms.map_or("-".into(), fmt_ms)
}

/// Side-by-side book: bids (best first) | asks (best first), prices in cents.
pub fn print_book(label: &str, b: &pb::Book) {
    println!("\n{label}");
    let n = b.bids.len().max(b.asks.len());
    let cell = |l: Option<&pb::Level>| {
        l.map_or((String::new(), String::new()), |l| {
            (n2(l.size), cents(l.price))
        })
    };
    table(
        &["bid shares", "bid", "ask", "ask shares"],
        (0..n)
            .map(|i| {
                let (bs, bp) = cell(b.bids.get(i));
                let (as_, ap) = cell(b.asks.get(i));
                vec![bs, bp, ap, as_]
            })
            .collect(),
    );
}

// ---------------------------------------------------------------- pull

/// Print a permanent line above the bars; plain stderr when they're hidden (not a terminal), where
/// `MultiProgress::println` would drop it.
fn say(mp: &MultiProgress, line: String) {
    if mp.is_hidden() {
        eprintln!("{line}");
    } else {
        let _ = mp.println(line);
    }
}

/// 4s, 5m 12s, 1h 03m.
fn short_secs(s: u64) -> String {
    match s {
        0..60 => format!("{s}s"),
        60..3600 => format!("{}m {:02}s", s / 60, s % 60),
        _ => format!("{}h {:02}m", s / 3600, s % 3600 / 60),
    }
}

/// Local manifest: table -> key -> row count at time of download. Keys are `YYYY-MM-DD/HH` (hourly files) or
/// `YYYY-MM-DD` (daily files from older versions, replaced once the hourly files cover the day).
type Manifest = BTreeMap<String, BTreeMap<String, u64>>;

/// What to do with one server hour, given its row count there and in the local manifest.
#[derive(Debug, PartialEq)]
enum HourPlan {
    Skip,
    Download,
    /// The server has fewer rows than our copy (expired by retention): keep ours.
    KeepLocal,
}

fn plan_hour(server: u64, local: Option<u64>) -> HourPlan {
    match local {
        Some(l) if l == server => HourPlan::Skip,
        Some(l) if l > server => HourPlan::KeepLocal,
        _ => HourPlan::Download,
    }
}

/// Manifest key (per table) for "every server hour up to this one (unix seconds) is local", written only after
/// a pull of that table finished without errors. The next pull lists only from the hour before it.
const COMPLETE: &str = "_complete_through";

/// Daily keys (`YYYY-MM-DD`, older versions) that a complete hourly pull has replaced: the day has hourly files
/// and none of its hours were kept back because the server expired rows. Rows near midnight move to the
/// neighbouring day's hourly files (hours are by round start), so row totals per day need not match.
fn replaced_days(have: &BTreeMap<String, u64>, kept_days: &[String]) -> Vec<String> {
    have.keys()
        .filter(|k| k.len() == 10 && !kept_days.contains(k))
        .filter(|day| have.keys().any(|k| k.starts_with(&format!("{day}/"))))
        .cloned()
        .collect()
}

/// Unix seconds of a `YYYY-MM-DD` + hour.
fn hour_secs(day: &str, hour: u32) -> Result<i64> {
    Ok(crate::util::parse_time(&format!("{day}T{hour:02}:00:00Z"))? / 1000)
}

/// Mirror the server into `out/<table>/<YYYY-MM-DD>/<HH>.parquet` (UTC hours). Only hours whose server row count
/// differs from the manifest are (re)downloaded, so a repeat pull fetches just the latest hour(s). Hours the server
/// has trimmed (retention) are never overwritten with the smaller copy.
pub async fn pull(cl: &mut Grpc, out: &Path, raw: bool, only: &[String]) -> Result<()> {
    tokio::fs::create_dir_all(out).await?;
    let mpath = out.join("manifest.json");
    let mut manifest: Manifest = match tokio::fs::read(&mpath).await {
        Ok(b) => serde_json::from_slice(&b).context("bad manifest.json")?,
        Err(_) => Manifest::new(),
    };
    // List what's missing first so the overall bar knows the total.
    let mut plan = Vec::new();
    let mut tables = Vec::new();
    let mut kept_days: Vec<String> = Vec::new();
    for (table, _) in EXPORT_TABLES {
        if (*table == "raw_events" && !raw)
            || (!only.is_empty() && !only.iter().any(|t| t == table))
        {
            continue;
        }
        let have = manifest.get(*table);
        // Re-check from the hour before the last complete one: it may have grown since (rounds run past the hour).
        let since = have.and_then(|m| m.get(COMPLETE)).map(|&t| t as i64 - 3600);
        let hours = cl
            .export_days(pb::ExportDaysRequest {
                table: table.to_string(),
                hourly: true,
                since,
            })
            .await?
            .into_inner()
            .days;
        let (mut todo, mut kept) = (0, 0);
        let mut latest: Option<i64> = None;
        for h in hours {
            let Some(hour) = h.hour else {
                anyhow::bail!("server doesn't support hourly export: update it");
            };
            latest = latest.max(Some(hour_secs(&h.day, hour)?));
            let key = format!("{}/{hour:02}", h.day);
            match plan_hour(h.rows, have.and_then(|m| m.get(&key)).copied()) {
                HourPlan::Skip => {}
                HourPlan::KeepLocal => {
                    kept += 1;
                    kept_days.push(h.day.clone());
                }
                HourPlan::Download => {
                    todo += 1;
                    plan.push((*table, h.day, hour, key, h.rows));
                }
            }
        }
        tables.push((*table, latest));
        if kept > 0 {
            eprintln!("{table}: keeping {kept} local hour(s) the server has partly expired");
        }
        if todo == 0 {
            eprintln!("{table}: up to date");
        }
    }

    let mp = MultiProgress::new();
    let total_rows: u64 = plan.iter().map(|p| p.4).sum();
    let overall = mp.add(ProgressBar::new(plan.len() as u64).with_finish(ProgressFinish::AndLeave));
    overall.set_style(
        ProgressStyle::with_template(
            "{prefix:>5} [{bar:30.cyan/blue}] {pos}/{len} files  {msg}  elapsed {elapsed}",
        )?
        .progress_chars("=> "),
    );
    overall.set_prefix("total");
    overall.set_message(format!("{total_rows} rows"));
    overall.enable_steady_tick(Duration::from_millis(500));
    let file_style = ProgressStyle::with_template(
        "{spinner:.green} {prefix:<29} {msg:>12} rows  {bytes:>10} {bytes_per_sec:>12}  {elapsed}",
    )?;
    // A permanent line per file. Live bars are redrawn in place and vanish once dropped, so each finished (or
    // failed) file is printed above them with `mp.println` and lands in the scrollback.
    let done_line = |mark: &str, name: &str, rows: u64, bar: &ProgressBar| {
        let secs = bar.elapsed().as_secs_f64();
        let rate = if secs > 0.0 {
            bar.position() as f64 / secs
        } else {
            0.0
        };
        format!(
            "{mark} {name:<29} {rows:>12} rows  {:>10} {:>10}/s  {}",
            HumanBytes(bar.position()).to_string(),
            HumanBytes(rate as u64).to_string(),
            short_secs(bar.elapsed().as_secs())
        )
    };

    for (table, day, hour, key, rows) in plan {
        let name = format!("{table}/{key}");
        let bar = mp.insert_before(&overall, ProgressBar::no_length());
        bar.set_style(file_style.clone());
        bar.set_prefix(name.clone());
        bar.set_message(rows.to_string());
        // The server sends nothing until ClickHouse starts producing output: the spinner shows it's alive.
        bar.enable_steady_tick(Duration::from_millis(120));
        let res = async {
            let dir = out.join(table).join(&day);
            tokio::fs::create_dir_all(&dir).await?;
            let file = dir.join(format!("{hour:02}.parquet"));
            let tmp = dir.join(format!(".{hour:02}.parquet.part"));
            let mut f = tokio::fs::File::create(&tmp).await?;
            let mut stream = cl
                .export_day(pb::ExportDayRequest {
                    table: table.to_string(),
                    day: day.clone(),
                    hour: Some(hour),
                })
                .await?
                .into_inner();
            while let Some(chunk) = stream.message().await? {
                bar.inc(chunk.data.len() as u64);
                f.write_all(&chunk.data).await?;
            }
            f.flush().await?;
            drop(f);
            tokio::fs::rename(&tmp, &file).await?;
            anyhow::Ok(())
        }
        .await;
        bar.finish_and_clear();
        if let Err(e) = res {
            say(&mp, done_line("✗", &name, rows, &bar));
            overall.abandon();
            return Err(e);
        }
        say(&mp, done_line("✓", &name, rows, &bar));
        overall.inc(1);
        manifest
            .entry(table.to_string())
            .or_default()
            .insert(key, rows);
        tokio::fs::write(&mpath, serde_json::to_vec_pretty(&manifest)?).await?;
    }
    overall.finish();
    eprintln!();

    for (table, latest) in tables {
        let have = manifest.entry(table.to_string()).or_default();
        if let Some(t) = latest {
            let t = t.max(have.get(COMPLETE).map_or(0, |&v| v as i64));
            have.insert(COMPLETE.into(), t as u64);
        }
        // Retire daily files from older versions now that hourly files hold the same data.
        for day in replaced_days(have, &kept_days) {
            let old = out.join(table).join(format!("{day}.parquet"));
            match tokio::fs::remove_file(&old).await {
                Ok(()) => eprintln!("replaced {table}/{day}.parquet with hourly files"),
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
                Err(e) => return Err(e).context(format!("removing {}", old.display())),
            }
            have.remove(&day);
        }
    }
    tokio::fs::write(&mpath, serde_json::to_vec_pretty(&manifest)?).await?;
    eprintln!("pulled into {}", out.display());
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn hour_plan() {
        assert_eq!(plan_hour(10, None), HourPlan::Download);
        assert_eq!(plan_hour(10, Some(10)), HourPlan::Skip);
        assert_eq!(plan_hour(12, Some(10)), HourPlan::Download); // still growing
        assert_eq!(plan_hour(8, Some(10)), HourPlan::KeepLocal); // expired on the server
    }

    #[test]
    fn retires_daily_files_once_replaced() {
        let m: BTreeMap<String, u64> = [
            ("2026-11-28", 100),
            ("2026-11-28/18", 60),
            ("2026-11-29", 500),
            ("2026-11-29/00", 30),
            ("2026-11-30", 50), // no hourly files yet
            (COMPLETE, 1_796_000_000),
        ]
        .into_iter()
        .map(|(k, v)| (k.to_string(), v))
        .collect();
        assert_eq!(replaced_days(&m, &[]), vec!["2026-11-28", "2026-11-29"]);
        // A day with an hour kept back (server expired rows) keeps its old file too.
        assert_eq!(
            replaced_days(&m, &["2026-11-29".into()]),
            vec!["2026-11-28"]
        );
    }

    #[test]
    fn hour_secs_is_utc() {
        assert_eq!(hour_secs("2026-11-29", 19).unwrap(), 1_795_978_800);
    }
}
