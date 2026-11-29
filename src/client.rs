//! CLI side: gRPC client, table output, and `pull` into local Parquet files.
use std::collections::BTreeMap;
use std::path::Path;
use std::time::Duration;

use anyhow::{Context, Result};
use indicatif::{MultiProgress, ProgressBar, ProgressFinish, ProgressStyle};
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

/// Local manifest: table -> day -> row count at time of download.
type Manifest = BTreeMap<String, BTreeMap<String, u64>>;

/// Mirror the server into `out/<table>/<YYYY-MM-DD>.parquet`. Only days whose
/// server row count differs from the manifest are (re)downloaded.
pub async fn pull(cl: &mut Grpc, out: &Path, raw: bool, only: &[String]) -> Result<()> {
    tokio::fs::create_dir_all(out).await?;
    let mpath = out.join("manifest.json");
    let mut manifest: Manifest = match tokio::fs::read(&mpath).await {
        Ok(b) => serde_json::from_slice(&b).context("bad manifest.json")?,
        Err(_) => Manifest::new(),
    };
    // List what's missing first so the overall bar knows the total.
    let mut plan = Vec::new();
    for (table, _) in EXPORT_TABLES {
        if (*table == "raw_events" && !raw)
            || (!only.is_empty() && !only.iter().any(|t| t == table))
        {
            continue;
        }
        let days = cl
            .export_days(pb::ExportDaysRequest {
                table: table.to_string(),
            })
            .await?
            .into_inner()
            .days;
        let have = manifest.get(*table);
        let todo: Vec<_> = days
            .into_iter()
            .filter(|d| have.and_then(|h| h.get(&d.day)) != Some(&d.rows))
            .collect();
        if todo.is_empty() {
            eprintln!("{table}: up to date");
        }
        for d in todo {
            plan.push((*table, d));
        }
    }

    let mp = MultiProgress::new();
    let total_rows: u64 = plan.iter().map(|(_, d)| d.rows).sum();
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
    let day_style = ProgressStyle::with_template(
        "{spinner:.green} {prefix:<26} {msg:>14} rows  {bytes:>10} {bytes_per_sec:>12}  {elapsed}",
    )?
    .tick_chars("⠋⠙⠹⠸⠼⠴⠦⠧⠇⠏✓");

    for (table, d) in plan {
        let dir = out.join(table);
        tokio::fs::create_dir_all(&dir).await?;
        let file = dir.join(format!("{}.parquet", d.day));
        let tmp = dir.join(format!(".{}.parquet.part", d.day));
        // Abandon (not clear) on drop so a failed file's line stays visible above the error.
        let bar = mp.insert_before(
            &overall,
            ProgressBar::no_length().with_finish(ProgressFinish::Abandon),
        );
        bar.set_style(day_style.clone());
        bar.set_prefix(format!("{table}/{}", d.day));
        bar.set_message(d.rows.to_string());
        bar.enable_steady_tick(Duration::from_millis(120));
        // The server streams nothing until ClickHouse starts producing output, so the spinner shows it's alive.
        let mut f = tokio::fs::File::create(&tmp).await?;
        let mut stream = cl
            .export_day(pb::ExportDayRequest {
                table: table.to_string(),
                day: d.day.clone(),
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
        bar.finish();
        overall.inc(1);
        manifest
            .entry(table.to_string())
            .or_default()
            .insert(d.day, d.rows);
        tokio::fs::write(&mpath, serde_json::to_vec_pretty(&manifest)?).await?;
    }
    overall.finish();
    mp.suspend(|| eprintln!("\npulled into {}", out.display()));
    Ok(())
}
