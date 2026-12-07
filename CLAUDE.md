# purplefox

Rust collector for Polymarket 5m (or 15m, `PURPLEFOX_TF=15m`) Up/Down markets → ClickHouse, with a gRPC API used only by the `purplefox` CLI (same binary).

- Run: `docker compose up -d` (ClickHouse only; needs `.env`, see `.env.example`), then `PURPLEFOX_CH_PASSWORD=... cargo run -- serve` (`serve` = `collect` + `api` in one process; production runs them separately).
- Deploy: push to `main` -> CI builds `ghcr.io/optionnotnull/purplefox:<sha>` and runs `deploy <service> <sha>` on vps-1. Server config lives in the infrax repo (`~/project/infrax`, `hosts/vps-1/services/purplefox`).
- Collector: one websocket per round, opened 60s before start, closed 15s after end (no gap at rollover). Only the holder of `PURPLEFOX_LOCK` writes; a new collector buffers until the old one exits (zero-gap deploys).
- Check: `cargo test`, `cargo clippy --all-targets -- -D warnings`, `cargo fmt`.
- Schema changes: add `migrations/NNNN_name.sql`; never edit a shipped one.
- API: `proto/purplefox.proto` (compiled by protox, no protoc).
- Timeframe: one process records/serves one timeframe (`--tf`/`PURPLEFOX_TF`, default 5m; use `util::round_secs()`, never 300). Production runs a second stack for 15m (services `*-15m`, database `purplefox_15m`, HF repo `polymarket-15m-updown`).
- Fills: `purplefox fills` reads Polygon `OrderFilled` logs for the recorded markets (see `src/fills.rs`).
- Replay order is the global `seq`; Polymarket's `best_bid=0`/`best_ask=1` means an empty side.
- Commit with the `commit-work` skill, Conventional Commits.
