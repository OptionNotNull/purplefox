# purplefox

Rust collector for Polymarket 5m Up/Down markets → ClickHouse, with a gRPC API used only by the `purplefox` CLI (same binary).

- Run: `docker compose up -d` (ClickHouse only; needs `.env`, see `.env.example`), then `PURPLEFOX_CH_PASSWORD=... cargo run -- serve`.
- Check: `cargo test`, `cargo clippy --all-targets -- -D warnings`, `cargo fmt`.
- Schema changes: add `migrations/NNNN_name.sql`; never edit a shipped one.
- API: `proto/purplefox.proto` (compiled by protox, no protoc).
- Replay order is the global `seq`; Polymarket's `best_bid=0`/`best_ask=1` means an empty side.
- Commit with the `commit-work` skill, Conventional Commits.
