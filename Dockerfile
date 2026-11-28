# syntax=docker/dockerfile:1
FROM rust:1.99-slim-bookworm AS build
WORKDIR /src
COPY Cargo.toml Cargo.lock build.rs ./
COPY proto proto
COPY migrations migrations
COPY src src
RUN --mount=type=cache,target=/usr/local/cargo/registry \
    --mount=type=cache,target=/src/target \
    cargo build --release --locked && cp target/release/purplefox /purplefox

FROM debian:bookworm-slim
LABEL org.opencontainers.image.source=https://github.com/OptionNotNull/purplefox
RUN apt-get update && apt-get install -y --no-install-recommends ca-certificates \
    && rm -rf /var/lib/apt/lists/* \
    && useradd -r -u 10001 purplefox \
    && install -d -o purplefox /run/purplefox
COPY --from=build /purplefox /usr/local/bin/purplefox
USER purplefox
# /run/purplefox holds the collector lock; mount a shared volume there.
ENV PURPLEFOX_LOCK=/run/purplefox/collector.lock \
    PURPLEFOX_READY_FILE=/tmp/ready \
    PURPLEFOX_BIND=0.0.0.0:8000
ENTRYPOINT ["purplefox"]
