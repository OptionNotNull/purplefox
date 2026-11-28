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
RUN apt-get update && apt-get install -y --no-install-recommends ca-certificates \
    && rm -rf /var/lib/apt/lists/* && useradd -r -u 10001 purplefox
COPY --from=build /purplefox /usr/local/bin/purplefox
USER purplefox
ENV PURPLEFOX_BIND=0.0.0.0:8000
EXPOSE 8000
ENTRYPOINT ["purplefox"]
CMD ["serve"]
