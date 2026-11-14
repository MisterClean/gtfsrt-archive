# syntax=docker/dockerfile:1
FROM rust:1.99.0-bookworm AS build
WORKDIR /app
COPY Cargo.toml Cargo.lock build.rs ./
COPY proto ./proto
COPY src ./src
RUN --mount=type=cache,target=/usr/local/cargo/registry \
    --mount=type=cache,target=/app/target \
    cargo build --release --locked && cp target/release/gtfsrt-archive /usr/local/bin/gtfsrt-archive

FROM debian:bookworm-slim
RUN apt-get update && apt-get install -y --no-install-recommends ca-certificates coreutils \
    && rm -rf /var/lib/apt/lists/*
WORKDIR /app
COPY --from=build /usr/local/bin/gtfsrt-archive /usr/local/bin/gtfsrt-archive
COPY config ./config
ENV ARCHIVE_DATA_DIR=/data ARCHIVE_PROFILE=canary RUST_LOG=info
STOPSIGNAL SIGTERM
CMD ["gtfsrt-archive", "run"]
