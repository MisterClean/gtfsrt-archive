# syntax=docker/dockerfile:1
FROM rust:1.99.0-bookworm AS build
WORKDIR /app
COPY Cargo.toml Cargo.lock build.rs ./
COPY proto ./proto
COPY src ./src
# Keep the image portable: Railway cache mounts require a literal service ID.
RUN cargo build --release --locked && cp target/release/gtfsrt-archive /usr/local/bin/gtfsrt-archive

FROM debian:bookworm-slim
RUN apt-get update && apt-get install -y --no-install-recommends ca-certificates coreutils \
    && rm -rf /var/lib/apt/lists/*
WORKDIR /app
COPY --from=build /usr/local/bin/gtfsrt-archive /usr/local/bin/gtfsrt-archive
COPY config ./config
# Bound glibc arenas in the collector as well as its supervised worker.
ENV ARCHIVE_DATA_DIR=/data ARCHIVE_PROFILE=canary RUST_LOG=info MALLOC_ARENA_MAX=2
STOPSIGNAL SIGTERM
CMD ["gtfsrt-archive", "run"]
