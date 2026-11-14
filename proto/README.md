# Vendored GTFS Realtime schema

`gtfs-realtime.proto` is an unmodified copy of the official Google Transit
schema at commit `474750a163088673df718838d4a1bb093391f9af`.
Its SHA-256 is `8feff2c5499e0ff08777e203e49ef702e07be0a8376b8bb2126add311a709299`.
The upstream Apache 2.0 license is in this directory.
[Upstream schema](https://github.com/google/transit/blob/474750a163088673df718838d4a1bb093391f9af/gtfs-realtime/proto/gtfs-realtime.proto)

The build uses the pure Rust `protobuf-codegen` parser with the vendored
file as input. The generated types preserve proto2 field presence and retain
unknown fields.
