# Contributor instructions

Use idiomatic, safe Rust and preserve protobuf field presence and unknown fields.
Run `cargo fmt --all --check`, `cargo clippy --all-targets -- -D warnings`, and
`cargo test --locked` before publishing changes. Never commit credentials or live
agency payloads. Never enable raw deletion without verified committed coverage
and restore evidence. Deployment is a single collector replica with a persistent
volume; never run overlapping collectors against the same journal.

When available, apply `/Users/mmclean/.codex/skills/rust-style/SKILL.md`.
