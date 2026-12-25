# NextDWN

A lightweight, native, cross-platform download manager (Windows, Linux, macOS).
Rust, Tokio, reqwest with rustls — no web runtime, no HTTP API, no GUI yet.

## Status

Workspace skeleton only: shared task types and state-transition rules, plus the
`ndwn` CLI and `nwdd` daemon entry points. Downloading, storage, IPC, and plugins
are not implemented yet.

## Layout

| Crate | Purpose |
| --- | --- |
| `crates/nwd-types` | Shared types, errors, events |
| `crates/nwd-engine` | HTTP downloads, segments, disk writes |
| `crates/nwd-core` | Tasks, queue, scheduler, SQLite |
| `crates/nwd-proto` | IPC and plugin protocols |
| `crates/nwd-plugin` | Plugin host and SDK |
| `crates/nwd-daemon` | `nwdd` binary |
| `crates/nwd-cli` | `ndwn` binary |

## Build and test

Requires a Rust toolchain matching `rust-toolchain.toml` (rustfmt and clippy components).

```sh
cargo build --workspace
cargo build --release --workspace
cargo fmt --all -- --check
cargo clippy --workspace --all-targets -- -D warnings
cargo test --workspace
```

Run the binaries:

```sh
cargo run -p ndwn -- --version
cargo run -p nwdd -- --version
```

## License

GPL-3.0-or-later. See [LICENSE](LICENSE).
