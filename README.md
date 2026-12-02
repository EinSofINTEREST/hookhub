# hookhub

Change detector — receives events (GitHub first; Notion · Google Docs later) and relays them to registered callbacks.

Design: [docs/design.md](docs/design.md)

## Status

Early skeleton. Only configuration loading and validation work today:

```sh
HOOKHUB_CONFIG=./config.toml hookhub daemon --check-config   # exit 0 if valid, 2 otherwise
```

Every other subcommand parses its arguments and then exits with code 2 ("not implemented yet").

Configuration is read from `$HOOKHUB_CONFIG`, else `${XDG_CONFIG_HOME:-~/.config}/hookhub/config.toml`. Unknown keys, out-of-range values, a non-loopback `api.bind` and token files readable by group or others are rejected.

## Build

Requires the toolchain pinned in `rust-toolchain.toml` (installed by rustup), plus `cargo-nextest` and `cargo-llvm-cov` for the test targets.

```sh
cargo build --release
make check      # fmt + lint (clippy -D warnings) + tests
make coverage   # tests with a line-coverage gate (COVERAGE_MIN, default 70)
```
