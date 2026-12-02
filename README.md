# hookhub

Change detector — receives events (GitHub first; Notion · Google Docs later) and relays them to registered callbacks.

Design: [docs/design.md](docs/design.md)

## Status

Early skeleton. Only configuration loading and validation work today:

```sh
HOOKHUB_CONFIG=./config.toml hookhub daemon --check-config   # exit 0 if valid, 2 otherwise
```

The daemon itself and `dlq` are not implemented yet (exit code 2). The CLI commands below talk to a running daemon's API.

Configuration is read from `$HOOKHUB_CONFIG`, else `${XDG_CONFIG_HOME:-~/.config}/hookhub/config.toml`. Unknown keys, out-of-range values, a non-loopback `api.bind` and token files readable by group or others are rejected.

## CLI

```sh
hookhub sub add NAME (--stream | --webhook URL --secret-file PATH) [filter options] [--ttl 2h] [--replace]
hookhub sub ls | sub rm NAME
hookhub show (ID | SEQ) [--raw]          # pretty JSON
hookhub status                           # pretty JSON; warns on stderr if the daemon version differs
hookhub secret new PATH                  # whsec_ secret in a new 0600 file; never overwrites
hookhub tail NAME [--create [filter options] [--ttl 2h]] [--format json|line] [--once]
```

Filter options: `--kind GLOB`… `--resource GLOB` `--actor LOGIN`… `--exclude-actor LOGIN`… `--include-self` `--min-association LEVEL` `--allow-bot LOGIN`… `--no-default-bots`. `--ttl` takes `90s`, `30m`, `2h`, `7d` or plain seconds.

`--allow-bot` sends the full bot list: `github.allowed_bots` from the CLI's own configuration file plus the given logins (only the given ones with `--no-default-bots`). If the CLI finds no configuration file, the daemon's default bots are not included; the CLI warns about this.

`sub add` and `sub ls` print one line per subscription, tab separated: name, sink type, cursor_seq, ttl_secs, last_used_at, watched repos (comma separated), and `error` if the last delivery failed. A missing value is `-`.

`tail` prints one event per line (`json`: the event object; `line`: `#<seq> <kind> <owner>/<repo>#<n> <actor>(<association>) <review state or check result>: <body>`). It acks an event only after printing it, so a killed `tail` gets the last batch again. If the daemon is unreachable it keeps retrying and, after 60 s, prints one `hookhub-status daemon-unreachable …` line (`{"status":"daemon_unreachable",…}` in json), then `hookhub-status daemon-reachable` when it is back. `--once` prints the backlog, acks it and exits.

The CLI finds the daemon through `HOOKHUB_API_URL` (loopback `http://` only), else `api.bind`/`api.port` from the configuration (default `http://127.0.0.1:8790`); the token through `HOOKHUB_API_TOKEN_FILE`, else `api.token_file`, else `${XDG_STATE_HOME:-~/.local/state}/hookhub/api-token`. A configuration file is optional for the CLI (but a path given in `HOOKHUB_CONFIG` must exist); the CLI uses only its `[api]` part, so the GitHub token file need not exist. The CLI ignores proxy variables and does not follow redirects.

Exit codes: 0 success, 1 daemon error (5xx) or other transport failure, 2 argument or configuration error, 3 daemon not reachable, 4 API rejected the request (4xx, message on stderr), 5 authentication failed (401).

## Build

Requires the toolchain pinned in `rust-toolchain.toml` (installed by rustup), plus `cargo-nextest` and `cargo-llvm-cov` for the test targets.

```sh
cargo build --release
make check      # fmt + lint (clippy -D warnings) + tests
make coverage   # tests with a line-coverage gate (COVERAGE_MIN, default 70)
```
