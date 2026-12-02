# hookhub

Change detector — receives events (GitHub first; Notion · Google Docs later) and relays them to registered callbacks.

Design: [docs/design.md](docs/design.md)

## Status

The daemon polls GitHub, serves the local API and delivers events to webhook subscriptions. Check a configuration without starting anything:

```sh
HOOKHUB_CONFIG=./config.toml hookhub daemon --check-config   # exit 0 if valid, 2 otherwise
```

The CLI commands below talk to a running daemon's API.

Configuration is read from `$HOOKHUB_CONFIG`, else `${XDG_CONFIG_HOME:-~/.config}/hookhub/config.toml`. Unknown keys, out-of-range values, a non-loopback `api.bind` and token files readable by group or others are rejected.

## CLI

```sh
hookhub sub add NAME (--stream | --webhook URL --secret-file PATH) [filter options] [--ttl 2h] [--replace]
hookhub sub ls | sub rm NAME
hookhub show (ID | SEQ) [--raw]          # pretty JSON
hookhub status                           # pretty JSON; warns on stderr if the daemon version differs
hookhub secret new PATH                  # whsec_ secret in a new 0600 file; never overwrites
hookhub tail NAME [--create [filter options] [--ttl 2h]] [--format json|line] [--once]
hookhub dlq ls [--sub NAME]
hookhub dlq retry (ID | --sub NAME)
```

Filter options: `--kind GLOB`… `--resource GLOB` `--actor LOGIN`… `--exclude-actor LOGIN`… `--include-self` `--min-association LEVEL` `--allow-bot LOGIN`… `--no-default-bots`. `--ttl` takes `90s`, `30m`, `2h`, `7d` or plain seconds.

`--allow-bot` sends the full bot list: `github.allowed_bots` from the CLI's own configuration file plus the given logins (only the given ones with `--no-default-bots`). If the CLI finds no configuration file, the daemon's default bots are not included; the CLI warns about this.

`sub add` and `sub ls` print one line per subscription, tab separated: name, sink type, cursor_seq, ttl_secs, last_used_at, watched repos (comma separated), and `error` if the last delivery failed. A missing value is `-`.

`tail` prints one event per line (`json`: the event object; `line`: `#<seq> <kind> <owner>/<repo>#<n> <actor>(<association>) <review state or check result>: <body>`). It acks an event only after printing it, so a killed `tail` gets the last batch again. If the daemon is unreachable it keeps retrying and, after 60 s, prints one `hookhub-status daemon-unreachable …` line (`{"status":"daemon_unreachable",…}` in json), then `hookhub-status daemon-reachable` when it is back. `--once` prints the backlog, acks it and exits.

A webhook subscription gets every matching event as a `POST` of the event JSON (what `tail --format json` prints), in `seq` order, signed per [Standard Webhooks](https://www.standardwebhooks.com/): headers `webhook-id` (the event `id`, the same on every retry — deduplicate on it), `webhook-timestamp` and `webhook-signature` (`v1,<base64 HMAC-SHA256>` keyed with the secret file, which is read on every attempt). Only 2xx counts as delivered; redirects are not followed. Other 4xx answers (except 408 and 429) move the event to the dead letters at once; anything else is retried after 1 s, 2 s, 4 s … (at most 5 min, or `Retry-After` seconds) for up to 8 attempts, then the event becomes a dead letter and the next one is sent. Delivery is at-least-once. The `seq` order holds for first deliveries only: a dead letter sent again with `dlq retry` arrives after the events that followed it.

`dlq ls` prints one dead letter per line, tab separated: id, subscription, event seq, event id, failed_at, reason. `dlq retry` makes one more attempt per dead letter in the background, one request at a time (a success removes the dead letter, a failure updates it and keeps its id; if the subscription is redefined while the attempt runs, its result is dropped and the dead letter stays as it was, even after a success) and prints how many were queued.

The CLI finds the daemon through `HOOKHUB_API_URL` (loopback `http://` only), else `api.bind`/`api.port` from the configuration (default `http://127.0.0.1:8790`); the token through `HOOKHUB_API_TOKEN_FILE`, else `api.token_file`, else `${XDG_STATE_HOME:-~/.local/state}/hookhub/api-token`. A configuration file is optional for the CLI (but a path given in `HOOKHUB_CONFIG` must exist); the CLI uses only its `[api]` part, so the GitHub token file need not exist. The CLI ignores proxy variables and does not follow redirects.

Exit codes: 0 success, 1 daemon error (5xx) or other transport failure, 2 argument or configuration error, 3 daemon not reachable, 4 API rejected the request (4xx, message on stderr), 5 authentication failed (401).

## Running as a service

`hookhub daemon` runs in the foreground, logs to stderr and stops cleanly on SIGTERM or SIGINT (a running GitHub poll finishes first; waiting long-polls are answered at once with no events, the daemon waits up to 10 s for other open requests and closes whatever is left when the process exits); it exits 2 when startup fails and 1 when it fails after startup. Only one daemon runs per state directory (`${XDG_STATE_HOME:-~/.local/state}/hookhub/daemon.lock`); a second one exits with code 2. hookhub does not install a service for you; the steps below are manual.

### 1. GitHub token

Create a fine-grained personal access token used only by hookhub, with read-only repository permissions on the repositories it should watch:

| Permission | Used for |
|---|---|
| Metadata | repository lookup (always required) |
| Pull requests | `pulls`, `pulls/{n}/reviews`, `pulls/comments` |
| Issues | `issues/comments` (pull request comments use this path too) |
| Actions | `actions/runs` |
| Checks | `commits/{sha}/check-runs` (not yet confirmed to be in the fine-grained permission list) |

Store it in a file only you can read:

```sh
mkdir -p ~/.config/hookhub
install -m 600 /dev/null ~/.config/hookhub/github-token
$EDITOR ~/.config/hookhub/github-token   # paste the token as the first line
```

The token is taken from, in order: `HOOKHUB_GITHUB_TOKEN`, `github.token_file` (first line; the file must not be readable by group or others), `github.token_command` (run without a shell, first line of its output; only when configured; its stderr goes to the daemon log). With none of them the daemon refuses to start (exit code 2). The token never appears in logs.

### 2. Configuration

`~/.config/hookhub/config.toml`, at minimum:

```toml
[github]
repos = ["owner/repo"]                          # always watched; subscriptions add more
token_file = "~/.config/hookhub/github-token"
```

Defaults: API on `127.0.0.1:8790`, API token created at `~/.local/state/hookhub/api-token` (mode 0600), database at `~/.local/state/hookhub/hookhub.db`, polling every 10–120 s, 30 days of retention. See [docs/design.md](docs/design.md) §9 for every key.

### 3. Run in the foreground

```sh
hookhub daemon --check-config && hookhub daemon
HOOKHUB_LOG=debug hookhub daemon   # log filter in tracing syntax, default "info"
```

### 4. systemd user service

`~/.config/systemd/user/hookhub.service`:

```ini
[Unit]
Description=hookhub change detector
After=network-online.target

[Service]
ExecStart=%h/.cargo/bin/hookhub daemon
Restart=on-failure
RestartSec=5

[Install]
WantedBy=default.target
```

```sh
systemctl --user daemon-reload
systemctl --user enable --now hookhub
systemctl --user status hookhub
journalctl --user -u hookhub -f          # logs
```

To keep the service running after you log out, enable lingering for your user. This changes the system's login configuration, so run it yourself; hookhub never does:

```sh
sudo loginctl enable-linger "$USER"
loginctl show-user "$USER" -p Linger     # expect Linger=yes
```

To change the log level under systemd, add `Environment=HOOKHUB_LOG=debug` to the `[Service]` section and restart.

## Build

Requires the toolchain pinned in `rust-toolchain.toml` (installed by rustup), plus `cargo-nextest` and `cargo-llvm-cov` for the test targets.

```sh
cargo build --release
make check      # fmt + lint (clippy -D warnings) + tests
make coverage   # tests with a line-coverage gate (COVERAGE_MIN, default 70)
```
