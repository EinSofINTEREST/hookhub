# hookhub

Change detector — receives events (GitHub first; Notion · Google Docs later) and relays them to registered callbacks.

Design: [docs/design.md](docs/design.md) (Korean)

- [Install](#install) · [Quick start](#quick-start) · [Using it from Claude Code (Monitor)](#using-it-from-claude-code-monitor)
- [CLI](#cli) · [Running as a service](#running-as-a-service) · [Build and test](#build-and-test) · [Smoke test (manual)](#smoke-test-manual)

## Status

All v1 features are implemented: the daemon polls GitHub, serves the local API, delivers events to stream (`hookhub tail`) and signed webhook subscriptions, and keeps dead letters. Check a configuration without starting anything:

```sh
HOOKHUB_CONFIG=./config.toml hookhub daemon --check-config   # exit 0 if valid, 2 otherwise
```

Configuration is read from `$HOOKHUB_CONFIG`, else `${XDG_CONFIG_HOME:-~/.config}/hookhub/config.toml`. Unknown keys, out-of-range values, a non-loopback `api.bind` and token files readable by group or others are rejected. The CLI commands talk to a running daemon's API.

## Install

Requirements: Linux, [rustup](https://rustup.rs/) (the toolchain is pinned in `rust-toolchain.toml` and installed on first use), a C compiler (SQLite is bundled and compiled), and optionally the [GitHub CLI](https://cli.github.com/) for the `gh pr checks` step below.

```sh
git clone <this repository> && cd hookhub
cargo install --path .        # installs ~/.cargo/bin/hookhub; keep that directory on your PATH
hookhub --version
```

## Quick start

1. **Create a GitHub token file.** Make a read-only fine-grained personal access token used only by hookhub (permissions: [GitHub token](#1-github-token)) and store it where only you can read it:

   ```sh
   mkdir -p ~/.config/hookhub
   install -m 600 /dev/null ~/.config/hookhub/github-token
   $EDITOR ~/.config/hookhub/github-token   # paste the token as the first line
   ```

2. **Write a minimal configuration** (`~/.config/hookhub/config.toml`; every key: [Configuration](#2-configuration)):

   ```toml
   [github]
   repos = ["owner/repo"]
   token_file = "~/.config/hookhub/github-token"
   ```

3. **Start the daemon** in a terminal and leave it running (to keep it running in the background, see [Running as a service](#running-as-a-service)):

   ```sh
   hookhub daemon --check-config && hookhub daemon
   ```

4. **In another terminal, check that it answers.** `hookhub status` prints JSON with the daemon's version, the GitHub login of the token, the number of subscriptions, the watched repositories and the newest event `max_seq`. It finds the daemon and its API token on its own (the daemon creates `~/.local/state/hookhub/api-token` on first start).

   ```sh
   hookhub status
   ```

5. **Subscribe and watch events.** `tail --create` makes a subscription and prints its events, one line each, until you press Ctrl-C:

   ```sh
   hookhub tail try-it --create --resource 'github/owner/repo/pr/<n>' --format line --ttl 1h
   ```

   A subscription only gets events that happen after it is created. By default your own events (the token owner's) and events from authors below collaborator level are filtered out, so a first try needs a comment from someone else, or add `--include-self` to the command above to see your own. A line looks like this:

   ```text
   #1043 github.issue_comment.created owner/repo#12 reviewer(COLLABORATOR): looks good to me
   ```

   (`hookhub show 1043` prints the whole event.)

6. **Clean up.** Press Ctrl-C, then remove the subscription (otherwise it removes itself `--ttl` after its last use):

   ```sh
   hookhub sub rm try-it
   ```

## Using it from Claude Code (Monitor)

The use case hookhub was built for: a Claude Code session opens a PR, then waits for CI and review comments. Give Claude Code's Monitor this command; every line `tail` prints is one event, so each event becomes one Monitor notification:

```sh
hookhub tail claude-pr-<n> --create \
  --resource 'github/owner/repo/pr/<n>' \
  --kind 'github.pull_request_review.submitted' --kind 'github.issue_comment.created' \
  --kind 'github.pull_request_review_comment.created' --kind 'github.checks_completed' \
  --kind 'github.pull_request.merged' --kind 'github.pull_request.closed' \
  --ttl 2h --format line
```

(Put it on one line in Monitor.) Things to know:

- **The repository does not have to be in your configuration.** The subscription adds `owner/repo` to the watched set, up to `github.max_repos` (default 30), and it is dropped again when the subscription goes away.
- **One `tail` per subscription.** The cursor is shared by everything that reads a subscription, so two `tail` processes on the same name see overlapping or divided events (an event acked by one is skipped by the other). Use one name per PR and per Monitor.
- **Re-arming.** When Monitor stops the command (time limit, session end), run the same command again. The same name and definition resume after the last event that was printed; the last batch can arrive once more (at-least-once), so treat a repeated `#<seq>` as a duplicate. If the subscription was deleted by its TTL in the meantime, `--create` makes a new one, which starts from the events after that moment. Events in the gap are lost, so keep `--ttl` longer than any pause. The TTL counts from the last request of a `tail`, so a running `tail` keeps it alive. Running the same name with different options fails with exit code 4 (`tail` has no `--replace`; run `hookhub sub rm` first, or use `hookhub sub add … --replace`).
- **CI that finished before you subscribed is not delivered.** Right after Monitor is running, check the current state once, for example `gh pr checks <n>`. After that, `github.checks_completed` reports when all checks are done (one line, for example `#1044 github.checks_completed owner/repo#12 failure 7/10 success, 1 failure, 2 skipped`).
- **Default filter.** A subscription made with the options above does not receive: events by the token owner (`@me`; `--include-self` removes this), comments and reviews by authors below `COLLABORATOR` (`--min-association NONE` lets everyone in, or pick another level), and comments by bots unless their login is allowed (`--allow-bot LOGIN`, adds to `github.allowed_bots` of the configuration; `--no-default-bots` ignores the configuration's list). CI and PR state events (`checks_completed`, `pull_request.merged` / `closed`) have no author and always pass this filter. Filtered events are still stored; a subscription with looser options receives them.
- **Done with the PR?** `hookhub sub rm claude-pr-<n>`. If you forget, the subscription disappears `--ttl` after its last use.
- If the daemon is not running, `tail` keeps retrying; after 60 s it prints `hookhub-status daemon-unreachable …` and later `hookhub-status daemon-reachable` (see [CLI](#cli)).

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

## HTTP API

The daemon describes its `/v1` API itself: open `http://127.0.0.1:8790/docs` (your `api.bind`/`api.port`) in a browser for Swagger UI, or fetch the OpenAPI document from `/openapi.json`. Both are served without a token. To try requests from Swagger UI, click **Authorize** and paste the API token (the contents of the token file above).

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
| (none) | `commits/{sha}/check-runs` — fine-grained tokens offer no Checks permission; public repositories are readable without it (confirmed 2026-12-03), private repositories are unconfirmed |

Store it in a file only you can read (commands: [Quick start](#quick-start) step 1).

The token is taken from, in order: `HOOKHUB_GITHUB_TOKEN`, `github.token_file` (first line; the file must not be readable by group or others), `github.token_command` (run without a shell, first line of its output; only when configured; its stderr goes to the daemon log). With none of them the daemon refuses to start (exit code 2). The token never appears in logs.

### 2. Configuration

`~/.config/hookhub/config.toml`, at minimum the file from [Quick start](#quick-start) step 2. `repos` are always watched; subscriptions add more.

Defaults: API on `127.0.0.1:8790`, API token created at `~/.local/state/hookhub/api-token` (mode 0600), database at `~/.local/state/hookhub/hookhub.db`, polling every 10–120 s, 30 days of retention. See [docs/design.md](docs/design.md) §9 for every key.

### 3. Run in the foreground

```sh
hookhub daemon --check-config && hookhub daemon   # as in Quick start step 3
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

### 5. Docker Compose

`compose.yaml` builds the image and runs the daemon with your host user, mounting `~/.config/hookhub` (read-only) and `~/.local/state/hookhub` into the container at the same paths as on the host (the container's `HOME` is your `HOME`). A webhook subscription's `--secret-file` is opened by the daemon with the path you gave the CLI, so keep that file under `~/.config/hookhub`. Create both before the first start, otherwise Docker creates the missing directories owned by root:

```sh
# ~/.config/hookhub/config.toml must exist (Quick start step 2)
install -d -m 700 ~/.local/state/hookhub
HOOKHUB_UID=$(id -u) HOOKHUB_GID=$(id -g) docker compose up -d --build
docker compose logs -f     # logs
docker compose down        # stop
```

`HOOKHUB_UID` and `HOOKHUB_GID` must be set again on every `docker compose` command that creates the container (they default to 1000). A token in `.env` next to `compose.yaml` (`HOOKHUB_GITHUB_TOKEN=...`) is passed to the daemon; `github.token_file` under `~/.config/hookhub` works too. `github.token_command` runs inside the container, where only `hookhub` is installed, so a command such as `gh auth token` does not work there. The mounts use the default directories; if your shell sets `XDG_CONFIG_HOME` or `XDG_STATE_HOME`, change the host side of the two `volumes` entries to match, or the CLI will not find the daemon's API token.

The container uses host networking so the daemon can listen on the host's loopback (`api.bind` must stay a loopback address), which makes this Linux only. Do not run it together with the systemd service: both would use the same state directory lock and the same port.

## Build and test

Requires the toolchain pinned in `rust-toolchain.toml` (installed by rustup), plus `cargo-nextest` and `cargo-llvm-cov` for the test targets.

```sh
cargo build --release
make check      # fmt + lint (clippy -D warnings) + tests
make coverage   # tests with a line-coverage gate (COVERAGE_MIN, default 70)
```

## Smoke test (manual)

`tests/smoke.rs` calls the real GitHub API with a read-only token and one repository you can read (it checks response fields, that a 304 does not use rate limit, and whether `commits/{sha}/check-runs` is readable). It is marked `#[ignore]` and does not run in CI or in `make check`. Run it yourself:

```sh
HOOKHUB_SMOKE_TOKEN_FILE=~/.config/hookhub/github-token HOOKHUB_SMOKE_REPO=owner/repo make smoke   # = cargo test --test smoke -- --ignored --nocapture
```

The token can also come from `HOOKHUB_GITHUB_TOKEN` instead of `HOOKHUB_SMOKE_TOKEN_FILE`. `HOOKHUB_SMOKE_OUTSIDE_REPO=owner/other` (optional) is a private repository outside the token's repository selection, used to see whether GitHub answers 404 or 403 for it.
