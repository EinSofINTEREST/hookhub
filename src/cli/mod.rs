pub mod daemon;
mod dlq;
mod secret;
mod show;
mod status;
mod sub;
mod tail;

use std::future::Future;
use std::io::Write;
use std::path::Path;

use anyhow::{Context, Result, bail};
use clap::{Args, Parser, Subcommand, ValueEnum};

use crate::client::Settings;
use crate::config::{Config, Dirs};

#[derive(Parser, Debug)]
#[command(
    name = "hookhub",
    version,
    about = "Change detector that relays events to local subscribers"
)]
pub struct Cli {
    #[command(subcommand)]
    pub command: Command,
}

#[derive(Subcommand, Debug)]
pub enum Command {
    /// Run the daemon in the foreground
    Daemon {
        /// Validate the configuration and exit
        #[arg(long)]
        check_config: bool,
    },
    /// Manage subscriptions
    #[command(subcommand)]
    Sub(SubCommand),
    /// Show one event
    Show {
        /// Event id or sequence number
        id: String,
        #[arg(long)]
        raw: bool,
    },
    /// Show daemon status
    Status,
    /// Manage dead letters
    #[command(subcommand)]
    Dlq(DlqCommand),
    /// Manage secrets
    #[command(subcommand)]
    Secret(SecretCommand),
    /// Stream events of a subscription
    Tail {
        name: String,
        /// Create the subscription if it does not exist
        #[arg(long)]
        create: bool,
        #[command(flatten)]
        filter: FilterArgs,
        /// Subscription lifetime when --create makes it, e.g. 90s, 30m, 2h, 7d
        #[arg(long, requires = "create")]
        ttl: Option<String>,
        #[arg(long, value_enum, default_value = "json")]
        format: TailFormat,
        #[arg(long)]
        once: bool,
        /// Seconds of failed requests before the daemon-unreachable status line
        #[arg(long, hide = true, default_value_t = 60, value_name = "SECS")]
        unreachable_after: u64,
    },
}

#[derive(Subcommand, Debug)]
pub enum SubCommand {
    /// Create a subscription
    Add {
        name: String,
        #[command(flatten)]
        sink: SinkArgs,
        // Outside the exclusive group: it pairs with --webhook, not against it.
        #[arg(
            long,
            value_name = "PATH",
            requires = "webhook",
            conflicts_with = "stream"
        )]
        secret_file: Option<String>,
        #[command(flatten)]
        filter: Box<FilterArgs>,
        #[arg(long)]
        ttl: Option<String>,
        #[arg(long)]
        replace: bool,
    },
    /// List subscriptions
    Ls,
    /// Remove a subscription
    Rm { name: String },
}

#[derive(Args, Debug)]
#[group(required = true, multiple = false)]
pub struct SinkArgs {
    #[arg(long)]
    pub stream: bool,
    #[arg(long, value_name = "URL", requires = "secret_file")]
    pub webhook: Option<String>,
}

#[derive(Args, Debug)]
pub struct FilterArgs {
    #[arg(long = "kind", value_name = "GLOB")]
    pub kinds: Vec<String>,
    #[arg(long, value_name = "GLOB")]
    pub resource: Option<String>,
    #[arg(long = "actor", value_name = "LOGIN")]
    pub actors: Vec<String>,
    #[arg(long = "exclude-actor", value_name = "LOGIN")]
    pub exclude_actors: Vec<String>,
    /// Do not exclude the token owner (@me)
    #[arg(long)]
    pub include_self: bool,
    #[arg(long, value_enum)]
    pub min_association: Option<Association>,
    #[arg(long = "allow-bot", value_name = "LOGIN")]
    pub allow_bots: Vec<String>,
    /// Ignore github.allowed_bots from the configuration
    #[arg(long)]
    pub no_default_bots: bool,
}

impl FilterArgs {
    fn is_empty(&self) -> bool {
        self.kinds.is_empty()
            && self.resource.is_none()
            && self.actors.is_empty()
            && self.exclude_actors.is_empty()
            && !self.include_self
            && self.min_association.is_none()
            && self.allow_bots.is_empty()
            && !self.no_default_bots
    }
}

#[derive(ValueEnum, Clone, Copy, Debug)]
#[value(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum Association {
    Owner,
    Member,
    Collaborator,
    Contributor,
    FirstTimeContributor,
    FirstTimer,
    None,
}

#[derive(ValueEnum, Clone, Copy, Debug)]
pub enum TailFormat {
    Json,
    Line,
}

#[derive(Subcommand, Debug)]
pub enum DlqCommand {
    /// List dead letters
    Ls {
        #[arg(long = "sub", value_name = "NAME")]
        subscription: Option<String>,
    },
    /// Retry one dead letter or all of a subscription
    Retry {
        #[arg(required_unless_present = "subscription")]
        id: Option<String>,
        #[arg(long = "sub", value_name = "NAME", conflicts_with = "id")]
        subscription: Option<String>,
    },
}

#[derive(Subcommand, Debug)]
pub enum SecretCommand {
    /// Generate a webhook secret file with mode 0600
    New { path: String },
}

pub fn run(cli: Cli) -> Result<()> {
    match cli.command {
        Command::Daemon { check_config: true } => {
            let dirs = Dirs::from_env(|k| std::env::var(k).ok())?;
            Config::load(&dirs)?;
            Ok(())
        }
        Command::Daemon {
            check_config: false,
        } => daemon::main(),
        Command::Dlq(DlqCommand::Ls { subscription }) => {
            with_settings(move |s| async move { dlq::ls(&s, subscription.as_deref()).await })
        }
        Command::Dlq(DlqCommand::Retry { id, subscription }) => {
            with_settings(move |s| async move {
                dlq::retry(&s, id.as_deref(), subscription.as_deref()).await
            })
        }
        Command::Secret(SecretCommand::New { path }) => secret::new(Path::new(&path)),
        Command::Sub(SubCommand::Add {
            name,
            sink,
            secret_file,
            filter,
            ttl,
            replace,
        }) => with_settings(move |s| async move {
            warn_bots_without_config(&filter, &s);
            let def = sub::Definition::new(
                &sink,
                secret_file.as_deref(),
                &filter,
                ttl.as_deref(),
                &s.config,
            )?;
            sub::add(&s, &name, &def, replace).await
        }),
        Command::Sub(SubCommand::Ls) => with_settings(|s| async move { sub::ls(&s).await }),
        Command::Sub(SubCommand::Rm { name }) => {
            with_settings(move |s| async move { sub::rm(&s, &name).await })
        }
        Command::Show { id, raw } => {
            with_settings(move |s| async move { show::run(&s, &id, raw).await })
        }
        Command::Status => with_settings(|s| async move { status::run(&s).await }),
        Command::Tail {
            name,
            create,
            filter,
            ttl,
            format,
            once,
            unreachable_after,
        } => {
            if !create && !filter.is_empty() {
                bail!("filter options only apply with --create");
            }
            with_settings(move |s| async move {
                warn_bots_without_config(&filter, &s);
                let def = match create {
                    true => Some(sub::Definition::stream(&filter, ttl.as_deref(), &s.config)?),
                    false => None,
                };
                let opts = tail::Options {
                    format,
                    once,
                    unreachable_after: std::time::Duration::from_secs(unreachable_after),
                };
                tail::run(&s, &name, def.as_ref(), &opts).await
            })
        }
    }
}

/// The daemon fills `allowed_bots` from its own config only when the field is absent; once
/// `--allow-bot` sends it, the CLI's config is the only source of the default bots.
fn warn_bots_without_config(filter: &FilterArgs, s: &Settings) {
    if !filter.allow_bots.is_empty() && !filter.no_default_bots && !s.config_found {
        print_error(
            "hookhub: warning: no config file found; --allow-bot replaces the daemon's default bot list",
        );
    }
}

/// Writes one line to stderr.
pub fn print_error(line: &str) {
    // Nowhere is left to report a failed write to stderr, and it must not change the exit code.
    let _ = writeln!(std::io::stderr(), "{line}");
}

/// Writes one line to stdout. `Ok(false)` means the reader is gone (`| head`, Monitor stopped):
/// a normal end, not an error, so callers stop writing and exit 0.
pub(crate) fn print_line(line: &str) -> Result<bool> {
    write_line(&mut std::io::stdout().lock(), line)
}

fn write_line(w: &mut impl std::io::Write, line: &str) -> Result<bool> {
    match writeln!(w, "{line}").and_then(|()| w.flush()) {
        Ok(()) => Ok(true),
        Err(e) if e.kind() == std::io::ErrorKind::BrokenPipe => Ok(false),
        Err(e) => Err(crate::client::Error::Failed(format!("cannot write to stdout: {e}")).into()),
    }
}

/// Resolves where the daemon is and runs `f` on a single-threaded runtime.
fn with_settings<F, Fut>(f: F) -> Result<()>
where
    F: FnOnce(Settings) -> Fut,
    Fut: Future<Output = Result<()>>,
{
    let settings = Settings::from_env(|k| std::env::var(k))?;
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .context("cannot start the async runtime")?;
    rt.block_on(f(settings))
}

#[cfg(test)]
mod tests {
    use std::io::{self, ErrorKind, Write};

    use super::write_line;

    struct Failing(ErrorKind);

    impl Write for Failing {
        fn write(&mut self, _: &[u8]) -> io::Result<usize> {
            Err(self.0.into())
        }
        fn flush(&mut self) -> io::Result<()> {
            Ok(())
        }
    }

    #[test]
    fn closed_stdout_ends_quietly_other_write_errors_exit_one() {
        let mut buf = Vec::new();
        assert!(write_line(&mut buf, "a").unwrap());
        assert_eq!(buf, b"a\n");
        assert!(!write_line(&mut Failing(ErrorKind::BrokenPipe), "a").unwrap());
        let err = write_line(&mut Failing(ErrorKind::StorageFull), "a").unwrap_err();
        let typed = err.downcast_ref::<crate::client::Error>().unwrap();
        assert_eq!(typed.exit_code(), 1);
    }
}
