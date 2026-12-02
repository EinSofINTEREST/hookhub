use anyhow::{Result, bail};
use clap::{Args, Parser, Subcommand, ValueEnum};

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
        #[arg(long, value_enum, default_value = "json")]
        format: TailFormat,
        #[arg(long)]
        once: bool,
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
        // Failing loudly keeps unimplemented commands from looking like they succeeded.
        _ => bail!("not implemented yet"),
    }
}
