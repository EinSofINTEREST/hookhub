use std::process::ExitCode;

use clap::Parser;

fn main() -> ExitCode {
    // clap exits with 2 on argument errors, so every failure path shares the code.
    let cli = hookhub::cli::Cli::parse();
    match hookhub::cli::run(cli) {
        Ok(()) => ExitCode::SUCCESS,
        Err(err) => {
            eprintln!("hookhub: {err:#}");
            ExitCode::from(2)
        }
    }
}
