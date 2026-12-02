use std::process::ExitCode;

use clap::Parser;

fn main() -> ExitCode {
    // clap exits with 2 on argument errors; untyped errors are argument or configuration errors too.
    let cli = hookhub::cli::Cli::parse();
    match hookhub::cli::run(cli) {
        Ok(()) => ExitCode::SUCCESS,
        Err(err) => {
            hookhub::cli::print_error(&format!("hookhub: {err:#}"));
            let code = err
                .downcast_ref::<hookhub::client::Error>()
                .map_or(2, hookhub::client::Error::exit_code);
            ExitCode::from(code)
        }
    }
}
