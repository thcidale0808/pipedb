use std::ffi::OsString;
use std::process::ExitCode;

mod cli;

fn main() -> ExitCode {
    // Arguments may be any bytes the operating system allows, not only UTF-8.
    let args: Vec<OsString> = std::env::args_os().skip(1).collect();
    let text = || -> Vec<String> {
        args.iter()
            .map(|arg| arg.to_string_lossy().into_owned())
            .collect()
    };
    let result = match args.first().and_then(|arg| arg.to_str()) {
        Some("sql") => cli::sql::run(&text()[1..]),
        Some("storage") => cli::storage::run(&text()),
        // `serve`, `demo`, and everything Python's command line would answer.
        _ => cli::serve::run(&args),
    };
    match result {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            eprintln!("{error}");
            ExitCode::FAILURE
        }
    }
}
