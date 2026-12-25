use std::ffi::OsString;
use std::process::ExitCode;

mod cli;

fn main() -> ExitCode {
    // Arguments may be any bytes the operating system allows, not only UTF-8.
    let args: Vec<OsString> = std::env::args_os().skip(1).collect();
    match cli::serve::run(&args) {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            eprintln!("{error}");
            ExitCode::FAILURE
        }
    }
}
