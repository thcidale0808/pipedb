use pipedb::error::Result;

mod cli;

fn main() {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let result: Result<()> = match args.first().map(String::as_str) {
        Some("serve" | "demo") => cli::serve::run(&args),
        Some("sql") => cli::sql::run(&args[1..]),
        _ => cli::storage::run(&args),
    };
    if let Err(error) = result {
        eprintln!("{error}");
        std::process::exit(1);
    }
}
