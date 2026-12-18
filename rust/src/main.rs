use pipedb::error::Result;

mod cli;

fn main() -> Result<()> {
    let args: Vec<String> = std::env::args().skip(1).collect();
    match args.first().map(String::as_str) {
        Some("serve" | "demo") => cli::serve::run(&args),
        Some("sql") => cli::sql::run(&args[1..]),
        _ => cli::storage::run(&args),
    }
}
