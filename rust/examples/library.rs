use std::path::Path;

use pipedb::core::database::Database;
use pipedb::error::Result;
use pipedb::pg::catalog::Session;
use pipedb::types::Value;

fn main() -> Result<()> {
    std::fs::write(
        "events.csv",
        "ts,user,score\n3,cam,1.5\n4,ada,4.5\n5,bob,2.0\n",
    )?;

    // Creates the data directory if needed, and locks it.
    let db = Database::open(Path::new("library-data"))?;
    let columns = ["ts", "user", "score"].map(String::from);
    db.create_table(
        "events",
        &[("ts", "int"), ("user", "str"), ("score", "float")]
            .map(|(name, kind)| (name.to_string(), kind.to_string())),
        &["ts".to_string()],
    )?;
    db.insert_from_statement(
        "events",
        &columns,
        &[
            vec![Value::Int(2), Value::Str("bob".into()), Value::Float(3.0)],
            vec![Value::Int(1), Value::Str("ada".into()), Value::Float(2.5)],
        ],
    )?;
    println!(
        "{:?}",
        db.insert_from_file("events", Path::new("events.csv"), 2)?
    );

    for row in db.scan("events", Some(&columns[..2]))? {
        println!("{:?}", row?);
    }

    let result = db.execute(
        "SELECT user, score FROM events WHERE score >= $1 ORDER BY score DESC",
        &[Value::Float(2.5)],
        &Session::default(),
    )?;
    for row in result {
        println!("{:?}", row?);
    }

    db.close();
    Ok(())
}
