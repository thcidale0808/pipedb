//! Owned by task 4. The server (task 3) calls these instead of the Database.

use crate::core::database::Database;
use crate::error::Result;
use crate::pg::catalog::Session;
use crate::sql::engine::{Description, QueryResult};
use crate::types::Value;

pub fn execute(
    db: &Database,
    sql: &str,
    params: &[Value],
    session: &Session,
) -> Result<QueryResult> {
    db.execute(sql, params, session)
}

pub fn describe(db: &Database, sql: &str) -> Result<Description> {
    db.describe(sql)
}
