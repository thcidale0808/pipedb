//! Owned by task 2. `Session` and `Settings` are also used by task 3.

pub const SERVER_VERSION: &str = "16.0 (pipedb)";
pub const DATABASE_NAME: &str = "pipedb";
pub const USER_NAME: &str = "pipedb";

/// The names a client connected with.
#[derive(Debug, Clone)]
pub struct Session {
    pub database: String,
    pub user: String,
}

impl Default for Session {
    fn default() -> Self {
        Self {
            database: DATABASE_NAME.into(),
            user: USER_NAME.into(),
        }
    }
}

pub struct Settings;

impl Settings {
    /// Postgres spelling and value of a setting; `name` is case-insensitive.
    pub fn find(_name: &str, _session: &Session) -> Option<(&'static str, String)> {
        todo!("task 2")
    }
}
