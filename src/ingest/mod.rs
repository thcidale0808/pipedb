//! Accept records over HTTP from applications that have no SQL driver.
//!
//! A record is saved in a Staging Table and acknowledged. Only then does a Stream check it against
//! its target Table, and insert it there or record why not.

mod config;
mod http;
mod server;

pub use config::IngestConfig;
pub use server::IngestServer;
