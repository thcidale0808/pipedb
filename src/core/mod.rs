//! The storage core: Tables, Parts, the system logs and the lock on a data directory.

pub(crate) mod batch;
pub(crate) mod copy;
pub mod create;
mod csv;
pub mod database;
pub mod encoding;
mod fsync;
pub mod hooks;
pub mod insert;
pub mod jsonl;
pub mod lock;
pub mod merge;
pub mod part;
pub mod python;
pub mod remote;
pub mod scan;
pub mod staging;
pub mod stream;
pub mod system;
