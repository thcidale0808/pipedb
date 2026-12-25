//! Streams: the records an outside source sends, inserted into Tables as they arrive.
//!
//! A Kafka Stream commits the offsets of its records only once their rows are durable, so each
//! record is inserted at least once.

mod kafka;
pub mod record;
pub mod runner;
