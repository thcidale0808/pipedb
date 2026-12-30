//! Streams: the records an outside source sends, or the rows inserted into another Table, inserted
//! into Tables as they arrive.
//!
//! A Stream from a broker commits the offsets of its records only once their rows are durable, so
//! each record is inserted at least once. One from an SQS queue deletes its messages then, to the
//! same effect. One from a Table inserts each row exactly once.

mod kafka;
mod rabbitmq;
pub mod record;
pub mod runner;
mod source;
mod sqs;
