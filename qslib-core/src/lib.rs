#![cfg_attr(coverage_nightly, feature(coverage_attribute))]
//! SCPI parsing, framing, commands, and asynchronous connections.
//!
//! Domain types and data analysis remain in the `qslib` crate so binaries such
//! as `qslib-server` do not depend on Polars or EDS support.

pub mod com;
pub mod commands;
pub mod message_receiver;
pub mod parser;
pub mod protocol_validation;
#[cfg(feature = "serde")]
pub mod server_api;
