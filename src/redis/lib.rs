//! Redis wire-protocol support for Invar.
//!
//! Mirrors the Go `redis` package: a Tokio TCP listener ([`listener`]), the
//! RESP codec ([`resp`]), command dispatch ([`commands`]), and the shared
//! per-connection plumbing ([`common`]).

pub mod analyze;
pub mod bitmap;
pub mod bloom;
pub mod commands;
pub mod common;
pub mod conn;
pub mod hash;
pub mod hll;
pub mod http;
pub mod json;
pub mod keys;
pub mod list;
pub mod listener;
pub mod pattern;
pub mod pubsub;
pub mod resp;
pub mod server;
pub mod set;
pub mod strings;
pub mod zset;

mod script;
mod stream;
#[cfg(test)]
pub mod testutil;
#[cfg(test)]
mod watch_tests;

pub use common::session::DEFAULT_CONFLICT_RETRY_COUNT;
pub use common::{RedisStore, Session, WatchRegistry};
pub use http::HttpListener;
pub use listener::{ListenAddr, RedisListener};
pub use pubsub::PubSubRegistry;
pub use resp::{downgrade_to_resp2, Protocol, RespDecoder, RespError, RespValue};
