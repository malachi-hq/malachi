//! A client of one Malachi node's console API, for any interface that is not a browser.
//!
//! It draws nothing and knows no terminal, so a desktop shell can use it as it is. It reads, and
//! it makes a few changes, each only after the node said what it would do: see [`http`].
#![warn(missing_docs)]

pub mod catalog;
pub mod failure;
pub mod format;
#[rustfmt::skip]
mod generated;
pub mod http;
pub mod keymap;
pub mod listing;
pub mod live;
pub mod login;
pub mod payload;
pub mod rates;
pub mod scan;
pub mod sections;
mod sse;
pub mod text;
pub mod wire;

pub use generated::api;
