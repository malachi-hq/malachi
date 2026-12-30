//! What every screen of the terminal interface stands on: the event loop, focus, the router, the stack of modals, the
//! keymap and the theme.
//!
//! ratatui draws and nothing else, so all of this is Malachi's own. The state of an interface changes in one place,
//! [`App::update`], which does no input or output; what has to happen outside is an effect it answers with.
#![warn(missing_docs)]
#![cfg_attr(test, allow(clippy::unwrap_used, clippy::expect_used, clippy::indexing_slicing, clippy::panic))]

pub mod command;
pub mod hits;
pub mod input;
pub mod nav;
pub mod run;
pub mod state;
pub mod terminal;
pub mod theme;

pub use command::{Command, Keymap};
pub use hits::{Hits, Target};
pub use input::{Event, Key};
pub use run::{App, run};
pub use state::State;
pub use theme::Theme;
