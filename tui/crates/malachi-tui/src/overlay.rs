//! What shows over a screen, and what can be found by typing.

use malachi_client::text::SafeText;
use malachi_tui_core::Command;

use crate::change::Dialog;
use crate::line::Line;
use crate::page::Go;

/// Something over the screen, which hears the keys until it closes.
#[derive(Clone, Debug)]
pub(crate) enum Modal {
    /// A list narrowed by typing. What is chosen is known by what it does: what arrives while the list is open moves
    /// the places.
    Pick { what: Picks, line: Line, chosen: Option<Does> },
    /// The keys that work here, from this line on.
    Help { top: usize },
    /// The filter of the table in focus.
    Filter { line: Line },
    /// The name of the file a value goes to.
    Save { line: Line, topic: String, cursor: String },
    /// A change to a topic.
    Change(Box<Dialog>),
}

/// What there is to pick from.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Picks {
    Everything,
    Topics,
}

/// One thing to pick.
#[derive(Clone, Debug, PartialEq)]
pub(crate) struct Pick {
    /// What it is, or nothing where all are the same.
    pub kind: SafeText,
    pub name: SafeText,
    /// The key that does it without the palette.
    pub key: String,
    pub does: Does,
}

#[derive(Clone, Debug, PartialEq)]
pub(crate) enum Does {
    Run(Command),
    Go(Go),
    /// Has the sections about one topic be about this one.
    About(String),
}

/// Where the chosen one is among `picks`, or the first when there is none.
pub(crate) fn place_of(chosen: Option<&Does>, picks: &[Pick]) -> usize {
    chosen.and_then(|chosen| picks.iter().position(|pick| pick.does == *chosen)).unwrap_or(0)
}

/// The picks that match what was typed, the best first, and among equals in the order given.
pub(crate) fn matching(picks: Vec<Pick>, typed: &str) -> Vec<Pick> {
    let typed = typed.trim().to_lowercase();
    let score = |pick: &Pick| {
        let name = pick.name.to_lowercase();
        match () {
            () if typed.is_empty() => Some(0),
            () if name == typed => Some(0),
            () if name.starts_with(&typed) => Some(1),
            () if name.contains(&typed) => Some(2),
            () => None,
        }
    };
    let mut found: Vec<_> = picks.into_iter().filter_map(|pick| Some((score(&pick)?, pick))).collect();
    found.sort_by_key(|(score, _)| *score);
    found.into_iter().map(|(_, pick)| pick).collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_best_match_comes_first() {
        let pick = |name: &str| Pick {
            kind: SafeText::default(),
            name: SafeText::new(name),
            key: String::new(),
            does: Does::About(name.to_owned()),
        };
        let picks = || ["reorders", "orders-eu", "Orders", "clicks"].map(pick).to_vec();
        let names = |typed| matching(picks(), typed).iter().map(|pick| pick.name.to_string()).collect::<Vec<_>>();
        assert_eq!(names(" orders"), ["Orders", "orders-eu", "reorders"]);
        assert_eq!(names(""), ["reorders", "orders-eu", "Orders", "clicks"]);
        assert_eq!(names("payments"), [""; 0]);
    }
}
