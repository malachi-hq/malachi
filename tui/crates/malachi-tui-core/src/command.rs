//! Everything the interface can be told to do, and the keys that tell it. The dispatcher, the help, the footer, the
//! command palette and the clicks all read this one table, so none of them can say what another does not do.

use std::collections::BTreeMap;

use malachi_client::sections::Section;

use crate::input::Key;

/// Something to do.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum Command {
    /// Go to a section.
    Go(Section),
    /// Filter the list in focus.
    Filter,
    /// Read the screen again.
    Refresh,
    /// Pause or resume the live view.
    Pause,
    /// Show the view before this one.
    PreviousView,
    /// Show the view after this one.
    NextView,
    /// Open what is selected.
    Open,
    /// Close the innermost thing that is open.
    Back,
    /// Focus the panel or field after this one.
    NextPanel,
    /// Focus the panel or field before this one.
    PreviousPanel,
    /// Select the row above.
    Up,
    /// Select the row below.
    Down,
    /// Go up one page.
    PageUp,
    /// Go down one page.
    PageDown,
    /// Select the first row.
    First,
    /// Select the last row.
    Last,
    /// Sort by the next column.
    Sort,
    /// Reverse the order.
    Reverse,
    /// Read one more page of the list.
    More,
    /// Choose the topic that the screens about one topic show.
    Topic,
    /// Send a record to the topic.
    Send,
    /// See the records of the topic.
    Records,
    /// Bind the topic to a policy.
    Bind,
    /// Delete the topic.
    Delete,
    /// Stop the search, or go on with it.
    Stop,
    /// Copy the key, the value or the header in focus.
    Copy,
    /// Save a record's value to a file.
    Save,
    /// Change the theme.
    Theme,
    /// Change the colour depth.
    Color,
    /// Change the shapes.
    Glyphs,
    /// Turn the mouse on or off.
    Mouse,
    /// Open the command palette.
    Palette,
    /// Show the help.
    Help,
    /// Leave.
    Quit,
}

const REST: [(Command, &str, &[Key]); 33] = [
    (Command::Filter, "settings.keymap.filter", &[]),
    (Command::Refresh, "tui.refresh", &[]),
    (Command::Pause, "settings.keymap.pause", &[]),
    (Command::PreviousView, "tui.view_previous", &[Key::Char('['), Key::Left]),
    (Command::NextView, "tui.view_next", &[Key::Char(']'), Key::Right]),
    (Command::Open, "tui.open", &[Key::Enter]),
    (Command::Back, "tui.back", &[Key::Esc]),
    (Command::NextPanel, "tui.panel_next", &[Key::Tab]),
    (Command::PreviousPanel, "tui.panel_previous", &[Key::BackTab]),
    (Command::Up, "tui.up", &[Key::Up, Key::Char('k')]),
    (Command::Down, "tui.down", &[Key::Down, Key::Char('j')]),
    (Command::PageUp, "tui.page_up", &[Key::PageUp]),
    (Command::PageDown, "tui.page_down", &[Key::PageDown]),
    (Command::First, "tui.first", &[Key::Char('g'), Key::Home]),
    (Command::Last, "tui.last", &[Key::Char('G'), Key::End]),
    (Command::Sort, "tui.sort", &[Key::Char('s')]),
    (Command::Reverse, "tui.sort_reverse", &[Key::Char('S')]),
    (Command::More, "tui.more", &[Key::Char('m')]),
    (Command::Topic, "tui.topic", &[Key::Char('t')]),
    (Command::Send, "send.record", &[Key::Char('n')]),
    (Command::Records, "tui.topic.records", &[Key::Char('v')]),
    (Command::Bind, "policy.bind", &[Key::Char('b')]),
    (Command::Delete, "topic.delete", &[Key::Char('d')]),
    (Command::Stop, "tui.search_stop", &[Key::Char('x')]),
    (Command::Copy, "tui.copy", &[Key::Char('y')]),
    (Command::Save, "tui.save", &[Key::Char('w')]),
    (Command::Theme, "tui.command.theme", &[]),
    (Command::Color, "tui.command.color", &[]),
    (Command::Glyphs, "tui.command.glyphs", &[]),
    (Command::Mouse, "tui.command.mouse", &[]),
    (Command::Palette, "palette.commands", &[Key::Char(':')]),
    (Command::Help, "tui.help", &[Key::Char('?')]),
    (Command::Quit, "tui.quit", &[Key::Char('q'), Key::Ctrl('c')]),
];

impl Command {
    /// Every command: the sections in their order, then the rest as the help lists them.
    pub fn all() -> impl Iterator<Item = Self> {
        Section::ALL.into_iter().map(Self::Go).chain(REST.iter().map(|(command, ..)| *command))
    }

    /// The catalogue key of what it does.
    #[must_use]
    pub fn label(self) -> &'static str {
        match self {
            Self::Go(section) => section.label(),
            // every other command is in the table, which a test holds
            other => REST.iter().find(|(command, ..)| *command == other).map_or("", |(_, label, _)| label),
        }
    }

    /// The action of the shared key file it is, for the ones every interface has.
    #[must_use]
    pub const fn shared(self) -> Option<&'static str> {
        match self {
            Self::Go(section) => Some(section.id()),
            Self::Filter => Some("filter"),
            Self::Refresh => Some("refresh"),
            Self::Pause => Some("pause"),
            _ => None,
        }
    }
}

/// Which key does what.
#[derive(Clone, Debug, PartialEq)]
pub struct Keymap {
    keys: Vec<(Key, Command)>,
}

impl Keymap {
    /// The shared keys, and this interface's own for what only a terminal has.
    ///
    /// The shared file rules: an own key it also uses is given up. An action it names that this build does not know,
    /// or a key that no terminal sends, is left out, so a newer file never stops the interface.
    #[must_use]
    pub fn new(shared: &BTreeMap<String, String>) -> Self {
        let mut keys: Vec<(Key, Command)> =
            Command::all().filter_map(|command| Some((Key::named(shared.get(command.shared()?)?)?, command))).collect();
        let taken: Vec<Key> = shared.values().filter_map(|name| Key::named(name)).collect();
        for (command, _, own) in REST {
            keys.extend(own.iter().filter(|key| !taken.contains(key)).map(|key| (*key, command)));
        }
        Self { keys }
    }

    /// What `key` does.
    #[must_use]
    pub fn command(&self, key: Key) -> Option<Command> {
        self.keys.iter().find(|(bound, _)| *bound == key).map(|(_, command)| *command)
    }

    /// The keys that do `command`, the one to show first.
    pub fn keys(&self, command: Command) -> impl Iterator<Item = Key> {
        self.keys.iter().filter(move |(_, bound)| *bound == command).map(|(key, _)| *key)
    }
}

impl Default for Keymap {
    fn default() -> Self {
        Self::new(&malachi_client::keymap::shared())
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashSet;

    use malachi_client::catalog::{Catalog, Locale};

    use super::*;

    fn with(action: &str, key: &str) -> BTreeMap<String, String> {
        let mut shared = malachi_client::keymap::shared();
        shared.insert(action.to_owned(), key.to_owned());
        shared
    }

    #[test]
    fn no_key_of_the_shared_file_is_one_of_ours() {
        let shared = malachi_client::keymap::shared();
        let taken: Vec<_> = shared.values().filter_map(|name| Key::named(name)).collect();
        assert_eq!(taken.len(), shared.len(), "the shared file has a key no terminal sends");
        for (command, _, own) in REST {
            for key in own {
                assert!(!taken.contains(key), "{key} is a shared key now, so give {command:?} another");
            }
        }
    }

    #[test]
    fn every_key_does_one_thing_and_every_shared_action_has_its_key() {
        let keymap = Keymap::default();
        let keys: HashSet<_> = keymap.keys.iter().map(|(key, _)| key).collect();
        assert_eq!(keys.len(), keymap.keys.len());
        for (action, name) in malachi_client::keymap::shared() {
            let command = keymap.command(Key::named(&name).unwrap());
            assert_eq!(command.and_then(Command::shared), Some(action.as_str()));
        }
        assert_eq!(keymap.command(Key::Char('0')), Some(Command::Go(Section::Settings)));
        assert_eq!(keymap.command(Key::Ctrl('c')), Some(Command::Quit));
        assert_eq!(keymap.command(Key::Char('Z')), None);
        assert_eq!(keymap.keys(Command::NextView).collect::<Vec<_>>(), [Key::Char(']'), Key::Right]);
    }

    #[test]
    fn a_newer_file_does_not_stop_this_build() {
        assert_eq!(Keymap::new(&with("of-the-future", "z")).command(Key::Char('z')), None);
        // the key goes to the shared action, even though this build cannot do it
        let keymap = Keymap::new(&with("of-the-future", "s"));
        assert_eq!(keymap.command(Key::Char('s')), None);
        let moved = Keymap::new(&with("pause", "k"));
        assert_eq!(moved.command(Key::Char('k')), Some(Command::Pause));
        assert_eq!(moved.keys(Command::Up).collect::<Vec<_>>(), [Key::Up]);
        assert_eq!(Keymap::new(&with("pause", "F13")).keys(Command::Pause).count(), 0);
    }

    #[test]
    fn every_command_says_what_it_does_in_every_language() {
        for command in Command::all() {
            for locale in Locale::ALL {
                assert!(Catalog::of(locale).has(command.label()), "{command:?} has no text in {locale:?}");
            }
        }
    }
}
