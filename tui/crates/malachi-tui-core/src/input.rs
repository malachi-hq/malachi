//! What the operator does, as the interface sees it.

use std::fmt;

use crossterm::event::{Event as Raw, KeyCode, KeyEventKind, KeyModifiers, MouseButton, MouseEventKind};

/// A key, as it is written in the shared key file and shown in the help.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
#[allow(missing_docs, reason = "each is named as the key is")]
pub enum Key {
    Char(char),
    Ctrl(char),
    Alt(char),
    Enter,
    Esc,
    Tab,
    BackTab,
    Backspace,
    Delete,
    Up,
    Down,
    Left,
    Right,
    PageUp,
    PageDown,
    Home,
    End,
}

const NAMED: [(Key, &str, &str); 14] = [
    // the key, the name browsers give it, how it shows
    (Key::Char(' '), "Space", "Space"),
    (Key::Enter, "Enter", "Enter"),
    (Key::Esc, "Escape", "Esc"),
    (Key::Tab, "Tab", "Tab"),
    (Key::BackTab, "BackTab", "Shift+Tab"),
    (Key::Backspace, "Backspace", "Backspace"),
    (Key::Delete, "Delete", "Delete"),
    (Key::Up, "ArrowUp", "Up"),
    (Key::Down, "ArrowDown", "Down"),
    (Key::Left, "ArrowLeft", "Left"),
    (Key::Right, "ArrowRight", "Right"),
    (Key::PageUp, "PageUp", "PgUp"),
    (Key::PageDown, "PageDown", "PgDn"),
    (Key::Home, "Home", "Home"),
];

impl Key {
    /// The key a name in the shared file stands for: the character itself, or the name a browser gives the key.
    #[must_use]
    pub fn named(name: &str) -> Option<Self> {
        let mut characters = name.chars();
        if let (Some(only), None) = (characters.next(), characters.next()) {
            return Some(Self::Char(only));
        }
        if name == "End" {
            return Some(Self::End);
        }
        NAMED.iter().find(|(_, browser, _)| *browser == name).map(|(key, ..)| *key)
    }

    fn of(code: KeyCode, modifiers: KeyModifiers) -> Option<Self> {
        Some(match code {
            KeyCode::Char(typed) if modifiers.contains(KeyModifiers::CONTROL) => Self::Ctrl(typed.to_ascii_lowercase()),
            KeyCode::Char(typed) if modifiers.contains(KeyModifiers::ALT) => Self::Alt(typed),
            KeyCode::Char(typed) => Self::Char(typed),
            KeyCode::Enter => Self::Enter,
            KeyCode::Esc => Self::Esc,
            KeyCode::Tab => Self::Tab,
            KeyCode::BackTab => Self::BackTab,
            KeyCode::Backspace => Self::Backspace,
            KeyCode::Delete => Self::Delete,
            KeyCode::Up => Self::Up,
            KeyCode::Down => Self::Down,
            KeyCode::Left => Self::Left,
            KeyCode::Right => Self::Right,
            KeyCode::PageUp => Self::PageUp,
            KeyCode::PageDown => Self::PageDown,
            KeyCode::Home => Self::Home,
            KeyCode::End => Self::End,
            _ => return None,
        })
    }
}

impl fmt::Display for Key {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        if let Some((.., shown)) = NAMED.iter().find(|(key, ..)| key == self) {
            return f.pad(shown);
        }
        match self {
            Self::Char(typed) => f.pad(typed.encode_utf8(&mut [0; 4])),
            Self::Ctrl(typed) => f.pad(&format!("Ctrl+{}", typed.to_ascii_uppercase())),
            Self::Alt(typed) => f.pad(&format!("Alt+{typed}")),
            _ => f.pad("End"),
        }
    }
}

/// Something the interface answers to.
#[derive(Clone, Debug, PartialEq)]
pub enum Event<M> {
    /// A key was pressed.
    Key(Key),
    /// Text was pasted, all of it at once, so none of it is taken for keys.
    Paste(String),
    /// The main button was pressed over a cell.
    Click {
        /// From the left, starting at 0.
        column: u16,
        /// From the top, starting at 0.
        row: u16,
    },
    /// The wheel turned over a cell.
    Wheel {
        /// From the left, starting at 0.
        column: u16,
        /// From the top, starting at 0.
        row: u16,
        /// Which way it turned.
        down: bool,
    },
    /// The terminal has another size.
    Resized,
    /// Something arrived from outside.
    Message(M),
    /// A second went by.
    Tick,
}

/// Turns what the terminal sends into events.
#[derive(Debug, Default)]
pub struct Input {
    // how much longer a late answer of the terminal is dropped for
    answer: u8,
}

// longer than any answer to what `theme::probe` asks
const ANSWER: u8 = 64;

impl Input {
    /// The event, if what the terminal sent is one.
    ///
    /// The terminal's answers to the questions asked at the start may come after the wait for them ended, and would be
    /// read as keys. What begins like one is dropped up to its end.
    pub fn read<M>(&mut self, raw: Raw) -> Option<Event<M>> {
        Some(match raw {
            Raw::Key(key) if key.kind != KeyEventKind::Release => {
                let key = Key::of(key.code, key.modifiers)?;
                if self.is_answer(key) {
                    return None;
                }
                Event::Key(key)
            }
            Raw::Paste(text) => Event::Paste(text),
            Raw::Resize(..) => Event::Resized,
            Raw::Mouse(mouse) => {
                let (column, row) = (mouse.column, mouse.row);
                match mouse.kind {
                    MouseEventKind::Down(MouseButton::Left) => Event::Click { column, row },
                    MouseEventKind::ScrollDown => Event::Wheel { column, row, down: true },
                    MouseEventKind::ScrollUp => Event::Wheel { column, row, down: false },
                    _ => return None,
                }
            }
            _ => return None,
        })
    }

    fn is_answer(&mut self, key: Key) -> bool {
        match key {
            Key::Alt(']') => self.answer = ANSWER,
            _ if self.answer == 0 => return false,
            Key::Alt('\\') | Key::Ctrl('g') => self.answer = 0,
            Key::Char(part) if part.is_ascii_hexdigit() || "rgb:;/".contains(part) => self.answer -= 1,
            _ => {
                self.answer = 0;
                return false;
            }
        }
        true
    }
}

#[cfg(test)]
mod tests {
    use crossterm::event::{KeyEvent, MouseEvent};
    use proptest::prelude::*;

    use super::*;

    fn press(code: KeyCode, modifiers: KeyModifiers) -> Raw {
        Raw::Key(KeyEvent::new(code, modifiers))
    }

    fn read(raw: Raw) -> Option<Event<()>> {
        Input::default().read(raw)
    }

    #[test]
    fn a_key_goes_by_the_name_of_the_shared_file_and_by_the_one_it_shows() {
        for (name, key, shown) in [
            ("1", Key::Char('1'), "1"),
            ("/", Key::Char('/'), "/"),
            ("Escape", Key::Esc, "Esc"),
            ("End", Key::End, "End"),
            ("PageDown", Key::PageDown, "PgDn"),
            ("Space", Key::Char(' '), "Space"),
        ] {
            assert_eq!(Key::named(name), Some(key));
            assert_eq!(key.to_string(), shown);
        }
        assert_eq!((Key::named(""), Key::named("F13")), (None, None));
        assert_eq!(format!("{:>7}|{}", Key::Ctrl('c'), Key::Alt('x')), " Ctrl+C|Alt+x");
    }

    #[test]
    fn what_the_terminal_sends_becomes_an_event() {
        assert_eq!(read(press(KeyCode::Char('q'), KeyModifiers::NONE)), Some(Event::Key(Key::Char('q'))));
        assert_eq!(read(press(KeyCode::Char('G'), KeyModifiers::SHIFT)), Some(Event::Key(Key::Char('G'))));
        assert_eq!(read(press(KeyCode::Char('C'), KeyModifiers::CONTROL)), Some(Event::Key(Key::Ctrl('c'))));
        assert_eq!(read(press(KeyCode::F(5), KeyModifiers::NONE)), None);
        let mut up = KeyEvent::new(KeyCode::Enter, KeyModifiers::NONE);
        up.kind = KeyEventKind::Release;
        assert_eq!(read(Raw::Key(up)), None);
        assert_eq!(read(Raw::Paste("1q".to_owned())), Some(Event::Paste("1q".to_owned())));
        assert_eq!(read(Raw::Resize(80, 24)), Some(Event::Resized));
        assert_eq!(read(Raw::FocusGained), None);
        let mouse = |kind| read(Raw::Mouse(MouseEvent { kind, column: 3, row: 4, modifiers: KeyModifiers::NONE }));
        assert_eq!(mouse(MouseEventKind::Down(MouseButton::Left)), Some(Event::Click { column: 3, row: 4 }));
        assert_eq!(mouse(MouseEventKind::ScrollUp), Some(Event::Wheel { column: 3, row: 4, down: false }));
        assert_eq!(mouse(MouseEventKind::ScrollDown), Some(Event::Wheel { column: 3, row: 4, down: true }));
        assert_eq!(mouse(MouseEventKind::Down(MouseButton::Right)), None);
    }

    #[test]
    fn a_late_answer_of_the_terminal_is_not_typed() {
        for end in [press(KeyCode::Char('g'), KeyModifiers::CONTROL), press(KeyCode::Char('\\'), KeyModifiers::ALT)] {
            let mut input = Input::default();
            assert_eq!(input.read::<()>(press(KeyCode::Char(']'), KeyModifiers::ALT)), None);
            for part in "11;rgb:1a1a/2b2b/3c3c".chars() {
                assert_eq!(input.read::<()>(press(KeyCode::Char(part), KeyModifiers::NONE)), None);
            }
            assert_eq!(input.read::<()>(end), None);
            assert_eq!(
                input.read::<()>(press(KeyCode::Char('1'), KeyModifiers::NONE)),
                Some(Event::Key(Key::Char('1')))
            );
        }
        // what no answer holds ends it: the operator typed Alt and a bracket
        let mut input = Input::default();
        input.read::<()>(press(KeyCode::Char(']'), KeyModifiers::ALT));
        assert_eq!(input.read::<()>(press(KeyCode::Char('q'), KeyModifiers::NONE)), Some(Event::Key(Key::Char('q'))));
    }

    proptest! {
        #[test]
        fn a_key_is_never_lost_for_good(typed in "[0-9a-z]{65,80}") {
            let mut input = Input::default();
            input.read::<()>(press(KeyCode::Char(']'), KeyModifiers::ALT));
            let last = typed.chars().filter_map(|part| input.read::<()>(press(KeyCode::Char(part), KeyModifiers::NONE))).last();
            prop_assert_eq!(last, typed.chars().last().map(|part| Event::Key(Key::Char(part))));
        }
    }
}
