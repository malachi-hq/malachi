//! A line of text being typed.

use malachi_tui_core::Key;

/// The text, and where the next character goes.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(crate) struct Line {
    text: String,
    // counted in characters
    caret: usize,
}

/// Longer than anything there is to type here; a paste past it is cut.
const LONGEST: usize = 4096;

impl Line {
    pub(crate) fn new(text: &str) -> Self {
        let mut line = Self::default();
        line.insert(text);
        line
    }

    pub(crate) fn text(&self) -> &str {
        &self.text
    }

    pub(crate) fn caret(&self) -> usize {
        self.caret
    }

    /// Takes `key` when it is one that types or moves. Answers whether it was.
    pub(crate) fn press(&mut self, key: Key) -> bool {
        let length = self.text.chars().count();
        match key {
            Key::Char(typed) => self.insert(typed.encode_utf8(&mut [0; 4])),
            Key::Backspace if self.caret > 0 => {
                self.caret -= 1;
                self.remove();
            }
            Key::Delete if self.caret < length => self.remove(),
            Key::Left => self.caret = self.caret.saturating_sub(1),
            Key::Right => self.caret = (self.caret + 1).min(length),
            Key::Home | Key::Ctrl('a') => self.caret = 0,
            Key::End | Key::Ctrl('e') => self.caret = length,
            Key::Ctrl('u') => *self = Self::default(),
            Key::Backspace | Key::Delete => {}
            _ => return false,
        }
        true
    }

    /// Puts `text` in, on one line: what breaks a line, or a terminal would obey, is left out.
    pub(crate) fn insert(&mut self, text: &str) {
        let room = LONGEST.saturating_sub(self.text.chars().count());
        let typed: String = text.chars().filter(|char| !char.is_control()).take(room).collect();
        let at = self.at(self.caret);
        self.text.insert_str(at, &typed);
        self.caret += typed.chars().count();
    }

    fn remove(&mut self) {
        let at = self.at(self.caret);
        self.text.remove(at);
    }

    fn at(&self, caret: usize) -> usize {
        self.text.char_indices().nth(caret).map_or(self.text.len(), |(at, _)| at)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_line_is_typed_and_corrected() {
        let mut line = Line::default();
        for key in "ação".chars().map(Key::Char) {
            assert!(line.press(key));
        }
        assert_eq!((line.text(), line.caret()), ("ação", 4));
        for key in [Key::Left, Key::Backspace, Key::Home, Key::Delete, Key::Char('A'), Key::Left, Key::Left] {
            assert!(line.press(key));
        }
        assert_eq!((line.text(), line.caret()), ("Aço", 0));
        assert!(line.press(Key::Backspace));
        assert!(line.press(Key::End) && line.press(Key::Right) && line.press(Key::Delete));
        assert_eq!((line.text(), line.caret()), ("Aço", 3));
        assert!(!line.press(Key::Enter) && !line.press(Key::Tab));
        assert!(line.press(Key::Ctrl('u')));
        assert_eq!(line, Line::default());
    }

    #[test]
    fn a_paste_stays_on_one_line_and_within_bounds() {
        let mut line = Line::new("ad");
        line.press(Key::Left);
        line.insert("b\r\n\x1b[31mc");
        assert_eq!(line.text(), "ab[31mcd");
        line.insert(&"x".repeat(2 * LONGEST));
        assert_eq!(line.text().len(), LONGEST);
    }
}
