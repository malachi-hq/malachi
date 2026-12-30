//! Text being typed: one line of it, or several where a line can end.

use malachi_tui_core::Key;

/// The text, and where the next character goes.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(crate) struct Line {
    text: String,
    // counted in characters
    caret: usize,
    // whether it can have more than one line
    several: bool,
}

/// Longer than anything there is to type on one line; a paste past it is cut.
const LONGEST: usize = 4096;
/// As much as a request holds.
const LONGEST_OF_SEVERAL: usize = 64 * 1024;

impl Line {
    pub(crate) fn new(text: &str) -> Self {
        let mut line = Self::default();
        line.insert(text);
        line
    }

    /// A text that keeps the lines and the tabs of what is put in it.
    pub(crate) fn several() -> Self {
        Self { several: true, ..Self::default() }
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
            Key::Enter if self.several => {
                self.insert("\n");
            }
            Key::Up | Key::Down if self.several => return self.change_line(key == Key::Up),
            Key::Char(typed) => {
                self.insert(typed.encode_utf8(&mut [0; 4]));
            }
            Key::Backspace if self.caret > 0 => {
                self.caret -= 1;
                self.remove();
            }
            Key::Delete if self.caret < length => self.remove(),
            Key::Left => self.caret = self.caret.saturating_sub(1),
            Key::Right => self.caret = (self.caret + 1).min(length),
            Key::Home | Key::Ctrl('a') => self.caret -= self.place().1,
            Key::End | Key::Ctrl('e') => {
                let (line, column) = self.place();
                let whole = self.text.split('\n').nth(line).map_or(0, |line| line.chars().count());
                self.caret += whole - column;
            }
            Key::Ctrl('u') => *self = Self { several: self.several, ..Self::default() },
            Key::Backspace | Key::Delete => {}
            _ => return false,
        }
        true
    }

    /// Puts `text` in, and answers whether all of it went in. On one line, what breaks a line or a terminal would obey
    /// is left out, and what does not fit is cut. A text of several is what it is, so it goes in whole or not at all.
    pub(crate) fn insert(&mut self, text: &str) -> bool {
        let longest = if self.several { LONGEST_OF_SEVERAL } else { LONGEST };
        let room = longest.saturating_sub(self.text.chars().count());
        let (typed, all) = if self.several {
            // a terminal pastes the end of a line as the key that ends one
            let text = text.replace("\r\n", "\n").replace('\r', "\n");
            let fits = text.chars().count() <= room;
            (if fits { text } else { String::new() }, fits)
        } else {
            let typed: String = text.chars().filter(|char| !char.is_control()).take(room).collect();
            // the end of a line copied with it is no loss
            let all = typed.len() == text.trim_end_matches(['\r', '\n']).len();
            (typed, all)
        };
        let at = self.at(self.caret);
        self.text.insert_str(at, &typed);
        self.caret += typed.chars().count();
        all
    }

    /// The line the caret is on and how many characters of it are before the caret.
    pub(crate) fn place(&self) -> (usize, usize) {
        let before = self.text.get(..self.at(self.caret)).unwrap_or_default();
        let last = before.rsplit('\n').next().unwrap_or_default();
        (before.matches('\n').count(), last.chars().count())
    }

    // To the line above or below, as far into it as the caret is. False when there is none.
    fn change_line(&mut self, up: bool) -> bool {
        let (line, column) = self.place();
        let Some(to) = (if up { line.checked_sub(1) } else { Some(line + 1) }) else { return false };
        let lengths: Vec<usize> = self.text.split('\n').map(|line| line.chars().count()).collect();
        let Some(length) = lengths.get(to) else { return false };
        let before: usize = lengths.iter().take(to).map(|length| length + 1).sum();
        self.caret = before + column.min(*length);
        true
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
    fn a_text_of_several_lines_keeps_what_is_put_in_it() {
        let mut text = Line::several();
        assert!(text.insert("{\r\n\t\"a\": 1,\r}") && text.press(Key::Enter));
        assert_eq!((text.text(), text.place()), ("{\n\t\"a\": 1,\n}\n", (3, 0)));
        // up and down keep the column where the line is long enough
        assert!(text.press(Key::Up) && text.press(Key::Up) && text.press(Key::End));
        assert_eq!(text.place(), (1, 8));
        assert!(text.press(Key::Up));
        assert_eq!(text.place(), (0, 1));
        assert!(!text.press(Key::Up), "there is nothing above");
        assert!(text.press(Key::Down) && text.press(Key::Home));
        assert_eq!(text.place(), (1, 0));
        assert!(text.press(Key::Backspace));
        assert_eq!(text.text(), "{\t\"a\": 1,\n}\n");
        assert!(text.press(Key::Down) && text.press(Key::Down) && !text.press(Key::Down));
        // half a value would be another value
        assert!(!text.insert(&"x".repeat(LONGEST_OF_SEVERAL)));
        assert_eq!(text.text(), "{\t\"a\": 1,\n}\n");
        assert!(text.press(Key::Ctrl('u')) && text.press(Key::Enter));
        assert_eq!(text.text(), "\n");
    }

    #[test]
    fn a_paste_says_when_something_of_it_was_left_out() {
        let mut line = Line::default();
        assert!(line.insert("order-10\r\n"));
        assert!(!line.insert("a\tb") && !line.insert("a\nb"));
        assert!(!line.insert(&"x".repeat(LONGEST)));
        assert_eq!(line.place(), (0, LONGEST));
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
