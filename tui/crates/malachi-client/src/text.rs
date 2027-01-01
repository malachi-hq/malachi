//! Text that came from the node: what a producer, a user name or a proxy put there is data, and a terminal obeys some
//! data. Nothing of it reaches a screen but as [`SafeText`].

use std::borrow::Borrow;
use std::fmt;
use std::ops::Deref;

use serde::{Deserialize, Serialize};

/// Stands where a character that a terminal would obey, or that a reader would not see, was.
const REPLACED: char = '\u{fffd}';

/// A text of the node, exact. It shows itself only as [`SafeText`], so that formatting one is always safe; what goes
/// back to the node is asked for by name, with [`Text::raw`].
#[derive(Clone, Default, Deserialize, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize)]
pub struct Text(String);

impl Text {
    /// The text as the node sent it. For a request, a comparison or a file, never for a screen.
    #[must_use]
    pub fn raw(&self) -> &str {
        &self.0
    }

    /// Whether there is nothing in it.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    /// The text as a screen may show it, on one line.
    #[must_use]
    pub fn shown(&self) -> SafeText {
        SafeText::new(&self.0)
    }
}

impl From<&str> for Text {
    fn from(text: &str) -> Self {
        Self(text.to_owned())
    }
}

impl From<String> for Text {
    fn from(text: String) -> Self {
        Self(text)
    }
}

impl Borrow<str> for Text {
    fn borrow(&self) -> &str {
        &self.0
    }
}

impl fmt::Display for Text {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.shown().fmt(f)
    }
}

impl fmt::Debug for Text {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{:?}", &*self.shown())
    }
}

/// A text with nothing in it that a terminal obeys: no control character of either set, no escape, nothing that turns
/// the direction of writing, and nothing invisible. Each is replaced by a mark, so its presence shows.
///
/// ```
/// use malachi_client::text::SafeText;
///
/// assert_eq!(&*SafeText::new("a\x1b[2Jb"), "a\u{fffd}[2Jb");
/// ```
#[derive(Clone, Debug, Default, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct SafeText(String);

impl SafeText {
    /// `text` on one line: a line break or a tab in it becomes a space.
    #[must_use]
    pub fn new(text: &str) -> Self {
        Self(text.chars().map(safe).collect())
    }

    /// `text` over the lines it has, with each tab as four spaces.
    #[must_use]
    pub fn lines(text: &str) -> Vec<Self> {
        text.lines().map(|line| Self::new(&line.replace('\t', "    "))).collect()
    }
}

impl Deref for SafeText {
    type Target = str;

    fn deref(&self) -> &str {
        &self.0
    }
}

impl From<SafeText> for String {
    fn from(text: SafeText) -> Self {
        text.0
    }
}

impl fmt::Display for SafeText {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.pad(&self.0)
    }
}

fn safe(char: char) -> char {
    match char {
        '\t' | '\n' | '\r' => ' ',
        _ if char.is_control() || is_unseen(char) => REPLACED,
        _ => char,
    }
}

// What turns the direction of writing, joins, or takes no room: the default ignorable code points of Unicode, the line
// and paragraph separators, and the interlinear marks.
fn is_unseen(char: char) -> bool {
    matches!(char,
        '\u{00ad}' | '\u{034f}' | '\u{061c}' | '\u{115f}'..='\u{1160}' | '\u{17b4}'..='\u{17b5}'
        | '\u{180b}'..='\u{180f}' | '\u{200b}'..='\u{200f}' | '\u{2028}'..='\u{202e}' | '\u{2060}'..='\u{206f}'
        | '\u{3164}' | '\u{fe00}'..='\u{fe0f}' | '\u{feff}' | '\u{ffa0}' | '\u{fff0}'..='\u{fffb}'
        | '\u{1bca0}'..='\u{1bca3}' | '\u{1d173}'..='\u{1d17a}' | '\u{e0000}'..='\u{e0fff}')
}

#[cfg(test)]
mod tests {
    use proptest::prelude::*;

    use super::*;

    #[test]
    fn what_a_terminal_obeys_is_replaced_by_a_mark() {
        for (hostile, shown) in [
            ("\x1b[31mred\x1b[0m", "\u{fffd}[31mred\u{fffd}[0m"),
            ("\x1b]52;c;cGF5bG9hZA==\x07", "\u{fffd}]52;c;cGF5bG9hZA==\u{fffd}"),
            ("\u{9b}2J", "\u{fffd}2J"),
            ("a\u{202e}b", "a\u{fffd}b"),
            ("a\u{200b}b\x7f", "a\u{fffd}b\u{fffd}"),
            ("one\r\ntwo\tthree", "one  two three"),
            ("ação 日本", "ação 日本"),
        ] {
            assert_eq!(&*SafeText::new(hostile), shown);
            assert_eq!(Text::from(hostile).to_string(), shown);
            assert!(!format!("{:?}", Text::from(hostile)).contains('\x1b'));
        }
    }

    #[test]
    fn a_text_goes_back_to_the_node_as_it_came() {
        let text = Text::from(String::from("a\x1bb"));
        assert_eq!(text.raw(), "a\x1bb");
        assert!(!text.is_empty() && Text::default().is_empty());
    }

    #[test]
    fn a_text_of_several_lines_keeps_them() {
        let lines: Vec<String> = SafeText::lines("{\n\t\"a\": 1\r\n}").into_iter().map(String::from).collect();
        assert_eq!(lines, ["{", "    \"a\": 1", "}"]);
        assert_eq!(format!("{:>4}", SafeText::new("ab")), "  ab");
    }

    proptest! {
        #[test]
        fn nothing_a_terminal_obeys_ever_passes(text in any::<String>()) {
            for line in SafeText::lines(&text).into_iter().chain([SafeText::new(&text)]) {
                prop_assert!(!line.chars().any(|char| char.is_control() || is_unseen(char)));
            }
        }
    }
}
