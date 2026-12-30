//! The states of the design system, each with a word, a shape and a colour, so that none is told by colour alone.

use malachi_client::catalog::Catalog;
use malachi_client::text::SafeText;

/// A state. The worst comes last: several at once show as the worst of them.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
#[allow(missing_docs, reason = "each is named by its word")]
pub enum State {
    Active,
    Sealed,
    Unknown,
    Behind,
    Fenced,
    Ahead,
    Blocked,
    Damaged,
}

/// Which characters the shapes are drawn with. Separate from the depth of colour: a terminal may have one and not the
/// other.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum Glyphs {
    /// Of a Nerd Font, which has to be installed: nothing can tell whether it is.
    Nerd,
    /// Of Unicode's geometric shapes and boxes.
    #[default]
    Unicode,
    /// Of ASCII alone.
    Ascii,
}

impl Glyphs {
    /// Every set, in the order they are offered.
    pub const ALL: [Self; 3] = [Self::Unicode, Self::Nerd, Self::Ascii];

    /// The name it goes by in the settings and on the command line.
    #[must_use]
    pub const fn name(self) -> &'static str {
        match self {
            Self::Nerd => "nerd",
            Self::Unicode => "unicode",
            Self::Ascii => "ascii",
        }
    }
}

impl State {
    /// Every state, from the best.
    pub const ALL: [Self; 8] = [
        Self::Active,
        Self::Sealed,
        Self::Unknown,
        Self::Behind,
        Self::Fenced,
        Self::Ahead,
        Self::Blocked,
        Self::Damaged,
    ];

    /// The state a word of the node's means for whoever is on call. A word this build does not know is unknown.
    #[must_use]
    pub fn of(word: &str) -> Self {
        match word {
            "active" | "alive" | "reserved" | "on" | "fresh" | "ok" | "current" | "formed" => Self::Active,
            "sealed" | "info" => Self::Sealed,
            "behind" | "suspect" | "extended" | "stale" => Self::Behind,
            "fenced" | "unreserved" | "paused" | "warning" => Self::Fenced,
            "ahead" => Self::Ahead,
            "blocked" => Self::Blocked,
            "damaged" | "failed" | "dead" | "lost" | "stuck" | "error" => Self::Damaged,
            _ => Self::Unknown,
        }
    }

    /// The worst state of several words, and unknown when there is none.
    #[must_use]
    pub fn worst<'a>(words: impl IntoIterator<Item = &'a str>) -> Self {
        words.into_iter().map(Self::of).max().unwrap_or(Self::Unknown)
    }

    /// Its shape, one cell wide in every set.
    #[must_use]
    pub const fn shape(self, glyphs: Glyphs) -> char {
        match (glyphs, self) {
            (Glyphs::Unicode, Self::Active) => '●',
            (Glyphs::Unicode, Self::Sealed) => '■',
            (Glyphs::Unicode, Self::Unknown) => '◌',
            (Glyphs::Unicode, Self::Behind) => '▼',
            (Glyphs::Unicode, Self::Fenced) => '◆',
            (Glyphs::Unicode, Self::Ahead) => '▲',
            (Glyphs::Unicode, Self::Blocked) => '▬',
            (Glyphs::Unicode, Self::Damaged) => '✗',
            (Glyphs::Ascii, Self::Active) => 'o',
            (Glyphs::Ascii, Self::Sealed) => '#',
            (Glyphs::Ascii, Self::Unknown) => '?',
            (Glyphs::Ascii, Self::Behind) => 'v',
            (Glyphs::Ascii, Self::Fenced) => '+',
            (Glyphs::Ascii, Self::Ahead) => '^',
            (Glyphs::Ascii, Self::Blocked) => '=',
            (Glyphs::Ascii, Self::Damaged) => 'x',
            // of Font Awesome's part, which kept its place from the second version of Nerd Fonts to the third
            (Glyphs::Nerd, Self::Active) => '\u{f111}',
            (Glyphs::Nerd, Self::Sealed) => '\u{f0c8}',
            (Glyphs::Nerd, Self::Unknown) => '\u{f059}',
            (Glyphs::Nerd, Self::Behind) => '\u{f0d7}',
            (Glyphs::Nerd, Self::Fenced) => '\u{f219}',
            (Glyphs::Nerd, Self::Ahead) => '\u{f0d8}',
            (Glyphs::Nerd, Self::Blocked) => '\u{f056}',
            (Glyphs::Nerd, Self::Damaged) => '\u{f057}',
        }
    }
}

/// A state's word in the reader's language, and the node's own word when the catalogue has none for it.
#[must_use]
pub fn word(catalog: &Catalog, word: &str) -> SafeText {
    let key = format!("state.{word}");
    SafeText::new(if catalog.has(&key) { catalog.text(&key) } else { word })
}

#[cfg(test)]
mod tests {
    use std::collections::HashSet;

    use malachi_client::catalog::Locale;

    use super::*;

    /// The words of a literal object in the console's source, each with what follows its colon.
    fn entries(source: &str, start: &str) -> Vec<(String, String)> {
        let body = source.split_once(start).unwrap().1.split_once("\n}").unwrap().0;
        let line = |line: &str| {
            let (word, value) = line.strip_prefix("  ")?.split_once(": ")?;
            word.chars().all(|part| part.is_ascii_lowercase()).then(|| (word.to_owned(), value.to_owned()))
        };
        body.lines().filter_map(line).collect()
    }

    #[test]
    fn every_word_means_what_it_means_in_the_console() {
        let source = include_str!("../../../../assets/src/components/malachi/state.tsx");
        let ranked: Vec<_> = entries(source, "const states = {").into_iter().map(|(word, _)| word).collect();
        let here: Vec<_> = State::ALL.iter().map(|state| format!("{state:?}").to_lowercase()).collect();
        assert_eq!(ranked, here);
        for (at, word) in ranked.iter().enumerate() {
            assert_eq!(State::of(word), State::ALL[at]);
        }
        let synonyms = entries(source, "const synonyms: Record<string, State> = {");
        assert!(synonyms.len() >= 20);
        for (word, state) in synonyms {
            assert_eq!(State::of(&word), State::of(state.trim_matches(['"', ','])), "{word}");
        }
    }

    #[test]
    fn several_show_as_the_worst() {
        assert_eq!(State::worst(["sealed", "behind"]), State::Behind);
        assert_eq!(State::worst(["dead", "alive", "of the future"]), State::Damaged);
        assert_eq!(State::worst([]), State::Unknown);
    }

    #[test]
    fn no_two_states_share_a_shape_and_ascii_is_ascii() {
        for glyphs in Glyphs::ALL {
            let shapes: HashSet<_> = State::ALL.iter().map(|state| state.shape(glyphs)).collect();
            assert_eq!(shapes.len(), State::ALL.len(), "{}", glyphs.name());
            assert_eq!(shapes.iter().all(char::is_ascii), glyphs == Glyphs::Ascii);
        }
    }

    #[test]
    fn a_state_has_its_word_in_every_language() {
        assert_eq!(&*word(Catalog::of(Locale::EnUs), "fenced"), "fenced");
        assert_eq!(&*word(Catalog::of(Locale::EnUs), "of the future\u{1b}"), "of the future\u{fffd}");
        for locale in Locale::ALL {
            for state in State::ALL {
                assert!(Catalog::of(locale).has(&format!("state.{}", format!("{state:?}").to_lowercase())));
            }
        }
    }
}
