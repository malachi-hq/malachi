//! What the terminal can show, from what it says of itself.

use super::probe::Answer;

/// The depth of colour asked for.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
#[allow(missing_docs, reason = "each is named by its depth")]
pub enum ColorMode {
    /// What the terminal can show.
    #[default]
    Auto,
    Truecolor,
    Ansi256,
    Ansi16,
    None,
}

impl ColorMode {
    /// Every mode, in the order they are offered.
    pub const ALL: [Self; 5] = [Self::Auto, Self::Truecolor, Self::Ansi256, Self::Ansi16, Self::None];

    /// The name it goes by in the settings and on the command line.
    #[must_use]
    pub const fn name(self) -> &'static str {
        match self {
            Self::Auto => "auto",
            Self::Truecolor => "truecolor",
            Self::Ansi256 => "256",
            Self::Ansi16 => "16",
            Self::None => "none",
        }
    }
}

/// How many colours are used.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[allow(missing_docs, reason = "each is named by its depth")]
pub enum Depth {
    Truecolor,
    Ansi256,
    Ansi16,
    None,
}

/// The theme asked for.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
#[allow(missing_docs, reason = "each is named by its theme")]
pub enum SchemeMode {
    /// The one the terminal's background asks for.
    #[default]
    Auto,
    Light,
    Dark,
}

impl SchemeMode {
    /// Every mode, in the order they are offered.
    pub const ALL: [Self; 3] = [Self::Auto, Self::Light, Self::Dark];

    /// The name it goes by in the settings and on the command line.
    #[must_use]
    pub const fn name(self) -> &'static str {
        match self {
            Self::Auto => "auto",
            Self::Light => "light",
            Self::Dark => "dark",
        }
    }
}

/// What everything lies on.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum Background {
    /// The terminal's own, with its transparency.
    #[default]
    Terminal,
    /// The theme's, and the theme's foreground with it.
    Painted,
}

impl Background {
    /// Both, in the order they are offered.
    pub const ALL: [Self; 2] = [Self::Terminal, Self::Painted];

    /// The name it goes by in the settings and on the command line.
    #[must_use]
    pub const fn name(self) -> &'static str {
        match self {
            Self::Terminal => "terminal",
            Self::Painted => "painted",
        }
    }
}

/// A theme.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[allow(missing_docs, reason = "each is named by its theme")]
pub enum Scheme {
    Light,
    Dark,
}

/// What the terminal says of itself in the environment.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Environment {
    /// `NO_COLOR`.
    pub no_color: String,
    /// `TERM`.
    pub term: String,
    /// `COLORTERM`.
    pub colorterm: String,
    /// `COLORFGBG`, which a few terminals set to the indexes of their foreground and background.
    pub colorfgbg: String,
    /// Whether what is drawn goes to a terminal.
    pub is_terminal: bool,
}

impl Environment {
    /// From `variable`, which reads a variable of the environment.
    #[must_use]
    pub fn read(variable: impl Fn(&str) -> Option<String>, is_terminal: bool) -> Self {
        let read = |name| variable(name).unwrap_or_default();
        Self {
            no_color: read("NO_COLOR"),
            term: read("TERM"),
            colorterm: read("COLORTERM"),
            colorfgbg: read("COLORFGBG"),
            is_terminal,
        }
    }

    /// Whether to ask the terminal itself. The Linux console prints a question it does not know instead of ignoring it.
    #[must_use]
    pub fn can_be_asked(&self) -> bool {
        self.is_terminal && !matches!(self.term.as_str(), "" | "dumb" | "linux")
    }

    /// The depth to use: what was asked for, or the most this terminal is known to show.
    #[must_use]
    pub fn depth(&self, mode: ColorMode, answer: &Answer) -> Depth {
        match mode {
            ColorMode::Truecolor => Depth::Truecolor,
            ColorMode::Ansi256 => Depth::Ansi256,
            ColorMode::None => Depth::None,
            ColorMode::Auto if !self.no_color.is_empty() || self.term == "dumb" || !self.is_terminal => Depth::None,
            ColorMode::Auto if matches!(self.colorterm.as_str(), "truecolor" | "24bit") => Depth::Truecolor,
            // the name says an indexed palette, and never more
            ColorMode::Auto if self.term.contains("256color") || answer.indexed => Depth::Ansi256,
            ColorMode::Ansi16 | ColorMode::Auto => Depth::Ansi16,
        }
    }

    /// The theme to use: what was asked for, or the one of the terminal's background. Dark when it does not say.
    #[must_use]
    pub fn scheme(&self, mode: SchemeMode, answer: &Answer) -> Scheme {
        // white, light grey: the indexes a light terminal gives its background
        let light = || matches!(self.colorfgbg.rsplit(';').next(), Some("7" | "15"));
        match mode {
            SchemeMode::Light => Scheme::Light,
            SchemeMode::Auto if answer.light.unwrap_or_else(light) => Scheme::Light,
            SchemeMode::Dark | SchemeMode::Auto => Scheme::Dark,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn terminal(variables: &[(&str, &str)]) -> Environment {
        let find =
            |name: &str| variables.iter().find(|(known, _)| *known == name).map(|(_, value)| (*value).to_owned());
        Environment::read(find, true)
    }

    fn depth(variables: &[(&str, &str)]) -> Depth {
        terminal(variables).depth(ColorMode::Auto, &Answer::default())
    }

    #[test]
    fn the_depth_follows_the_order_of_the_design() {
        let truecolor = ("COLORTERM", "truecolor");
        let xterm = ("TERM", "xterm-256color");
        assert_eq!(depth(&[truecolor, xterm]), Depth::Truecolor);
        assert_eq!(depth(&[("COLORTERM", "24bit"), ("TERM", "xterm")]), Depth::Truecolor);
        assert_eq!(depth(&[truecolor, xterm, ("NO_COLOR", "1")]), Depth::None);
        // empty is the same as absent
        assert_eq!(depth(&[truecolor, xterm, ("NO_COLOR", "")]), Depth::Truecolor);
        assert_eq!(depth(&[truecolor, ("TERM", "dumb")]), Depth::None);
        assert_eq!(depth(&[xterm]), Depth::Ansi256);
        assert_eq!(depth(&[("COLORTERM", "yes"), ("TERM", "screen-256color")]), Depth::Ansi256);
        assert_eq!(depth(&[("TERM", "xterm")]), Depth::Ansi16);
        assert_eq!(depth(&[]), Depth::Ansi16);
        let mut piped = terminal(&[truecolor, xterm]);
        piped.is_terminal = false;
        assert_eq!(piped.depth(ColorMode::Auto, &Answer::default()), Depth::None);
    }

    #[test]
    fn an_answer_of_the_terminal_raises_what_its_name_did_not_say() {
        let indexed = Answer { indexed: true, light: None };
        assert_eq!(terminal(&[("TERM", "xterm")]).depth(ColorMode::Auto, &indexed), Depth::Ansi256);
        assert_eq!(terminal(&[("TERM", "xterm"), ("NO_COLOR", "1")]).depth(ColorMode::Auto, &indexed), Depth::None);
    }

    #[test]
    fn what_was_asked_for_wins_over_everything() {
        let environment = terminal(&[("NO_COLOR", "1"), ("TERM", "dumb")]);
        let depths = ColorMode::ALL.map(|mode| environment.depth(mode, &Answer::default()));
        assert_eq!(depths, [Depth::None, Depth::Truecolor, Depth::Ansi256, Depth::Ansi16, Depth::None]);
        let light = Answer { light: Some(true), indexed: false };
        assert_eq!(environment.scheme(SchemeMode::Dark, &light), Scheme::Dark);
        assert_eq!(environment.scheme(SchemeMode::Light, &Answer::default()), Scheme::Light);
    }

    #[test]
    fn the_theme_is_the_one_of_the_background() {
        let scheme = |colorfgbg, light| {
            terminal(&[("COLORFGBG", colorfgbg)]).scheme(SchemeMode::Auto, &Answer { light, indexed: false })
        };
        assert_eq!(scheme("", None), Scheme::Dark);
        assert_eq!(scheme("0;15", None), Scheme::Light);
        assert_eq!(scheme("0;default;7", None), Scheme::Light);
        assert_eq!(scheme("15;0", None), Scheme::Dark);
        assert_eq!(scheme("0;15", Some(false)), Scheme::Dark);
        assert_eq!(scheme("15;0", Some(true)), Scheme::Light);
    }

    #[test]
    fn a_terminal_that_would_print_a_question_is_not_asked() {
        assert!(terminal(&[("TERM", "xterm")]).can_be_asked());
        for term in ["", "dumb", "linux"] {
            assert!(!terminal(&[("TERM", term)]).can_be_asked());
        }
    }

    #[test]
    fn every_name_is_its_own() {
        assert_eq!(ColorMode::ALL.map(ColorMode::name), ["auto", "truecolor", "256", "16", "none"]);
        assert_eq!(SchemeMode::ALL.map(SchemeMode::name), ["auto", "light", "dark"]);
        assert_eq!(Background::ALL.map(Background::name), ["terminal", "painted"]);
    }
}
