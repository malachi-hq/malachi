//! The colours, from the depth the terminal shows to the style of each thing drawn.
//!
//! Neither ratatui nor crossterm takes a colour down to what a terminal can show, and what an unable one makes of it
//! cannot be predicted. So the depth is settled here once, and everything drawn takes its colours from the palette of
//! that depth.

mod detect;
#[allow(missing_docs, unreachable_pub, clippy::doc_markdown, reason = "generated: each is named by its token")]
#[rustfmt::skip]
mod generated;
pub mod probe;

pub use detect::{Background, ColorMode, Depth, Environment, Scheme, SchemeMode};
pub use generated::{Palette, Surface};
use ratatui::style::{Modifier, Style};

use crate::state::{Glyphs, State};

/// How everything is drawn.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct Theme {
    /// The depth of colour.
    pub depth: Depth,
    /// Light or dark.
    pub scheme: Scheme,
    /// What the shapes are drawn with.
    pub glyphs: Glyphs,
    palette: Palette,
    surface: Option<Surface>,
}

impl Theme {
    /// The theme of a depth and a scheme.
    #[must_use]
    pub const fn new(depth: Depth, scheme: Scheme, background: Background, glyphs: Glyphs) -> Self {
        let (palette, surface) = match (depth, scheme) {
            (Depth::Truecolor, Scheme::Light) => (generated::TRUECOLOR_LIGHT, Some(generated::PAINTED_TRUECOLOR_LIGHT)),
            (Depth::Truecolor, Scheme::Dark) => (generated::TRUECOLOR_DARK, Some(generated::PAINTED_TRUECOLOR_DARK)),
            (Depth::Ansi256, Scheme::Light) => (generated::ANSI256_LIGHT, Some(generated::PAINTED_ANSI256_LIGHT)),
            (Depth::Ansi256, Scheme::Dark) => (generated::ANSI256_DARK, Some(generated::PAINTED_ANSI256_DARK)),
            (Depth::Ansi16, Scheme::Light) => (generated::ANSI16, Some(generated::PAINTED_ANSI16_LIGHT)),
            (Depth::Ansi16, Scheme::Dark) => (generated::ANSI16, Some(generated::PAINTED_ANSI16_DARK)),
            (Depth::None, _) => (generated::NONE, None),
        };
        let surface = match background {
            Background::Terminal => None,
            Background::Painted => surface,
        };
        Self { depth, scheme, glyphs, palette, surface }
    }

    /// What everything lies on.
    #[must_use]
    pub fn base(&self) -> Style {
        let (background, foreground) =
            self.surface.map_or((self.palette.background, self.palette.foreground), |surface| {
                (surface.background, surface.foreground)
            });
        Style::new().bg(background).fg(foreground)
    }

    /// What matters less: labels, units, what was not measured.
    #[must_use]
    pub fn muted(&self) -> Style {
        self.colorless(Style::new().fg(self.palette.muted_foreground), Modifier::DIM)
    }

    /// The lines around a panel.
    #[must_use]
    pub fn border(&self) -> Style {
        self.colorless(Style::new().fg(self.palette.border), Modifier::DIM)
    }

    /// The panel in focus, the section shown, a key.
    #[must_use]
    pub fn accent(&self) -> Style {
        self.colorless(Style::new().fg(self.palette.brand_accent), Modifier::BOLD)
    }

    /// The name of a panel or a column.
    #[must_use]
    pub fn title(&self) -> Style {
        Style::new().add_modifier(Modifier::BOLD)
    }

    /// The row the keys act on. One pair of colours for all of it: each colour reversed on its own would leave patches.
    #[must_use]
    pub fn selected(&self) -> Style {
        self.base().remove_modifier(Modifier::DIM).add_modifier(Modifier::REVERSED)
    }

    /// A state's shape. Its word stays in the colour of the text.
    #[must_use]
    pub const fn state(&self, state: State) -> Style {
        Style::new().fg(match state {
            State::Active => self.palette.state_active,
            State::Sealed => self.palette.state_sealed,
            State::Unknown => self.palette.state_unknown,
            State::Behind => self.palette.state_behind,
            State::Fenced => self.palette.state_fenced,
            State::Ahead => self.palette.state_ahead,
            State::Blocked => self.palette.state_blocked,
            State::Damaged => self.palette.state_damaged,
        })
    }

    /// The series of a chart, from 0.
    #[must_use]
    pub const fn series(&self, at: usize) -> Style {
        Style::new().fg(match at % 5 {
            0 => self.palette.chart_1,
            1 => self.palette.chart_2,
            2 => self.palette.chart_3,
            3 => self.palette.chart_4,
            _ => self.palette.chart_5,
        })
    }

    // without colours, weight does what a colour does
    fn colorless(&self, style: Style, weight: Modifier) -> Style {
        if self.depth == Depth::None { style.add_modifier(weight) } else { style }
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashSet;

    use serde_json::Value;

    use super::*;

    const DEPTHS: [Depth; 4] = [Depth::Truecolor, Depth::Ansi256, Depth::Ansi16, Depth::None];

    fn theme(depth: Depth, scheme: Scheme) -> Theme {
        Theme::new(depth, scheme, Background::Terminal, Glyphs::Unicode)
    }

    /// What the token file says a token is, in the words ratatui writes a colour with.
    fn token(snapshot: &Value, name: &str, depth: Depth, scheme: Scheme) -> String {
        let token = &snapshot["tokens"][name];
        let themed = &token[if scheme == Scheme::Light { "light" } else { "dark" }];
        match depth {
            Depth::Truecolor => {
                let channels = &themed["srgb8"];
                format!("{}({}, {}, {})", "Rgb", channels[0], channels[1], channels[2])
            }
            Depth::Ansi256 => format!("Indexed({})", themed["ansi256"]),
            Depth::Ansi16 => token["ansi16"]["ratatui"].as_str().unwrap().trim_start_matches("Color::").to_owned(),
            Depth::None => "Reset".to_owned(),
        }
    }

    #[test]
    fn everything_drawn_has_the_colour_of_its_token_at_every_depth() {
        let snapshot: Value =
            serde_json::from_str(include_str!("../../../../../docs/design/tokens.snapshot.json")).unwrap();
        for depth in DEPTHS {
            for scheme in [Scheme::Light, Scheme::Dark] {
                let theme = theme(depth, scheme);
                let shown = |style: Style| format!("{:?}", style.fg.unwrap());
                let expected = |name: &str| token(&snapshot, name, depth, scheme);
                for state in State::ALL {
                    let name = format!("state-{state:?}").to_lowercase();
                    assert_eq!(shown(theme.state(state)), expected(&name), "{name} {depth:?} {scheme:?}");
                }
                for at in 0..5 {
                    assert_eq!(shown(theme.series(at)), expected(&format!("chart-{}", at + 1)));
                }
                assert_eq!(shown(theme.muted()), expected("muted-foreground"));
                assert_eq!(shown(theme.border()), expected("border"));
                assert_eq!(shown(theme.accent()), expected("brand-accent"));
            }
        }
    }

    #[test]
    fn the_terminal_s_own_ground_shows_unless_it_is_painted() {
        for depth in DEPTHS {
            for scheme in [Scheme::Light, Scheme::Dark] {
                let own = theme(depth, scheme).base();
                assert_eq!(format!("{:?}{:?}", own.bg.unwrap(), own.fg.unwrap()), "ResetReset");
                let painted = Theme::new(depth, scheme, Background::Painted, Glyphs::Unicode).base();
                assert_eq!(own == painted, depth == Depth::None);
                assert_eq!(painted.bg == painted.fg, depth == Depth::None);
            }
        }
    }

    #[test]
    fn without_colours_weight_tells_things_apart() {
        let theme = theme(Depth::None, Scheme::Dark);
        let styles = [theme.muted(), theme.accent(), theme.selected()].map(|style| style.add_modifier);
        assert_eq!(styles.into_iter().collect::<HashSet<_>>().len(), 3);
    }
}
