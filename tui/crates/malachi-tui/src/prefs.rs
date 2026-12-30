//! What the operator chose about the interface, and the file it is kept in. There is no secret in it.

use std::collections::BTreeMap;
use std::fs;
use std::io;
use std::path::{Path, PathBuf};

use malachi_client::catalog::Locale;
use malachi_client::format::Zone;
use malachi_tui_core::state::Glyphs;
use malachi_tui_core::theme::{ColorMode, SchemeMode};

/// One thing there is to choose.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) enum Choice {
    Theme,
    Background,
    Color,
    Glyphs,
    Mouse,
    Locale,
    Timezone,
}

impl Choice {
    pub(crate) const ALL: [Self; 7] =
        [Self::Theme, Self::Background, Self::Color, Self::Glyphs, Self::Mouse, Self::Locale, Self::Timezone];

    /// Its name in the file.
    pub(crate) const fn name(self) -> &'static str {
        match self {
            Self::Theme => "theme",
            Self::Background => "background",
            Self::Color => "color",
            Self::Glyphs => "glyphs",
            Self::Mouse => "mouse",
            Self::Locale => "locale",
            Self::Timezone => "timezone",
        }
    }

    /// The names of what can be chosen, in the order offered.
    pub(crate) fn options(self) -> Vec<&'static str> {
        match self {
            Self::Theme => SchemeMode::ALL.map(SchemeMode::name).into(),
            Self::Background => vec!["terminal", "painted"],
            Self::Color => ColorMode::ALL.map(ColorMode::name).into(),
            Self::Glyphs => Glyphs::ALL.map(Glyphs::name).into(),
            Self::Mouse => vec!["on", "off"],
            Self::Locale => std::iter::once("auto").chain(Locale::ALL.map(Locale::name)).collect(),
            Self::Timezone => vec!["utc", "local"],
        }
    }
}

/// Every choice made.
#[derive(Clone, Copy, Debug, Default, PartialEq)]
pub(crate) struct Prefs {
    pub theme: SchemeMode,
    /// Whether the background is painted, or the terminal's own.
    pub painted: bool,
    pub color: ColorMode,
    pub glyphs: Glyphs,
    pub mouse_off: bool,
    pub locale: Option<Locale>,
    pub local_time: bool,
}

impl Prefs {
    /// Which of the options of `choice` holds.
    pub(crate) fn at(self, choice: Choice) -> usize {
        let place = |found: Option<usize>| found.unwrap_or(0);
        match choice {
            Choice::Theme => place(SchemeMode::ALL.iter().position(|one| *one == self.theme)),
            Choice::Background => usize::from(self.painted),
            Choice::Color => place(ColorMode::ALL.iter().position(|one| *one == self.color)),
            Choice::Glyphs => place(Glyphs::ALL.iter().position(|one| *one == self.glyphs)),
            Choice::Mouse => usize::from(self.mouse_off),
            Choice::Locale => place(Locale::ALL.iter().position(|one| Some(*one) == self.locale).map(|at| at + 1)),
            Choice::Timezone => usize::from(self.local_time),
        }
    }

    /// Takes the option `at` of `choice`. One there is not changes nothing.
    pub(crate) fn set(&mut self, choice: Choice, at: usize) {
        match choice {
            Choice::Theme => self.theme = SchemeMode::ALL.get(at).copied().unwrap_or(self.theme),
            Choice::Background => self.painted = at == 1,
            Choice::Color => self.color = ColorMode::ALL.get(at).copied().unwrap_or(self.color),
            Choice::Glyphs => self.glyphs = Glyphs::ALL.get(at).copied().unwrap_or(self.glyphs),
            Choice::Mouse => self.mouse_off = at == 1,
            Choice::Locale => self.locale = at.checked_sub(1).and_then(|at| Locale::ALL.get(at)).copied(),
            Choice::Timezone => self.local_time = at == 1,
        }
    }

    /// Takes the option called `name`. False when there is none.
    pub(crate) fn set_named(&mut self, choice: Choice, name: &str) -> bool {
        let at = choice.options().iter().position(|option| *option == name);
        at.map(|at| self.set(choice, at)).is_some()
    }

    pub(crate) const fn zone(self) -> Zone {
        if self.local_time { Zone::Local } else { Zone::Utc }
    }

    fn read(text: &str) -> Option<Self> {
        let saved: BTreeMap<String, serde_json::Value> = serde_json::from_str(text).ok()?;
        let mut prefs = Self::default();
        // a name or an option this build does not know may be of a newer one, and leaves the default
        for choice in Choice::ALL {
            if let Some(name) = saved.get(choice.name()).and_then(serde_json::Value::as_str) {
                prefs.set_named(choice, name);
            }
        }
        Some(prefs)
    }

    fn written(self) -> String {
        let named = |choice: Choice| Some((choice.name(), *choice.options().get(self.at(choice))?));
        let chosen: BTreeMap<_, _> = Choice::ALL.into_iter().filter_map(named).collect();
        serde_json::to_string_pretty(&chosen).unwrap_or_default() + "\n"
    }
}

/// The file the choices are kept in, when this user has a place for it.
#[derive(Clone, Debug, Default)]
pub(crate) struct File {
    path: Option<PathBuf>,
}

impl File {
    /// `$XDG_CONFIG_HOME/malachi/tui.json`, or under `~/.config`. The specification has a relative path ignored.
    pub(crate) fn find(variable: impl Fn(&str) -> Option<String>) -> Self {
        let absolute = |name| variable(name).map(PathBuf::from).filter(|path| path.is_absolute());
        let home = absolute("XDG_CONFIG_HOME").or_else(|| Some(absolute("HOME")?.join(".config")));
        Self { path: home.map(|home| home.join("malachi").join("tui.json")) }
    }

    pub(crate) fn path(&self) -> Option<&Path> {
        self.path.as_deref()
    }

    /// The choices kept, or the defaults. False when there is a file and it cannot be read.
    pub(crate) fn load(&self) -> (Prefs, bool) {
        let Some(path) = &self.path else { return (Prefs::default(), true) };
        match fs::read_to_string(path) {
            Ok(text) => Prefs::read(&text).map_or((Prefs::default(), false), |prefs| (prefs, true)),
            Err(error) => (Prefs::default(), error.kind() == io::ErrorKind::NotFound),
        }
    }

    /// Keeps `prefs`. The file is replaced whole, so one that is interrupted leaves the old one.
    pub(crate) fn save(&self, prefs: Prefs) -> io::Result<()> {
        let path = self.path.as_ref().ok_or(io::ErrorKind::NotFound)?;
        if let Some(home) = path.parent() {
            fs::create_dir_all(home)?;
        }
        let new = path.with_extension(format!("json.{}", std::process::id()));
        fs::write(&new, prefs.written())?;
        fs::rename(&new, path)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn every_option_can_be_chosen_named_and_read_back() {
        for choice in Choice::ALL {
            for (at, name) in choice.options().into_iter().enumerate() {
                let mut prefs = Prefs::default();
                assert!(prefs.set_named(choice, name));
                assert_eq!(prefs.at(choice), at, "{choice:?} {name}");
                assert_eq!(Prefs::read(&prefs.written()), Some(prefs));
            }
            assert_eq!(Prefs::default().at(choice), 0, "the first offered is the default");
            let mut prefs = Prefs::default();
            assert!(!prefs.set_named(choice, "mauve"));
            assert_eq!(prefs, Prefs::default());
        }
        assert_eq!(Prefs { local_time: true, ..Prefs::default() }.zone(), Zone::Local);
    }

    #[test]
    fn what_a_file_says_that_is_not_known_is_left_out() {
        let read = Prefs::read(r#"{"theme":"dark","glyphs":"emoji","density":"compact","mouse":3}"#);
        assert_eq!(read, Some(Prefs { theme: SchemeMode::Dark, ..Prefs::default() }));
        assert_eq!(Prefs::read("[]"), None);
        assert_eq!(Prefs::read("{"), None);
    }

    #[test]
    fn the_file_is_where_the_system_keeps_such_files() {
        let at = |config: &str, home: &str| {
            let variable = |name: &str| {
                Some(if name == "HOME" { home } else { config }.to_owned()).filter(|value| !value.is_empty())
            };
            File::find(variable).path().map(|path| path.display().to_string())
        };
        assert_eq!(at("/c", "/h").as_deref(), Some("/c/malachi/tui.json"));
        assert_eq!(at("", "/h").as_deref(), Some("/h/.config/malachi/tui.json"));
        assert_eq!(at("relative", "/h").as_deref(), Some("/h/.config/malachi/tui.json"));
        assert_eq!(at("", ""), None);
        assert!(File::default().save(Prefs::default()).is_err());
        assert_eq!(File::default().load(), (Prefs::default(), true));
    }

    #[test]
    fn choices_are_kept_and_a_broken_file_is_told() {
        let home = std::env::temp_dir().join(format!("malachi-tui-prefs-{}", std::process::id()));
        let file = File::find(|name| (name == "HOME").then(|| home.display().to_string()));
        assert_eq!(file.load(), (Prefs::default(), true), "none was saved yet");
        let prefs = Prefs { painted: true, locale: Some(Locale::PtBr), ..Prefs::default() };
        file.save(prefs).unwrap();
        assert_eq!(file.load(), (prefs, true));
        fs::write(file.path().unwrap(), "{").unwrap();
        assert_eq!(file.load(), (Prefs::default(), false));
        assert_eq!(fs::read_dir(home.join(".config/malachi")).unwrap().count(), 1, "nothing is left beside it");
        fs::remove_dir_all(home).unwrap();
    }
}
