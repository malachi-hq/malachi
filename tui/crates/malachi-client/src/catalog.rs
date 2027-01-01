//! The texts of the interface, in every language, from the catalogues the web console reads: `mix
//! malachi.console.export` writes both from one table, so the two interfaces cannot say different things.

use std::collections::BTreeMap;
use std::fmt::{Display, Write as _};
use std::sync::LazyLock;

use crate::api::Problem;
use crate::text::SafeText;
use crate::wire::Int;

/// A language the interface speaks.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum Locale {
    /// English.
    EnUs,
    /// Brazilian Portuguese.
    PtBr,
}

impl Locale {
    /// Every language.
    pub const ALL: [Self; 2] = [Self::EnUs, Self::PtBr];

    /// Its name in the API and in a file of preferences.
    #[must_use]
    pub const fn name(self) -> &'static str {
        match self {
            Self::EnUs => "en_US",
            Self::PtBr => "pt_BR",
        }
    }

    /// The language called `name`, exactly.
    #[must_use]
    pub fn named(name: &str) -> Option<Self> {
        Self::ALL.into_iter().find(|locale| locale.name() == name)
    }

    /// The one to use: what the operator chose, else what the account has, else what the system speaks (`LANG`).
    #[must_use]
    pub fn resolve(chosen: Option<Self>, account: Option<&str>, system: &str) -> Self {
        let spoken = if system.to_ascii_lowercase().starts_with("pt") { Self::PtBr } else { Self::EnUs };
        chosen.or_else(|| Self::named(account?)).unwrap_or(spoken)
    }
}

/// The texts of one language.
#[derive(Debug)]
pub struct Catalog {
    locale: Locale,
    texts: BTreeMap<String, String>,
}

static EN_US: LazyLock<Catalog> =
    LazyLock::new(|| Catalog::read(Locale::EnUs, include_str!("../../../../assets/src/generated/i18n/en_US.json")));
static PT_BR: LazyLock<Catalog> =
    LazyLock::new(|| Catalog::read(Locale::PtBr, include_str!("../../../../assets/src/generated/i18n/pt_BR.json")));

/// The values a text is filled with, by the name of their place.
pub type Values<'a> = &'a [(&'a str, &'a dyn Display)];

impl Catalog {
    /// The texts of `locale`.
    #[must_use]
    pub fn of(locale: Locale) -> &'static Self {
        match locale {
            Locale::EnUs => &EN_US,
            Locale::PtBr => &PT_BR,
        }
    }

    // The files are part of the binary and a test reads both, so an unreadable one never ships; it would show keys.
    fn read(locale: Locale, json: &str) -> Self {
        Self { locale, texts: serde_json::from_str(json).unwrap_or_default() }
    }

    /// Its language.
    #[must_use]
    pub fn locale(&self) -> Locale {
        self.locale
    }

    /// Whether there is a text for `key`.
    #[must_use]
    pub fn has(&self, key: &str) -> bool {
        self.texts.contains_key(key)
    }

    /// The text of `key`. A key with no text shows as itself, so what is missing is seen.
    #[must_use]
    pub fn text<'a>(&'a self, key: &'a str) -> &'a str {
        self.texts.get(key).map_or(key, String::as_str)
    }

    /// The text of `key` with its places filled. One pass, as on the node: a value is never read for places of its
    /// own, and whatever it holds is made safe to show.
    #[must_use]
    pub fn fill(&self, key: &str, values: Values<'_>) -> SafeText {
        let mut filled = String::new();
        let mut rest = self.text(key);
        while let Some((before, after)) = rest.split_once("%{") {
            filled.push_str(before);
            let place = after.split_once('}').and_then(|(name, after)| {
                let (_, value) = values.iter().find(|(known, _)| *known == name)?;
                Some((value, after))
            });
            if let Some((value, after)) = place {
                let _ = write!(filled, "{value}");
                rest = after;
            } else {
                filled.push_str("%{");
                rest = after;
            }
        }
        filled.push_str(rest);
        SafeText::new(&filled)
    }

    /// What a refusal says, filled with what it carries.
    #[must_use]
    pub fn problem(&self, problem: &Problem) -> SafeText {
        let wait = problem.retry_after_ms.unwrap_or(0).max(0);
        let seconds = (wait + 999) / 1000;
        let mut values: Vec<(&str, &dyn Display)> =
            vec![("retry_after_ms", &wait), ("seconds", &seconds), ("status", &problem.status)];
        if let Some(role) = &problem.role {
            values.push(("role", role));
        }
        if let Some(role) = &problem.required_role {
            values.push(("required_role", role));
        }
        // a text shows without the quotes a JSON value has
        let members: Vec<(&String, String)> = problem
            .members
            .iter()
            .map(|(name, value)| (name, value.as_str().map_or_else(|| value.to_string(), str::to_owned)))
            .collect();
        values.extend(members.iter().map(|(name, value)| (name.as_str(), value as &dyn Display)));
        self.fill(problem.kind.raw(), &values)
    }

    /// The text for `count` things: `<key>.one` or `<key>.other`, where `%{count}` is the count, grouped.
    #[must_use]
    pub fn count(&self, key: &str, count: Int, values: Values<'_>) -> SafeText {
        let one = match self.locale {
            Locale::EnUs => count == 1,
            Locale::PtBr => count == 0 || count == 1,
        };
        let shown = crate::format::int(count);
        let mut all: Vec<(&str, &dyn Display)> = vec![("count", &shown)];
        all.extend_from_slice(values);
        self.fill(&format!("{key}.{}", if one { "one" } else { "other" }), &all)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn every_language_has_every_text() {
        let [english, portuguese] = Locale::ALL.map(Catalog::of);
        assert!(english.texts.len() > 500);
        assert!(english.texts.keys().eq(portuguese.texts.keys()));
        assert_eq!((english.locale(), portuguese.locale()), (Locale::EnUs, Locale::PtBr));
        assert_eq!((english.text("nav.topics"), portuguese.text("nav.topics")), ("Topics", "Tópicos"));
    }

    #[test]
    fn a_missing_text_shows_its_key() {
        let english = Catalog::of(Locale::EnUs);
        assert_eq!(english.text("no.such"), "no.such");
        assert!(!english.has("no.such") && english.has("nav.topics"));
    }

    #[test]
    fn a_value_is_put_in_its_place_once_and_made_safe() {
        let texts =
            [("a", "%{x} and %{y}, %{x} but not %{z} nor %{"), ("b.one", "%{count} b"), ("b.other", "%{count} bs")];
        let texts = texts.map(|(key, text)| (key.to_owned(), text.to_owned())).into();
        let mut catalog = Catalog { locale: Locale::EnUs, texts };
        let filled = catalog.fill("a", &[("x", &"%{y}"), ("y", &"\x1b[2J")]);
        assert_eq!(&*filled, "%{y} and \u{fffd}[2J, %{y} but not %{z} nor %{");
        assert_eq!(&*catalog.count("b", 1, &[]), "1 b");
        assert_eq!(&*catalog.count("b", 0, &[]), "0 bs");
        assert_eq!(&*catalog.count("b", 1200, &[]), "1,200 bs");
        catalog.locale = Locale::PtBr;
        assert_eq!(&*catalog.count("b", 0, &[]), "0 b");
    }

    #[test]
    fn a_refusal_is_filled_with_what_it_carries() {
        let refusal =
            r#"{"type":"x","status":403,"role":"viewer","required_role":"admin","topic":"a\u001b","count":3}"#;
        let refusal: Problem = serde_json::from_str(refusal).unwrap();
        let text = "%{status} %{role} %{required_role} %{topic} %{count} %{retry_after_ms}".to_owned();
        let catalog = Catalog { locale: Locale::EnUs, texts: [("x".to_owned(), text)].into() };
        assert_eq!(&*catalog.problem(&refusal), "403 viewer admin a\u{fffd} 3 0");
    }

    #[test]
    fn the_language_is_the_operators_then_the_accounts_then_the_systems() {
        assert_eq!(Locale::resolve(Some(Locale::EnUs), Some("pt_BR"), "pt_BR.UTF-8"), Locale::EnUs);
        assert_eq!(Locale::resolve(None, Some("pt_BR"), "C"), Locale::PtBr);
        assert_eq!(Locale::resolve(None, Some("xx"), "pt_PT.UTF-8"), Locale::PtBr);
        assert_eq!(Locale::resolve(None, None, ""), Locale::EnUs);
    }
}
