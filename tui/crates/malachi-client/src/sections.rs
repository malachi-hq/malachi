//! The ten sections every interface of Malachi has, in one order and under one number each.

use crate::api::{Me, MeCapability};

/// A section, by what it shows.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
#[allow(missing_docs, reason = "each is named by what it shows")]
pub enum Section {
    Overview,
    Topics,
    Ranges,
    Segments,
    Consumers,
    Records,
    Cluster,
    Signals,
    Access,
    Settings,
}

impl Section {
    /// Every section, in the order of their number keys: `1` to `9`, then `0`.
    pub const ALL: [Self; 10] = [
        Self::Overview,
        Self::Topics,
        Self::Ranges,
        Self::Segments,
        Self::Consumers,
        Self::Records,
        Self::Cluster,
        Self::Signals,
        Self::Access,
        Self::Settings,
    ];

    /// The name the shared key file and the texts know it by.
    #[must_use]
    pub const fn id(self) -> &'static str {
        match self {
            Self::Overview => "overview",
            Self::Topics => "topics",
            Self::Ranges => "ranges",
            Self::Segments => "segments",
            Self::Consumers => "consumers",
            Self::Records => "records",
            Self::Cluster => "cluster",
            Self::Signals => "signals",
            Self::Access => "access",
            Self::Settings => "settings",
        }
    }

    /// The catalogue key of its name.
    #[must_use]
    pub const fn label(self) -> &'static str {
        match self {
            Self::Overview => "nav.overview",
            Self::Topics => "nav.topics",
            Self::Ranges => "nav.ranges",
            Self::Segments => "nav.segments",
            Self::Consumers => "nav.consumers",
            Self::Records => "nav.records",
            Self::Cluster => "nav.cluster",
            Self::Signals => "nav.signals",
            Self::Access => "nav.access",
            Self::Settings => "nav.settings",
        }
    }

    /// What it takes to use it. Nothing, for the settings.
    #[must_use]
    pub const fn needs(self) -> Option<MeCapability> {
        match self {
            Self::Records => Some(MeCapability::InspectRecords),
            Self::Access => Some(MeCapability::ManageUsers),
            Self::Settings => None,
            _ => Some(MeCapability::ReadCluster),
        }
    }

    /// Whether `me` can use it.
    #[must_use]
    pub fn open_to(self, me: &Me) -> bool {
        self.needs().is_none_or(|needed| me.capabilities.contains(&needed))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The value of `name: "value"` in a line of the console's list.
    fn field<'a>(line: &'a str, name: &str) -> &'a str {
        let rest = line.split_once(&format!("{name}: ")).map_or("", |(_, rest)| rest);
        rest.split([',', ' ']).next().unwrap_or_default().trim_matches('"')
    }

    #[test]
    fn they_are_the_console_s_own() {
        let source = include_str!("../../../../assets/src/sections.ts");
        let console: Vec<_> = source
            .lines()
            .filter(|line| line.trim_start().starts_with("{ id: "))
            .map(|line| (field(line, "id"), field(line, "label"), field(line, "needs")))
            .collect();
        let here: Vec<_> = Section::ALL
            .iter()
            .map(|section| {
                (section.id(), section.label(), section.needs().map_or("null".to_owned(), |c| c.word().to_owned()))
            })
            .collect();
        let here: Vec<_> = here.iter().map(|(id, label, needs)| (*id, *label, needs.as_str())).collect();
        assert_eq!(here, console);
    }

    #[test]
    fn their_keys_follow_their_order() {
        let keys = crate::keymap::shared();
        let typed: String = Section::ALL.iter().map(|section| keys.get(section.id()).unwrap().as_str()).collect();
        assert_eq!(typed, "1234567890");
    }

    #[test]
    fn one_is_open_to_whoever_has_its_capability() {
        let me = r#"{"authenticated":true,"read_only":true,"username":"a","role":"viewer","capabilities":["read_cluster"],"permissions":[],
            "locale":"en_US","node":"n","cluster":{"cluster_id":null,"node_count":1}}"#;
        let me = serde_json::from_str::<Me>(me).unwrap_or_else(|error| unreachable!("{error}"));
        let open: Vec<_> = Section::ALL.into_iter().filter(|section| section.open_to(&me)).collect();
        assert_eq!(open.len(), 8);
        assert!(!open.contains(&Section::Records) && !open.contains(&Section::Access));
    }
}
