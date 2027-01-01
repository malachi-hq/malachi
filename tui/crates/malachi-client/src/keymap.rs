//! The keys every interface of Malachi shares, read from the web console's own file.

use std::collections::BTreeMap;

/// The key of each action, by the action's name. An action this build knows nothing of is in it all the same: the file
/// may grow, and what to do with a name is for the interface to say.
#[must_use]
pub fn shared() -> BTreeMap<String, String> {
    // part of the binary, and read by a test
    serde_json::from_str(include_str!("../../../../assets/src/keymap.json")).unwrap_or_default()
}

#[cfg(test)]
mod tests {
    #[test]
    fn the_file_names_a_key_for_each_action() {
        let keys = super::shared();
        assert_eq!(keys.get("overview").map(String::as_str), Some("1"));
        assert_eq!(keys.get("settings").map(String::as_str), Some("0"));
        assert!(keys.len() >= 13 && keys.values().all(|key| !key.is_empty()));
    }
}
