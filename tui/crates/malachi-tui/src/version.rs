//! The version of this binary: the release's, which the build passes in, since the crates themselves are not versioned.

/// The version this binary was built as, or `dev` for a build that named none.
pub(crate) fn version() -> &'static str {
    named(option_env!("MALACHI_TUI_VERSION"))
}

fn named(version: Option<&'static str>) -> &'static str {
    match version {
        Some(version) if !version.is_empty() => version,
        _ => "dev",
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_build_that_names_no_version_says_so() {
        assert_eq!(named(None), "dev");
        assert_eq!(named(Some("")), "dev");
        assert_eq!(named(Some("0.30.0")), "0.30.0");
        assert_ne!(version(), "");
    }
}
