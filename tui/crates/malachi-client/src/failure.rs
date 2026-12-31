//! Why a request got no answer it could use.

use std::time::Duration;

use crate::catalog::Catalog;
use crate::generated::api::Problem;
use crate::text::{SafeText, Text};

/// Why a request failed.
#[derive(Clone, Debug, PartialEq, thiserror::Error)]
pub enum Failure {
    /// The node refused it, and said why.
    #[error("the node answered {}: {}", .0.status, .0.kind)]
    Refused(Box<Problem>),
    /// No answer came: the node is down, or the network is.
    #[error("the node did not answer: {0}")]
    Unreachable(String),
    /// What answered could not show that it is the node: its certificate is not one this client trusts for the address.
    #[error("the certificate of the node is not trusted: {0}")]
    Untrusted(String),
    /// What came is not what the API answers.
    #[error("the answer cannot be read: {0}")]
    Unreadable(String),
    /// The answer is longer than this client takes.
    #[error("the answer is longer than {0} bytes")]
    TooLong(usize),
    /// The session is over, so the request was not sent, or was stopped.
    #[error("the session is over")]
    Ended,
}

/// Why a change is not known to have been made.
#[derive(Clone, Debug, PartialEq, thiserror::Error)]
pub enum NotDone {
    /// Nothing was changed.
    #[error("nothing was changed: {0}")]
    Refused(Failure),
    /// Nothing was changed: what the preview was computed against moved since.
    #[error("the state moved since the preview")]
    Stale(Box<Problem>),
    /// It may have been made. Asking for it again could make it twice.
    #[error("nobody knows whether it was made: {0}")]
    Unknown(Failure),
}

/// A failure in the reader's language.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Said {
    /// What went wrong.
    pub message: SafeText,
    /// What helps to look into it.
    pub detail: Option<SafeText>,
}

/// How many times a request is sent again after a failure that may pass.
const RETRIES: u32 = 2;

impl Failure {
    /// A refusal that carries nothing but its status, as a proxy in front of the node gives.
    #[must_use]
    pub fn status_only(status: u16) -> Self {
        Self::Refused(Box::new(Problem {
            kind: Text::from("errors.http.unavailable"),
            status: status.into(),
            audit_id: None,
            retry_after_ms: None,
            required_role: None,
            role: None,
            members: crate::wire::Members::new(),
        }))
    }

    /// What to tell the operator.
    #[must_use]
    pub fn said(&self, catalog: &Catalog) -> Said {
        match self {
            Self::Refused(problem) => {
                let said = catalog.problem(problem);
                let audit = problem.audit_id.as_ref().map_or_default(|id| format!(" · audit {id}"));
                Said { message: said, detail: Some(SafeText::new(&format!("HTTP {}{audit}", problem.status))) }
            }
            Self::Unreachable(why) => {
                Said { message: SafeText::new(catalog.text("error.unreachable")), detail: Some(SafeText::new(why)) }
            }
            Self::Untrusted(why) => {
                Said { message: SafeText::new(catalog.text("tui.untrusted")), detail: Some(SafeText::new(why)) }
            }
            other => Said {
                message: SafeText::new(catalog.text("error.unexpected")),
                detail: Some(SafeText::new(&other.to_string())),
            },
        }
    }

    /// The status of a refusal.
    #[must_use]
    pub fn status(&self) -> Option<i128> {
        match self {
            Self::Refused(problem) => Some(problem.status),
            _ => None,
        }
    }

    /// How long to wait before sending the request again, or nothing when it will not be: only no answer, a node that
    /// is not ready and a budget that refills may go better next time. `failures` is how many came before this one.
    #[must_use]
    pub fn retry_after(&self, failures: u32) -> Option<Duration> {
        let passing = match self {
            Self::Unreachable(_) => true,
            Self::Refused(problem) => problem.status == 429 || problem.status >= 500,
            Self::Untrusted(_) | Self::Unreadable(_) | Self::TooLong(_) | Self::Ended => false,
        };
        (passing && failures < RETRIES).then(|| self.wait(Duration::from_secs(1 << failures)))
    }

    /// What the node said to wait, or `least` when it said less or nothing.
    #[must_use]
    pub fn wait(&self, least: Duration) -> Duration {
        let Self::Refused(problem) = self else { return least };
        let said = problem.retry_after_ms.and_then(|ms| u64::try_from(ms).ok()).map(Duration::from_millis);
        said.map_or(least, |said| said.max(least))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn refused(status: u16, retry_after_ms: Option<i128>) -> Failure {
        let Failure::Refused(mut problem) = Failure::status_only(status) else { unreachable!() };
        problem.retry_after_ms = retry_after_ms;
        Failure::Refused(problem)
    }

    #[test]
    fn only_what_may_pass_is_sent_again_and_only_twice() {
        let unreachable = Failure::Unreachable("refused".to_owned());
        assert_eq!(unreachable.retry_after(0), Some(Duration::from_secs(1)));
        assert_eq!(unreachable.retry_after(1), Some(Duration::from_secs(2)));
        assert_eq!(unreachable.retry_after(2), None);
        assert_eq!(refused(503, None).retry_after(0), Some(Duration::from_secs(1)));
        let unread = Failure::Unreadable(String::new());
        let untrusted = Failure::Untrusted(String::new());
        for lasting in [refused(404, None), Failure::Ended, Failure::TooLong(1), unread, untrusted] {
            assert_eq!(lasting.retry_after(0), None, "{lasting}");
        }
    }

    #[test]
    fn a_failure_is_told_in_the_readers_language() {
        let english = Catalog::of(crate::catalog::Locale::EnUs);
        let Failure::Refused(mut problem) = refused(429, Some(6500)) else { unreachable!() };
        problem.kind = "errors.http.rate_limited".into();
        problem.audit_id = Some("a1\x1b".into());
        let said = Failure::Refused(problem).said(english);
        assert!(said.message.contains("6500 ms") && !said.message.contains("%{"), "{said:?}");
        assert_eq!(said.detail.as_deref(), Some("HTTP 429 · audit a1\u{fffd}"));
        let unreachable = Failure::Unreachable("connection refused".to_owned()).said(english);
        assert_eq!(&*unreachable.message, english.text("error.unreachable"));
        assert_eq!(unreachable.detail.as_deref(), Some("connection refused"));
        let untrusted = Failure::Untrusted("UnknownIssuer".to_owned()).said(english);
        assert!(untrusted.message.contains("--ca-file"), "{untrusted:?}");
        assert_eq!(untrusted.detail.as_deref(), Some("UnknownIssuer"));
        assert_eq!(&*Failure::TooLong(5).said(english).message, english.text("error.unexpected"));
    }

    #[test]
    fn a_refusal_says_how_long_to_wait_and_is_never_asked_sooner() {
        assert_eq!(refused(429, Some(7000)).retry_after(0), Some(Duration::from_secs(7)));
        assert_eq!(refused(429, Some(3)).retry_after(1), Some(Duration::from_secs(2)));
        assert_eq!(refused(429, Some(-1)).retry_after(0), Some(Duration::from_secs(1)));
        assert_eq!(refused(429, None).status(), Some(429));
        assert_eq!(Failure::Ended.status(), None);
    }
}
