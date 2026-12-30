//! What was read from the node, by the question it answers.

use std::collections::{BTreeSet, HashMap};
use std::time::{Duration, Instant};

use malachi_client::api::{
    Cluster, Flags, GetCluster, GetGroup, GetGroupTimeLag, GetMetricsHistory, GetRecord, GetTopicPolicy, Group,
    GroupDetail, HistorySeries, ListFlags, ListGroups, ListLockouts, ListPolicies, ListProducers, ListRanges,
    ListSegments, ListSessions, ListSignals, ListTopics, ListUsers, ListVnodes, Lockout, MetricsHistory, Policies,
    ProducerStream, Range, RecordDetail, Segment, Session as LoginSession, Signals, TopicListing, TopicPolicy, User,
    Vnode,
};
use malachi_client::failure::Failure;
use malachi_client::http::Session;
use malachi_client::listing::{Listing, MOST_PAGES};
use malachi_client::text::Text;
use malachi_client::wire::{Coverage, Covered as _};

use crate::page::Ask;

/// The rows of one page: the most the node gives.
const PAGE: Option<u32> = Some(1000);
/// How far back the overview looks.
pub(crate) const WINDOW: Duration = Duration::from_secs(300);

/// Everything the screens ask the node.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub(crate) enum Question {
    Cluster,
    History,
    Signals,
    Topics,
    Policies,
    TopicPolicy(String),
    Ranges(String),
    Segments(String),
    Groups(Option<String>),
    /// How far behind a group is, for its row in the list.
    Standing {
        group: String,
        topic: String,
    },
    /// The same with the time it is behind, which costs the node a read of each range.
    Group {
        group: String,
        topic: String,
    },
    Vnodes,
    Flags,
    Producers,
    Users,
    Sessions,
    Lockouts,
    Record {
        topic: String,
        cursor: String,
    },
}

/// Declares the answers, each type under a name of its own.
macro_rules! answers {
    ($($name:ident($type:ty),)+) => {
        /// What the node said.
        #[derive(Clone, Debug)]
        pub(crate) enum Answer {
            $($name($type),)+
        }

        $(impl Kind for $type {
            fn of(answer: &Answer) -> Option<&Self> {
                match answer {
                    Answer::$name(answer) => Some(answer),
                    _ => None,
                }
            }
        })+
    };
}

/// A type the node answers with.
pub(crate) trait Kind {
    fn of(answer: &Answer) -> Option<&Self>;
}

answers! {
    Cluster(Cluster),
    History(MetricsHistory),
    Signals(Signals),
    Topics(Listing<TopicListing>),
    Policies(Policies),
    TopicPolicy(TopicPolicy),
    Ranges(Listing<Range>),
    Segments(Listing<Segment>),
    Groups(Listing<Group>),
    Group(GroupDetail),
    Vnodes(Listing<Vnode>),
    Flags(Flags),
    Producers(Listing<ProducerStream>),
    Users(Listing<User>),
    Sessions(Listing<LoginSession>),
    Lockouts(Listing<Lockout>),
    Record(RecordDetail),
}

impl Answer {
    /// How much of the cluster it speaks for, where it says.
    fn coverage(&self) -> Option<Coverage> {
        Some(match self {
            Self::Cluster(answer) => answer.coverage(),
            Self::History(answer) => answer.coverage(),
            Self::Signals(answer) => answer.coverage(),
            Self::Group(answer) => answer.coverage(),
            Self::Flags(answer) => answer.coverage(),
            Self::Topics(list) => list.coverage.clone(),
            Self::Ranges(list) => list.coverage.clone(),
            Self::Segments(list) => list.coverage.clone(),
            Self::Groups(list) => list.coverage.clone(),
            Self::Vnodes(list) => list.coverage.clone(),
            Self::Producers(list) => list.coverage.clone(),
            Self::Users(list) => list.coverage.clone(),
            Self::Sessions(list) => list.coverage.clone(),
            Self::Lockouts(list) => list.coverage.clone(),
            Self::Policies(_) | Self::TopicPolicy(_) | Self::Record(_) => return None,
        })
    }
}

/// The series the overview draws and tabulates.
pub(crate) const SERIES: [HistorySeries; 9] = [
    HistorySeries::OperationsRecordsProduced,
    HistorySeries::OperationsRecordsConsumed,
    HistorySeries::ProcessCount,
    HistorySeries::RunQueue,
    HistorySeries::MemoryTotalMb,
    HistorySeries::StorageFlushCount,
    HistorySeries::StorageFlushP50Us,
    HistorySeries::StorageFlushP99Us,
    HistorySeries::StorageFlushP999Us,
];

impl Question {
    /// Asks the node. A listing is read up to `pages` pages.
    pub(crate) async fn ask(self, session: &Session, pages: usize) -> Result<Answer, Failure> {
        let (page_size, page_token) = (PAGE, None);
        Ok(match self {
            Self::Cluster => Answer::Cluster(session.read_again(&GetCluster).await?),
            Self::History => {
                let series = SERIES.map(|series| series.word().to_owned()).join(",");
                let window = u32::try_from(WINDOW.as_secs()).ok();
                Answer::History(session.read_again(&GetMetricsHistory { window, series: Some(series) }).await?)
            }
            Self::Signals => Answer::Signals(session.read_again(&ListSignals).await?),
            Self::Topics => Answer::Topics(session.list(&ListTopics { page_size, page_token }, pages).await?),
            Self::Policies => Answer::Policies(session.read_again(&ListPolicies).await?),
            Self::TopicPolicy(topic) => Answer::TopicPolicy(session.read_again(&GetTopicPolicy { topic }).await?),
            Self::Ranges(topic) => {
                Answer::Ranges(session.list(&ListRanges { topic, page_size, page_token }, pages).await?)
            }
            Self::Segments(topic) => {
                Answer::Segments(session.list(&ListSegments { topic, page_size, page_token }, pages).await?)
            }
            Self::Groups(topic) => {
                Answer::Groups(session.list(&ListGroups { topic, page_size, page_token }, pages).await?)
            }
            Self::Standing { group, topic } => {
                Answer::Group(session.read_again(&GetGroup { group, topic, time_lag: None }).await?)
            }
            Self::Group { group, topic } => {
                let request = GetGroup { group, topic, time_lag: Some(GetGroupTimeLag::True) };
                Answer::Group(session.read_again(&request).await?)
            }
            Self::Vnodes => Answer::Vnodes(session.list(&ListVnodes { page_size, page_token }, pages).await?),
            Self::Flags => Answer::Flags(session.read_again(&ListFlags).await?),
            Self::Producers => Answer::Producers(session.list(&ListProducers { page_size, page_token }, pages).await?),
            Self::Users => Answer::Users(session.list(&ListUsers { page_size, page_token }, pages).await?),
            Self::Sessions => Answer::Sessions(session.list(&ListSessions { page_size, page_token }, pages).await?),
            Self::Lockouts => Answer::Lockouts(session.list(&ListLockouts { page_size, page_token }, pages).await?),
            Self::Record { topic, cursor } => Answer::Record(session.read_again(&GetRecord { topic, cursor }).await?),
        })
    }
}

/// What is held for one question.
#[derive(Clone, Debug)]
struct Held {
    answer: Option<Answer>,
    /// The last read failed. The answer, if there is one, is older.
    failure: Option<Failure>,
    /// When the answer came.
    read_at: Option<Instant>,
    // when the last try ended, whatever came of it
    tried_at: Option<Instant>,
    // a try is on its way
    asked: bool,
    pages: usize,
    // it is to be asked whatever its age
    due: bool,
}

/// What there is to show for a question.
#[derive(Debug)]
pub(crate) struct Look<'a, T> {
    pub data: Option<&'a T>,
    /// How much of the cluster the data speaks for.
    pub coverage: Option<Coverage>,
    pub failure: Option<&'a Failure>,
}

/// The answers held, only for as long as some open screen asks for them.
#[derive(Debug, Default)]
pub(crate) struct Store {
    held: HashMap<Question, Held>,
}

impl Store {
    pub(crate) fn look<T: Kind>(&self, question: &Question) -> Look<'_, T> {
        let held = self.held.get(question);
        let answer = held.and_then(|held| held.answer.as_ref());
        Look {
            data: answer.and_then(T::of),
            coverage: answer.and_then(Answer::coverage),
            failure: held.and_then(|held| held.failure.as_ref()),
        }
    }

    /// When the oldest of these was read.
    pub(crate) fn read_at<'a>(&self, questions: impl Iterator<Item = &'a Question>) -> Option<Instant> {
        questions.filter_map(|question| self.held.get(question)?.read_at).min()
    }

    /// The nodes missing from any of the answers to these.
    pub(crate) fn silent<'a>(&self, questions: impl Iterator<Item = &'a Question>) -> BTreeSet<Text> {
        questions
            .filter_map(|question| self.held.get(question)?.answer.as_ref()?.coverage())
            .flat_map(|coverage| coverage.unanswered_nodes.into_iter().chain(coverage.unsupported_nodes))
            .collect()
    }

    /// Whether `ask` has to go to the node now. If so it is taken as gone, with this many pages.
    pub(crate) fn take_due(&mut self, ask: &Ask, now: Instant) -> Option<usize> {
        let fresh =
            Held { answer: None, failure: None, read_at: None, tried_at: None, asked: false, pages: 1, due: true };
        let held = self.held.entry(ask.question.clone()).or_insert(fresh);
        if held.asked {
            return None;
        }
        // a long list is read page by page, so it is read less often
        let pages = u32::try_from(held.pages).unwrap_or(u32::MAX);
        let old = ask.every.is_some_and(|every| {
            held.tried_at.is_none_or(|tried_at| now.saturating_duration_since(tried_at) >= every * pages)
        });
        (held.due || old).then(|| {
            held.due = false;
            held.asked = true;
            held.pages
        })
    }

    /// Takes in what came of a question, unless nobody asks it any more.
    pub(crate) fn put(&mut self, question: &Question, result: Result<Answer, Failure>, now: Instant) {
        let Some(held) = self.held.get_mut(question) else { return };
        held.asked = false;
        // of a failure too: the next try waits as long as the next read would
        held.tried_at = Some(now);
        match result {
            Ok(answer) => (held.answer, held.failure, held.read_at) = (Some(answer), None, Some(now)),
            Err(failure) => held.failure = Some(failure),
        }
    }

    /// Has these asked again at once.
    pub(crate) fn refresh<'a>(&mut self, questions: impl Iterator<Item = &'a Question>) {
        for question in questions {
            if let Some(held) = self.held.get_mut(question) {
                held.due = true;
            }
        }
    }

    /// Has one more page of a listing read.
    pub(crate) fn grow(&mut self, question: &Question) {
        if let Some(held) = self.held.get_mut(question) {
            held.pages = (held.pages + 1).min(MOST_PAGES);
            held.due = true;
        }
    }

    /// Lets go of everything `wanted` does not want. Answers which of it was still on its way.
    pub(crate) fn keep(&mut self, wanted: impl Fn(&Question) -> bool) -> Vec<Question> {
        let gone = self.held.extract_if(|question, _| !wanted(question));
        gone.filter(|(_, held)| held.asked).map(|(question, _)| question).collect()
    }
}

#[cfg(test)]
mod tests {
    use malachi_client::api::Policies;

    use super::*;

    const EVERY: Duration = Duration::from_secs(10);

    fn ask(question: Question) -> Ask {
        Ask { question, every: Some(EVERY) }
    }

    fn policies() -> Answer {
        Answer::Policies(Policies { policies: Vec::new(), fields: Vec::new() })
    }

    #[test]
    fn a_question_is_asked_once_and_again_when_its_answer_is_old() {
        let (mut store, start) = (Store::default(), Instant::now());
        let policies_every = ask(Question::Policies);
        assert_eq!(store.take_due(&policies_every, start), Some(1));
        assert_eq!(store.take_due(&policies_every, start + 9 * EVERY), None, "it is on its way");
        store.put(&Question::Policies, Ok(policies()), start);
        assert_eq!(store.take_due(&policies_every, start + EVERY / 2), None);
        assert_eq!(store.take_due(&policies_every, start + EVERY), Some(1));
        store.put(&Question::Policies, Err(Failure::Ended), start + EVERY);
        let look = store.look::<Policies>(&Question::Policies);
        assert!(look.data.is_some() && look.failure.is_some(), "what was read stays, marked");
        assert_eq!(store.read_at([Question::Policies].iter()), Some(start), "with the age it has");
        assert_eq!(store.take_due(&policies_every, start + EVERY), None, "a failure waits as well");
        store.refresh([Question::Policies].iter());
        assert_eq!(store.take_due(&policies_every, start + EVERY), Some(1));
    }

    #[test]
    fn what_is_asked_once_is_asked_again_only_on_demand() {
        let (mut store, now) = (Store::default(), Instant::now());
        let once = Ask::once(Question::Policies);
        assert_eq!(store.take_due(&once, now), Some(1));
        store.put(&Question::Policies, Ok(policies()), now);
        assert_eq!(store.take_due(&once, now + 100 * EVERY), None);
    }

    #[test]
    fn a_longer_list_is_read_less_often() {
        let (mut store, now) = (Store::default(), Instant::now());
        let every = ask(Question::Policies);
        store.take_due(&every, now);
        store.grow(&Question::Policies);
        assert_eq!(store.take_due(&every, now), None);
        store.put(&Question::Policies, Ok(policies()), now);
        assert_eq!(store.take_due(&every, now), Some(2), "what was asked for meanwhile is not forgotten");
        store.put(&Question::Policies, Ok(policies()), now);
        assert_eq!(store.take_due(&every, now + EVERY), None);
        assert_eq!(store.take_due(&every, now + 2 * EVERY), Some(2));
    }

    #[test]
    fn what_no_screen_asks_for_is_let_go() {
        let (mut store, now) = (Store::default(), Instant::now());
        store.take_due(&ask(Question::Policies), now);
        store.take_due(&ask(Question::Flags), now);
        store.take_due(&ask(Question::Cluster), now);
        store.put(&Question::Flags, Err(Failure::Ended), now);
        assert_eq!(store.keep(|question| *question == Question::Cluster), [Question::Policies]);
        store.put(&Question::Policies, Ok(policies()), now);
        assert!(store.look::<Policies>(&Question::Policies).data.is_none());
        assert_eq!(store.read_at([Question::Cluster, Question::Flags].iter()), None);
    }
}
