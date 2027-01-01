//! The overview as the node streams it: what topics there are and what the node measures about itself.

use std::collections::BTreeMap;
use std::time::{Duration, Instant};

use tokio::sync::{mpsc, watch};

use crate::api::{OpenStream, OpenStreamEvent, Serving, ServingFailing, StreamGap, SystemSeries, Topic};
use crate::failure::Failure;
use crate::http::{Came, Session};
use crate::text::Text;

/// How long to wait before asking a node that already has as many streams as it takes.
const FULL_WAIT: Duration = Duration::from_secs(30);

/// Where the connection of the live view stands.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash)]
pub enum Status {
    /// The first connection is being made.
    #[default]
    Connecting,
    /// Events arrive as they happen.
    Live,
    /// The connection was lost, and is being made again.
    Reconnecting,
    /// The operator stopped it.
    Paused,
    /// The node refused it.
    Disconnected,
}

/// What the live view knows.
#[derive(Clone, Debug, PartialEq)]
pub struct Live {
    /// Where the connection stands.
    pub status: Status,
    /// What the connected node measures about itself.
    pub system: SystemSeries,
    /// The topics, by name.
    pub topics: BTreeMap<Text, Topic>,
    /// Whether the node has told what topics there are, so an empty cluster is told from an unread one.
    pub loaded: bool,
    /// False while the node cannot read its own overview: what is here is the last it could.
    pub available: bool,
    /// Whether the node takes reads and writes, once it has told.
    pub serving: Option<Serving>,
    /// The last stretch of events missed, until the next clean connection.
    pub gap: Option<StreamGap>,
    /// When something last arrived.
    pub updated_at: Option<Instant>,
}

impl Default for Live {
    fn default() -> Self {
        Self {
            status: Status::default(),
            system: SystemSeries::new(),
            topics: BTreeMap::new(),
            loaded: false,
            available: true,
            serving: None,
            gap: None,
            updated_at: None,
        }
    }
}

/// A change of the live view.
#[derive(Clone, Debug, PartialEq)]
pub enum Change {
    /// The connection stands elsewhere.
    Status(Status),
    /// The node sent an event.
    Event(OpenStreamEvent),
}

impl Live {
    /// Takes in one change.
    pub fn apply(&mut self, change: Change, now: Instant) {
        match change {
            Change::Status(status) => {
                self.status = status;
                if status == Status::Live {
                    self.gap = None;
                }
            }
            Change::Event(OpenStreamEvent::Snapshot(snapshot)) => {
                // a node that cannot read its overview and names no topic has not said there are none
                self.loaded = snapshot.available || !snapshot.topics.is_empty();
                self.available = snapshot.available;
                self.serving = snapshot.serving;
                self.system = snapshot.system;
                self.topics = named(snapshot.topics).collect();
                self.updated_at = Some(now);
            }
            Change::Event(OpenStreamEvent::Overview(overview)) => {
                self.system.extend(overview.system);
                for gone in &overview.topics.removed {
                    self.topics.remove(gone);
                }
                self.topics.extend(named(overview.topics.changed));
                (self.available, self.loaded) = (true, true);
                self.told(overview.serving);
                self.updated_at = Some(now);
            }
            Change::Event(OpenStreamEvent::Gap(gap)) => self.gap = Some(gap),
            Change::Event(OpenStreamEvent::Error(error)) => {
                self.available = false;
                self.told(error.serving);
            }
        }
    }

    // It is told again only when it changed.
    fn told(&mut self, serving: Option<Serving>) {
        if serving.is_some() {
            self.serving = serving;
        }
    }

    /// Why the node is down, the check that explains the most first. `None` while it takes reads and writes, and while
    /// nobody knows: without an open stream, and until the node has told.
    #[must_use]
    pub fn down(&self) -> Option<(&Serving, &ServingFailing)> {
        let serving = self.serving.as_ref().filter(|_| self.status == Status::Live)?;
        serving.failing.first().map(|check| (serving, check))
    }
}

fn named(topics: Vec<Topic>) -> impl Iterator<Item = (Text, Topic)> {
    topics.into_iter().map(|topic| (topic.name.clone(), topic))
}

/// Follows the live view until the session ends, the node refuses it for good, or nobody takes the changes: it opens
/// the stream again after the last event it saw, and holds no connection while `paused`.
pub async fn follow(session: Session, mut paused: watch::Receiver<bool>, changes: mpsc::Sender<Change>) {
    let mut follower = Follower { session, changes, last: None, retry: Duration::from_secs(5), connected: false };
    loop {
        if *paused.borrow_and_update() {
            if follower.say(Status::Paused).await.is_err() || paused.wait_for(|paused| !paused).await.is_err() {
                return;
            }
            continue;
        }
        let wait = tokio::select! {
            ended = follower.connect() => match ended {
                Some(wait) => wait,
                None => return,
            },
            // dropping the connection closes it
            _ = paused.wait_for(|paused| *paused) => continue,
        };
        tokio::select! {
            () = tokio::time::sleep(wait) => {}
            _ = paused.wait_for(|paused| *paused) => {}
        }
    }
}

/// Nobody takes the changes any more.
struct Unheard;

struct Follower {
    session: Session,
    changes: mpsc::Sender<Change>,
    last: Option<String>,
    retry: Duration,
    connected: bool,
}

impl Follower {
    async fn say(&self, status: Status) -> Result<(), Unheard> {
        self.tell(Change::Status(status)).await
    }

    async fn tell(&self, change: Change) -> Result<(), Unheard> {
        self.changes.send(change).await.map_err(|_| Unheard)
    }

    // One connection, to its end. Answers how long to wait for the next, or nothing when there is to be none.
    async fn connect(&mut self) -> Option<Duration> {
        let starting = if self.connected { Status::Reconnecting } else { Status::Connecting };
        self.say(starting).await.ok()?;
        let failure = match self.receive().await {
            Ok(()) => None,
            Err(Stop::Unheard) => return None,
            Err(Stop::Failure(failure)) => Some(failure),
        };
        let (status, wait) = match &failure {
            Some(Failure::Ended) => (Status::Disconnected, None),
            Some(refused) if matches!(refused.status(), Some(401 | 403)) => (Status::Disconnected, None),
            Some(full) if full.status() == Some(429) => (Status::Disconnected, Some(full.wait(FULL_WAIT))),
            _ => (Status::Reconnecting, Some(self.retry)),
        };
        self.say(status).await.ok()?;
        wait
    }

    async fn receive(&mut self) -> Result<(), Stop> {
        let Some(mut events) = self.session.open(&OpenStream, self.last.as_deref()).await? else {
            return Ok(());
        };
        self.connected = true;
        self.say(Status::Live).await?;
        while let Some(came) = events.next().await? {
            match came {
                Came::Retry(wait) => self.retry = wait,
                Came::Nothing => {}
                Came::Event(id, event) => {
                    let is_gap = matches!(event, OpenStreamEvent::Gap(_));
                    self.tell(Change::Event(event)).await?;
                    // A gap has the id of the snapshot that repairs it: until that arrives, nothing has been caught up
                    // with.
                    if let Some(id) = id.filter(|_| !is_gap) {
                        self.last = Some(id);
                    }
                }
            }
        }
        Ok(())
    }
}

enum Stop {
    Failure(Failure),
    Unheard,
}

impl From<Failure> for Stop {
    fn from(failure: Failure) -> Self {
        Self::Failure(failure)
    }
}

impl From<Unheard> for Stop {
    fn from(_: Unheard) -> Self {
        Self::Unheard
    }
}
