//! One search of a topic's records, which can be stopped and taken up again where it was.
//!
//! [`Scan`] is what the search knows and decides, and does no input or output: it says what to ask with
//! [`Scan::attempt`], and [`run`] asks it and reports back what [`Scan::apply`] takes in.

use std::time::Duration;

use tokio::sync::mpsc;

use crate::api::{Record, ScanDoneReason, ScanGap, ScanPhase, ScanSeam, SearchRecords, SearchRecordsEvent};
use crate::failure::Failure;
use crate::http::{Came, Session};
use crate::text::Text;
use crate::wire::Int;

/// What a page holds when the request does not say.
const DEFAULT_LIMIT: u32 = 100;

/// Where a search stands.
#[derive(Clone, Debug, Default, PartialEq)]
pub enum Status {
    /// Nothing was asked.
    #[default]
    Idle,
    /// The node is searching.
    Running,
    /// The operator stopped it.
    Stopped,
    /// The node ended it, for this reason.
    Done(ScanDoneReason),
    /// It could not go on.
    Failed(Trouble),
}

/// Why a search could not go on.
#[derive(Clone, Debug, PartialEq)]
pub enum Trouble {
    /// The request failed.
    Failure(Failure),
    /// The node met this part of the way: a key of the catalogue.
    Midway(Text),
}

/// What a search shows, in the order the node met it.
#[derive(Clone, Debug, PartialEq)]
pub enum Row {
    /// A record that matches.
    Record(Box<Record>),
    /// Records that are gone.
    Gap(ScanGap),
    /// A range that was split.
    Seam(ScanSeam),
}

/// How much was read to find what was found.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Totals {
    /// Records read.
    pub scanned: Int,
    /// Bytes read.
    pub consumed: Int,
    /// Time the node spent, in milliseconds.
    pub elapsed_ms: Int,
}

impl Totals {
    fn and(self, scanned: Int, consumed: Int, elapsed_ms: Int) -> Self {
        Self {
            scanned: self.scanned + scanned,
            consumed: self.consumed + consumed,
            elapsed_ms: self.elapsed_ms + elapsed_ms,
        }
    }
}

// Where to go on from: an event's id also carries what the limit still owes, and `next` is all an ending gives.
#[derive(Clone, Debug, Default, PartialEq)]
enum Resume {
    #[default]
    Start,
    After(String),
    Next(String),
}

/// One search: the rows of one page are all it holds, and a page is never longer than the limit asked for.
#[derive(Clone, Debug, Default)]
pub struct Scan {
    query: Option<SearchRecords>,
    /// Where it stands.
    pub status: Status,
    /// What was found, with the gaps and the splits where the search met them.
    pub rows: Vec<Row>,
    /// How many of the rows are records.
    pub matching: u32,
    /// What was read.
    pub totals: Totals,
    /// What the node is reading now.
    pub phase: Option<ScanPhase>,
    /// The place in time it started from is an estimate.
    pub approximate: bool,
    // what the requests before this one had read
    before: Totals,
    resume: Resume,
    failures: u32,
}

/// One request of a search.
#[derive(Clone, Debug, PartialEq)]
pub struct Attempt {
    request: SearchRecords,
    last: Option<String>,
}

/// What came of an attempt.
#[derive(Clone, Debug, PartialEq)]
pub enum Change {
    /// An event, and its id.
    Event(Option<String>, SearchRecordsEvent),
    /// The connection ended; this is all that will come of the attempt.
    Closed(Closed),
}

/// How a connection ended.
#[derive(Clone, Debug, PartialEq)]
pub enum Closed {
    /// The node says nothing follows the last event.
    NothingFollows,
    /// It just ended.
    Ended,
    /// The request failed.
    Failed(Failure),
}

impl Scan {
    /// Starts over with `query`.
    #[must_use]
    pub fn start(query: SearchRecords) -> Self {
        Self { query: Some(query), status: Status::Running, ..Self::default() }
    }

    /// Goes on from where it ended: on a new page when this one is full, else adding to it. False when there is
    /// nothing to go on with.
    pub fn proceed(&mut self) -> bool {
        if self.query.is_none() || self.status == Status::Running {
            return false;
        }
        if self.status == Status::Done(ScanDoneReason::Limit) {
            let resume = std::mem::take(&mut self.resume);
            *self = Self { query: self.query.take(), resume, ..Self::default() };
        }
        self.status = Status::Running;
        self.failures = 0;
        true
    }

    /// Stops, keeping what was found. What is still on its way is asked for again if the search goes on.
    pub fn stop(&mut self) {
        if self.status == Status::Running {
            self.status = Status::Stopped;
        }
    }

    /// Whether going on may find more.
    #[must_use]
    pub fn has_more(&self) -> bool {
        !matches!(self.status, Status::Idle | Status::Running | Status::Done(ScanDoneReason::Exhausted))
    }

    /// The request to send now, or nothing while the search does not run.
    pub fn attempt(&mut self) -> Option<Attempt> {
        let query = self.query.as_ref().filter(|_| self.status == Status::Running)?;
        self.before = self.totals;
        let mut request = query.clone();
        let mut last = None;
        match &self.resume {
            Resume::Start => {}
            Resume::After(id) => last = Some(id.clone()),
            Resume::Next(next) => {
                (request.seek, request.at, request.cursor) = (None, None, None);
                let limit = request.limit.unwrap_or(DEFAULT_LIMIT);
                request.limit = Some(limit.saturating_sub(self.matching).max(1));
                request.next = Some(next.clone());
            }
        }
        Some(Attempt { request, last })
    }

    /// Takes in what came of an attempt. Answers how long to wait before the next one, when there is to be one.
    pub fn apply(&mut self, change: Change) -> Option<Duration> {
        if self.status != Status::Running {
            return None;
        }
        match change {
            Change::Event(id, event) => {
                match &event {
                    SearchRecordsEvent::Done(done) => self.resume = Resume::Next(done.next.raw().to_owned()),
                    SearchRecordsEvent::Error(error) => self.resume = Resume::Next(error.next.raw().to_owned()),
                    _ => {
                        if let Some(id) = id {
                            self.resume = Resume::After(id);
                        }
                    }
                }
                self.take(event);
                None
            }
            Change::Closed(Closed::NothingFollows) => {
                // The last event had left the limit nothing to owe: only the ending was lost. The next page starts
                // there.
                if let Resume::After(id) = &self.resume {
                    self.resume = Resume::Next(id.split('.').next().unwrap_or_default().to_owned());
                }
                self.status = Status::Done(ScanDoneReason::Limit);
                None
            }
            // the connection ended and the search did not say it had
            Change::Closed(Closed::Ended) => {
                self.retry(Failure::Unreachable("the stream closed before the search ended".to_owned()))
            }
            Change::Closed(Closed::Failed(failure)) => self.retry(failure),
        }
    }

    fn retry(&mut self, failure: Failure) -> Option<Duration> {
        let wait = failure.retry_after(self.failures);
        self.failures += 1;
        if wait.is_none() {
            self.status = Status::Failed(Trouble::Failure(failure));
        }
        wait
    }

    fn take(&mut self, event: SearchRecordsEvent) {
        match event {
            SearchRecordsEvent::Data(data) => {
                self.matching = self.matching.saturating_add(u32::try_from(data.records.len()).unwrap_or(u32::MAX));
                self.rows.extend(data.records.into_iter().map(|record| Row::Record(Box::new(record))));
            }
            SearchRecordsEvent::Gap(gap) => self.rows.push(Row::Gap(gap)),
            SearchRecordsEvent::Seam(seam) => self.rows.push(Row::Seam(seam)),
            SearchRecordsEvent::Phase(phase) => self.phase = Some(phase),
            SearchRecordsEvent::Progress(so_far) => {
                self.totals = self.before.and(so_far.scanned, so_far.consumed_bytes, so_far.elapsed_ms);
            }
            SearchRecordsEvent::Done(done) => {
                self.totals = self.before.and(done.scanned, done.consumed_bytes, done.elapsed_ms);
                self.approximate = done.approximate;
                self.status = Status::Done(done.reason);
            }
            SearchRecordsEvent::Error(error) => self.status = Status::Failed(Trouble::Midway(error.kind)),
        }
    }
}

/// Sends one attempt and reports everything that comes of it, ending with a [`Change::Closed`]. Dropping it stops the
/// search on the node.
pub async fn run(session: Session, attempt: Attempt, changes: mpsc::Sender<Change>) {
    let closed = match read(&session, &attempt, &changes).await {
        Ok(closed) => closed,
        Err(failure) => Closed::Failed(failure),
    };
    // nobody listening is a search nobody wants
    let _ = changes.send(Change::Closed(closed)).await;
}

async fn read(session: &Session, attempt: &Attempt, changes: &mpsc::Sender<Change>) -> Result<Closed, Failure> {
    let Some(mut events) = session.open(&attempt.request, attempt.last.as_deref()).await? else {
        return Ok(Closed::NothingFollows);
    };
    while let Some(came) = events.next().await? {
        if let Came::Event(id, event) = came
            && changes.send(Change::Event(id, event)).await.is_err()
        {
            break;
        }
    }
    Ok(Closed::Ended)
}
