//! What the console has done outside: requests, files, and the terminal's own settings.

use std::collections::HashMap;
use std::fs::{self, OpenOptions};
use std::io::{self, Write as _};
use std::os::unix::fs::OpenOptionsExt as _;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use malachi_client::api::GetRecordValue;
use malachi_client::http::Session;
use malachi_client::{live, scan};
use tokio::sync::{Semaphore, mpsc, watch};
use tokio::task::{AbortHandle, JoinSet};

use crate::app::{Effect, Message, NotSaved};
use crate::prefs::File;
use crate::store::Question;

/// How many groups are asked how far behind they are at once: each costs the node a read of every range.
const STANDINGS: usize = 4;
/// The longest value saved to a file: more than the largest a record can hold.
const LONGEST: usize = 64 * 1024 * 1024;
/// What waits to be shown before whoever sends it waits too.
const WAITING: usize = 64;

/// Everything under way for one session. Dropping it stops all of it.
pub(crate) struct Outside {
    session: Session,
    messages: mpsc::Sender<Message>,
    work: JoinSet<()>,
    asked: HashMap<Question, AbortHandle>,
    standings: Arc<Semaphore>,
    paused: watch::Sender<bool>,
    scan: Option<AbortHandle>,
    file: File,
}

impl Outside {
    /// Starts to follow the live view, and answers where everything arrives.
    pub(crate) fn new(session: Session, file: File) -> (Self, mpsc::Receiver<Message>) {
        let (messages, arrives) = mpsc::channel(WAITING);
        let (paused, watched) = watch::channel(false);
        let mut work = JoinSet::new();
        let (changes, told) = mpsc::channel(WAITING);
        work.spawn(live::follow(session.clone(), watched, changes));
        work.spawn(forward(told, messages.clone(), Message::Live));
        let (over, tell) = (session.clone(), messages.clone());
        work.spawn(async move {
            let why = over.over().await.map(Box::new);
            let _ = tell.send(Message::Over(why)).await;
        });
        let outside = Self {
            session,
            messages,
            work,
            asked: HashMap::new(),
            standings: Arc::new(Semaphore::new(STANDINGS)),
            paused,
            scan: None,
            file,
        };
        (outside, arrives)
    }

    /// Starts what `effect` says and answers at once.
    pub(crate) fn perform(&mut self, effect: Effect) {
        // what ended is not to pile up
        while self.work.try_join_next().is_some() {}
        self.asked.retain(|_, asked| !asked.is_finished());
        let messages = self.messages.clone();
        match effect {
            Effect::Ask(question, pages) => {
                let (session, asked) = (self.session.clone(), question.clone());
                let turn = matches!(question, Question::Standing { .. }).then(|| Arc::clone(&self.standings));
                let ask = async move {
                    // closed never: it lives as long as whoever waits on it
                    let _turn = match &turn {
                        Some(turn) => turn.acquire().await.ok(),
                        None => None,
                    };
                    let result = question.clone().ask(&session, pages).await;
                    let _ = messages.send(Message::Got(question, result)).await;
                };
                self.asked.insert(asked, self.work.spawn(ask));
            }
            Effect::Forget(questions) => {
                for question in questions {
                    if let Some(asked) = self.asked.remove(&question) {
                        asked.abort();
                    }
                }
            }
            Effect::Pause(paused) => {
                self.paused.send_replace(paused);
            }
            Effect::Scan { run, attempt, after } => {
                self.stop_scan();
                let session = self.session.clone();
                self.scan = Some(self.work.spawn(async move {
                    tokio::time::sleep(after).await;
                    let (changes, told) = mpsc::channel(WAITING);
                    let tell = forward(told, messages, move |change| Message::Scan { run, change });
                    // one task for both, so stopping it closes the connection
                    tokio::join!(scan::run(session, *attempt, changes), tell);
                }));
            }
            Effect::StopScan => self.stop_scan(),
            Effect::Preview(run, asked) => {
                let session = self.session.clone();
                self.work.spawn(async move {
                    let _ = messages.send(Message::Planned(run, asked.preview(&session).await)).await;
                });
            }
            Effect::Make(run, planned) => {
                let session = self.session.clone();
                self.work.spawn(async move {
                    let _ = messages.send(Message::Made(run, planned.apply(&session).await)).await;
                });
            }
            Effect::Save { path, topic, cursor } => {
                let session = self.session.clone();
                self.work.spawn(async move {
                    let saved = match session.download(&GetRecordValue { topic, cursor }, LONGEST).await {
                        Ok(value) => {
                            let to = path.clone();
                            let written = tokio::task::spawn_blocking(move || write_new(&to, &value)).await;
                            written.unwrap_or_else(|error| Err(NotSaved::Failed(error.to_string())))
                        }
                        Err(failure) => Err(NotSaved::NotRead(failure)),
                    };
                    let _ = messages.send(Message::Saved(path, saved)).await;
                });
            }
            Effect::Keep(prefs) => {
                // few bytes, and in order: two at once could leave the older choice in the file
                if let Err(error) = self.file.save(prefs) {
                    self.work.spawn(async move {
                        let _ = messages.send(Message::NotKept(error.to_string())).await;
                    });
                }
            }
            // the terminal itself does these
            Effect::Look { .. } | Effect::Copy(_) => {}
        }
    }

    fn stop_scan(&mut self) {
        if let Some(scan) = self.scan.take() {
            scan.abort();
        }
    }
}

async fn forward<T>(mut from: mpsc::Receiver<T>, to: mpsc::Sender<Message>, told: impl Fn(T) -> Message) {
    while let Some(one) = from.recv().await {
        if to.send(told(one)).await.is_err() {
            return;
        }
    }
}

/// Writes `value` to a file that was not there, which only its owner reads. Where the file system has links it has its
/// name once it is whole, so one that is cut short is never taken for the value. What a program that is over leaves of
/// one is a hidden file whose name ends in `.part`.
fn write_new(path: &Path, value: &[u8]) -> Result<(), NotSaved> {
    write_and_name(path, value, |part, path| fs::hard_link(part, path))
}

fn write_and_name(path: &Path, value: &[u8], name: impl Fn(&Path, &Path) -> io::Result<()>) -> Result<(), NotSaved> {
    let failed = |error: io::Error| NotSaved::Failed(error.to_string());
    let part = write_part(path, value).map_err(failed)?;
    let named = name(&part, path);
    // whatever came of it, this name is not for anybody
    let _ = fs::remove_file(&part);
    let written = named.or_else(|error| match error.kind() {
        io::ErrorKind::AlreadyExists => Err(error),
        // a file system without links, as a memory card's: what is left is to write in place
        _ => write_private(path, value),
    });
    written.map_err(|error| match error.kind() {
        io::ErrorKind::AlreadyExists => NotSaved::Exists,
        _ => failed(error),
    })
}

/// Writes `value` beside `path`, under a name nothing has.
fn write_part(path: &Path, value: &[u8]) -> io::Result<PathBuf> {
    static NEXT: AtomicUsize = AtomicUsize::new(0);
    loop {
        let name = format!(".malachi-tui.{}.{}.part", std::process::id(), NEXT.fetch_add(1, Ordering::Relaxed));
        let part = path.with_file_name(name);
        match write_private(&part, value) {
            // left by a program that had this number before
            Err(error) if error.kind() == io::ErrorKind::AlreadyExists => {}
            written => return written.map(|()| part),
        }
    }
}

fn write_private(path: &Path, value: &[u8]) -> io::Result<()> {
    let mut file = OpenOptions::new().write(true).create_new(true).mode(0o600).open(path)?;
    file.write_all(value).and_then(|()| file.sync_all()).inspect_err(|_| {
        // half a value would be taken for one
        let _ = fs::remove_file(path);
    })
}

#[cfg(test)]
mod tests {
    use std::os::unix::fs::PermissionsExt as _;

    use std::time::Duration;

    use malachi_client::api::{OpenStreamEvent, SearchRecords};
    use malachi_client::http::{Authorities, Node, Origin, Plaintext};
    use malachi_client::live::Change;
    use malachi_client::scan::Scan;
    use serde_json::json;

    use super::*;
    use crate::prefs::{Choice, Prefs};
    use crate::stage::fake_node::{FakeNode, Reply};

    type Arrives = mpsc::Receiver<Message>;

    fn place(name: &str) -> PathBuf {
        std::env::temp_dir().join(format!("malachi-tui-{name}-{}", std::process::id()))
    }

    async fn outside(node: &FakeNode, home: &Path) -> (Outside, Arrives) {
        let client =
            Node::new(Origin::new(&node.origin(), Plaintext::ThisMachine).unwrap(), "test", Authorities::default())
                .unwrap();
        let session = client.redeem("a-code-of-a-test", "a-verifier").await.unwrap();
        let home = home.display().to_string();
        Outside::new(session, File::find(|name| (name == "XDG_CONFIG_HOME").then(|| home.clone())))
    }

    /// The first message `wanted` takes, the others left aside.
    async fn heard<T>(arrives: &mut Arrives, wanted: impl Fn(Message) -> Option<T>) -> T {
        let wait = async {
            loop {
                if let Some(found) = wanted(arrives.recv().await.unwrap()) {
                    return found;
                }
            }
        };
        tokio::time::timeout(Duration::from_secs(20), wait).await.unwrap()
    }

    async fn until(what: &str, done: impl Fn() -> bool) {
        for _ in 0..4000 {
            if done() {
                return;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        panic!("never happened: {what}");
    }

    fn standing(group: usize) -> Question {
        Question::Standing { group: format!("group-{group}"), topic: "orders".to_owned() }
    }

    #[tokio::test]
    async fn it_follows_the_live_view_and_leaves_nothing_open() {
        let node = FakeNode::start();
        let (mut outside, mut arrives) = outside(&node, &place("live")).await;
        let is_snapshot =
            |message| matches!(message, Message::Live(Change::Event(OpenStreamEvent::Snapshot(_)))).then_some(());
        heard(&mut arrives, is_snapshot).await;
        outside.perform(Effect::Pause(true));
        until("the paused view closed", || node.open() == 0).await;
        outside.perform(Effect::Pause(false));
        heard(&mut arrives, is_snapshot).await;
        drop(outside);
        until("everything closed", || node.open() == 0).await;
    }

    #[tokio::test]
    async fn four_groups_are_asked_at_once_and_what_is_forgotten_is_let_go() {
        let node = FakeNode::start();
        for group in 0..10 {
            node.always(&format!("/api/v1/groups/group-{group}"), Reply::json(200, &json!({})).held());
        }
        let (mut outside, _arrives) = outside(&node, &place("groups")).await;
        let asked = || node.seen().iter().filter(|seen| seen.path.starts_with("/api/v1/groups/")).count();
        for group in 0..10 {
            outside.perform(Effect::Ask(standing(group), 1));
        }
        until("four were asked", || asked() == 4).await;
        tokio::time::sleep(Duration::from_millis(100)).await;
        assert_eq!(asked(), 4);
        outside.perform(Effect::Forget((0..8).map(standing).collect()));
        until("the last two had their turn", || asked() == 6).await;
        // the live view and those two
        until("the first four closed", || node.open() == 3).await;
    }

    #[tokio::test]
    async fn an_answer_says_what_was_asked() {
        let node = FakeNode::start();
        let (mut outside, mut arrives) = outside(&node, &place("ask")).await;
        outside.perform(Effect::Ask(Question::Policies, 1));
        let (question, result) = heard(&mut arrives, |message| match message {
            Message::Got(question, result) => Some((question, result)),
            _ => None,
        })
        .await;
        assert!(question == Question::Policies && result.is_ok());
        node.always("/api/v1/policies", Reply::refusal(401, "errors.auth.unauthenticated"));
        outside.perform(Effect::Ask(Question::Policies, 1));
        let why = heard(&mut arrives, |message| match message {
            Message::Over(why) => Some(why),
            _ => None,
        });
        assert_eq!(why.await.unwrap().status, 401);
    }

    #[tokio::test]
    async fn a_change_is_previewed_and_made_and_what_came_of_each_is_told() {
        use malachi_client::api::DeleteTopic;

        use crate::change::{Asked, Done};
        use crate::stage::fake_node::changes;

        let node = FakeNode::start();
        for (path, answer) in changes("orders") {
            node.always(&path, Reply::json(200, &answer));
        }
        let (mut outside, mut arrives) = outside(&node, &place("change")).await;
        outside.perform(Effect::Preview(4, Asked::Delete(DeleteTopic { topic: "orders".to_owned() })));
        let planned = heard(&mut arrives, |message| match message {
            Message::Planned(4, result) => Some(result),
            _ => None,
        });
        let planned = planned.await.unwrap();
        assert_eq!(node.seen_at("/api/v1/topics/orders/delete"), []);
        outside.perform(Effect::Make(5, planned));
        let done = heard(&mut arrives, |message| match message {
            Message::Made(5, result) => Some(result),
            _ => None,
        });
        assert!(matches!(done.await, Ok(Done::Deleted(_))));
    }

    #[tokio::test]
    async fn a_search_that_is_stopped_or_replaced_closes_its_connection() {
        let node = FakeNode::start();
        node.always(
            "/api/v1/records",
            Reply::events(&[("e.1", "phase", json!({ "ranges": [0], "seeking": true }))]).held(),
        );
        let (mut outside, mut arrives) = outside(&node, &place("scan")).await;
        let mut begin = |run: u64| {
            let mut scan = Scan::start(SearchRecords { topic: "orders".to_owned(), ..SearchRecords::default() });
            let attempt = Box::new(scan.attempt().unwrap());
            outside.perform(Effect::Scan { run, attempt, after: Duration::ZERO });
        };
        let is_of = |wanted| move |message| matches!(message, Message::Scan { run, .. } if run == wanted).then_some(());
        begin(1);
        heard(&mut arrives, is_of(1)).await;
        begin(2);
        heard(&mut arrives, is_of(2)).await;
        until("the first search closed", || node.open() == 2).await;
        outside.perform(Effect::StopScan);
        until("the second closed", || node.open() == 1).await;
    }

    #[tokio::test]
    async fn a_value_is_saved_whole_and_what_was_there_stays() {
        let node = FakeNode::start();
        let value = b"\0\xff\x1b[31m".to_vec();
        node.next(
            "/api/v1/topics/orders/records/3.a/value",
            [
                Reply::file("application/octet-stream", value.clone()),
                Reply::file("application/octet-stream", b"other".to_vec()),
                Reply::refusal(404, "errors.http.not_found"),
            ],
        );
        let (mut outside, mut arrives) = outside(&node, &place("save")).await;
        let path = place("saved");
        let mut results = Vec::new();
        for _ in 0..3 {
            let (topic, cursor) = ("orders".to_owned(), "3.a".to_owned());
            outside.perform(Effect::Save { path: path.clone(), topic, cursor });
            results.push(
                heard(&mut arrives, |message| match message {
                    Message::Saved(_, result) => Some(result),
                    _ => None,
                })
                .await,
            );
        }
        assert!(
            matches!(results.as_slice(), [Ok(()), Err(NotSaved::Exists), Err(NotSaved::NotRead(_))]),
            "{results:?}"
        );
        assert_eq!(fs::read(&path).unwrap(), value);
        fs::remove_file(path).unwrap();
    }

    #[tokio::test]
    async fn choices_are_kept_and_it_says_when_they_are_not() {
        let node = FakeNode::start();
        let home = place("home");
        let (mut kept, _arrives) = outside(&node, &home).await;
        let mut prefs = Prefs::default();
        prefs.set_named(Choice::Theme, "dark");
        kept.perform(Effect::Keep(prefs));
        assert!(fs::read_to_string(home.join("malachi/tui.json")).unwrap().contains("dark"));
        fs::remove_dir_all(&home).unwrap();
        fs::write(&home, "a file where a directory should be").unwrap();
        let (mut refused, mut arrives) = outside(&node, &home).await;
        refused.perform(Effect::Keep(prefs));
        heard(&mut arrives, |message| matches!(message, Message::NotKept(_)).then_some(())).await;
        fs::remove_file(home).unwrap();
    }

    #[test]
    fn a_value_goes_to_a_new_file_of_its_owner_and_never_over_another() {
        let home = place("value");
        fs::create_dir(&home).unwrap();
        let path = home.join("value");
        write_new(&path, b"\0one").unwrap();
        assert!(matches!(write_new(&path, b"two"), Err(NotSaved::Exists)));
        assert_eq!(fs::read(&path).unwrap(), b"\0one");
        assert_eq!(fs::metadata(&path).unwrap().permissions().mode() & 0o777, 0o600);
        // nor through a link to one that is not there yet
        let link = path.with_extension("link");
        std::os::unix::fs::symlink(path.with_extension("target"), &link).unwrap();
        assert!(matches!(write_new(&link, b"two"), Err(NotSaved::Exists)));
        assert!(matches!(write_new(&path.join("in"), b""), Err(NotSaved::Failed(_))));
        let mut left: Vec<_> =
            fs::read_dir(&home).unwrap().map(|file| file.unwrap().file_name().into_string().unwrap()).collect();
        left.sort();
        assert_eq!(left, ["value", "value.link"], "nothing is left beside it");
        fs::remove_dir_all(home).unwrap();
    }

    #[test]
    fn a_value_has_its_name_once_it_is_whole() {
        let home = place("whole");
        fs::create_dir(&home).unwrap();
        let path = home.join("value");
        let named = write_and_name(&path, b"all of it", |part, to| {
            assert_eq!((to, fs::read(part).unwrap().as_slice()), (path.as_path(), b"all of it".as_slice()));
            assert!(!to.exists());
            fs::hard_link(part, to)
        });
        named.unwrap();
        assert_eq!(fs::read(&path).unwrap(), b"all of it");

        // where there are no links it is written all the same, and never over another
        let card = home.join("card");
        let no_links = |_: &Path, _: &Path| Err(io::ErrorKind::PermissionDenied.into());
        write_and_name(&card, b"one", no_links).unwrap();
        assert!(matches!(write_and_name(&card, b"two", no_links), Err(NotSaved::Exists)));
        assert_eq!(fs::read(&card).unwrap(), b"one");
        assert_eq!(fs::read_dir(&home).unwrap().count(), 2, "nothing is left beside them");
        fs::remove_dir_all(home).unwrap();
    }

    #[test]
    fn what_an_earlier_program_left_is_not_in_the_way() {
        let home = place("left");
        fs::create_dir(&home).unwrap();
        for number in 0..100 {
            fs::write(home.join(format!(".malachi-tui.{}.{number}.part", std::process::id())), "left").unwrap();
        }
        write_new(&home.join("value"), b"one").unwrap();
        assert_eq!(fs::read(home.join("value")).unwrap(), b"one");
        assert_eq!(fs::read_dir(&home).unwrap().count(), 101, "what was there stays");
        fs::remove_dir_all(home).unwrap();
    }

    #[tokio::test]
    async fn it_says_that_choices_are_not_kept_however_much_waits_to_be_shown() {
        let node = FakeNode::start();
        let home = place("busy");
        fs::write(&home, "a file where a directory should be").unwrap();
        let (mut outside, mut arrives) = outside(&node, &home).await;
        while outside.messages.try_send(Message::NotKept("filler".to_owned())).is_ok() {}
        outside.perform(Effect::Keep(Prefs::default()));
        heard(&mut arrives, |message| match message {
            Message::NotKept(why) => (why != "filler").then_some(()),
            _ => None,
        })
        .await;
        fs::remove_file(home).unwrap();
    }
}
