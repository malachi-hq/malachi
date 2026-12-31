//! The console on a stage: the real one, fed by a node that is not one and drawn on a terminal in memory.

use std::cell::Cell;
use std::rc::Rc;
use std::time::{Duration, Instant};

use malachi_client::api::Me;
use malachi_client::http::{Authorities, Node, Origin, Plaintext, Session};
use malachi_client::scan;
use malachi_tui_core::theme::Environment;
use malachi_tui_core::{App as _, Event, Key};
use ratatui::Terminal;
use ratatui::backend::TestBackend;
use serde_json::Value;
use tokio::sync::mpsc;

use crate::app::{Console, Effect, Message, Surroundings};
use crate::prefs::Prefs;

#[path = "../../../testing/fake_node.rs"]
#[allow(dead_code, unreachable_pub, reason = "each test crate uses the part it needs")]
pub(crate) mod fake_node;

use fake_node::{FakeNode, examples, snapshot};

pub(crate) struct Stage {
    pub node: FakeNode,
    pub console: Console,
    pub session: Session,
    pub terminal: Terminal<TestBackend>,
    /// What was done outside, but for what only reads.
    pub done: Vec<Effect>,
    clock: Rc<Cell<Instant>>,
    runtime: tokio::runtime::Runtime,
}

/// The example the API gives for the answer of `path`.
pub(crate) fn example(path: &str) -> Value {
    examples().into_iter().find(|(known, _)| known == path).unwrap().1
}

/// Who is signed in, with this role and what it can do.
pub(crate) fn me(role: Option<&str>) -> Me {
    let mut me = example("/api/v1/me");
    let capabilities: &[&str] = match role {
        Some("admin") => &["read_cluster", "inspect_records", "manage_policies", "manage_users"],
        Some("editor") => &["read_cluster", "inspect_records", "manage_policies"],
        Some(_) => &["read_cluster"],
        None => &[],
    };
    me["username"] = "ana".into();
    me["role"] = role.into();
    me["capabilities"] = capabilities.into();
    me["locale"] = "en_US".into();
    me["cluster"]["name"] = "prod-1".into();
    serde_json::from_value(me).unwrap()
}

/// The window as text.
pub(crate) fn shown(terminal: &Terminal<TestBackend>) -> String {
    let buffer = terminal.backend().buffer();
    let line = |cells: &[ratatui::buffer::Cell]| {
        cells.iter().map(ratatui::buffer::Cell::symbol).collect::<String>().trim_end().to_owned()
    };
    buffer.content.chunks(usize::from(buffer.area.width)).map(line).collect::<Vec<_>>().join("\n")
}

impl Stage {
    pub(crate) fn of(node: FakeNode, role: Option<&str>, size: (u16, u16)) -> Self {
        let runtime = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
        let client =
            Node::new(Origin::new(&node.origin(), Plaintext::ThisMachine).unwrap(), "test", Authorities::default())
                .unwrap();
        let session = runtime.block_on(client.redeem("a-code-of-a-test", "a-verifier")).unwrap();
        let clock = Rc::new(Cell::new(Instant::now()));
        let now = Rc::clone(&clock);
        let around = Surroundings {
            environment: Environment { term: "xterm-256color".to_owned(), is_terminal: true, ..Environment::default() },
            kept_in: Some("~/.config/malachi/tui.json".to_owned()),
            ..Surroundings::default()
        };
        let console = Console::new(me(role), Prefs::default(), Prefs::default(), around, Rc::new(move || now.get()));
        let terminal = Terminal::new(TestBackend::new(size.0, size.1)).unwrap();
        let mut stage = Self { node, console, session, terminal, done: Vec::new(), clock, runtime };
        stage.draw();
        let effects = stage.console.begin();
        stage.perform(effects);
        stage
    }

    /// The live view as the node first tells it.
    pub(crate) fn live(&mut self) {
        self.told(snapshot());
    }

    pub(crate) fn told(&mut self, snapshot: Value) {
        use malachi_client::live::{Change, Status};

        let event = serde_json::from_value(snapshot).unwrap();
        self.hear(Message::Live(Change::Status(Status::Live)));
        self.hear(Message::Live(Change::Event(malachi_client::api::OpenStreamEvent::Snapshot(event))));
    }

    /// Does what `effects` say, and what comes of that, until nothing is left.
    fn perform(&mut self, effects: Vec<Effect>) {
        for effect in effects {
            match effect {
                Effect::Ask(question, pages) => {
                    let result = self.runtime.block_on(question.clone().ask(&self.session, pages));
                    self.hear(Message::Got(question, result));
                }
                Effect::Scan { run, attempt, .. } => {
                    let (send, mut changes) = mpsc::channel(100);
                    self.runtime.block_on(scan::run(self.session.clone(), *attempt, send));
                    while let Ok(change) = changes.try_recv() {
                        self.hear(Message::Scan { run, change });
                    }
                }
                Effect::Forget(_) => {}
                Effect::Preview(run, asked) => {
                    let result = self.runtime.block_on(asked.preview(&self.session));
                    self.hear(Message::Planned(run, result));
                }
                Effect::Make(run, planned) => {
                    let result = self.runtime.block_on(planned.apply(&self.session));
                    self.hear(Message::Made(run, result));
                }
                other => self.done.push(other),
            }
        }
    }

    pub(crate) fn hear(&mut self, message: Message) {
        self.send(Event::Message(message));
    }

    pub(crate) fn send(&mut self, event: Event<Message>) {
        let effects = self.console.update(event);
        self.perform(effects);
    }

    /// Presses each key, drawing after each as the loop does.
    pub(crate) fn press(&mut self, keys: impl IntoIterator<Item = Key>) {
        for key in keys {
            self.send(Event::Key(key));
            self.draw();
        }
    }

    /// Presses a key for each character, and enter for a new line.
    pub(crate) fn keys(&mut self, typed: &str) {
        self.press(typed.chars().map(|typed| if typed == '\n' { Key::Enter } else { Key::Char(typed) }));
    }

    /// Lets time go by, a second at a time. What arrived is drawn long before each is over.
    pub(crate) fn wait(&mut self, seconds: u64) {
        for _ in 0..seconds {
            self.draw();
            self.clock.set(self.clock.get() + Duration::from_secs(1));
            self.send(Event::Tick);
        }
    }

    pub(crate) fn resize(&mut self, width: u16, height: u16) {
        self.terminal.backend_mut().resize(width, height);
        self.send(Event::Resized);
        self.draw();
    }

    pub(crate) fn draw(&mut self) {
        let console = &mut self.console;
        self.terminal.draw(|frame| console.render(frame)).unwrap();
    }

    /// Has the console take `event`, and does nothing of what it asks for: that is left under way.
    pub(crate) fn only(&mut self, event: Event<Message>) -> Vec<Effect> {
        self.console.update(event)
    }

    /// The window as text.
    pub(crate) fn text(&mut self) -> String {
        self.draw();
        shown(&self.terminal)
    }

    /// Clicks on the first place that says `text`.
    pub(crate) fn click(&mut self, text: &str) {
        let (column, row) = self.place_of(text);
        self.send(Event::Click { column, row });
        self.draw();
    }

    /// The first place that says `text`.
    pub(crate) fn place_of(&mut self, text: &str) -> (u16, u16) {
        let shown = self.text();
        let found = shown
            .lines()
            .enumerate()
            .find_map(|(row, line)| Some((row, line.find(text).map(|at| line[..at].chars().count())?)));
        let Some((row, column)) = found else { panic!("{text} is not in\n{shown}") };
        (u16::try_from(column).unwrap(), u16::try_from(row).unwrap())
    }
}
