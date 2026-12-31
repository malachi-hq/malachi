//! The screen that waits for the operator to approve this terminal in the browser.

use std::rc::Rc;
use std::sync::Arc;
use std::time::{Duration, Instant};

use malachi_client::api::{Me, Problem};
use malachi_client::catalog::Catalog;
use malachi_client::failure::Failure;
use malachi_client::http::{Origin, Session};
use malachi_client::login::Login;
use malachi_client::text::SafeText;
use malachi_tui_core::{App, Event, Hits, Key, State, Theme};
use ratatui::Frame;
use ratatui::layout::Rect;
use unicode_width::UnicodeWidthStr as _;
use zeroize::Zeroizing;

use crate::draw::{Painter, columns, wrap};
use crate::window::plain;

/// How long the browser has to come back.
const WITHIN: Duration = Duration::from_secs(300);

pub(crate) enum Effect {
    /// Ask the node who this is without a login, which one with authentication disabled answers.
    Try,
    /// Wait for the browser on a port of this machine.
    Listen(Arc<Login>),
    Browse(String),
    Redeem(Arc<Login>, Zeroizing<String>),
    /// Stop whatever is under way.
    Stop,
}

pub(crate) enum Message {
    /// Who this is, or why it is nobody.
    In(Result<Box<(Session, Me)>, Failure>),
    /// The port that waits, or nothing when none could be opened.
    Listening(Option<u16>),
    Code(Zeroizing<String>),
}

enum Phase {
    /// The first request is under way.
    Trying,
    /// The port is being opened.
    Opening,
    Waiting {
        page: String,
        until: Instant,
    },
    /// The code typed so far. It is not a [`crate::line::Line`]: it is wiped when dropped, and there is nothing in it
    /// to correct.
    Pasting {
        page: String,
        code: Zeroizing<String>,
        refused: bool,
    },
    Redeeming,
    Failed {
        why: SafeText,
        detail: Option<SafeText>,
        hint: Option<&'static str>,
    },
}

/// The login, until there is a session or the operator gives up.
pub(crate) struct Signin {
    phase: Phase,
    login: Option<Arc<Login>>,
    /// Where the node is for this program, and where it is for the browser.
    origin: Origin,
    seen_at: Origin,
    /// Whether a browser on this machine can be opened.
    local: bool,
    catalog: &'static Catalog,
    theme: Theme,
    /// Why the last session ended.
    ended: Option<SafeText>,
    pub done: Option<Box<(Session, Me)>>,
    gave_up: bool,
    clock: Rc<dyn Fn() -> Instant>,
}

impl Signin {
    pub(crate) fn new(
        (origin, seen_at): (Origin, Origin),
        local: bool,
        catalog: &'static Catalog,
        theme: Theme,
        clock: Rc<dyn Fn() -> Instant>,
    ) -> Self {
        let (phase, login, ended, done) = (Phase::Trying, None, None, None);
        Self { phase, login, origin, seen_at, local, catalog, theme, ended, done, gave_up: false, clock }
    }

    /// Says why the last session ended.
    pub(crate) fn after(mut self, why: Option<&Problem>) -> Self {
        self.ended = Some(match why {
            Some(problem) => self.catalog.problem(problem),
            None => self.t("tui.login.ended"),
        });
        self
    }

    fn t(&self, key: &str) -> SafeText {
        SafeText::new(self.catalog.text(key))
    }

    fn start(&mut self) -> Vec<Effect> {
        // a code is of the one login that asked for it, so each try has a new one
        let login = match Login::new() {
            Ok(login) => Arc::new(login),
            Err(error) => {
                self.phase = Phase::Failed { why: SafeText::new(&error.to_string()), detail: None, hint: None };
                return Vec::new();
            }
        };
        self.login = Some(Arc::clone(&login));
        if self.local {
            self.phase = Phase::Opening;
            return vec![Effect::Listen(login)];
        }
        self.phase =
            Phase::Pasting { page: login.page(&self.seen_at, None), code: Zeroizing::default(), refused: false };
        Vec::new()
    }

    fn hear(&mut self, message: Message) -> Vec<Effect> {
        match message {
            Message::In(Ok(session)) => self.done = Some(session),
            Message::In(Err(failure)) => {
                if matches!(self.phase, Phase::Trying) && failure.status() == Some(401) {
                    return self.start();
                }
                let said = failure.said(self.catalog);
                // the code lives in the one node that gave it
                let hint = matches!(self.phase, Phase::Redeeming).then_some("tui.login.same_node");
                self.phase = Phase::Failed { why: said.message, detail: said.detail, hint };
            }
            Message::Listening(Some(port)) if matches!(self.phase, Phase::Opening) => {
                let Some(login) = &self.login else { return Vec::new() };
                let page = login.page(&self.seen_at, Some(port));
                self.phase = Phase::Waiting { page: page.clone(), until: (self.clock)() + WITHIN };
                return vec![Effect::Browse(page)];
            }
            Message::Listening(None) if matches!(self.phase, Phase::Opening) => {
                self.local = false;
                return self.start();
            }
            Message::Code(code) if matches!(self.phase, Phase::Waiting { .. }) => return self.redeem(code),
            Message::Listening(_) | Message::Code(_) => {}
        }
        Vec::new()
    }

    fn redeem(&mut self, code: Zeroizing<String>) -> Vec<Effect> {
        let Some(login) = self.login.take() else { return Vec::new() };
        self.phase = Phase::Redeeming;
        vec![Effect::Redeem(login, code)]
    }

    fn press(&mut self, key: Key) -> Vec<Effect> {
        if key == Key::Ctrl('c') {
            self.gave_up = true;
            return Vec::new();
        }
        match (&mut self.phase, key) {
            (Phase::Pasting { code, .. }, Key::Enter) => match Login::pasted(code) {
                Some(code) => return self.redeem(code),
                None => {
                    if let Phase::Pasting { refused, .. } = &mut self.phase {
                        *refused = true;
                    }
                }
            },
            (Phase::Pasting { code, refused, .. }, Key::Char(typed)) => {
                *refused = false;
                type_in(code, typed.encode_utf8(&mut [0; 4]));
            }
            (Phase::Pasting { code, .. }, Key::Backspace) => {
                code.pop();
            }
            (Phase::Pasting { code, .. }, Key::Ctrl('u')) => *code = Zeroizing::default(),
            (Phase::Waiting { .. } | Phase::Opening, Key::Char('c')) => {
                self.local = false;
                let mut effects = vec![Effect::Stop];
                effects.extend(self.start());
                return effects;
            }
            (Phase::Failed { .. }, Key::Enter) => {
                self.phase = Phase::Trying;
                return vec![Effect::Try];
            }
            (_, Key::Esc | Key::Char('q')) => self.gave_up = true,
            _ => {}
        }
        Vec::new()
    }

    fn tick(&mut self) -> Vec<Effect> {
        match self.phase {
            Phase::Waiting { until, .. } if until <= (self.clock)() => {
                self.phase = Phase::Failed { why: self.t("tui.login.expired"), detail: None, hint: None };
                vec![Effect::Stop]
            }
            _ => Vec::new(),
        }
    }

    fn draw(&self, painter: &mut Painter<'_>, area: Rect) {
        let room = usize::from(area.width).saturating_sub(2);
        let theme = painter.theme;
        let title = self.t("cli_login.title");
        painter.put(area.x + 1, area.y, room, "malachi", theme.title());
        painter.put(area.x + 10, area.y, room.saturating_sub(9), &self.origin.to_string(), theme.muted());
        let right = area.right().saturating_sub(columns(title.width()) + 1);
        painter.put(right, area.y, title.width(), &title, theme.title());
        let mut y = area.y + 2;
        if let Some(ended) = &self.ended {
            y = sentence(painter, area, y, Some(State::Fenced), ended);
        }
        let hints = match &self.phase {
            Phase::Trying | Phase::Opening | Phase::Redeeming => {
                let text = self.catalog.fill("tui.login.asking", &[("node", &self.origin)]);
                sentence(painter, area, y, Some(State::Unknown), &text);
                "tui.login.keys_wait"
            }
            Phase::Waiting { page, until } => {
                y = sentence(painter, area, y, None, &self.t("tui.login.approve"));
                y = address(painter, area, y, page);
                let left = until.saturating_duration_since((self.clock)()).as_secs();
                let left = format!("{}:{:02}", left / 60, left % 60);
                let text = self.catalog.fill("tui.login.waiting", &[("left", &left)]);
                y = sentence(painter, area, y, Some(State::Unknown), &text);
                sentence(painter, area, y, None, &self.t("tui.login.elsewhere"));
                "tui.login.keys_browser"
            }
            Phase::Pasting { page, code, refused } => {
                y = sentence(painter, area, y, None, &self.t("tui.login.open"));
                y = address(painter, area, y, page);
                y = self.code(painter, area, y, code);
                if *refused {
                    y = sentence(painter, area, y, Some(State::Damaged), &self.t("tui.login.not_a_code"));
                }
                y = sentence(painter, area, y, None, &self.t("tui.login.once"));
                sentence(painter, area, y, None, &self.t("cli_login.never_share"));
                "tui.login.keys_paste"
            }
            Phase::Failed { why, detail, hint } => {
                y = sentence(painter, area, y, Some(State::Damaged), why);
                for text in detail.iter().cloned().chain(hint.map(|hint| self.t(hint))) {
                    y = sentence(painter, area, y, None, &text);
                }
                "tui.login.keys_failed"
            }
        };
        painter.put(area.x + 1, area.bottom().saturating_sub(1), room, &self.t(hints), theme.muted());
    }

    fn code(&self, painter: &mut Painter<'_>, area: Rect, y: u16, code: &str) -> u16 {
        let room = usize::from(area.width).saturating_sub(2);
        if y < area.bottom() {
            let taken = painter.put(area.x + 1, y, room, &self.t("tui.login.code"), painter.theme.muted()) + 2;
            let typed = code.chars().count();
            let width = columns(room).saturating_sub(taken).min(64);
            let place = Rect { x: area.x + 1 + taken, y, width, height: 1 };
            painter.typed(place, &painter.marks.hidden.repeat(typed), typed, "", true);
        }
        y + 2
    }
}

// longer than any code, and short of what a wrong paste may hold
const LONGEST: usize = 512;

fn type_in(code: &mut Zeroizing<String>, text: &str) {
    if code.capacity() < LONGEST {
        // at once, so that no copy of it is left behind as it grows
        let mut whole = Zeroizing::new(String::with_capacity(LONGEST));
        whole.push_str(code);
        *code = whole;
    }
    for typed in text.chars().filter(|typed| !typed.is_control() && !typed.is_whitespace()) {
        if code.len() + typed.len_utf8() <= LONGEST {
            code.push(typed);
        }
    }
}

fn sentence(painter: &mut Painter<'_>, area: Rect, mut y: u16, state: Option<State>, text: &str) -> u16 {
    let indent = if state.is_some() { 2 } else { 0 };
    let theme = painter.theme;
    if let Some(state) = state.filter(|_| y < area.bottom()) {
        painter.put(area.x + 1, y, 1, &state.shape(theme.glyphs).to_string(), theme.state(state));
    }
    let room = usize::from(area.width).saturating_sub(2 + indent);
    for line in wrap(text, room) {
        if y < area.bottom() {
            painter.put(area.x + 1 + columns(indent), y, room, &line, theme.base());
        }
        y += 1;
    }
    y + 1
}

/// The address, from the first column on and with nothing around it, so that it can be selected and copied whole.
fn address(painter: &mut Painter<'_>, area: Rect, mut y: u16, page: &str) -> u16 {
    let width = usize::from(area.width).max(1);
    let characters: Vec<char> = page.chars().collect();
    for part in characters.chunks(width) {
        if y < area.bottom() {
            let part: String = part.iter().collect();
            painter.put(area.x, y, width, &part, painter.theme.accent());
        }
        y += 1;
    }
    y + 1
}

impl App for Signin {
    type Message = Message;
    type Effect = Effect;

    fn update(&mut self, event: Event<Message>) -> Vec<Effect> {
        match event {
            Event::Key(key) => self.press(key),
            Event::Message(message) => self.hear(message),
            Event::Tick => self.tick(),
            Event::Paste(text) => {
                let text = Zeroizing::new(text);
                if let Phase::Pasting { code, refused, .. } = &mut self.phase {
                    *refused = false;
                    type_in(code, &text);
                }
                Vec::new()
            }
            Event::Click { .. } | Event::Wheel { .. } | Event::Resized => Vec::new(),
        }
    }

    fn render(&mut self, frame: &mut Frame<'_>) {
        let (area, mut hits, theme) = (frame.area(), Hits::default(), self.theme);
        let mut painter = plain(frame, &mut hits, &theme);
        self.draw(&mut painter, area);
        painter.finish();
    }

    fn is_over(&self) -> bool {
        self.gave_up || self.done.is_some()
    }
}

#[cfg(test)]
mod tests {
    use std::cell::Cell;

    use malachi_client::catalog::Locale;
    use malachi_client::http::{Authorities, Node, Plaintext};
    use malachi_tui_core::state::Glyphs;
    use malachi_tui_core::theme::{Background, Depth, Scheme};
    use ratatui::Terminal;
    use ratatui::backend::TestBackend;
    use serde_json::json;

    use super::*;
    use crate::stage::fake_node::FakeNode;
    use crate::stage::{me, shown};

    const CODE: &str = "Zm9vYmFyYmF6cXV4-_01";

    struct Desk {
        signin: Signin,
        clock: Rc<Cell<Instant>>,
        size: (u16, u16),
    }

    impl Desk {
        fn new(local: bool) -> Self {
            let clock = Rc::new(Cell::new(Instant::now()));
            let now = Rc::clone(&clock);
            let at = |address| Origin::new(address, Plaintext::Anywhere).unwrap();
            let origins = (at("http://10.0.0.1:4041"), at("http://localhost:9000"));
            let catalog = Catalog::of(Locale::EnUs);
            let signin = Signin::new(
                origins,
                local,
                catalog,
                Theme::new(Depth::Ansi256, Scheme::Dark, Background::Terminal, Glyphs::Unicode),
                Rc::new(move || now.get()),
            );
            Self { signin, clock, size: (80, 24) }
        }

        /// One whose node asks for a login.
        fn asked(local: bool) -> (Self, Vec<Effect>) {
            let mut desk = Self::new(local);
            let effects = desk.hear(Message::In(Err(refused(401, "errors.auth.unauthenticated"))));
            (desk, effects)
        }

        fn hear(&mut self, message: Message) -> Vec<Effect> {
            self.signin.update(Event::Message(message))
        }

        fn press(&mut self, key: Key) -> Vec<Effect> {
            self.signin.update(Event::Key(key))
        }

        fn text(&self) -> String {
            let mut terminal = Terminal::new(TestBackend::new(self.size.0, self.size.1)).unwrap();
            let (mut hits, theme) = (Hits::default(), self.signin.theme);
            terminal
                .draw(|frame| {
                    let area = frame.area();
                    self.signin.draw(&mut plain(frame, &mut hits, &theme), area);
                })
                .unwrap();
            shown(&terminal)
        }
    }

    fn refused(status: u16, kind: &str) -> Failure {
        Failure::Refused(Box::new(problem(status, kind)))
    }

    fn problem(status: u16, kind: &str) -> Problem {
        serde_json::from_value(json!({ "type": kind, "status": status })).unwrap()
    }

    /// The page without what is new in each login.
    fn page_of(effects: &[Effect]) -> &str {
        let [Effect::Browse(page)] = effects else { panic!("no page to open") };
        page
    }

    #[test]
    fn a_node_that_asks_for_no_login_is_entered_at_once() {
        let node = FakeNode::start();
        let runtime = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
        let client =
            Node::new(Origin::new(&node.origin(), Plaintext::ThisMachine).unwrap(), "test", Authorities::default())
                .unwrap();
        let session = runtime.block_on(async { client.without_login() });
        let mut desk = Desk::new(true);
        assert!(desk.text().contains("Asking http://10.0.0.1:4041"), "{}", desk.text());
        assert!(desk.hear(Message::In(Ok(Box::new((session, me(None)))))).is_empty());
        assert!(desk.signin.is_over() && desk.signin.done.is_some());
    }

    #[test]
    fn the_browser_of_this_machine_comes_back_to_a_port() {
        let (mut desk, effects) = Desk::asked(true);
        assert!(matches!(effects.as_slice(), [Effect::Listen(_)]));
        let effects = desk.hear(Message::Listening(Some(53122)));
        let page = page_of(&effects).to_owned();
        assert!(page.starts_with("http://localhost:9000/authorize-cli?challenge="), "{page}");
        assert!(page.ends_with("&port=53122"), "{page}");
        let shown = desk.text();
        assert!(shown.replace('\n', "").contains(&page), "{shown}");
        assert!(shown.contains("5:00 left") && shown.contains("press c to paste"), "{shown}");
        let effects = desk.hear(Message::Code(Zeroizing::new(CODE.to_owned())));
        assert!(matches!(effects.as_slice(), [Effect::Redeem(_, code)] if code.as_str() == CODE));
        assert!(!desk.text().contains(CODE));
        // the browser asks once more, and there is nothing left to give for it
        assert!(desk.hear(Message::Code(Zeroizing::new(CODE.to_owned()))).is_empty());
    }

    #[test]
    fn a_browser_that_does_not_come_back_is_waited_for_five_minutes() {
        let (mut desk, _) = Desk::asked(true);
        desk.hear(Message::Listening(Some(53122)));
        desk.clock.set(desk.clock.get() + Duration::from_secs(299));
        assert!(desk.signin.update(Event::Tick).is_empty());
        assert!(desk.text().contains("0:01 left"));
        desk.clock.set(desk.clock.get() + Duration::from_secs(1));
        assert!(matches!(desk.signin.update(Event::Tick).as_slice(), [Effect::Stop]));
        assert!(desk.text().contains("did not come back in time"), "{}", desk.text());
        assert!(desk.hear(Message::Code(Zeroizing::new(CODE.to_owned()))).is_empty(), "too late");
        assert!(matches!(desk.press(Key::Enter).as_slice(), [Effect::Try]));
    }

    #[test]
    fn a_code_is_pasted_or_typed_and_never_shown() {
        let (mut desk, effects) = Desk::asked(false);
        assert!(effects.is_empty(), "no port is opened and no browser either");
        assert!(!desk.text().contains("port="));
        desk.signin.update(Event::Paste(" not a code\n".to_owned()));
        assert!(desk.press(Key::Enter).is_empty());
        assert!(desk.text().contains("This is not a code"), "{}", desk.text());
        desk.press(Key::Ctrl('u'));
        // the keys of the screen are letters here
        for key in "qc".chars() {
            desk.press(Key::Char(key));
        }
        assert!(desk.text().contains("Code  ••_") && !desk.signin.is_over(), "{}", desk.text());
        desk.press(Key::Backspace);
        desk.press(Key::Backspace);
        desk.signin.update(Event::Paste(format!("{CODE}\r\n")));
        let shown = desk.text();
        assert!(shown.contains(&"•".repeat(CODE.len())) && !shown.contains(CODE), "{shown}");
        // each login has an address of its own, which ends where the empty line is
        let (before, rest) = shown.split_once("http://localhost:9000/authorize-cli").unwrap();
        let (_, after) = rest.split_once("\n\n").unwrap();
        insta::with_settings!({ omit_expression => true, prepend_module_to_snapshot => false }, {
            insta::assert_snapshot!("login", format!("{before}[ADDRESS]\n\n{after}"));
        });
        assert!(matches!(desk.press(Key::Enter).as_slice(), [Effect::Redeem(_, code)] if code.as_str() == CODE));
    }

    #[test]
    fn what_is_pasted_has_an_end() {
        let (mut desk, _) = Desk::asked(false);
        desk.signin.update(Event::Paste("é".repeat(10_000)));
        let Phase::Pasting { code, .. } = &desk.signin.phase else { panic!() };
        assert_eq!((code.len(), code.capacity()), (LONGEST, LONGEST));
    }

    #[test]
    fn the_operator_changes_to_pasting_and_so_does_a_machine_without_a_port() {
        let (mut desk, _) = Desk::asked(true);
        desk.hear(Message::Listening(Some(53122)));
        assert!(matches!(desk.press(Key::Char('c')).as_slice(), [Effect::Stop]));
        assert!(matches!(desk.signin.phase, Phase::Pasting { .. }));
        assert!(desk.hear(Message::Listening(Some(1))).is_empty(), "of the login that was left");
        let (mut desk, _) = Desk::asked(true);
        assert!(desk.hear(Message::Listening(None)).is_empty());
        assert!(matches!(desk.signin.phase, Phase::Pasting { .. }));
    }

    #[test]
    fn a_refused_code_says_which_node_it_is_good_on() {
        let (mut desk, _) = Desk::asked(false);
        desk.signin.update(Event::Paste(CODE.to_owned()));
        desk.press(Key::Enter);
        assert!(desk.hear(Message::In(Err(refused(401, "errors.auth.cli_code_invalid")))).is_empty());
        let shown = desk.text();
        assert!(shown.contains("good only on the node that gave it"), "{shown}");
        let mut desk = Desk::new(false);
        desk.hear(Message::In(Err(Failure::Unreachable("connection refused".to_owned()))));
        let shown = desk.text();
        assert!(shown.contains("connection refused") && !shown.contains("load balancer"), "{shown}");
    }

    #[test]
    fn it_says_why_the_last_session_ended() {
        let after = |why: Option<&Problem>| {
            let mut desk = Desk::new(false);
            desk.signin = desk.signin.after(why);
            desk.text()
        };
        assert!(after(None).contains("The session is over."));
        let revoked = problem(401, "errors.auth.unauthenticated");
        assert!(after(Some(&revoked)).contains(&*Catalog::of(Locale::EnUs).problem(&revoked)));
    }

    #[test]
    fn it_is_left_from_anywhere_and_drawn_at_any_size() {
        for local in [true, false] {
            for key in [Key::Ctrl('c'), Key::Esc] {
                let (mut desk, _) = Desk::asked(local);
                assert!(!desk.signin.is_over());
                desk.press(key);
                assert!(desk.signin.is_over() && desk.signin.done.is_none());
            }
        }
        let (mut desk, _) = Desk::asked(true);
        desk.hear(Message::Listening(Some(53122)));
        for size in [(1, 1), (5, 40), (200, 3), (30, 8)] {
            desk.size = size;
            desk.text();
        }
        desk.press(Key::Char('q'));
        assert!(desk.signin.is_over());
    }
}
