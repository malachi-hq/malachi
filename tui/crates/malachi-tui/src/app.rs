//! The console: what the operator sees and does, with nothing in it that waits, reads or writes.

use std::collections::{HashMap, HashSet};
use std::path::PathBuf;
use std::rc::Rc;
use std::time::{Duration, Instant};

use malachi_client::api::{Group, Me, MeCapability, Policies as PolicyList, Problem, Record, Role, TopicListing};
use malachi_client::catalog::{Catalog, Locale};
use malachi_client::failure::{Failure, NotDone};
use malachi_client::format::{self, Zone};
use malachi_client::listing::Listing;
use malachi_client::live::{self, Live};
use malachi_client::payload::indent_json;
use malachi_client::scan::{self, Attempt, Row as Found, Scan};
use malachi_client::sections::Section;
use malachi_client::text::{SafeText, Text};
use malachi_client::wire::Int;
use malachi_tui_core::nav::{Closed, Focus, Nav};
use malachi_tui_core::terminal::ToClipboard;
use malachi_tui_core::theme::probe::Answer as Probed;
use malachi_tui_core::theme::{Depth, Environment};
use malachi_tui_core::{App, Command, Event, Hits, Key, Keymap, State, Target, Theme};
use ratatui::Frame;

use crate::change::{Act, Asked, Dialog, Done, Form, Planned, Policies, Step};
use crate::line::Line;
use crate::overlay::{Does, Modal, Pick, Picks, matching, place_of};
use crate::page::{Ask, Entry, Go, Page, Place, Row, Spot};
use crate::prefs::{Choice, Prefs};
use crate::screens::{self, Ctx, Find, Kept, Part, RecordPart, Shown, topic_names, value_of};
use crate::store::{Answer, Question, Store};
use crate::table::Held;

/// How old what the node answers from may be: the broker's copy of the metadata, and the console's sample of it. The
/// read right after a change is answered from before it.
const SAMPLES_TURN: Duration = Duration::from_millis(2_100);
/// Rows of what lies over the screen are of this panel, which no screen has.
pub(crate) const OVER: usize = usize::MAX;
/// How long what the interface says of something done stays.
const SAID_FOR: Duration = Duration::from_secs(8);
/// Rows one notch of the wheel moves.
const NOTCH: isize = 3;

/// What is to happen outside.
#[derive(Debug, PartialEq)]
pub(crate) enum Effect {
    /// Ask the node, up to this many pages.
    Ask(Question, usize),
    /// Nobody waits for these any more.
    Forget(Vec<Question>),
    Pause(bool),
    /// Send one request of the search `run`, after a wait.
    Scan {
        run: u64,
        attempt: Box<Attempt>,
        after: Duration,
    },
    StopScan,
    /// Write a record's whole value to a new file.
    Save {
        path: PathBuf,
        topic: String,
        cursor: String,
    },
    /// Ask the node what a change would do, for the dialog that knows this number.
    Preview(u64, Asked),
    /// Make it.
    Make(u64, Planned),
    /// Have the terminal put this on its clipboard.
    Copy(ToClipboard),
    /// Keep the choices.
    Keep(Prefs),
    /// Have the terminal write colours, and tell clicks.
    Look {
        colored: bool,
        clicks: bool,
    },
}

/// What arrives from outside.
#[derive(Debug)]
#[allow(clippy::large_enum_variant, reason = "at most a hundred of them wait at once")]
pub(crate) enum Message {
    Got(Question, Result<Answer, Failure>),
    Live(live::Change),
    Scan {
        run: u64,
        change: scan::Change,
    },
    /// What a change would do.
    Planned(u64, Result<Planned, Failure>),
    /// How a change ended.
    Made(u64, Result<Done, NotDone>),
    /// Whether a value was written, and to where.
    Saved(PathBuf, Result<(), NotSaved>),
    /// The choices could not be kept.
    NotKept(String),
    /// The session is over, and why when the node ended it.
    Over(Option<Box<Problem>>),
}

/// Why a value was not written.
#[derive(Debug)]
pub(crate) enum NotSaved {
    Exists,
    Failed(String),
    NotRead(Failure),
}

/// How the console ended.
#[derive(Clone, Debug, PartialEq)]
pub(crate) enum End {
    Quit,
    /// The node ended the session.
    Session(Option<Box<Problem>>),
}

/// What is known of the terminal and of this machine.
#[derive(Clone, Debug, Default)]
pub(crate) struct Surroundings {
    pub environment: Environment,
    pub answer: Probed,
    /// The language of the system.
    pub language: String,
    /// Where the times are.
    pub zone: Zone,
    /// The file the choices are kept in, as it shows.
    pub kept_in: Option<String>,
}

impl Surroundings {
    pub(crate) fn theme(&self, prefs: Prefs) -> Theme {
        let depth = self.environment.depth(prefs.color, &self.answer);
        Theme::new(depth, self.environment.scheme(prefs.theme, &self.answer), prefs.background, prefs.glyphs)
    }

    pub(crate) fn colored(&self, prefs: Prefs) -> bool {
        self.environment.depth(prefs.color, &self.answer) != Depth::None
    }
}

/// A screen that is open, as the operator left it.
#[derive(Debug)]
pub(crate) struct Open {
    pub place: Place,
    pub view: usize,
    pub focus: Focus,
    /// The state of each table and text, by view, row and panel.
    pub held: HashMap<(usize, usize, usize), Held>,
    pub shown: [Shown; 2],
    asks: Vec<Question>,
}

impl Open {
    fn new(place: Place) -> Self {
        Self {
            place,
            view: 0,
            focus: Focus::default(),
            held: HashMap::new(),
            shown: <[Shown; 2]>::default(),
            asks: Vec::new(),
        }
    }

    pub(crate) fn held(&mut self, spot: Spot) -> Option<&mut Held> {
        self.held.get_mut(&self.key(spot)?)
    }

    fn key(&self, spot: Spot) -> Option<(usize, usize, usize)> {
        match spot {
            Spot::Table { row, panel } | Spot::Text { row, panel } => Some((self.view, row, panel)),
            Spot::Field { .. } => None,
        }
    }
}

pub(crate) struct Console {
    pub me: Me,
    pub nav: Nav<Open, Modal>,
    pub live: Live,
    pub store: Store,
    pub records: Kept,
    // what the search under way is known by, so nothing of an older one is taken in
    run: u64,
    topic: Option<String>,
    // the same for the changes
    changes: u64,
    // the record to open once it is read, unless something else is done meanwhile
    opening: Option<Question>,
    // how the console is to end once the operator has seen how a change did
    ending: Option<End>,
    // the topic of the last change, and when what the node answers is no longer from before it
    changed: Option<(String, Instant)>,
    pub prefs: Prefs,
    // without what only the command line asked for
    saved: Prefs,
    pub around: Surroundings,
    pub keymap: Keymap,
    pub catalog: &'static Catalog,
    pub theme: Theme,
    pub page: Page,
    pub stale: bool,
    pub wide: bool,
    pub hits: Hits,
    /// What the list over the screen offers, as it was drawn.
    pub offered: Vec<Does>,
    pub said: Option<(State, SafeText, Instant)>,
    /// How many seconds were drawn, for what is strong and dim in turn.
    pub beats: u32,
    paused: bool,
    pub over: Option<End>,
    clock: Rc<dyn Fn() -> Instant>,
}

impl Console {
    /// The console of `me`. `prefs` is what holds, and `saved` what is in the file.
    pub(crate) fn new(
        me: Me,
        prefs: Prefs,
        saved: Prefs,
        around: Surroundings,
        clock: Rc<dyn Fn() -> Instant>,
    ) -> Self {
        let first = if Section::Overview.open_to(&me) { Section::Overview } else { Section::Settings };
        Self {
            nav: Nav::new(Open::new(Place::Section(first))),
            live: Live::default(),
            store: Store::default(),
            records: Kept::default(),
            run: 0,
            topic: None,
            changes: 0,
            opening: None,
            ending: None,
            changed: None,
            keymap: Keymap::default(),
            catalog: Catalog::of(Locale::resolve(prefs.locale, Some(me.locale.raw()), &around.language)),
            theme: around.theme(prefs),
            page: Page::default(),
            stale: true,
            wide: false,
            hits: Hits::default(),
            offered: Vec::new(),
            said: None,
            beats: 0,
            paused: false,
            over: None,
            me,
            prefs,
            saved,
            around,
            clock,
        }
    }

    /// What is to happen before the first event.
    pub(crate) fn begin(&mut self) -> Vec<Effect> {
        let mut effects = vec![self.look()];
        self.settle();
        self.ask(&mut effects);
        effects
    }

    /// Says that the file of the choices could not be read, so the defaults hold.
    pub(crate) fn say_unreadable(&mut self) {
        self.say(State::Fenced, self.t("tui.settings.unreadable"));
    }

    /// The choices that hold, and those of the file.
    pub(crate) fn choices(&self) -> (Prefs, Prefs) {
        (self.prefs, self.saved)
    }

    pub(crate) fn now(&self) -> Instant {
        (self.clock)()
    }

    pub(crate) fn t(&self, key: &str) -> SafeText {
        SafeText::new(self.catalog.text(key))
    }

    /// Makes the page again if anything it shows changed.
    pub(crate) fn settle(&mut self) {
        if !self.stale {
            return;
        }
        self.stale = false;
        let topic = self.about();
        let open = self.nav.screen();
        let ctx = Ctx {
            catalog: self.catalog,
            me: &self.me,
            live: &self.live,
            store: &self.store,
            prefs: &self.prefs,
            zone: &self.around.zone,
            records: &self.records,
            keymap: &self.keymap,
            topic: topic.as_deref(),
            kept_in: self.around.kept_in.as_deref(),
            wide: self.wide,
        };
        let mut page = screens::page(&ctx, &open.place, Part { view: open.view, shown: open.shown });
        if page.about_topic {
            // once shown it stays: a topic that comes to be the first is not the one the operator looks at
            self.topic = topic;
        }
        let reads_cluster = self.me.capabilities.contains(&MeCapability::ReadCluster);
        if reads_cluster && page.asks.iter().all(|ask| ask.question != Question::Cluster) {
            // the last line tells how many nodes answered, of how many
            page.asks.push(Ask::every(30, Question::Cluster));
        }
        let spots = page.spots();
        let open = self.nav.screen_mut();
        let at = open.focus.at();
        open.focus = Focus::new(spots.len());
        open.focus.set(at);
        for spot in spots {
            let Some(key) = open.key(spot) else { continue };
            let held = open.held.entry(key).or_default();
            if let Some(table) = page.table(spot) {
                held.arrange(table);
            }
        }
        open.asks = page.asks.iter().map(|ask| ask.question.clone()).collect();
        self.page = page;
    }

    /// The topic that three sections are about: the one chosen or shown before, or the first there is.
    fn about(&self) -> Option<String> {
        let first = || Some(topic_names(&self.live, &self.store)?.first()?.raw().to_owned());
        self.topic.clone().or_else(first)
    }

    /// Lets go of what no open screen needs, and asks for what is due.
    fn ask(&mut self, effects: &mut Vec<Effect>) {
        let now = self.now();
        let mut asks = self.page.asks.clone();
        if matches!(self.nav.modal(), Some(Modal::Pick { .. }))
            && self.me.capabilities.contains(&MeCapability::ReadCluster)
        {
            asks.extend([Question::Topics, Question::Groups(None)].map(Ask::once));
        }
        if let Some(Modal::Change(dialog)) = self.nav.modal()
            && matches!(dialog.form, Form::Bind(_))
        {
            asks.push(Ask::once(Question::Policies));
        }
        let mut wanted: HashSet<&Question> = self.nav.path().flat_map(|open| &open.asks).collect();
        wanted.extend(asks.iter().map(|ask| &ask.question));
        let standings = self.nav.path().any(|open| open.place == Place::Section(Section::Consumers));
        let gone = self
            .store
            .keep(|question| wanted.contains(question) || (standings && matches!(question, Question::Standing { .. })));
        if !gone.is_empty() {
            effects.push(Effect::Forget(gone));
        }
        if self.nav.screen().place == Place::Section(Section::Consumers) {
            asks.extend(self.in_view().filter_map(|row| screens::asked_by(&row.id)));
        }
        for ask in asks {
            if let Some(pages) = self.store.take_due(&ask, now) {
                effects.push(Effect::Ask(ask.question, pages));
            }
        }
    }

    fn in_view(&self) -> impl Iterator<Item = &Row> {
        let open = self.nav.screen();
        self.page.spots().into_iter().flat_map(move |spot| {
            let held = open.key(spot).and_then(|key| open.held.get(&key));
            self.page.table(spot).zip(held).into_iter().flat_map(|(table, held)| held.in_view(table))
        })
    }

    pub(crate) fn spot(&self) -> Option<Spot> {
        self.page.spots().get(self.nav.screen().focus.at()).copied()
    }

    fn row(&self) -> Option<&Row> {
        let (open, spot) = (self.nav.screen(), self.spot()?);
        open.held.get(&open.key(spot)?)?.row(self.page.table(spot)?)
    }

    fn typing(&self) -> bool {
        let field = self.spot().and_then(|spot| self.page.field(spot));
        field.is_some_and(|field| matches!(field.entry, Entry::Text { .. }))
    }

    pub(crate) fn on_records(&self) -> bool {
        self.nav.screen().place == Place::Section(Section::Records)
    }

    /// Whether `command` does something on this screen. The help, the footer and the palette offer only those.
    pub(crate) fn can(&self, command: Command) -> bool {
        let spot = self.spot();
        let table = spot.and_then(|spot| self.page.table(spot));
        let titled = table.is_some_and(|table| table.columns.iter().any(|column| !column.title.is_empty()));
        match command {
            Command::Filter | Command::Sort | Command::Reverse => titled,
            Command::Refresh => !self.page.asks.is_empty(),
            Command::PreviousView | Command::NextView => self.page.views.len() > 1 || self.payload().is_some(),
            Command::Open => self.row().is_some_and(|row| row.opens.is_some()) || self.can_search(),
            Command::Back => self.nav.path().count() > 1 || self.filter().is_some(),
            Command::NextPanel | Command::PreviousPanel => self.page.spots().len() > 1,
            Command::Up | Command::Down | Command::PageUp | Command::PageDown | Command::First | Command::Last => {
                table.is_some() || matches!(spot, Some(Spot::Text { .. }))
            }
            Command::More => self.grows().is_some(),
            Command::Topic => self.page.about_topic,
            Command::Send | Command::Bind => self.has_role(&[Role::Editor, Role::Admin]) && self.acted_on().is_some(),
            Command::Delete => self.has_role(&[Role::Admin]) && self.acted_on().is_some(),
            Command::Records => Section::Records.open_to(&self.me) && self.acted_on().is_some(),
            Command::Stop => {
                let scan = &self.records.scan;
                self.on_records() && (scan.status == scan::Status::Running || scan.has_more())
            }
            Command::Copy => self.to_copy().is_some(),
            Command::Save => self.to_save().is_some(),
            _ => true,
        }
    }

    fn has_role(&self, roles: &[Role]) -> bool {
        !self.me.read_only && self.me.role.as_ref().is_some_and(|role| roles.contains(role))
    }

    /// The topic a command on one acts on: the one that is open, or the one selected in the list of topics.
    fn acted_on(&self) -> Option<&str> {
        match &self.nav.screen().place {
            Place::Topic(topic) => Some(topic),
            Place::Section(Section::Topics) => match &self.row()?.opens {
                Some(Go::Inside(Place::Topic(topic))) => Some(topic),
                _ => None,
            },
            _ => None,
        }
    }

    /// Opens the dialog of a change to the topic in hand.
    fn change(&mut self, command: Command, effects: &mut Vec<Effect>) {
        let Some(topic) = self.acted_on().map(str::to_owned) else { return };
        let (mut dialog, act) = match command {
            Command::Send => (Dialog::send(topic), None),
            Command::Bind => {
                let policy = self.policy_of(&topic);
                (Dialog::bind(topic, policy), None)
            }
            _ => {
                let mut dialog = Dialog::delete(topic);
                // there is nothing to fill in
                let act = dialog.ask();
                (dialog, act)
            }
        };
        dialog.policies = self.policies();
        self.nav.push(Modal::Change(Box::new(dialog)));
        self.act(act, effects);
    }

    fn policy_of(&self, topic: &str) -> Option<String> {
        let listed = self.store.look::<Listing<TopicListing>>(&Question::Topics).data;
        let listed = listed.and_then(|list| list.rows.iter().find(|row| row.name.raw() == topic));
        let policy = listed.map_or_else(|| self.live.topics.get(topic)?.policy.as_ref(), |row| row.policy.as_ref());
        policy.map(|policy| policy.raw().to_owned())
    }

    fn policies(&self) -> Policies {
        let look = self.store.look::<PolicyList>(&Question::Policies);
        match (look.data, look.failure) {
            (Some(list), _) => {
                Policies::Read(list.policies.iter().map(|policy| policy.name.raw().to_owned()).collect())
            }
            (None, Some(failure)) => Policies::Unread(failure.clone()),
            (None, None) => Policies::Loading,
        }
    }

    fn dialog(&mut self) -> Option<&mut Dialog> {
        match self.nav.modal_mut() {
            Some(Modal::Change(dialog)) => Some(dialog),
            _ => None,
        }
    }

    /// The dialog a change is under way for, when it is still the one of number `run`.
    fn dialog_of(&mut self, run: u64) -> Option<&mut Dialog> {
        self.dialog().filter(|dialog| dialog.run == run)
    }

    /// Does what the dialog of a change says.
    fn act(&mut self, act: Option<Act>, effects: &mut Vec<Effect>) {
        let Some(act) = act else { return };
        match act {
            Act::Ask(_) | Act::Make(_) => {
                self.changes += 1;
                let run = self.changes;
                if let Some(dialog) = self.dialog() {
                    dialog.run = run;
                }
                effects.push(match act {
                    Act::Ask(asked) => Effect::Preview(run, asked),
                    Act::Make(planned) => Effect::Make(run, planned),
                    _ => return,
                });
            }
            Act::Close => {
                let closed = self.nav.back();
                if let Closed::Modal(Modal::Change(dialog)) = closed
                    && matches!(dialog.step, Step::Done(Done::Deleted(_)))
                {
                    self.forget_topic(&dialog.topic, effects);
                }
            }
            Act::Open(cursor) => {
                let Some(topic) = self.close_dialog() else { return };
                let question = Question::Record { topic, cursor };
                self.opening = Some(question.clone());
                effects.push(Effect::Ask(question, 1));
            }
            Act::Look(key) => {
                let Some(topic) = self.close_dialog() else { return };
                self.leave_for(Section::Records, 0, effects);
                self.topic = Some(topic);
                let find =
                    key.filter(|key| !key.data.is_empty()).map_or_else(Find::default, |key| Find::with_key(&key));
                self.records = Kept { find, ..Kept::default() };
            }
        }
        self.stale = true;
        // the end waited for this to be read
        if self.dialog().is_none()
            && let Some(ending) = self.ending.take()
        {
            self.over = Some(ending);
        }
    }

    /// Closes the dialog of a change, and answers the topic it was of.
    fn close_dialog(&mut self) -> Option<String> {
        match self.nav.back() {
            Closed::Modal(Modal::Change(dialog)) => Some(dialog.topic),
            _ => None,
        }
    }

    /// Leaves what is open of a topic that is no more.
    fn forget_topic(&mut self, topic: &str, effects: &mut Vec<Effect>) {
        if self.topic.as_deref() == Some(topic) {
            self.stop_scan(effects);
            (self.topic, self.records) = (None, Kept::default());
        }
        if self.nav.screen().place == Place::Topic(topic.to_owned()) {
            self.leave_for(Section::Topics, 0, effects);
        }
    }

    /// Opens the record that was asked for, now that it was read.
    fn open_read(&mut self, topic: String, result: Result<Answer, Failure>) {
        match result {
            Ok(Answer::Record(read)) => {
                let record = Record {
                    range: read.range,
                    cursor: read.cursor,
                    timestamp: read.timestamp,
                    timestamp_ms: read.timestamp_ms,
                    key: read.key,
                    headers: read.headers,
                    size: read.size,
                    value: read.value,
                    too_large: read.too_large,
                    value_url: read.value_url,
                };
                self.nav.open(Open::new(Place::Record { topic, record: Box::new(record) }));
            }
            Ok(_) => {}
            Err(failure) => self.say(State::Damaged, failure.said(self.catalog).message),
        }
    }

    fn can_search(&self) -> bool {
        self.on_records() && matches!(self.spot(), Some(Spot::Field { .. }))
    }

    fn grows(&self) -> Option<Question> {
        let Spot::Table { row, panel } = self.spot()? else { return None };
        self.page.panel(row, panel)?.grows.clone()
    }

    fn filter(&self) -> Option<&str> {
        let open = self.nav.screen();
        let held = open.held.get(&open.key(self.spot()?)?)?;
        Some(held.filter.as_str()).filter(|filter| !filter.is_empty())
    }

    /// How many options the field in focus has to choose from.
    pub(crate) fn field_options(&self) -> usize {
        match self.spot().and_then(|spot| self.page.field(spot)).map(|field| &field.entry) {
            Some(Entry::Choice { options, .. }) => options.len(),
            _ => 0,
        }
    }

    /// Which of a record's two payloads is in focus: its key or its value.
    pub(crate) fn payload(&self) -> Option<usize> {
        let (Place::Record { .. }, Some(Spot::Text { row, .. })) = (&self.nav.screen().place, self.spot()) else {
            return None;
        };
        // over them is the panel of the facts
        row.checked_sub(1).filter(|at| *at < 2)
    }

    /// What of a record is in focus: its key, its value, or the header that is selected.
    fn to_copy(&self) -> Option<RecordPart> {
        if let Some(at) = self.payload() {
            return Some(if at == 0 { RecordPart::Key } else { RecordPart::Value });
        }
        let Place::Record { record, .. } = &self.nav.screen().place else { return None };
        let at: usize = self.row()?.id.parse().ok()?;
        // an empty one would only clear the clipboard
        (!record.headers.get(at)?.value.data.is_empty()).then_some(RecordPart::Header(at))
    }

    fn copy(&mut self, effects: &mut Vec<Effect>) {
        let (open, part) = (self.nav.screen(), self.to_copy());
        let (Some(part), Place::Record { topic, record }) = (part, &open.place) else { return };
        let Some(whole) = part.whole(&self.store, topic, record, open.shown) else { return };
        let size = format::bytes(whole.len().try_into().unwrap_or(Int::MAX));
        let (sent, too_large) = part.said();
        // whether the terminal did it, it does not say
        let (state, said) = match ToClipboard::new(whole) {
            Some(copy) => {
                effects.push(Effect::Copy(copy));
                (State::Unknown, sent)
            }
            None => (State::Fenced, too_large),
        };
        self.say(state, self.catalog.fill(said, &[("size", &size)]));
    }

    /// The record whose value there is to save: the open one, or the one selected among the results.
    fn to_save(&self) -> Option<(String, &Record)> {
        match &self.nav.screen().place {
            Place::Record { topic, record } => Some((topic.clone(), record)),
            Place::Section(Section::Records) => {
                let Some(Go::Record(at)) = self.row()?.opens else { return None };
                let Found::Record(record) = self.records.scan.rows.get(at)? else { return None };
                Some((self.about()?, record))
            }
            _ => None,
        }
    }

    fn say(&mut self, state: State, text: SafeText) {
        self.said = Some((state, text, self.now()));
    }

    fn look(&self) -> Effect {
        Effect::Look { colored: self.around.colored(self.prefs), clicks: !self.prefs.mouse_off }
    }

    fn hear(&mut self, message: Message, effects: &mut Vec<Effect>) {
        self.stale = true;
        match message {
            Message::Got(question, result) if self.opening.as_ref() == Some(&question) => {
                self.opening = None;
                if let Question::Record { topic, .. } = question {
                    self.open_read(topic, result);
                }
            }
            Message::Got(question, result) => {
                self.store.put(&question, result, self.now());
                if question == Question::Policies {
                    let policies = self.policies();
                    if let Some(dialog) = self.dialog() {
                        dialog.policies = policies;
                    }
                }
            }
            Message::Planned(run, result) => {
                if let Some(dialog) = self.dialog_of(run) {
                    dialog.planned(result);
                }
            }
            Message::Made(run, result) => {
                let Some(dialog) = self.dialog_of(run) else { return };
                dialog.made(result);
                let topic = dialog.topic.clone();
                // whatever came of it, what is on the screen may not be so any more
                self.store.refresh([Question::Topics, Question::TopicPolicy(topic.clone())].iter());
                self.changed = Some((topic, self.now() + SAMPLES_TURN));
            }
            Message::Live(change) => self.live.apply(change, self.now()),
            Message::Scan { run, change } if run == self.run => {
                if let Some(after) = self.records.scan.apply(change) {
                    self.attempt(after, effects);
                }
            }
            Message::Scan { .. } => {}
            Message::Saved(path, result) => {
                let path = path.display().to_string();
                let failed = |why: &str| {
                    let values: [(&str, &dyn std::fmt::Display); 2] = [("path", &path), ("reason", &why)];
                    (State::Damaged, self.catalog.fill("tui.saved.failed", &values))
                };
                let (state, text) = match result {
                    Ok(()) => (State::Active, self.catalog.fill("tui.saved", &[("path", &path)])),
                    Err(NotSaved::Exists) => {
                        (State::Damaged, self.catalog.fill("tui.saved.exists", &[("path", &path)]))
                    }
                    Err(NotSaved::Failed(why)) => failed(&why),
                    Err(NotSaved::NotRead(failure)) => failed(&failure.said(self.catalog).message),
                };
                self.say(state, text);
            }
            Message::NotKept(why) => {
                self.say(State::Fenced, self.catalog.fill("tui.settings.failed", &[("reason", &why)]));
            }
            Message::Over(problem) => {
                let end = Some(End::Session(problem));
                // the session is over, and what came of a change that was sent is still to be read
                if self.dialog().is_some_and(|dialog| dialog.holds_the_end()) {
                    self.ending = end;
                } else {
                    self.over = end;
                }
            }
        }
    }

    fn attempt(&mut self, after: Duration, effects: &mut Vec<Effect>) {
        if let Some(attempt) = self.records.scan.attempt() {
            effects.push(Effect::Scan { run: self.run, attempt: Box::new(attempt), after });
        }
    }

    fn search(&mut self, effects: &mut Vec<Effect>) {
        let Some(topic) = self.about() else { return };
        match self.records.find.query(&topic, &self.around.zone) {
            Ok(query) => {
                self.records.lacks = None;
                self.records.scan = Scan::start(query);
                self.run += 1;
                self.attempt(Duration::ZERO, effects);
            }
            Err(lacks) => self.records.lacks = Some(lacks),
        }
    }

    fn stop_scan(&mut self, effects: &mut Vec<Effect>) {
        if self.records.scan.status == scan::Status::Running {
            self.records.scan.stop();
            effects.push(Effect::StopScan);
        }
    }

    fn press(&mut self, key: Key, effects: &mut Vec<Effect>) {
        self.opening = None;
        // whatever is open or being typed, this leaves
        if key == Key::Ctrl('c') {
            if let Some(Step::Making { leaving: leaving @ false }) = self.dialog().map(|dialog| &mut dialog.step) {
                // nobody would see how it ended, so that is said first
                *leaving = true;
                return;
            }
            self.over = Some(End::Quit);
            return;
        }
        if self.nav.modal().is_some() {
            self.press_over(key, effects);
            return;
        }
        if self.type_in(|line| line.press(key)) {
            return;
        }
        match key {
            // out of the text, and to the fields that take commands
            Key::Esc if self.typing() => self.nav.screen_mut().focus.set(0),
            Key::Left | Key::Right if self.field_options() > 0 => self.choose_next(key == Key::Left, effects),
            Key::Char(' ') if self.field_options() > 0 => self.choose_next(false, effects),
            _ => {
                if let Some(command) = self.keymap.command(key) {
                    self.run(command, effects);
                }
            }
        }
    }

    /// Changes the line of the text field in focus. False when `edit` had no use for the key.
    fn type_in(&mut self, edit: impl FnOnce(&mut Line) -> bool) -> bool {
        if !self.typing() {
            return false;
        }
        let Some(Spot::Field { field, .. }) = self.spot() else { return false };
        let done = self.records.find.line(field).is_some_and(edit);
        self.stale |= done;
        done
    }

    fn press_over(&mut self, key: Key, effects: &mut Vec<Effect>) {
        if let Some(dialog) = self.dialog() {
            let act = dialog.press(key);
            self.act(act, effects);
            return;
        }
        let Some(modal) = self.nav.modal_mut() else { return };
        match (modal, key) {
            (Modal::Change(_), _) => {}
            (Modal::Filter { .. }, Key::Esc) => {
                self.nav.back();
                self.set_filter(String::new());
            }
            (_, Key::Esc) | (Modal::Filter { .. }, Key::Enter) => {
                self.nav.back();
            }
            (Modal::Pick { .. }, Key::Up) => self.choose_pick(-1),
            (Modal::Pick { .. }, Key::Down | Key::Tab) => self.choose_pick(1),
            (Modal::Pick { chosen, .. }, Key::Enter) => {
                // one that went away since it was drawn is not another: the next frame chooses of what is left
                let still = chosen.take().filter(|does| self.picks().iter().any(|pick| pick.does == *does));
                self.pick(still, effects);
            }
            (Modal::Pick { line, chosen, .. }, key) => {
                if line.press(key) {
                    *chosen = None;
                    self.choose_pick(0);
                }
            }
            (Modal::Filter { line }, key) => {
                if line.press(key) {
                    let text = line.text().to_owned();
                    self.set_filter(text);
                }
            }
            (Modal::Save { line, topic, cursor }, Key::Enter) => {
                let name = line.text().trim().to_owned();
                if !name.is_empty() {
                    let (topic, cursor) = (std::mem::take(topic), std::mem::take(cursor));
                    effects.push(Effect::Save { path: PathBuf::from(name), topic, cursor });
                    self.nav.back();
                }
            }
            (Modal::Save { line, .. }, key) => {
                line.press(key);
            }
            (Modal::Help { top }, key) => match self.keymap.command(key) {
                Some(Command::Up) => *top = top.saturating_sub(1),
                Some(Command::Down) => *top += 1,
                Some(Command::PageUp) => *top = top.saturating_sub(10),
                Some(Command::PageDown) => *top += 10,
                Some(Command::First) => *top = 0,
                Some(Command::Help | Command::Quit | Command::Open) => {
                    self.nav.back();
                }
                _ => {}
            },
        }
    }

    fn set_filter(&mut self, text: String) {
        let Some(spot) = self.spot() else { return };
        if let Some(held) = self.nav.screen_mut().held(spot) {
            held.filter = text;
            self.stale = true;
        }
    }

    /// What the list over the screen offers now.
    pub(crate) fn picks(&self) -> Vec<Pick> {
        let Some(Modal::Pick { what, line, .. }) = self.nav.modal() else { return Vec::new() };
        let plain = |kind: &str, name: SafeText, does| Pick { kind: self.t(kind), name, key: String::new(), does };
        let topics = topic_names(&self.live, &self.store).unwrap_or_default();
        if *what == Picks::Topics {
            let topic = |topic: &Text| Pick {
                kind: SafeText::default(),
                name: topic.shown(),
                key: String::new(),
                does: Does::About(topic.raw().to_owned()),
            };
            return matching(topics.iter().map(topic).collect(), line.text());
        }
        let command = |command: Command| {
            let key = self.keymap.keys(command).next().map_or_default(|key| key.to_string());
            let kind = if matches!(command, Command::Go(_)) { "tui.kind.section" } else { "tui.kind.command" };
            Pick { key, ..plain(kind, self.t(command.label()), Does::Run(command)) }
        };
        // moving about is for the keys, and a list of them would hide the rest
        let is_move = |command: &Command| {
            use Command::{Down, First, Last, NextPanel, Open, PageDown, PageUp, PreviousPanel, Up};
            matches!(command, Down | First | Last | NextPanel | Open | PageDown | PageUp | PreviousPanel | Up)
        };
        let offered = |wanted: &Command| *wanted != Command::Palette && !is_move(wanted) && self.can(*wanted);
        let (sections, commands): (Vec<_>, Vec<_>) =
            Command::all().filter(offered).partition(|command| matches!(command, Command::Go(_)));
        let mut picks: Vec<Pick> = sections.into_iter().map(command).collect();
        picks.extend(topics.iter().map(|topic| {
            let place = Place::Topic(topic.raw().to_owned());
            plain("topic.label", topic.shown(), Does::Go(Go::Inside(place)))
        }));
        let groups = self.store.look::<Listing<Group>>(&Question::Groups(None)).data;
        picks.extend(groups.into_iter().flat_map(|groups| &groups.rows).map(|group| {
            let name = format!("{} · {}", group.group, group.topic);
            let place = Place::Group { group: group.group.raw().to_owned(), topic: group.topic.raw().to_owned() };
            plain("tui.kind.group", SafeText::new(&name), Does::Go(Go::Inside(place)))
        }));
        picks.extend(commands.into_iter().map(command));
        matching(picks, line.text())
    }

    /// Chooses the one so many places from the chosen one, which with nothing chosen is the first.
    fn choose_pick(&mut self, by: isize) {
        let picks = self.picks();
        let Some(Modal::Pick { chosen, .. }) = self.nav.modal_mut() else { return };
        let at = place_of(chosen.as_ref(), &picks).saturating_add_signed(by).min(picks.len().saturating_sub(1));
        *chosen = picks.into_iter().nth(at).map(|pick| pick.does);
    }

    fn pick(&mut self, does: Option<Does>, effects: &mut Vec<Effect>) {
        let Some(does) = does else { return };
        self.nav.back();
        match does {
            Does::Run(command) => self.run(command, effects),
            Does::About(topic) => self.be_about(topic, effects),
            Does::Go(Go::Inside(place)) => {
                // what is found from anywhere opens in its own section, where back leads to the list
                let section = if matches!(place, Place::Topic(_)) { Section::Topics } else { Section::Consumers };
                self.leave_for(section, 0, effects);
                self.nav.open(Open::new(place));
            }
            Does::Go(go) => self.go(go, effects),
        }
    }

    fn be_about(&mut self, topic: String, effects: &mut Vec<Effect>) {
        if self.about().as_ref() != Some(&topic) {
            self.stop_scan(effects);
            self.records = Kept::default();
            // what was selected or filtered was of the other topic
            self.nav.screen_mut().held.clear();
        }
        self.topic = Some(topic);
        self.stale = true;
    }

    fn leave_for(&mut self, section: Section, view: usize, effects: &mut Vec<Effect>) {
        self.stop_scan(effects);
        self.nav.go(Open { view, ..Open::new(Place::Section(section)) });
        self.said = None;
        self.stale = true;
    }

    fn go(&mut self, go: Go, effects: &mut Vec<Effect>) {
        self.stale = true;
        match go {
            Go::Inside(place) => self.nav.open(Open::new(place)),
            Go::To { section, view, topic } => {
                if let Some(topic) = topic {
                    self.be_about(topic, effects);
                }
                self.leave_for(section, view, effects);
            }
            Go::Record(at) => {
                let Some(topic) = self.about() else { return };
                if let Some(Found::Record(record)) = self.records.scan.rows.get(at) {
                    self.nav.open(Open::new(Place::Record { topic, record: record.clone() }));
                }
            }
            Go::Records { topic, cursor } => {
                self.leave_for(Section::Records, 0, effects);
                self.topic = Some(topic);
                self.records = Kept { find: Find::at_cursor(&cursor), ..Kept::default() };
            }
        }
    }

    fn run(&mut self, command: Command, effects: &mut Vec<Effect>) {
        if !self.can(command) {
            return;
        }
        match command {
            Command::Go(section) => self.leave_for(section, 0, effects),
            Command::Filter => {
                let line = Line::new(self.filter().unwrap_or_default());
                self.nav.push(Modal::Filter { line });
            }
            Command::Refresh => {
                let rows: Vec<_> =
                    self.in_view().filter_map(|row| Some(screens::asked_by(&row.id)?.question)).collect();
                self.store.refresh(self.page.asks.iter().map(|ask| &ask.question).chain(&rows));
            }
            Command::Pause => {
                self.paused = !self.paused;
                effects.push(Effect::Pause(self.paused));
            }
            Command::PreviousView => self.turn(true),
            Command::NextView => self.turn(false),
            Command::Open => match self.row().and_then(|row| row.opens.clone()) {
                Some(go) => self.go(go, effects),
                None => self.search(effects),
            },
            Command::Back => {
                if self.filter().is_some() {
                    self.set_filter(String::new());
                } else if let Closed::Screen(_) = self.nav.back() {
                    self.said = None;
                }
            }
            Command::NextPanel => self.nav.screen_mut().focus.next(),
            Command::PreviousPanel => self.nav.screen_mut().focus.previous(),
            Command::Up => self.step(-1),
            Command::Down => self.step(1),
            Command::PageUp => self.step(-self.height()),
            Command::PageDown => self.step(self.height()),
            Command::First => self.step(isize::MIN),
            Command::Last => self.step(isize::MAX),
            Command::Sort => {
                let columns = self.spot().and_then(|spot| self.page.table(spot)).map_or(0, |table| table.columns.len());
                self.with_held(|held| held.sort_next(columns));
            }
            Command::Reverse => self.with_held(Held::reverse),
            Command::More => {
                if let Some(question) = self.grows() {
                    self.store.grow(&question);
                }
            }
            Command::Topic => self.pick_from(Picks::Topics),
            Command::Send | Command::Bind | Command::Delete => self.change(command, effects),
            Command::Records => {
                let topic = self.acted_on().map(str::to_owned);
                self.go(Go::To { section: Section::Records, view: 0, topic }, effects);
            }
            Command::Stop => {
                if self.records.scan.status == scan::Status::Running {
                    self.stop_scan(effects);
                } else if self.records.scan.proceed() {
                    self.run += 1;
                    self.attempt(Duration::ZERO, effects);
                }
            }
            Command::Copy => self.copy(effects),
            Command::Save => self.ask_name(),
            Command::Theme => self.next_of(Choice::Theme, effects),
            Command::Color => self.next_of(Choice::Color, effects),
            Command::Glyphs => self.next_of(Choice::Glyphs, effects),
            Command::Mouse => self.next_of(Choice::Mouse, effects),
            Command::Palette => self.pick_from(Picks::Everything),
            Command::Help => self.nav.push(Modal::Help { top: 0 }),
            Command::Quit => self.over = Some(End::Quit),
        }
        self.stale = true;
    }

    fn pick_from(&mut self, what: Picks) {
        self.nav.push(Modal::Pick { what, line: Line::default(), chosen: None });
        self.choose_pick(0);
    }

    fn ask_name(&mut self) {
        let Some((topic, record)) = self.to_save() else { return };
        let [_, value] = value_of(&self.store, &topic, record);
        let kind = match value.and_then(|value| value.text()) {
            Some(text) if indent_json(text).is_some() => "json",
            Some(_) => "txt",
            None => "bin",
        };
        let fit = |name: &str| -> String {
            let plain = |char: char| if char.is_ascii_alphanumeric() || "-_".contains(char) { char } else { '-' };
            name.chars().take(40).map(plain).collect()
        };
        let name = format!("{}-{}.{kind}", fit(&topic), fit(record.cursor.raw()));
        let cursor = record.cursor.raw().to_owned();
        self.nav.push(Modal::Save { line: Line::new(&name), topic, cursor });
    }

    /// Takes the option after the one the field in focus has, or the one before.
    fn choose_next(&mut self, back: bool, effects: &mut Vec<Effect>) {
        let field = self.spot().and_then(|spot| self.page.field(spot));
        if let Some(Entry::Choice { options, at }) = field.map(|field| &field.entry) {
            let last = options.len().saturating_sub(1);
            let next = if back { at.checked_sub(1).unwrap_or(last) } else { (at + 1) % options.len().max(1) };
            self.choose(next, effects);
        }
    }

    /// Goes to the next form of the value in focus, or to the next view.
    fn turn(&mut self, back: bool) {
        if let Some(at) = self.payload() {
            let Some((topic, record)) = self.to_save() else { return };
            let Some(bytes) = value_of(&self.store, &topic, record).get(at).copied().flatten() else { return };
            let shown = self.nav.screen().shown.get(at).copied().unwrap_or_default().turned(bytes, back);
            let open = self.nav.screen_mut();
            if let Some(form) = open.shown.get_mut(at) {
                *form = shown;
            }
        } else {
            let views = self.page.views.len().max(1);
            let at = self.nav.screen().view;
            self.show(if back { at.checked_sub(1).unwrap_or(views - 1) } else { (at + 1) % views });
        }
        self.stale = true;
    }

    fn show(&mut self, view: usize) {
        let open = self.nav.screen_mut();
        (open.view, open.focus) = (view, Focus::default());
        self.stale = true;
    }

    /// Takes an option of the field in focus.
    fn choose(&mut self, option: usize, effects: &mut Vec<Effect>) {
        let Some(Spot::Field { field, .. }) = self.spot() else { return };
        self.stale = true;
        if self.on_records() {
            self.records.find.choose(field, option);
        } else if let Some(choice) = Choice::ALL.get(field) {
            self.prefer(*choice, option, effects);
        }
    }

    fn next_of(&mut self, choice: Choice, effects: &mut Vec<Effect>) {
        let options = choice.options();
        let at = (self.prefs.at(choice) + 1) % options.len();
        self.prefer(choice, at, effects);
        let name = options.get(at).copied().unwrap_or_default();
        self.say(State::Active, screens::chosen_option(self.catalog, choice, name));
    }

    fn prefer(&mut self, choice: Choice, option: usize, effects: &mut Vec<Effect>) {
        self.prefs.set(choice, option);
        self.saved.set(choice, option);
        self.theme = self.around.theme(self.prefs);
        let locale = Locale::resolve(self.prefs.locale, Some(self.me.locale.raw()), &self.around.language);
        self.catalog = Catalog::of(locale);
        effects.extend([Effect::Keep(self.saved), self.look()]);
    }

    fn height(&self) -> isize {
        let open = self.nav.screen();
        let held = self.spot().and_then(|spot| open.held.get(&open.key(spot)?));
        held.map_or(1, |held| isize::try_from(held.height).unwrap_or(isize::MAX).max(1))
    }

    /// Moves the row in hand, or the text.
    fn step(&mut self, by: isize) {
        let Some(spot) = self.spot() else { return };
        let Some(held) = self.nav.screen_mut().held(spot) else { return };
        match self.page.table(spot) {
            Some(table) => held.step(table, by),
            None => held.scroll(held.shown.len(), by),
        }
    }

    fn with_held(&mut self, change: impl FnOnce(&mut Held)) {
        let Some(spot) = self.spot() else { return };
        if let Some(held) = self.nav.screen_mut().held(spot) {
            change(held);
        }
        self.stale = true;
    }

    fn click(&mut self, target: Target, effects: &mut Vec<Effect>) {
        self.opening = None;
        if let Some(dialog) = self.dialog() {
            let act = match target {
                Target::Row { panel: OVER, row } => dialog.click(row, None),
                Target::Column { panel, column } => dialog.click(panel, Some(column)),
                _ => None,
            };
            self.act(act, effects);
            return;
        }
        match target {
            Target::Command(command) => {
                // a key of the footer is that of what is on top
                if self.nav.modal().is_none() {
                    self.run(command, effects);
                }
            }
            Target::View(view) => self.show(view),
            Target::Panel(spot) => self.nav.screen_mut().focus.set(spot),
            Target::Row { panel: OVER, row } => self.pick(self.offered.get(row).cloned(), effects),
            Target::Row { panel, row } => {
                let focused = self.nav.screen().focus.is(panel);
                self.nav.screen_mut().focus.set(panel);
                if self.field_options() > 0 {
                    self.choose(row, effects);
                    return;
                }
                let Some(spot) = self.spot() else { return };
                let (Some(table), Some(held)) = (self.page.table(spot), self.nav.screen_mut().held(spot)) else {
                    return;
                };
                if focused && held.at() == row {
                    self.run(Command::Open, effects);
                } else {
                    held.select(table, row);
                }
            }
            Target::Column { panel, column } => {
                self.nav.screen_mut().focus.set(panel);
                if self.payload().is_some() {
                    self.turn(false);
                } else {
                    self.with_held(|held| held.sort_by(column));
                }
            }
        }
    }

    fn wheel(&mut self, target: Option<Target>, down: bool) {
        let by = if down { NOTCH } else { -NOTCH };
        match self.nav.modal_mut() {
            Some(Modal::Help { top }) => *top = top.saturating_add_signed(by),
            Some(Modal::Pick { .. }) => self.choose_pick(by),
            Some(_) => {}
            None => {
                if let Some(Target::Panel(panel) | Target::Row { panel, .. } | Target::Column { panel, .. }) = target
                    && !matches!(self.page.spots().get(panel), None | Some(Spot::Field { .. }))
                {
                    self.nav.screen_mut().focus.set(panel);
                    self.step(by);
                }
            }
        }
    }

    fn paste(&mut self, text: &str) {
        match self.nav.modal_mut() {
            Some(Modal::Pick { line, chosen, .. }) => {
                line.insert(text);
                *chosen = None;
                self.choose_pick(0);
            }
            Some(Modal::Save { line, .. }) => {
                line.insert(text);
            }
            Some(Modal::Change(dialog)) => dialog.paste(text),
            Some(Modal::Filter { line }) => {
                line.insert(text);
                let text = line.text().to_owned();
                self.set_filter(text);
            }
            Some(Modal::Help { .. }) => {}
            None => {
                self.type_in(|line| {
                    line.insert(text);
                    true
                });
            }
        }
    }
}

impl App for Console {
    type Message = Message;
    type Effect = Effect;

    fn update(&mut self, event: Event<Message>) -> Vec<Effect> {
        let mut effects = Vec::new();
        // The page is still the one on the screen, whatever arrived since: a key or a click is on what the operator
        // sees, and only then is it made again.
        match event {
            // what arrives is shown with the next frame, and what is due is asked with the next tick
            Event::Message(message) => {
                self.hear(message, &mut effects);
                return effects;
            }
            Event::Key(key) => self.press(key, &mut effects),
            Event::Paste(text) => self.paste(&text),
            Event::Click { column, row } => {
                if let Some(target) = self.hits.at(column, row) {
                    self.click(target, &mut effects);
                }
            }
            Event::Wheel { column, row, down } => self.wheel(self.hits.at(column, row), down),
            // nothing is where it was, so a click before the next frame is on nothing
            Event::Resized => self.hits.clear(),
            Event::Tick => {
                self.beats = self.beats.wrapping_add(1);
                let now = self.now();
                self.said = self.said.take().filter(|(.., at)| now.saturating_duration_since(*at) < SAID_FOR);
                if let Some((topic, _)) = self.changed.take_if(|(_, at)| *at <= now) {
                    self.store.refresh([Question::Topics, Question::TopicPolicy(topic)].iter());
                }
                // the page stays the one on the screen until the next frame, which is not drawn at once
                self.ask(&mut effects);
                return effects;
            }
        }
        self.settle();
        self.ask(&mut effects);
        effects
    }

    fn render(&mut self, frame: &mut Frame<'_>) {
        crate::window::draw(self, frame);
    }

    fn is_over(&self) -> bool {
        self.over.is_some()
    }
}
