//! The ten sections and what opens in them, each as a function from what is known to a [`Page`].

mod access;
mod cluster;
mod consumers;
mod overview;
mod ranges;
mod records;
mod segments;
mod settings;
mod signals;
mod topics;

use malachi_client::api::{Me, MeCapability, Role, Total};
use malachi_client::catalog::{Catalog, Values};
use malachi_client::failure::Failure;
use malachi_client::format::{self, Zone};
use malachi_client::listing::Listing;
use malachi_client::live::Live;
use malachi_client::sections::Section;
use malachi_client::text::{SafeText, Text};
use malachi_client::wire::{Coverage, Int};
use malachi_tui_core::Keymap;
use malachi_tui_core::state::{self, State};

pub(crate) use self::consumers::asked_by;
pub(crate) use self::records::{Find, Kept, RecordPart, Shown, value_of};
pub(crate) use self::settings::chosen as chosen_option;
use crate::marks::Marks;
use crate::page::{Ask, Body, Cell, Column, Figure, Page, Panel, Place, Row, Table};
use crate::prefs::Prefs;
use crate::store::{Kind, Look, Question, Store};

/// What there is to know when a page is made.
pub(crate) struct Ctx<'a> {
    pub catalog: &'static Catalog,
    pub me: &'a Me,
    pub live: &'a Live,
    pub store: &'a Store,
    pub prefs: &'a Prefs,
    /// Where the times are.
    pub zone: &'a Zone,
    pub records: &'a Kept,
    pub keymap: &'a Keymap,
    /// The topic asked for, when the operator chose one.
    pub topic: Option<&'a str>,
    /// The file the choices are kept in, as it shows.
    pub kept_in: Option<&'a str>,
    /// Whether the window has the section menu, and so room for more.
    pub wide: bool,
}

/// Which part of a place shows.
#[derive(Clone, Copy, Debug)]
pub(crate) struct Part {
    pub view: usize,
    /// The forms chosen for a record's key and value.
    pub shown: [Shown; 2],
}

/// The page of `place`.
pub(crate) fn page(ctx: &Ctx<'_>, place: &Place, part: Part) -> Page {
    let section = match place {
        Place::Section(section) => *section,
        Place::Topic(_) => Section::Topics,
        Place::Segment { .. } => Section::Segments,
        Place::Group { .. } => Section::Consumers,
        Place::Stream(_) => Section::Cluster,
        Place::Record { .. } => Section::Records,
    };
    if let Some(needed) = section.needs().filter(|_| !section.open_to(ctx.me)) {
        return Page::of(vec![Panel {
            title: ctx.t(section.label()),
            body: denied_to(ctx, &needed),
            ..Panel::default()
        }]);
    }
    match place {
        Place::Section(section) => match section {
            Section::Overview => overview::page(ctx),
            Section::Topics => topics::page(ctx, part.view),
            Section::Ranges => ranges::page(ctx),
            Section::Segments => segments::page(ctx),
            Section::Consumers => consumers::page(ctx),
            Section::Records => records::page(ctx),
            Section::Cluster => cluster::page(ctx, part.view),
            Section::Signals => signals::page(ctx),
            Section::Access => access::page(ctx, part.view),
            Section::Settings => settings::page(ctx, part.view),
        },
        Place::Topic(topic) => topics::topic(ctx, topic, part.view),
        Place::Segment { topic, name } => segments::segment(ctx, topic, name),
        Place::Group { group, topic } => consumers::group(ctx, group, topic),
        Place::Stream(name) => cluster::stream(ctx, name),
        Place::Record { topic, record } => records::record(ctx, topic, record, part.shown),
    }
}

impl Page {
    /// A page of panels one under another.
    fn of(panels: Vec<Panel>) -> Self {
        Self { rows: panels.into_iter().map(|panel| vec![panel]).collect(), ..Self::default() }
    }

    /// The same page, with what it needs from the node.
    fn asking(mut self, asks: Vec<Ask>) -> Self {
        self.asks.extend(asks);
        self
    }
}

impl Ctx<'_> {
    pub(crate) fn t(&self, key: &str) -> SafeText {
        SafeText::new(self.catalog.text(key))
    }

    pub(crate) fn fill(&self, key: &str, values: Values<'_>) -> SafeText {
        self.catalog.fill(key, values)
    }

    fn marks(&self) -> &'static Marks {
        Marks::of(self.prefs.glyphs)
    }

    /// Several words of the node's as the state of the worst of them.
    fn state<'w>(&self, words: impl IntoIterator<Item = &'w str> + Clone) -> Cell {
        let said: Vec<String> = words.clone().into_iter().map(|word| state::word(self.catalog, word).into()).collect();
        Cell::state(State::worst(words), SafeText::new(&said.join("+")))
    }

    fn unknown(&self) -> Cell {
        Cell::unknown(self.t("common.not_measured"))
    }

    /// `shown`, or what stands for a value the cluster could not tell, which is neither zero nor nothing.
    fn known<T>(&self, value: Option<T>, shown: impl FnOnce(T) -> Cell) -> Cell {
        value.map_or_else(|| self.unknown(), shown)
    }

    fn time(&self, at: &Text) -> Cell {
        Cell::plain(&format::time(at.raw(), self.zone))
    }

    fn figure(&self, label: &str, value: &str) -> Figure {
        Figure { label: self.t(label), value: SafeText::new(value), verdict: None }
    }

    /// The columns of a table: the key of each title, whether it holds quantities, and when it is left out.
    fn columns<const N: usize>(&self, columns: [(&str, bool, u8); N]) -> Vec<Column> {
        columns.map(|(title, right, spare)| Column { title: self.t(title), right, spare }).into()
    }

    /// The sentence in place of data, with its hint.
    fn nothing(&self, title: &str, hint: Option<&str>) -> Body {
        let mut said = vec![Cell::text(self.t(title))];
        said.extend(hint.map(|hint| Cell::muted(self.t(hint))));
        Body::Said(said)
    }

    /// The panel called `title` for what a question gave: its data, or why there is none.
    fn panel<T>(&self, title: SafeText, look: &Look<'_, T>, draw: impl FnOnce(&T, &mut Panel)) -> Panel
    where
        T: Kind,
    {
        let mut panel = Panel { title, ..Panel::default() };
        match (look.data, look.failure) {
            (_, Some(Failure::Refused(problem))) if problem.kind.raw() == "errors.auth.missing_role" => {
                let required = problem.required_role.as_ref().map_or("", Role::word);
                panel.body = denied(self, required, problem.role.as_ref());
            }
            (None, None) => {
                let loading = self.fill("common.loading", &[("what", &panel.title)]);
                panel.body = Body::Said(vec![Cell::muted(loading)]);
            }
            (None, Some(failure)) => {
                let said = failure.said(self.catalog);
                let title = self.fill("error.load", &[("what", &panel.title)]);
                let mut lines = vec![Cell::state(State::Damaged, title), Cell::text(said.message)];
                lines.extend(said.detail.map(Cell::muted));
                lines.push(Cell::muted(self.t("tui.retry")));
                panel.body = Body::Said(lines);
            }
            (Some(data), failure) => {
                panel.notices = notices(self, look.coverage.as_ref(), failure);
                draw(data, &mut panel);
            }
        }
        panel
    }

    /// The panel of a whole listing, with its rows.
    fn list<T>(
        &self,
        title: SafeText,
        question: &Question,
        columns: Vec<Column>,
        empty: Body,
        rows: impl FnOnce(&[T]) -> Vec<Row>,
    ) -> Panel
    where
        Listing<T>: Kind,
    {
        self.panel(title, &self.store.look::<Listing<T>>(question), |list, panel| {
            panel.corner = total(&list.total);
            let rows = rows(&list.rows);
            panel.body = if rows.is_empty() { empty } else { Body::Table(Table { columns, rows }) };
            panel.grows = list.can_grow().then_some(question.clone());
            if list.has_more {
                panel.notes.push(self.fill(
                    "table.showing",
                    &[("shown", &format::int(length(list.rows.len()))), ("total", &format::total(&list.total))],
                ));
            }
        })
    }
}

fn notices(ctx: &Ctx<'_>, coverage: Option<&Coverage>, failure: Option<&Failure>) -> Vec<(State, SafeText)> {
    let mut said = Vec::new();
    if let Some(failure) = failure {
        let reason = failure.said(ctx.catalog).message;
        said.push((State::Fenced, ctx.fill("coverage.refresh_failed", &[("reason", &reason)])));
    }
    said.extend(left_out(ctx, coverage).into_iter().map(|text| (State::Unknown, text)));
    said
}

/// What the answer does not speak for.
fn left_out(ctx: &Ctx<'_>, coverage: Option<&Coverage>) -> Vec<SafeText> {
    let mut said = Vec::new();
    if let Some(coverage) = coverage {
        for (key, nodes) in
            [("coverage.unanswered", &coverage.unanswered_nodes), ("coverage.unsupported", &coverage.unsupported_nodes)]
        {
            if !nodes.is_empty() {
                said.push(ctx.catalog.count(key, length(nodes.len()), &[("nodes", &joined(nodes, ", "))]));
            }
        }
        if coverage.unanswered_coordinators > 0 {
            said.push(ctx.catalog.count("coverage.coordinators", coverage.unanswered_coordinators, &[]));
        }
        if coverage.membership_unread {
            said.push(ctx.t("coverage.membership"));
        }
        if coverage.stale {
            let at = coverage.sampled_at.as_ref().map(|at| format!(" {}", format::time(at.raw(), ctx.zone)));
            said.push(SafeText::new(&format!("{}{}", ctx.t("coverage.stale"), at.unwrap_or_default())));
        }
        if !coverage.complete && coverage.unanswered_nodes.is_empty() && coverage.unsupported_nodes.is_empty() {
            said.push(ctx.t("coverage.incomplete"));
        }
    }
    said
}

fn denied_to(ctx: &Ctx<'_>, needed: &MeCapability) -> Body {
    if ctx.me.role.is_none() {
        let user = ctx.me.username.clone().unwrap_or_default();
        let description = ctx.fill("no_role.description", &[("user", &user)]);
        return Body::Said(vec![Cell::text(ctx.t("no_role.title")), Cell::muted(description)]);
    }
    let role = match needed {
        MeCapability::ReadCluster => "viewer",
        MeCapability::ManagePolicies | MeCapability::InspectRecords => "editor",
        _ => "admin",
    };
    denied(ctx, role, ctx.me.role.as_ref())
}

fn denied(ctx: &Ctx<'_>, required: &str, role: Option<&Role>) -> Body {
    let held = role.map_or_else(|| ctx.t("denied.no_role"), |role| ctx.fill("denied.role", &[("role", role)]));
    Body::Said(vec![Cell::text(ctx.fill("denied.title", &[("required_role", &required)])), Cell::muted(held)])
}

fn total(total: &Total) -> SafeText {
    SafeText::new(&format::total(total))
}

fn length(length: usize) -> Int {
    Int::try_from(length).unwrap_or(Int::MAX)
}

fn int(value: Int) -> Cell {
    Cell::number(value, &format::int(value))
}

fn bytes(value: Int) -> Cell {
    Cell::number(value, &format::bytes(value))
}

fn milliseconds(value: Int) -> Cell {
    Cell::number(value, &format::duration(format::float(value)))
}

/// `16/22`, ordered by the first.
fn of(part: Int, whole: Int) -> Cell {
    Cell::number(part, &format!("{}/{}", format::int(part), format::int(whole)))
}

fn shown(text: &Text) -> Cell {
    Cell::text(text.shown())
}

fn joined(texts: &[Text], between: &str) -> SafeText {
    SafeText::new(&texts.iter().map(Text::raw).collect::<Vec<_>>().join(between))
}

/// The number of rows a list has, or an ellipsis while it is not read. What is on pages not read shows as a `+`.
fn counted<T>(list: Option<&Listing<T>>, count: impl Fn(&Listing<T>) -> Int) -> String {
    list.map_or_else(|| "…".to_owned(), |list| format!("{}{}", format::int(count(list)), more(list)))
}

fn more<T>(list: &Listing<T>) -> &'static str {
    if list.has_more { "+" } else { "" }
}

fn counting<T>(rows: &[T], wanted: impl Fn(&T) -> bool) -> Int {
    length(rows.iter().filter(|row| wanted(row)).count())
}

/// The topic that Ranges, Segments and Records are about.
enum Chosen {
    Topic(String),
    /// There is none, and the panel says why.
    None(Panel),
}

/// Every topic there is, by name, once it is known. The live view knows them all; while it does not, the first page
/// of the listing stands in for it.
pub(crate) fn topic_names(live: &Live, store: &Store) -> Option<Vec<Text>> {
    if live.loaded {
        return Some(live.topics.keys().cloned().collect());
    }
    let list = store.look::<Listing<malachi_client::api::TopicListing>>(&Question::Topics).data?;
    Some(list.rows.iter().map(|topic| topic.name.clone()).collect())
}

fn chosen(ctx: &Ctx<'_>, page: &mut Page, title: &str) -> Chosen {
    page.about_topic = true;
    if !ctx.live.loaded {
        page.asks.push(Ask::once(Question::Topics));
    }
    if let Some(topic) = ctx.topic {
        page.figures.push(ctx.figure("topic.label", topic));
        return Chosen::Topic(topic.to_owned());
    }
    let look = ctx.store.look::<Listing<malachi_client::api::TopicListing>>(&Question::Topics);
    let empty = |panel: &mut Panel| panel.body = ctx.nothing("topics.empty", Some("topics.empty_hint"));
    let mut panel = ctx.panel(ctx.t(title), &look, |_, panel| empty(panel));
    if ctx.live.loaded {
        empty(&mut panel);
    }
    Chosen::None(panel)
}
