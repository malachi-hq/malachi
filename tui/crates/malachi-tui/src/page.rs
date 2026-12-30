//! What a screen shows, as data: a screen says it once, and drawing, clicking, filtering and testing all read it.
//!
//! Every text in here is a [`SafeText`], so nothing the node says can reach the terminal as it came.

use std::cmp::Ordering;
use std::time::Duration;

use malachi_client::api::Record;
use malachi_client::sections::Section;
use malachi_client::text::SafeText;
use malachi_client::wire::Int;
use malachi_tui_core::State;

use crate::store::Question;

/// A whole screen.
#[derive(Clone, Debug, Default)]
pub(crate) struct Page {
    /// What is open in the section, from the outermost.
    pub crumbs: Vec<SafeText>,
    pub figures: Vec<Figure>,
    /// The names of its views, when it has more than one.
    pub views: Vec<SafeText>,
    /// Its panels, from the top. Those of one row lie side by side.
    pub rows: Vec<Vec<Panel>>,
    /// What the last line says instead of how old the data is.
    pub note: Option<SafeText>,
    pub asks: Vec<Ask>,
    /// Whether it is about the one topic that three sections share.
    pub about_topic: bool,
}

/// What a screen needs from the node, and how often. With no `every` it is read once.
#[derive(Clone, Debug, PartialEq)]
pub(crate) struct Ask {
    pub question: Question,
    pub every: Option<Duration>,
}

impl Ask {
    pub(crate) fn every(seconds: u64, question: Question) -> Self {
        Self { question, every: Some(Duration::from_secs(seconds)) }
    }

    pub(crate) fn once(question: Question) -> Self {
        Self { question, every: None }
    }
}

/// `Nodes alive 2/3 ✗ a node is not alive`.
#[derive(Clone, Debug, Default, PartialEq)]
pub(crate) struct Figure {
    pub label: SafeText,
    pub value: SafeText,
    pub verdict: Option<(State, SafeText)>,
}

#[derive(Clone, Debug, Default)]
pub(crate) struct Panel {
    pub title: SafeText,
    /// What the right corner says.
    pub corner: SafeText,
    /// What its data leaves out, over it.
    pub notices: Vec<(State, SafeText)>,
    /// How what it shows stands, over it and side by side.
    pub strip: Vec<Cell>,
    pub body: Body,
    /// What helps to read it, under it.
    pub notes: Vec<SafeText>,
    /// The listing it shows, when the node may have more of it.
    pub grows: Option<Question>,
}

#[derive(Clone, Debug, Default)]
pub(crate) enum Body {
    #[default]
    Nothing,
    Table(Table),
    Facts(Vec<(SafeText, Cell)>),
    /// Lines to scroll through.
    Text(Vec<SafeText>),
    Chart(Vec<Series>),
    Form(Vec<Field>),
    /// A sentence in place of the data, and what to do about it.
    Said(Vec<Cell>),
}

/// The rates of a chart, from the oldest. One that was not measured is a hole.
#[derive(Clone, Debug, PartialEq)]
pub(crate) struct Series {
    pub label: SafeText,
    pub points: Vec<Option<f64>>,
    pub last: SafeText,
}

/// What a column is sorted by.
#[derive(Clone, Copy, Debug, Default, PartialEq)]
pub(crate) enum Order {
    /// By its text.
    #[default]
    Text,
    Number(Int),
    Measure(f64),
    /// Not known: always last.
    Unknown,
}

/// A value, as it shows.
#[derive(Clone, Debug, Default, PartialEq)]
pub(crate) struct Cell {
    /// Shows as its shape, before the text.
    pub state: Option<State>,
    pub text: SafeText,
    pub order: Order,
    /// It is not a value but what stands for one.
    pub muted: bool,
    /// A bar over this part of the cell's width.
    pub bar: Option<f64>,
}

impl Cell {
    pub(crate) fn text(text: SafeText) -> Self {
        Self { text, ..Self::default() }
    }

    pub(crate) fn plain(text: &str) -> Self {
        Self::text(SafeText::new(text))
    }

    pub(crate) fn number(value: Int, shown: &str) -> Self {
        Self { order: Order::Number(value), ..Self::plain(shown) }
    }

    pub(crate) fn measure(value: f64, shown: &str) -> Self {
        Self { order: Order::Measure(value), ..Self::plain(shown) }
    }

    pub(crate) fn state(state: State, text: SafeText) -> Self {
        Self { state: Some(state), ..Self::text(text) }
    }

    /// What stands where there is no value.
    pub(crate) fn unknown(text: SafeText) -> Self {
        Self { order: Order::Unknown, ..Self::muted(text) }
    }

    pub(crate) fn muted(text: SafeText) -> Self {
        Self { muted: true, ..Self::text(text) }
    }

    pub(crate) fn bar(part: f64) -> Self {
        Self { bar: Some(part), ..Self::default() }
    }

    /// How two values are ordered. `reversed` never brings what is not known to the front.
    pub(crate) fn compare(&self, other: &Self, reversed: bool) -> Ordering {
        let turned = |order: Ordering| if reversed { order.reverse() } else { order };
        match (self.order, other.order) {
            (Order::Unknown, Order::Unknown) => Ordering::Equal,
            (Order::Unknown, _) => Ordering::Greater,
            (_, Order::Unknown) => Ordering::Less,
            (Order::Number(one), Order::Number(two)) => turned(one.cmp(&two)),
            (Order::Measure(one), Order::Measure(two)) => turned(one.total_cmp(&two)),
            _ => turned(natural(&self.text, &other.text)),
        }
    }
}

/// Orders names as a person does: `node-2` before `node-10`.
fn natural(one: &str, two: &str) -> Ordering {
    let (mut one_left, mut two_left) = (one, two);
    loop {
        let (Some(a), Some(b)) = (one_left.chars().next(), two_left.chars().next()) else {
            return one_left.len().cmp(&two_left.len()).then_with(|| one.cmp(two));
        };
        let (number_a, rest_a) = digits(one_left);
        let (number_b, rest_b) = digits(two_left);
        let order = if number_a.is_empty() || number_b.is_empty() {
            (one_left, two_left) =
                (one_left.get(a.len_utf8()..).unwrap_or(""), two_left.get(b.len_utf8()..).unwrap_or(""));
            a.to_lowercase().cmp(b.to_lowercase())
        } else {
            (one_left, two_left) = (rest_a, rest_b);
            let (value_a, value_b) = (number_a.trim_start_matches('0'), number_b.trim_start_matches('0'));
            value_a.len().cmp(&value_b.len()).then_with(|| value_a.cmp(value_b))
        };
        if order != Ordering::Equal {
            return order;
        }
    }
}

fn digits(text: &str) -> (&str, &str) {
    text.split_at(text.find(|char: char| !char.is_ascii_digit()).unwrap_or(text.len()))
}

#[derive(Clone, Debug, Default)]
pub(crate) struct Table {
    pub columns: Vec<Column>,
    pub rows: Vec<Row>,
}

#[derive(Clone, Debug, Default, PartialEq)]
pub(crate) struct Column {
    /// None of a table's columns has one when the panel's title says it all.
    pub title: SafeText,
    /// A quantity, aligned to the right as its title is.
    pub right: bool,
    /// The order in which columns are left out where there is no room, the highest first. 0 always stays.
    pub spare: u8,
}

#[derive(Clone, Debug, Default)]
pub(crate) struct Row {
    /// What keeps it selected while the others change.
    pub id: String,
    /// One for each column, or a single one that takes the whole width.
    pub cells: Vec<Cell>,
    pub opens: Option<Go>,
}

/// Where opening something leads.
#[derive(Clone, Debug, PartialEq)]
pub(crate) enum Go {
    /// Into the screen it is on.
    Inside(Place),
    /// To another section, with its topic chosen when it is about one.
    To { section: Section, view: usize, topic: Option<String> },
    /// Into a record found, by its place among the rows of the search.
    Record(usize),
    /// To the form of Records, filled to start at a cursor.
    Records { topic: String, cursor: String },
}

/// A screen: a section, or something open in one.
#[derive(Clone, Debug, PartialEq)]
pub(crate) enum Place {
    Section(Section),
    Topic(String),
    Segment { topic: String, name: String },
    Group { group: String, topic: String },
    Stream(String),
    Record { topic: String, record: Box<Record> },
}

/// One field of a form.
#[derive(Clone, Debug, PartialEq)]
pub(crate) struct Field {
    pub label: SafeText,
    pub entry: Entry,
    /// It starts a line of its own.
    pub first: bool,
}

#[derive(Clone, Debug, PartialEq)]
pub(crate) enum Entry {
    /// One of a few words.
    Choice { options: Vec<SafeText>, at: usize },
    /// Text, with the caret before the character `caret`.
    Text { value: String, caret: usize, empty: SafeText },
}

/// What the keys can act on, in the order `tab` goes through it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Spot {
    /// The table of a panel.
    Table { row: usize, panel: usize },
    /// The text of a panel.
    Text { row: usize, panel: usize },
    /// A field of a panel's form.
    Field { row: usize, panel: usize, field: usize },
}

impl Page {
    pub(crate) fn panel(&self, row: usize, panel: usize) -> Option<&Panel> {
        self.rows.get(row)?.get(panel)
    }

    pub(crate) fn spots(&self) -> Vec<Spot> {
        let mut spots = Vec::new();
        for (row, panels) in self.rows.iter().enumerate() {
            for (at, panel) in panels.iter().enumerate() {
                match &panel.body {
                    Body::Table(_) => spots.push(Spot::Table { row, panel: at }),
                    Body::Text(_) => spots.push(Spot::Text { row, panel: at }),
                    Body::Form(fields) => {
                        spots.extend((0..fields.len()).map(|field| Spot::Field { row, panel: at, field }));
                    }
                    _ => {}
                }
            }
        }
        spots
    }

    pub(crate) fn table(&self, spot: Spot) -> Option<&Table> {
        let Spot::Table { row, panel } = spot else { return None };
        match &self.panel(row, panel)?.body {
            Body::Table(table) => Some(table),
            _ => None,
        }
    }

    pub(crate) fn field(&self, spot: Spot) -> Option<&Field> {
        let Spot::Field { row, panel, field } = spot else { return None };
        match &self.panel(row, panel)?.body {
            Body::Form(fields) => fields.get(field),
            _ => None,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn names_are_ordered_as_a_person_orders_them() {
        for (one, two) in [
            ("node-2", "node-10"),
            ("a", "B"),
            ("a", "ab"),
            ("1:9", "1:10"),
            ("a07b", "a7c"),
            ("", "a"),
            ("x1", "x01y"),
        ] {
            assert_eq!(natural(one, two), Ordering::Less, "{one} {two}");
            assert_eq!(natural(two, one), Ordering::Greater, "{two} {one}");
        }
        assert_eq!(natural("a1", "a1"), Ordering::Equal);
        assert_eq!(natural("a1", "a01"), Ordering::Greater);
    }

    #[test]
    fn what_is_not_known_comes_last_whatever_the_order() {
        let (one, two) = (Cell::number(1, "1"), Cell::number(2, "2"));
        let unknown = Cell::unknown(SafeText::new("not measured"));
        assert_eq!(one.compare(&two, false), Ordering::Less);
        assert_eq!(one.compare(&two, true), Ordering::Greater);
        assert_eq!(Cell::measure(0.5, "").compare(&Cell::measure(0.25, ""), false), Ordering::Greater);
        for reversed in [false, true] {
            assert_eq!(unknown.compare(&one, reversed), Ordering::Greater);
            assert_eq!(one.compare(&unknown, reversed), Ordering::Less);
            assert_eq!(unknown.compare(&unknown, reversed), Ordering::Equal);
        }
    }
}
