use std::collections::{HashMap, HashSet};

use malachi_client::api::Range;
use malachi_client::format::{self, float};
use malachi_client::listing::Listing;
use malachi_client::text::SafeText;
use malachi_client::wire::Int;

use super::{Chosen, Ctx, chosen, counted, counting, length, more};
use crate::marks::Marks;
use crate::page::{Ask, Cell, Page, Panel, Row};
use crate::store::Question;

pub(super) fn page(ctx: &Ctx<'_>) -> Page {
    let mut page = Page::default();
    let topic = match chosen(ctx, &mut page, "nav.ranges") {
        Chosen::Topic(topic) => topic,
        Chosen::None(panel) => {
            page.rows = vec![vec![panel]];
            return page;
        }
    };
    let question = Question::Ranges(topic.clone());
    let list = ctx.store.look::<Listing<Range>>(&question).data;
    let depth = list.map_or_else(
        || "…".to_owned(),
        |list| {
            let deepest = lineage(&list.rows).iter().map(|row| row.depth + 1).max().unwrap_or(1);
            format!("{}{}", format::int(length(deepest)), more(list))
        },
    );
    page.figures.extend([
        ctx.figure("nav.ranges", &list.map_or_else(|| "…".to_owned(), |list| format::total(&list.total))),
        ctx.figure(
            "metric.active_ranges",
            &counted(list, |list| counting(&list.rows, |range| range.state.raw() == "active")),
        ),
        ctx.figure("metric.generations", &depth),
    ]);
    page.rows = vec![vec![lineage_panel(ctx, &topic)]];
    page.asking(vec![Ask::every(10, question)])
}

/// The ranges of a topic as the tree of their splits and merges.
pub(super) fn lineage_panel(ctx: &Ctx<'_>, topic: &str) -> Panel {
    let columns = ctx.columns([
        ("range.label", false, 0),
        ("common.state", false, 0),
        ("range.keys", false, 0),
        ("range.from", false, 1),
        ("range.into", false, 2),
    ]);
    let empty = ctx.nothing("ranges.empty", None);
    let question = Question::Ranges(topic.to_owned());
    let mut panel = ctx.list(ctx.t("range.lineage"), &question, columns, empty, |ranges: &[Range]| {
        let keyspace = ranges.iter().map(|range| range.key_end).max().unwrap_or(1).max(1);
        let width = if ctx.wide { 24 } else { 12 };
        let row = |(place, node): (usize, Node<'_>)| Row {
            id: node.range.range.to_string(),
            cells: vec![
                Cell::number(length(place), &format!("{}{}", node.lines(ctx.marks()), format::int(node.range.range))),
                ctx.state([node.range.state.raw()]),
                Cell::number(
                    node.range.key_start,
                    &format!("{}  {}", slice(node.range, keyspace, width, ctx.marks()), keys(node.range, ctx.marks())),
                ),
                Cell::text(ids(&node.range.parents)),
                Cell::text(ids(&node.children)),
            ],
            opens: None,
        };
        lineage(ranges).into_iter().enumerate().map(row).collect()
    });
    panel.notes.push(ctx.t("range.lineage_note"));
    panel
}

/// A range with its place among the ranges it came from.
struct Node<'a> {
    range: &'a Range,
    children: Vec<Int>,
    depth: usize,
    // for it and for each range above it, whether more of the same parent follow
    followed: Vec<bool>,
}

/// Past this many levels the lines would leave no room for the rest.
const DEEPEST: usize = 12;

impl Node<'_> {
    fn lines(&self, marks: &Marks) -> String {
        let Some((own, above)) = self.followed.split_last() else { return String::new() };
        let above = above.iter().rev().take(DEEPEST).rev();
        let mut lines: String = above.map(|followed| if *followed { marks.trunk } else { "  " }).collect();
        lines.push_str(if *own { marks.branch } else { marks.last_branch });
        lines
    }
}

// The ranges as a tree, parents before children. A merged range sits under the first of its parents. The walk keeps
// its own stack: how deep the tree goes is for the data to say.
fn lineage(ranges: &[Range]) -> Vec<Node<'_>> {
    let known: HashSet<Int> = ranges.iter().map(|range| range.range).collect();
    let above = |range: &Range| range.parents.iter().copied().find(|parent| known.contains(parent));
    let mut children = HashMap::<Int, Vec<&Range>>::new();
    for range in ranges {
        for parent in &range.parents {
            children.entry(*parent).or_default().push(range);
        }
    }
    let mut rows = Vec::with_capacity(ranges.len());
    let mut left: Vec<(&Range, Vec<bool>)> =
        ranges.iter().rev().filter(|range| above(range).is_none()).map(|range| (range, Vec::new())).collect();
    while let Some((range, followed)) = left.pop() {
        let all = children.get(&range.range).map_or(&[][..], Vec::as_slice);
        let under: Vec<_> = all.iter().filter(|child| above(child) == Some(range.range)).collect();
        for (at, child) in under.iter().enumerate().rev() {
            let mut below = followed.clone();
            below.push(at + 1 < under.len());
            left.push((child, below));
        }
        let children = all.iter().map(|child| child.range).collect();
        rows.push(Node { range, children, depth: followed.len(), followed });
    }
    rows
}

fn ids(ranges: &[Int]) -> SafeText {
    let ids: Vec<_> = ranges.iter().map(|id| format::int(*id)).collect();
    SafeText::new(if ids.is_empty() { "-".to_owned() } else { ids.join(", ") }.as_str())
}

// Where in the keyspace a range lies. However small it is, one cell of it shows.
#[allow(clippy::cast_possible_truncation, clippy::cast_sign_loss, reason = "a part of a width of at most 24")]
fn slice(range: &Range, keyspace: Int, width: usize, marks: &Marks) -> String {
    let at = |key: Int| (float(key) / float(keyspace) * float(length(width))).round().max(0.0) as usize;
    let start = at(range.key_start).min(width - 1);
    let end = at(range.key_end).clamp(start + 1, width);
    let cell = |cell| if (start..end).contains(&cell) { marks.full } else { marks.empty };
    (0..width).map(cell).collect()
}

fn keys(range: &Range, marks: &Marks) -> String {
    let last = range.key_end - 1;
    let width = format!("{last:x}").len();
    format!("0x{:0width$x} {} 0x{last:x}", range.key_start, marks.cut)
}

#[cfg(test)]
mod tests {
    use malachi_client::text::Text;
    use malachi_tui_core::state::Glyphs;

    use super::*;

    fn range(range: Int, parents: &[Int], keys: (Int, Int)) -> Range {
        let state = Text::from("active");
        Range { range, parents: parents.to_vec(), state, key_start: keys.0, key_end: keys.1, logical_start: 0 }
    }

    fn drawn(ranges: &[Range]) -> Vec<String> {
        let marks = Marks::of(Glyphs::Unicode);
        lineage(ranges).iter().map(|node| format!("{}{}", node.lines(marks), node.range.range)).collect()
    }

    #[test]
    fn a_split_and_a_merge_are_a_tree() {
        let whole = (0, 100);
        let ranges = [
            range(0, &[], whole),
            range(1, &[0], whole),
            range(2, &[0], whole),
            range(3, &[1], whole),
            range(4, &[1], whole),
            range(5, &[4, 2], whole),
            range(6, &[99], whole),
        ];
        assert_eq!(drawn(&ranges), ["0", "├ 1", "│ ├ 3", "│ └ 4", "│   └ 5", "└ 2", "6"]);
        let rows = lineage(&ranges);
        assert_eq!(rows[0].children, [1, 2]);
        assert_eq!(rows[5].children, [5], "a merged range is a child of both");
    }

    #[test]
    fn a_long_lineage_is_walked_whole_and_drawn_within_bounds() {
        let ranges: Vec<_> =
            (0..20_000).map(|id| range(id, if id == 0 { &[][..] } else { &[0][..] }, (0, 1))).collect();
        assert_eq!(lineage(&ranges).len(), 20_000);
        let chain: Vec<_> = (0..200).map(|id| range(id, &[id - 1], (0, 1))).collect();
        assert_eq!(drawn(&chain).last().unwrap().chars().count(), 2 * (DEEPEST + 1) + 3);
    }

    #[test]
    fn a_range_shows_where_it_lies() {
        let marks = Marks::of(Glyphs::Ascii);
        let at = |keys| slice(&range(0, &[], keys), 256, 8, marks);
        assert_eq!(at((0, 256)), "########");
        assert_eq!(at((0, 128)), "####....");
        assert_eq!(at((255, 256)), ".......#");
        assert_eq!(at((0, 1)), "#.......");
        assert_eq!(keys(&range(0, &[], (0, 256)), marks), "0x00 ~ 0xff");
    }
}
