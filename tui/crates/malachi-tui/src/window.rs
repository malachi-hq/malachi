//! The whole window: the header, the menu, the page, the footer, and what lies over them.

use std::time::Duration;

use malachi_client::api::Cluster;
use malachi_client::format;
use malachi_client::live::Status;
use malachi_client::sections::Section;
use malachi_client::text::{SafeText, Text};
use malachi_tui_core::{Command, Hits, Key, State, Target, Theme};
use ratatui::Frame;
use ratatui::layout::Rect;
use ratatui::style::Modifier;
use ratatui::text::{Line, Span};
use unicode_width::UnicodeWidthStr as _;

use crate::app::{Console, OVER, Open};
use crate::change::{Dialog, Form, Step};
use crate::draw::{Laid, Painter, columns, cut, flow, wrap};
use crate::marks::Marks;
use crate::overlay::{Modal, Picks, place_of};
use crate::page::{Figure, Page, Place, Spot};
use crate::store::Question;

/// Smaller than this there is no room for anything.
const LEAST: (u16, u16) = (60, 16);
/// From this width on the sections are listed at the left.
const WIDE: u16 = 120;
const MENU: u16 = 14;

pub(crate) fn draw(console: &mut Console, frame: &mut Frame<'_>) {
    let area = frame.area();
    let wide = area.width >= WIDE;
    if console.wide != wide {
        (console.wide, console.stale) = (wide, true);
    }
    console.settle();
    let theme = console.theme;
    let mut hits = std::mem::take(&mut console.hits);
    hits.clear();
    let mut painter = plain(frame, &mut hits, &theme);
    if area.width < LEAST.0 || area.height < LEAST.1 {
        let values: [(&str, &dyn std::fmt::Display); 2] = [("columns", &LEAST.0), ("rows", &LEAST.1)];
        too_small(&mut painter, area, &console.catalog.fill("tui.too_small", &values));
    } else {
        let line = |y| Rect { y, height: 1, ..area };
        header(console, &mut painter, line(area.y));
        let mut body = Rect { y: area.y + 1, height: area.height - 3, ..area };
        if wide {
            menu(console, &mut painter, Rect { width: MENU, ..body });
            body = Rect { x: body.x + MENU, width: body.width - MENU, ..body };
        }
        let no_match = console.t("table.no_match");
        page(&console.page, console.nav.screen_mut(), &mut painter, body, &no_match);
        hints(console, &mut painter, line(area.bottom() - 2));
        status(console, &mut painter, line(area.bottom() - 1));
        over(console, &mut painter, area);
    }
    painter.finish();
    console.hits = hits;
}

fn too_small(painter: &mut Painter<'_>, area: Rect, text: &str) {
    for (y, line) in (area.y..area.bottom()).zip(wrap(text, area.width.into())) {
        painter.put(area.x, y, area.width.into(), &line, painter.theme.base());
    }
}

/// Where a place is, from its section: what is open in it.
fn section(place: &Place) -> Option<Section> {
    if let Place::Section(section) = place { Some(*section) } else { None }
}

fn header(console: &Console, painter: &mut Painter<'_>, area: Rect) {
    let live = &console.live;
    let (state, key) = match live.status {
        Status::Live if live.serving.is_none() => (State::Unknown, "live.connecting"),
        Status::Live if live.down().is_some() => (State::Damaged, "live.down"),
        Status::Connecting => (State::Unknown, "live.connecting"),
        Status::Live => (State::Active, "live.live"),
        Status::Reconnecting => (State::Behind, "live.reconnecting"),
        Status::Paused => (State::Fenced, "live.paused"),
        Status::Disconnected => (State::Damaged, "live.disconnected"),
    };
    let user = match (&console.me.username, &console.me.role) {
        (None, _) => console.t("shell.anonymous"),
        (Some(user), None) => user.shown(),
        (Some(user), Some(role)) => SafeText::new(&format!("{user} ({role})")),
    };
    let word = console.t(key).to_lowercase();
    let user = cut(&user, 30, painter.marks);
    let width = columns(word.width() + user.width() + 5);
    let x = area.right().saturating_sub(width);
    // the word stays still, and so does every shape but the one that says the node serves
    let dim = state == State::Active && console.beats % 2 == 1;
    let shape = painter.theme.state(state);
    let shape = if dim { shape.add_modifier(Modifier::DIM) } else { shape };
    painter.put(x, area.y, 1, &state.shape(painter.theme.glyphs).to_string(), shape);
    painter.put(x + 2, area.y, word.width(), &word, painter.theme.base());
    painter.put(x + 4 + columns(word.width()), area.y, user.width(), &user, painter.theme.base());
    painter.hits.add(Rect { x, width: columns(word.width()) + 2, ..area }, Target::Command(Command::Pause));

    let root = console.nav.path().next().and_then(|open| section(&open.place)).unwrap_or(Section::Overview);
    let number = console.keymap.keys(Command::Go(root)).next().map_or_default(|key| format!("{key} "));
    let mut at = format!("{number}{}", console.t(root.label()));
    for crumb in &console.page.crumbs {
        at = format!("{at} {} {crumb}", painter.marks.into);
    }
    let cluster = console.me.cluster.name.as_ref().map_or_else(|| console.t("shell.cluster"), Text::shown);
    let mut left = usize::from(x.saturating_sub(area.x + 2));
    let mut x = area.x + 1;
    for (text, style) in
        [("malachi", painter.theme.title()), (&*cluster, painter.theme.muted()), (&*at, painter.theme.title())]
    {
        let taken = painter.put(x, area.y, left, text, style);
        x += taken + 2;
        left = left.saturating_sub(usize::from(taken) + 2);
    }
}

fn menu(console: &Console, painter: &mut Painter<'_>, area: Rect) {
    let root = console.nav.path().next().and_then(|open| section(&open.place));
    for (y, section) in (area.y..area.bottom()).zip(Section::ALL) {
        let here = root == Some(section);
        let key = console.keymap.keys(Command::Go(section)).next().map_or_default(|key| key.to_string());
        let mark = if here { painter.marks.selected } else { " " };
        let text = format!("{mark}{key} {}", console.t(section.label()));
        let style = match (here, section.open_to(&console.me)) {
            (true, _) => painter.theme.accent(),
            (_, true) => painter.theme.base(),
            _ => painter.theme.muted(),
        };
        painter.put(area.x, y, usize::from(area.width) - 1, &text, style);
        let line = Rect { y, height: 1, width: area.width - 1, ..area };
        painter.hits.add(line, Target::Command(Command::Go(section)));
    }
}

fn figure(figure: &Figure, theme: &Theme) -> Vec<Span<'static>> {
    let mut spans = vec![
        Span::styled(format!("{} ", figure.label), theme.muted()),
        Span::styled(figure.value.to_string(), theme.title()),
    ];
    if let Some((state, text)) = &figure.verdict {
        spans.push(Span::styled(format!(" {} ", state.shape(theme.glyphs)), theme.state(*state)));
        spans.push(Span::raw(text.to_string()));
    }
    spans
}

fn page(page: &Page, open: &mut Open, painter: &mut Painter<'_>, area: Rect, no_match: &str) {
    let mut left = area;
    let mut take = |height: usize| {
        let height = columns(height).min(left.height);
        let taken = Rect { height, ..left };
        left = Rect { y: left.y + height, height: left.height - height, ..left };
        taken
    };
    if page.views.len() > 1 {
        let line = take(1);
        let mut x = line.x + 1;
        for (at, view) in page.views.iter().enumerate() {
            let here = at == open.view;
            let text = if here { format!("[{view}]") } else { format!(" {view} ") };
            let style = if here { painter.theme.title() } else { painter.theme.muted() };
            let width = painter.put(x, line.y, line.right().saturating_sub(x).into(), &text, style);
            painter.hits.add(Rect { x, width, ..line }.intersection(line), Target::View(at));
            x += width + 1;
        }
    }
    let theme = painter.theme;
    let figures = flow(page.figures.iter().map(|one| figure(one, theme)).collect(), 3, usize::from(area.width) - 2);
    let lines = take(figures.len());
    for (y, line) in (lines.y..lines.bottom()).zip(&figures) {
        painter.line(Rect { x: lines.x + 1, y, width: lines.width - 2, height: 1 }, line);
    }
    panels(page, open, painter, left, no_match);
}

fn panels(page: &Page, open: &mut Open, painter: &mut Painter<'_>, area: Rect, no_match: &str) {
    let tall = area.width >= WIDE - MENU;
    let spots = page.spots();
    let mut rows = Vec::new();
    for (row, side) in page.rows.iter().enumerate() {
        let widths = widths(side.len(), area.width);
        let laid: Vec<_> = side
            .iter()
            .enumerate()
            .zip(widths)
            .map(|((panel, content), (x, width))| {
                let is_here = |spot: &Spot| match *spot {
                    Spot::Table { row: r, panel: p }
                    | Spot::Text { row: r, panel: p }
                    | Spot::Field { row: r, panel: p, .. } => (r, p) == (row, panel),
                };
                let spot = spots.iter().position(is_here).unwrap_or(usize::MAX);
                let laid = Laid::new(content, width.into(), tall, spot, painter.theme, painter.marks);
                let heights = laid.heights(open.held.get(&(open.view, row, panel)));
                (panel, x, width, laid, heights)
            })
            .collect();
        let most = |of: fn(&(usize, usize)) -> usize| laid.iter().map(|(.., heights)| of(heights)).max().unwrap_or(0);
        rows.push((most(|heights| heights.0), most(|heights| heights.1), laid));
    }
    let focus = open.focus.at();
    let holds = |spot: Option<&Spot>| match spot {
        Some(Spot::Table { row, .. } | Spot::Text { row, .. } | Spot::Field { row, .. }) => *row,
        None => 0,
    };
    let needs: Vec<_> = rows.iter().map(|(wanted, least, _)| (*wanted, *least)).collect();
    let (first, heights) = share(&needs, holds(spots.get(focus)), area.height.into());
    let mut y = area.y;
    for ((row, (_, _, side)), height) in rows.iter().enumerate().skip(first).zip(heights) {
        for (panel, x, width, laid, _) in side {
            let place = Rect { x: area.x + x, y, width: *width, height: columns(height) };
            let held = open.held.get_mut(&(open.view, row, *panel));
            painter.panel(place, laid, focus, held, no_match);
        }
        y += columns(height);
    }
}

// The place of each of `count` panels side by side, one column apart.
fn widths(count: usize, width: u16) -> Vec<(u16, u16)> {
    let count = columns(count).max(1);
    let each = (width + 1) / count;
    (0..count).map(|at| (at * each, if at + 1 == count { width - at * each } else { each - 1 })).collect()
}

/// How `room` rows go to panels that want so many and can do with so few. Answers the first that shows, so that the
/// one in focus does, and the height of each from there on.
fn share(needs: &[(usize, usize)], focused: usize, room: usize) -> (usize, Vec<usize>) {
    let least = |range: std::ops::RangeInclusive<usize>| -> usize {
        needs.get(range).unwrap_or_default().iter().map(|(_, least)| least).sum()
    };
    let mut first = 0;
    while first < focused && least(first..=focused) > room {
        first += 1;
    }
    let mut left = room;
    let mut heights = Vec::new();
    for (_, least) in needs.iter().skip(first) {
        // the first always shows, whatever there is of it; another only when it fits
        if left == 0 || (*least > left && !heights.is_empty()) {
            break;
        }
        heights.push((*least).min(left));
        left -= (*least).min(left);
    }
    // one row at a time to whoever has the least, so a long list does not take it all
    while left > 0 {
        let short = heights.iter_mut().zip(needs.iter().skip(first)).filter(|(height, (wanted, _))| **height < *wanted);
        let Some((height, _)) = short.min_by_key(|(height, _)| **height) else { break };
        *height += 1;
        left -= 1;
    }
    (first, heights)
}

/// A key as the footer names it.
fn named(key: Key) -> String {
    let name = key.to_string();
    if name.chars().count() > 1 { name.to_lowercase() } else { name }
}

/// One of the footer's: the keys, what they do, and the command a click runs, when one does the same.
type Hint = (String, SafeText, Option<Command>);

/// The hints of the footer, and those of them that always show.
fn offers(console: &Console) -> (Vec<Hint>, Vec<Hint>) {
    let keys = |command: Command| console.keymap.keys(command).next().map_or_default(named);
    let one = |command: Command, key: &str| (keys(command), console.t(key), Some(command));
    // what is over the screen hears the keys, and these are all it takes besides what is typed
    let over = match console.nav.modal() {
        Some(Modal::Help { .. }) => vec![(Key::Esc, "tui.hint.close")],
        Some(Modal::Pick { .. }) => vec![(Key::Enter, "tui.hint.choose"), (Key::Esc, "tui.hint.close")],
        Some(Modal::Filter { .. }) => vec![(Key::Enter, "tui.hint.keep"), (Key::Esc, "tui.hint.clear")],
        Some(Modal::Save { .. }) => vec![(Key::Enter, "tui.hint.save"), (Key::Esc, "tui.hint.close")],
        Some(Modal::Change(dialog)) => return (Vec::new(), of_change(console, dialog)),
        None => Vec::new(),
    };
    if !over.is_empty() {
        return (Vec::new(), over.into_iter().map(|(key, text)| (named(key), console.t(text), None)).collect());
    }
    let form = matches!(console.spot(), Some(Spot::Field { .. }));
    let first = format!("{}-{}", keys(Command::Go(Section::Overview)), keys(Command::Go(Section::Settings)));
    let section = (first, console.t("tui.hint.section"), Some(Command::Palette));
    // an open record has much to do in it, and the way back leads to the sections
    let in_record = matches!(console.nav.screen().place, Place::Record { .. });
    // a topic in hand has as much
    let acts = console.can(Command::Send) || console.can(Command::Records);
    let in_topic = acts && matches!(console.nav.screen().place, Place::Topic(_));
    let mut some = if in_record || acts { Vec::new() } else { vec![section] };
    let on_topic = [
        (Command::Send, "tui.hint.send"),
        (Command::Records, "tui.hint.records"),
        (Command::Bind, "tui.hint.policy"),
        (Command::Delete, "tui.hint.delete"),
    ];
    let on_topic = on_topic.into_iter().filter(|(command, _)| console.can(*command));
    let on_topic: Vec<_> = on_topic.map(|(command, key)| one(command, key)).collect();
    if acts && !in_topic {
        some.push(one(Command::Open, "tui.hint.open"));
        some.extend(on_topic.iter().cloned());
    }
    if console.field_options() > 0 {
        let sides = Marks::of(console.prefs.glyphs).sides.to_owned();
        some.push((sides, console.t("tui.hint.change"), None));
    }
    // beside a form the fields come first: the views have their own line on the screen
    if console.can(Command::NextView) && !form {
        let keys = format!("{} {}", keys(Command::PreviousView), keys(Command::NextView));
        let key = if console.payload().is_some() { "tui.hint.form" } else { "tui.hint.view" };
        some.push((keys, console.t(key), Some(Command::NextView)));
    }
    if in_topic {
        some.extend(on_topic);
        some.push(one(Command::Back, "tui.hint.back"));
    }
    let mut offer = |command: Command, key: &str| {
        if console.can(command) && !some.iter().any(|(.., offered)| *offered == Some(command)) {
            some.push(one(command, key));
        }
    };
    let moves = (Command::NextPanel, if form { "tui.hint.field" } else { "tui.hint.panel" });
    // where there is more than one thing to read or fill, going to the next comes first
    let first = form || console.payload().is_some();
    if first {
        offer(moves.0, moves.1);
    }
    offer(Command::Filter, "tui.hint.filter");
    offer(Command::Open, if form { "tui.hint.search" } else { "tui.hint.open" });
    offer(Command::Topic, "tui.hint.topic");
    offer(Command::Stop, if console.records.scan.has_more() { "tui.hint.next" } else { "tui.hint.stop" });
    offer(Command::Copy, "tui.hint.copy");
    offer(Command::Save, "tui.hint.save");
    offer(Command::Back, "tui.hint.back");
    offer(Command::More, "tui.hint.more");
    if !first {
        offer(moves.0, moves.1);
    }
    offer(Command::Sort, "tui.hint.sort");
    offer(Command::Pause, "tui.hint.pause");
    let always =
        [(Command::Palette, "tui.hint.command"), (Command::Help, "tui.hint.help"), (Command::Quit, "tui.hint.quit")];
    // where the way back would not fit beside it, the palette is left to the help
    let always = always.into_iter().filter(|(command, _)| !in_topic || *command != Command::Palette);
    (some, always.map(|(command, key)| one(command, key)).collect())
}

/// What the dialog of a change takes at each step.
fn of_change(console: &Console, dialog: &Dialog) -> Vec<Hint> {
    let sides = Marks::of(console.prefs.glyphs).sides.to_owned();
    let hints = match &dialog.step {
        Step::Making { .. } => vec![(named(Key::Ctrl('c')), "tui.hint.quit")],
        Step::Filling(_) if matches!(dialog.form, Form::Send(_)) => vec![
            (named(Key::Tab), "tui.hint.field"),
            (sides, "tui.hint.choice"),
            (named(Key::Enter), "tui.hint.new_line"),
            (named(Key::Esc), "tui.hint.cancel"),
        ],
        Step::Filling(_) => vec![
            (format!("{} {}", named(Key::Up), named(Key::Down)), "tui.hint.choice"),
            (named(Key::Tab), "tui.hint.field"),
            (named(Key::Enter), "tui.hint.choose"),
            (named(Key::Esc), "tui.hint.cancel"),
        ],
        Step::Asking | Step::Planned { .. } => vec![
            (named(Key::Tab), "tui.hint.field"),
            (named(Key::Enter), "tui.hint.choose"),
            (named(Key::Esc), "tui.hint.cancel"),
        ],
        _ => vec![
            (named(Key::Tab), "tui.hint.field"),
            (named(Key::Enter), "tui.hint.choose"),
            (named(Key::Esc), "tui.hint.close"),
        ],
    };
    hints.into_iter().map(|(key, text)| (key, console.t(text), None)).collect()
}

fn hints(console: &Console, painter: &mut Painter<'_>, area: Rect) {
    let (some, always) = offers(console);
    let width = |(key, text, _): &Hint| key.width() + 1 + text.width() + 2;
    let mut left = usize::from(area.width).saturating_sub(1 + always.iter().map(width).sum::<usize>());
    // what does not fit is in the help
    let fitting = some.into_iter().take_while(|hint| {
        let fits = width(hint) <= left;
        left = left.saturating_sub(width(hint));
        fits
    });
    let mut x = area.x + 1;
    for hint in fitting.chain(always) {
        let whole = columns(width(&hint) - 2);
        let (key, text, command) = hint;
        let taken = painter.put(x, area.y, usize::from(whole), &key, painter.theme.accent());
        painter.put(x + taken + 1, area.y, text.width(), &text, painter.theme.muted());
        if let Some(command) = command {
            painter.hits.add(Rect { x, width: whole, ..area }.intersection(area), Target::Command(command));
        }
        x += whole + 2;
    }
}

fn status(console: &Console, painter: &mut Painter<'_>, area: Rect) {
    let x = area.x + 1;
    let mut room = usize::from(area.width).saturating_sub(2);
    let filtering = matches!(console.nav.modal(), Some(Modal::Filter { .. }));
    // for the seconds it stays, what is said of something just done has the whole line
    if let Some((state, text, _)) = console.said.as_ref().filter(|_| !filtering) {
        painter.put(x, area.y, 1, &state.shape(painter.theme.glyphs).to_string(), painter.theme.state(*state));
        painter.put(x + 2, area.y, room.saturating_sub(2), text, painter.theme.base());
        return;
    }
    if let Some((serving, check)) = console.live.down().filter(|_| !filtering) {
        let key = if serving.reads { "live.down_writes" } else { "live.down_both" };
        let reason = console.t(&format!("live.check.{}", check.word()));
        painter.put(x, area.y, room, &console.catalog.fill(key, &[("reason", &reason)]), painter.theme.base());
        return;
    }
    let asked = || console.page.asks.iter().map(|ask| &ask.question);
    if let Some(cluster) = console.store.look::<Cluster>(&Question::Cluster).data {
        let (all, silent) = (cluster.nodes.len(), console.store.silent(asked()).len());
        let values: [(&str, &dyn std::fmt::Display); 2] = [("answered", &all.saturating_sub(silent)), ("nodes", &all)];
        let text = console.catalog.fill("tui.nodes_answered", &values);
        let x = area.right().saturating_sub(columns(text.width()) + 1);
        painter.put(x, area.y, text.width(), &text, painter.theme.muted());
        room = room.saturating_sub(text.width() + 2);
    }
    if let Some(Modal::Filter { line }) = console.nav.modal() {
        let label = console.t("table.filter");
        let taken = painter.put(x, area.y, room, &label, painter.theme.title()) + 1;
        let place = Rect { x: x + taken, width: columns(room.min(48)).saturating_sub(taken), ..area };
        painter.typed(place, line.text(), line.caret(), "", true);
        return;
    }
    let text = console.page.note.clone().or_else(|| {
        let read_at = console.store.read_at(asked().filter(|question| **question != Question::Cluster));
        let read_at = read_at.or_else(|| console.store.read_at(asked()))?;
        let age = console.now().saturating_duration_since(read_at);
        // whole seconds: finer than that the line would never be still
        let age = match age.as_secs() {
            seconds @ ..60 => format!("{seconds} s"),
            seconds => format::duration(Duration::from_secs(seconds).as_secs_f64() * 1000.0),
        };
        Some(console.catalog.fill("tui.read_ago", &[("age", &age)]))
    });
    if let Some(text) = text {
        painter.put(x, area.y, room, &text, painter.theme.muted());
    }
}

/// A box of `width` by `height` in the middle of `area`, with nothing under it.
pub(crate) fn window(painter: &mut Painter<'_>, area: Rect, width: u16, height: u16, title: &str) -> Rect {
    let (width, height) = (width.min(area.width), height.min(area.height));
    let place = Rect { x: area.x + (area.width - width) / 2, y: area.y + (area.height - height) / 3, width, height };
    ratatui::widgets::Widget::render(ratatui::widgets::Clear, place, painter.buffer);
    painter.buffer.set_style(place, painter.theme.base());
    painter.hits.cover(place);
    painter.frame(place, title, "", true)
}

fn over(console: &mut Console, painter: &mut Painter<'_>, area: Rect) {
    // while something is over the page, a click beside it is on nothing
    if console.nav.modal().is_some_and(|modal| !matches!(modal, Modal::Filter { .. })) {
        painter.hits.cover(area);
    }
    let picks = console.picks();
    let help = if matches!(console.nav.modal(), Some(Modal::Help { .. })) { keys(console) } else { Vec::new() };
    let titles = ["palette.title", "topic.label", "tui.help", "tui.save", "table.no_match"].map(|key| console.t(key));
    let [go_to, topic, helps, save, no_match] = &titles;
    match console.nav.modal_mut() {
        None | Some(Modal::Filter { .. }) => {}
        Some(Modal::Change(dialog)) => crate::dialog::draw(painter, area, dialog, console.catalog),
        Some(Modal::Pick { what, line, chosen }) => {
            let title = if *what == Picks::Everything { go_to } else { topic };
            let rows = columns(picks.len().max(1)).min(area.height.saturating_sub(8)).min(16);
            let inner = window(painter, area, 60, rows + 3, title);
            painter.put(inner.x, inner.y, 1, ":", painter.theme.accent());
            let typed = Rect { x: inner.x + 2, width: inner.width - 2, height: 1, ..inner };
            painter.typed(typed, line.text(), line.caret(), "", true);
            if picks.is_empty() {
                painter.put(inner.x, inner.y + 1, inner.width.into(), no_match, painter.theme.muted());
            }
            let at = place_of(chosen.as_ref(), &picks);
            // what enter is on is what is seen marked
            *chosen = picks.get(at).map(|pick| pick.does.clone());
            let top = (at + 1).saturating_sub(rows.into());
            console.offered = picks.iter().map(|pick| pick.does.clone()).collect();
            let kinds = picks.iter().map(|pick| pick.kind.width()).max().unwrap_or(0);
            for (y, (row, pick)) in (inner.y + 1..inner.bottom()).zip(picks.iter().enumerate().skip(top)) {
                let place = Rect { y, height: 1, ..inner };
                let name = inner.x + 2 + if kinds > 0 { columns(kinds + 2) } else { 0 };
                painter.put(inner.x + 2, y, kinds, &pick.kind, painter.theme.muted());
                let key = columns(pick.key.width());
                let room = usize::from((inner.right() - name).saturating_sub(key + 1));
                painter.put(name, y, room, &pick.name, painter.theme.base());
                painter.put(inner.right() - key, y, key.into(), &pick.key, painter.theme.accent());
                if row == at {
                    painter.put(inner.x, y, 1, painter.marks.selected, painter.theme.base());
                    painter.buffer.set_style(place, painter.theme.selected());
                }
                painter.hits.add(place, Target::Row { panel: OVER, row });
            }
        }
        Some(Modal::Help { top }) => {
            let inner = window(painter, area, 72, columns(help.len() + 2).min(area.height - 4), helps);
            *top = (*top).min(help.len().saturating_sub(inner.height.into()));
            for (y, line) in (inner.y..inner.bottom()).zip(help.iter().skip(*top)) {
                painter.line(Rect { y, height: 1, ..inner }, line);
            }
        }
        Some(Modal::Save { line, .. }) => {
            let inner = window(painter, area, 72, 3, save);
            painter.typed(inner, line.text(), line.caret(), "", true);
        }
    }
}

/// The lines of the help: the keys that work on the screen under it.
fn keys(console: &Console) -> Vec<Line<'static>> {
    let works = |command: &Command| console.can(*command) && console.keymap.keys(*command).next().is_some();
    let line = |command: Command| {
        let keys: Vec<_> = console.keymap.keys(command).map(named).collect();
        Line::from(vec![
            Span::styled(format!("{:<18}", keys.join(", ")), console.theme.accent()),
            Span::raw(console.t(command.label()).to_string()),
        ])
    };
    let mut lines: Vec<_> = Command::all().filter(works).map(line).collect();
    if !console.prefs.mouse_off {
        lines.push(Line::default());
        lines.extend(
            wrap(&console.t("tui.help.mouse"), 68).into_iter().map(|line| Line::styled(line, console.theme.muted())),
        );
    }
    lines
}

/// What draws the login, which has no menu and nothing over it.
pub(crate) fn plain<'a>(frame: &'a mut Frame<'_>, hits: &'a mut Hits, theme: &'a Theme) -> Painter<'a> {
    let area = frame.area();
    let painter = Painter { buffer: frame.buffer_mut(), hits, theme, marks: Marks::of(theme.glyphs) };
    painter.buffer.set_style(area, theme.base());
    painter
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn panels_share_the_room_and_the_one_in_focus_shows() {
        assert_eq!(share(&[(4, 4), (10, 6)], 0, 20), (0, vec![4, 10]));
        assert_eq!(share(&[(4, 4), (100, 6), (100, 6)], 0, 24), (0, vec![4, 10, 10]));
        assert_eq!(share(&[(4, 4), (30, 6), (30, 6)], 2, 12), (1, vec![6, 6]));
        assert_eq!(share(&[(4, 4), (30, 6), (30, 6)], 0, 12), (0, vec![4, 8]));
        assert_eq!(share(&[(30, 20)], 0, 5), (0, vec![5]), "what does not fit shows in part");
        assert_eq!(share(&[], 0, 5), (0, vec![]));
    }

    #[test]
    fn panels_side_by_side_fill_the_width() {
        assert_eq!(widths(1, 80), [(0, 80)]);
        assert_eq!(widths(2, 80), [(0, 39), (40, 40)]);
        assert_eq!(widths(2, 81), [(0, 40), (41, 40)]);
    }
}
