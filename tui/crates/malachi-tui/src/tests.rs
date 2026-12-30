//! The console as an operator uses it: what it shows at each size, and what each key and click does.

use malachi_client::catalog::{Catalog, Locale};
use malachi_client::sections::Section;
use malachi_tui_core::{App as _, Command, Event, Key, Target};
use proptest::prelude::*;
use serde_json::{Value, json};

use crate::app::{Effect, End, Message};
use crate::page::Place;
use crate::prefs::{Choice, Prefs};
use crate::stage::fake_node::{FakeNode, Reply};
use crate::stage::{Stage, example};
use crate::store::{Question, SERIES};

const NARROW: (u16, u16) = (80, 24);
const WIDE: (u16, u16) = (160, 48);

/// A node with enough to see: five minutes of history, and a search that finds a bit of everything.
fn node() -> FakeNode {
    let node = FakeNode::start();
    node.always("/api/v1/metrics/history", Reply::json(200, &history()));
    node.always("/api/v1/records", Reply::events(&found("limit")));
    node.always("/api/v1/groups/billing", Reply::json(200, &group()));
    node
}

fn history() -> Value {
    let steps = 0..60_i64;
    let of = |series: &str| -> Vec<Value> {
        steps
            .clone()
            .map(|step| match series {
                // a counter, whose rate goes up and down, with a stretch nobody measured
                "operations.records_produced" if (20..24).contains(&step) => Value::Null,
                "operations.records_produced" => json!(step * 60_000 + (step % 12) * (step % 12) * 900),
                "operations.records_consumed" => json!(step * 52_000 + (step % 9) * 700),
                "process_count" => json!(812),
                "run_queue" => json!(step % 3),
                "memory.total_mb" => json!(1_043.5),
                "storage.flush.count" => json!(step * 40),
                _ => json!(4_210.0),
            })
            .collect()
    };
    let node = |name: &str| {
        let series: serde_json::Map<_, _> =
            SERIES.iter().map(|one| (one.word().to_owned(), of(one.word()).into())).collect();
        let timestamps: Vec<_> = steps.clone().map(|step| 1_798_459_200 + step * 5).collect();
        json!({ "node": name, "timestamps": timestamps, "series": series })
    };
    json!({
        "window_seconds": 300,
        "series": SERIES.map(|one| one.word().to_owned()),
        "nodes": [node("malachi@node-1"), node("malachi@node-2")],
        "unanswered_nodes": [],
        "unsupported_nodes": [],
    })
}

fn group() -> Value {
    example("/api/v1/groups/{group}")
}

fn record(range: i64, cursor: &str, key: &Value, value: &Value) -> Value {
    json!({
        "range": range, "cursor": cursor, "timestamp": "2026-12-28T12:04:31.120Z",
        "timestamp_ms": 1_798_459_471_120_i64, "key": key, "headers": [
            { "name": { "encoding": "utf8", "data": "trace-id" }, "value": { "encoding": "utf8", "data": "4bf92f35" } }
        ],
        "size": 412, "too_large": value.is_null(), "value": value, "value_url": null,
    })
}

fn found(reason: &str) -> Vec<(&'static str, &'static str, Value)> {
    let text = |data: &str| json!({ "encoding": "utf8", "data": data });
    let ending = json!({
        "matching": 4, "scanned": 48_210, "consumed_bytes": 12_400_000, "elapsed_ms": 410, "next": "resume-1",
        "reason": reason, "approximate": true,
    });
    vec![
        ("e.1", "phase", json!({ "ranges": [3, 4], "seeking": false })),
        (
            "e.2",
            "data",
            json!({ "records": [
                record(3, "3.7fB9", &text("order-10"), &text("{\"id\":10,\"total\":99.90,\"currency\":\"BRL\"}")),
                record(3, "3.7fBa", &text("order-10"), &text("\u{1b}[31mnot red\u{7}")),
            ] }),
        ),
        (
            "e.3",
            "gap",
            json!({ "range": 3, "from": "3.a", "to": "3.b", "dropped": 1204, "exact": true, "reason": "expired" }),
        ),
        ("e.4", "seam", json!({ "range": 3, "opened": [4, 5] })),
        (
            "e.5",
            "data",
            json!({ "records": [
                record(4, "4.1a00", &Value::Null, &json!({ "encoding": "base64", "data": "AJ+SlgAQ" })),
                record(4, "4.1a01", &text("order-10"), &Value::Null),
            ] }),
        ),
        ("e.6", "done", ending),
    ]
}

/// The console, some seconds after it opened.
fn open(node: FakeNode, role: Option<&str>, size: (u16, u16)) -> Stage {
    let mut stage = Stage::of(node, role, size);
    stage.live();
    stage.wait(3);
    stage
}

fn console(size: (u16, u16)) -> Stage {
    open(node(), Some("admin"), size)
}

macro_rules! shows {
    ($name:expr, $stage:expr) => {
        insta::with_settings!({ omit_expression => true, prepend_module_to_snapshot => false }, {
            insta::assert_snapshot!($name, $stage.text());
        });
    };
}

#[test]
fn the_ten_sections() {
    for size in [NARROW, WIDE] {
        let mut stage = console(size);
        for section in Section::ALL {
            let key = stage.console.keymap.keys(Command::Go(section)).next().unwrap();
            stage.press([key]);
            stage.wait(2);
            shows!(format!("{}-{}", section.id(), size.0), stage);
        }
    }
}

#[test]
fn what_opens_in_a_section_and_what_lies_over_it() {
    let mut stage = console(NARROW);
    let enter = || [Key::Enter];
    stage.keys("2j");
    stage.press(enter());
    shows!("topic", stage);
    stage.keys("]]]]");
    shows!("topic-policy", stage);
    stage.keys("4");
    stage.press(enter());
    shows!("segment", stage);
    stage.keys("5");
    stage.press(enter());
    shows!("group", stage);
    stage.keys("?");
    shows!("help", stage);
    stage.press([Key::Esc]);
    stage.keys(":ord");
    shows!("palette", stage);
    stage.press([Key::Esc]);
    stage.keys("2/o");
    shows!("filter", stage);
    stage.press(enter());
    stage.keys("7]]]");
    shows!("ring", stage);
    stage.keys("]");
    stage.press(enter());
    shows!("stream", stage);
}

#[test]
fn a_search_and_the_records_it_finds() {
    let mut stage = console(NARROW);
    stage.keys("6");
    stage.wait(30);
    assert!(stage.node.seen_at("/api/v1/records").is_empty(), "nothing is read until it is asked for");
    stage.press([Key::Enter]);
    assert_eq!(stage.node.seen_at("/api/v1/records").len(), 1);
    shows!("results", stage);
    // to the results: past the fields of the form
    stage.press([Key::BackTab, Key::Enter]);
    shows!("record", stage);
    stage.press([Key::Tab]);
    stage.keys("]");
    assert!(stage.text().contains("JSON [Text] Hex"), "{}", stage.text());
    assert!(stage.node.seen().iter().all(|seen| !seen.path.contains("/records/")), "what is held is not read again");
    stage.keys("y");
    shows!("copied", stage);
    stage.wait(9);
    stage.keys("w");
    shows!("save", stage);
    stage.press([Key::Enter]);
    let Some(Effect::Save { path, topic, cursor }) = stage.done.last() else { panic!("{:?}", stage.done) };
    assert_eq!((path.to_str(), topic.as_str(), cursor.as_str()), (Some("audit-3-7fB9.json"), "audit", "3.7fB9"));

    // one too large for the list is asked for once, however long it stays open
    stage.press([Key::Esc, Key::Char('G'), Key::Enter]);
    stage.wait(60);
    assert_eq!(stage.node.seen_at("/api/v1/topics/audit/records/4.1a01").len(), 1);
}

#[test]
fn a_search_goes_on_only_when_told_to() {
    let mut stage = console(NARROW);
    stage.node.next("/api/v1/records", [Reply::events(&found("limit")), Reply::events(&found("exhausted"))]);
    stage.keys("6");
    stage.press([Key::Enter]);
    stage.wait(20);
    assert_eq!(stage.node.seen_at("/api/v1/records").len(), 1);
    stage.keys("x");
    assert!(stage.node.seen_at("/api/v1/records").last().unwrap().query.contains("next=resume-1"));
    stage.keys("x");
    assert_eq!(stage.node.seen_at("/api/v1/records").len(), 2, "there is nothing past the end");
    // another topic has nothing of this search
    stage.keys("tpay");
    stage.press([Key::Enter]);
    assert!(stage.text().contains("Search to see records"), "{}", stage.text());
    assert!(stage.text().contains("Topic payments"));
}

#[test]
fn the_form_takes_text_and_says_what_it_lacks() {
    let mut stage = console(NARROW);
    stage.keys("6");
    stage.press([Key::Left, Key::Enter]);
    assert!(stage.text().contains("Type the cursor to start at."), "{}", stage.text());
    assert_eq!(stage.node.seen_at("/api/v1/records"), []);
    stage.press([Key::Tab]);
    // in a text these are characters, not commands
    stage.keys("3.q2");
    assert!(stage.console.over.is_none());
    stage.press([Key::Enter]);
    let query = &stage.node.seen_at("/api/v1/records")[0].query;
    assert!(query.contains("cursor=3.q2") && query.contains("seek=after_cursor"), "{query}");
    stage.press([Key::Esc]);
    stage.keys("2");
    assert_eq!(stage.console.nav.screen().place, Place::Section(Section::Topics));
}

#[test]
fn a_position_of_a_group_leads_to_the_form_and_searches_nothing() {
    let mut stage = console(NARROW);
    stage.keys("5");
    stage.press([Key::Enter, Key::Enter]);
    let shown = stage.text();
    assert!(
        shown.contains("6 Records") && shown.contains("Topic orders") && shown.contains("[At a cursor]"),
        "{shown}"
    );
    assert_eq!(stage.node.seen_at("/api/v1/records"), []);
}

#[test]
fn only_the_open_section_asks_the_node() {
    let mut stage = console(NARROW);
    stage.keys("2");
    let before = stage.node.seen().len();
    stage.wait(60);
    let paths: std::collections::BTreeSet<_> =
        stage.node.seen()[before..].iter().map(|seen| seen.path.clone()).collect();
    assert_eq!(Vec::from_iter(paths), ["/api/v1/cluster", "/api/v1/topics"]);
    assert_eq!(stage.node.seen()[before..].iter().filter(|seen| seen.path == "/api/v1/topics").count(), 6);
    assert!(stage.node.seen().iter().all(|seen| seen.method == "GET" || seen.path == "/cli/token"));
    stage.keys("r");
    assert_eq!(stage.node.seen().last().map(|seen| seen.path.clone()).as_deref(), Some("/api/v1/cluster"));
}

#[test]
fn only_the_groups_in_view_are_asked_how_far_behind_they_are() {
    let node = node();
    let mut groups = example("/api/v1/groups");
    let one = groups["groups"][0].clone();
    let many = (0..500).map(|at| {
        let mut group = one.clone();
        group["group"] = format!("group-{at:03}").into();
        group
    });
    groups["groups"] = many.collect();
    node.always("/api/v1/groups", Reply::json(200, &groups));
    let mut stage = open(node, Some("viewer"), NARROW);
    stage.keys("5");
    stage.wait(2);
    let asked =
        |stage: &Stage| stage.node.seen().iter().filter(|seen| seen.path.starts_with("/api/v1/groups/")).count();
    let first = asked(&stage);
    assert!((5..20).contains(&first), "{first}");
    stage.wait(5);
    assert_eq!(asked(&stage), first);
    stage.press([Key::PageDown, Key::PageDown]);
    stage.wait(1);
    assert!(asked(&stage) <= 3 * first);
    // what is no longer wanted is let go
    stage.keys("2");
    let standing = Question::Standing { group: "group-000".to_owned(), topic: "orders".to_owned() };
    assert!(stage.console.store.look::<malachi_client::api::GroupDetail>(&standing).data.is_none());
}

#[test]
fn the_menu_shows_where_there_is_room_and_a_small_window_asks_for_more() {
    let mut stage = console((119, 24));
    let has_menu = |stage: &mut Stage| stage.text().lines().any(|line| line.starts_with(" 9 Access"));
    assert!(!has_menu(&mut stage));
    stage.resize(120, 24);
    assert!(has_menu(&mut stage));
    stage.resize(60, 16);
    assert!(stage.text().contains("Nodes alive"), "{}", stage.text());
    for (width, height) in [(59, 16), (60, 15), (1, 1), (3, 40)] {
        stage.resize(width, height);
        assert!(!stage.text().contains("Nodes"));
    }
    stage.resize(59, 16);
    assert!(stage.text().contains("60 columns"), "{}", stage.text());
}

#[test]
fn a_role_sees_what_it_may_and_is_told_the_rest() {
    let mut stage = open(node(), Some("viewer"), NARROW);
    stage.keys("9");
    shows!("denied", stage);
    stage.keys("6");
    assert!(stage.text().contains("Requires the editor role"), "{}", stage.text());
    let mut stage = open(node(), None, NARROW);
    for key in "123456789".chars() {
        stage.keys(&key.to_string());
        assert!(stage.text().contains("no console role") || stage.text().contains("role"), "{}", stage.text());
    }
    assert!(stage.node.seen().iter().all(|seen| seen.path == "/cli/token"), "nothing is asked that would be refused");
}

#[test]
fn what_cannot_be_read_says_so_and_what_was_read_stays() {
    let node = node();
    let refusal = || Reply::refusal(403, "errors.auth.missing_role");
    node.always("/api/v1/signals", Reply::refusal(404, "errors.http.not_found"));
    node.always("/api/v1/cluster", refusal());
    let mut stage = open(node, Some("admin"), NARROW);
    assert!(stage.text().contains("Could not load: Signals"), "{}", stage.text());
    assert!(stage.text().contains("orders"), "the other panels stay");
    stage.keys("2");
    stage.node.always("/api/v1/topics", Reply::refusal(404, "errors.http.not_found"));
    stage.wait(10);
    shows!("stale", stage);
}

#[test]
fn an_empty_cluster_is_empty_and_not_broken() {
    let node = node();
    for (path, rows) in [("topics", "topics"), ("groups", "groups")] {
        let mut answer = example(&format!("/api/v1/{path}"));
        answer[rows] = json!([]);
        node.always(&format!("/api/v1/{path}"), Reply::json(200, &answer));
    }
    let mut stage = Stage::of(node, Some("admin"), NARROW);
    assert!(stage.text().contains("Loading") || stage.text().contains("…"), "{}", stage.text());
    for (key, said) in
        [("2", "No topics yet"), ("3", "No topics yet"), ("5", "No consumer groups"), ("6", "No topics yet")]
    {
        stage.keys(key);
        assert!(stage.text().contains(said), "{}", stage.text());
    }
}

#[test]
fn a_click_does_what_a_key_does() {
    let mut stage = console(WIDE);
    let place = |stage: &Stage| stage.console.nav.screen().place.clone();
    stage.click("2 Topics");
    assert_eq!(place(&stage), Place::Section(Section::Topics));
    stage.click("orders");
    assert_eq!(place(&stage), Place::Section(Section::Topics), "once selects");
    stage.click("orders");
    assert_eq!(place(&stage), Place::Topic("orders".to_owned()), "once more opens");
    stage.click("Segments  ");
    stage.click("esc back");
    stage.click("Sealed bytes  ");
    stage.click("Sealed bytes↑");
    let first = stage.text().lines().find(|line| line.contains("● active")).unwrap().to_owned();
    assert!(first.contains("orders"), "{first}");
    stage.click("Policies");
    assert_eq!(stage.console.nav.screen().view, 1);
    stage.click("? help");
    assert!(stage.console.nav.modal().is_some());
    stage.click("2 Topics");
    assert!(stage.console.nav.modal().is_some(), "a click beside what is open does nothing");
    stage.press([Key::Esc]);
    stage.click("0 Settings");
    stage.click("Dark");
    assert_eq!(stage.done.iter().filter(|effect| matches!(effect, Effect::Keep(_))).count(), 1);
    stage.click(": command");
    stage.keys("quit");
    stage.click("Quit");
    assert_eq!(stage.console.over, Some(End::Quit));
}

#[test]
fn a_click_before_the_next_frame_is_on_nothing() {
    let mut stage = console(NARROW);
    stage.send(Event::Resized);
    stage.send(Event::Click { column: 2, row: 22 });
    assert!(stage.console.nav.modal().is_none());
}

#[test]
fn everything_there_is_to_click_has_a_key() {
    let mut stage = console(WIDE);
    for section in Section::ALL {
        let key = stage.console.keymap.keys(Command::Go(section)).next().unwrap();
        stage.press([key]);
        let targets: Vec<_> = stage.console.hits.targets().map(|(_, target)| target).collect();
        assert!(targets.len() > 15);
        for target in targets {
            let keyed = |command| stage.console.can(command) && stage.console.keymap.keys(command).next().is_some();
            let has_key = match target {
                Target::Command(command) => keyed(command),
                Target::View(_) => keyed(Command::NextView),
                // the first is where the focus already is
                Target::Panel(0) | Target::Row { panel: 0, .. } => true,
                Target::Panel(_) | Target::Row { .. } => keyed(Command::NextPanel),
                Target::Column { .. } => stage.console.keymap.keys(Command::Sort).next().is_some(),
            };
            assert!(has_key, "{section:?} {target:?}");
        }
    }
}

#[test]
fn the_wheel_moves_the_list_under_the_pointer() {
    let mut stage = console(NARROW);
    stage.keys("8");
    let at = |stage: &mut Stage| stage.text().lines().position(|line| line.contains('▸')).unwrap();
    let before = at(&mut stage);
    stage.send(Event::Wheel { column: 10, row: 8, down: true });
    assert_eq!(at(&mut stage), before + 3);
    stage.send(Event::Wheel { column: 10, row: 8, down: false });
    stage.send(Event::Wheel { column: 10, row: 0, down: true });
    assert_eq!(at(&mut stage), before);
}

#[test]
fn a_choice_holds_at_once_and_is_kept_without_what_the_command_line_said() {
    let mut stage = console(NARROW);
    stage.console.prefs.set_named(Choice::Color, "none");
    stage.keys("0");
    stage.press([Key::Right, Key::Tab, Key::Tab, Key::Tab, Key::Right, Key::Right]);
    let mut kept = Prefs::default();
    assert!(kept.set_named(Choice::Theme, "light") && kept.set_named(Choice::Glyphs, "ascii"));
    let last = stage.done.iter().rev().find(|effect| matches!(effect, Effect::Keep(_)));
    assert_eq!(last, Some(&Effect::Keep(kept)));
    assert_eq!(stage.done.last(), Some(&Effect::Look { colored: false, clicks: true }));
    shows!("ascii", stage);
    // a language is named in itself
    let shown = stage.text().replace("Português", "");
    assert!(shown.is_ascii(), "{shown}");
    stage.keys(":portu");
    stage.press([Key::Esc]);
    stage.press([Key::Tab, Key::Tab, Key::Left]);
    assert!(stage.text().contains("Aparência"), "{}", stage.text());
}

#[test]
fn it_says_what_came_of_what_was_done_outside() {
    use crate::app::NotSaved;

    let mut stage = console(NARROW);
    let path = || std::path::PathBuf::from("orders.json");
    for (result, said) in [
        (Ok(()), "Saved to orders.json"),
        (Err(NotSaved::Exists), "orders.json already exists"),
        (Err(NotSaved::Failed("disk full".to_owned())), "disk full"),
        (Err(NotSaved::NotRead(malachi_client::failure::Failure::TooLong(9))), "Could not save orders.json"),
    ] {
        stage.hear(Message::Saved(path(), result));
        assert!(stage.text().contains(said), "{}", stage.text());
    }
    stage.wait(9);
    assert!(!stage.text().contains("orders.json"));
    stage.hear(Message::NotKept("read only".to_owned()));
    assert!(stage.text().contains("read only"));
    stage.keys("p");
    stage.keys("p");
    let pauses: Vec<_> = stage.done.iter().filter(|effect| matches!(effect, Effect::Pause(_))).collect();
    assert_eq!(pauses, [&Effect::Pause(true), &Effect::Pause(false)]);
    stage.hear(Message::Over(None));
    assert!(stage.console.is_over());
    assert_eq!(stage.console.over, Some(End::Session(None)));
}

#[test]
fn control_c_leaves_from_anywhere() {
    for way in ["", ":", "?", "/", "6\t\t", "2/abc"] {
        let mut stage = console(NARROW);
        stage.keys("2");
        for key in way.chars() {
            stage.press([if key == '\t' { Key::Tab } else { Key::Char(key) }]);
        }
        stage.press([Key::Ctrl('c')]);
        assert_eq!(stage.console.over, Some(End::Quit), "{way:?}");
    }
}

#[test]
fn nothing_the_node_says_reaches_the_terminal_as_it_came() {
    let node = node();
    let mut topics = example("/api/v1/topics");
    topics["topics"][0]["name"] = "a\u{1b}]0;title\u{7}\u{202e}b\u{9b}31m".into();
    node.always("/api/v1/topics", Reply::json(200, &topics));
    let mut stage = open(node, Some("admin"), WIDE);
    stage.keys("2");
    let shown = stage.text();
    assert!(shown.contains("]0;title"), "{shown}");
    assert!(shown.chars().all(|char| char == '\n' || !(char.is_control() || char == '\u{202e}')), "{shown:?}");
}

/// Answers `path` with its example after `change`.
fn with(node: &FakeNode, path: &str, change: impl FnOnce(&mut Value)) {
    let mut answer = example(path);
    change(&mut answer);
    let path = path.replace("{topic}", "orders").replace("{group}", "billing");
    node.always(&path, Reply::json(200, &answer));
}

#[test]
fn a_session_says_that_a_terminal_opened_it() {
    let mut stage = console(NARROW);
    stage.keys("9]]");
    let text = stage.text();
    assert!(text.contains("Opened by") && text.contains(" terminal "), "{text}");
}

/// The live view of a cluster without a topic.
fn no_topics() -> Value {
    json!({ "system": { "run_queue": 0, "process_count": 1 }, "topics": [], "available": true, "serving": null })
}

/// The words of the catalogue as they show in a narrow panel: as much of them as is sure to be on one line.
fn says(shown: &str, key: &str) -> bool {
    let words = Catalog::of(Locale::EnUs).text(key);
    shown.contains(words.get(..30).unwrap_or(words).trim_end())
}

#[test]
fn every_list_with_nothing_in_it_says_what_is_not_there() {
    let node = node();
    let lists = ["flags", "ring/vnodes", "topics", "policies", "sessions", "users", "lockouts", "producers", "signals"];
    for path in lists {
        with(&node, &format!("/api/v1/{path}"), |answer| {
            for (_, value) in answer.as_object_mut().unwrap() {
                if value.is_array() {
                    *value = json!([]);
                }
            }
        });
    }
    let mut stage = open(node, Some("admin"), WIDE);
    stage.told(no_topics());
    assert!(says(&stage.text(), "topics.empty"), "{}", stage.text());
    for (keys, key) in [
        ("2", "topics.empty"),
        ("]", "policies.empty"),
        ("7]]", "cluster.no_flags"),
        ("]]", "producer.none"),
        ("9]", "access.no_grants"),
        ("]", "access.no_sessions"),
        ("]", "access.no_lockouts"),
    ] {
        stage.keys(keys);
        stage.wait(1);
        assert!(says(&stage.text(), key), "{key}\n{}", stage.text());
    }
}

#[test]
fn what_was_open_and_is_no_more_says_so() {
    let mut stage = console(WIDE);
    for (keys, path, list, key) in [
        ("4torders\n", "/api/v1/topics/{topic}/segments", "segments", "segment.gone"),
        ("7]]]]", "/api/v1/producers", "streams", "producer.gone"),
        ("2G", "/api/v1/topics", "topics", "topic.gone"),
    ] {
        stage.keys(keys);
        stage.press([Key::Enter]);
        with(&stage.node, path, |answer| {
            answer[list] = json!([]);
            answer["complete"] = true.into();
        });
        if list == "topics" {
            stage.told(no_topics());
        }
        stage.keys("r");
        stage.wait(1);
        assert!(says(&stage.text(), key), "{key}\n{}", stage.text());
        stage.press([Key::Esc]);
    }
}

#[test]
fn a_group_says_how_far_behind_it_is_and_what_it_cannot_say() {
    let of = |change: &dyn Fn(&mut Value)| {
        let node = node();
        with(&node, "/api/v1/groups/{group}", change);
        let mut stage = open(node, Some("viewer"), WIDE);
        stage.keys("5");
        stage.wait(1);
        let list = stage.text();
        stage.press([Key::Enter]);
        (list, stage.text())
    };
    let (list, _) = of(&|group| {
        let known = group["positions"][0].clone();
        group["positions"][1] = known;
        group["positions"][1]["behind"]["records"] = json!({ "count": 1_500, "estimate": true });
    });
    assert!(list.contains("reserved ~1,620 behind"), "{list}");
    let (list, detail) = of(&|group| {
        group["positions"] = json!([]);
        group["members"] = json!([]);
    });
    assert!(says(&list, "group.no_position"), "{list}");
    assert!(says(&detail, "group.no_members") && says(&detail, "group.no_position_hint"), "{detail}");
}

#[test]
fn an_answer_says_all_it_does_not_speak_for() {
    let node = node();
    with(&node, "/api/v1/groups", |answer| {
        answer["unanswered_coordinators"] = 2.into();
        answer["stale"] = true.into();
        answer["complete"] = false.into();
    });
    let mut stage = open(node, Some("viewer"), WIDE);
    stage.keys("5");
    let shown = stage.text();
    assert!(says(&shown, "coverage.stale") && says(&shown, "coverage.incomplete"), "{shown}");
    assert!(shown.contains("2 group coordinators did not answer"), "{shown}");
}

#[test]
fn a_long_list_is_read_a_page_at_a_time() {
    let node = node();
    with(&node, "/api/v1/topics", |answer| {
        answer["total"]["count"] = 2500.into();
        answer["next_page_token"] = "page-2".into();
    });
    let mut stage = open(node, Some("viewer"), WIDE);
    stage.keys("2");
    assert!(stage.text().contains("2,500"), "{}", stage.text());
    let before = stage.node.seen_at("/api/v1/topics").len();
    stage.keys("m");
    let asked = stage.node.seen_at("/api/v1/topics");
    assert_eq!(asked.len(), before + 2);
    assert!(asked.last().unwrap().query.contains("page_token=page-2"));
}

#[test]
fn a_signal_opens_where_it_is_dealt_with() {
    let node = node();
    let opens = [
        ("open_topics", Section::Topics, 0),
        ("open_policies", Section::Topics, 1),
        ("open_consumers", Section::Consumers, 0),
        ("open_ranges", Section::Ranges, 0),
        ("open_segments", Section::Segments, 0),
        ("open_cluster", Section::Cluster, 0),
        ("finish_upgrade", Section::Cluster, 2),
    ];
    with(&node, "/api/v1/signals", |answer| {
        for (at, (action, ..)) in opens.iter().enumerate() {
            answer["signals"][at]["state"] = "firing".into();
            answer["signals"][at]["severity"] = "error".into();
            // what this program does not know, or cannot do, is passed over
            answer["signals"][at]["actions"] = json!(["read_logs", "ask_somebody", action]);
        }
        answer["signals"].as_array_mut().unwrap().truncate(opens.len());
    });
    let mut stage = open(node, Some("viewer"), NARROW);
    for (at, (action, section, view)) in opens.into_iter().enumerate() {
        stage.keys("8g");
        stage.press(std::iter::repeat_n(Key::Down, at));
        stage.press([Key::Enter]);
        let screen = stage.console.nav.screen();
        assert_eq!((&screen.place, screen.view), (&Place::Section(section), view), "{action}");
    }
}

#[test]
fn the_palette_runs_commands_and_goes_to_what_it_names() {
    let mut stage = console(NARROW);
    let run = |stage: &mut Stage, typed: &str| {
        stage.keys(":");
        stage.keys(typed);
        stage.press([Key::Up, Key::Down, Key::Up, Key::Enter]);
    };
    for (command, choice) in [
        (Command::Theme, Choice::Theme),
        (Command::Color, Choice::Color),
        (Command::Glyphs, Choice::Glyphs),
        (Command::Mouse, Choice::Mouse),
    ] {
        let before = stage.console.prefs.at(choice);
        run(&mut stage, Catalog::of(Locale::EnUs).text(command.label()));
        assert_ne!(stage.console.prefs.at(choice), before, "{command:?}");
        let after = choice.options()[stage.console.prefs.at(choice)];
        let said = crate::screens::chosen_option(Catalog::of(Locale::EnUs), choice, after);
        assert!(stage.text().contains(&*said), "{}", stage.text());
    }
    run(&mut stage, "payments");
    assert_eq!(stage.console.nav.screen().place, Place::Topic("payments".to_owned()));
    run(&mut stage, "billing");
    assert!(stage.text().contains("5 Consumers"), "{}", stage.text());
    // what matches nothing runs nothing
    run(&mut stage, "zzzz");
    stage.press([Key::Esc, Key::Esc]);
    assert!(!stage.console.is_over());
}

#[test]
fn a_filter_is_cleared_by_going_back() {
    let mut stage = console(NARROW);
    stage.keys("2/pay");
    stage.press([Key::Enter]);
    assert!(!stage.text().contains("audit"));
    stage.press([Key::Esc]);
    assert!(stage.text().contains("audit"));
    stage.keys("/pay");
    stage.press([Key::Esc]);
    assert!(stage.text().contains("audit"));
}

/// The live view of a node that fails the checks `failing`.
fn failing(failing: &[&str]) -> Value {
    let mut snapshot = crate::stage::fake_node::snapshot();
    snapshot["serving"] = crate::stage::fake_node::serving(failing);
    snapshot
}

#[test]
fn an_open_stream_is_live_only_while_the_node_takes_reads_and_writes() {
    let mut stage = console(NARROW);
    let header = |stage: &mut Stage| stage.text().lines().next().unwrap().to_owned();
    let mut unknown = crate::stage::fake_node::snapshot();
    unknown["serving"] = Value::Null;
    stage.told(unknown);
    assert!(header(&mut stage).contains("◌ connecting"), "{}", header(&mut stage));

    stage.told(failing(&["control_plane", "replica_floor"]));
    assert!(header(&mut stage).contains("✗ down"), "{}", header(&mut stage));
    shows!("down", stage);
    for check in ["broker", "metadata_read", "control_plane", "replica_floor", "active_segments"] {
        stage.told(failing(&[check]));
        let reads =
            if ["broker", "metadata_read"].contains(&check) { "Down, reads and writes: " } else { "Down, writes: " };
        let why = format!("{reads}{}", Catalog::of(Locale::EnUs).text(&format!("live.check.{check}")));
        assert!(stage.text().contains(&why), "{why}\n{}", stage.text());
        for locale in [Locale::EnUs, Locale::PtBr] {
            let whole =
                Catalog::of(locale).text(if reads.contains("reads") { "live.down_both" } else { "live.down_writes" });
            let whole = whole.replace("%{reason}", Catalog::of(locale).text(&format!("live.check.{check}")));
            assert!(whole.chars().count() <= 78, "does not fit in a narrow terminal: {whole}");
        }
    }
    // a filter being typed keeps its line
    stage.keys("2/pay");
    assert!(!stage.text().contains("Down, "), "{}", stage.text());
    stage.press([Key::Esc]);

    stage.live();
    assert!(header(&mut stage).contains("● live"), "{}", header(&mut stage));
    assert!(!stage.text().contains("Down, "), "{}", stage.text());
}

#[test]
fn only_the_shape_of_a_node_that_serves_moves_and_on_the_second() {
    use malachi_client::live::{Change, Status};
    use ratatui::style::Modifier;

    // what is dim in the header, second by second
    let beats = |stage: &mut Stage| -> Vec<String> {
        let mut dim = || {
            stage.wait(1);
            let buffer = stage.terminal.backend().buffer();
            let cells = (0..buffer.area.width).map(|x| &buffer[(x, 0)]);
            cells.filter(|cell| cell.modifier.contains(Modifier::DIM)).map(|cell| cell.symbol().to_owned()).collect()
        };
        vec![dim(), dim(), dim()]
    };
    let mut stage = console(NARROW);
    stage.live();
    let mut seen = beats(&mut stage);
    assert_eq!(seen[0], seen[2]);
    seen.sort();
    seen.dedup();
    assert_eq!(seen, ["", "●"]);

    stage.told(failing(&["broker"]));
    assert_eq!(beats(&mut stage), ["", "", ""]);
    for status in [Status::Paused, Status::Reconnecting, Status::Connecting, Status::Disconnected] {
        stage.live();
        stage.hear(Message::Live(Change::Status(status)));
        assert_eq!(beats(&mut stage), ["", "", ""], "{status:?}");
    }
}

#[test]
fn the_header_says_how_the_live_view_is() {
    use malachi_client::live::{Change, Status};

    let mut stage = console(NARROW);
    for (status, word) in [
        (Status::Connecting, "live.connecting"),
        (Status::Reconnecting, "live.reconnecting"),
        (Status::Paused, "live.paused"),
        (Status::Disconnected, "live.disconnected"),
    ] {
        stage.hear(Message::Live(Change::Status(status)));
        let word = Catalog::of(Locale::EnUs).text(word).to_lowercase();
        assert!(stage.text().lines().next().unwrap().contains(&word), "{word}");
    }
    stage.wait(300);
    stage.keys("0");
    stage.console.say_unreadable();
    assert!(says(&stage.text(), "tui.settings.unreadable"), "{}", stage.text());
    assert_eq!(stage.console.choices(), (Prefs::default(), Prefs::default()));
}

#[test]
fn a_search_that_fails_or_finds_nothing_says_which() {
    let mut stage = console(NARROW);
    let ending = |reason: &str| {
        json!({ "matching": 0, "scanned": 10, "consumed_bytes": 9, "elapsed_ms": 1, "next": "n", "reason": reason,
                "approximate": false })
    };
    stage.node.next(
        "/api/v1/records",
        [
            Reply::refusal(400, "errors.http.bad_request"),
            Reply::events(&[("e.1", "done", ending("exhausted"))]),
            Reply::events(&[
                (
                    "e.1",
                    "gap",
                    json!({ "range": 3, "from": "a", "to": null, "dropped": null, "exact": false, "reason": "moved" }),
                ),
                ("e.2", "done", ending("bytes")),
            ]),
        ],
    );
    stage.keys("6");
    stage.press([Key::Enter]);
    assert!(stage.text().contains("Stopped by an error"), "{}", stage.text());
    stage.press([Key::Enter]);
    assert!(says(&stage.text(), "records.none"), "{}", stage.text());
    stage.press([Key::Enter]);
    assert!(stage.text().contains("Records missing from range 3, moved"), "{}", stage.text());
}

#[test]
fn a_value_that_is_not_text_shows_as_bytes() {
    let mut stage = console(NARROW);
    stage.keys("6");
    stage.press([Key::Enter, Key::BackTab, Key::Char('G'), Key::Up, Key::Enter]);
    let shown = stage.text();
    assert!(says(&shown, "record.no_key") && shown.contains("00 9f 92 96"), "{shown}");
    stage.keys("w");
    assert!(stage.text().contains("audit-4-1a00.bin"), "{}", stage.text());
    // a name can be corrected and pasted into
    stage.press([Key::Backspace; 3]);
    stage.send(Event::Paste("dat".to_owned()));
    assert!(stage.text().contains("audit-4-1a00.dat"), "{}", stage.text());
}

/// What the last key sent to the clipboard, if it did, and what was said of it.
fn copies(stage: &mut Stage) -> (Option<String>, String) {
    stage.done.clear();
    stage.keys("y");
    let sent = stage.done.iter().find_map(|effect| match effect {
        Effect::Copy(copied) => Some(copied.text().to_owned()),
        _ => None,
    });
    (sent, stage.text().lines().last().unwrap().trim().to_owned())
}

#[test]
fn what_is_in_focus_of_a_record_is_copied_whole_in_the_form_shown() {
    let mut stage = console(NARROW);
    stage.keys("6");
    stage.press([Key::Enter]);
    assert_eq!(copies(&mut stage).0, None, "a list has nothing in focus to copy");
    stage.press([Key::BackTab, Key::Enter]);
    let (sent, said) = copies(&mut stage);
    assert_eq!(sent.as_deref(), Some("order-10"));
    assert!(said.contains("Sent the key to the terminal's clipboard, 8 B. A terminal may ignore it."), "{said}");
    stage.press([Key::Tab]);
    let (sent, said) = copies(&mut stage);
    assert_eq!(sent.as_deref(), Some("{\n  \"id\": 10,\n  \"total\": 99.90,\n  \"currency\": \"BRL\"\n}"));
    assert!(said.ends_with("Not there? w saves it."), "{said}");
    stage.keys("]");
    assert_eq!(copies(&mut stage).0.as_deref(), Some("{\"id\":10,\"total\":99.90,\"currency\":\"BRL\"}"));
    stage.press([Key::Tab]);
    let (sent, said) = copies(&mut stage);
    assert_eq!(sent.as_deref(), Some("4bf92f35"));
    assert!(said.contains("Sent the header"), "{said}");

    // what a terminal would obey is copied as it is, and shown as it never is
    stage.press([Key::Esc, Key::Down, Key::Enter, Key::Tab]);
    assert_eq!(copies(&mut stage).0.as_deref(), Some("\u{1b}[31mnot red\u{7}"));
}

#[test]
fn what_is_too_large_or_is_not_there_is_not_copied() {
    let text = |data: &str| json!({ "encoding": "utf8", "data": data });
    let mut large = record(3, "3.7fB9", &text(&"k".repeat(75_000)), &text(&"v".repeat(74_994)));
    large["headers"][0]["value"]["data"] = "".into();
    let node = node();
    let ending = found("exhausted").pop().unwrap();
    let data = ("e.2", "data", json!({ "records": [large] }));
    node.always("/api/v1/records", Reply::events(&[data, ending]));
    let mut stage = open(node, Some("admin"), NARROW);
    stage.keys("6");
    stage.press([Key::Enter, Key::BackTab, Key::Enter]);
    let (sent, said) = copies(&mut stage);
    assert_eq!(sent, None);
    assert!(said.contains("The key is too large to copy, 75 KB."), "{said}");
    stage.press([Key::Tab]);
    assert_eq!(copies(&mut stage).0.map(|sent| sent.len()), Some(74_994));
    // the same bytes take more room as a dump
    stage.keys("]");
    let (sent, said) = copies(&mut stage);
    assert_eq!(sent, None);
    assert!(said.contains("The value is too large to copy") && said.contains("w saves it"), "{said}");
    stage.press([Key::Tab]);
    assert_eq!(copies(&mut stage).0, None, "an empty header would only clear the clipboard");
    assert!(!stage.console.can(Command::Copy));
}

#[test]
fn a_time_is_read_where_the_operator_says_it_is() {
    let mut stage = console(NARROW);
    stage.keys("6");
    stage.press([Key::Right, Key::Right, Key::Tab]);
    stage.keys("2026-12-28 12:00");
    stage.press([Key::Enter]);
    let query = &stage.node.seen_at("/api/v1/records")[0].query;
    assert!(query.contains("seek=timestamp") && query.contains("at=2026-12-28T12%3A00%3A00Z"), "{query}");
    assert!(stage.text().contains("From, in UTC"), "{}", stage.text());

    let mut stage = console(WIDE);
    stage.console.around.zone = malachi_client::format::Zone::named("America/Sao_Paulo").unwrap();
    stage.keys("6");
    stage.press([Key::Right, Key::Right, Key::Tab]);
    stage.keys("2026-12-28 12:00");
    stage.press([Key::Enter]);
    let query = &stage.node.seen_at("/api/v1/records")[0].query;
    assert!(query.contains("at=2026-12-28T15%3A00%3A00Z"), "{query}");
    let shown = stage.text();
    assert!(shown.contains("From, in America/Sao_Paulo") && shown.contains("-03:00"), "{shown}");
    stage.keys("\u{1b}0");
    stage.press([Key::Esc]);
    stage.keys("0");
    assert!(stage.text().contains("America/Sao_Paulo"), "{}", stage.text());
}

/// The live view with one more topic, called `name`.
fn and_topic(name: &str) -> Value {
    let mut snapshot = crate::stage::fake_node::snapshot();
    let mut topic = snapshot["topics"][0].clone();
    topic["name"] = name.into();
    snapshot["topics"].as_array_mut().unwrap().push(topic);
    snapshot
}

#[test]
fn a_topic_that_comes_to_be_the_first_is_not_taken_for_the_one_shown() {
    let mut stage = console(NARROW);
    stage.keys("6");
    let shown = stage.text().lines().find(|line| line.contains("Topic ")).unwrap().to_owned();
    stage.press([Key::Enter, Key::BackTab]);
    stage.told(and_topic("a-new-one"));
    assert!(stage.text().contains(shown.trim()), "{}", stage.text());
    stage.keys("w");
    stage.press([Key::Enter]);
    let Some(Effect::Save { topic, .. }) = stage.done.last() else { panic!("nothing is saved") };
    assert!(shown.contains(topic.as_str()), "{topic} is not of {shown}");
    // and so in the two other sections about one topic
    stage.keys("3");
    assert!(stage.text().contains(shown.trim()), "{}", stage.text());
}

#[test]
fn what_arrives_does_not_change_what_a_click_or_a_choice_is_on() {
    let mut stage = console(NARROW);
    stage.keys("2");
    let (column, row) = stage.place_of("orders");
    stage.click("orders");
    stage.told(and_topic("a-new-one"));
    // the frame on the screen is still the one from before, whatever the clock says
    stage.send(Event::Tick);
    stage.send(Event::Click { column, row });
    assert_eq!(stage.console.nav.screen().place, Place::Topic("orders".to_owned()));

    let payments = Place::Topic("payments".to_owned());
    stage.keys(":pay");
    stage.told(and_topic("pay"));
    stage.press([Key::Enter]);
    assert_eq!(stage.console.nav.screen().place, payments);

    stage.keys("2:pay");
    let (column, row) = stage.place_of("payments");
    stage.told(and_topic("a-new-pay"));
    stage.send(Event::Click { column, row });
    assert_eq!(stage.console.nav.screen().place, payments);
}

#[test]
fn enter_does_nothing_when_what_it_is_on_went_away() {
    let mut stage = console(NARROW);
    let topic = |stage: &mut Stage| stage.text().lines().find(|line| line.contains("Topic ")).unwrap().to_owned();
    stage.keys("6");
    let shown = topic(&mut stage);
    stage.keys("t");
    let last = stage.console.offered.len() - 1;
    stage.press(vec![Key::Down; last]);
    let Some(crate::overlay::Does::About(gone)) = stage.console.offered.last().cloned() else {
        panic!("no topic is offered")
    };
    let mut without = crate::stage::fake_node::snapshot();
    without["topics"].as_array_mut().unwrap().retain(|topic| topic["name"] != gone.as_str());
    stage.told(without);
    let before = stage.done.len();
    stage.send(Event::Key(Key::Enter));
    assert!(stage.console.nav.modal().is_some(), "the list stays, to choose again");
    assert_eq!(stage.done.len(), before);
    // what is drawn now is what the next one is on, whatever arrives before it
    stage.draw();
    stage.told(and_topic("a-new-one"));
    stage.press([Key::Enter]);
    assert!(stage.console.nav.modal().is_none());
    assert_eq!(topic(&mut stage), shown);
}

#[test]
fn enter_is_on_what_is_marked_after_what_was_chosen_went_away() {
    let mut stage = console(NARROW);
    stage.keys("6t");
    let offered = stage.console.offered.clone();
    stage.press(vec![Key::Down; offered.len() - 1]);
    let [crate::overlay::Does::About(first), .., crate::overlay::Does::About(gone)] = offered.as_slice() else {
        panic!("two topics are offered")
    };
    let mut without = crate::stage::fake_node::snapshot();
    without["topics"].as_array_mut().unwrap().retain(|topic| topic["name"] != gone.as_str());
    stage.told(without);
    stage.draw();
    stage.press([Key::Enter]);
    assert!(stage.console.nav.modal().is_none());
    let text = stage.text();
    assert!(text.lines().any(|line| line.contains("Topic ") && line.contains(first.as_str())), "{text}");
}

#[test]
fn the_arrows_and_the_wheel_move_the_choice_in_the_palette() {
    let mut stage = console(NARROW);
    let wheel = |down| Event::Wheel { column: 0, row: 0, down };
    let mut goes_to = |moves: Vec<Event<Message>>| {
        stage.keys(":");
        for event in moves {
            stage.send(event);
            stage.draw();
        }
        stage.press([Key::Enter]);
        stage.console.nav.screen().place.clone()
    };
    let key = Event::Key;
    assert_eq!(goes_to(vec![key(Key::Down), key(Key::Tab)]), Place::Section(Section::Ranges));
    assert_eq!(goes_to(vec![key(Key::Down), key(Key::Down), key(Key::Up)]), Place::Section(Section::Topics));
    assert_eq!(goes_to(vec![wheel(true)]), Place::Section(Section::Segments));
    assert_eq!(goes_to(vec![wheel(true), wheel(false), key(Key::Down)]), Place::Section(Section::Topics));
}

#[test]
fn what_is_pasted_goes_only_to_a_field_that_shows() {
    let mut stage = console(NARROW);
    stage.keys("0");
    stage.press([Key::Tab, Key::Tab]);
    stage.send(Event::Paste("pasted".to_owned()));
    stage.keys("6");
    assert!(!stage.text().contains("pasted"), "{}", stage.text());
    stage.press([Key::Tab, Key::Tab]);
    stage.send(Event::Paste("pasted".to_owned()));
    assert!(stage.text().contains("pasted"), "{}", stage.text());
}

#[test]
fn a_search_stops_when_it_is_told_to_or_left_and_nothing_of_it_comes_after() {
    use malachi_client::scan::Change;

    let begin = |stage: &mut Stage| {
        let effects = stage.only(Event::Key(Key::Enter));
        let run = effects.iter().find_map(|effect| match effect {
            Effect::Scan { run, .. } => Some(*run),
            _ => None,
        });
        run.expect("a search")
    };
    let stops = |stage: &Stage| stage.done.iter().filter(|effect| **effect == Effect::StopScan).count();
    let mut stage = console(NARROW);
    stage.keys("6");
    let first = begin(&mut stage);
    stage.keys("x");
    assert_eq!(stops(&stage), 1);
    let second = begin(&mut stage);
    assert_ne!(first, second);
    let records = json!({ "records": [record(0, "0.1", &Value::Null, &Value::Null)] });
    let found = || {
        let event = malachi_client::wire::Event::parse("data", &records.to_string()).unwrap().unwrap();
        Change::Event(Some("e.1".to_owned()), event)
    };
    stage.hear(Message::Scan { run: first, change: found() });
    assert_eq!(stage.console.records.scan.rows.len(), 0);
    stage.hear(Message::Scan { run: second, change: found() });
    assert_eq!(stage.console.records.scan.rows.len(), 1);
    stage.keys("2");
    assert_eq!(stops(&stage), 2);
}

fn event() -> impl Strategy<Value = Event<Message>> {
    let special = prop::sample::select(vec![
        Key::Enter,
        Key::Esc,
        Key::Tab,
        Key::BackTab,
        Key::Up,
        Key::Down,
        Key::Left,
        Key::Right,
        Key::PageUp,
        Key::PageDown,
        Key::Home,
        Key::End,
        Key::Backspace,
        Key::Delete,
    ]);
    let typed = prop::sample::select("1234567890/rp[]jkgGsSmtxyw:? aé".chars().collect::<Vec<_>>());
    prop_oneof![
        6 => typed.prop_map(|key| Event::Key(Key::Char(key))),
        5 => special.prop_map(Event::Key),
        3 => (0_u16..170, 0_u16..50).prop_map(|(column, row)| Event::Click { column, row }),
        2 => (0_u16..170, 0_u16..50, any::<bool>()).prop_map(|(column, row, down)| Event::Wheel { column, row, down }),
        1 => ".{0,8}".prop_map(Event::Paste),
        1 => Just(()).prop_map(|()| Event::Resized),
        2 => Just(()).prop_map(|()| Event::Tick),
    ]
}

proptest! {
    #![proptest_config(ProptestConfig { cases: 24, failure_persistence: None, ..ProptestConfig::default() })]

    #[test]
    fn no_order_of_events_breaks_it(
        size in (1_u16..170, 1_u16..50),
        events in prop::collection::vec(event(), 1..60),
    ) {
        let mut stage = console(size);
        for event in events {
            stage.send(event);
            stage.draw();
            if stage.console.is_over() {
                break;
            }
        }
    }
}
