//! The program itself in a terminal: what it writes there, what it leaves behind, and what it asks a node for.
#![allow(
    clippy::expect_used,
    clippy::indexing_slicing,
    clippy::panic,
    clippy::unwrap_used,
    reason = "a test that meets the unexpected stops there"
)]

use std::io::{Read as _, Write as _};
use std::path::{Path, PathBuf};
use std::process::{Command, Output, Stdio};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::{Duration, Instant};

use portable_pty::{Child, CommandBuilder, MasterPty, PtySize, native_pty_system};

#[path = "../../../testing/fake_node.rs"]
#[allow(dead_code, unreachable_pub, reason = "each test crate uses the part it needs")]
mod fake_node;

use fake_node::{FakeNode, Reply, TOKEN, changes, examples, snapshot};

const PROGRAM: &str = env!("CARGO_BIN_EXE_malachi-tui");
const CODE: &str = "Zm9vYmFyYmF6cXV4-a-code";
const ESC: &str = "\x1b";
/// A terminal with 256 colours on a dark background.
const ANSWERS: &str = "\x1b]11;rgb:1010/1010/1010\x1b\\\x1b]4;255;rgb:eeee/eeee/eeee\x1b\\\x1b[?62;4c";

static STARTING: Mutex<()> = Mutex::new(());

/// What the terminal has on its screen, and everything it was ever sent.
struct Shown {
    screen: vt100::Parser,
    raw: Vec<u8>,
}

struct Tty {
    child: Box<dyn Child + Send + Sync>,
    master: Box<dyn MasterPty + Send>,
    keys: Box<dyn std::io::Write + Send>,
    shown: Arc<Mutex<Shown>>,
    home: PathBuf,
    /// How the terminal treats keys and lines, before the program has it.
    settings: String,
}

/// How the terminal treats keys and lines: whether it echoes, waits for enter, and makes a signal of control and C.
fn settings(terminal: &dyn MasterPty) -> String {
    let all = terminal.get_termios().expect("the settings of the terminal");
    // the keys that mean something, of which Linux has 19: what is past them in the array was never written
    let keys = &all.control_chars[..19];
    format!("{:?} {:?} {:?} {:?} {keys:?}", all.input_flags, all.output_flags, all.control_flags, all.local_flags)
}

/// A home of its own for each run, so that none finds what another kept.
fn new_home() -> PathBuf {
    static NEXT: AtomicUsize = AtomicUsize::new(0);
    let name = format!("malachi-tui-home-{}-{}", std::process::id(), NEXT.fetch_add(1, Ordering::Relaxed));
    let home = std::env::temp_dir().join(name);
    std::fs::create_dir_all(&home).unwrap();
    home
}

impl Tty {
    fn open(arguments: &[&str], environment: &[(&str, &str)]) -> Self {
        Self::at(new_home(), arguments, environment)
    }

    fn at(home: PathBuf, arguments: &[&str], environment: &[(&str, &str)]) -> Self {
        Self::start(home, "", arguments, environment)
    }

    /// In a terminal that answers what it is asked with `answers`.
    fn answering(answers: &str, arguments: &[&str], environment: &[(&str, &str)]) -> Self {
        Self::start(new_home(), answers, arguments, environment)
    }

    fn start(home: PathBuf, answers: &str, arguments: &[&str], environment: &[(&str, &str)]) -> Self {
        let size = PtySize { rows: 24, cols: 80, pixel_width: 0, pixel_height: 0 };
        let pair = native_pty_system().openpty(size).unwrap();
        // To build a command and to start it both ask getpwuid for the shell, which answers in memory that every thread
        // shares: two tests at once would take the whole process down.
        let one_at_a_time = STARTING.lock().unwrap_or_else(PoisonError::into_inner);
        let mut command = CommandBuilder::new(PROGRAM);
        command.args(arguments);
        command.env_clear();
        command.env("TERM", "xterm-256color");
        command.env("HOME", &home);
        // where the coverage of the program is written, when it is measured
        if let Some(profile) = std::env::var_os("LLVM_PROFILE_FILE") {
            command.env("LLVM_PROFILE_FILE", profile);
        }
        for (name, value) in environment {
            command.env(name, value);
        }
        let settings = settings(&*pair.master);
        let child = pair.slave.spawn_command(command).unwrap();
        drop(one_at_a_time);
        drop(pair.slave);
        let shown = Arc::new(Mutex::new(Shown { screen: vt100::Parser::new(24, 80, 0), raw: Vec::new() }));
        let (mut from, mut keys) = (pair.master.try_clone_reader().unwrap(), pair.master.take_writer().unwrap());
        keys.write_all(answers.as_bytes()).unwrap();
        let writes = Arc::clone(&shown);
        std::thread::spawn(move || {
            let mut part = [0; 4096];
            while let Ok(count @ 1..) = from.read(&mut part) {
                let mut shown = writes.lock().unwrap_or_else(PoisonError::into_inner);
                shown.screen.process(&part[..count]);
                shown.raw.extend_from_slice(&part[..count]);
            }
        });
        Self { child, master: pair.master, keys, shown, home, settings }
    }

    /// The program signed in to `node`, with the first section on the screen.
    fn signed_in(node: &FakeNode, arguments: &[&str], environment: &[(&str, &str)]) -> Self {
        let origin = node.origin();
        let mut all = vec![origin.as_str()];
        all.extend(arguments);
        let mut tty = Self::open(&all, environment);
        tty.sign_in();
        tty.wait_for("1 Overview");
        tty
    }

    fn sign_in(&mut self) {
        self.wait_for("/authorize-cli?challenge=");
        self.keys(CODE);
        self.wait_for("******");
        self.keys("\r");
    }

    fn text(&self) -> String {
        self.shown.lock().unwrap_or_else(PoisonError::into_inner).screen.screen().contents()
    }

    /// Everything the terminal was sent.
    fn raw(&self) -> String {
        String::from_utf8(self.shown.lock().unwrap_or_else(PoisonError::into_inner).raw.clone()).unwrap()
    }

    fn keys(&mut self, keys: &str) {
        self.keys.write_all(keys.as_bytes()).unwrap();
        self.keys.flush().unwrap();
    }

    fn wait_until(&self, what: &str, done: impl Fn(&Self) -> bool) {
        let started = Instant::now();
        while !done(self) {
            assert!(started.elapsed() < Duration::from_secs(20), "never happened: {what}\n{}", self.text());
            std::thread::sleep(Duration::from_millis(10));
        }
    }

    /// Waits for `text` on the screen. A star is any one character.
    fn wait_for(&self, text: &str) {
        self.wait_until(text, |tty| has(&tty.text(), text));
    }

    fn resize(&self, cols: u16, rows: u16) {
        self.shown.lock().unwrap_or_else(PoisonError::into_inner).screen.screen_mut().set_size(rows, cols);
        self.master.resize(PtySize { rows, cols, pixel_width: 0, pixel_height: 0 }).unwrap();
    }

    /// Clicks on the first place that says `text`, as the terminal reports it.
    fn click(&mut self, text: &str) {
        self.wait_for(text);
        let shown = self.text();
        let (row, line) = shown.lines().enumerate().find(|(_, line)| line.contains(text)).unwrap();
        let column = line[..line.find(text).unwrap()].chars().count();
        self.keys(&format!("{ESC}[<0;{0};{1}M{ESC}[<0;{0};{1}m", column + 1, row + 1));
    }

    fn signal(&self, name: &str) {
        let id = self.child.process_id().unwrap().to_string();
        assert!(Command::new("kill").args(["-s", name, &id]).status().unwrap().success());
    }

    /// Waits for the program to end, and answers whether it ended well and everything it wrote. However it ends, the
    /// terminal treats keys as before.
    fn end(mut self) -> (bool, String) {
        let started = Instant::now();
        let status = loop {
            if let Some(status) = self.child.try_wait().unwrap() {
                break status;
            }
            assert!(started.elapsed() < Duration::from_secs(20), "it does not end\n{}", self.text());
            std::thread::sleep(Duration::from_millis(10));
        };
        // what it wrote last may still be on its way
        std::thread::sleep(Duration::from_millis(50));
        assert_eq!(settings(&*self.master), self.settings);
        (status.success(), self.raw())
    }
}

impl Drop for Tty {
    fn drop(&mut self) {
        let _ = self.child.kill();
    }
}

fn has(shown: &str, text: &str) -> bool {
    let (shown, text): (Vec<char>, Vec<char>) = (shown.chars().collect(), text.chars().collect());
    shown.windows(text.len()).any(|part| {
        part.iter().zip(&text).all(|(one, other)| *other == '*' && *one != ' ' && *one != '_' || one == other)
    })
}

/// The parameters of every code that sets how text looks.
fn looks(raw: &str) -> Vec<String> {
    let codes = raw.split("\x1b[").skip(1);
    codes
        .filter_map(|rest| {
            let (parameters, _) = rest.split_once('m')?;
            parameters.bytes().all(|byte| byte.is_ascii_digit() || byte == b';').then(|| parameters.to_owned())
        })
        .collect()
}

/// Whether the terminal is as it was: its own screen, a cursor, and no reports of the mouse or of what is pasted.
fn assert_given_back(raw: &str) {
    for (set, reset) in
        [("?1049h", "?1049l"), ("?25l", "?25h"), ("?1000h", "?1000l"), ("?1006h", "?1006l"), ("?2004h", "?2004l")]
    {
        assert!(raw.rfind(reset) > raw.rfind(set), "{set} is left on");
    }
}

#[test]
fn the_ten_sections_with_the_keyboard_alone() {
    let node = FakeNode::start();
    let mut tty = Tty::signed_in(&node, &[], &[]);
    let titles = [
        "Overview",
        "Topics",
        "Ranges",
        "Segments",
        "Consumers",
        "Records",
        "Cluster",
        "Signals",
        "Access",
        "Settings",
    ];
    for (at, title) in titles.into_iter().enumerate() {
        let key = (at + 1) % 10;
        tty.keys(&key.to_string());
        tty.wait_for(&format!("{key} {title}"));
    }
    tty.keys("2");
    tty.wait_for("payments");
    tty.keys("/pay\r\r");
    tty.wait_for("› payments");
    tty.keys("?");
    tty.wait_for("Overview");
    // the rest of them are further down
    tty.keys("\x1b[6~");
    tty.wait_for("Commands");
    tty.keys(ESC);
    tty.wait_until("the help closed", |tty| !tty.text().contains("Commands"));
    tty.keys("q");
    let (well, raw) = tty.end();
    assert!(well);
    assert_given_back(&raw);
    assert!(!raw.contains(CODE) && !raw.contains(TOKEN), "a secret was shown");
    assert!(!raw.contains("\x1b[6n"), "the terminal was asked for the cursor, which takes the keys while it answers");
    // it reads, and asks nothing else but to come in and to leave
    let asked: Vec<_> = node.seen().into_iter().filter(|seen| seen.method != "GET").map(|seen| seen.path).collect();
    assert_eq!(asked, ["/cli/token", "/logout"]);
    assert_eq!(node.seen_at("/api/v1/records"), []);
}

#[test]
fn a_terminal_gets_the_colors_it_has() {
    let node = FakeNode::start();
    let of = |arguments: &[&str], environment: &[(&str, &str)]| {
        let mut tty = Tty::signed_in(&node, arguments, environment);
        tty.keys("8");
        tty.wait_for("Well");
        tty.keys("q");
        looks(&tty.end().1).join(" ")
    };
    let truecolor = of(&[], &[("COLORTERM", "truecolor")]);
    assert!(truecolor.contains("38;2;"), "{truecolor}");
    let indexed = of(&["--color", "256"], &[]);
    assert!(indexed.contains("38;5;") && !indexed.contains("38;2;"), "{indexed}");
    let sixteen = of(&[], &[("TERM", "xterm")]);
    assert!(!sixteen.contains("38;2;"), "{sixteen}");
}

#[test]
fn no_color_is_none_at_all() {
    let node = FakeNode::start();
    for (arguments, environment) in [
        (&[][..], &[("NO_COLOR", "1"), ("COLORTERM", "truecolor")][..]),
        (&["--color", "none"], &[]),
        (&[], &[("TERM", "dumb")]),
    ] {
        let mut tty = Tty::signed_in(&node, arguments, environment);
        tty.keys("8");
        tty.wait_for("Well");
        tty.keys("q");
        for look in looks(&tty.end().1) {
            for parameter in look.split(';').filter_map(|parameter| parameter.parse::<u8>().ok()) {
                assert!(!matches!(parameter, 30..=49 | 58 | 59 | 90..=107), "{environment:?}: {look}");
            }
        }
    }
}

#[test]
fn shapes_need_no_font_and_ascii_needs_nothing() {
    let node = FakeNode::start();
    let of = |arguments: &[&str]| {
        let mut tty = Tty::signed_in(&node, arguments, &[]);
        for key in ["2", "3", "4", "5", "7", "8", "9"] {
            tty.keys(key);
            tty.wait_for(&format!("{key} "));
            std::thread::sleep(Duration::from_millis(150));
        }
        tty.keys("q");
        tty.end().1
    };
    let private = |char: char| ('\u{e000}'..='\u{f8ff}').contains(&char) || char >= '\u{f0000}';
    assert!(!of(&[]).contains(private));
    assert!(of(&["--glyphs", "nerd"]).contains(private));
    let ascii = of(&["--glyphs", "ascii"]);
    assert!(ascii.is_ascii(), "{:?}", ascii.chars().filter(|char| !char.is_ascii()).collect::<String>());
}

#[test]
fn however_it_is_stopped_it_gives_the_terminal_and_the_session_back() {
    for stop in ["\x03", "TERM", "HUP", "INT"] {
        let node = FakeNode::start();
        let mut tty = Tty::signed_in(&node, &[], &[]);
        if stop.len() == 1 {
            tty.keys(stop);
        } else {
            tty.signal(stop);
        }
        let (well, raw) = tty.end();
        assert!(well, "{stop:?}");
        assert_given_back(&raw);
        assert_eq!(node.seen_at("/logout").len(), 1, "{stop:?}");
    }
    // before there is a session as well
    let node = FakeNode::start();
    let tty = Tty::open(&[&node.origin()], &[]);
    tty.wait_for("/authorize-cli?challenge=");
    tty.signal("TERM");
    let (well, raw) = tty.end();
    assert!(well);
    assert_given_back(&raw);
    assert_eq!(node.seen_at("/logout"), []);
}

#[test]
fn a_session_the_node_ends_leads_to_the_login() {
    let node = FakeNode::start();
    let mut tty = Tty::signed_in(&node, &[], &[]);
    node.next("/api/v1/topics", [Reply::refusal(401, "errors.auth.unauthenticated")]);
    tty.keys("2r");
    tty.sign_in();
    tty.wait_for("1 Overview");
    assert_eq!(node.seen_at("/cli/token").len(), 2);
    tty.keys("q");
    assert!(tty.end().0);
}

#[test]
fn a_code_the_node_refuses_is_said_and_can_be_tried_again() {
    let node = FakeNode::start();
    node.next("/cli/token", [Reply::refusal(401, "errors.auth.cli_code_invalid")]);
    let mut tty = Tty::open(&[&node.origin()], &[]);
    tty.sign_in();
    tty.wait_for("load balancer");
    tty.keys("\r");
    tty.sign_in();
    tty.wait_for("1 Overview");
}

#[test]
fn a_node_that_asks_for_no_login_opens_at_once() {
    let node = FakeNode::start();
    for (path, example) in examples() {
        node.always(&path, Reply::json(200, &example));
    }
    node.always("/api/v1/stream", Reply::events(&[("e.1", "snapshot", snapshot())]).held());
    let mut tty = Tty::open(&[&node.origin()], &[]);
    tty.wait_for("1 Overview");
    assert_eq!(node.seen_at("/cli/token"), []);
    tty.keys("q");
    assert!(tty.end().0);
}

#[test]
fn a_node_in_trouble_is_said_and_waited_for() {
    let node = FakeNode::start();
    let busy = Reply::refusal(429, "errors.http.rate_limited").with_header("retry-after", "1".to_owned());
    node.next("/api/v1/topics", [busy]);
    // a live view that breaks, and asks to be opened again soon
    let broken = format!("retry: 300\n\nid: e.1\nevent: snapshot\ndata: {}\n\n", snapshot());
    node.next("/api/v1/stream", [Reply::file("text/event-stream", broken.into_bytes())]);
    let mut tty = Tty::signed_in(&node, &[], &[]);
    tty.wait_until("the live view opened again", |_| node.seen_at("/api/v1/stream").len() == 2);
    tty.wait_for("● live");
    tty.keys("2");
    tty.wait_for("payments");
    tty.wait_until("the topics read again", |_| node.seen_at("/api/v1/topics").len() >= 2);
}

#[test]
fn a_node_with_no_room_for_a_live_view_is_still_read() {
    let node = FakeNode::start();
    node.always("/api/v1/stream", Reply::refusal(429, "errors.http.rate_limited"));
    let mut tty = Tty::signed_in(&node, &[], &[]);
    tty.wait_for("disconnected");
    tty.keys("2");
    tty.wait_for("payments");
    std::thread::sleep(Duration::from_secs(1));
    assert_eq!(node.seen_at("/api/v1/stream").len(), 1, "it is not asked again at once");
}

#[test]
fn clicks_and_the_wheel_do_what_keys_do() {
    let node = FakeNode::start();
    let mut tty = Tty::signed_in(&node, &[], &[]);
    tty.resize(140, 40);
    tty.click("8 Signals");
    tty.wait_for("Counters are judged");
    let at = |tty: &Tty| tty.text().lines().position(|line| line.contains("│ ▸"));
    let before = at(&tty);
    tty.keys(&format!("{ESC}[<65;40;12M"));
    tty.wait_until("the selection moved", |tty| at(tty) > before);
    tty.click("2 Topics");
    tty.wait_for("Sealed segments");
    tty.click("payments");
    tty.wait_until("it is selected", |tty| tty.text().contains("▸ payments"));
    tty.click("payments");
    tty.wait_for("› payments");
    tty.click("q quit");
    assert!(tty.end().0);
}

#[test]
fn without_the_mouse_the_terminal_keeps_it() {
    let node = FakeNode::start();
    let mut tty = Tty::signed_in(&node, &["--no-mouse"], &[]);
    tty.keys("q");
    let (_, raw) = tty.end();
    assert!(!raw.contains("?1000h") && !raw.contains("?1006h") && !raw.contains("?1003h"));
}

#[test]
fn a_copy_goes_to_the_terminal_and_nothing_a_producer_wrote_does() {
    // what a record holds is a code for the clipboard as well, of the producer's choosing
    let hostile = "\x1b]52;c;aG9zdGlsZQ==\x07";
    let (mut detail, node) = (serde_json::Value::Null, FakeNode::start());
    for (path, example) in examples() {
        if path == "/api/v1/topics/{topic}/records/{cursor}" {
            detail = example;
        }
    }
    detail["key"] = serde_json::json!({ "encoding": "utf8", "data": hostile });
    let ending = serde_json::json!({
        "matching": 1, "scanned": 1, "consumed_bytes": 412, "elapsed_ms": 4, "next": "resume-1",
        "reason": "exhausted", "approximate": false,
    });
    let found = [("e.1", "data", serde_json::json!({ "records": [detail] })), ("e.2", "done", ending)];
    node.always("/api/v1/records", Reply::events(&found));
    for environment in [&[][..], &[("NO_COLOR", "1")][..]] {
        let mut tty = Tty::signed_in(&node, &[], environment);
        tty.keys("6");
        // a search is about a topic, which is known once the live view tells of one
        tty.wait_for("Topic audit");
        tty.keys("\r");
        tty.wait_for("Reached the end");
        tty.keys("\x1b[Z\r");
        tty.wait_for("y copy  w save value");
        tty.keys("y");
        tty.wait_for("Sent the key to the terminal's clipboard");
        tty.keys("q");
        let (ended, raw) = tty.end();
        assert!(ended);
        let copied: Vec<_> = raw.split("\x1b]52;").skip(1).map(|rest| rest.split('\x07').next().unwrap()).collect();
        assert_eq!(copied, ["c;G101MjtjO2FHOXpkR2xzWlE9PQc="]);
    }
}

#[test]
fn a_record_is_sent_with_the_lines_that_were_pasted_and_shows_as_text_alone() {
    const SEND: &str = "/api/v1/topics/orders/records/send";
    let node = FakeNode::start();
    for (path, answer) in changes("orders") {
        node.always(&path, Reply::json(200, &answer));
    }
    let mut tty = Tty::signed_in(&node, &[], &[]);
    tty.keys("2");
    tty.wait_for("payments");
    tty.keys("/orders\rn");
    tty.wait_for("Send a record to orders");
    // a terminal pastes the end of a line as the key that ends one; what it holds may be a code for the clipboard
    tty.keys("order-10\t\t\x1b[200~{\r\t\"id\": 10\r}\x07]52;c;aG9zdGlsZQ==\x07\x1b[201~");
    tty.wait_for("\"id\": 10");
    tty.keys("\t\t\t\r");
    tty.wait_for("Goes to  range 3");
    assert_eq!(node.seen_at(SEND), []);
    tty.keys("\t\r");
    tty.wait_for("Sent to range 3");
    let sent: serde_json::Value = serde_json::from_str(&node.seen_at(SEND)[0].body).unwrap();
    assert_eq!(sent["key"]["data"], "order-10");
    assert_eq!(sent["value"]["data"], "{\n\t\"id\": 10\n}\x07]52;c;aG9zdGlsZQ==\x07");
    tty.keys("\r");
    tty.wait_until("the dialog closed", |tty| !tty.text().contains("Sent to range 3"));
    tty.keys("q");
    let (ended, raw) = tty.end();
    assert!(ended && !raw.contains('\x07'), "what was pasted reached the terminal as it was");
}

#[test]
fn the_window_is_drawn_again_at_its_new_size() {
    let node = FakeNode::start();
    let tty = Tty::signed_in(&node, &[], &[]);
    assert!(!tty.text().contains("9 Access"));
    tty.resize(120, 30);
    tty.wait_for("9 Access");
    tty.resize(50, 10);
    tty.wait_for("60 columns");
}

#[test]
fn a_choice_is_there_the_next_time_and_a_broken_file_is_said() {
    let node = FakeNode::start();
    let origin = node.origin();
    let mut tty = Tty::signed_in(&node, &[], &[]);
    let home = tty.home.clone();
    tty.keys("0");
    tty.wait_for("Shapes");
    // three fields down, two options on
    tty.keys("\t\t\t\x1b[C\x1b[C");
    tty.wait_for("[ascii]");
    tty.keys("q");
    assert!(tty.end().0);
    let file = home.join(".config/malachi/tui.json");
    let kept = std::fs::read_to_string(&file).unwrap();
    assert!(kept.contains("ascii") && !kept.contains(TOKEN), "{kept}");

    let mut tty = Tty::at(home.clone(), &[&origin], &[]);
    tty.sign_in();
    tty.wait_for("o live");
    tty.keys("q");
    assert!(tty.end().0);

    std::fs::write(&file, "{ not json").unwrap();
    let mut tty = Tty::at(home, &[&origin], &[]);
    tty.sign_in();
    tty.wait_for("could not be read");
    tty.keys("q");
    assert!(tty.end().0);
}

#[test]
fn the_terminal_is_asked_what_it_is_and_nothing_it_answers_is_a_key() {
    let node = FakeNode::start();
    // there before the question, so that no slow machine takes the answer for late
    let mut tty = Tty::answering(ANSWERS, &[&node.origin()], &[("TERM", "xterm")]);
    tty.wait_until("the question", |tty| tty.raw().contains("\x1b[c"));
    tty.sign_in();
    tty.wait_for("1 Overview");
    tty.keys("q");
    let looks = looks(&tty.end().1).join(" ");
    // the accent of the 256 colours. The first 16 are written the same way, so any other would prove nothing
    assert!(looks.contains("38;5;214"), "it said it has the 256: {looks}");
}

fn run(arguments: &[&str]) -> Output {
    Command::new(PROGRAM).args(arguments).stdin(Stdio::null()).output().unwrap()
}

#[test]
fn what_cannot_start_says_why() {
    let text = |bytes: &[u8]| String::from_utf8(bytes.to_vec()).unwrap();
    let version = run(&["--version"]);
    assert!(version.status.success() && text(&version.stdout).starts_with("malachi-tui "));
    assert!(text(&run(&["--help"]).stdout).contains("--login-url"));
    for (arguments, code, said) in [
        (&["--token", "abc"][..], 2, "--token"),
        (&["--color", "mauve"], 2, "truecolor"),
        (&["http://10.0.0.1:4041"], 1, "--allow-plaintext"),
        (&["http://ana:secret@localhost:4041"], 1, "malachi-tui: "),
        (&["http://localhost:4041", "--login-url", "https://ana:secret@node"], 1, "--login-url: "),
        (&["--timezone", "Mars/Base"], 2, "time zone database"),
        (&["http://localhost:4041"], 1, "not a terminal"),
    ] {
        let output = run(arguments);
        let error = text(&output.stderr);
        assert_eq!(output.status.code(), Some(code), "{error}");
        assert!(error.contains(said) && !error.contains("secret"), "{error}");
        assert!(output.stdout.is_empty(), "{arguments:?}");
    }
}

#[test]
fn a_machine_without_certificates_reaches_a_node_that_needs_none() {
    let with = |address: &str| {
        let mut command = Command::new(PROGRAM);
        for name in ["SSL_CERT_FILE", "SSL_CERT_DIR"] {
            command.env(name, "/nowhere");
        }
        let output = command.arg(address).stdin(Stdio::null()).output().unwrap();
        String::from_utf8(output.stderr).unwrap()
    };
    assert!(with("https://localhost:4041").contains("the certificates this machine trusts"));
    assert!(with("http://localhost:4041").contains("not a terminal"));
}

#[test]
fn no_proxy_is_handed_the_session() {
    let (node, proxy) = (FakeNode::start(), FakeNode::start());
    let through = proxy.origin();
    let names = ["HTTP_PROXY", "http_proxy", "ALL_PROXY", "all_proxy"];
    let mut tty = Tty::signed_in(&node, &[], &names.map(|name| (name, through.as_str())));
    tty.keys("q");
    assert!(tty.end().0);
    assert_eq!(proxy.seen(), []);
}

#[test]
fn a_session_is_ended_even_when_the_login_stops_half_way() {
    // whose it is cannot be read: the next try opens another
    for (answer, heard) in
        [(Reply::json(200, &serde_json::json!({})), true), (Reply::refusal(503, "errors.http.unavailable"), false)]
    {
        let node = FakeNode::start();
        node.next(
            "/api/v1/me",
            [Reply::refusal(401, "errors.auth.unauthenticated"), Reply::refusal(404, "errors.http.not_found")],
        );
        node.always("/logout", answer);
        let mut tty = Tty::open(&[&node.origin()], &[]);
        tty.sign_in();
        tty.wait_until("why", |tty| tty.text().contains("HTTP 404"));
        assert_eq!(node.seen_at("/logout").len(), 1);
        tty.keys("\x03");
        let (well, raw) = tty.end();
        assert!(well);
        assert_eq!(!raw.contains("lasts there until it expires"), heard);
        assert_eq!(node.seen_at("/logout").len(), 1);
    }

    // the operator leaves before it is read
    let node = FakeNode::start();
    node.next("/api/v1/me", [Reply::refusal(401, "errors.auth.unauthenticated"), Reply::silence()]);
    let mut tty = Tty::open(&[&node.origin()], &[]);
    tty.sign_in();
    tty.wait_until("the session opened", |_| node.seen_at("/api/v1/me").len() == 2);
    tty.keys("\x03");
    let (well, raw) = tty.end();
    assert!(well);
    assert_given_back(&raw);
    assert_eq!(node.seen_at("/logout").len(), 1);
}

#[test]
fn a_session_the_node_may_have_opened_is_waited_for_and_ended_or_said() {
    // whether the node says it opened one, after the operator left
    for answers in [true, false] {
        let node = FakeNode::start();
        let reply = if answers { Reply::session().late(Duration::from_millis(500)) } else { Reply::silence() };
        node.always("/cli/token", reply);
        let mut tty = Tty::open(&[&node.origin()], &[]);
        tty.sign_in();
        tty.wait_until("the code sent", |_| node.seen_at("/cli/token").len() == 1);
        tty.keys("\x03");
        let (well, raw) = tty.end();
        assert!(well);
        assert_given_back(&raw);
        assert_eq!(node.seen_at("/logout").len(), usize::from(answers));
        assert_eq!(raw.contains("lasts there until it expires"), !answers, "{raw}");
    }
}

#[test]
fn a_session_that_lasts_on_the_node_is_said_once_the_terminal_is_back() {
    for deaf in [Reply::refusal(503, "errors.http.unavailable"), Reply::silence()] {
        let node = FakeNode::start();
        node.always("/logout", deaf);
        let mut tty = Tty::signed_in(&node, &[], &[]);
        tty.keys("q");
        let (well, raw) = tty.end();
        assert!(well);
        let (_, after) = raw.rsplit_once("?1049l").unwrap();
        assert!(after.contains("lasts there until it expires"), "{after}");
    }
    let node = FakeNode::start();
    let mut tty = Tty::signed_in(&node, &[], &[]);
    tty.keys("q");
    assert!(!tty.end().1.contains("until it expires"));
}

#[test]
fn no_secret_is_in_what_other_processes_see() {
    let node = FakeNode::start();
    let tty = Tty::signed_in(&node, &[], &[]);
    let process = Path::new("/proc").join(tty.child.process_id().unwrap().to_string());
    for file in ["cmdline", "environ"] {
        let told = String::from_utf8_lossy(&std::fs::read(process.join(file)).unwrap()).into_owned();
        assert!(!told.contains(CODE) && !told.contains(TOKEN), "{file}");
    }
    tty.wait_until("the live view opened", |_| !node.seen_at("/api/v1/stream").is_empty());
    assert!(node.seen().iter().all(|seen| !seen.query.contains(TOKEN) && !seen.query.contains(CODE)));
}
