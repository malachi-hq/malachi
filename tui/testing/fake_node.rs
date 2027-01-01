//! A node that is not one: it answers every read of the API with the example the `OpenAPI` document gives for it, or
//! with what a test told it to say, and remembers everything it was asked.
//!
//! It runs on threads of its own, so a test with an async runtime and one without use it alike. Each test crate takes
//! it in with `#[path]`; nothing of it is in the binary.
//!
//! The changes a client can make it answers as a node that would make each of them, and has: see [`changes`].

use std::collections::{HashMap, VecDeque};
use std::io::{Read as _, Write as _};
use std::net::{Ipv4Addr, TcpListener, TcpStream};
use std::sync::{Arc, LazyLock, Mutex, MutexGuard, PoisonError};
use std::time::{Duration, Instant};

use serde_json::{Value, json};

static OPENAPI: LazyLock<Value> =
    LazyLock::new(|| serde_json::from_str(include_str!("../../docs/api/openapi.json")).unwrap());

/// The session `POST /cli/token` opens.
pub const TOKEN: &str = "fake-session-token";

/// Every `GET` that answers a document, with its example.
pub fn examples() -> Vec<(String, Value)> {
    let paths = OPENAPI["paths"].as_object().unwrap().iter();
    paths
        .filter_map(|(path, operations)| {
            let example = operations.pointer("/get/responses/200/content/application~1json/example")?;
            Some((path.clone(), example.clone()))
        })
        .collect()
}

#[derive(Clone, Debug)]
pub struct Reply {
    status: u16,
    kind: &'static str,
    body: Vec<u8>,
    // declares more than it sends, as a connection that breaks half way
    cut: bool,
    held: bool,
    late: Duration,
    silent: bool,
    headers: Vec<(&'static str, String)>,
}

impl Reply {
    pub fn json(status: u16, body: &Value) -> Self {
        Self::file("application/json", body.to_string().into_bytes()).with_status(status)
    }

    /// The session a code is worth.
    pub fn session() -> Self {
        Self::json(200, &json!({ "s": "ok", "token": TOKEN }))
    }

    pub fn refusal(status: u16, kind: &str) -> Self {
        Self::json(status, &json!({ "type": kind, "status": status }))
    }

    pub fn file(kind: &'static str, body: Vec<u8>) -> Self {
        Self {
            status: 200,
            kind,
            body,
            cut: false,
            held: false,
            late: Duration::ZERO,
            silent: false,
            headers: Vec::new(),
        }
    }

    /// Events, after which the connection closes.
    pub fn events(events: &[(&str, &str, Value)]) -> Self {
        let mut text = Vec::new();
        for (id, name, data) in events {
            write!(text, "id: {id}\nevent: {name}\ndata: {data}\n\n").unwrap();
        }
        Self::file("text/event-stream", text)
    }

    /// Not a word, on a connection that stays open.
    pub fn silence() -> Self {
        Self { silent: true, ..Self::file("", Vec::new()).held() }
    }

    /// Keeps the connection open after what it says, until the client leaves.
    pub fn held(mut self) -> Self {
        self.held = true;
        self
    }

    /// Says it only after a while.
    pub fn late(mut self, by: Duration) -> Self {
        self.late = by;
        self
    }

    pub fn cut(mut self) -> Self {
        self.cut = true;
        self
    }

    pub fn with_status(mut self, status: u16) -> Self {
        self.status = status;
        self
    }

    pub fn with_header(mut self, name: &'static str, value: String) -> Self {
        self.headers.push((name, value));
        self
    }
}

/// One request the node received.
#[derive(Clone, Debug, PartialEq)]
pub struct Seen {
    pub method: String,
    pub path: String,
    pub query: String,
    pub headers: HashMap<String, String>,
    pub body: String,
}

#[derive(Default)]
struct State {
    seen: Vec<Seen>,
    always: HashMap<String, Reply>,
    next: HashMap<String, VecDeque<Reply>>,
    open: usize,
}

pub struct FakeNode {
    port: u16,
    state: Arc<Mutex<State>>,
}

impl FakeNode {
    pub fn start() -> Self {
        let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).unwrap();
        let port = listener.local_addr().unwrap().port();
        let state = Arc::new(Mutex::new(State::default()));
        let shared = Arc::clone(&state);
        std::thread::spawn(move || {
            for stream in listener.incoming().flatten() {
                let state = Arc::clone(&shared);
                std::thread::spawn(move || serve(stream, &state));
            }
        });
        Self { port, state }
    }

    pub fn origin(&self) -> String {
        format!("http://127.0.0.1:{}", self.port)
    }

    /// Answers `path`, whatever its query, with `reply` from now on.
    pub fn always(&self, path: &str, reply: Reply) {
        lock(&self.state).always.insert(path.to_owned(), reply);
    }

    /// Answers the next requests of `path` with `replies`, one each, before what it always answers.
    pub fn next(&self, path: &str, replies: impl IntoIterator<Item = Reply>) {
        lock(&self.state).next.entry(path.to_owned()).or_default().extend(replies);
    }

    pub fn seen(&self) -> Vec<Seen> {
        lock(&self.state).seen.clone()
    }

    pub fn seen_at(&self, path: &str) -> Vec<Seen> {
        self.seen().into_iter().filter(|seen| seen.path == path).collect()
    }

    /// Connections held open now.
    pub fn open(&self) -> usize {
        lock(&self.state).open
    }

    /// Waits for `done`, for as long as a slow machine needs.
    pub fn wait_until(&self, what: &str, done: impl Fn(&Self) -> bool) {
        let started = Instant::now();
        while !done(self) {
            assert!(started.elapsed() < Duration::from_secs(20), "never happened: {what}");
            std::thread::sleep(Duration::from_millis(5));
        }
    }
}

fn lock(state: &Mutex<State>) -> MutexGuard<'_, State> {
    state.lock().unwrap_or_else(PoisonError::into_inner)
}

fn serve(mut stream: TcpStream, state: &Mutex<State>) {
    let Some(seen) = read_request(&mut stream) else { return };
    let reply = {
        let mut state = lock(state);
        state.seen.push(seen.clone());
        let next = state.next.get_mut(&seen.path).and_then(VecDeque::pop_front);
        next.or_else(|| state.always.get(&seen.path).cloned())
    };
    let reply = reply.unwrap_or_else(|| default_reply(&seen));
    let mut head = vec![format!("HTTP/1.1 {} Said", reply.status), "connection: close".to_owned()];
    if reply.status != 204 {
        head.push(format!("content-type: {}", reply.kind));
    }
    head.extend(reply.headers.iter().map(|(name, value)| format!("{name}: {value}")));
    if reply.cut {
        head.push(format!("content-length: {}", reply.body.len() + 100));
    } else if !reply.held && reply.status != 204 {
        head.push(format!("content-length: {}", reply.body.len()));
    }
    std::thread::sleep(reply.late);
    if reply.held {
        // before a word is said: who heard it counts on it being open
        lock(state).open += 1;
    }
    if !reply.silent {
        let _ = stream.write_all((head.join("\r\n") + "\r\n\r\n").as_bytes());
        let _ = stream.write_all(&reply.body);
    }
    if reply.held {
        // nothing more is sent, so a read ends only when the client leaves
        let _ = stream.read(&mut [0; 1]);
        lock(state).open -= 1;
    }
}

fn read_request(stream: &mut TcpStream) -> Option<Seen> {
    let mut read = Vec::new();
    let mut part = [0; 4096];
    let end = loop {
        if let Some(end) = read.windows(4).position(|four| four == b"\r\n\r\n") {
            break end;
        }
        let count = stream.read(&mut part).ok().filter(|count| *count > 0)?;
        read.extend_from_slice(&part[..count]);
    };
    let head = String::from_utf8(read[..end].to_vec()).ok()?;
    let mut lines = head.lines();
    let mut first = lines.next()?.split(' ');
    let (method, target) = (first.next()?.to_owned(), first.next()?);
    let (path, query) = target.split_once('?').unwrap_or((target, ""));
    let headers: HashMap<String, String> = lines
        .filter_map(|line| line.split_once(": "))
        .map(|(name, value)| (name.to_ascii_lowercase(), value.to_owned()))
        .collect();
    let mut body = read[end + 4..].to_vec();
    let length = headers.get("content-length").and_then(|length| length.parse().ok()).unwrap_or(0);
    while body.len() < length {
        let count = stream.read(&mut part).ok().filter(|count| *count > 0)?;
        body.extend_from_slice(&part[..count]);
    }
    Some(Seen { method, path: path.to_owned(), query: query.to_owned(), headers, body: String::from_utf8(body).ok()? })
}

fn default_reply(seen: &Seen) -> Reply {
    match (seen.method.as_str(), seen.path.as_str()) {
        ("POST", "/cli/token") => return Reply::session(),
        ("POST", "/logout") => return Reply::json(200, &json!({ "s": "ok" })),
        ("GET" | "POST", _) => {}
        _ => return Reply::refusal(405, "errors.http.method_not_allowed"),
    }
    if seen.headers.get("authorization") != Some(&format!("Bearer {TOKEN}")) {
        return Reply::refusal(401, "errors.auth.unauthenticated");
    }
    if seen.method == "POST" {
        let asked = changes("orders").into_iter().find(|(path, _)| *path == seen.path);
        return asked.map_or_else(
            || Reply::refusal(405, "errors.http.method_not_allowed"),
            |(_, said)| Reply::json(200, &said),
        );
    }
    if seen.path == "/api/v1/stream" {
        return Reply::events(&[("e.1", "snapshot", snapshot())]).held();
    }
    let example = examples().into_iter().find(|(path, _)| matches(path, &seen.path));
    example.map_or_else(|| Reply::refusal(404, "errors.http.not_found"), |(_, example)| Reply::json(200, &example))
}

/// What the node answers to each change of `topic`, and to the dry run of each, by path.
pub fn changes(topic: &str) -> Vec<(String, Value)> {
    let at = |path: &str| format!("/api/v1/topics/{topic}/{path}");
    let total = |count: i64| json!({ "count": count, "relation": "eq" });
    let answer = |mutation: &str, more: Value| {
        let mut answer = json!({ "mutation": mutation, "target": { "topic": topic }, "audit_id": "f3a9" });
        answer.as_object_mut().unwrap().extend(more.as_object().unwrap().clone());
        answer
    };
    let plan = |more: Value| {
        let mut plan = json!({
            "state_machines": [], "changes": [], "segments_sealed": [], "copies_fenced": [], "cursors_moved": [],
            "topics": null, "records": null,
        });
        plan.as_object_mut().unwrap().extend(more.as_object().unwrap().clone());
        plan
    };
    let record = json!({
        "range": 3, "key_bytes": 8, "value_bytes": 32, "headers": 1, "headers_bytes": 24, "ttl_ms": 604_800_000,
    });
    let bound = json!({
        "topics": { "count": 1, "names": [topic] }, "records": total(1200), "records_kept": total(88),
        "segments_expiring": 3,
        "changes": [{ "object": format!("topic {topic}"), "field": "policy", "from": null, "to": "week" }],
    });
    let deleted = json!({
        "records": total(48_210), "ranges": { "active": 4, "total": 22 }, "segments": { "active": 4, "total": 326 },
        "bytes": total(41_200_000_000), "groups": { "count": 2, "names": ["billing", "fraud"] },
        "silent_replicas": [], "acls_kept": { "count": 1 },
    });
    vec![
        (
            at("records/send/dry_run"),
            // no number of a program holds the root to the last digit but as it is written
            answer(
                "topics.records.send",
                json!({ "expected": { "topic": { "root": u64::MAX } }, "plan": plan(json!({ "record": record })) }),
            ),
        ),
        (
            at("records/send"),
            answer(
                "topics.records.send",
                json!({ "result": {
                    "topic": topic, "range": 3, "offset": 9, "cursor": "3.7fB9~c02", "timestamp_ms": 1_798_459_471_120_i64,
                } }),
            ),
        ),
        (
            at("policy/bind/dry_run"),
            answer(
                "topics.policy.bind",
                json!({
                    "expected": { "topic": { "root": 7, "policy": null }, "definition": null }, "plan": plan(bound),
                    "sampled_at": "2026-12-28T12:04:31Z",
                }),
            ),
        ),
        (at("policy/bind"), answer("topics.policy.bind", json!({ "result": { "topic": topic, "policy": "week" } }))),
        (
            at("delete/dry_run"),
            answer(
                "topics.delete",
                json!({ "expected": { "root": 7 }, "plan": plan(deleted), "views_refresh_ms": 10_000 }),
            ),
        ),
        (
            at("delete"),
            answer(
                "topics.delete",
                json!({ "result": {
                    "topic": topic, "root": 7, "ranges": 22, "segments": 326, "records": total(48_210),
                    "bytes": total(41_200_000_000), "groups": { "count": 2 }, "views_refresh_ms": 10_000,
                } }),
            ),
        ),
    ]
}

pub fn matches(template: &str, path: &str) -> bool {
    let (template, path): (Vec<_>, Vec<_>) = (template.split('/').collect(), path.split('/').collect());
    template.len() == path.len() && template.iter().zip(&path).all(|(one, other)| one.starts_with('{') || one == other)
}

/// The live view's first event: the topics of the listing's example.
pub fn snapshot() -> Value {
    let topics = examples().into_iter().find(|(path, _)| path == "/api/v1/topics").unwrap().1["topics"].clone();
    json!({ "system": { "run_queue": 0, "process_count": 812 }, "topics": topics, "available": true, "serving": serving(&[]) })
}

/// What the node says of itself when the checks `failing` fail. The first two stop reads too.
pub fn serving(failing: &[&str]) -> Value {
    let reads = !failing.iter().any(|check| ["broker", "metadata_read"].contains(check));
    json!({ "reads": reads, "writes": failing.is_empty(), "failing": failing })
}
