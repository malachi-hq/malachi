//! The client against a node that says what each test wants it to.
#![allow(
    clippy::expect_used,
    clippy::indexing_slicing,
    clippy::panic,
    clippy::unwrap_used,
    reason = "a test that meets the unexpected stops there"
)]

#[path = "../../../testing/fake_node.rs"]
#[allow(dead_code, unreachable_pub, reason = "each test crate uses its own part of it")]
mod fake_node;

use std::time::Duration;

use fake_node::{FakeNode, Reply, TOKEN};
use malachi_client::api;
use malachi_client::failure::{Failure, NotDone};
use malachi_client::http::{Authorities, BadAddress, NoAuthority, Node, Origin, Plaintext, Session};
use malachi_client::live::{self, Live, Status};
use malachi_client::scan::{self, Row, Scan};
use malachi_client::wire::{Covered as _, Mutation, Request as _};
use serde_json::{Value, json};
use tokio::sync::{mpsc, watch};

async fn signed_in(node: &FakeNode) -> Session {
    anonymous(node).redeem("a-code", "a-verifier").await.unwrap()
}

/// Waits for `done` without holding up the runtime, whose tasks close the connections.
async fn until_node(node: &FakeNode, what: &str, done: impl Fn(&FakeNode) -> bool) {
    let waiting = async {
        while !done(node) {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    };
    tokio::time::timeout(Duration::from_secs(20), waiting).await.unwrap_or_else(|_| panic!("never happened: {what}"));
}

fn anonymous(node: &FakeNode) -> Node {
    Node::new(Origin::new(&node.origin(), Plaintext::ThisMachine).unwrap(), "malachi-tui/test", Authorities::default())
        .unwrap()
}

#[test]
fn a_node_is_named_by_its_origin_and_never_reached_in_the_clear_by_accident() {
    for (address, taken) in [
        ("http://localhost:4041", "http://localhost:4041"),
        ("http://127.0.0.9:4041/", "http://127.0.0.9:4041"),
        ("http://[::1]:4041", "http://[::1]:4041"),
        ("https://node.example.com", "https://node.example.com"),
    ] {
        assert_eq!(Origin::new(address, Plaintext::ThisMachine).unwrap().to_string(), taken);
    }
    for (address, why) in [
        ("http://10.0.0.1:4041", BadAddress::Plaintext),
        ("http://localhost.example.com", BadAddress::Plaintext),
        ("https://user:secret@node", BadAddress::Credentials),
        ("https://user@node", BadAddress::Credentials),
        ("https://node/console", BadAddress::NotANode),
        ("https://node/?a=1", BadAddress::NotANode),
        ("ftp://node", BadAddress::NotANode),
        ("node:4041", BadAddress::NotANode),
        ("", BadAddress::NotANode),
    ] {
        assert_eq!(Origin::new(address, Plaintext::ThisMachine), Err(why), "{address}");
    }
    assert_eq!(Origin::new("http://10.0.0.1:4041", Plaintext::Anywhere).unwrap().at("/x"), "http://10.0.0.1:4041/x");
}

#[tokio::test]
async fn a_code_buys_a_session_that_ends_with_a_logout() {
    let node = FakeNode::start();
    let session = signed_in(&node).await;
    let me = session.read(&api::GetMe).await.unwrap();
    assert!(me.authenticated);
    assert!(!format!("{session:?}").contains(TOKEN));
    session.logout().await.unwrap();
    session.logout().await.unwrap();
    assert_eq!(session.read(&api::GetMe).await, Err(Failure::Ended));
    assert_eq!(session.over().await, None);

    let seen = node.seen();
    let lines: Vec<_> = seen.iter().map(|seen| format!("{} {}", seen.method, seen.path)).collect();
    assert_eq!(lines, ["POST /cli/token", "GET /api/v1/me", "POST /logout"]);
    assert_eq!(
        serde_json::from_str::<Value>(&seen[0].body).unwrap(),
        json!({ "code": "a-code", "verifier": "a-verifier" })
    );
    assert!(!seen[0].headers.contains_key("authorization"));
    assert_eq!(seen[1].headers["authorization"], format!("Bearer {TOKEN}"));
    assert_eq!(seen[1].headers["user-agent"], "malachi-tui/test");
}

#[tokio::test]
async fn a_node_without_authentication_is_read_without_a_login() {
    let node = FakeNode::start();
    let session = anonymous(&node).without_login();
    assert_eq!(session.read(&api::GetMe).await.unwrap_err().status(), Some(401));
    let session = anonymous(&node).without_login();
    node.always(
        "/api/v1/me",
        Reply::json(200, &fake_node::examples().iter().find(|(path, _)| path == "/api/v1/me").unwrap().1),
    );
    session.read(&api::GetMe).await.unwrap();
    session.logout().await.unwrap();
    assert!(node.seen().iter().all(|seen| seen.method == "GET" && !seen.headers.contains_key("authorization")));
}

const SEND: &str = "/api/v1/topics/orders/records/send";

fn send() -> api::SendRecord {
    let value = api::Bytes::typed("a\n\tb", false).unwrap();
    let headers = vec![api::Header { name: value.clone(), value: api::Bytes::typed("AP8=", true).unwrap() }];
    let body = api::SendRecordDryRunRequest { key: None, value, headers: Some(headers) };
    api::SendRecord { topic: "orders".to_owned(), body }
}

/// Previews and makes `change`. Answers the body of each of the two requests, and what came of it.
async fn changed<M: Mutation>(node: &FakeNode, change: M) -> (Value, Value, Result<M::Done, NotDone>) {
    let session = signed_in(node).await;
    let preview = session.preview(change).await.unwrap();
    let done = session.apply(preview).await;
    let seen = node.seen();
    let [.., dry, apply] = seen.as_slice() else { panic!("{seen:?}") };
    assert_eq!((dry.method.as_str(), &dry.path), ("POST", &format!("{}/dry_run", apply.path)));
    let body = |body: &str| serde_json::from_str(body).unwrap();
    (body(&dry.body), body(&apply.body), done)
}

#[tokio::test]
async fn a_change_is_sent_as_it_was_previewed_and_with_what_the_node_expects() {
    let node = FakeNode::start();
    let (dry, apply, done) = changed(&node, send()).await;
    let text = |data: &str| json!({ "encoding": "utf8", "data": data });
    let record = json!({
        "key": null, "value": text("a\n\tb"),
        "headers": [{ "name": text("a\n\tb"), "value": { "encoding": "base64", "data": "AP8=" } }],
    });
    assert_eq!(dry, record);
    let mut expected = record;
    expected["expected"] = json!({ "topic": { "root": u64::MAX } });
    assert_eq!(apply, expected);
    assert!(node.seen_at(SEND)[0].body.contains("18446744073709551615"), "to the last digit");
    assert_eq!(done.unwrap().result.cursor.raw(), "3.7fB9~c02");

    let policy = api::BindTopicPolicyDryRunRequest { policy: None };
    let bind = api::BindTopicPolicy { topic: "orders".to_owned(), body: policy };
    let (dry, apply, done) = changed(&node, bind).await;
    assert_eq!(dry, json!({ "policy": null }), "that is what unbinds");
    assert_eq!(apply["policy"], Value::Null);
    assert!(apply["expected"].is_object() && done.is_ok());

    let (dry, apply, done) = changed(&node, api::DeleteTopic { topic: "orders".to_owned() }).await;
    assert_eq!((dry, apply), (json!({}), json!({ "expected": { "root": 7 } })));
    assert_eq!(done.unwrap().result.segments, 326);
}

#[tokio::test]
async fn a_change_is_sent_once_and_what_is_not_known_is_never_called_a_refusal() {
    let unknown = json!({ "type": "errors.http.unavailable", "status": 503, "reason": "outcome_unknown" });
    let page = |status| Reply::file("text/html", b"<h1>no</h1>".to_vec()).with_status(status);
    let refusal = Reply::refusal;
    let cases = [
        ("unknown", Reply::json(503, &unknown)),
        ("unknown", page(502)),
        ("unknown", page(504)),
        ("unknown", Reply::file("application/json", b"{}".to_vec())),
        ("unknown", Reply::file("application/json", b"{".to_vec()).cut()),
        ("stale", refusal(409, "errors.mutations.state_changed")),
        ("refused", page(413)),
        ("refused", refusal(503, "errors.http.unavailable")),
        ("refused", refusal(429, "errors.http.rate_limited")),
    ];
    for (wanted, reply) in cases {
        let node = FakeNode::start();
        node.always(SEND, reply.clone());
        let (_, _, done) = changed(&node, send()).await;
        let came = match done.unwrap_err() {
            NotDone::Unknown(_) => "unknown",
            NotDone::Stale(_) => "stale",
            NotDone::Refused(_) => "refused",
        };
        assert_eq!(came, wanted, "{reply:?}");
        assert_eq!(node.seen_at(SEND).len(), 1, "{reply:?}");
    }
}

#[tokio::test]
async fn a_change_is_not_sent_once_the_session_is_over_and_not_cut_off_when_it_ends() {
    let node = FakeNode::start();
    let session = signed_in(&node).await;
    let preview = session.preview(send()).await.unwrap();
    node.always(SEND, Reply::json(200, &sent()).late(Duration::from_millis(300)));
    let (applying, other) = (session.clone(), preview.clone());
    let applying = tokio::spawn(async move { applying.apply(preview).await });
    while node.seen_at(SEND).is_empty() {
        assert!(!applying.is_finished(), "it never arrived");
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    session.logout().await.unwrap();
    assert!(applying.await.unwrap().is_ok(), "it is told how it ended all the same");
    assert_eq!(session.apply(other).await, Err(NotDone::Refused(Failure::Ended)));
    assert_eq!(session.preview(send()).await, Err(Failure::Ended));
    assert_eq!(node.seen_at(SEND).len(), 1);

    // a change refused for its login ends the session as a read does
    let node = FakeNode::start();
    let session = signed_in(&node).await;
    let preview = session.preview(send()).await.unwrap();
    node.always(SEND, Reply::refusal(401, "errors.auth.unauthenticated"));
    assert!(matches!(session.apply(preview).await, Err(NotDone::Refused(_))));
    assert_eq!(session.over().await.unwrap().status, 401);
}

#[tokio::test]
async fn a_change_that_never_left_is_not_unknown() {
    let node = FakeNode::start();
    let preview = signed_in(&node).await.preview(send()).await.unwrap();
    let nobody = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let origin = Origin::new(&format!("http://{}", nobody.local_addr().unwrap()), Plaintext::ThisMachine).unwrap();
    drop(nobody);
    let session = Node::new(origin, "test", Authorities::default()).unwrap().without_login();
    let done = session.apply(preview).await;
    assert!(matches!(done, Err(NotDone::Refused(Failure::Unreachable(_)))), "{done:?}");
}

fn sent() -> Value {
    fake_node::changes("orders").into_iter().find(|(path, _)| path == SEND).unwrap().1
}

#[test]
fn there_are_three_changes_and_no_more() {
    let generated = include_str!("../src/generated/api.rs");
    let changes: Vec<_> = generated.lines().filter(|line| line.starts_with("impl Mutation for ")).collect();
    let named = ["SendRecord", "BindTopicPolicy", "DeleteTopic"].map(|name| format!("impl Mutation for {name} {{"));
    assert_eq!(changes, named);
}

#[tokio::test]
async fn every_example_of_the_document_reads_into_its_type() {
    let node = FakeNode::start();
    let session = signed_in(&node).await;
    let topic = || "orders".to_owned();
    session.read(&api::GetMe).await.unwrap();
    assert_eq!(session.read(&api::GetCluster).await.unwrap().coverage().unanswered_coordinators, 0);
    session.read(&api::ListFlags).await.unwrap().coverage();
    session.read(&api::ListSignals).await.unwrap().coverage();
    session.read(&api::ListPolicies).await.unwrap().coverage();
    session.read(&api::GetMetricsHistory::default()).await.unwrap().coverage();
    session.read(&api::GetTopicPolicy { topic: topic() }).await.unwrap().coverage();
    let group = api::GetGroup { group: "g".into(), topic: topic(), time_lag: Some(api::GetGroupTimeLag::True) };
    assert!(session.read(&group).await.unwrap().coverage().sampled_at.is_some());
    session.read(&api::GetRecord { topic: topic(), cursor: "c".into() }).await.unwrap().coverage();
    // two pages of each listing: the examples say there are more, or that there are not
    session.list(&api::ListProducers::default(), 2).await.unwrap();
    session.list(&api::ListVnodes::default(), 2).await.unwrap();
    session.list(&api::ListTopics::default(), 2).await.unwrap();
    session.list(&api::ListRanges { topic: topic(), ..api::ListRanges::default() }, 2).await.unwrap();
    let segments =
        session.list(&api::ListSegments { topic: topic(), ..api::ListSegments::default() }, 2).await.unwrap();
    session.list(&api::ListGroups::default(), 2).await.unwrap();
    session.list(&api::ListSessions::default(), 2).await.unwrap();
    session.list(&api::ListUsers::default(), 2).await.unwrap();
    session.list(&api::ListLockouts::default(), 2).await.unwrap();
    session.list(&api::ListBlockedRanges::default(), 2).await.unwrap();
    // a number no float holds stays exact
    assert!(segments.rows.iter().any(|segment| segment.start_offset == 9_007_199_254_740_993));

    let seen = node.seen();
    for (path, _) in fake_node::examples() {
        // the token of a browser's form, and the audit, which only the web console lists
        let unread = path == "/csrf" || path.starts_with("/api/v1/audit");
        let read = unread || seen.iter().any(|seen| fake_node::matches(&path, &seen.path));
        assert!(read, "this client has no type for {path}, or nothing here reads it");
    }
}

#[test]
fn a_word_newer_than_this_client_is_kept_and_not_refused() {
    let state = json!({ "username": "a", "permissions": [], "role": "superuser", "effective_role": null, "created_at": null, "acls": [] });
    let user: api::User = serde_json::from_str(&state.to_string()).unwrap();
    assert_eq!(user.role, Some(api::Role::Other("superuser".into())));
    assert_eq!(user.role.unwrap().word(), "superuser");
    assert_eq!(api::Role::ALL.len(), 3);
    assert_eq!(format!("{}|{:>7}", api::Role::Other("a\x1b".into()), api::Role::Admin), "a\u{fffd}|  admin");
}

#[test]
fn a_policy_field_holds_what_it_holds() {
    use malachi_client::wire::Plain;
    let fields = r#"{"a":18446744073709551615,"b":"x","c":["y"],"d":null,"e":-1}"#;
    let fields: api::PolicyFields = serde_json::from_str(fields).unwrap();
    assert_eq!(fields["a"], Plain::Int(u64::MAX.into()));
    assert_eq!(fields["b"], Plain::Text("x".into()));
    assert_eq!(fields["c"], Plain::List(vec!["y".into()]));
    assert_eq!(fields["d"], Plain::Null);
    assert_eq!(fields["e"], Plain::Int(-1));
    assert!(serde_json::from_str::<api::PolicyFields>(r#"{"a":{}}"#).unwrap_err().to_string().contains("whole number"));
}

#[test]
fn what_goes_in_an_address_is_encoded() {
    let request = api::GetRecord { topic: "a/b c?&é".into(), cursor: "1.2~x".into() };
    assert_eq!(request.address().as_str(), "/api/v1/topics/a%2Fb%20c%3F%26%C3%A9/records/1.2~x");
    let query = api::SearchRecords {
        topic: "orders".into(),
        seek: Some(api::SearchRecordsSeek::AtCursor),
        key: Some("a&b=c".into()),
        cursor: Some(String::new()),
        limit: Some(5),
        ..api::SearchRecords::default()
    };
    assert_eq!(query.address().as_str(), "/api/v1/records?topic=orders&seek=at_cursor&key=a%26b%3Dc&limit=5");
}

#[tokio::test]
async fn a_session_the_node_ended_stops_everything_at_once_and_says_why() {
    let node = FakeNode::start();
    let session = signed_in(&node).await;
    let mut stream = session.open(&api::OpenStream, None).await.unwrap().unwrap();
    assert!(matches!(stream.next().await, Ok(Some(_))));
    until_node(&node, "the stream is open", |node| node.open() == 1).await;
    node.next("/api/v1/me", [Reply::refusal(401, "errors.auth.session_expired")]);
    let (read, stopped) = tokio::join!(session.read(&api::GetMe), stream.next());
    assert_eq!(read.unwrap_err().status(), Some(401));
    assert_eq!(stopped, Err(Failure::Ended));
    assert_eq!(session.over().await.unwrap().kind.raw(), "errors.auth.session_expired");
    let before = node.seen().len();
    assert_eq!(session.read_again(&api::GetMe).await, Err(Failure::Ended));
    assert_eq!(session.logout().await, Ok(()));
    assert_eq!(node.seen().len(), before);
    drop(stream);
    until_node(&node, "the stream is closed", |node| node.open() == 0).await;
}

#[tokio::test]
async fn what_is_not_an_answer_of_the_api_is_told_apart() {
    let node = FakeNode::start();
    let session = signed_in(&node).await;
    node.next(
        "/api/v1/me",
        [
            Reply::file("text/html", b"<h1>Bad gateway</h1>".to_vec()).with_status(502),
            Reply::file("application/json", b"{\"username\": 1".to_vec()),
            Reply::file("application/json", b"{".to_vec()).cut(),
            Reply::json(302, &json!({})).with_header("location", format!("{}/api/v1/me", node.origin())),
        ],
    );
    let failures = [(); 4].map(|()| session.read(&api::GetMe));
    let [proxy, garbage, cut, redirect] = failures;
    assert_eq!(proxy.await, Err(Failure::status_only(502)));
    assert!(matches!(garbage.await, Err(Failure::Unreadable(_))));
    assert!(matches!(cut.await, Err(Failure::Unreachable(_))));
    assert_eq!(redirect.await, Err(Failure::status_only(302)));
    // a redirect is not followed: the session would go with it
    assert_eq!(node.seen_at("/api/v1/me").len(), 4);

    let nowhere =
        Node::new(Origin::new("http://127.0.0.1:1", Plaintext::ThisMachine).unwrap(), "test", Authorities::default())
            .unwrap();
    let Err(Failure::Unreachable(why)) = nowhere.redeem("a", "b").await else { panic!() };
    assert!(why.to_lowercase().contains("refused"), "{why}");
}

/// A node that serves HTTPS as `localhost`, with a certificate a CA of its own signed: its address, and that CA in PEM.
fn https_node() -> (String, String) {
    use std::io::{Read as _, Write as _};
    use std::sync::Arc;

    use rcgen::{BasicConstraints, CertificateParams, IsCa, Issuer, KeyPair};
    use rustls::pki_types::PrivatePkcs8KeyDer;

    let mut params = CertificateParams::new(Vec::new()).unwrap();
    params.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
    let key = KeyPair::generate().unwrap();
    let authority = params.self_signed(&key).unwrap().pem();
    let issuer = Issuer::new(params, key);
    let key = KeyPair::generate().unwrap();
    let leaf = CertificateParams::new(vec!["localhost".to_owned()]).unwrap().signed_by(&key, &issuer).unwrap();
    let provider = Arc::new(rustls::crypto::aws_lc_rs::default_provider());
    let config = rustls::ServerConfig::builder_with_provider(provider)
        .with_safe_default_protocol_versions()
        .unwrap()
        .with_no_client_auth()
        .with_single_cert(vec![leaf.der().clone()], PrivatePkcs8KeyDer::from(key.serialize_der()).into())
        .unwrap();
    let config = Arc::new(config);

    let listener = std::net::TcpListener::bind(("127.0.0.1", 0)).unwrap();
    let port = listener.local_addr().unwrap().port();
    std::thread::spawn(move || {
        for socket in listener.incoming() {
            let connection = rustls::ServerConnection::new(config.clone()).unwrap();
            let mut stream = rustls::StreamOwned::new(connection, socket.unwrap());
            // a client that does not trust the certificate goes away here
            if stream.read(&mut [0; 4096]).is_ok_and(|read| read > 0) {
                let body = json!({ "s": "ok", "token": TOKEN }).to_string();
                let head = "HTTP/1.1 200 OK\r\ncontent-type: application/json\r\nconnection: close\r\n";
                let _ = write!(stream, "{head}content-length: {}\r\n\r\n{body}", body.len());
                stream.conn.send_close_notify();
                let _ = stream.flush();
            }
        }
    });
    (format!("https://localhost:{port}"), authority)
}

#[tokio::test]
async fn a_node_is_known_by_the_authority_given_and_refused_without_it() {
    let (address, authority) = https_node();
    let (_, another) = https_node();
    let redeem = async |address: &str, authorities: Authorities| {
        let origin = Origin::new(address, Plaintext::ThisMachine).unwrap();
        Node::new(origin, "test", authorities).unwrap().redeem("a", "b").await
    };
    let trusting = |pem: &str| Authorities::from_pem(pem.as_bytes()).unwrap();

    redeem(&address, trusting(&authority)).await.unwrap();
    // one of several in the file is enough
    redeem(&address, trusting(&format!("{another}{authority}"))).await.unwrap();

    // a certificate of an authority nobody named, of another one, and for another name
    let elsewhere = address.replace("localhost", "127.0.0.1");
    for (address, authorities) in
        [(&address, Authorities::default()), (&address, trusting(&another)), (&elsewhere, trusting(&authority))]
    {
        let refused = redeem(address, authorities).await;
        assert!(matches!(refused, Err(Failure::Untrusted(_))), "{address}: {refused:?}");
    }
}

#[test]
fn a_file_without_a_certificate_names_no_authority() {
    let key = "-----BEGIN PRIVATE KEY-----\nMA==\n-----END PRIVATE KEY-----\n";
    for wrong in ["", "not a certificate", key, "-----BEGIN CERTIFICATE-----\n!\n-----END CERTIFICATE-----\n"] {
        assert_eq!(Authorities::from_pem(wrong.as_bytes()).unwrap_err(), NoAuthority, "{wrong}");
    }
}

#[tokio::test]
async fn a_file_is_read_whole_or_not_at_all() {
    let node = FakeNode::start();
    let session = signed_in(&node).await;
    let path = "/api/v1/topics/a/records/c/value";
    node.always(path, Reply::file("application/octet-stream", vec![0, 159, 146, 150]));
    let request = api::GetRecordValue { topic: "a".into(), cursor: "c".into() };
    assert_eq!(session.download(&request, 4).await, Ok(vec![0, 159, 146, 150]));
    assert_eq!(session.download(&request, 3).await, Err(Failure::TooLong(3)));
}

#[tokio::test]
async fn a_failure_that_passes_is_waited_out() {
    let node = FakeNode::start();
    let session = signed_in(&node).await;
    let busy = || Reply::json(429, &json!({ "type": "errors.http.rate_limited", "status": 429, "retry_after_ms": 5 }));
    node.next("/api/v1/me", [busy(), Reply::refusal(503, "errors.http.unavailable")]);
    session.read_again(&api::GetMe).await.unwrap();
    assert_eq!(node.seen_at("/api/v1/me").len(), 3);
    node.next("/api/v1/me", [busy(), busy(), busy()]);
    assert_eq!(session.read_again(&api::GetMe).await.unwrap_err().status(), Some(429));
    assert_eq!(node.seen_at("/api/v1/me").len(), 6);
}

#[tokio::test]
async fn a_listing_is_its_pages_one_after_another() {
    let node = FakeNode::start();
    let session = signed_in(&node).await;
    let page = |name: &str, next: &str, silent: &[&str]| {
        let topic = fake_node::snapshot()["topics"][0].clone();
        let mut group = json!({ "group": name, "topic": topic["name"], "coordinator": null, "generation": 1, "committed_ranges": 0, "epoch": 1, "members": 0 });
        group["group"] = name.into();
        Reply::json(
            200,
            &json!({
                "groups": [group], "total": { "count": 3, "relation": "eq" }, "next_page_token": next, "complete": silent.is_empty(),
                "sampled_at": "2026-12-28T12:00:00Z", "stale": false, "unanswered_coordinators": 0, "unanswered_nodes": silent, "unsupported_nodes": [],
            }),
        )
    };
    let pages = || [page("a", "t1", &["n2"]), page("b", "t/2", &["n2", "n3"]), page("c", "", &[])];
    node.next("/api/v1/groups", pages());
    let request = api::ListGroups { page_size: Some(1), ..api::ListGroups::default() };
    let all = session.list(&request, 9).await.unwrap();
    let names: Vec<_> = all.rows.iter().map(|group| group.group.raw()).collect();
    assert_eq!((names, all.pages, all.has_more), (vec!["a", "b", "c"], 3, false));
    assert_eq!(all.coverage.unanswered_nodes, ["n2".into(), "n3".into()]);
    let queries: Vec<_> = node.seen_at("/api/v1/groups").into_iter().map(|seen| seen.query).collect();
    assert_eq!(queries, ["page_size=1", "page_size=1&page_token=t1", "page_size=1&page_token=t%2F2"]);

    let [one, two, _] = pages();
    node.next("/api/v1/groups", [one, two]);
    let some = session.list(&request, 2).await.unwrap();
    assert!(some.pages == 2 && some.has_more && some.can_grow());
    node.next("/api/v1/groups", [Reply::refusal(404, "errors.http.not_found")]);
    assert_eq!(session.list(&request, 1).await.unwrap_err().status(), Some(404));
}

#[test]
fn a_coverage_is_as_good_as_its_worst_page() {
    let cluster = fake_node::examples().into_iter().find(|(path, _)| path == "/api/v1/cluster").unwrap().1;
    let mut cluster: api::Cluster = serde_json::from_str(&cluster.to_string()).unwrap();
    cluster.membership.state = api::SampleStateState::Unavailable;
    let unread = cluster.coverage();
    assert!(unread.membership_unread);
    let whole = malachi_client::wire::Coverage::whole();
    let merged = whole.clone().and(unread);
    assert!(merged.membership_unread && merged.complete);
    assert_eq!(whole.clone().and(whole.clone()), whole);
}

fn overview(changed: &Value, removed: &Value) -> Value {
    json!({ "system": { "run_queue": 3 }, "topics": { "changed": changed, "removed": removed } })
}

/// Applies changes until `done`, which has to come.
async fn until(live: &mut Live, changes: &mut mpsc::Receiver<live::Change>, done: impl Fn(&Live) -> bool) {
    while !done(live) {
        live.apply(changes.recv().await.expect("the live view ended"), std::time::Instant::now());
    }
}

#[tokio::test]
async fn the_live_view_is_taken_up_again_from_its_last_event() {
    let node = FakeNode::start();
    let session = signed_in(&node).await;
    let first = Reply::events(&[("e.6", "snapshot", fake_node::snapshot()), ("e.7", "of the future", json!({}))]);
    let gap = json!({ "type": "gap", "from": "e.6", "to": "f.1", "dropped": null, "reason": "unknown" });
    // a stream lost between a gap and its snapshot asks again from before the gap
    let lost = Reply::events(&[("f.1", "gap", gap.clone())]);
    let gone = overview(&json!([]), &json!([fake_node::snapshot()["topics"][0]["name"]]));
    let repaired =
        Reply::events(&[("f.1", "gap", gap), ("f.1", "snapshot", fake_node::snapshot()), ("f.2", "overview", gone)]);
    let quick = Reply::file("text/event-stream", b"retry: 1\n\n".to_vec());
    node.next("/api/v1/stream", [quick, first, lost, repaired.held()]);

    let (pause, paused) = watch::channel(false);
    let (send, mut changes) = mpsc::channel(8);
    let following = tokio::spawn(live::follow(session.clone(), paused, send));
    let mut live = Live::default();
    until(&mut live, &mut changes, |live| live.system.get("run_queue") == Some(&Some(3.0))).await;
    assert_eq!(live.status, Status::Live);
    assert!(live.gap.is_some() && live.loaded && live.available && live.updated_at.is_some());
    let all = fake_node::snapshot()["topics"].as_array().unwrap().len();
    assert_eq!(live.topics.len(), all - 1);
    let resumed: Vec<_> =
        node.seen_at("/api/v1/stream").iter().map(|seen| seen.headers.get("last-event-id").cloned()).collect();
    assert_eq!(resumed, [None, None, Some("e.6".to_owned()), Some("e.6".to_owned())]);

    // paused, it holds no connection and keeps what it knows
    pause.send(true).unwrap();
    until(&mut live, &mut changes, |live| live.status == Status::Paused).await;
    until_node(&node, "the stream is closed", |node| node.open() == 0).await;
    assert_eq!(live.topics.len(), all - 1);
    pause.send(false).unwrap();
    until(&mut live, &mut changes, |live| live.status == Status::Live).await;
    assert_eq!(node.seen_at("/api/v1/stream").last().unwrap().headers["last-event-id"], "f.2");
    session.logout().await.unwrap();
    until(&mut live, &mut changes, |live| live.status == Status::Disconnected).await;
    following.await.unwrap();
}

/// Whether the live view gives up, or waits to ask again.
#[derive(Debug, PartialEq)]
enum Then {
    Ends,
    Waits,
}

/// Every status the live view goes through in a little while, and whether it had ended by then.
async fn statuses(session: Session) -> (Vec<Status>, Then) {
    let (_pause, paused) = watch::channel(false);
    let (send, mut changes) = mpsc::channel(8);
    let ended = tokio::time::timeout(Duration::from_secs(1), live::follow(session, paused, send)).await;
    let mut statuses = Vec::new();
    while let Some(change) = changes.recv().await {
        let live::Change::Status(status) = change else { panic!("{change:?}") };
        statuses.push(status);
    }
    (statuses, if ended.is_ok() { Then::Ends } else { Then::Waits })
}

#[tokio::test]
async fn a_refused_role_is_final_and_a_full_node_is_not_asked_again_at_once() {
    let node = FakeNode::start();
    let session = signed_in(&node).await;
    let refused = || vec![Status::Connecting, Status::Disconnected];
    for (refusal, then) in [
        (Reply::refusal(403, "errors.auth.missing_role"), Then::Ends),
        (Reply::refusal(429, "errors.streams.limit_reached"), Then::Waits),
    ] {
        node.next("/api/v1/stream", [refusal]);
        assert_eq!(statuses(session.clone()).await, (refused(), then));
    }
    assert_eq!(node.seen_at("/api/v1/stream").len(), 2);
    drop(node);
    session.logout().await.unwrap_or_default();
    assert_eq!(statuses(session).await, (refused(), Then::Ends));
}

#[test]
fn a_node_that_could_not_read_its_topics_has_not_said_there_are_none() {
    let event = |name: &str, data: Value| {
        use malachi_client::wire::Event as _;
        live::Change::Event(api::OpenStreamEvent::parse(name, &data.to_string()).unwrap().unwrap())
    };
    let now = std::time::Instant::now();
    let mut live = Live::default();
    live.apply(event("snapshot", json!({ "system": {}, "topics": [], "available": false })), now);
    assert!(!live.loaded && !live.available);
    live.apply(event("overview", overview(&json!([]), &json!([]))), now);
    assert!(live.loaded && live.available && live.topics.is_empty());
    live.apply(event("error", json!({ "type": "errors.http.unavailable" })), now);
    assert!(!live.available);
}

#[test]
fn a_node_is_down_only_while_its_stream_is_open_and_it_says_so() {
    let event = |name: &str, data: Value| {
        use malachi_client::wire::Event as _;
        live::Change::Event(api::OpenStreamEvent::parse(name, &data.to_string()).unwrap().unwrap())
    };
    let with = |mut data: Value, failing: &[&str]| {
        data["serving"] = fake_node::serving(failing);
        data
    };
    let nothing = || overview(&json!([]), &json!([]));
    let error = || json!({ "type": "errors.http.unavailable" });
    let now = std::time::Instant::now();
    let mut live = Live::default();
    live.apply(live::Change::Status(Status::Live), now);
    live.apply(event("snapshot", json!({ "system": {}, "topics": [], "available": true, "serving": null })), now);
    assert!(live.serving.is_none() && live.down().is_none());
    for (change, down) in [
        (event("overview", with(nothing(), &[])), None),
        (event("error", error()), None),
        (event("error", with(error(), &["broker", "control_plane"])), Some("broker")),
        // what it does not say again still stands
        (event("error", error()), Some("broker")),
        (event("overview", nothing()), Some("broker")),
        (event("overview", with(nothing(), &["active_segments"])), Some("active_segments")),
    ] {
        live.apply(change, now);
        assert_eq!(live.down().map(|(_, check)| check.word()), down);
    }
    live.apply(live::Change::Status(Status::Reconnecting), now);
    assert!(live.down().is_none());
}

fn data(cursors: &[&str]) -> Value {
    let record = |cursor: &&str| json!({ "range": 0, "cursor": cursor, "timestamp": null, "timestamp_ms": u64::MAX, "key": null, "headers": [], "size": 1, "value": null, "too_large": false });
    json!({ "records": cursors.iter().map(record).collect::<Vec<_>>() })
}

fn done(reason: &str, next: &str) -> Value {
    json!({ "matching": 1, "scanned": 10, "consumed_bytes": 100, "elapsed_ms": 5, "next": next, "reason": reason, "approximate": false })
}

/// Runs a search until it stops running, waiting nothing between attempts. Answers how many it took.
async fn search(session: &Session, scan: &mut Scan) -> usize {
    let mut attempts = 0;
    while let Some(attempt) = scan.attempt() {
        attempts += 1;
        let (send, mut changes) = mpsc::channel(8);
        let running = tokio::spawn(scan::run(session.clone(), attempt, send));
        while let Some(change) = changes.recv().await {
            scan.apply(change);
        }
        running.await.unwrap();
    }
    attempts
}

fn cursors(scan: &Scan) -> Vec<String> {
    let cursor = |row: &Row| match row {
        Row::Record(record) => record.cursor.to_string(),
        Row::Gap(gap) => format!("gap {}", gap.from),
        Row::Seam(seam) => format!("seam {}", seam.range),
    };
    scan.rows.iter().map(cursor).collect()
}

fn query() -> api::SearchRecords {
    api::SearchRecords {
        topic: "orders".into(),
        seek: Some(api::SearchRecordsSeek::Earliest),
        limit: Some(3),
        ..api::SearchRecords::default()
    }
}

fn queries(node: &FakeNode) -> Vec<(String, Option<String>)> {
    let seen = node.seen_at("/api/v1/records").into_iter();
    seen.map(|seen| (seen.query, seen.headers.get("last-event-id").cloned())).collect()
}

const RECORDS: &str = "/api/v1/records";

#[tokio::test]
async fn a_page_that_is_full_gives_way_to_the_next_one() {
    let node = FakeNode::start();
    let session = signed_in(&node).await;
    let gap = json!({ "range": 0, "from": "0", "to": null, "dropped": null, "exact": false, "reason": "expired" });
    let phase = json!({ "ranges": [0, 1], "seeking": true });
    node.next(
        RECORDS,
        [
            Reply::events(&[
                ("a.9", "phase", phase),
                ("a.3", "gap", gap),
                ("a.0", "data", data(&["1", "2", "3"])),
                ("end", "done", done("limit", "n1")),
            ]),
            Reply::events(&[
                ("b.3", "seam", json!({ "range": 0, "opened": [1, 2] })),
                ("b.2", "data", data(&["4"])),
                ("end", "done", done("exhausted", "n2")),
            ]),
        ],
    );
    assert!(!Scan::default().proceed() && !Scan::default().has_more());
    let mut scan = Scan::start(query());
    assert!(!scan.proceed());
    search(&session, &mut scan).await;
    assert_eq!(scan.status, scan::Status::Done(api::ScanDoneReason::Limit));
    assert_eq!(cursors(&scan), ["gap 0", "1", "2", "3"]);
    assert!(scan.has_more() && scan.phase.as_ref().unwrap().seeking);
    assert!(scan.proceed());
    search(&session, &mut scan).await;
    assert_eq!(cursors(&scan), ["seam 0", "4"]);
    assert_eq!((scan.matching, scan.totals.scanned, scan.has_more()), (1, 10, false));
    assert_eq!(queries(&node)[1], ("topic=orders&limit=3&next=n1".to_owned(), None));
}

#[tokio::test]
async fn a_search_that_ended_early_goes_on_in_the_same_page() {
    let node = FakeNode::start();
    let session = signed_in(&node).await;
    node.next(
        RECORDS,
        [
            Reply::events(&[
                ("a.2", "data", data(&["1"])),
                ("a.2", "progress", done("", "")),
                ("end", "done", done("scan_budget", "n1")),
            ]),
            Reply::events(&[
                ("b.0", "data", data(&["2", "3"])),
                ("end", "error", json!({ "type": "errors.records.read_failed", "next": "n2" })),
            ]),
        ],
    );
    let mut scan = Scan::start(query());
    search(&session, &mut scan).await;
    assert!(scan.proceed());
    search(&session, &mut scan).await;
    assert_eq!(cursors(&scan), ["1", "2", "3"]);
    assert_eq!(scan.status, scan::Status::Failed(scan::Trouble::Midway("errors.records.read_failed".into())));
    assert_eq!(queries(&node)[1].0, "topic=orders&limit=2&next=n1");
    assert_eq!(scan.totals, scan::Totals { scanned: 10, consumed: 100, elapsed_ms: 5 });
}

#[tokio::test]
async fn a_connection_that_breaks_is_taken_up_again_and_not_for_ever() {
    let node = FakeNode::start();
    let session = signed_in(&node).await;
    node.next(
        RECORDS,
        [
            Reply::events(&[("a.2", "data", data(&["1"]))]),
            Reply::events(&[("b.1", "data", data(&["2"]))]).cut(),
            Reply::events(&[]),
        ],
    );
    let mut scan = Scan::start(query());
    assert_eq!(search(&session, &mut scan).await, 3);
    assert!(matches!(scan.status, scan::Status::Failed(scan::Trouble::Failure(Failure::Unreachable(_)))));
    assert_eq!(cursors(&scan), ["1", "2"]);
    let resumed: Vec<_> = queries(&node).into_iter().map(|(_, last)| last).collect();
    assert_eq!(resumed, [None, Some("a.2".to_owned()), Some("b.1".to_owned())]);
    node.next(RECORDS, [Reply::refusal(404, "errors.records.not_found")]);
    let mut scan = Scan::start(query());
    assert_eq!(search(&session, &mut scan).await, 1);
}

#[tokio::test]
async fn a_full_page_whose_ending_was_lost_is_done() {
    let node = FakeNode::start();
    let session = signed_in(&node).await;
    node.next(
        RECORDS,
        [
            Reply::events(&[("a.0", "data", data(&["1", "2", "3"]))]),
            Reply::json(204, &json!({})),
            Reply::events(&[("end", "done", done("exhausted", "n"))]),
        ],
    );
    let mut scan = Scan::start(query());
    search(&session, &mut scan).await;
    assert_eq!(scan.status, scan::Status::Done(api::ScanDoneReason::Limit));
    scan.proceed();
    search(&session, &mut scan).await;
    assert_eq!(queries(&node)[2], ("topic=orders&limit=3&next=a".to_owned(), None));
}

#[tokio::test]
async fn a_search_stopped_leaves_the_node_and_goes_on_from_there() {
    let node = FakeNode::start();
    let session = signed_in(&node).await;
    node.next(
        RECORDS,
        [
            Reply::events(&[("b.2", "data", data(&["1"]))]).held(),
            Reply::events(&[("c.1", "data", data(&["2"])), ("end", "done", done("exhausted", "n"))]),
        ],
    );
    let mut scan = Scan::start(query());
    let (send, mut changes) = mpsc::channel(8);
    let running = tokio::spawn(scan::run(session.clone(), scan.attempt().unwrap(), send));
    let first = changes.recv().await.unwrap();
    scan.apply(first.clone());
    scan.stop();
    running.abort();
    until_node(&node, "the search is dropped", |node| node.open() == 0).await;
    // what was still on its way is not shown, since it will be asked for again
    scan.apply(first);
    assert_eq!((cursors(&scan), scan.attempt()), (vec!["1".to_owned()], None));
    assert!(scan.has_more() && scan.proceed());
    search(&session, &mut scan).await;
    assert_eq!(cursors(&scan), ["1", "2"]);
    assert_eq!(queries(&node)[1], ("topic=orders&seek=earliest&limit=3".to_owned(), Some("b.2".to_owned())));
}

#[tokio::test]
async fn a_connection_silent_for_three_heartbeats_is_dropped_and_opened_again() {
    let node = FakeNode::start();
    let session = signed_in(&node).await;
    let (pause, paused) = watch::channel(false);
    let (send, mut changes) = mpsc::channel(8);
    // before the first heartbeat is waited for, which is sooner than this hears of the snapshot
    let before = tokio::time::Instant::now();
    let following = tokio::spawn(live::follow(session, paused, send));
    let mut live = Live::default();
    until(&mut live, &mut changes, |live| live.loaded).await;
    // with nothing on its way, the clock runs ahead to the next thing that waits for it
    tokio::time::pause();
    until(&mut live, &mut changes, |live| live.status == Status::Reconnecting).await;
    assert!(before.elapsed() >= Duration::from_secs(45));
    tokio::time::resume();
    pause.send(true).unwrap();
    until(&mut live, &mut changes, |live| live.status == Status::Paused).await;
    // nobody can lift the pause any more
    drop(pause);
    following.await.unwrap();
}

#[tokio::test]
async fn a_live_view_nobody_watches_ends() {
    let node = FakeNode::start();
    let session = signed_in(&node).await;
    let (_pause, paused) = watch::channel(false);
    let (send, changes) = mpsc::channel(1);
    drop(changes);
    live::follow(session, paused, send).await;
    assert_eq!(node.seen_at("/api/v1/stream").len(), 0);
}

/// Lets the clock run ahead once `path` was asked `times` times: from then on only the clock can end the wait.
async fn skip_ahead_after(node: &FakeNode, path: &str, times: usize) {
    until_node(node, "the request arrived", |node| node.seen_at(path).len() == times).await;
    tokio::time::pause();
}

#[tokio::test]
async fn a_search_the_node_goes_silent_on_is_asked_again_and_then_given_up() {
    // before its first word, and after it
    for silent in [Reply::silence(), Reply::events(&[("b.2", "data", data(&["1"]))]).held()] {
        let node = FakeNode::start();
        let session = signed_in(&node).await;
        node.always(RECORDS, silent);
        let mut scan = Scan::start(query());
        let ((), attempts) = tokio::join!(skip_ahead_after(&node, RECORDS, 1), search(&session, &mut scan));
        assert_eq!(attempts, 3);
        assert!(matches!(scan.status, scan::Status::Failed(scan::Trouble::Failure(Failure::Unreachable(_)))));
        tokio::time::resume();
        until_node(&node, "no connection is left", |node| node.open() == 0).await;
    }
}

#[tokio::test]
async fn a_file_that_stops_coming_is_given_up() {
    let path = "/api/v1/topics/a/records/c/value";
    let request = api::GetRecordValue { topic: "a".into(), cursor: "c".into() };
    for silent in [Reply::silence(), Reply::file("application/octet-stream", b"half".to_vec()).held()] {
        let node = FakeNode::start();
        let session = signed_in(&node).await;
        node.always(path, silent);
        let ((), read) = tokio::join!(skip_ahead_after(&node, path, 1), session.download(&request, 100));
        tokio::time::resume();
        assert!(matches!(read, Err(Failure::Unreachable(_))), "{read:?}");
    }
}
