//! Signing in through the browser: the operator approves on the node's own page, with the login they already have
//! there, and a code comes back. No password and no token is ever typed here, nor read from the command line.
//!
//! The code comes back to a port of this machine, or is pasted when the browser is on another one. It is of use only
//! to the holder of the verifier, which never leaves this process but to redeem it (RFC 7636, S256).

use std::net::Ipv4Addr;
use std::time::Duration;

use base64::Engine as _;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use sha2::{Digest as _, Sha256};
use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
use tokio::net::{TcpListener, TcpStream};
use tokio::task::JoinSet;
use zeroize::Zeroizing;

use crate::http::Origin;
use crate::wire::Address;

/// What a browser sends before the body: more is not a browser coming back from the node.
const LONGEST_HEAD: usize = 8 * 1024;
const HEAD_WITHIN: Duration = Duration::from_secs(5);
/// Connections read at once, so a program of this machine that opens many and says nothing holds no more than these.
const AT_ONCE: usize = 16;

/// One login under way.
pub struct Login {
    verifier: Zeroizing<String>,
    state: String,
}

impl std::fmt::Debug for Login {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Login").finish_non_exhaustive()
    }
}

impl Login {
    /// Starts a login, with a verifier nobody has seen.
    ///
    /// # Errors
    /// When the system has no randomness to give.
    pub fn new() -> Result<Self, getrandom::Error> {
        Ok(Self { verifier: Zeroizing::new(unguessable()?), state: unguessable()? })
    }

    /// What redeems the code.
    #[must_use]
    pub fn verifier(&self) -> &str {
        &self.verifier
    }

    /// The page where the operator approves. With a `port` the browser comes back to it; with none the page shows the
    /// code, to be pasted.
    #[must_use]
    pub fn page(&self, origin: &Origin, port: Option<u16>) -> String {
        let challenge = URL_SAFE_NO_PAD.encode(Sha256::digest(self.verifier.as_bytes()));
        let address = Address::default().literal("/authorize-cli").query("challenge", Some(challenge));
        origin.at(address.query("state", Some(&self.state)).query("port", port).as_str())
    }

    /// Reads what the operator pasted, or nothing when it cannot be a code.
    #[must_use]
    pub fn pasted(text: &str) -> Option<Zeroizing<String>> {
        let text = text.trim();
        is_code(text).then(|| Zeroizing::new(text.to_owned()))
    }
}

fn unguessable() -> Result<String, getrandom::Error> {
    let mut bytes = Zeroizing::new([0; 32]);
    getrandom::fill(&mut *bytes)?;
    Ok(URL_SAFE_NO_PAD.encode(*bytes))
}

fn is_code(text: &str) -> bool {
    (16..=256).contains(&text.len()) && text.bytes().all(|byte| byte.is_ascii_alphanumeric() || b"-_".contains(&byte))
}

/// Waits on this machine for the browser to come back.
#[derive(Debug)]
pub struct Callback {
    listener: TcpListener,
    port: u16,
}

impl Callback {
    /// Listens on a free port that only this machine reaches.
    ///
    /// # Errors
    /// When no port can be opened.
    pub async fn listen() -> std::io::Result<Self> {
        let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await?;
        let port = listener.local_addr()?.port();
        Ok(Self { listener, port })
    }

    /// The port to give [`Login::page`].
    #[must_use]
    pub fn port(&self) -> u16 {
        self.port
    }

    /// The code the browser brings, once it does. `said` is what the page left in the browser says. Whatever else
    /// connects is refused and changes nothing: any program of this machine can, and a page of any site can make the
    /// browser try.
    pub async fn code(&self, login: &Login, said: &str) -> Zeroizing<String> {
        let mut open = JoinSet::new();
        loop {
            tokio::select! {
                accepted = self.listener.accept(), if open.len() < AT_ONCE => match accepted {
                    Ok((stream, _)) => {
                        open.spawn(visit(stream, login.state.clone(), said.to_owned()));
                    }
                    // out of file descriptors, most likely: some may be free in a moment
                    Err(_) => tokio::time::sleep(Duration::from_millis(100)).await,
                },
                Some(visited) = open.join_next() => {
                    if let Ok(Some(code)) = visited {
                        return code;
                    }
                }
            }
        }
    }
}

// Answers one connection, and gives the code when it brought one.
async fn visit(mut stream: TcpStream, state: String, said: String) -> Option<Zeroizing<String>> {
    let head = tokio::time::timeout(HEAD_WITHIN, read_head(&mut stream)).await.ok().flatten();
    let code = head.as_deref().and_then(|head| code_in(head, &state));
    let (status, body) = match code {
        Some(_) => ("200 OK", said.as_str()),
        None => ("404 Not Found", ""),
    };
    let answer = format!(
        "HTTP/1.1 {status}\r\ncontent-type: text/plain; charset=utf-8\r\ncontent-length: {}\r\ncache-control: no-store\r\n\
         content-security-policy: default-src 'none'\r\nreferrer-policy: no-referrer\r\nx-content-type-options: nosniff\r\n\
         connection: close\r\n\r\n{body}",
        body.len()
    );
    // The code is good whether or not the browser stays to read the answer.
    let _ = stream.write_all(answer.as_bytes()).await;
    let _ = stream.shutdown().await;
    code
}

async fn read_head(stream: &mut TcpStream) -> Option<Zeroizing<String>> {
    let mut head = Zeroizing::new(Vec::with_capacity(LONGEST_HEAD));
    while !head.windows(4).any(|end| end == b"\r\n\r\n") {
        // the capacity is never outgrown, so no copy of the code is left behind in freed memory
        let mut part = Zeroizing::new([0; 1024]);
        let room = part.len().min(LONGEST_HEAD - head.len());
        let read = stream.read(part.get_mut(..room)?).await.ok()?;
        if read == 0 {
            return None;
        }
        head.extend_from_slice(part.get(..read)?);
    }
    String::from_utf8(std::mem::take(&mut *head)).ok().map(Zeroizing::new)
}

fn code_in(head: &str, state: &str) -> Option<Zeroizing<String>> {
    let target = head.lines().next()?.strip_prefix("GET /callback?")?.strip_suffix(" HTTP/1.1")?;
    let (mut code, mut stated) = (None, None);
    for (name, value) in target.split('&').filter_map(|pair| pair.split_once('=')) {
        match name {
            "code" if code.is_none() => code = Some(value),
            "state" if stated.is_none() => stated = Some(value),
            _ => return None,
        }
    }
    // the state is of one use and nobody is told how close a guess came
    let code = code.filter(|code| is_code(code))?;
    (stated? == state).then(|| Zeroizing::new(code.to_owned()))
}

#[cfg(test)]
mod tests {
    use proptest::prelude::*;

    use super::*;
    use crate::http::Plaintext;

    const CODE: &str = "a-code_of-forty-three-characters-0123456789";

    async fn send(port: u16, request: &str) -> String {
        let mut stream = TcpStream::connect((Ipv4Addr::LOCALHOST, port)).await.unwrap();
        stream.write_all(request.as_bytes()).await.unwrap();
        let mut answer = String::new();
        // a refusal may reset the connection while the rest of a long request is on its way
        let _ = stream.read_to_string(&mut answer).await;
        answer
    }

    #[test]
    fn the_page_carries_the_hash_of_the_verifier_and_never_the_verifier() {
        let login =
            Login { verifier: Zeroizing::new("dBjftJeZ4CVP-mB92K27uhbUJU1p1r_wW1gFWFOEjXk".into()), state: "s".into() };
        let origin = Origin::new("https://node.test:4041", Plaintext::ThisMachine).unwrap();
        // the example of RFC 7636, appendix B
        let page = "https://node.test:4041/authorize-cli?challenge=E9Melhoa2OwvFrEMTJguCHaoeK1t8URWbuGJSstw-cM&state=s";
        assert_eq!(login.page(&origin, None), page);
        assert_eq!(login.page(&origin, Some(40123)), format!("{page}&port=40123"));
        assert!(!format!("{login:?}").contains("dBjf"));
    }

    #[test]
    fn each_login_has_its_own_verifier_and_state() {
        let (one, other) = (Login::new().unwrap(), Login::new().unwrap());
        assert_eq!((one.verifier().len(), one.state.len()), (43, 43));
        assert!(one.verifier() != other.verifier() && one.state != other.state && one.state != one.verifier());
    }

    #[test]
    fn what_is_pasted_is_a_code_or_nothing() {
        assert_eq!(Login::pasted(&format!("  {CODE}\n")).as_deref().map(String::as_str), Some(CODE));
        for wrong in ["", "short", "a code with spaces in it", "http://node/?code=abcdefghijklmnop", &"a".repeat(257)] {
            assert_eq!(Login::pasted(wrong), None, "{wrong}");
        }
    }

    #[tokio::test]
    async fn only_the_browser_that_was_sent_brings_the_code() {
        let callback = Callback::listen().await.unwrap();
        let login = Login::new().unwrap();
        let (port, state) = (callback.port(), login.state.clone());
        let visits = async {
            for wrong in [
                "GET / HTTP/1.1\r\n\r\n".to_owned(),
                format!("GET /callback?code={CODE}&state=another HTTP/1.1\r\n\r\n"),
                format!("GET /callback?code={CODE} HTTP/1.1\r\n\r\n"),
                format!("GET /callback?state={state} HTTP/1.1\r\n\r\n"),
                format!("GET /callback?code=%0a&state={state} HTTP/1.1\r\n\r\n"),
                format!("GET /callback?code={CODE}&code={CODE}&state={state} HTTP/1.1\r\n\r\n"),
                format!("POST /callback?code={CODE}&state={state} HTTP/1.1\r\n\r\n"),
                format!("GET /callback?code={CODE}&state={state} HTTP/1.1\r\nx: {}\r\n\r\n", "x".repeat(LONGEST_HEAD)),
                "\u{1}\u{2}\r\n\r\n".to_owned(),
            ] {
                let answer = send(port, &wrong).await;
                assert!(answer.is_empty() || answer.starts_with("HTTP/1.1 404 "), "{wrong}: {answer}");
            }
            // one that connects and leaves
            drop(TcpStream::connect((Ipv4Addr::LOCALHOST, port)).await.unwrap());
            send(port, &format!("GET /callback?code={CODE}&state={state} HTTP/1.1\r\nhost: 127.0.0.1\r\n\r\n")).await
        };
        let (code, answer) = tokio::join!(callback.code(&login, "Feito, volte ao terminal."), visits);
        assert_eq!(code.as_str(), CODE);
        assert!(answer.starts_with("HTTP/1.1 200 OK\r\n"));
        assert!(answer.ends_with("\r\n\r\nFeito, volte ao terminal."));
        assert!(!answer.contains(CODE));
    }

    proptest! {
        #[test]
        fn a_code_comes_only_with_its_state(
            state in "[A-Za-z0-9_-]{43}",
            stated in prop_oneof!["[A-Za-z0-9_-]{0,43}", "[ -~]{0,20}"],
            line in "\\PC{0,60}",
        ) {
            let with = |stated: &str| format!("GET /callback?code={CODE}&state={stated} HTTP/1.1\r\nhost: a\r\n\r\n");
            let code = code_in(&with(&state), &state);
            prop_assert_eq!(code.as_ref().map(|code| code.as_str()), Some(CODE));
            prop_assert_eq!(code_in(&with(&stated), &state).is_some(), stated == state);
            prop_assert!(code_in(&line, &state).is_none());
            let asked = format!("GET /callback?{line} HTTP/1.1\r\n\r\n");
            prop_assert!(code_in(&asked, &state).is_none());
        }
    }
}
