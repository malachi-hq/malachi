//! The only way to the node: typed `GET`s, and the three requests a login is made of. There is no function here that
//! sends any other method, so nothing built on this crate can change the cluster or commit a position.

use std::fmt;
use std::net::IpAddr;
use std::pin::Pin;
use std::sync::{Arc, OnceLock};
use std::time::Duration;

use futures_util::Stream as Bytes;
use futures_util::StreamExt as _;
use reqwest::header::{ACCEPT, AUTHORIZATION, CONTENT_TYPE, HeaderValue};
use reqwest::{Client, RequestBuilder, Response, StatusCode, Url};
use serde::Deserialize;
use tokio_util::sync::CancellationToken;
use zeroize::Zeroizing;

use crate::failure::Failure;
use crate::generated::api::Problem;
use crate::sse;
use crate::wire::{Download, Event, Read, Request, Stream};

/// The longest answer kept in memory: a page of a thousand rows is far below it.
const LONGEST_ANSWER: usize = 32 * 1024 * 1024;
const CONNECT_WITHIN: Duration = Duration::from_secs(10);
const ANSWER_WITHIN: Duration = Duration::from_secs(30);
/// How long a connection can have nothing at all on it. A node says something every fifteen seconds, if only that it is
/// there, so after three of those the connection is dead, whatever the system thinks.
const SILENCE: Duration = Duration::from_secs(45);

/// Why an address cannot be used.
#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
pub enum BadAddress {
    /// It is not `http://host[:port]` or `https://host[:port]`.
    #[error("not the address of a node")]
    NotANode,
    /// It carries a user name or a password, which would be seen in the process list.
    #[error("an address must not carry credentials")]
    Credentials,
    /// It would send the session in the clear over a network.
    #[error("plain HTTP reaches another machine in the clear")]
    Plaintext,
}

/// Which machines plain HTTP may reach.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Plaintext {
    /// This one alone, where nothing crosses a network.
    ThisMachine,
    /// Any, though the network can then read the session.
    Anywhere,
}

/// A secure connection cannot be made from this machine.
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
#[error("https needs the certificates this machine trusts, and they cannot be read: {0}")]
pub struct NoCertificates(String);

/// Where a node's console answers.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Origin(Url);

impl Origin {
    /// Reads `address`. Plain HTTP is taken only for the machines `plaintext` says.
    ///
    /// # Errors
    /// When it is not the address of a node, carries credentials, or would send the session in the clear.
    pub fn new(address: &str, plaintext: Plaintext) -> Result<Self, BadAddress> {
        let url = Url::parse(address).map_err(|_| BadAddress::NotANode)?;
        if !url.username().is_empty() || url.password().is_some() {
            return Err(BadAddress::Credentials);
        }
        let host = url.host_str().ok_or(BadAddress::NotANode)?;
        let bare = url.path() == "/" && url.query().is_none() && url.fragment().is_none();
        match url.scheme() {
            "http" | "https" if !bare => Err(BadAddress::NotANode),
            "http" if plaintext == Plaintext::ThisMachine && !is_this_machine(host) => Err(BadAddress::Plaintext),
            "http" | "https" => Ok(Self(url)),
            _ => Err(BadAddress::NotANode),
        }
    }

    /// The address of `path`, which starts with a slash.
    #[must_use]
    pub fn at(&self, path: &str) -> String {
        format!("{}{path}", self.0.as_str().trim_end_matches('/'))
    }
}

impl fmt::Display for Origin {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.0.as_str().trim_end_matches('/'))
    }
}

fn is_this_machine(host: &str) -> bool {
    let address = host.trim_start_matches('[').trim_end_matches(']');
    host == "localhost" || address.parse::<IpAddr>().is_ok_and(|address| address.is_loopback())
}

/// A node, before a login.
#[derive(Clone, Debug)]
pub struct Node {
    http: Client,
    origin: Origin,
}

impl Node {
    /// A client of the node at `origin`. `agent` is what the node's list of sessions shows it as.
    ///
    /// # Errors
    /// When the origin is `https` and this machine has no certificates to know the node by.
    pub fn new(origin: Origin, agent: &str) -> Result<Self, NoCertificates> {
        let builder = Client::builder()
            .user_agent(agent)
            .connect_timeout(CONNECT_WITHIN)
            // a proxy or a redirect would be handed the session
            .no_proxy()
            .redirect(reqwest::redirect::Policy::none())
            .referer(false);
        // a machine without certificates still reaches a node that needs none. Trusting nobody asks for none
        let builder = if origin.0.scheme() == "https" { builder } else { builder.tls_certs_only([]) };
        let http = builder.build().map_err(|error| NoCertificates(reason(&error)))?;
        Ok(Self { http, origin })
    }

    /// Where the node is.
    #[must_use]
    pub fn origin(&self) -> &Origin {
        &self.origin
    }

    /// Exchanges the code a browser brought back for a session, which the holder of `verifier` alone can do.
    ///
    /// # Errors
    /// When the node refuses the code or does not answer.
    pub async fn redeem(&self, code: &str, verifier: &str) -> Result<Session, Failure> {
        #[derive(Deserialize)]
        struct Opened {
            token: Zeroizing<String>,
        }

        let body = Zeroizing::new(serde_json::json!({ "code": code, "verifier": verifier }).to_string());
        let answer = answered(self.post("/cli/token", &body)).await?;
        let Opened { token } = parse(&whole(answer).await?)?;
        Session::new(self.clone(), &token)
    }

    /// The way in to a node whose authentication is disabled, which takes every request as it comes. Any other node
    /// refuses the first read.
    #[must_use]
    pub fn without_login(&self) -> Session {
        Session { node: self.clone(), authorization: None, over: Arc::default() }
    }

    fn post(&self, path: &str, body: &str) -> RequestBuilder {
        let request = self.http.post(self.origin.at(path)).timeout(ANSWER_WITHIN);
        request.header(CONTENT_TYPE, "application/json").body(body.to_owned())
    }
}

/// A login on a node. It is over for every clone at once: from the first refusal of its token on, nothing more is
/// sent, because the node charges each expired credential to the address, out of the budget the next login needs.
#[derive(Clone)]
pub struct Session {
    node: Node,
    authorization: Option<HeaderValue>,
    over: Arc<Over>,
}

#[derive(Default)]
struct Over {
    token: CancellationToken,
    refusal: OnceLock<Problem>,
}

impl fmt::Debug for Session {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Session").field("node", &self.node.origin).finish_non_exhaustive()
    }
}

impl Session {
    fn new(node: Node, token: &str) -> Result<Self, Failure> {
        let bearer = Zeroizing::new(format!("Bearer {token}"));
        let mut authorization =
            HeaderValue::from_str(&bearer).map_err(|error| Failure::Unreadable(error.to_string()))?;
        authorization.set_sensitive(true);
        Ok(Self { node, authorization: Some(authorization), over: Arc::default() })
    }

    /// Waits until the session is over, and answers why the node ended it, unless it was this side that did.
    pub async fn over(&self) -> Option<Problem> {
        self.over.token.cancelled().await;
        self.over.refusal.get().cloned()
    }

    /// Reads one document.
    ///
    /// # Errors
    /// See [`Failure`].
    pub async fn read<R: Read>(&self, request: &R) -> Result<R::Answer, Failure> {
        let request = self.get(request).timeout(ANSWER_WITHIN);
        let body = self.unless_over(async { whole(answered(request).await?).await }).await?;
        parse(&body)
    }

    /// Reads one document, sending the request again after a failure that may pass.
    ///
    /// # Errors
    /// See [`Failure`].
    pub async fn read_again<R: Read>(&self, request: &R) -> Result<R::Answer, Failure> {
        let mut failures = 0;
        loop {
            let failure = match self.read(request).await {
                Ok(answer) => return Ok(answer),
                Err(failure) => failure,
            };
            let Some(wait) = failure.retry_after(failures) else {
                return Err(failure);
            };
            failures += 1;
            self.unless_over(async {
                tokio::time::sleep(wait).await;
                Ok(())
            })
            .await?;
        }
    }

    /// Reads a file of at most `longest` bytes.
    ///
    /// # Errors
    /// See [`Failure`].
    pub async fn download<R: Download>(&self, request: &R, longest: usize) -> Result<Vec<u8>, Failure> {
        let request = self.get(request);
        self.unless_over(async { gathered(unless_silent(answered(request)).await?, longest).await }).await
    }

    /// Opens a stream, after the event `last` when there is one. `None` when the node says nothing follows it.
    ///
    /// # Errors
    /// See [`Failure`].
    pub async fn open<R: Stream>(&self, request: &R, last: Option<&str>) -> Result<Option<Events<R::Event>>, Failure> {
        let mut request = self.get(request).header(ACCEPT, "text/event-stream");
        if let Some(last) = last {
            request = request.header("last-event-id", last);
        }
        let answer = self.unless_over(unless_silent(answered(request))).await?;
        Ok((answer.status() != StatusCode::NO_CONTENT).then(|| Events {
            session: self.clone(),
            bytes: Box::pin(answer.bytes_stream().map(|part| part.map(Into::into))),
            parser: sse::Parser::default(),
            event: std::marker::PhantomData,
        }))
    }

    /// Ends the session, on the node and here. Whatever was in flight stops at once.
    ///
    /// # Errors
    /// When the node could not be told: the session then lasts there until it expires.
    pub async fn logout(&self) -> Result<(), Failure> {
        if self.over.token.is_cancelled() {
            return Ok(());
        }
        self.over.token.cancel();
        if self.authorization.is_none() {
            return Ok(());
        }
        answered(self.authorized(self.node.post("/logout", "{}"))).await.map(drop)
    }

    fn get(&self, request: &impl Request) -> RequestBuilder {
        let url = self.node.origin.at(request.address().as_str());
        self.authorized(self.node.http.get(url))
    }

    fn authorized(&self, request: RequestBuilder) -> RequestBuilder {
        match &self.authorization {
            Some(authorization) => request.header(AUTHORIZATION, authorization.clone()),
            None => request,
        }
    }

    // Dropping `work` closes its connection, which is how a request is stopped.
    async fn unless_over<T>(&self, work: impl Future<Output = Result<T, Failure>>) -> Result<T, Failure> {
        let done = tokio::select! {
            biased;
            () = self.over.token.cancelled() => return Err(Failure::Ended),
            done = work => done,
        };
        if let Err(Failure::Refused(problem)) = &done
            && problem.status == 401
        {
            // the first refusal is the one that says why
            let _ = self.over.refusal.set(problem.as_ref().clone());
            self.over.token.cancel();
        }
        done
    }
}

/// An open stream of events.
pub struct Events<E> {
    session: Session,
    bytes: Pin<Box<dyn Bytes<Item = reqwest::Result<Vec<u8>>> + Send>>,
    parser: sse::Parser,
    event: std::marker::PhantomData<fn() -> E>,
}

impl<E> fmt::Debug for Events<E> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Events").field("session", &self.session).finish_non_exhaustive()
    }
}

/// What came of a stream.
#[derive(Clone, Debug, PartialEq)]
pub enum Came<E> {
    /// An event, with the id to take the stream up again after it.
    Event(Option<String>, E),
    /// How long the node asks to wait before the stream is opened again.
    Retry(Duration),
    /// Bytes that finish no event: the connection is alive.
    Nothing,
}

impl<E: Event> Events<E> {
    /// What came next, or nothing when the stream closed. Safe to cancel: what was read is kept for the next call.
    ///
    /// # Errors
    /// See [`Failure`].
    pub async fn next(&mut self) -> Result<Option<Came<E>>, Failure> {
        loop {
            match self.parser.next()? {
                Some(sse::Item::Retry(wait)) => return Ok(Some(Came::Retry(wait))),
                Some(sse::Item::Event { name, id, data }) => {
                    let event = E::parse(&name, &data).map_err(|error| Failure::Unreadable(error.to_string()))?;
                    if let Some(event) = event {
                        return Ok(Some(Came::Event(id, event)));
                    }
                }
                None => {
                    let part = tokio::select! {
                        biased;
                        () = self.session.over.token.cancelled() => return Err(Failure::Ended),
                        part = unless_silent(async { Ok(self.bytes.next().await) }) => part?,
                    };
                    let Some(part) = part else { return Ok(None) };
                    self.parser.feed(&part.map_err(|error| Failure::Unreachable(reason(&error)))?);
                    if !self.parser.has_next() {
                        return Ok(Some(Came::Nothing));
                    }
                }
            }
        }
    }
}

async fn answered(request: RequestBuilder) -> Result<Response, Failure> {
    let answer = request.send().await.map_err(|error| Failure::Unreachable(reason(&error)))?;
    if answer.status().is_success() {
        return Ok(answer);
    }
    let status = answer.status().as_u16();
    // What a proxy in front of the node answers is no problem document; its status is all there is to go by.
    let said = whole(answer).await.ok().and_then(|body| serde_json::from_slice::<Problem>(&body).ok());
    Err(said.map_or_else(|| Failure::status_only(status), |problem| Failure::Refused(Box::new(problem))))
}

/// Ends `work` when nothing comes of it in [`SILENCE`]. It is for one step of an answer and not for all of it: a slow one
/// that goes on is not cut.
async fn unless_silent<T>(work: impl Future<Output = Result<T, Failure>>) -> Result<T, Failure> {
    let silent = |_| Failure::Unreachable(format!("the node said nothing for {} s", SILENCE.as_secs()));
    tokio::time::timeout(SILENCE, work).await.map_err(silent)?
}

async fn whole(answer: Response) -> Result<Vec<u8>, Failure> {
    gathered(answer, LONGEST_ANSWER).await
}

async fn gathered(mut answer: Response, longest: usize) -> Result<Vec<u8>, Failure> {
    let mut body = Vec::new();
    let mut next = async || {
        let part = answer.chunk().await;
        part.map_err(|error| Failure::Unreachable(reason(&error)))
    };
    while let Some(part) = unless_silent(next()).await? {
        if body.len() + part.len() > longest {
            return Err(Failure::TooLong(longest));
        }
        body.extend_from_slice(&part);
    }
    Ok(body)
}

fn parse<'a, T: Deserialize<'a>>(body: &'a [u8]) -> Result<T, Failure> {
    serde_json::from_slice(body).map_err(|error| Failure::Unreadable(error.to_string()))
}

// The innermost cause says what happened ("connection refused"); the outer ones only where.
fn reason(error: &reqwest::Error) -> String {
    let mut cause: &dyn std::error::Error = error;
    while let Some(inner) = cause.source() {
        cause = inner;
    }
    cause.to_string()
}
