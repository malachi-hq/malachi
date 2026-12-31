//! `malachi-tui`: a Malachi node's console, in a terminal.

mod app;
mod args;
mod change;
mod dialog;
mod draw;
mod line;
mod marks;
mod outside;
mod overlay;
mod page;
mod prefs;
mod screens;
mod signin;
#[cfg(test)]
mod stage;
mod store;
mod table;
#[cfg(test)]
mod tests;
mod version;
mod window;

use std::error::Error;
use std::fmt;
use std::future::Future;
use std::io::{self, Write as _};
use std::path::Path;
use std::pin::Pin;
use std::process::{Command, ExitCode, Stdio};
use std::rc::Rc;
use std::time::{Duration, Instant};

use crossterm::event::EventStream;
use malachi_client::api::{GetMe, Me};
use malachi_client::catalog::{Catalog, Locale};
use malachi_client::http::{Authorities, BadAddress, Node, Origin, Plaintext, Session};
use malachi_client::login::{Callback, Login};
use malachi_tui_core::run;
use malachi_tui_core::terminal::{Clicks, Out, Screen};
use malachi_tui_core::theme::{Environment, probe};
use ratatui::Terminal;
use ratatui::backend::CrosstermBackend;
use tokio::signal::unix::{SignalKind, signal};
use tokio::sync::mpsc;
use tokio::task::JoinSet;

use crate::app::{Console, Effect, End, Surroundings};
use crate::args::{Args, Asked};
use crate::outside::Outside;
use crate::prefs::{File, Prefs};
use crate::signin::Signin;

/// The node has this long to hear that the session is over.
const GOODBYE: Duration = Duration::from_secs(2);

fn main() -> ExitCode {
    let args = match args::read(std::env::args_os().skip(1)) {
        Ok(Asked::Help) => {
            print!("{}", args::HELP);
            return ExitCode::SUCCESS;
        }
        Ok(Asked::Version) => {
            println!("malachi-tui {}", version::version());
            return ExitCode::SUCCESS;
        }
        Ok(Asked::Run(args)) => args,
        Err(error) => {
            eprintln!("malachi-tui: {error}\nmalachi-tui --help tells what it takes.");
            return ExitCode::from(2);
        }
    };
    match start(&args) {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            eprint!("malachi-tui: {error}");
            let mut cause = error.source();
            while let Some(error) = cause {
                eprint!(": {error}");
                cause = error.source();
            }
            eprintln!();
            ExitCode::FAILURE
        }
    }
}

fn start(args: &Args) -> Result<(), Box<dyn Error>> {
    let origin = origin_of("the address", &args.address, args.plaintext)?;
    let seen_at = match &args.login_url {
        Some(address) => origin_of("--login-url", address, args.plaintext)?,
        None => origin.clone(),
    };
    let agent = format!("malachi-tui/{}", version::version());
    let nodes = (Node::new(origin, &agent, authorities(args.ca_file.as_deref())?)?, seen_at);
    let variable = |name: &str| std::env::var(name).ok();
    let file = File::find(variable);
    let (saved, readable) = file.load();
    let mut prefs = saved;
    for (choice, option) in &args.choices {
        prefs.set_named(*choice, option);
    }
    let screen = Screen::take()?;
    let environment = Environment::read(variable, true);
    // a terminal that does not answer is one that does not say
    let answer =
        if environment.can_be_asked() { probe::ask(probe::WAIT).unwrap_or_default() } else { probe::Answer::default() };
    let around = Surroundings {
        environment,
        answer,
        language: language(variable),
        zone: args.zone.clone(),
        kept_in: kept_in(&file, variable),
    };
    let local = opens_browser(args, variable, |path| Path::new(path).exists());
    let runtime = tokio::runtime::Builder::new_current_thread().enable_all().build()?;
    let app = Whole { nodes, local, file, readable, prefs, saved, around, screen };
    let ended = runtime.block_on(app.run());
    // whatever still runs is not worth waiting for
    runtime.shutdown_background();
    if let Some(words) = ended? {
        // a terminal that went away hears nothing, and there is nobody left to tell
        let _ = writeln!(io::stderr(), "malachi-tui: {words}");
    }
    Ok(())
}

/// The certificates of `--ca-file`. A file that cannot be used is an error, and never a node nobody can know.
fn authorities(file: Option<&Path>) -> Result<Authorities, Box<dyn Error>> {
    let Some(path) = file else { return Ok(Authorities::default()) };
    let unusable = |why: &dyn fmt::Display| format!("--ca-file {}: {why}", path.display());
    let pem = std::fs::read(path).map_err(|error| unusable(&error))?;
    Ok(Authorities::from_pem(&pem).map_err(|error| unusable(&error))?)
}

/// Which address cannot be used, and why. It never shows the address: there may be a password in it.
#[derive(Debug)]
struct WrongAddress {
    called: &'static str,
    why: BadAddress,
}

impl fmt::Display for WrongAddress {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}: {}", self.called, self.why)?;
        if self.why == BadAddress::Plaintext {
            f.write_str(": use https, or --allow-plaintext to accept that")?;
        }
        Ok(())
    }
}

impl Error for WrongAddress {}

fn origin_of(called: &'static str, address: &str, plaintext: Plaintext) -> Result<Origin, WrongAddress> {
    Origin::new(address, plaintext).map_err(|why| WrongAddress { called, why })
}

/// The language the system is in, as POSIX has it told.
fn language(variable: impl Fn(&str) -> Option<String>) -> String {
    ["LC_ALL", "LC_MESSAGES", "LANG"]
        .into_iter()
        .filter_map(variable)
        .find(|value| !value.is_empty())
        .unwrap_or_default()
        .replace('_', "-")
}

fn kept_in(file: &File, variable: impl Fn(&str) -> Option<String>) -> Option<String> {
    let path = file.path()?;
    let short = variable("HOME").and_then(|home| Some(Path::new("~").join(path.strip_prefix(home).ok()?)));
    Some(short.as_deref().unwrap_or(path).display().to_string())
}

/// Whether the login opens a browser: there is one to see, and the operator did not ask for none.
fn opens_browser(args: &Args, variable: impl Fn(&str) -> Option<String>, exists: impl Fn(&str) -> bool) -> bool {
    args.browser && has_browser(variable, exists)
}

/// Whether a browser this program opens shows where the operator is, and reaches a port of this machine.
fn has_browser(variable: impl Fn(&str) -> Option<String>, exists: impl Fn(&str) -> bool) -> bool {
    let set = |name: &&'static str| variable(name).is_some_and(|value| !value.is_empty());
    let remote = ["SSH_CONNECTION", "SSH_CLIENT", "SSH_TTY"].iter().any(set)
        || ["/.dockerenv", "/run/.containerenv"].into_iter().any(exists);
    !remote && ["DISPLAY", "WAYLAND_DISPLAY", "BROWSER"].iter().any(set)
}

fn browse(page: &str) {
    use std::os::unix::process::CommandExt as _;

    let mut open = Command::new("xdg-open");
    // in a group of its own, so it does not end with this terminal
    open.arg(page).stdin(Stdio::null()).stdout(Stdio::null()).stderr(Stdio::null()).process_group(0);
    // the address is on the screen for when there is no such program
    if let Ok(mut child) = open.spawn() {
        // it may last as long as the browser does
        std::thread::spawn(move || child.wait());
    }
}

type Window = Terminal<CrosstermBackend<Out<io::Stdout>>>;
type Stop = Pin<Box<dyn Future<Output = ()>>>;

fn stopped() -> io::Result<Stop> {
    let (mut ended, mut hung_up) = (signal(SignalKind::terminate())?, signal(SignalKind::hangup())?);
    // the keys are read as they are typed, so this is not control and C: another program sent it
    let mut interrupted = signal(SignalKind::interrupt())?;
    Ok(Box::pin(async move {
        tokio::select! {
            _ = ended.recv() => {}
            _ = hung_up.recv() => {}
            _ = interrupted.recv() => {}
        }
    }))
}

/// Everything, from the first login to the last.
struct Whole {
    nodes: (Node, Origin),
    local: bool,
    file: File,
    readable: bool,
    prefs: Prefs,
    saved: Prefs,
    around: Surroundings,
    screen: Screen,
}

/// Whether the node heard that a session is over.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Goodbye {
    Heard,
    /// It could not be told, so the session lasts there until it expires.
    Unheard,
}

async fn leave(session: &Session) -> Goodbye {
    match tokio::time::timeout(GOODBYE, session.logout()).await {
        Ok(Ok(())) => Goodbye::Heard,
        Ok(Err(_)) | Err(_) => Goodbye::Unheard,
    }
}

impl Whole {
    /// Answers what is left to say once the terminal is given back.
    async fn run(mut self) -> Result<Option<&'static str>, Box<dyn Error>> {
        let mut stop = stopped()?;
        let mut window = self.screen.open(self.around.colored(self.prefs), Clicks(false))?;
        let mut last = None;
        let goodbye = loop {
            let (session, me) = match self.sign_in(&mut window, &mut stop, last.as_ref()).await? {
                Ok(signed_in) => signed_in,
                Err(goodbye) => break goodbye,
            };
            let end = self.console(&mut window, &mut stop, &session, me).await;
            // unless the node ended it, it is told, so that nothing is left for anybody to find
            let goodbye = leave(&session).await;
            match end? {
                Some(ended @ End::Session(_)) => last = Some(ended),
                Some(End::Quit) | None => break goodbye,
            }
        };
        let locale = Locale::resolve(self.prefs.locale, None, &self.around.language);
        Ok((goodbye == Goodbye::Unheard).then(|| Catalog::of(locale).text("tui.goodbye.unheard")))
    }

    /// Answers who signed in, or how it was left when the operator gave up.
    async fn sign_in(
        &self,
        window: &mut Window,
        stop: &mut Stop,
        last: Option<&End>,
    ) -> Result<Result<(Session, Me), Goodbye>, Box<dyn Error>> {
        crossterm::execute!(window.backend_mut(), Clicks(false))?;
        let (node, seen_at) = &self.nodes;
        let catalog = Catalog::of(Locale::resolve(self.prefs.locale, None, &self.around.language));
        let theme = self.around.theme(self.prefs);
        let origins = (node.origin().clone(), seen_at.clone());
        let mut app = Signin::new(origins, self.local, catalog, theme, Rc::new(Instant::now));
        if let Some(End::Session(why)) = last {
            app = app.after(why.as_deref());
        }
        let (messages, arrives) = mpsc::channel(4);
        let mut work = Work::new(node.clone(), messages, catalog);
        work.perform(signin::Effect::Try);
        run(&mut app, window, EventStream::new(), arrives, stop, |effect, _: &mut Window| work.perform(effect)).await?;
        Ok(match app.done {
            Some(signed_in) => Ok(*signed_in),
            None => Err(work.give_back().await),
        })
    }

    async fn console(
        &mut self,
        window: &mut Window,
        stop: &mut Stop,
        session: &Session,
        me: Me,
    ) -> Result<Option<End>, Box<dyn Error>> {
        let mut app = Console::new(me, self.prefs, self.saved, self.around.clone(), Rc::new(Instant::now));
        if !std::mem::replace(&mut self.readable, true) {
            app.say_unreadable();
        }
        let (mut outside, arrives) = Outside::new(session.clone(), self.file.clone());
        let screen = &self.screen;
        let mut perform = |effect, window: &mut Window| {
            match effect {
                Effect::Look { colored, clicks } => {
                    screen.set_colored(colored);
                    // a terminal that cannot be written to fails at the next frame
                    let _ = crossterm::execute!(window.backend_mut(), Clicks(clicks));
                    // what is on it was drawn with the other colours. Terminal::clear asks where the cursor is, and until
                    // the terminal answers nothing is drawn and the keys are its own; this clears as well and asks nothing
                    let _ = window.size().and_then(|size| window.resize(size.into()));
                }
                Effect::Copy(text) => {
                    let _ = crossterm::execute!(window.backend_mut(), text);
                }
                effect => outside.perform(effect),
            }
        };
        for effect in app.begin() {
            perform(effect, window);
        }
        run(&mut app, window, EventStream::new(), arrives, stop, perform).await?;
        (self.prefs, self.saved) = app.choices();
        Ok(app.over)
    }
}

/// What is under way for a login. Dropping it stops all of it.
struct Work {
    node: Node,
    messages: mpsc::Sender<signin::Message>,
    catalog: &'static Catalog,
    asking: JoinSet<()>,
    /// Each answers the session it opened, or how that was left when there is none any more.
    opening: JoinSet<Result<Session, Goodbye>>,
}

impl Work {
    fn new(node: Node, messages: mpsc::Sender<signin::Message>, catalog: &'static Catalog) -> Self {
        Self { node, messages, catalog, asking: JoinSet::new(), opening: JoinSet::new() }
    }

    /// Starts what the login says and answers at once.
    fn perform(&mut self, effect: signin::Effect) {
        let (node, messages) = (self.node.clone(), self.messages.clone());
        match effect {
            signin::Effect::Try => {
                self.asking.spawn(async move {
                    let session = node.without_login();
                    let me = session.read(&GetMe).await;
                    let _ = messages.send(signin::Message::In(me.map(|me| Box::new((session, me))))).await;
                });
            }
            signin::Effect::Listen(login) => {
                self.asking.spawn(listen(login, messages, self.catalog.text("cli_login.returning")));
            }
            signin::Effect::Browse(page) => browse(&page),
            signin::Effect::Redeem(login, code) => {
                self.opening.spawn(async move { open(&node, &login, &code, messages).await });
            }
            signin::Effect::Stop => self.asking.abort_all(),
        }
    }

    /// Ends the session of a login that was left half way. The node may have opened it already, so its answer is
    /// waited for.
    async fn give_back(mut self) -> Goodbye {
        let all = async {
            let mut goodbye = Goodbye::Heard;
            while let Some(opened) = self.opening.join_next().await {
                let left = match opened {
                    Ok(Ok(session)) => leave(&session).await,
                    Ok(Err(left)) => left,
                    Err(_) => Goodbye::Unheard,
                };
                if left == Goodbye::Unheard {
                    goodbye = left;
                }
            }
            goodbye
        };
        tokio::time::timeout(GOODBYE, all).await.unwrap_or(Goodbye::Unheard)
    }
}

/// Buys a session with `code` and tells whose it is.
async fn open(
    node: &Node,
    login: &Login,
    code: &str,
    messages: mpsc::Sender<signin::Message>,
) -> Result<Session, Goodbye> {
    let session = match node.redeem(code, login.verifier()).await {
        Ok(session) => session,
        Err(failure) => {
            let _ = messages.send(signin::Message::In(Err(failure))).await;
            return Err(Goodbye::Heard);
        }
    };
    let me = tokio::select! {
        me = session.read(&GetMe) => me,
        // the operator left
        () = messages.closed() => return Ok(session),
    };
    // when it is not known whose it is, the next try opens another, and nobody would end this one
    let opened = if me.is_ok() { Ok(session.clone()) } else { Err(leave(&session).await) };
    let _ = messages.send(signin::Message::In(me.map(|me| Box::new((session, me))))).await;
    opened
}

async fn listen(login: std::sync::Arc<Login>, messages: mpsc::Sender<signin::Message>, said: &'static str) {
    let callback = Callback::listen().await.ok();
    let _ = messages.send(signin::Message::Listening(callback.as_ref().map(Callback::port))).await;
    if let Some(callback) = callback {
        let code = callback.code(&login, said).await;
        let _ = messages.send(signin::Message::Code(code)).await;
    }
}

#[cfg(test)]
mod own_tests {
    use super::*;

    fn args(arguments: &str) -> Args {
        let Ok(Asked::Run(args)) = args::read(arguments.split_whitespace().map(Into::into)) else {
            panic!("{arguments}")
        };
        args
    }

    fn among(set: &'static [(&'static str, &'static str)]) -> impl Fn(&str) -> Option<String> + Copy {
        move |name| set.iter().find(|(known, _)| *known == name).map(|(_, value)| (*value).to_owned())
    }

    #[test]
    fn a_browser_is_opened_only_where_the_operator_sees_it() {
        assert!(has_browser(among(&[("DISPLAY", ":0")]), |_| false));
        assert!(has_browser(among(&[("WAYLAND_DISPLAY", "wayland-0"), ("SSH_TTY", "")]), |_| false));
        assert!(!has_browser(among(&[]), |_| false));
        assert!(!has_browser(among(&[("DISPLAY", ":0"), ("SSH_CONNECTION", "10.0.0.1 1 10.0.0.2 22")]), |_| false));
        assert!(!has_browser(among(&[("DISPLAY", ":0")]), |path| path == "/.dockerenv"));
        let on_a_desktop = |arguments| opens_browser(&args(arguments), among(&[("DISPLAY", ":0")]), |_| false);
        assert!(on_a_desktop("") && !on_a_desktop("--no-browser"));
    }

    #[test]
    fn a_wrong_address_is_named_and_not_repeated() {
        let said = |called, address| origin_of(called, address, Plaintext::ThisMachine).unwrap_err().to_string();
        let error = said("--login-url", "https://ana:secret@node");
        assert_eq!(error, "--login-url: an address must not carry credentials");
        assert!(said("the address", "http://node").contains("--allow-plaintext"));
    }

    #[test]
    fn a_file_of_certificates_that_cannot_be_used_is_named_with_why() {
        assert!(authorities(None).is_ok());
        let said = |path: &str| authorities(Some(Path::new(path))).unwrap_err().to_string();
        assert!(said("/nonexistent/ca.pem").starts_with("--ca-file /nonexistent/ca.pem: No such file"));
        assert_eq!(said("Cargo.toml"), "--ca-file Cargo.toml: it holds no certificate in PEM");
    }

    #[tokio::test]
    async fn the_port_closes_when_a_code_is_to_be_pasted() {
        let (messages, mut arrives) = mpsc::channel(4);
        let node = Node::new(
            Origin::new("http://localhost:4041", Plaintext::ThisMachine).unwrap(),
            "test",
            Authorities::default(),
        )
        .unwrap();
        let mut work = Work::new(node, messages, Catalog::of(Locale::EnUs));
        work.perform(signin::Effect::Listen(std::sync::Arc::new(Login::new().unwrap())));
        let Some(signin::Message::Listening(Some(port))) = arrives.recv().await else { panic!("no port") };
        let connect = || tokio::net::TcpStream::connect(("127.0.0.1", port));
        connect().await.unwrap();
        work.perform(signin::Effect::Stop);
        let closed = async {
            while connect().await.is_ok() {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        };
        tokio::time::timeout(Duration::from_secs(20), closed).await.unwrap();
    }

    #[tokio::test]
    async fn the_code_the_browser_brings_is_told_once() {
        use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};

        let (messages, mut arrives) = mpsc::channel(4);
        let login = std::sync::Arc::new(Login::new().unwrap());
        let page = login.page(&Origin::new("http://localhost:4041", Plaintext::ThisMachine).unwrap(), Some(1));
        let (_, state) = page.split_once("state=").unwrap();
        let state = state.split('&').next().unwrap().to_owned();
        let listening = tokio::spawn(listen(login, messages, "You can close this page."));
        let Some(signin::Message::Listening(Some(port))) = arrives.recv().await else { panic!("no port") };
        let mut browser = tokio::net::TcpStream::connect(("127.0.0.1", port)).await.unwrap();
        let request =
            format!("GET /callback?code=Zm9vYmFyYmF6cXV4&state={state} HTTP/1.1\r\nhost: 127.0.0.1:{port}\r\n\r\n");
        browser.write_all(request.as_bytes()).await.unwrap();
        let mut answer = String::new();
        browser.read_to_string(&mut answer).await.unwrap();
        assert!(answer.contains("You can close this page."), "{answer}");
        let Some(signin::Message::Code(code)) = arrives.recv().await else { panic!("no code") };
        assert_eq!(code.as_str(), "Zm9vYmFyYmF6cXV4");
        listening.await.unwrap();
        assert!(arrives.recv().await.is_none());
    }

    #[test]
    fn the_language_is_the_first_the_system_says() {
        assert_eq!(language(among(&[("LANG", "pt_BR.UTF-8")])), "pt-BR.UTF-8");
        assert_eq!(language(among(&[("LC_ALL", ""), ("LC_MESSAGES", "en_US"), ("LANG", "pt_BR")])), "en-US");
        assert_eq!(language(among(&[])), "");
    }

    #[test]
    fn the_file_shows_from_the_home() {
        let shown = |set: &'static [(&str, &str)]| kept_in(&File::find(among(set)), among(set));
        assert_eq!(shown(&[("HOME", "/home/ana")]).as_deref(), Some("~/.config/malachi/tui.json"));
        assert_eq!(
            shown(&[("HOME", "/home/ana"), ("XDG_CONFIG_HOME", "/etc/x")]).as_deref(),
            Some("/etc/x/malachi/tui.json")
        );
        assert_eq!(shown(&[]), None);
    }
}
