//! `malachi-tui`: a Malachi node's console, in a terminal.

mod app;
mod args;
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
use std::future::Future;
use std::io;
use std::path::Path;
use std::pin::Pin;
use std::process::{Command, ExitCode, Stdio};
use std::rc::Rc;
use std::time::{Duration, Instant};

use crossterm::event::EventStream;
use malachi_client::api::{GetMe, Me, Problem};
use malachi_client::catalog::{Catalog, Locale};
use malachi_client::failure::Failure;
use malachi_client::http::{BadAddress, Node, Origin, Session};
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
    let origin = origin_of(&args.address, args)?;
    let seen_at = match &args.login_url {
        Some(address) => origin_of(address, args)?,
        None => origin.clone(),
    };
    let agent = format!("malachi-tui/{}", version::version());
    let nodes = (Node::new(origin, &agent)?, seen_at);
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
    let around = Surroundings { environment, answer, language: language(variable), kept_in: kept_in(&file, variable) };
    let local = args.browser && has_browser(variable, |path| Path::new(path).exists());
    let runtime = tokio::runtime::Builder::new_current_thread().enable_all().build()?;
    let app = Whole { nodes, local, file, readable, prefs, saved, around, screen };
    let ended = runtime.block_on(app.run());
    // whatever still runs is not worth waiting for
    runtime.shutdown_background();
    ended
}

fn origin_of(address: &str, args: &Args) -> Result<Origin, String> {
    Origin::new(address, args.allow_plaintext).map_err(|error| match error {
        BadAddress::Plaintext => format!("{error}: use https, or --allow-plaintext to accept that"),
        _ => error.to_string(),
    })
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
    Ok(Box::pin(async move {
        tokio::select! {
            _ = ended.recv() => {}
            _ = hung_up.recv() => {}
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

impl Whole {
    async fn run(mut self) -> Result<(), Box<dyn Error>> {
        let mut stop = stopped()?;
        let mut window = self.screen.open(self.around.colored(self.prefs), false)?;
        let mut ended = None;
        while let Some((session, me)) = self.sign_in(&mut window, &mut stop, ended.as_ref()).await? {
            let end = self.console(&mut window, &mut stop, &session, me).await;
            // unless the node ended it, it is told, so that nothing is left for anybody to find
            let _ = tokio::time::timeout(GOODBYE, session.logout()).await;
            match end? {
                Some(End::Session(why)) => ended = Some(why),
                Some(End::Quit) | None => break,
            }
        }
        Ok(())
    }

    async fn sign_in(
        &self,
        window: &mut Window,
        stop: &mut Stop,
        ended: Option<&Option<Box<Problem>>>,
    ) -> Result<Option<(Session, Me)>, Box<dyn Error>> {
        crossterm::execute!(window.backend_mut(), Clicks(false))?;
        let (node, seen_at) = &self.nodes;
        let catalog = Catalog::of(Locale::resolve(self.prefs.locale, None, &self.around.language));
        let theme = self.around.theme(self.prefs);
        let origins = (node.origin().clone(), seen_at.clone());
        let mut app = Signin::new(origins, self.local, catalog, theme, Rc::new(Instant::now));
        if let Some(why) = ended {
            app = app.after(why.as_deref());
        }
        let (messages, arrives) = mpsc::channel(4);
        let mut work = JoinSet::new();
        login(signin::Effect::Try, node, &messages, &mut work, catalog);
        let perform = |effect, _: &mut Window| login(effect, node, &messages, &mut work, catalog);
        run(&mut app, window, EventStream::new(), arrives, stop, perform).await?;
        Ok(app.done.map(|done| *done))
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
            if let Effect::Look { colored, clicks } = effect {
                screen.set_colored(colored);
                // a terminal that cannot be written to fails at the next frame
                let _ = crossterm::execute!(window.backend_mut(), Clicks(clicks));
                // what is on it was drawn with the other colours. Terminal::clear asks where the cursor is, and until the
                // terminal answers nothing is drawn and the keys are its own; this clears as well and asks nothing
                let _ = window.size().and_then(|size| window.resize(size.into()));
            } else {
                outside.perform(effect);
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

/// Starts what the login says and answers at once.
fn login(
    effect: signin::Effect,
    node: &Node,
    messages: &mpsc::Sender<signin::Message>,
    work: &mut JoinSet<()>,
    catalog: &'static Catalog,
) {
    let (node, messages) = (node.clone(), messages.clone());
    match effect {
        signin::Effect::Try => {
            work.spawn(async move {
                let _ = messages.send(signin::Message::In(who(node.without_login()).await)).await;
            });
        }
        signin::Effect::Listen(login) => {
            work.spawn(listen(login, messages, catalog.text("cli_login.returning")));
        }
        signin::Effect::Browse(page) => browse(&page),
        signin::Effect::Redeem(login, code) => {
            work.spawn(async move {
                let session = async { who(node.redeem(&code, login.verifier()).await?).await };
                let _ = messages.send(signin::Message::In(session.await)).await;
            });
        }
        signin::Effect::Stop => work.abort_all(),
    }
}

async fn who(session: Session) -> Result<Box<(Session, Me)>, Failure> {
    let me = session.read(&GetMe).await?;
    Ok(Box::new((session, me)))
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
    }

    #[tokio::test]
    async fn the_code_the_browser_brings_is_told_once() {
        use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};

        let (messages, mut arrives) = mpsc::channel(4);
        let login = std::sync::Arc::new(Login::new().unwrap());
        let page = login.page(&Origin::new("http://localhost:4041", false).unwrap(), Some(1));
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
