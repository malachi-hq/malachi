//! The event loop: one thing at a time, from the terminal, from outside, or from the clock.

use std::error::Error;
use std::future::Future;
use std::io;
use std::pin::pin;
use std::time::Duration;

use crossterm::event::Event as Raw;
use futures_util::{Stream, StreamExt};
use ratatui::backend::Backend;
use ratatui::{Frame, Terminal};
use tokio::sync::mpsc;
use tokio::time::{Instant, MissedTickBehavior, interval_at, sleep_until};

use crate::input::{Event, Input};

/// What the loop runs. Neither function waits, reads or writes: what has to happen outside is an effect.
pub trait App {
    /// What arrives from outside.
    type Message;
    /// What is to happen outside.
    type Effect;

    /// Changes the state, and says what is to happen because of it.
    fn update(&mut self, event: Event<Self::Message>) -> Vec<Self::Effect>;

    /// Draws the state.
    fn render(&mut self, frame: &mut Frame<'_>);

    /// Whether the interface is to end.
    fn is_over(&self) -> bool;
}

/// Why the loop could not go on.
#[derive(Debug, thiserror::Error)]
pub enum Broken {
    /// The terminal cannot be drawn on.
    #[error("the terminal cannot be drawn on")]
    Drawing(#[source] Box<dyn Error + Send + Sync>),
    /// The terminal cannot be read.
    #[error("the terminal cannot be read")]
    Reading(#[from] io::Error),
}

/// The least time between two frames drawn for what arrives from outside. A key is answered at once.
pub const PACE: Duration = Duration::from_millis(100);
/// How often the ages on the screen are looked at.
pub const TICK: Duration = Duration::from_secs(1);

/// Runs `app` until it is over, until `stop` is, or until the terminal goes away.
///
/// `perform` is called with each effect, on the loop's own thread: it starts what it has to and answers at once.
///
/// # Errors
/// When the terminal cannot be read or drawn on.
pub async fn run<A, B>(
    app: &mut A,
    terminal: &mut Terminal<B>,
    keys: impl Stream<Item = io::Result<Raw>>,
    mut messages: mpsc::Receiver<A::Message>,
    stop: impl Future<Output = ()>,
    mut perform: impl FnMut(A::Effect, &mut Terminal<B>),
) -> Result<(), Broken>
where
    A: App,
    B: Backend<Error: Send + Sync + 'static>,
{
    let mut keys = pin!(keys);
    let mut stop = pin!(stop);
    let mut input = Input::default();
    let mut tick = interval_at(Instant::now() + TICK, TICK);
    tick.set_missed_tick_behavior(MissedTickBehavior::Delay);
    let mut drawn = Instant::now();
    let mut due = Some(drawn);
    while !app.is_over() {
        if due.is_some_and(|due| due <= Instant::now()) {
            terminal.draw(|frame| app.render(frame)).map_err(|error| Broken::Drawing(Box::new(error)))?;
            drawn = Instant::now();
            due = None;
        }
        // each of these loses nothing when another comes first: they are streams, channels and clocks. The keys are
        // asked before the messages, so that a flood of data never keeps the operator waiting
        let event = tokio::select! {
            biased;
            () = &mut stop => break,
            raw = keys.next() => match raw {
                None => break,
                Some(raw) => input.read(raw?),
            },
            () = sleep_until(due.unwrap_or(drawn)), if due.is_some() => None,
            Some(message) = messages.recv() => Some(Event::Message(message)),
            _ = tick.tick() => Some(Event::Tick),
        };
        let Some(event) = event else { continue };
        let soonest = if matches!(event, Event::Message(_) | Event::Tick) { drawn + PACE } else { Instant::now() };
        due = Some(due.map_or(soonest, |due| due.min(soonest)));
        for effect in app.update(event) {
            perform(effect, terminal);
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use crossterm::event::{KeyCode, KeyEvent, KeyModifiers};
    use futures_util::stream;
    use ratatui::backend::TestBackend;

    use super::*;
    use crate::input::Key;

    #[derive(Default)]
    struct Counter {
        events: Vec<Event<u32>>,
        frames: usize,
    }

    impl App for Counter {
        type Message = u32;
        type Effect = Key;

        fn update(&mut self, event: Event<u32>) -> Vec<Key> {
            self.events.push(event.clone());
            if let Event::Key(key) = event { vec![key] } else { Vec::new() }
        }

        fn render(&mut self, frame: &mut Frame<'_>) {
            self.frames += 1;
            frame.render_widget(self.events.len().to_string(), frame.area());
        }

        fn is_over(&self) -> bool {
            self.events.last() == Some(&Event::Key(Key::Char('q')))
        }
    }

    fn press(typed: char) -> Raw {
        Raw::Key(KeyEvent::new(KeyCode::Char(typed), KeyModifiers::NONE))
    }

    fn screen() -> Terminal<TestBackend> {
        Terminal::new(TestBackend::new(10, 1)).unwrap()
    }

    async fn later(wait: Duration) {
        tokio::time::sleep(wait).await;
    }

    #[tokio::test(start_paused = true)]
    async fn a_key_is_answered_at_once_and_its_effects_are_performed() {
        let (mut app, mut terminal) = (Counter::default(), screen());
        let (_send, messages) = mpsc::channel(1);
        let mut performed = Vec::new();
        let keys = stream::iter([press('a'), Raw::FocusGained, press('q')]).map(Ok);
        let effects = |effect, _: &mut Terminal<TestBackend>| performed.push(effect);
        run(&mut app, &mut terminal, keys, messages, std::future::pending(), effects).await.unwrap();
        assert_eq!(performed, [Key::Char('a'), Key::Char('q')]);
        assert_eq!(app.frames, 2);
        terminal.backend().assert_buffer_lines(["1         "]);
    }

    #[tokio::test(start_paused = true)]
    async fn a_flood_of_messages_is_all_heard_and_drawn_at_a_pace() {
        let (mut app, mut terminal) = (Counter::default(), screen());
        let (send, messages) = mpsc::channel(8);
        let flood = tokio::spawn(async move {
            for at in 0..500 {
                send.send(at).await.unwrap();
                later(Duration::from_millis(2)).await;
            }
            // the channel closes here, and the interface goes on
        });
        let stop = later(Duration::from_millis(1950));
        run(&mut app, &mut terminal, stream::pending(), messages, stop, |_, _| {}).await.unwrap();
        flood.await.unwrap();
        let heard = app.events.iter().filter(|event| matches!(event, Event::Message(_))).count();
        assert_eq!((heard, app.events.len()), (500, 501));
        assert!((9..=14).contains(&app.frames), "{} frames", app.frames);
        // what came last is on the screen
        terminal.backend().assert_buffer_lines(["501       "]);
    }

    #[tokio::test(start_paused = true)]
    async fn the_loop_ends_with_the_terminal() {
        let (_send, messages) = mpsc::channel(1);
        let run = async |keys: Vec<io::Result<Raw>>, messages| {
            run(&mut Counter::default(), &mut screen(), stream::iter(keys), messages, std::future::pending(), |_, _| {})
                .await
        };
        run(vec![Ok(press('a'))], messages).await.unwrap();
        let (_send, messages) = mpsc::channel(1);
        let gone = run(vec![Err(io::Error::other("gone"))], messages).await.unwrap_err();
        assert_eq!(gone.to_string(), "the terminal cannot be read");
    }
}
