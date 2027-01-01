//! The terminal as the interface needs it, and as it was before, whatever way the interface ends.

use std::io::{self, IsTerminal, Write};
use std::mem;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use base64::Engine as _;
use base64::engine::general_purpose::STANDARD;
use crossterm::cursor::{Hide, Show};
use crossterm::event::{DisableBracketedPaste, EnableBracketedPaste};
use crossterm::terminal::{EnterAlternateScreen, LeaveAlternateScreen, disable_raw_mode, enable_raw_mode};
use crossterm::{Command, queue};
use ratatui::Terminal;
use ratatui::backend::CrosstermBackend;
use std::fmt;

/// Asks for clicks and the wheel, and not for every move of the pointer, which over a slow connection would cost more
/// than everything else.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Clicks(
    /// Whether they are wanted.
    pub bool,
);

impl Command for Clicks {
    fn write_ansi(&self, f: &mut impl fmt::Write) -> fmt::Result {
        f.write_str(if self.0 { "\x1b[?1000h\x1b[?1006h" } else { "\x1b[?1006l\x1b[?1000l" })
    }
}

/// Has the terminal put a text on its clipboard (OSC 52), which reaches the operator's own machine even over SSH.
///
/// The terminal does not say whether it did: some do not know the code, and some are set to ignore it. The text goes
/// encoded, so nothing in it is a code of its own.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ToClipboard(String);

impl ToClipboard {
    /// The most bytes of text that are sent. Encoded and with the code around them they are 100,000, and terminals
    /// drop what is longer.
    pub const LONGEST: usize = 74_994;

    /// `text` on its way to the clipboard, or nothing when it is longer than [`ToClipboard::LONGEST`].
    #[must_use]
    pub fn new(text: String) -> Option<Self> {
        (text.len() <= Self::LONGEST).then_some(Self(text))
    }

    /// What is copied.
    #[must_use]
    pub fn text(&self) -> &str {
        &self.0
    }
}

impl Command for ToClipboard {
    fn write_ansi(&self, f: &mut impl fmt::Write) -> fmt::Result {
        write!(f, "\x1b]52;c;{}\x07", STANDARD.encode(&self.0))
    }
}

/// The screen while the interface has it. It is given back when this is dropped.
#[derive(Debug)]
pub struct Screen {
    colored: Arc<AtomicBool>,
}

impl Screen {
    /// Takes the keys as they are typed. Nothing is drawn yet, so the terminal can still be asked about itself.
    ///
    /// From here on a panic gives the terminal back before it says anything.
    ///
    /// # Errors
    /// When the standard input or output is not a terminal.
    pub fn take() -> io::Result<Self> {
        if !io::stdin().is_terminal() || !io::stdout().is_terminal() {
            return Err(io::Error::new(io::ErrorKind::NotFound, "not a terminal"));
        }
        enable_raw_mode()?;
        let told = std::panic::take_hook();
        std::panic::set_hook(Box::new(move |panic| {
            restore();
            told(panic);
        }));
        Ok(Self { colored: Arc::default() })
    }

    /// Opens the screen to draw on. With `colored` off, no code for a colour ever reaches the terminal.
    ///
    /// # Errors
    /// When the terminal cannot be written to.
    pub fn open(&self, colored: bool, clicks: Clicks) -> io::Result<Terminal<CrosstermBackend<Out<io::Stdout>>>> {
        // the depth was settled from the environment already, so crossterm is not to look at it again
        crossterm::style::force_color_output(true);
        self.set_colored(colored);
        let mut out = Out { to: io::stdout(), colored: Arc::clone(&self.colored), code: Vec::new() };
        begin(&mut out, clicks)?;
        Terminal::new(CrosstermBackend::new(out))
    }

    /// Changes whether colours are written, from here on.
    pub fn set_colored(&self, colored: bool) {
        self.colored.store(colored, Ordering::Relaxed);
    }
}

impl Drop for Screen {
    fn drop(&mut self) {
        restore();
    }
}

fn restore() {
    // on the way out: if the terminal is gone there is nothing left to give back
    let _ = end(&mut io::stdout());
    let _ = disable_raw_mode();
}

fn begin(out: &mut impl Write, clicks: Clicks) -> io::Result<()> {
    queue!(out, EnterAlternateScreen, EnableBracketedPaste, Hide)?;
    if clicks.0 {
        queue!(out, clicks)?;
    }
    out.flush()
}

fn end(out: &mut impl Write) -> io::Result<()> {
    queue!(out, Clicks(false), DisableBracketedPaste, LeaveAlternateScreen, Show)?;
    out.flush()
}

/// What is drawn on its way to the terminal. It can leave out the codes for colours, which crossterm sends even where
/// everything has the terminal's own.
#[derive(Debug)]
pub struct Out<W> {
    to: W,
    colored: Arc<AtomicBool>,
    // a code that has not ended yet
    code: Vec<u8>,
}

impl<W: Write> Write for Out<W> {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        if self.colored.load(Ordering::Relaxed) && self.code.is_empty() {
            return self.to.write(bytes);
        }
        let mut kept = Vec::with_capacity(bytes.len());
        for byte in bytes {
            match (self.code.as_slice(), byte) {
                ([], b'\x1b') | ([b'\x1b'], b'[') | ([b'\x1b', b'[', ..], b' '..=b'?') => self.code.push(*byte),
                ([], _) => kept.push(*byte),
                ([b'\x1b', b'[', parameters @ ..], b'm') => {
                    kept.extend(without_colors(parameters));
                    self.code.clear();
                }
                _ => {
                    kept.append(&mut mem::take(&mut self.code));
                    kept.push(*byte);
                }
            }
        }
        self.to.write_all(&kept)?;
        Ok(bytes.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        self.to.flush()
    }
}

/// The code for a style with these parameters, without the ones that are colours. Nothing if there are no others.
fn without_colors(parameters: &[u8]) -> Vec<u8> {
    let text = String::from_utf8_lossy(parameters);
    let mut kept = Vec::new();
    let mut left = text.split(';');
    while let Some(parameter) = left.next() {
        match parameter.parse::<u8>() {
            // these three are followed by the colour: one index, or three channels
            Ok(38 | 48 | 58) => {
                let more = if left.next() == Some("5") { 1 } else { 3 };
                left.by_ref().take(more).for_each(drop);
            }
            Ok(30..=49 | 59 | 90..=97 | 100..=107) => {}
            _ => kept.push(parameter),
        }
    }
    if kept.is_empty() { Vec::new() } else { format!("\x1b[{}m", kept.join(";")).into_bytes() }
}

#[cfg(test)]
mod tests {
    use proptest::prelude::*;

    use super::*;

    fn out(colored: bool) -> Out<Vec<u8>> {
        Out { to: Vec::new(), colored: Arc::new(colored.into()), code: Vec::new() }
    }

    fn through(colored: bool, parts: &[&[u8]]) -> String {
        let mut out = out(colored);
        for part in parts {
            out.write_all(part).unwrap();
        }
        out.flush().unwrap();
        String::from_utf8(out.to).unwrap()
    }

    #[test]
    fn the_terminal_is_given_back_as_it_was() {
        let (mut taken, mut given) = (Vec::new(), Vec::new());
        begin(&mut taken, Clicks(true)).unwrap();
        end(&mut given).unwrap();
        let modes = |bytes: Vec<u8>, last: char| {
            let text = String::from_utf8(bytes).unwrap();
            let mut modes: Vec<_> =
                text.split("\x1b[?").filter_map(|code| code.strip_suffix(last).map(str::to_owned)).collect();
            modes.sort();
            modes
        };
        let set = modes(taken, 'h');
        assert_eq!(set, ["1000", "1006", "1049", "2004"]);
        assert_eq!(modes(given, 'l'), set);
        let mut quiet = Vec::new();
        begin(&mut quiet, Clicks(false)).unwrap();
        assert!(!String::from_utf8(quiet).unwrap().contains("1000"));
    }

    #[test]
    fn without_colours_only_the_other_codes_go_through() {
        for (sent, kept) in [
            ("a\x1b[31mb", "ab"),
            ("\x1b[38;5;12mb\x1b[0m", "b\x1b[0m"),
            ("\x1b[1;38;2;1;2;3;7m", "\x1b[1;7m"),
            ("\x1b[39m\x1b[49m\x1b[59m\x1b[0m", "\x1b[0m"),
            ("\x1b[97;104m", ""),
            ("\x1b[m", "\x1b[m"),
            ("\x1b[2J\x1b[?25l\x1b[3;4H\x1b7é", "\x1b[2J\x1b[?25l\x1b[3;4H\x1b7é"),
        ] {
            assert_eq!(through(false, &[sent.as_bytes()]), kept);
            assert_eq!(through(true, &[sent.as_bytes()]), sent);
        }
    }

    #[test]
    fn a_change_of_depth_does_not_lose_half_a_code() {
        let mut out = out(false);
        out.write_all(b"\x1b[").unwrap();
        out.colored.store(true, Ordering::Relaxed);
        out.write_all(b"2J\x1b[31m").unwrap();
        out.write_all(b"\x1b[32m").unwrap();
        assert_eq!(out.to, b"\x1b[2J\x1b[32m");
    }

    #[test]
    fn a_copy_is_as_long_as_terminals_take_and_no_longer() {
        let mut sent = String::new();
        ToClipboard::new("x".repeat(ToClipboard::LONGEST)).unwrap().write_ansi(&mut sent).unwrap();
        assert_eq!(sent.len(), 100_000);
        assert_eq!(ToClipboard::new("x".repeat(ToClipboard::LONGEST + 1)), None);
    }

    proptest! {
        #[test]
        fn what_is_copied_is_whole_and_never_a_code_of_its_own(text in any::<String>(), colored in any::<bool>()) {
            let mut sent = String::new();
            ToClipboard::new(text.clone()).unwrap().write_ansi(&mut sent).unwrap();
            let sent = through(colored, &[sent.as_bytes()]);
            let encoded = sent.strip_prefix("\x1b]52;c;").and_then(|rest| rest.strip_suffix('\x07')).unwrap();
            prop_assert!(!encoded.chars().any(char::is_control));
            prop_assert_eq!(STANDARD.decode(encoded).unwrap(), text.into_bytes());
        }

        #[test]
        fn where_what_is_drawn_is_cut_changes_nothing(cut in 0_usize..40) {
            let sent = b"\x1b[1;31mred\x1b[0m\x1b[3;4H\x1b[48;5;200mx\x1b[7m";
            let (one, other) = sent.split_at(cut.min(sent.len()));
            prop_assert_eq!(through(false, &[one, other]), through(false, &[sent]));
        }
    }
}
