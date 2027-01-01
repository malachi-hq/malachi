//! Questions to the terminal itself, for what its environment does not say.

use std::fs::File;
use std::io::{self, Read, Write};
use std::os::fd::AsFd;
use std::time::{Duration, Instant};

use rustix::event::{PollFd, PollFlags, Timespec, poll};

/// What the terminal answered.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Answer {
    /// Whether its background is light, if it said.
    pub light: Option<bool>,
    /// Whether it has the 256 colours.
    pub indexed: bool,
}

/// How long the terminal has to answer.
pub const WAIT: Duration = Duration::from_millis(200);

// the background, the last of the 256 colours, and then what it is. Every terminal answers the last question, so its
// answer means that the others are not coming
const QUESTIONS: &[u8] = b"\x1b]11;?\x1b\\\x1b]4;255;?\x1b\\\x1b[c";

/// Asks the terminal, which has to be in raw mode, and waits for its answer no longer than `wait`.
///
/// What does not come in time counts as not answered.
///
/// # Errors
/// When this process has no terminal, or it cannot be read.
pub fn ask(wait: Duration) -> io::Result<Answer> {
    let terminal = File::options().read(true).write(true).open("/dev/tty")?;
    converse(&terminal, &terminal, wait)
}

fn converse(mut from: impl Read + AsFd, mut to: impl Write, wait: Duration) -> io::Result<Answer> {
    to.write_all(QUESTIONS)?;
    to.flush()?;
    let until = Instant::now() + wait;
    let mut heard = Vec::new();
    let mut part = [0; 256];
    while !is_whole(&heard) {
        let left = until.saturating_duration_since(Instant::now());
        let left = Timespec::try_from(left).map_err(io::Error::other)?;
        let ready = poll(&mut [PollFd::new(&from, PollFlags::IN)], Some(&left))?;
        let read = if ready == 0 { 0 } else { from.read(&mut part)? };
        if read == 0 {
            break;
        }
        heard.extend_from_slice(part.get(..read).unwrap_or_default());
    }
    Ok(understand(&String::from_utf8_lossy(&heard)))
}

/// Whether the answer to the last question is in.
fn is_whole(heard: &[u8]) -> bool {
    let mut answers = heard.split(|byte| *byte == b'\x1b').filter_map(|part| part.strip_prefix(b"[?"));
    answers.any(|rest| rest.ends_with(b"c"))
}

fn understand(heard: &str) -> Answer {
    let color = |question: &str| {
        let (_, rest) = heard.split_once(question)?;
        let mut parts = rest.split('/').map(channel);
        Some([parts.next()??, parts.next()??, parts.next()??])
    };
    // how bright the eye finds each of the three
    let light = color("]11;rgb:").map(|[red, green, blue]| 0.299 * red + 0.587 * green + 0.114 * blue > 0.5);
    Answer { light, indexed: color("]4;255;rgb:").is_some() }
}

/// A channel written with one to four hexadecimal digits, from 0 to 1.
fn channel(text: &str) -> Option<f64> {
    let digits: String = text.chars().take_while(char::is_ascii_hexdigit).collect();
    let most = 16_u32.checked_pow(u32::try_from(digits.len()).ok()?)?.checked_sub(1).filter(|most| *most > 0)?;
    Some(f64::from(u32::from_str_radix(&digits, 16).ok()?) / f64::from(most))
}

#[cfg(test)]
mod tests {
    use std::os::unix::net::UnixStream;

    use proptest::prelude::*;

    use super::*;

    const ANSWERED: &str = "\x1b]11;rgb:fafa/fafa/fafa\x1b\\\x1b]4;255;rgb:eeee/eeee/eeee\x07\x1b[?62;4c";

    fn answered(text: &str) -> Answer {
        let (mut terminal, here) = UnixStream::pair().unwrap();
        terminal.write_all(text.as_bytes()).unwrap();
        let answer = converse(&here, &here, Duration::from_millis(50)).unwrap();
        let mut asked = [0; QUESTIONS.len()];
        terminal.read_exact(&mut asked).unwrap();
        assert_eq!(asked, QUESTIONS);
        answer
    }

    #[test]
    fn an_answer_says_the_background_and_the_depth() {
        assert_eq!(answered(ANSWERED), Answer { light: Some(true), indexed: true });
        assert_eq!(answered("\x1b]11;rgb:1/2/3\x07\x1b[?1c"), Answer { light: Some(false), indexed: false });
        assert_eq!(answered("\x1b[?1;2c"), Answer::default());
    }

    #[test]
    fn a_terminal_that_does_not_answer_is_not_waited_for() {
        let started = Instant::now();
        assert_eq!(answered(""), Answer::default());
        // half an answer is still an answer to what it says
        assert_eq!(answered("\x1b]11;rgb:ffff/ffff/ffff\x1b\\"), Answer { light: Some(true), indexed: false });
        assert!(started.elapsed() < Duration::from_secs(5));
        let (terminal, here) = UnixStream::pair().unwrap();
        terminal.shutdown(std::net::Shutdown::Write).unwrap();
        assert_eq!(converse(&here, &here, WAIT).unwrap(), Answer::default());
    }

    #[test]
    fn what_is_not_a_colour_is_not_taken_for_one() {
        for text in ["]11;rgb:", "]11;rgb:ff/ff", "]11;rgb:zz/ff/ff", "]11;rgb:123456789/0/0", "]11;white"] {
            assert_eq!(understand(text), Answer::default(), "{text}");
        }
    }

    proptest! {
        #[test]
        fn a_background_is_as_light_as_it_is_however_it_is_written(level in 0_u32..=0xffff, noise in "[ -~\\x1b]{0,40}") {
            // grey, so that how much each channel weighs says nothing
            let written = [format!("{level:04x}"), format!("{:02x}", level >> 8), format!("{:x}", level >> 12)];
            for (digits, most) in written.iter().zip([0xffff_u32, 0xff, 0xf]) {
                let shown = u32::from_str_radix(digits, 16).unwrap();
                let light = f64::from(shown) / f64::from(most) > 0.5;
                let heard = format!("\x1b]11;rgb:{digits}/{digits}/{digits}\x1b\\");
                prop_assert_eq!(understand(&heard), Answer { light: Some(light), indexed: false });
            }
            // whatever comes, it is read to its end
            understand(&noise);
        }
    }
}
