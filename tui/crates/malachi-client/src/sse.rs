//! The event stream format, read from bytes that may be cut anywhere.

use std::collections::VecDeque;
use std::time::Duration;

use crate::failure::Failure;

/// The longest event taken: a snapshot of some hundred thousand topics is below it.
const LONGEST_EVENT: usize = 32 * 1024 * 1024;

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum Item {
    Event { name: String, id: Option<String>, data: String },
    Retry(Duration),
}

/// Takes bytes with [`Parser::feed`] and gives what they complete with [`Parser::next`].
#[derive(Debug, Default)]
pub(crate) struct Parser {
    started: bool,
    // the start of a line that has not ended
    line: Vec<u8>,
    // the last line ended in a carriage return, so a line feed right after it ends nothing
    returned: bool,
    name: String,
    // none until the event has a data line, which may be empty
    data: Option<String>,
    id: Option<String>,
    items: VecDeque<Item>,
    too_long: bool,
}

impl Parser {
    pub(crate) fn feed(&mut self, bytes: &[u8]) {
        for &byte in bytes {
            match byte {
                b'\n' if self.returned => self.returned = false,
                b'\n' | b'\r' => {
                    self.returned = byte == b'\r';
                    let line = std::mem::take(&mut self.line);
                    self.end_line(&line);
                }
                _ => {
                    self.returned = false;
                    if self.line.len() + self.data.as_ref().map_or(0, String::len) < LONGEST_EVENT {
                        self.line.push(byte);
                    } else {
                        self.too_long = true;
                    }
                }
            }
        }
    }

    pub(crate) fn has_next(&self) -> bool {
        self.too_long || !self.items.is_empty()
    }

    pub(crate) fn next(&mut self) -> Result<Option<Item>, Failure> {
        match self.items.pop_front() {
            None if self.too_long => Err(Failure::TooLong(LONGEST_EVENT)),
            item => Ok(item),
        }
    }

    fn end_line(&mut self, line: &[u8]) {
        let line = String::from_utf8_lossy(line);
        let mut line = line.as_ref();
        if !std::mem::replace(&mut self.started, true) {
            line = line.trim_start_matches('\u{feff}');
        }
        if line.is_empty() {
            return self.end_event();
        }
        let (field, value) = line.split_once(':').unwrap_or((line, ""));
        let value = value.strip_prefix(' ').unwrap_or(value);
        match field {
            "event" => value.clone_into(&mut self.name),
            "data" => match &mut self.data {
                Some(data) => {
                    data.push('\n');
                    data.push_str(value);
                }
                None => self.data = Some(value.to_owned()),
            },
            "id" if !value.contains('\0') => self.id = Some(value.to_owned()).filter(|id| !id.is_empty()),
            "retry" if !value.is_empty() && value.bytes().all(|byte| byte.is_ascii_digit()) => {
                if let Ok(ms) = value.parse() {
                    self.items.push_back(Item::Retry(Duration::from_millis(ms)));
                }
            }
            // a comment, such as a heartbeat, or a field that means nothing
            _ => {}
        }
    }

    fn end_event(&mut self) {
        let name = std::mem::take(&mut self.name);
        if let Some(data) = self.data.take() {
            let name = if name.is_empty() { "message".to_owned() } else { name };
            // the id of an event stands until another replaces it
            self.items.push_back(Item::Event { name, id: self.id.clone(), data });
        }
    }
}

#[cfg(test)]
mod tests {
    use proptest::prelude::*;

    use super::*;

    fn read(parts: &[&[u8]]) -> Vec<Item> {
        let mut parser = Parser::default();
        for part in parts {
            parser.feed(part);
        }
        std::iter::from_fn(|| parser.next().unwrap()).collect()
    }

    fn event(name: &str, id: Option<&str>, data: &str) -> Item {
        Item::Event { name: name.to_owned(), id: id.map(str::to_owned), data: data.to_owned() }
    }

    const STREAM: &str = "\u{feff}retry: 5000\r\n\r\n: heartbeat\n\nid: 7.a\nevent: gap\ndata: {\"a\":\ndata:  1}\n\n\
        data\r\rid\nevent: ação\rdata: é\n\nretry: soon\nunknown: x\nevent: without data\n\n";

    #[test]
    fn a_stream_is_read_as_the_standard_says() {
        assert_eq!(
            read(&[STREAM.as_bytes()]),
            [
                Item::Retry(Duration::from_secs(5)),
                event("gap", Some("7.a"), "{\"a\":\n 1}"),
                event("message", Some("7.a"), ""),
                event("ação", None, "é"),
            ]
        );
    }

    #[test]
    fn an_event_the_stream_ended_inside_of_is_not_one() {
        assert_eq!(read(&[b"data: 1\n"]), []);
    }

    #[test]
    fn an_event_with_no_end_is_refused_and_not_kept() {
        let mut parser = Parser::default();
        parser.feed(b"data: 1\n\n");
        let part = vec![b'x'; 1 << 20];
        for _ in 0..33 {
            parser.feed(&part);
        }
        assert!(parser.line.len() <= LONGEST_EVENT);
        assert_eq!(parser.next(), Ok(Some(event("message", None, "1"))));
        assert!(parser.has_next());
        assert_eq!(parser.next(), Err(Failure::TooLong(LONGEST_EVENT)));
    }

    proptest! {
        #[test]
        fn where_the_bytes_are_cut_changes_nothing(cuts in prop::collection::vec(0..STREAM.len(), 0..12)) {
            let mut cuts = cuts;
            cuts.sort_unstable();
            let mut rest = STREAM.as_bytes();
            let mut taken = 0;
            let mut parts = Vec::new();
            for cut in cuts {
                let (part, after) = rest.split_at(cut - taken);
                parts.push(part);
                rest = after;
                taken = cut;
            }
            parts.push(rest);
            prop_assert_eq!(read(&parts), read(&[STREAM.as_bytes()]));
        }
    }
}
