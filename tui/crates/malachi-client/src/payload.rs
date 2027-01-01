//! A record's bytes, for a person to read.

use std::borrow::Cow;
use std::fmt::Write as _;

use base64::Engine as _;
use base64::engine::general_purpose::STANDARD;

use crate::api::{Bytes, BytesEncoding};

/// How many characters a preview shows.
const PREVIEWED: usize = 160;
/// How many bytes a preview of what is no text shows.
const PREVIEWED_BYTES: usize = 32;
/// The indentation of a deeper text would outgrow the text itself.
const DEEPEST: usize = 64;

impl Bytes {
    /// What was typed, as the node takes it, or nothing when it is not the Base64 it is said to be.
    #[must_use]
    pub fn typed(text: &str, base64: bool) -> Option<Self> {
        if !base64 {
            return Some(Self { encoding: BytesEncoding::Utf8, data: text.into() });
        }
        // a Base64 text is often pasted over several lines
        let data: String = text.split_whitespace().collect();
        STANDARD.decode(&data).ok()?;
        Some(Self { encoding: BytesEncoding::Base64, data: data.into() })
    }

    /// Its text, or nothing when it is not text.
    #[must_use]
    pub fn text(&self) -> Option<&str> {
        (self.encoding == BytesEncoding::Utf8).then(|| self.data.raw())
    }

    /// The bytes the producer wrote.
    #[must_use]
    pub fn bytes(&self) -> Cow<'_, [u8]> {
        match self.encoding {
            BytesEncoding::Base64 => STANDARD.decode(self.data.raw()).unwrap_or_default().into(),
            _ => self.data.raw().as_bytes().into(),
        }
    }

    /// Its start on one line: the text, or the bytes when they are not text.
    #[must_use]
    pub fn preview(&self) -> String {
        if let Some(text) = self.text() {
            let mut chars = text.chars();
            let start: String = chars.by_ref().take(PREVIEWED).collect();
            return if chars.next().is_some() { start + "…" } else { start };
        }
        // four characters of base64 are three bytes
        let start = self.data.raw().get(..44).unwrap_or(self.data.raw());
        let start = STANDARD.decode(start).unwrap_or_default();
        let shown = in_hex(start.get(..PREVIEWED_BYTES).unwrap_or(&start));
        if start.len() > PREVIEWED_BYTES { shown + "…" } else { shown }
    }

    /// All of it as its preview writes it: the text, or the bytes when they are not text.
    #[must_use]
    pub fn whole(&self) -> String {
        self.text().map_or_else(|| in_hex(&self.bytes()), str::to_owned)
    }
}

fn in_hex(bytes: &[u8]) -> String {
    let mut shown = String::with_capacity(2 + bytes.len() * 2);
    shown.push_str("0x");
    for byte in bytes {
        let _ = write!(shown, "{byte:02x}");
    }
    shown
}

/// JSON text over several lines, or nothing for a text that is not JSON. Only the space between the tokens changes: a
/// number keeps every digit, and a name written twice shows twice, which reading and writing it back would lose.
#[must_use]
pub fn indent_json(text: &str) -> Option<String> {
    serde_json::from_str::<serde::de::IgnoredAny>(text).ok()?;
    let mut out = String::with_capacity(text.len() * 2);
    let mut depth = 0_usize;
    let mut opened = false;
    let mut rest = text.trim_start();
    while let Some(first) = rest.chars().next() {
        let (token, after) = rest.split_at(token_length(rest));
        let closes = matches!(first, '}' | ']');
        if closes {
            depth = depth.checked_sub(1)?;
        }
        // an empty object or list stays on its line
        if opened != closes {
            break_line(&mut out, depth);
        }
        opened = matches!(first, '{' | '[');
        if opened {
            depth += 1;
        }
        if depth > DEEPEST {
            return None;
        }
        out.push_str(token);
        match first {
            ':' => out.push(' '),
            ',' => break_line(&mut out, depth),
            _ => {}
        }
        rest = after.trim_start();
    }
    Some(out)
}

fn break_line(out: &mut String, depth: usize) {
    out.push('\n');
    out.extend(std::iter::repeat_n("  ", depth));
}

fn token_length(rest: &str) -> usize {
    let bytes = rest.as_bytes();
    match bytes.first() {
        Some(b'"') => {
            let mut escaped = false;
            let end = bytes.iter().skip(1).position(|byte| {
                let ends = *byte == b'"' && !escaped;
                escaped = *byte == b'\\' && !escaped;
                ends
            });
            end.map_or(bytes.len(), |end| end + 2)
        }
        Some(b'{' | b'}' | b'[' | b']' | b':' | b',') => 1,
        _ => rest.find(|char: char| char.is_whitespace() || "{}[]:,\"".contains(char)).unwrap_or(bytes.len()),
    }
}

/// Sixteen bytes to a line: where the line starts, the bytes, and those that are printable ASCII.
#[must_use]
pub fn hex_dump(bytes: &[u8]) -> Vec<String> {
    let line = |(index, part): (usize, &[u8])| {
        let mut shown = format!("{:08x}  ", index * 16);
        for byte in part {
            let _ = write!(shown, "{byte:02x} ");
        }
        let ascii = part.iter().map(|byte| if (32..127).contains(byte) { char::from(*byte) } else { '.' });
        format!("{shown:<59}{}", ascii.collect::<String>())
    };
    bytes.chunks(16).enumerate().map(line).collect()
}

#[cfg(test)]
mod tests {
    use proptest::prelude::*;
    use serde_json::Value;

    use super::*;

    #[test]
    fn what_is_typed_is_taken_as_it_is_or_not_at_all() {
        let text = Bytes::typed(" a\n\tb ", false).unwrap();
        assert_eq!((text.encoding.word(), text.data.raw()), ("utf8", " a\n\tb "));
        let base64 = Bytes::typed(" AP8=\n", true).unwrap();
        assert_eq!((base64.encoding.word(), base64.data.raw()), ("base64", "AP8="));
        assert_eq!(Bytes::typed("", true).unwrap().data.raw(), "");
        for wrong in ["AP8", "não", "AP8=x"] {
            assert_eq!(Bytes::typed(wrong, true), None, "{wrong}");
        }
    }

    fn json() -> impl Strategy<Value = Value> {
        let one = prop_oneof![
            Just(Value::Null),
            any::<bool>().prop_map(Value::from),
            any::<i64>().prop_map(Value::from),
            "[ -~é\\n\\t]{0,12}".prop_map(Value::from),
        ];
        one.prop_recursive(5, 40, 6, |inner| {
            let name = "[a-z\"\\\\{}\\[\\]:, ]{0,6}";
            prop_oneof![
                prop::collection::vec(inner.clone(), 0..6).prop_map(Value::from),
                prop::collection::btree_map(name, inner, 0..6).prop_map(|map| Value::Object(map.into_iter().collect())),
            ]
        })
    }

    proptest! {
        #[test]
        fn laying_json_out_changes_nothing_it_says(value in json(), text in "[\\[\\]{}:,\"\\\\ a1é]{0,30}") {
            for written in [value.to_string(), serde_json::to_string_pretty(&value).unwrap()] {
                let laid_out = indent_json(&written).unwrap();
                prop_assert_eq!(&serde_json::from_str::<Value>(&laid_out).unwrap(), &value);
                let again = indent_json(&laid_out);
                prop_assert_eq!(again, Some(laid_out));
            }
            let is_json = serde_json::from_str::<serde::de::IgnoredAny>(&text).is_ok();
            prop_assert_eq!(indent_json(&text).is_some(), is_json);
        }
    }

    fn utf8(data: &str) -> Bytes {
        Bytes { encoding: BytesEncoding::Utf8, data: data.into() }
    }

    fn base64(bytes: &[u8]) -> Bytes {
        Bytes { encoding: BytesEncoding::Base64, data: STANDARD.encode(bytes).into() }
    }

    #[test]
    fn json_is_laid_out_without_touching_a_digit_or_a_name() {
        let text = r#" {"id":9007199254740993,"rate":1.10,"id":[1,{}],"e":[ ],"t":"a\"{,:}\\"} "#;
        let laid_out = "{\n  \"id\": 9007199254740993,\n  \"rate\": 1.10,\n  \"id\": [\n    1,\n    {}\n  ],\n  \"e\": [],\n  \
                        \"t\": \"a\\\"{,:}\\\\\"\n}";
        assert_eq!(indent_json(text).as_deref(), Some(laid_out));
        assert_eq!(indent_json("7").as_deref(), Some("7"));
        assert_eq!(indent_json("[]").as_deref(), Some("[]"));
        assert_eq!(indent_json("plain"), None);
        assert_eq!(indent_json(""), None);
    }

    #[test]
    fn a_text_nested_to_do_harm_is_left_as_it_is() {
        assert_eq!(indent_json(&("[".repeat(100) + &"]".repeat(100))), None);
        assert_eq!(indent_json(&("[".repeat(30_000) + &"]".repeat(30_000))), None);
    }

    #[test]
    fn bytes_that_are_no_text_show_as_bytes() {
        let bytes = base64(&[0, 0xff, b'A', b'B'].repeat(5));
        assert_eq!(bytes.text(), None);
        assert_eq!(
            hex_dump(&bytes.bytes()),
            [
                "00000000  00 ff 41 42 00 ff 41 42 00 ff 41 42 00 ff 41 42  ..AB..AB..AB..AB",
                "00000010  00 ff 41 42                                      ..AB",
            ]
        );
        assert_eq!(base64(&[0xff, 1]).preview(), "0xff01");
        assert_eq!(base64(&[0xff; 100]).preview(), format!("0x{}…", "ff".repeat(32)));
        assert_eq!(utf8("é").preview(), "é");
        assert_eq!(utf8(&"x".repeat(200)).preview(), format!("{}…", "x".repeat(160)));
        assert_eq!(utf8("é").bytes().len(), 2);
        assert_eq!(utf8(&"x".repeat(200)).whole(), "x".repeat(200));
        assert_eq!(base64(&[0xff; 100]).whole(), format!("0x{}", "ff".repeat(100)));
    }
}
