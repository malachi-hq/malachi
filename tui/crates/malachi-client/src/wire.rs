//! What the generated types stand on: how a value of the API reads, and what a request is.

use std::fmt::{self, Debug, Display, Write as _};

use serde::Deserialize;
use serde::de::{DeserializeOwned, Deserializer, SeqAccess, Visitor};
use serde_json::Value;

use crate::generated::api::Total;
pub use crate::text::Text;

/// A whole number of the API. The node's are 64 bits wide, some with a sign and some without, and this holds both.
pub type Int = i128;

/// The members of a problem that depend on its kind.
pub type Members = serde_json::Map<String, Value>;

/// Declares the words one member can have. A word newer than this client is kept as `Other`, never refused.
macro_rules! words {
    ($(#[$meta:meta])* $name:ident { $($variant:ident = $word:literal,)+ }) => {
        $(#[$meta])*
        #[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
        pub enum $name {
            $(#[doc = concat!("`", $word, "`")] $variant,)+
            /// A word this client does not know.
            Other(Text),
        }

        impl $name {
            /// Every word this client knows.
            pub const ALL: &'static [Self] = &[$(Self::$variant,)+];

            /// The word itself, exact.
            #[must_use]
            pub fn word(&self) -> &str {
                match self {
                    $(Self::$variant => $word,)+
                    Self::Other(word) => word.raw(),
                }
            }
        }

        impl std::fmt::Display for $name {
            fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                match self {
                    $(Self::$variant => f.pad($word),)+
                    Self::Other(word) => word.fmt(f),
                }
            }
        }

        impl<'de> serde::Deserialize<'de> for $name {
            fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
                let word = Text::deserialize(deserializer)?;
                Ok(match word.raw() {
                    $($word => Self::$variant,)+
                    _ => Self::Other(word),
                })
            }
        }

        impl serde::Serialize for $name {
            fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
                serializer.serialize_str(self.word())
            }
        }
    };
}
pub(crate) use words;

/// A value whose type the API leaves open: what a storage policy's field holds, for one.
#[derive(Clone, Debug, PartialEq)]
pub enum Plain {
    /// Nothing: for a policy's field, the rule is off.
    Null,
    /// A number.
    Int(Int),
    /// A text.
    Text(Text),
    /// Several texts.
    List(Vec<Text>),
}

impl<'de> Deserialize<'de> for Plain {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct Any;

        impl<'de> Visitor<'de> for Any {
            type Value = Plain;

            fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str("a whole number, a text, a list of texts or null")
            }

            fn visit_unit<E>(self) -> Result<Plain, E> {
                Ok(Plain::Null)
            }

            fn visit_i64<E>(self, value: i64) -> Result<Plain, E> {
                Ok(Plain::Int(value.into()))
            }

            fn visit_u64<E>(self, value: u64) -> Result<Plain, E> {
                Ok(Plain::Int(value.into()))
            }

            fn visit_str<E>(self, value: &str) -> Result<Plain, E> {
                Ok(Plain::Text(value.into()))
            }

            fn visit_seq<A: SeqAccess<'de>>(self, mut list: A) -> Result<Plain, A::Error> {
                let mut texts = Vec::new();
                while let Some(text) = list.next_element()? {
                    texts.push(text);
                }
                Ok(Plain::List(texts))
            }
        }

        deserializer.deserialize_any(Any)
    }
}

/// Where a request goes: a path and a query, each value encoded.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Address(String);

impl Address {
    /// Adds a part of the path as it is.
    #[must_use]
    pub fn literal(mut self, part: &str) -> Self {
        self.0.push_str(part);
        self
    }

    /// Adds a value as one part of the path.
    #[must_use]
    pub fn part(mut self, value: &str) -> Self {
        self.encode(value);
        self
    }

    /// Adds a value to the query, unless there is none.
    #[must_use]
    pub fn query(mut self, name: &str, value: Option<impl Display>) -> Self {
        let value = value.map(|value| value.to_string()).filter(|value| !value.is_empty());
        if let Some(value) = value {
            self.0.push(if self.0.contains('?') { '&' } else { '?' });
            self.0.push_str(name);
            self.0.push('=');
            self.encode(&value);
        }
        self
    }

    /// The address, for a request.
    #[must_use]
    pub fn as_str(&self) -> &str {
        &self.0
    }

    fn encode(&mut self, value: &str) {
        for byte in value.bytes() {
            if byte.is_ascii_alphanumeric() || b"-._~".contains(&byte) {
                self.0.push(byte.into());
            } else {
                // writing to a String does not fail
                let _ = write!(self.0, "%{byte:02X}");
            }
        }
    }
}

/// A `GET` of the API.
pub trait Request: Clone + Send + Sync {
    /// Its path and query.
    fn address(&self) -> Address;
}

/// A request whose answer is one JSON document.
pub trait Read: Request {
    /// What it answers.
    type Answer: DeserializeOwned + Send;
}

/// A request whose answer is a file.
pub trait Download: Request {}

/// A request whose answer is a stream of events.
pub trait Stream: Request {
    /// What it sends.
    type Event: Event;
}

/// An event of a stream.
pub trait Event: Sized + Send {
    /// The event called `name`, or nothing for one this client does not know.
    ///
    /// # Errors
    /// When `data` is not what such an event carries.
    fn parse(name: &str, data: &str) -> serde_json::Result<Option<Self>>;
}

/// A change to the cluster. The generated file declares the only ones this client can ask for.
pub trait Mutation: Clone + Debug + PartialEq + Send + Sync {
    /// What the node says it would do.
    type Plan: Clone + Debug + DeserializeOwned + PartialEq + Send;
    /// What it answers once it did it.
    type Done: Clone + Debug + DeserializeOwned + PartialEq + Send;

    /// Its path. That of its dry run is under it.
    fn address(&self) -> Address;

    /// What it sends, without what it was computed against.
    ///
    /// # Errors
    /// When it is not an object, which no change of the API is.
    fn body(&self) -> serde_json::Result<Value>;
}

/// A read that answers in pages.
pub trait Paged: Read {
    /// What it lists.
    type Row: Clone + Send;

    /// The same request, for the page `token` opens.
    #[must_use]
    fn at_page(&self, token: String) -> Self;

    /// What an answer lists.
    fn page(answer: Self::Answer) -> Page<Self::Row>;
}

/// One page of a listing.
#[derive(Clone, Debug, PartialEq)]
pub struct Page<Row> {
    /// Its rows.
    pub rows: Vec<Row>,
    /// How many there are in all.
    pub total: Total,
    /// Opens the page after; empty on the last.
    pub next: Text,
    /// How much of the cluster it speaks for.
    pub coverage: Coverage,
}

/// What an answer says about how much of the cluster it covers.
#[derive(Clone, Debug, PartialEq)]
pub struct Coverage {
    /// False once some source did not answer.
    pub complete: bool,
    /// A newer read failed, and this is the last that did not.
    pub stale: bool,
    /// When it was read, where the answer says so.
    pub sampled_at: Option<Text>,
    /// The nodes that did not answer.
    pub unanswered_nodes: Vec<Text>,
    /// The nodes whose release lacks the read.
    pub unsupported_nodes: Vec<Text>,
    /// How many group coordinators did not answer.
    pub unanswered_coordinators: Int,
    /// The membership could not be read, so the other nodes were not asked.
    pub membership_unread: bool,
}

impl Coverage {
    /// The coverage of an answer that covers everything.
    #[must_use]
    pub const fn whole() -> Self {
        Self {
            complete: true,
            stale: false,
            sampled_at: None,
            unanswered_nodes: Vec::new(),
            unsupported_nodes: Vec::new(),
            unanswered_coordinators: 0,
            membership_unread: false,
        }
    }

    /// This coverage and that of the page read after it: as good as the worst of the two.
    #[must_use]
    pub fn and(mut self, next: Self) -> Self {
        for (nodes, more) in
            [(&mut self.unanswered_nodes, next.unanswered_nodes), (&mut self.unsupported_nodes, next.unsupported_nodes)]
        {
            for node in more {
                if !nodes.contains(&node) {
                    nodes.push(node);
                }
            }
        }
        Self {
            // the walk itself carries these from page to page
            complete: next.complete,
            unanswered_coordinators: next.unanswered_coordinators,
            sampled_at: next.sampled_at.or(self.sampled_at),
            stale: self.stale || next.stale,
            membership_unread: self.membership_unread || next.membership_unread,
            ..self
        }
    }
}

/// An answer that says how much of the cluster it covers.
pub trait Covered {
    /// What it says.
    fn coverage(&self) -> Coverage;
}
