//! A change to a topic, from what the operator fills in to how it ended. It is one dialog for the three there are: the
//! form, what the node says it would do, and the outcome.
//!
//! A change is made only from the [`Planned`] the node answered, by the button under it, and the dialog gives it away
//! when that button is pressed. Going back to the form drops it, so what is sent is always what was seen.

use malachi_client::api::{
    BindTopicPolicy, BindTopicPolicyDryRunRequest, BindTopicPolicyResult, Bytes, DeleteTopic, DeleteTopicResult,
    Header, Problem, SendRecord, SendRecordDryRunRequest, SendRecordResult,
};
use malachi_client::failure::{Failure, NotDone};
use malachi_client::http::{Preview, Session};
use malachi_client::wire::Int;
use malachi_tui_core::Key;

use crate::line::Line;

/// What the node is asked about.
#[derive(Clone, Debug, PartialEq)]
pub(crate) enum Asked {
    Send(SendRecord),
    Bind(BindTopicPolicy),
    Delete(DeleteTopic),
}

/// What the node says it would do.
#[derive(Clone, Debug, PartialEq)]
pub(crate) enum Planned {
    Send(Box<Preview<SendRecord>>),
    Bind(Box<Preview<BindTopicPolicy>>),
    Delete(Box<Preview<DeleteTopic>>),
}

/// What it did.
#[derive(Clone, Debug, PartialEq)]
pub(crate) enum Done {
    Sent(Box<SendRecordResult>),
    Bound(Box<BindTopicPolicyResult>),
    Deleted(Box<DeleteTopicResult>),
}

impl Asked {
    pub(crate) async fn preview(self, session: &Session) -> Result<Planned, Failure> {
        Ok(match self {
            Self::Send(change) => Planned::Send(Box::new(session.preview(change).await?)),
            Self::Bind(change) => Planned::Bind(Box::new(session.preview(change).await?)),
            Self::Delete(change) => Planned::Delete(Box::new(session.preview(change).await?)),
        })
    }
}

impl Planned {
    pub(crate) async fn apply(self, session: &Session) -> Result<Done, NotDone> {
        Ok(match self {
            Self::Send(preview) => Done::Sent(Box::new(session.apply(*preview).await?)),
            Self::Bind(preview) => Done::Bound(Box::new(session.apply(*preview).await?)),
            Self::Delete(preview) => Done::Deleted(Box::new(session.apply(*preview).await?)),
        })
    }

    /// Whether the topic's name has to be typed first: for what discards records, or may. What could not be counted is
    /// never taken for nothing.
    pub(crate) fn asks_name(&self) -> bool {
        match self {
            Self::Send(_) => false,
            Self::Delete(_) => true,
            Self::Bind(preview) => {
                let plan = &preview.plan.plan;
                let discards = plan.records.as_ref().is_none_or(|total| total.is_lower_bound() || total.count > 0);
                plan.estimate.is_some() || discards || plan.segments_expiring.is_some_and(|count| count > 0)
            }
        }
    }
}

/// How a key or a value is written.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) enum Written {
    #[default]
    Text,
    Base64,
    /// There is none, which only a key can be.
    None,
}

/// The record being written.
#[derive(Clone, Debug)]
pub(crate) struct Draft {
    pub key_as: Written,
    pub key: Line,
    pub value_as: Written,
    pub value: Line,
    /// For the values of all of them: a record with some of each is rare.
    pub headers_as: Written,
    pub headers: Vec<(Line, Line)>,
}

impl Draft {
    fn new() -> Self {
        Self {
            key_as: Written::Text,
            key: Line::default(),
            value_as: Written::Text,
            value: Line::several(),
            headers_as: Written::Text,
            headers: Vec::new(),
        }
    }

    /// The record it writes, or the field that is in the way and what is wrong with it.
    fn record(&self) -> Result<SendRecordDryRunRequest, (Slot, &'static str)> {
        let typed = |slot, line: &Line, written| {
            Bytes::typed(line.text(), written == Written::Base64).ok_or((slot, "send.invalid_base64"))
        };
        let key = if self.key_as == Written::None { None } else { Some(typed(Slot::Key, &self.key, self.key_as)?) };
        let value = typed(Slot::Value, &self.value, self.value_as)?;
        let mut headers = Vec::new();
        for (at, (name, value)) in self.headers.iter().enumerate() {
            // a line nothing was typed on is not a header
            if name.text().is_empty() && value.text().is_empty() {
                continue;
            }
            if name.text().is_empty() {
                return Err((Slot::Name(at), "tui.change.header_needs_name"));
            }
            headers.push(Header {
                name: typed(Slot::Name(at), name, Written::Text)?,
                value: typed(Slot::Holds(at), value, self.headers_as)?,
            });
        }
        Ok(SendRecordDryRunRequest { key, value, headers: Some(headers) })
    }
}

/// What there is to fill in.
#[derive(Clone, Debug)]
pub(crate) enum Form {
    Send(Draft),
    /// The policy, or none.
    Bind(Option<String>),
    /// Nothing: the node is asked at once.
    Delete,
}

/// The policies there are to bind.
#[derive(Clone, Debug, Default)]
pub(crate) enum Policies {
    #[default]
    Loading,
    Read(Vec<String>),
    Unread(Failure),
}

/// Something in the dialog that hears the keys.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Slot {
    KeyAs,
    Key,
    ValueAs,
    Value,
    HeadersAs,
    Name(usize),
    /// The value of that header.
    Holds(usize),
    AddHeader,
    Policy,
    /// The topic's name, to confirm.
    Confirm,
    Button(Button),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Button {
    Edit,
    Cancel,
    Preview,
    Apply,
    Close,
    /// Opens the record that was sent.
    Open,
    /// Looks for the record that may have been sent.
    Look,
    /// Asks the node again.
    Again,
}

/// How far it is.
#[derive(Clone, Debug)]
pub(crate) enum Step {
    /// What is wrong with the form is a key of the catalogue.
    Filling(Option<&'static str>),
    Asking,
    Planned {
        planned: Planned,
        confirm: Line,
    },
    /// On its way. `leaving` once the operator asked to quit all the same.
    Making {
        leaving: bool,
    },
    Done(Done),
    Refused(Failure),
    Stale(Box<Problem>),
    Unknown(Failure),
}

/// What the dialog has the console do.
#[derive(Clone, Debug, PartialEq)]
pub(crate) enum Act {
    Close,
    Ask(Asked),
    Make(Planned),
    /// Open the record at this cursor.
    Open(String),
    /// Look for a record with this key.
    Look(Option<Bytes>),
}

#[derive(Clone, Debug)]
pub(crate) struct Dialog {
    pub topic: String,
    pub form: Form,
    pub step: Step,
    pub policies: Policies,
    /// What tells the answers it waits for from those of a dialog that was closed.
    pub run: u64,
    pub focus: Slot,
}

impl Dialog {
    pub(crate) fn send(topic: String) -> Self {
        Self::new(topic, Form::Send(Draft::new()), Slot::Key)
    }

    /// Starts at the policy the topic follows now.
    pub(crate) fn bind(topic: String, policy: Option<String>) -> Self {
        Self::new(topic, Form::Bind(policy), Slot::Policy)
    }

    pub(crate) fn delete(topic: String) -> Self {
        Self::new(topic, Form::Delete, Slot::Button(Button::Cancel))
    }

    fn new(topic: String, form: Form, focus: Slot) -> Self {
        Self { topic, form, step: Step::Filling(None), policies: Policies::Loading, run: 0, focus }
    }

    /// Whether a change is on its way.
    pub(crate) fn is_making(&self) -> bool {
        matches!(self.step, Step::Making { .. })
    }

    /// Whether the end of the session waits for it to be closed: a change is on its way, or how it ended is on the
    /// screen, which may be that nobody knows.
    pub(crate) fn holds_the_end(&self) -> bool {
        !matches!(self.step, Step::Filling(_) | Step::Asking | Step::Planned { .. })
    }

    /// What hears the keys now, in the order `tab` goes through it.
    pub(crate) fn slots(&self) -> Vec<Slot> {
        let mut slots = Vec::new();
        match (&self.step, &self.form) {
            (Step::Filling(_), Form::Send(draft)) => {
                slots.push(Slot::KeyAs);
                if draft.key_as != Written::None {
                    slots.push(Slot::Key);
                }
                slots.extend([Slot::ValueAs, Slot::Value]);
                if !draft.headers.is_empty() {
                    slots.push(Slot::HeadersAs);
                }
                slots.extend((0..draft.headers.len()).flat_map(|at| [Slot::Name(at), Slot::Holds(at)]));
                slots.push(Slot::AddHeader);
            }
            (Step::Filling(_), Form::Bind(_)) => slots.push(Slot::Policy),
            (Step::Planned { planned, .. }, _) if planned.asks_name() => slots.push(Slot::Confirm),
            _ => {}
        }
        slots.extend(self.buttons().iter().copied().map(Slot::Button));
        slots
    }

    /// The buttons, from the left.
    pub(crate) fn buttons(&self) -> &'static [Button] {
        use Button::{Again, Apply, Cancel, Close, Edit, Look, Open, Preview};
        let has_form = !matches!(self.form, Form::Delete);
        match &self.step {
            Step::Filling(_) => &[Cancel, Preview],
            Step::Asking => &[Cancel],
            Step::Planned { .. } if has_form => &[Edit, Cancel, Apply],
            Step::Planned { .. } => &[Cancel, Apply],
            Step::Making { .. } => &[],
            Step::Done(Done::Sent(_)) => &[Close, Open],
            Step::Unknown(_) if matches!(self.form, Form::Send(_)) => &[Close, Look],
            Step::Done(_) | Step::Unknown(_) => &[Close],
            Step::Refused(_) if has_form => &[Edit, Close],
            Step::Refused(_) | Step::Stale(_) => &[Close, Again],
        }
    }

    /// Whether the button under the plan does something yet.
    pub(crate) fn can_apply(&self) -> bool {
        match &self.step {
            Step::Planned { planned, confirm } => !planned.asks_name() || confirm.text() == self.topic,
            _ => false,
        }
    }

    /// The policies to choose from. The first is none, which has the topic follow the global values.
    pub(crate) fn offered(&self) -> Vec<Option<&str>> {
        match &self.policies {
            Policies::Read(names) => {
                std::iter::once(None).chain(names.iter().map(|name| Some(name.as_str()))).collect()
            }
            _ => Vec::new(),
        }
    }

    /// Goes to `step`, on the button that changes nothing, or on the name there is to type.
    fn enter(&mut self, step: Step) {
        self.step = step;
        let slots = self.slots();
        let first = [Slot::Confirm, Slot::Button(Button::Cancel), Slot::Button(Button::Close)];
        self.focus = first.into_iter().find(|slot| slots.contains(slot)).unwrap_or(Slot::Button(Button::Cancel));
    }

    /// Asks the node what the form would do, or says what is wrong with it.
    pub(crate) fn ask(&mut self) -> Option<Act> {
        let topic = self.topic.clone();
        let asked = match &self.form {
            Form::Send(draft) => match draft.record() {
                Ok(body) => Asked::Send(SendRecord { topic, body }),
                Err((slot, wrong)) => {
                    (self.step, self.focus) = (Step::Filling(Some(wrong)), slot);
                    return None;
                }
            },
            Form::Bind(policy) => {
                // what is not there to be seen is not there to be bound
                if !self.offered().contains(&policy.as_deref()) {
                    return None;
                }
                let body = BindTopicPolicyDryRunRequest { policy: policy.as_deref().map(Into::into) };
                Asked::Bind(BindTopicPolicy { topic, body })
            }
            Form::Delete => Asked::Delete(DeleteTopic { topic }),
        };
        self.enter(Step::Asking);
        Some(Act::Ask(asked))
    }

    /// Hears what the node would do.
    pub(crate) fn planned(&mut self, result: Result<Planned, Failure>) {
        self.enter(match result {
            Ok(planned) => Step::Planned { planned, confirm: Line::default() },
            Err(failure) => Step::Refused(failure),
        });
    }

    /// Hears how it ended.
    pub(crate) fn made(&mut self, result: Result<Done, NotDone>) {
        self.enter(match result {
            Ok(done) => Step::Done(done),
            Err(NotDone::Refused(failure)) => Step::Refused(failure),
            Err(NotDone::Stale(problem)) => Step::Stale(problem),
            Err(NotDone::Unknown(failure)) => Step::Unknown(failure),
        });
    }

    fn press_button(&mut self, button: Button) -> Option<Act> {
        match button {
            Button::Cancel | Button::Close => Some(Act::Close),
            Button::Edit => {
                self.step = Step::Filling(None);
                self.focus = self.slots().first().copied().unwrap_or(Slot::Button(Button::Cancel));
                None
            }
            Button::Preview | Button::Again => self.ask(),
            Button::Apply => {
                if !self.can_apply() {
                    self.focus = Slot::Confirm;
                    return None;
                }
                let making = Step::Making { leaving: false };
                let Step::Planned { planned, .. } = std::mem::replace(&mut self.step, making) else { return None };
                Some(Act::Make(planned))
            }
            Button::Open => match &self.step {
                Step::Done(Done::Sent(sent)) => Some(Act::Open(sent.result.cursor.raw().to_owned())),
                _ => None,
            },
            Button::Look => match &self.form {
                Form::Send(draft) => Some(Act::Look(draft.record().ok().and_then(|record| record.key))),
                _ => None,
            },
        }
    }

    fn line(&mut self) -> Option<&mut Line> {
        match (self.focus, &mut self.form, &mut self.step) {
            (Slot::Confirm, _, Step::Planned { confirm, .. }) => Some(confirm),
            (Slot::Key, Form::Send(draft), _) => Some(&mut draft.key),
            (Slot::Value, Form::Send(draft), _) => Some(&mut draft.value),
            (Slot::Name(at), Form::Send(draft), _) => draft.headers.get_mut(at).map(|(name, _)| name),
            (Slot::Holds(at), Form::Send(draft), _) => draft.headers.get_mut(at).map(|(_, value)| value),
            _ => None,
        }
    }

    fn next(&mut self, back: bool) {
        let slots = self.slots();
        let at = slots.iter().position(|slot| *slot == self.focus).unwrap_or(0);
        let by = if back { slots.len().saturating_sub(1) } else { 1 };
        if let Some(next) = slots.get((at + by) % slots.len().max(1)) {
            self.focus = *next;
        }
    }

    // One option to either side, round and round.
    fn turn(&mut self, slot: Slot, back: bool) {
        let options = if slot == Slot::KeyAs { 3 } else { 2 };
        let at = self.chosen(slot).unwrap_or(0);
        self.choose(slot, (at + if back { options - 1 } else { 1 }) % options);
    }

    /// Which option a choice has, or nothing for what is none.
    pub(crate) fn chosen(&self, slot: Slot) -> Option<usize> {
        let Form::Send(draft) = &self.form else { return None };
        let written = match slot {
            Slot::KeyAs => draft.key_as,
            Slot::ValueAs => draft.value_as,
            Slot::HeadersAs => draft.headers_as,
            _ => return None,
        };
        Some(match written {
            Written::Text => 0,
            Written::Base64 => 1,
            Written::None => 2,
        })
    }

    fn choose(&mut self, slot: Slot, option: usize) {
        if slot == Slot::Policy {
            let chosen = self.offered().get(option).map(|name| name.map(str::to_owned));
            if let (Some(chosen), Form::Bind(policy)) = (chosen, &mut self.form) {
                *policy = chosen;
            }
            return;
        }
        let Form::Send(draft) = &mut self.form else { return };
        let written = match option {
            0 => Written::Text,
            1 => Written::Base64,
            _ => Written::None,
        };
        match slot {
            Slot::KeyAs => draft.key_as = written,
            Slot::ValueAs => draft.value_as = written,
            Slot::HeadersAs => draft.headers_as = written,
            _ => return,
        }
        self.step = Step::Filling(None);
    }

    fn move_policy(&mut self, back: bool) -> bool {
        let Form::Bind(policy) = &self.form else { return false };
        let offered = self.offered();
        let at = offered.iter().position(|name| *name == policy.as_deref());
        let to = match at {
            // the one it follows is gone: any key takes the first there is
            None => Some(0),
            Some(at) if back => at.checked_sub(1),
            Some(at) => Some(at + 1),
        };
        let Some(to) = to.filter(|to| *to < offered.len()) else { return false };
        self.choose(Slot::Policy, to);
        true
    }

    /// Takes a key. While a change is on its way there is nothing to press.
    pub(crate) fn press(&mut self, key: Key) -> Option<Act> {
        if self.is_making() {
            return None;
        }
        match (self.focus, key) {
            (_, Key::Esc) => return Some(Act::Close),
            (_, Key::Tab | Key::BackTab) => self.next(key == Key::BackTab),
            (Slot::Name(at), Key::Backspace) if self.drop_header(at) => {}
            (Slot::Button(button), Key::Enter | Key::Char(' ')) => return self.press_button(button),
            (Slot::AddHeader, Key::Enter | Key::Char(' ')) => self.add_header(),
            (slot @ (Slot::KeyAs | Slot::ValueAs | Slot::HeadersAs), Key::Left | Key::Right | Key::Char(' ')) => {
                self.turn(slot, key == Key::Left);
            }
            (Slot::Policy, Key::Up | Key::Down) if self.move_policy(key == Key::Up) => {}
            _ => {
                if self.line().is_some_and(|line| line.press(key)) {
                    self.forgive();
                } else if matches!(key, Key::Enter | Key::Down) {
                    self.next(false);
                } else if key == Key::Up {
                    self.next(true);
                } else if matches!((self.focus, key), (Slot::Button(_), Key::Left | Key::Right)) {
                    self.next(key == Key::Left);
                }
            }
        }
        None
    }

    // What was wrong is being put right.
    fn forgive(&mut self) {
        if let Step::Filling(wrong) = &mut self.step {
            *wrong = None;
        }
    }

    fn add_header(&mut self) {
        if let Form::Send(draft) = &mut self.form {
            draft.headers.push(<(Line, Line)>::default());
            self.focus = Slot::Name(draft.headers.len() - 1);
        }
    }

    // Takes out a header with nothing in it.
    fn drop_header(&mut self, at: usize) -> bool {
        let Form::Send(draft) = &mut self.form else { return false };
        let is_empty = |(name, value): &(Line, Line)| name.text().is_empty() && value.text().is_empty();
        if !draft.headers.get(at).is_some_and(is_empty) {
            return false;
        }
        draft.headers.remove(at);
        self.focus = at.checked_sub(1).map_or(Slot::AddHeader, Slot::Name);
        true
    }

    /// Takes what was pasted into the field in focus.
    pub(crate) fn paste(&mut self, text: &str) {
        let Some(all) = self.line().map(|line| line.insert(text)) else { return };
        if let Step::Filling(wrong) = &mut self.step {
            *wrong = (!all).then_some("tui.change.paste_cut");
        }
    }

    /// Takes a click on what is at `slot` of its slots, and on one of its options when it has any.
    pub(crate) fn click(&mut self, slot: usize, option: Option<usize>) -> Option<Act> {
        let slot = *self.slots().get(slot)?;
        self.focus = slot;
        match (slot, option) {
            (_, Some(option)) => self.choose(slot, option),
            (Slot::Button(button), None) => return self.press_button(button),
            (Slot::AddHeader, None) => self.add_header(),
            _ => {}
        }
        None
    }
}

/// What a change does, as the plan says it, in the words of the catalogue.
pub(crate) enum Consequence {
    /// A text with places to fill.
    Text(&'static str, &'static str, String),
    /// A text for so many things, and their names when it has any.
    Count(&'static str, Int, String),
}

impl Planned {
    /// Everything it does beyond the fields it sets.
    pub(crate) fn consequences(&self) -> Vec<Consequence> {
        use malachi_client::format;

        use Consequence::{Count, Text};

        let uncounted = || Text("confirm.estimate_unavailable", "", String::new());
        let records = |total: &malachi_client::api::Total| {
            if total.is_lower_bound() {
                Text("confirm.records_at_least", "count", format::int(total.count))
            } else {
                Count("confirm.records", total.count, String::new())
            }
        };
        let named = |names: &[malachi_client::text::Text], count: Int| {
            let mut shown: Vec<_> = names.iter().take(5).map(ToString::to_string).collect();
            if Int::try_from(names.len()).is_ok_and(|named| named < count) {
                shown.push("…".to_owned());
            }
            shown.join(", ")
        };
        let mut all = Vec::new();
        match self {
            Self::Send(_) => {}
            Self::Bind(preview) => {
                let plan = &preview.plan.plan;
                if let Some(topics) = plan.topics.as_ref().filter(|topics| topics.count > 0) {
                    all.push(Count("confirm.topics", topics.count, named(&topics.names, topics.count)));
                }
                if plan.estimate.is_some() {
                    all.push(uncounted());
                    return all;
                }
                all.extend(plan.records.as_ref().map(records));
                all.extend(
                    plan.segments_expiring.map(|count| Count("confirm.segments_expiring", count, String::new())),
                );
                all.extend(
                    plan.records_kept.as_ref().map(|kept| Text("confirm.records_kept", "count", format::total(kept))),
                );
            }
            Self::Delete(preview) => {
                let plan = &preview.plan.plan;
                all.push(plan.records.as_ref().map_or_else(uncounted, records));
                let more = if plan.bytes.is_lower_bound() { "+" } else { "" };
                all.push(Text("confirm.bytes", "bytes", format!("{}{more}", format::bytes(plan.bytes.count))));
                all.push(Count("confirm.ranges", plan.ranges.total, String::new()));
                if plan.groups.count > 0 {
                    all.push(Count("confirm.groups", plan.groups.count, named(&plan.groups.names, plan.groups.count)));
                }
                if let Some(kept) = plan.acls_kept.as_ref().filter(|kept| kept.count > 0) {
                    all.push(Count("confirm.acls_kept", kept.count, String::new()));
                }
                if !plan.silent_replicas.is_empty() {
                    let nodes: Vec<_> = plan.silent_replicas.iter().map(ToString::to_string).collect();
                    all.push(Text("confirm.silent_replicas", "nodes", nodes.join(", ")));
                }
                let within = format::duration(format::float(preview.plan.views_refresh_ms));
                all.push(Text("confirm.views_refresh", "duration", within));
            }
        }
        all
    }
}
