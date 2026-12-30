//! Where the operator is: the router, the stack of modals over it, and the focus within a screen.

/// What `Back` closed.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Closed<R, M> {
    /// The modal on top.
    Modal(M),
    /// The innermost screen.
    Screen(R),
    /// Nothing: the outermost screen stays.
    Nothing,
}

/// The screens opened one from another, and the modals over them. One step back closes one thing.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Nav<R, M> {
    root: R,
    inner: Vec<R>,
    modals: Vec<M>,
}

impl<R, M> Nav<R, M> {
    /// At `root`, with nothing over it.
    pub const fn new(root: R) -> Self {
        Self { root, inner: Vec::new(), modals: Vec::new() }
    }

    /// Goes to a screen that is not inside this one, and closes everything else.
    pub fn go(&mut self, root: R) {
        *self = Self::new(root);
    }

    /// Opens a screen inside this one.
    pub fn open(&mut self, screen: R) {
        self.modals.clear();
        self.inner.push(screen);
    }

    /// The screen that shows.
    #[must_use]
    pub fn screen(&self) -> &R {
        self.inner.last().unwrap_or(&self.root)
    }

    /// The screen that shows, to change it in its place.
    pub fn screen_mut(&mut self) -> &mut R {
        self.inner.last_mut().unwrap_or(&mut self.root)
    }

    /// The way to the screen that shows, from the outermost.
    pub fn path(&self) -> impl Iterator<Item = &R> {
        std::iter::once(&self.root).chain(&self.inner)
    }

    /// Puts a modal over the screen and over any other modal.
    pub fn push(&mut self, modal: M) {
        self.modals.push(modal);
    }

    /// The modal on top, which is the one that hears the keys.
    #[must_use]
    pub fn modal(&self) -> Option<&M> {
        self.modals.last()
    }

    /// The modal on top, to change it.
    pub fn modal_mut(&mut self) -> Option<&mut M> {
        self.modals.last_mut()
    }

    /// Every modal, from the bottom, to draw them.
    #[must_use]
    pub fn modals(&self) -> &[M] {
        &self.modals
    }

    /// Closes the modal on top, or else the innermost screen.
    pub fn back(&mut self) -> Closed<R, M> {
        match self.modals.pop() {
            Some(modal) => Closed::Modal(modal),
            None => self.inner.pop().map_or(Closed::Nothing, Closed::Screen),
        }
    }
}

/// Which of the panels or fields of a screen hears the keys.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Focus {
    at: usize,
    of: usize,
}

impl Focus {
    /// On the first of `of` panels.
    #[must_use]
    pub const fn new(of: usize) -> Self {
        Self { at: 0, of }
    }

    /// The panel in focus, from 0.
    #[must_use]
    pub const fn at(self) -> usize {
        self.at
    }

    /// Whether `panel` is the one in focus.
    #[must_use]
    pub const fn is(self, panel: usize) -> bool {
        self.at == panel
    }

    /// Focuses `panel`, if there is one.
    pub fn set(&mut self, panel: usize) {
        if panel < self.of {
            self.at = panel;
        }
    }

    /// Goes to the next panel, and from the last to the first.
    pub fn next(&mut self) {
        self.at = if self.at + 1 < self.of { self.at + 1 } else { 0 };
    }

    /// Goes to the panel before, and from the first to the last.
    pub fn previous(&mut self) {
        self.at = self.at.checked_sub(1).unwrap_or(self.of.saturating_sub(1));
    }
}

#[cfg(test)]
mod tests {
    use proptest::prelude::*;

    use super::*;

    #[test]
    fn one_step_back_closes_one_thing() {
        let mut nav = Nav::new("topics");
        nav.open("orders");
        nav.push("help");
        nav.push("palette");
        assert_eq!((nav.modal(), nav.modals().len()), (Some(&"palette"), 2));
        assert_eq!(nav.back(), Closed::Modal("palette"));
        assert_eq!(nav.back(), Closed::Modal("help"));
        assert_eq!(nav.back(), Closed::Screen("orders"));
        assert_eq!(nav.back(), Closed::Nothing);
        assert_eq!(nav.screen(), &"topics");
    }

    #[test]
    fn going_elsewhere_leaves_nothing_open() {
        let mut nav = Nav::new("topics");
        nav.open("orders");
        nav.push("palette");
        nav.open("range");
        assert_eq!(nav.modal(), None);
        assert_eq!(nav.path().copied().collect::<Vec<_>>(), ["topics", "orders", "range"]);
        *nav.screen_mut() = "another";
        assert_eq!(nav.screen(), &"another");
        nav.push("help");
        *nav.modal_mut().unwrap() = "filter";
        nav.go("cluster");
        assert_eq!(nav, Nav::new("cluster"));
        *nav.screen_mut() = "signals";
        assert_eq!(nav.screen(), &"signals");
    }

    proptest! {
        #[test]
        fn the_focus_is_always_on_a_panel(of in 0_usize..5, moves in proptest::collection::vec(0_usize..8, 0..40)) {
            let mut focus = Focus::new(of);
            for step in moves {
                match step {
                    0 => focus.next(),
                    1 => focus.previous(),
                    panel => focus.set(panel - 2),
                }
                prop_assert!(focus.at() < of.max(1) && focus.is(focus.at()));
            }
        }
    }

    #[test]
    fn the_focus_goes_round() {
        let mut focus = Focus::new(3);
        focus.previous();
        assert_eq!(focus.at(), 2);
        focus.next();
        assert_eq!(focus.at(), 0);
    }
}
