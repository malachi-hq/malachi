//! A listing the node pages with a token, as one list of the pages read so far.

use crate::api::Total;
use crate::failure::Failure;
use crate::http::Session;
use crate::wire::{Coverage, Paged};

/// The most pages kept: past it the operator narrows the list instead of growing it.
pub const MOST_PAGES: usize = 10;

/// The pages of a listing read so far.
#[derive(Clone, Debug, PartialEq)]
pub struct Listing<Row> {
    /// The rows of every page, in the node's order.
    pub rows: Vec<Row>,
    /// How many there are in all.
    pub total: Total,
    /// How much of the cluster they speak for.
    pub coverage: Coverage,
    /// How many pages were read.
    pub pages: usize,
    /// Whether the node has more than what was read.
    pub has_more: bool,
}

impl<Row> Listing<Row> {
    /// Whether one more page can be asked for.
    #[must_use]
    pub fn can_grow(&self) -> bool {
        self.has_more && self.pages < MOST_PAGES
    }
}

impl Session {
    /// Reads the first `pages` pages of a listing, one after another, as one list: at least one, and at most
    /// [`MOST_PAGES`].
    ///
    /// # Errors
    /// See [`Failure`]. A page that fails fails the list: rows with a hole nobody sees would be worse.
    pub async fn list<P: Paged>(&self, request: &P, pages: usize) -> Result<Listing<P::Row>, Failure> {
        let first = P::page(self.read_again(request).await?);
        let mut next = first.next;
        let mut list =
            Listing { rows: first.rows, total: first.total, coverage: first.coverage, pages: 1, has_more: false };
        while !next.is_empty() && list.pages < pages.min(MOST_PAGES) {
            let page = P::page(self.read_again(&request.at_page(next.raw().to_owned())).await?);
            next = page.next;
            list.rows.extend(page.rows);
            list.total = page.total;
            list.coverage = list.coverage.and(page.coverage);
            list.pages += 1;
        }
        list.has_more = !next.is_empty();
        Ok(list)
    }
}
