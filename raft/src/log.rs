//! The log as seen through the snapshot.

use crate::step::Core;
use crate::types::{Index, Term};

impl<C, S> Core<C, S> {
    /// The index and term of the snapshot's last entry, or 0 and 0.
    pub(crate) fn base(&self) -> (Index, Term) {
        self.snapshot
            .as_ref()
            .map_or((0, 0), |snapshot| (snapshot.last_index, snapshot.last_term))
    }

    /// Where the entry at "index" sits in the log, which starts after the snapshot. The index
    /// must be past the snapshot's.
    pub(crate) fn position(&self, index: Index) -> usize {
        usize::try_from(index.saturating_sub(self.base().0 + 1)).unwrap_or(usize::MAX)
    }

    /// The index and term of the last entry, or the snapshot's.
    #[must_use]
    pub fn last_entry(&self) -> (Index, Term) {
        self.log
            .last()
            .map_or(self.base(), |entry| (entry.index, entry.term))
    }

    /// Drops the entries up to and including "index" from the log, all of them if it holds fewer.
    /// The index must be past the snapshot's.
    pub(crate) fn drop_log_through(&mut self, index: Index) {
        let covered = usize::try_from(index - self.base().0).unwrap_or(usize::MAX);
        self.log.drain(..covered.min(self.log.len()));
    }

    /// The term of the entry at "index": the snapshot's last term at its last index (0 and 0
    /// with none), none before it and past the last.
    pub(crate) fn term_at(&self, index: Index) -> Option<Term> {
        let (base_index, base_term) = self.base();
        if index == base_index {
            Some(base_term)
        } else if index < base_index {
            None
        } else {
            self.log.get(self.position(index)).map(|entry| entry.term)
        }
    }

    /// The last entry at or before `index` whose term is no greater than `term`, as its index and
    /// term, or 0 and 0 when there is none. The snapshot's last entry is the earliest it looks at.
    pub(crate) fn last_not_after_term(&self, index: Index, term: Term) -> (Index, Term) {
        let (last_index, _) = self.last_entry();
        (self.base().0..=index.min(last_index))
            .rev()
            .find_map(|candidate| {
                self.term_at(candidate)
                    .filter(|entry_term| *entry_term <= term)
                    .map(|entry_term| (candidate, entry_term))
            })
            .unwrap_or((0, 0))
    }
}
