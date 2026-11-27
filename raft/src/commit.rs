//! Protocol 5: commit rule.

use alloc::vec::Vec;

use crate::step::Core;
use crate::types::Output;

impl<C: Clone, S: Clone> Core<C, S> {
    pub(crate) fn advance_commit_index(&mut self, output: &mut Output<C, S>) {
        // 1. The highest index held by a majority, the leader included
        let (last_index, _) = self.last_entry();
        let mut held: Vec<_> = self
            .peers
            .iter()
            .map(|follower| self.match_index.get(follower).copied().unwrap_or(0))
            .collect();
        held.push(last_index);
        held.sort_unstable_by(|a, b| b.cmp(a));
        let Some(&majority_index) = held.get(self.majority() - 1) else {
            return;
        };

        // 2. Commit it only if it's of the leader's own term
        if majority_index <= self.commit_index || self.term_at(majority_index) != Some(self.term) {
            return;
        }

        // 3. Everything up to it is committed
        let committed = self
            .log
            .get(self.position(self.commit_index + 1)..=self.position(majority_index))
            .unwrap_or_default();
        output.committed.extend_from_slice(committed);
        self.commit_index = majority_index;
    }
}
