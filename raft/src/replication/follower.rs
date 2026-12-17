//! Protocol 4, the follower's side: a request from the leader, accepted or refused.

use alloc::vec::Vec;

use crate::step::Core;
use crate::types::{
    AppendEntries, AppendOutcome, AppendReply, Entry, Index, Message, NodeId, Output, Round, Term,
};

impl<C: Clone, S: Clone> Core<C, S> {
    pub(crate) fn on_append_entries(
        &mut self,
        from: NodeId,
        request: AppendEntries<C>,
        output: &mut Output<C, S>,
    ) {
        let AppendEntries {
            term,
            leader,
            previous_index,
            previous_term,
            entries,
            leader_commit,
            round,
        } = request;

        // 4, step 2. A leader of its term, or refuse
        self.adopt_higher_term(term, output);
        if term == self.term {
            self.follow(leader);
        }

        // 4, step 3. Check the entry before the new ones, one the snapshot covers matches
        let (base_index, _) = self.base();
        let previous_matches =
            previous_index <= base_index || self.term_at(previous_index) == Some(previous_term);
        if term != self.term || !previous_matches {
            // A passed term's request confirms no round
            let confirmed = if term == self.term { round } else { 0 };
            self.refuse_append(from, previous_index, previous_term, confirmed, output);
            return;
        }

        // 4, step 4. Keep what matches, replace what conflicts, skip what the snapshot covers
        let match_index = previous_index + entries.len() as Index;
        let new_entries: Vec<Entry<C>> = entries
            .into_iter()
            .skip_while(|entry| {
                entry.index <= base_index || self.term_at(entry.index) == Some(entry.term)
            })
            .collect();
        if let Some(first) = new_entries.first() {
            self.log.truncate(self.position(first.index));
            self.log.extend_from_slice(&new_entries);
            output.entries = new_entries;
        }
        let new_commit_index = leader_commit.min(match_index);
        if new_commit_index > self.commit_index {
            self.commit_through(new_commit_index, output);
            self.release_indexed_reads(output);
        }
        output.send.push((
            from,
            Message::AppendReply(AppendReply {
                term: self.term,
                round,
                outcome: AppendOutcome::Accepted { match_index },
            }),
        ));
    }

    /// Refuses a request or a snapshot that ends at "previous_index" of "previous_term", with the
    /// hint that tells the leader where to go back to.
    pub(crate) fn refuse_append(
        &self,
        to: NodeId,
        previous_index: Index,
        previous_term: Term,
        round: Round,
        output: &mut Output<C, S>,
    ) {
        let (hint_index, hint_term) = self.last_not_after_term(previous_index, previous_term);
        output.send.push((
            to,
            Message::AppendReply(AppendReply {
                term: self.term,
                round,
                outcome: AppendOutcome::Refused {
                    previous_index,
                    hint_index,
                    hint_term,
                },
            }),
        ));
    }
}
