//! Protocol 4: replication.

use crate::step::{Core, position};
use crate::types::{Entry, Message, Output, Payload};

impl<C: Clone> Core<C> {
    pub(crate) fn send_entries_to_followers(&mut self, output: &mut Output<C>) {
        // 1. Send each follower what it lacks
        for follower in &self.peers {
            let next_index = self.next_index.get(follower).copied().unwrap_or(1);
            let previous_index = next_index - 1;
            let previous_term = self.term_at(previous_index).unwrap_or_default();
            let new_entries = self.log.get(position(next_index)..).unwrap_or_default();
            let ticks_since_send = self.ticks_since_send.entry(follower.clone()).or_default();
            *ticks_since_send += 1;
            if new_entries.is_empty() && *ticks_since_send < self.heartbeat_interval {
                continue;
            }
            output.send.push((
                follower.clone(),
                Message::AppendEntries {
                    term: self.term,
                    leader: self.me.clone(),
                    previous_index,
                    previous_term,
                    entries: new_entries.to_vec(),
                    leader_commit: self.commit_index,
                },
            ));
            *ticks_since_send = 0;
        }
        self.advance_commit_index(output);
    }

    /// Adds an entry of this term to the leader's own log, and asks to save it.
    pub(crate) fn append_to_own_log(&mut self, payload: Payload<C>, output: &mut Output<C>) {
        let (last_index, _) = self.last_entry();
        let entry = Entry {
            index: last_index + 1,
            term: self.term,
            payload,
        };
        self.log.push(entry.clone());
        output.entries.push(entry);
    }
}
