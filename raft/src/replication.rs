//! Protocol 4: replication.

use crate::step::Core;
use crate::types::{Entry, Message, Output, Payload};

impl<C: Clone, S: Clone> Core<C, S> {
    pub(crate) fn send_entries_to_followers(&mut self, output: &mut Output<C, S>) {
        // 1. Send each follower what it lacks
        for follower in &self.peers {
            let next_index = self.next_index.get(follower).copied().unwrap_or(1);
            let previous_index = next_index - 1;
            let previous_term = self.term_at(previous_index).unwrap_or_default();
            let new_entries = self
                .log
                .get(self.position(next_index)..)
                .unwrap_or_default();
            let ticks_since_send = self.ticks_since_send.entry(follower.clone()).or_default();
            *ticks_since_send += 1;
            let due_for_heartbeat = *ticks_since_send >= self.heartbeat_interval;

            // 8, step 3. A follower whose next entry the snapshot covers gets the whole
            // snapshot, as often as a heartbeat
            if let Some(snapshot) = self
                .snapshot
                .as_ref()
                .filter(|snapshot| previous_index < snapshot.last_index)
            {
                if due_for_heartbeat {
                    output.send.push((
                        follower.clone(),
                        Message::InstallSnapshot {
                            term: self.term,
                            leader: self.me.clone(),
                            snapshot: snapshot.clone(),
                        },
                    ));
                    *ticks_since_send = 0;
                }
                continue;
            }

            if new_entries.is_empty() && !due_for_heartbeat {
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
    pub(crate) fn append_to_own_log(&mut self, payload: Payload<C>, output: &mut Output<C, S>) {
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
