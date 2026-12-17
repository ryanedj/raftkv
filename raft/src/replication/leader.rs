//! Protocol 4, the leader's side: what it sends each follower, and the replies.

use crate::step::Core;
use crate::types::{
    AppendEntries, AppendOutcome, AppendReply, Entry, InstallSnapshot, Message, NodeId, Output,
    Payload, Role,
};

impl<C: Clone, S: Clone> Core<C, S> {
    pub(crate) fn send_entries_to_followers(&mut self, output: &mut Output<C, S>) {
        // 1. Send each follower what it lacks
        // 9, step 3. A new round each tick, sent to every follower while a read waits
        self.round += 1;
        let reads_waiting = !self.pending_reads.is_empty();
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
            let behind_snapshot = self
                .snapshot
                .as_ref()
                .filter(|snapshot| previous_index < snapshot.last_index);
            if let Some(snapshot) = behind_snapshot
                && due_for_heartbeat
            {
                output.send.push((
                    follower.clone(),
                    Message::InstallSnapshot(InstallSnapshot {
                        term: self.term,
                        leader: self.me.clone(),
                        snapshot: snapshot.clone(),
                        round: self.round,
                    }),
                ));
                *ticks_since_send = 0;
                continue;
            }

            // 9, step 3. Otherwise a follower behind the snapshot gets the round in an empty
            // request at the snapshot's last entry
            let (previous_index, previous_term, new_entries) = match behind_snapshot {
                Some(snapshot) => (snapshot.last_index, snapshot.last_term, &[][..]),
                None => (previous_index, previous_term, new_entries),
            };
            if new_entries.is_empty() && !due_for_heartbeat && !reads_waiting {
                continue;
            }
            output.send.push((
                follower.clone(),
                Message::AppendEntries(AppendEntries {
                    term: self.term,
                    leader: self.me.clone(),
                    previous_index,
                    previous_term,
                    entries: new_entries.to_vec(),
                    leader_commit: self.commit_index,
                    round: self.round,
                }),
            ));
            if behind_snapshot.is_none() {
                *ticks_since_send = 0;
            }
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

    pub(crate) fn on_append_reply(
        &mut self,
        from: NodeId,
        reply: AppendReply,
        output: &mut Output<C, S>,
    ) {
        let AppendReply {
            term,
            round,
            outcome,
        } = reply;

        // 4, step 5. Take the reply into account
        self.adopt_higher_term(term, output);
        if self.role != Role::Leader || term != self.term {
            return;
        }
        let acked = self.acked_round.entry(from.clone()).or_default();
        *acked = (*acked).max(round);
        self.release_ready_reads(output);
        let next_index = self.next_index.entry(from.clone()).or_insert(1);
        match outcome {
            AppendOutcome::Accepted { match_index } => {
                let matched = self.match_index.entry(from).or_default();
                *matched = (*matched).max(match_index);
                *next_index = (*next_index).max(*matched + 1);
                let commit_before = self.commit_index;
                self.advance_commit_index(output);

                // 4, step 5. Every follower is due at the next tick, which carries the new
                // commit index
                if self.commit_index > commit_before {
                    let base_index = self.base().0;
                    for follower in &self.peers {
                        if self.next_index.get(follower).copied().unwrap_or(1) > base_index {
                            self.ticks_since_send
                                .insert(follower.clone(), self.heartbeat_interval);
                        }
                    }
                }
            }
            AppendOutcome::Refused {
                previous_index,
                hint_index,
                hint_term,
            } => {
                if previous_index == *next_index - 1 {
                    // 4, step 5. Skip back over every entry of ours whose term is larger than
                    // the follower's at its hint
                    let current = *next_index;
                    let probe = if hint_term > 0 {
                        self.last_not_after_term(hint_index, hint_term).0
                    } else {
                        hint_index
                    };
                    self.next_index
                        .insert(from, (current - 1).min(probe + 1).max(1));
                }
            }
        }
    }
}
