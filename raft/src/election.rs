//! Protocol 3: election.

use alloc::collections::BTreeSet;

use oorandom::Rand32;

use crate::reads::ReadSource;
use crate::step::Core;
use crate::types::{Message, NodeId, Output, Payload, RequestVote, Role, Term, Ticks, VoteReply};

/// A timeout drawn from [E, 2E), with E the base.
pub(crate) fn draw_election_timeout(rng: &mut Rand32, base: Ticks) -> Ticks {
    rng.rand_range(base..2 * base)
}

impl<C: Clone, S: Clone> Core<C, S> {
    /// The node hears a leader of its term: it follows it, and its timer starts again.
    pub(crate) fn follow(&mut self, leader: NodeId) {
        self.role = Role::Follower;
        self.election_elapsed = 0;
        self.leader = Some(leader);
    }

    pub(crate) fn adopt_higher_term(&mut self, message_term: Term, output: &mut Output<C, S>) {
        // 3. A higher term: adopt it, become a follower
        if message_term > self.term {
            let was_leader = self.role == Role::Leader;
            self.term = message_term;
            self.vote = None;
            self.role = Role::Follower;
            self.leader = None;
            output.save = Some(self.save());
            self.refuse_waiting_reads(output);

            // 9, step 5. Refuse its own reads, a follower's gets no reply
            if was_leader {
                for read in core::mem::take(&mut self.pending_reads) {
                    if let ReadSource::Own(read_id) = read.source {
                        output.reads_refused.push(read_id);
                    }
                }
            }
        }
    }

    pub(crate) fn become_leader(&mut self, output: &mut Output<C, S>) {
        self.role = Role::Leader;
        self.placed_forwards.clear();
        let (last_index, _) = self.last_entry();
        for peer in &self.peers {
            self.next_index.insert(peer.clone(), last_index + 1);
            self.match_index.insert(peer.clone(), 0);
            self.acked_round.insert(peer.clone(), 0);
        }
        self.round = 0;
        self.noop_index = last_index + 1;
        self.append_to_own_log(Payload::NoOp, output);
        self.send_entries_to_followers(output);
    }

    pub(crate) fn on_tick_for_election(&mut self, output: &mut Output<C, S>) {
        // 3, step 1. No leader heard and no vote granted for its timeout: become a candidate
        self.election_elapsed += 1;
        if self.election_elapsed < self.election_timeout {
            return;
        }
        self.term += 1;
        self.vote = Some(self.me.clone());
        self.role = Role::Candidate;
        self.leader = None;
        self.votes_received = BTreeSet::from([self.me.clone()]);
        self.election_elapsed = 0;
        self.election_timeout = draw_election_timeout(&mut self.rng, self.base_election_timeout);
        output.save = Some(self.save());
        self.refuse_waiting_reads(output);
        if self.votes_received.len() >= self.majority() {
            self.become_leader(output);
            return;
        }

        // 3, step 2. Ask every other node for its vote
        let (last_index, last_term) = self.last_entry();
        for peer in &self.peers {
            output.send.push((
                peer.clone(),
                Message::RequestVote(RequestVote {
                    term: self.term,
                    candidate: self.me.clone(),
                    last_index,
                    last_term,
                }),
            ));
        }
    }

    pub(crate) fn on_request_vote(
        &mut self,
        from: NodeId,
        request: RequestVote,
        output: &mut Output<C, S>,
    ) {
        let RequestVote {
            term,
            candidate,
            last_index,
            last_term,
        } = request;
        self.adopt_higher_term(term, output);

        // 3, step 4. Grant, or refuse
        let (own_last_index, own_last_term) = self.last_entry();
        let candidate_log_up_to_date = last_term > own_last_term
            || (last_term == own_last_term && last_index >= own_last_index);
        let free_to_vote = self.vote.as_ref().is_none_or(|vote| *vote == candidate);
        let granted = term == self.term && free_to_vote && candidate_log_up_to_date;
        if granted {
            self.vote = Some(candidate);
            self.election_elapsed = 0;
            output.save = Some(self.save());
        }
        output.send.push((
            from,
            Message::VoteReply(VoteReply {
                term: self.term,
                granted,
            }),
        ));
    }

    pub(crate) fn on_vote_reply(
        &mut self,
        from: NodeId,
        reply: VoteReply,
        output: &mut Output<C, S>,
    ) {
        self.adopt_higher_term(reply.term, output);

        // 3, step 5. Count the votes of this term
        if self.role != Role::Candidate || reply.term != self.term || !reply.granted {
            return;
        }
        self.votes_received.insert(from);
        if self.votes_received.len() >= self.majority() {
            self.become_leader(output);
        }

        // 3, step 6. No majority yet: a candidate that hears a leader of its term or a higher
        // one becomes a follower (on_append_entries, adopt_higher_term); its timeout runs
        // again: step 1
    }
}
