//! Protocol 3: election.

use crate::step::Core;
use crate::types::{Output, Payload, Role, Term};

impl<C: Clone, S: Clone> Core<C, S> {
    pub(crate) fn adopt_higher_term(&mut self, message_term: Term, output: &mut Output<C, S>) {
        // 3. A higher term: adopt it, become a follower
        if message_term > self.term {
            self.term = message_term;
            self.vote = None;
            self.role = Role::Follower;
            self.leader = None;
            output.save = Some(self.save());
        }
    }

    pub(crate) fn become_leader(&mut self, output: &mut Output<C, S>) {
        self.role = Role::Leader;
        self.placed_forwards.clear();
        let (last_index, _) = self.last_entry();
        for peer in &self.peers {
            self.next_index.insert(peer.clone(), last_index + 1);
            self.match_index.insert(peer.clone(), 0);
        }
        self.append_to_own_log(Payload::NoOp, output);
        self.send_entries_to_followers(output);
    }
}
