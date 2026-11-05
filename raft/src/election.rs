//! Protocol 3: election.

use crate::step::Core;
use crate::types::{Entry, Output, Payload, Role, Term};

impl Core {
    pub(crate) fn adopt_higher_term(&mut self, message_term: Term, output: &mut Output) {
        // 3. A higher term: adopt it, become a follower
        if message_term > self.term {
            self.term = message_term;
            self.vote = None;
            self.role = Role::Follower;
            self.leader = None;
            output.save = Some(self.save());
        }
    }

    pub(crate) fn become_leader(&mut self, output: &mut Output) {
        self.role = Role::Leader;
        let (last_index, _) = self.last_entry();
        for peer in &self.peers {
            self.ticks_since_send
                .insert(peer.clone(), self.heartbeat_interval);
        }
        let no_op = Entry {
            index: last_index + 1,
            term: self.term,
            payload: Payload::NoOp,
        };
        self.log.push(no_op.clone());
        output.entries.push(no_op);
        self.send_entries_to_followers(output);
    }
}
