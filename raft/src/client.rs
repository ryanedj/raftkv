//! Protocol 6: client requests, as the core sees them.

use crate::step::Core;
use crate::types::{Forward, Message, NodeId, Output, Payload, Role};

impl<C: Clone, S: Clone> Core<C, S> {
    pub(crate) fn on_propose(&mut self, command: C, output: &mut Output<C, S>) {
        if self.role == Role::Leader {
            self.append_to_own_log(Payload::Command(command), output);
            output.proposed = output.entries.last().map(|entry| (entry.index, entry.term));
        } else if let Some(leader) = self.leader.clone() {
            // 6, step 2. Forward it to the leader, under an id the follower finds it by
            let id = self.new_id();
            output.send.push((
                leader,
                Message::Forward(Forward {
                    term: self.term,
                    id,
                    command,
                }),
            ));
            output.forwarded = Some(id);
        }
    }

    pub(crate) fn on_forward(
        &mut self,
        from: NodeId,
        forward: Forward<C>,
        output: &mut Output<C, S>,
    ) {
        let Forward { term, id, command } = forward;

        // 6, step 4. Append it once, if this node leads the forward's term
        self.adopt_higher_term(term, output);
        if self.role == Role::Leader
            && term == self.term
            && self.placed_forwards.insert((from.clone(), id))
        {
            self.append_to_own_log(Payload::Forwarded { from, id, command }, output);
        }
    }
}
