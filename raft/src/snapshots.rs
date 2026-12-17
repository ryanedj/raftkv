//! Protocol 8: snapshots, as the core takes them.

use crate::step::Core;
use crate::types::{
    AppendOutcome, AppendReply, InstallSnapshot, Message, NodeId, Output, Snapshot,
};

impl<C: Clone, S: Clone> Core<C, S> {
    pub(crate) fn on_install_snapshot(
        &mut self,
        from: NodeId,
        request: InstallSnapshot<S>,
        output: &mut Output<C, S>,
    ) {
        let InstallSnapshot {
            term,
            leader,
            snapshot,
            round,
        } = request;

        // 8, step 4. A leader of its term, or refuse; a passed term's request confirms no round
        self.adopt_higher_term(term, output);
        if term != self.term {
            self.refuse_append(from, snapshot.last_index, snapshot.last_term, 0, output);
            return;
        }
        self.follow(leader);
        let accepted = Message::AppendReply(AppendReply {
            term: self.term,
            round,
            outcome: AppendOutcome::Accepted {
                match_index: snapshot.last_index,
            },
        });

        // 8, step 5. Nothing new, keep its own state
        if snapshot.last_index <= self.commit_index {
            output.send.push((from, accepted));
            return;
        }

        // 8, step 6. Install it, keeping the entries after it only when the log holds its last
        // entry with the same term
        if self.term_at(snapshot.last_index) == Some(snapshot.last_term) {
            self.drop_log_through(snapshot.last_index);
        } else {
            self.log.clear();
        }
        self.commit_index = snapshot.last_index;
        self.snapshot = Some(snapshot.clone());
        output.install = Some(snapshot);
        self.release_indexed_reads(output);

        // 8, step 7. Reply; the leader takes it as in 4, step 5
        output.send.push((from, accepted));
    }

    pub(crate) fn on_compacted(&mut self, snapshot: Snapshot<S>) {
        // 8, step 2. The node saved it, drop the log it covers
        let (base_index, _) = self.base();
        if snapshot.last_index > base_index && snapshot.last_index <= self.commit_index {
            self.drop_log_through(snapshot.last_index);
            self.snapshot = Some(snapshot);
        }
    }
}
