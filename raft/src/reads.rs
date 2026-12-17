//! Protocol 9: faster reads.

use alloc::vec::Vec;

use crate::step::Core;
use crate::types::{Index, Message, NodeId, Output, ReadIndex, ReadIndexReply, Role, Round};

/// Whose read a leader holds.
pub(crate) enum ReadSource {
    /// A read of this node's own client, by the id its node gave it.
    Own(u64),
    /// A follower's read, by the id the follower gave the request.
    Asked(NodeId, u64),
}

/// A read a leader holds until a majority has confirmed it still leads.
pub(crate) struct PendingRead {
    pub(crate) source: ReadSource,
    pub(crate) read_index: Index,
    pub(crate) round: Round,
}

impl<C: Clone, S: Clone> Core<C, S> {
    pub(crate) fn on_read(&mut self, read_id: u64, output: &mut Output<C, S>) {
        // 9, step 1. Not leading: ask the leader for a read index
        if self.role == Role::Leader {
            self.queue_read(ReadSource::Own(read_id), output);
        } else if let Some(leader) = self.leader.clone() {
            let id = self.new_id();
            self.asked_reads.insert(id, read_id);
            output.send.push((
                leader,
                Message::ReadIndex(ReadIndex {
                    term: self.term,
                    id,
                }),
            ));
        } else {
            output.reads_refused.push(read_id);
        }
    }

    pub(crate) fn on_read_index(
        &mut self,
        from: NodeId,
        request: ReadIndex,
        output: &mut Output<C, S>,
    ) {
        // 9, step 2. The read waits for the next round, if this node leads the term
        self.adopt_higher_term(request.term, output);
        if self.role == Role::Leader && request.term == self.term {
            self.queue_read(ReadSource::Asked(from, request.id), output);
        }
    }

    pub(crate) fn on_read_index_reply(&mut self, reply: ReadIndexReply, output: &mut Output<C, S>) {
        // 9, step 6. Answer once this node has applied through the index
        self.adopt_higher_term(reply.term, output);
        if let Some(read_id) = self.asked_reads.remove(&reply.id) {
            self.indexed_reads.insert(read_id, reply.index);
            self.release_indexed_reads(output);
        }
    }

    pub(crate) fn queue_read(&mut self, source: ReadSource, output: &mut Output<C, S>) {
        // 2. The read waits for the next round
        let read_index = self.commit_index.max(self.noop_index);
        self.pending_reads.push(PendingRead {
            source,
            read_index,
            round: self.round + 1,
        });
        // A single node is its own majority and gets no reply
        self.release_ready_reads(output);
    }

    pub(crate) fn release_ready_reads(&mut self, output: &mut Output<C, S>) {
        // 4. Confirmed by a majority, and committed far enough: answer or reply
        for read in core::mem::take(&mut self.pending_reads) {
            let confirming = self
                .peers
                .iter()
                .filter(|follower| {
                    self.acked_round.get(*follower).copied().unwrap_or(0) >= read.round
                })
                .count();
            if 1 + confirming < self.majority() || self.commit_index < read.read_index {
                self.pending_reads.push(read);
                continue;
            }
            match read.source {
                ReadSource::Own(read_id) => output.reads_ready.push(read_id),
                ReadSource::Asked(follower, id) => output.send.push((
                    follower,
                    Message::ReadIndexReply(ReadIndexReply {
                        term: self.term,
                        id,
                        index: read.read_index,
                    }),
                )),
            }
        }
    }

    pub(crate) fn release_indexed_reads(&mut self, output: &mut Output<C, S>) {
        // 6. Answer once this node has applied through the index
        let (ready, waiting): (Vec<_>, Vec<_>) = core::mem::take(&mut self.indexed_reads)
            .into_iter()
            .partition(|(_, index)| self.commit_index >= *index);
        self.indexed_reads = waiting.into_iter().collect();
        output
            .reads_ready
            .extend(ready.into_iter().map(|(read_id, _)| read_id));
    }

    pub(crate) fn refuse_waiting_reads(&mut self, output: &mut Output<C, S>) {
        // 6. Refuse when this node's term changes
        output
            .reads_refused
            .extend(core::mem::take(&mut self.asked_reads).into_values());
        output
            .reads_refused
            .extend(core::mem::take(&mut self.indexed_reads).into_keys());
    }
}
