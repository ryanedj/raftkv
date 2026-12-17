//! The state machine: one input at a time.

use alloc::collections::{BTreeMap, BTreeSet};
use alloc::vec::Vec;

use oorandom::Rand32;

use crate::election::draw_election_timeout;
use crate::reads::PendingRead;
use crate::types::{
    Entry, Index, Input, Message, NodeId, Output, Role, Round, Save, Snapshot, Term, Ticks,
};

/// A new core: its place in the cluster, its timing, and what it saved before.
pub struct Config<C, S> {
    pub me: NodeId,
    pub peers: Vec<NodeId>,
    pub seed: u64,
    pub base_election_timeout: Ticks,
    pub heartbeat_interval: Ticks,
    pub term: Term,
    pub vote: Option<NodeId>,
    pub snapshot: Option<Snapshot<S>>,
    /// The entries after the snapshot.
    pub log: Vec<Entry<C>>,
}

pub struct Core<C, S> {
    pub(crate) me: NodeId,
    pub(crate) peers: Vec<NodeId>,
    pub(crate) base_election_timeout: Ticks,
    pub(crate) heartbeat_interval: Ticks,
    pub(crate) rng: Rand32,

    // Saved
    pub(crate) term: Term,
    pub(crate) vote: Option<NodeId>,
    pub(crate) snapshot: Option<Snapshot<S>>,
    // The entries after the snapshot
    pub(crate) log: Vec<Entry<C>>,

    pub(crate) commit_index: Index,
    pub(crate) role: Role,
    pub(crate) leader: Option<NodeId>,
    pub(crate) election_elapsed: Ticks,
    pub(crate) election_timeout: Ticks,
    pub(crate) votes_received: BTreeSet<NodeId>,
    pub(crate) next_index: BTreeMap<NodeId, Index>,
    pub(crate) match_index: BTreeMap<NodeId, Index>,
    pub(crate) ticks_since_send: BTreeMap<NodeId, Ticks>,
    // As leader: the forwards appended in this term, by follower and id
    pub(crate) placed_forwards: BTreeSet<(NodeId, u64)>,

    // As leader: the index of its no-op, its round, and the last round each follower echoed
    pub(crate) noop_index: Index,
    pub(crate) round: Round,
    pub(crate) acked_round: BTreeMap<NodeId, Round>,
    // As leader: the reads waiting for a round
    pub(crate) pending_reads: Vec<PendingRead>,
    // As follower: the reads sent to the leader, by the id of the request
    pub(crate) asked_reads: BTreeMap<u64, u64>,
    // As follower: the reads the leader gave an index, waiting for this node's commit index
    pub(crate) indexed_reads: BTreeMap<u64, Index>,
}

impl<C: Clone, S: Clone> Core<C, S> {
    #[must_use]
    pub fn new(config: Config<C, S>) -> Core<C, S> {
        let mut rng = Rand32::new(config.seed);
        let election_timeout = draw_election_timeout(&mut rng, config.base_election_timeout);
        Core {
            me: config.me,
            peers: config.peers,
            base_election_timeout: config.base_election_timeout,
            heartbeat_interval: config.heartbeat_interval,
            rng,
            term: config.term,
            vote: config.vote,
            commit_index: config
                .snapshot
                .as_ref()
                .map_or(0, |snapshot| snapshot.last_index),
            snapshot: config.snapshot,
            log: config.log,
            role: Role::Follower,
            leader: None,
            election_elapsed: 0,
            election_timeout,
            votes_received: BTreeSet::new(),
            next_index: BTreeMap::new(),
            match_index: BTreeMap::new(),
            ticks_since_send: BTreeMap::new(),
            placed_forwards: BTreeSet::new(),
            noop_index: 0,
            round: 0,
            acked_round: BTreeMap::new(),
            pending_reads: Vec::new(),
            asked_reads: BTreeMap::new(),
            indexed_reads: BTreeMap::new(),
        }
    }

    pub fn step(&mut self, input: Input<C, S>) -> Output<C, S> {
        let mut output = Output::default();
        match input {
            Input::Propose(command) => self.on_propose(command, &mut output),
            Input::Read(read_id) => self.on_read(read_id, &mut output),
            Input::Tick if self.role == Role::Leader => {
                self.send_entries_to_followers(&mut output);
            }
            Input::Tick => self.on_tick_for_election(&mut output),
            Input::Message { from, message } => match message {
                Message::RequestVote(request) => self.on_request_vote(from, request, &mut output),
                Message::VoteReply(reply) => self.on_vote_reply(from, reply, &mut output),
                Message::AppendEntries(request) => {
                    self.on_append_entries(from, request, &mut output);
                }
                Message::AppendReply(reply) => self.on_append_reply(from, reply, &mut output),
                Message::Forward(forward) => self.on_forward(from, forward, &mut output),
                Message::InstallSnapshot(request) => {
                    self.on_install_snapshot(from, request, &mut output);
                }
                Message::ReadIndex(request) => self.on_read_index(from, request, &mut output),
                Message::ReadIndexReply(reply) => self.on_read_index_reply(reply, &mut output),
            },
            Input::Compacted(snapshot) => self.on_compacted(snapshot),
        }
        output
    }

    #[must_use]
    pub fn role(&self) -> Role {
        self.role
    }

    #[must_use]
    pub fn term(&self) -> Term {
        self.term
    }

    #[must_use]
    pub fn vote(&self) -> Option<&NodeId> {
        self.vote.as_ref()
    }

    /// The leader heard this term.
    #[must_use]
    pub fn leader(&self) -> Option<&NodeId> {
        self.leader.as_ref()
    }

    #[must_use]
    pub fn commit_index(&self) -> Index {
        self.commit_index
    }

    /// The entries after the snapshot.
    #[must_use]
    pub fn log(&self) -> &[Entry<C>] {
        &self.log
    }

    /// The term and vote as they stand.
    #[must_use]
    pub fn save(&self) -> Save {
        Save {
            term: self.term,
            vote: self.vote.clone(),
        }
    }

    #[must_use]
    pub fn snapshot(&self) -> Option<&Snapshot<S>> {
        self.snapshot.as_ref()
    }

    /// A random id for a forward or a read, from the seeded generator.
    pub(crate) fn new_id(&mut self) -> u64 {
        u64::from(self.rng.rand_u32()) << 32 | u64::from(self.rng.rand_u32())
    }

    pub(crate) fn majority(&self) -> usize {
        let nodes = self.peers.len() + 1;
        nodes / 2 + 1
    }
}
