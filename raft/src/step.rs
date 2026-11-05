//! The state machine: one input at a time.

use alloc::collections::{BTreeMap, BTreeSet};
use alloc::vec::Vec;

use oorandom::Rand32;

use crate::types::{Entry, Index, Input, Message, NodeId, Output, Role, Save, Term, Ticks};

/// A new core: its place in the cluster, its timing, and what it saved before.
pub struct Config {
    pub me: NodeId,
    pub peers: Vec<NodeId>,
    pub seed: u64,
    pub base_election_timeout: Ticks,
    pub heartbeat_interval: Ticks,
    pub term: Term,
    pub vote: Option<NodeId>,
    pub log: Vec<Entry>,
}

pub struct Core {
    pub(crate) me: NodeId,
    pub(crate) peers: Vec<NodeId>,
    pub(crate) base_election_timeout: Ticks,
    pub(crate) heartbeat_interval: Ticks,
    pub(crate) rng: Rand32,

    // Saved
    pub(crate) term: Term,
    pub(crate) vote: Option<NodeId>,
    pub(crate) log: Vec<Entry>,

    pub(crate) role: Role,
    pub(crate) leader: Option<NodeId>,
    pub(crate) election_elapsed: Ticks,
    pub(crate) election_timeout: Ticks,
    pub(crate) votes_received: BTreeSet<NodeId>,
    pub(crate) ticks_since_send: BTreeMap<NodeId, Ticks>,
}

impl Core {
    #[must_use]
    pub fn new(config: Config) -> Core {
        let mut rng = Rand32::new(config.seed);
        let election_timeout =
            rng.rand_range(config.base_election_timeout..2 * config.base_election_timeout);
        Core {
            me: config.me,
            peers: config.peers,
            base_election_timeout: config.base_election_timeout,
            heartbeat_interval: config.heartbeat_interval,
            rng,
            term: config.term,
            vote: config.vote,
            log: config.log,
            role: Role::Follower,
            leader: None,
            election_elapsed: 0,
            election_timeout,
            votes_received: BTreeSet::new(),
            ticks_since_send: BTreeMap::new(),
        }
    }

    pub fn step(&mut self, input: Input) -> Output {
        let mut output = Output::default();
        match input {
            Input::Tick if self.role == Role::Leader => self.send_entries_to_followers(&mut output),
            Input::Tick => {
                // 3, step 1. No leader heard and no vote granted for its timeout:
                // become a candidate
                self.election_elapsed += 1;
                if self.election_elapsed < self.election_timeout {
                    return output;
                }
                self.term += 1;
                self.vote = Some(self.me.clone());
                self.role = Role::Candidate;
                self.leader = None;
                self.votes_received = BTreeSet::from([self.me.clone()]);
                self.election_elapsed = 0;
                self.election_timeout = self
                    .rng
                    .rand_range(self.base_election_timeout..2 * self.base_election_timeout);
                output.save = Some(self.save());
                if self.votes_received.len() >= self.majority() {
                    self.become_leader(&mut output);
                    return output;
                }

                // 3, step 2. Ask every other node for its vote
                let (last_index, last_term) = self.last_entry();
                for peer in &self.peers {
                    output.send.push((
                        peer.clone(),
                        Message::RequestVote {
                            term: self.term,
                            candidate: self.me.clone(),
                            last_index,
                            last_term,
                        },
                    ));
                }
            }
            Input::Message { from, message } => match message {
                Message::RequestVote {
                    term,
                    candidate,
                    last_index,
                    last_term,
                } => {
                    self.adopt_higher_term(term, &mut output);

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
                        Message::VoteReply {
                            term: self.term,
                            granted,
                        },
                    ));
                }
                Message::VoteReply { term, granted } => {
                    self.adopt_higher_term(term, &mut output);

                    // 3, step 5. Count the votes of this term
                    if self.role != Role::Candidate || term != self.term || !granted {
                        return output;
                    }
                    self.votes_received.insert(from);
                    if self.votes_received.len() >= self.majority() {
                        self.become_leader(&mut output);
                    }

                    // 3, step 6. No majority yet: a candidate that hears a leader of its term
                    // or a higher one becomes a follower (the AppendEntries arm below,
                    // adopt_higher_term); its timeout runs again: step 1
                }
                Message::AppendEntries { term, leader } => {
                    // 4, step 2. A leader of its term, or refuse
                    self.adopt_higher_term(term, &mut output);
                    if term == self.term {
                        self.role = Role::Follower;
                        self.election_elapsed = 0;
                        self.leader = Some(leader);
                    }
                    output
                        .send
                        .push((from, Message::AppendReply { term: self.term }));
                }
                Message::AppendReply { term } => {
                    // 4, step 5. Take the reply into account
                    self.adopt_higher_term(term, &mut output);
                }
            },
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
    pub fn log(&self) -> &[Entry] {
        &self.log
    }

    pub(crate) fn save(&self) -> Save {
        Save {
            term: self.term,
            vote: self.vote.clone(),
        }
    }

    /// The index and term of the last entry, or 0 and 0.
    pub(crate) fn last_entry(&self) -> (Index, Term) {
        self.log
            .last()
            .map_or((0, 0), |entry| (entry.index, entry.term))
    }

    pub(crate) fn majority(&self) -> usize {
        let nodes = self.peers.len() + 1;
        nodes / 2 + 1
    }
}
