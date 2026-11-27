//! The state machine: one input at a time.

use alloc::collections::{BTreeMap, BTreeSet};
use alloc::vec::Vec;

use oorandom::Rand32;

use crate::types::{
    AppendOutcome, Entry, Index, Input, Message, NodeId, Output, Payload, Role, Save, Snapshot,
    Term, Ticks,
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
}

impl<C: Clone, S: Clone> Core<C, S> {
    #[must_use]
    pub fn new(config: Config<C, S>) -> Core<C, S> {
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
        }
    }

    pub fn step(&mut self, input: Input<C, S>) -> Output<C, S> {
        let mut output = Output::default();
        match input {
            Input::Propose(command) => {
                if self.role == Role::Leader {
                    self.append_to_own_log(Payload::Command(command), &mut output);
                    output.proposed = output.entries.last().map(|entry| (entry.index, entry.term));
                } else if let Some(leader) = self.leader.clone() {
                    // 6, step 2. Forward it to the leader, under an id the follower finds it by
                    let id = u64::from(self.rng.rand_u32()) << 32 | u64::from(self.rng.rand_u32());
                    output.send.push((
                        leader,
                        Message::Forward {
                            term: self.term,
                            id,
                            command,
                        },
                    ));
                    output.forwarded = Some(id);
                }
            }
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
                Message::AppendEntries {
                    term,
                    leader,
                    previous_index,
                    previous_term,
                    entries,
                    leader_commit,
                } => {
                    // 4, step 2. A leader of its term, or refuse
                    self.adopt_higher_term(term, &mut output);
                    if term == self.term {
                        self.role = Role::Follower;
                        self.election_elapsed = 0;
                        self.leader = Some(leader);
                    }

                    // 4, step 3. Check the entry before the new ones, one the snapshot covers
                    // matches
                    let (base_index, _) = self.base();
                    let previous_matches = previous_index <= base_index
                        || self.term_at(previous_index) == Some(previous_term);
                    if term != self.term || !previous_matches {
                        let (hint_index, hint_term) =
                            self.last_not_after_term(previous_index, previous_term);
                        output.send.push((
                            from,
                            Message::AppendReply {
                                term: self.term,
                                outcome: AppendOutcome::Refused {
                                    previous_index,
                                    hint_index,
                                    hint_term,
                                },
                            },
                        ));
                        return output;
                    }

                    // 4, step 4. Keep what matches, replace what conflicts, skip what the
                    // snapshot covers
                    let match_index = previous_index + entries.len() as Index;
                    let new_entries: Vec<Entry<C>> = entries
                        .into_iter()
                        .skip_while(|entry| {
                            entry.index <= base_index
                                || self.term_at(entry.index) == Some(entry.term)
                        })
                        .collect();
                    if let Some(first) = new_entries.first() {
                        self.log.truncate(self.position(first.index));
                        self.log.extend_from_slice(&new_entries);
                        output.entries = new_entries;
                    }
                    let new_commit_index = leader_commit.min(match_index);
                    if new_commit_index > self.commit_index {
                        output.committed = self
                            .log
                            .get(
                                self.position(self.commit_index + 1)
                                    ..=self.position(new_commit_index),
                            )
                            .unwrap_or_default()
                            .to_vec();
                        self.commit_index = new_commit_index;
                    }
                    output.send.push((
                        from,
                        Message::AppendReply {
                            term: self.term,
                            outcome: AppendOutcome::Accepted { match_index },
                        },
                    ));
                }
                Message::Forward { term, id, command } => {
                    // 6, step 4. Append it once, if this node leads the forward's term
                    self.adopt_higher_term(term, &mut output);
                    if self.role == Role::Leader
                        && term == self.term
                        && self.placed_forwards.insert((from.clone(), id))
                    {
                        self.append_to_own_log(
                            Payload::Forwarded { from, id, command },
                            &mut output,
                        );
                    }
                }
                Message::InstallSnapshot {
                    term,
                    leader,
                    snapshot,
                } => {
                    // 8, step 4. A leader of its term, or refuse
                    self.adopt_higher_term(term, &mut output);
                    if term != self.term {
                        let (hint_index, hint_term) =
                            self.last_not_after_term(snapshot.last_index, snapshot.last_term);
                        output.send.push((
                            from,
                            Message::AppendReply {
                                term: self.term,
                                outcome: AppendOutcome::Refused {
                                    previous_index: snapshot.last_index,
                                    hint_index,
                                    hint_term,
                                },
                            },
                        ));
                        return output;
                    }
                    self.role = Role::Follower;
                    self.election_elapsed = 0;
                    self.leader = Some(leader);
                    let accepted = Message::AppendReply {
                        term: self.term,
                        outcome: AppendOutcome::Accepted {
                            match_index: snapshot.last_index,
                        },
                    };

                    // 8, step 5. Nothing new, keep its own state
                    if snapshot.last_index <= self.commit_index {
                        output.send.push((from, accepted));
                        return output;
                    }

                    // 8, step 6. Install it, keeping the entries after it only when the log
                    // holds its last entry with the same term
                    let (base_index, _) = self.base();
                    let covered = if self.term_at(snapshot.last_index) == Some(snapshot.last_term) {
                        usize::try_from(snapshot.last_index - base_index).unwrap_or(usize::MAX)
                    } else {
                        usize::MAX
                    };
                    self.log.drain(..covered.min(self.log.len()));
                    self.commit_index = snapshot.last_index;
                    self.snapshot = Some(snapshot.clone());
                    output.install = Some(snapshot);

                    // 8, step 7. Reply; the leader takes it as in 4, step 5
                    output.send.push((from, accepted));
                }
                Message::AppendReply { term, outcome } => {
                    // 4, step 5. Take the reply into account
                    self.adopt_higher_term(term, &mut output);
                    if self.role != Role::Leader || term != self.term {
                        return output;
                    }
                    let next_index = self.next_index.entry(from.clone()).or_insert(1);
                    match outcome {
                        AppendOutcome::Accepted { match_index } => {
                            let matched = self.match_index.entry(from).or_default();
                            *matched = (*matched).max(match_index);
                            *next_index = (*next_index).max(*matched + 1);
                            let commit_before = self.commit_index;
                            self.advance_commit_index(&mut output);

                            // 4, step 5. Every follower is due at the next tick, which carries
                            // the new commit index
                            if self.commit_index > commit_before {
                                let base_index = self.base().0;
                                for follower in &self.peers {
                                    if self.next_index.get(follower).copied().unwrap_or(1)
                                        > base_index
                                    {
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
                                // 4, step 5. Skip back over every entry of ours whose term is
                                // larger than the follower's at its hint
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
            },
            Input::Compacted(snapshot) => {
                // 8, step 2. The node saved it, drop the log it covers
                let (base_index, _) = self.base();
                if snapshot.last_index > base_index && snapshot.last_index <= self.commit_index {
                    let covered =
                        usize::try_from(snapshot.last_index - base_index).unwrap_or(usize::MAX);
                    self.log.drain(..covered.min(self.log.len()));
                    self.snapshot = Some(snapshot);
                }
            }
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

    pub(crate) fn save(&self) -> Save {
        Save {
            term: self.term,
            vote: self.vote.clone(),
        }
    }

    #[must_use]
    pub fn snapshot(&self) -> Option<&Snapshot<S>> {
        self.snapshot.as_ref()
    }

    /// The index and term of the snapshot's last entry, or 0 and 0.
    pub(crate) fn base(&self) -> (Index, Term) {
        self.snapshot
            .as_ref()
            .map_or((0, 0), |snapshot| (snapshot.last_index, snapshot.last_term))
    }

    /// Where the entry at "index" sits in the log, which starts after the snapshot. The index
    /// must be past the snapshot's.
    pub(crate) fn position(&self, index: Index) -> usize {
        usize::try_from(index.saturating_sub(self.base().0 + 1)).unwrap_or(usize::MAX)
    }

    /// The index and term of the last entry, or the snapshot's.
    pub(crate) fn last_entry(&self) -> (Index, Term) {
        self.log
            .last()
            .map_or(self.base(), |entry| (entry.index, entry.term))
    }

    /// The term of the entry at "index": the snapshot's last term at its last index (0 and 0
    /// with none), none before it and past the last.
    pub(crate) fn term_at(&self, index: Index) -> Option<Term> {
        let (base_index, base_term) = self.base();
        if index == base_index {
            Some(base_term)
        } else if index < base_index {
            None
        } else {
            self.log.get(self.position(index)).map(|entry| entry.term)
        }
    }

    /// The last entry at or before `index` whose term is no greater than `term`, as its index and
    /// term, or 0 and 0 when there is none. The snapshot's last entry is the earliest it looks at.
    pub(crate) fn last_not_after_term(&self, index: Index, term: Term) -> (Index, Term) {
        let (last_index, _) = self.last_entry();
        (self.base().0..=index.min(last_index))
            .rev()
            .find_map(|candidate| {
                self.term_at(candidate)
                    .filter(|entry_term| *entry_term <= term)
                    .map(|entry_term| (candidate, entry_term))
            })
            .unwrap_or((0, 0))
    }

    pub(crate) fn majority(&self) -> usize {
        let nodes = self.peers.len() + 1;
        nodes / 2 + 1
    }
}
