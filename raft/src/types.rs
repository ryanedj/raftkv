//! What goes into "step" and comes out of it.

use alloc::string::String;
use alloc::vec::Vec;

use serde::{Deserialize, Serialize};

pub type Term = u64;
pub type Index = u64;
/// The leader's count of ticks in its term, sent with each AppendEntries and echoed in its reply.
pub type Round = u64;
pub type Ticks = u32;
pub type NodeId = String;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Role {
    Follower,
    Candidate,
    Leader,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Entry<C> {
    pub index: Index,
    pub term: Term,
    pub payload: Payload<C>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Payload<C> {
    NoOp,
    Command(C),
    /// A command a follower forwarded, with the id the follower finds its client by.
    Forwarded {
        from: NodeId,
        id: u64,
        command: C,
    },
}

/// The state machine's data up to and including the entry at "last_index", of "last_term".
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Snapshot<S> {
    pub last_index: Index,
    pub last_term: Term,
    pub data: S,
}

/// Between nodes, as a Maelstrom body.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum Message<C, S> {
    RequestVote(RequestVote),
    VoteReply(VoteReply),
    AppendEntries(AppendEntries<C>),
    AppendReply(AppendReply),
    Forward(Forward<C>),
    InstallSnapshot(InstallSnapshot<S>),
    ReadIndex(ReadIndex),
    ReadIndexReply(ReadIndexReply),
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RequestVote {
    pub term: Term,
    pub candidate: NodeId,
    pub last_index: Index,
    pub last_term: Term,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct VoteReply {
    pub term: Term,
    pub granted: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AppendEntries<C> {
    pub term: Term,
    pub leader: NodeId,
    pub previous_index: Index,
    pub previous_term: Term,
    pub entries: Vec<Entry<C>>,
    pub leader_commit: Index,
    pub round: Round,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AppendReply {
    pub term: Term,
    /// The round of the request answered.
    pub round: Round,
    pub outcome: AppendOutcome,
}

/// A follower's client request, for the leader of `term` to append.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Forward<C> {
    pub term: Term,
    pub id: u64,
    pub command: C,
}

/// A leader's whole snapshot, for a follower behind it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct InstallSnapshot<S> {
    pub term: Term,
    pub leader: NodeId,
    pub snapshot: Snapshot<S>,
    pub round: Round,
}

/// A follower's client read, for the leader of `term` to confirm and give an index.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReadIndex {
    pub term: Term,
    pub id: u64,
}

/// The index a read must wait for, once the leader confirmed it still leads.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReadIndexReply {
    pub term: Term,
    pub id: u64,
    pub index: Index,
}

/// What a follower did with an "AppendEntries".
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum AppendOutcome {
    Accepted {
        match_index: Index,
    },
    /// The hint: the follower's last entry at or before the request's previous one whose term
    /// is no greater than the leader's there, and that term.
    Refused {
        previous_index: Index,
        hint_index: Index,
        hint_term: Term,
    },
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Input<C, S> {
    Tick,
    Propose(C),
    /// A client's read, under the id the node finds it by, answered through a read index.
    Read(u64),
    Message {
        from: NodeId,
        message: Message<C, S>,
    },
    /// The node saved this snapshot of the state machine up to its last index, drop the log it
    /// covers.
    Compacted(Snapshot<S>),
}

/// The term and vote to save.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Save {
    pub term: Term,
    pub vote: Option<NodeId>,
}

/// What a step asks the node to save, then send.
#[derive(Debug, PartialEq, Eq)]
pub struct Output<C, S> {
    pub save: Option<Save>,
    pub entries: Vec<Entry<C>>,
    pub send: Vec<(NodeId, Message<C, S>)>,
    /// Entries newly committed, in log order.
    pub committed: Vec<Entry<C>>,
    /// The index and term of the entry a proposal appended, none when not leading.
    pub proposed: Option<(Index, Term)>,
    /// The id a proposal was forwarded under, none when it wasn't forwarded.
    pub forwarded: Option<u64>,
    /// A snapshot from the leader that the core installed, save it, then load it before any
    /// later entry is applied.
    pub install: Option<Snapshot<S>>,
    /// The reads to answer from the map, once this step's committed entries are applied.
    pub reads_ready: Vec<u64>,
    /// The reads to refuse: no leader, or the leader changed.
    pub reads_refused: Vec<u64>,
}

impl<C, S> Default for Output<C, S> {
    fn default() -> Self {
        Output {
            save: None,
            entries: Vec::new(),
            send: Vec::new(),
            committed: Vec::new(),
            proposed: None,
            forwarded: None,
            install: None,
            reads_ready: Vec::new(),
            reads_refused: Vec::new(),
        }
    }
}
