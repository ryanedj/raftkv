//! What goes into "step" and comes out of it.

use alloc::string::String;
use alloc::vec::Vec;

use serde::{Deserialize, Serialize};

pub type Term = u64;
pub type Index = u64;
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
}

/// Between nodes, as a Maelstrom body.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum Message<C> {
    RequestVote {
        term: Term,
        candidate: NodeId,
        last_index: Index,
        last_term: Term,
    },
    VoteReply {
        term: Term,
        granted: bool,
    },
    AppendEntries {
        term: Term,
        leader: NodeId,
        previous_index: Index,
        previous_term: Term,
        entries: Vec<Entry<C>>,
        leader_commit: Index,
    },
    AppendReply {
        term: Term,
        outcome: AppendOutcome,
    },
}

/// What a follower did with an "AppendEntries".
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum AppendOutcome {
    Accepted {
        match_index: Index,
    },
    Refused {
        previous_index: Index,
        last_index: Index,
    },
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Input<C> {
    Tick,
    Propose(C),
    Message { from: NodeId, message: Message<C> },
}

/// The term and vote to save.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Save {
    pub term: Term,
    pub vote: Option<NodeId>,
}

/// What a step asks the node to save, then send.
#[derive(Debug, PartialEq, Eq)]
pub struct Output<C> {
    pub save: Option<Save>,
    pub entries: Vec<Entry<C>>,
    pub send: Vec<(NodeId, Message<C>)>,
    /// Entries newly committed, in log order.
    pub committed: Vec<Entry<C>>,
    /// The index and term of the entry a proposal appended, none when not leading.
    pub proposed: Option<(Index, Term)>,
}

impl<C> Default for Output<C> {
    fn default() -> Self {
        Output {
            save: None,
            entries: Vec::new(),
            send: Vec::new(),
            committed: Vec::new(),
            proposed: None,
        }
    }
}
