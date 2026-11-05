//! What goes into `step` and comes out of it.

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

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Entry {
    pub index: Index,
    pub term: Term,
    pub payload: Payload,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Payload {
    NoOp,
}

/// Between nodes, as a Maelstrom body.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum Message {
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
    },
    AppendReply {
        term: Term,
    },
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Input {
    Tick,
    Message { from: NodeId, message: Message },
}

/// The term and vote to save.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Save {
    pub term: Term,
    pub vote: Option<NodeId>,
}

/// What a step asks the node to save, then send.
#[derive(Debug, Default, PartialEq, Eq)]
pub struct Output {
    pub save: Option<Save>,
    pub entries: Vec<Entry>,
    pub send: Vec<(NodeId, Message)>,
}
