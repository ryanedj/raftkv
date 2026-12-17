//! The Raft core: a state machine with no I/O.

#![no_std]

extern crate alloc;

mod client;
mod commit;
mod election;
mod log;
mod reads;
mod replication;
mod snapshots;
mod step;
mod types;

pub use step::{Config, Core};
pub use types::{
    AppendEntries, AppendOutcome, AppendReply, Entry, Forward, Index, Input, InstallSnapshot,
    Message, NodeId, Output, Payload, ReadIndex, ReadIndexReply, RequestVote, Role, Round, Save,
    Snapshot, Term, Ticks, VoteReply,
};
