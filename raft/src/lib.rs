//! The Raft core: a state machine with no I/O.

#![no_std]

extern crate alloc;

mod commit;
mod election;
mod replication;
mod step;
mod types;

pub use step::{Config, Core};
pub use types::{
    AppendOutcome, Entry, Index, Input, Message, NodeId, Output, Payload, Role, Save, Snapshot,
    Term, Ticks,
};
