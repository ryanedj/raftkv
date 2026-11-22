//! The Maelstrom node: its messages, the key-value map and the loop.

pub mod disk;
pub mod map;
mod startup;
pub mod wire;

pub use startup::run;
