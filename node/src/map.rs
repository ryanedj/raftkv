//! Protocol 7: apply to the map.

use std::collections::HashMap;

use serde_json::Value;

use crate::wire::{Answer, Command};

// Store the snapshot's map as key-value pairs because JSON object keys
// must be strings, while the map's keys can have other types.
pub type Pairs = Vec<(Value, Value)>;

/// The key-value map.
#[derive(Debug, Default)]
pub struct Map {
    pub entries: HashMap<Value, Value>,
}

impl Map {
    pub fn from_pairs(pairs: Pairs) -> Map {
        Map {
            entries: pairs.into_iter().collect(),
        }
    }

    /// 2. Each operation, on its key
    pub fn apply(&mut self, command: Command) -> Answer {
        match command {
            Command::Read { key } => match self.entries.get(&key) {
                Some(value) => Answer::ReadOk {
                    value: value.clone(),
                },
                None => Answer::error(20, "key does not exist"),
            },
            Command::Write { key, value } => {
                self.entries.insert(key, value);
                Answer::WriteOk
            }
            Command::Cas { key, from, to } => match self.entries.get_mut(&key) {
                None => Answer::error(20, "key does not exist"),
                Some(current) if *current != from => {
                    Answer::error(22, format!("expected {from}, found {current}"))
                }
                Some(current) => {
                    *current = to;
                    Answer::CasOk
                }
            },
        }
    }
}
