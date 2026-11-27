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
                None => Answer::Error {
                    code: 20,
                    text: "key does not exist".to_string(),
                },
            },
            Command::Write { key, value } => {
                self.entries.insert(key, value);
                Answer::WriteOk
            }
            Command::Cas { key, from, to } => match self.entries.get_mut(&key) {
                None => Answer::Error {
                    code: 20,
                    text: "key does not exist".to_string(),
                },
                Some(current) if *current != from => Answer::Error {
                    code: 22,
                    text: format!("expected {from}, found {current}"),
                },
                Some(current) => {
                    *current = to;
                    Answer::CasOk
                }
            },
        }
    }
}
