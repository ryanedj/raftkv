//! lin-kv's message bodies.

use maelstrom::protocol::Message;
use serde::{Deserialize, Serialize};
use serde_json::Value;

/// A client's request.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum Command {
    Read { key: Value },
    Write { key: Value, value: Value },
    Cas { key: Value, from: Value, to: Value },
}

/// The body of an answer to a client.
#[derive(Debug, PartialEq, Eq, Serialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum Answer {
    ReadOk { value: Value },
    WriteOk,
    CasOk,
    Error { code: u32, text: String },
}

impl Answer {
    pub fn error(code: u32, text: impl Into<String>) -> Answer {
        Answer::Error {
            code,
            text: text.into(),
        }
    }
}

impl Command {
    /// Protocol 6, step 1.
    pub fn from_request(request: &Message) -> Result<Command, Answer> {
        match request.get_type() {
            "read" | "write" | "cas" => request.body.as_obj().map_err(|error| {
                Answer::error(12, format!("malformed {}: {error}", request.get_type()))
            }),
            other => Err(Answer::error(10, format!("{other} is not supported"))),
        }
    }
}
