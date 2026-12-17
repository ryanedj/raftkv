// Maelstrom's lin-kv bodies and Raft's messages between nodes: parsing and wire shape.

use maelstrom::protocol::Message;
use node::map::Pairs;
use node::wire::{Answer, Command};
use raft::{
    AppendEntries, AppendOutcome, AppendReply, Entry, Forward, InstallSnapshot, Payload, ReadIndex,
    ReadIndexReply, RequestVote, VoteReply,
};
use serde_json::{Value, json};

use crate::common::client_request;

fn command_from(body: Value) -> Result<Command, Answer> {
    let request: Message =
        serde_json::from_value(client_request(7, body)).expect("a Maelstrom message");
    Command::from_request(&request)
}

fn error_code(result: Result<Command, Answer>) -> u32 {
    match result {
        Err(Answer::Error { code, .. }) => code,
        other => panic!("expected an error answer, got {other:?}"),
    }
}

#[test]
fn read_write_and_cas_parse_as_lin_kv_sends_them() {
    assert_eq!(
        command_from(json!({"type": "read", "key": 1})),
        Ok(Command::Read { key: json!(1) })
    );
    assert_eq!(
        command_from(json!({"type": "write", "key": 1, "value": 3})),
        Ok(Command::Write {
            key: json!(1),
            value: json!(3)
        })
    );
    assert_eq!(
        command_from(json!({"type": "cas", "key": 1, "from": 3, "to": 4})),
        Ok(Command::Cas {
            key: json!(1),
            from: json!(3),
            to: json!(4)
        })
    );
}

#[test]
fn an_unknown_type_is_not_supported() {
    assert_eq!(error_code(command_from(json!({"type": "echo"}))), 10);
}

#[test]
fn a_missing_field_is_malformed() {
    assert_eq!(error_code(command_from(json!({"type": "read"}))), 12);
    assert_eq!(
        error_code(command_from(json!({"type": "write", "key": 1}))),
        12
    );
    assert_eq!(
        error_code(command_from(json!({"type": "cas", "key": 1, "from": 3}))),
        12
    );
}

#[test]
fn answers_have_maelstroms_shape() {
    let shapes = [
        (
            Answer::ReadOk { value: json!(3) },
            json!({"type": "read_ok", "value": 3}),
        ),
        (Answer::WriteOk, json!({"type": "write_ok"})),
        (Answer::CasOk, json!({"type": "cas_ok"})),
        (
            Answer::Error {
                code: 20,
                text: "key does not exist".to_string(),
            },
            json!({"type": "error", "code": 20, "text": "key does not exist"}),
        ),
    ];
    for (answer, shape) in shapes {
        assert_eq!(serde_json::to_value(&answer).expect("serializes"), shape);
    }
}

#[test]
fn raft_messages_have_their_wire_shape() {
    let shapes: [(raft::Message<Command, Pairs>, Value); 10] = [
        (
            raft::Message::RequestVote(RequestVote {
                term: 2,
                candidate: "n1".to_string(),
                last_index: 3,
                last_term: 1,
            }),
            json!({"type": "request_vote", "term": 2, "candidate": "n1", "last_index": 3, "last_term": 1}),
        ),
        (
            raft::Message::VoteReply(VoteReply {
                term: 2,
                granted: true,
            }),
            json!({"type": "vote_reply", "term": 2, "granted": true}),
        ),
        (
            raft::Message::AppendEntries(AppendEntries {
                term: 2,
                leader: "n1".to_string(),
                previous_index: 3,
                previous_term: 1,
                entries: vec![
                    Entry {
                        index: 4,
                        term: 2,
                        payload: Payload::NoOp,
                    },
                    Entry {
                        index: 5,
                        term: 2,
                        payload: Payload::Command(Command::Write {
                            key: json!(1),
                            value: json!(3),
                        }),
                    },
                ],
                leader_commit: 3,
                round: 7,
            }),
            json!({"type": "append_entries", "term": 2, "leader": "n1", "previous_index": 3, "previous_term": 1, "leader_commit": 3, "round": 7, "entries": [
                {"index": 4, "term": 2, "payload": "no_op"},
                {"index": 5, "term": 2, "payload": {"command": {"type": "write", "key": 1, "value": 3}}},
            ]}),
        ),
        (
            raft::Message::AppendReply(AppendReply {
                term: 2,
                round: 7,
                outcome: AppendOutcome::Accepted { match_index: 5 },
            }),
            json!({"type": "append_reply", "term": 2, "round": 7, "outcome": {"accepted": {"match_index": 5}}}),
        ),
        (
            raft::Message::AppendReply(AppendReply {
                term: 2,
                round: 7,
                outcome: AppendOutcome::Refused {
                    previous_index: 3,
                    hint_index: 1,
                    hint_term: 1,
                },
            }),
            json!({"type": "append_reply", "term": 2, "round": 7, "outcome": {"refused": {"previous_index": 3, "hint_index": 1, "hint_term": 1}}}),
        ),
        (
            raft::Message::Forward(Forward {
                term: 2,
                id: 9,
                command: Command::Read { key: json!(1) },
            }),
            json!({"type": "forward", "term": 2, "id": 9, "command": {"type": "read", "key": 1}}),
        ),
        (
            raft::Message::AppendEntries(AppendEntries {
                term: 2,
                leader: "n1".to_string(),
                previous_index: 0,
                previous_term: 0,
                entries: vec![Entry {
                    index: 1,
                    term: 2,
                    payload: Payload::Forwarded {
                        from: "n2".to_string(),
                        id: 9,
                        command: Command::Read { key: json!(1) },
                    },
                }],
                leader_commit: 0,
                round: 1,
            }),
            json!({"type": "append_entries", "term": 2, "leader": "n1", "previous_index": 0, "previous_term": 0, "leader_commit": 0, "round": 1, "entries": [
                {"index": 1, "term": 2, "payload": {"forwarded": {"from": "n2", "id": 9, "command": {"type": "read", "key": 1}}}},
            ]}),
        ),
        (
            raft::Message::InstallSnapshot(InstallSnapshot {
                term: 2,
                leader: "n1".to_string(),
                snapshot: raft::Snapshot {
                    last_index: 5,
                    last_term: 1,
                    data: vec![(json!(1), json!(2)), (json!("k"), json!([3]))],
                },
                round: 4,
            }),
            json!({"type": "install_snapshot", "term": 2, "leader": "n1", "round": 4, "snapshot": {
                "last_index": 5, "last_term": 1, "data": [[1, 2], ["k", [3]]],
            }}),
        ),
        (
            raft::Message::ReadIndex(ReadIndex {
                term: 2,
                id: u64::MAX,
            }),
            json!({"type": "read_index", "term": 2, "id": u64::MAX}),
        ),
        (
            raft::Message::ReadIndexReply(ReadIndexReply {
                term: 2,
                id: 9,
                index: 5,
            }),
            json!({"type": "read_index_reply", "term": 2, "id": 9, "index": 5}),
        ),
    ];
    for (message, shape) in shapes {
        assert_eq!(serde_json::to_value(&message).expect("serializes"), shape);
        assert_eq!(
            serde_json::from_value::<raft::Message<Command, Pairs>>(shape).expect("parses"),
            message
        );
    }
}
