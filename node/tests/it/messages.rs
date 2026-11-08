// Maelstrom's lin-kv bodies, Raft's between nodes, and exchanges through the binary.

use maelstrom::protocol::Message;
use node::wire::{Answer, Command};
use raft::{AppendOutcome, Entry, Payload};
use serde_json::{Value, json};

use crate::common::{RunningNode, client_request};

const CLUSTER: [&str; 3] = ["n0", "n1", "n2"];

fn from_peer(peer: &str, body: Value) -> Value {
    json!({"src": peer, "dest": "n0", "body": body})
}

/// The body of the next two messages, the same one to each peer, in either order.
fn receive_by_both_peers(node: &RunningNode) -> Value {
    let mut messages = [node.receive(), node.receive()];
    messages.sort_by_key(ToString::to_string);
    let [first, second] = messages;
    let body = first.get("body").cloned().expect("a message has a body");
    assert_eq!(first, json!({"src": "n0", "dest": "n1", "body": body}));
    assert_eq!(second, json!({"src": "n0", "dest": "n2", "body": body}));
    body
}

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
    let shapes: [(raft::Message<Command>, Value); 5] = [
        (
            raft::Message::RequestVote {
                term: 2,
                candidate: "n1".to_string(),
                last_index: 3,
                last_term: 1,
            },
            json!({"type": "request_vote", "term": 2, "candidate": "n1", "last_index": 3, "last_term": 1}),
        ),
        (
            raft::Message::VoteReply {
                term: 2,
                granted: true,
            },
            json!({"type": "vote_reply", "term": 2, "granted": true}),
        ),
        (
            raft::Message::AppendEntries {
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
            },
            json!({"type": "append_entries", "term": 2, "leader": "n1", "previous_index": 3, "previous_term": 1, "entries": [
                {"index": 4, "term": 2, "payload": "no_op"},
                {"index": 5, "term": 2, "payload": {"command": {"type": "write", "key": 1, "value": 3}}},
            ]}),
        ),
        (
            raft::Message::AppendReply {
                term: 2,
                outcome: AppendOutcome::Accepted { match_index: 5 },
            },
            json!({"type": "append_reply", "term": 2, "outcome": {"accepted": {"match_index": 5}}}),
        ),
        (
            raft::Message::AppendReply {
                term: 2,
                outcome: AppendOutcome::Refused {
                    previous_index: 3,
                    last_index: 1,
                },
            },
            json!({"type": "append_reply", "term": 2, "outcome": {"refused": {"previous_index": 3, "last_index": 1}}}),
        ),
    ];
    for (message, shape) in shapes {
        assert_eq!(serde_json::to_value(&message).expect("serializes"), shape);
        assert_eq!(
            serde_json::from_value::<raft::Message<Command>>(shape).expect("parses"),
            message
        );
    }
}

#[test]
fn a_node_of_three_asks_for_votes_then_leads() {
    let mut node = RunningNode::start_in_cluster(&CLUSTER);

    // Its timeout, 2 to 4 s; no in_reply_to, or the runtime would drop it
    assert_eq!(
        receive_by_both_peers(&node),
        json!({"type": "request_vote", "term": 1, "candidate": "n0", "last_index": 0, "last_term": 0})
    );

    node.send(from_peer(
        "n1",
        json!({"type": "vote_reply", "term": 1, "granted": true}),
    ));
    assert_eq!(
        receive_by_both_peers(&node),
        json!({"type": "append_entries", "term": 1, "leader": "n0", "previous_index": 0, "previous_term": 0, "entries": [
            {"index": 1, "term": 1, "payload": "no_op"},
        ]})
    );

    let (status, _) = node.stop();
    assert!(status.success());
}

#[test]
fn a_vote_request_from_a_peer_gets_its_reply() {
    let mut node = RunningNode::start_in_cluster(&CLUSTER);

    node.send(from_peer(
        "n1",
        json!({"type": "request_vote", "term": 1, "candidate": "n1", "last_index": 0, "last_term": 0}),
    ));

    assert_eq!(
        node.receive(),
        json!({"src": "n0", "dest": "n1", "body": {"type": "vote_reply", "term": 1, "granted": true}})
    );
    let (status, _) = node.stop();
    assert!(status.success());
}

#[test]
fn a_heartbeat_from_a_peer_gets_its_reply() {
    let mut node = RunningNode::start_in_cluster(&CLUSTER);

    node.send(from_peer(
        "n1",
        json!({"type": "append_entries", "term": 1, "leader": "n1", "previous_index": 0, "previous_term": 0, "entries": []}),
    ));

    assert_eq!(
        node.receive(),
        json!({"src": "n0", "dest": "n1", "body": {"type": "append_reply", "term": 1, "outcome": {"accepted": {"match_index": 0}}}})
    );
    let (status, _) = node.stop();
    assert!(status.success());
}

#[test]
fn an_entry_with_a_command_from_a_peer_is_acknowledged() {
    let mut node = RunningNode::start_in_cluster(&CLUSTER);

    node.send(from_peer(
        "n1",
        json!({"type": "append_entries", "term": 1, "leader": "n1", "previous_index": 0, "previous_term": 0, "entries": [
            {"index": 1, "term": 1, "payload": {"command": {"type": "cas", "key": 1, "from": 3, "to": 4}}},
        ]}),
    ));

    assert_eq!(
        node.receive(),
        json!({"src": "n0", "dest": "n1", "body": {"type": "append_reply", "term": 1, "outcome": {"accepted": {"match_index": 1}}}})
    );
    let (status, _) = node.stop();
    assert!(status.success());
}

#[test]
fn a_whole_exchange_through_the_binary() {
    let mut node = RunningNode::start_initialized();

    let write = node.request(2, json!({"type": "write", "key": 1, "value": 3}));
    assert_eq!(write["type"], "write_ok");
    let read = node.request(3, json!({"type": "read", "key": 1}));
    assert_eq!(read["type"], "read_ok");
    assert_eq!(read["value"], 3);
    let cas = node.request(4, json!({"type": "cas", "key": 1, "from": 3, "to": 4}));
    assert_eq!(cas["type"], "cas_ok");
    let failed_cas = node.request(5, json!({"type": "cas", "key": 1, "from": 3, "to": 5}));
    assert_eq!(failed_cas["type"], "error");
    assert_eq!(failed_cas["code"], 22);
    let read = node.request(6, json!({"type": "read", "key": 1}));
    assert_eq!(read["value"], 4);
    let unknown = node.request(7, json!({"type": "echo"}));
    assert_eq!(unknown["code"], 10);

    let (status, rest) = node.stop();
    assert!(status.success());
    assert!(rest.is_empty(), "unexpected lines: {rest:?}");
}
