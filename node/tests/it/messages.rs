// Maelstrom's lin-kv bodies, Raft's between nodes, and exchanges through the binary.

use std::time::Duration;

use maelstrom::protocol::Message;
use node::map::Pairs;
use node::wire::{Answer, Command};
use raft::{AppendOutcome, Entry, Payload};
use serde_json::{Value, json};

use crate::common::{RunningNode, client_request, fresh_folder, init};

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
    let shapes: [(raft::Message<Command, Pairs>, Value); 8] = [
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
                leader_commit: 3,
            },
            json!({"type": "append_entries", "term": 2, "leader": "n1", "previous_index": 3, "previous_term": 1, "leader_commit": 3, "entries": [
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
                    hint_index: 1,
                    hint_term: 1,
                },
            },
            json!({"type": "append_reply", "term": 2, "outcome": {"refused": {"previous_index": 3, "hint_index": 1, "hint_term": 1}}}),
        ),
        (
            raft::Message::Forward {
                term: 2,
                id: 9,
                command: Command::Read { key: json!(1) },
            },
            json!({"type": "forward", "term": 2, "id": 9, "command": {"type": "read", "key": 1}}),
        ),
        (
            raft::Message::AppendEntries {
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
            },
            json!({"type": "append_entries", "term": 2, "leader": "n1", "previous_index": 0, "previous_term": 0, "leader_commit": 0, "entries": [
                {"index": 1, "term": 2, "payload": {"forwarded": {"from": "n2", "id": 9, "command": {"type": "read", "key": 1}}}},
            ]}),
        ),
        (
            raft::Message::InstallSnapshot {
                term: 2,
                leader: "n1".to_string(),
                snapshot: raft::Snapshot {
                    last_index: 5,
                    last_term: 1,
                    data: vec![(json!(1), json!(2)), (json!("k"), json!([3]))],
                },
            },
            json!({"type": "install_snapshot", "term": 2, "leader": "n1", "snapshot": {
                "last_index": 5, "last_term": 1, "data": [[1, 2], ["k", [3]]],
            }}),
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
        json!({"type": "append_entries", "term": 1, "leader": "n0", "previous_index": 0, "previous_term": 0, "leader_commit": 0, "entries": [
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
        json!({"type": "append_entries", "term": 1, "leader": "n1", "previous_index": 0, "previous_term": 0, "leader_commit": 0, "entries": []}),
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
        json!({"type": "append_entries", "term": 1, "leader": "n1", "previous_index": 0, "previous_term": 0, "leader_commit": 0, "entries": [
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

fn append_from_n1(term: u64, previous_index: u64, entries: Value, leader_commit: u64) -> Value {
    from_peer(
        "n1",
        json!({"type": "append_entries", "term": term, "leader": "n1", "previous_index": previous_index,
               "previous_term": if previous_index == 0 { 0 } else { 1 }, "entries": entries,
               "leader_commit": leader_commit}),
    )
}

fn ack_from_n1(term: u64, match_index: u64) -> Value {
    from_peer(
        "n1",
        json!({"type": "append_reply", "term": term, "outcome": {"accepted": {"match_index": match_index}}}),
    )
}

#[test]
fn a_node_that_knows_no_leader_refuses_with_11() {
    let mut node = RunningNode::start_in_cluster(&CLUSTER);

    let refusal = node.request(2, json!({"type": "read", "key": 1}));

    assert_eq!(refusal["code"], 11);
    assert_eq!(refusal["text"], "no leader known");
    let (status, _) = node.stop();
    assert!(status.success());
}

/// The node hears n1 lead term 1, which restarts its election timer, then gets a client's
/// request: returns the id it forwarded the command to n1 under.
fn forward_to_n1(node: &mut RunningNode, msg_id: u64, body: Value) -> u64 {
    node.send(append_from_n1(1, 0, json!([]), 0));
    assert_eq!(
        node.receive().pointer("/body/type"),
        Some(&json!("append_reply"))
    );
    node.send(client_request(msg_id, body.clone()));
    let sent =
        node.receive_until(|message| message.pointer("/body/type") == Some(&json!("forward")));
    assert_eq!(sent.pointer("/dest"), Some(&json!("n1")));
    assert_eq!(sent.pointer("/body/term"), Some(&json!(1)));
    assert_eq!(sent.pointer("/body/command"), Some(&body));
    sent.pointer("/body/id")
        .and_then(Value::as_u64)
        .expect("a forward has an id")
}

fn forward_a_read_to_n1(node: &mut RunningNode, msg_id: u64) -> u64 {
    forward_to_n1(node, msg_id, json!({"type": "read", "key": 1}))
}

#[test]
fn a_follower_forwards_a_request_and_answers_when_the_entry_with_its_id_applies() {
    let mut node = RunningNode::start_in_cluster(&CLUSTER);
    let id = forward_a_read_to_n1(&mut node, 2);

    node.send(append_from_n1(
        1,
        0,
        json!([{"index": 1, "term": 1, "payload": {"forwarded": {"from": "n0", "id": id,
            "command": {"type": "read", "key": 1}}}}]),
        1,
    ));

    // The key was never written: the answer comes from this node's own map
    assert_eq!(node.receive_reply_to(2)["code"], 20);
    let (status, _) = node.stop();
    assert!(status.success());
}

#[test]
fn an_entry_forwarded_by_another_node_is_applied_but_doesnt_answer_this_nodes_client() {
    let mut node = RunningNode::start_in_cluster(&CLUSTER);
    let id = forward_a_read_to_n1(&mut node, 2);

    // n2 forwarded a write under the same id, which only its own node may answer for
    node.send(append_from_n1(
        1,
        0,
        json!([{"index": 1, "term": 1, "payload": {"forwarded": {"from": "n2", "id": id,
            "command": {"type": "write", "key": 1, "value": 3}}}}]),
        1,
    ));
    assert_eq!(
        node.receive().pointer("/body/type"),
        Some(&json!("append_reply"))
    );
    node.send(append_from_n1(
        1,
        1,
        json!([{"index": 2, "term": 1, "payload": {"forwarded": {"from": "n0", "id": id,
            "command": {"type": "read", "key": 1}}}}]),
        2,
    ));

    // The first answer to the client is the read of what n2's write stored
    let answer = node.receive_reply_to(2);
    assert_eq!(answer["type"], "read_ok");
    assert_eq!(answer["value"], 3);
    let (status, _) = node.stop();
    assert!(status.success());
}

#[test]
fn a_forward_never_appended_waits_through_the_leaders_heartbeats_and_gets_13_at_a_new_term() {
    let mut node = RunningNode::start_in_cluster(&CLUSTER);
    forward_a_read_to_n1(&mut node, 2);

    // n1 still leads term 1 and never appends it: no answer yet
    for _ in 0..5 {
        std::thread::sleep(Duration::from_millis(200));
        node.send(append_from_n1(1, 0, json!([]), 0));
        assert_eq!(
            node.receive().pointer("/body/type"),
            Some(&json!("append_reply"))
        );
    }
    node.send(append_from_n1(2, 0, json!([]), 0));

    let answer = node.receive_reply_to(2);
    assert_eq!(answer["code"], 13);
    let (status, _) = node.stop();
    assert!(status.success());
}

#[test]
fn a_forward_still_waiting_when_stdin_closes_gets_13() {
    let mut node = RunningNode::start_in_cluster(&CLUSTER);
    forward_a_read_to_n1(&mut node, 2);

    let (status, rest) = node.stop();

    assert!(status.success());
    // Nothing answered it before: its forward got no reply, and no term changed
    let answers: Vec<&Value> = rest
        .iter()
        .filter(|line| line["body"]["in_reply_to"] == 2)
        .collect();
    assert_eq!(answers.len(), 1, "got {answers:?}");
    assert_eq!(answers[0]["body"]["code"], 13);
}

#[test]
fn forwarded_writes_and_cas_are_answered_with_their_results() {
    let mut node = RunningNode::start_in_cluster(&CLUSTER);
    let write = forward_to_n1(&mut node, 2, json!({"type": "write", "key": 1, "value": 3}));
    let swap = forward_to_n1(
        &mut node,
        3,
        json!({"type": "cas", "key": 1, "from": 3, "to": 4}),
    );
    let mismatch = forward_to_n1(
        &mut node,
        4,
        json!({"type": "cas", "key": 1, "from": 9, "to": 1}),
    );

    let entry = |index: u64, id: u64, command: Value| {
        json!({"index": index, "term": 1,
               "payload": {"forwarded": {"from": "n0", "id": id, "command": command}}})
    };
    node.send(append_from_n1(
        1,
        0,
        json!([
            entry(1, write, json!({"type": "write", "key": 1, "value": 3})),
            entry(
                2,
                swap,
                json!({"type": "cas", "key": 1, "from": 3, "to": 4})
            ),
            entry(
                3,
                mismatch,
                json!({"type": "cas", "key": 1, "from": 9, "to": 1})
            ),
        ]),
        3,
    ));

    // Each answer is sent from a task of its own, so they can arrive in any order
    let mut answers = std::collections::BTreeMap::new();
    while answers.len() < 3 {
        let answer = node.receive_until(|message| {
            matches!(
                message.pointer("/body/in_reply_to").and_then(Value::as_u64),
                Some(2..=4)
            )
        });
        let msg_id = answer["body"]["in_reply_to"].as_u64().expect("a msg_id");
        answers.insert(msg_id, answer["body"].clone());
    }
    assert_eq!(answers[&2]["type"], "write_ok");
    assert_eq!(answers[&3]["type"], "cas_ok");
    assert_eq!(answers[&4]["code"], 22);
    let (status, _) = node.stop();
    assert!(status.success());
}

#[test]
fn a_forward_committed_by_the_message_that_changes_the_term_gets_its_result() {
    let mut node = RunningNode::start_in_cluster(&CLUSTER);
    let id = forward_a_read_to_n1(&mut node, 2);

    // Term 2's leader tells it the forward, appended in term 1, is committed
    node.send(json!({"src": "n1", "dest": "n0", "body": {
        "type": "append_entries", "term": 2, "leader": "n1", "previous_index": 0,
        "previous_term": 0, "leader_commit": 1,
        "entries": [{"index": 1, "term": 1, "payload": {"forwarded": {"from": "n0", "id": id,
            "command": {"type": "read", "key": 1}}}}],
    }}));

    // Its result, the unwritten key's error, not the 13 of a term change
    assert_eq!(node.receive_reply_to(2)["code"], 20);
    let (status, rest) = node.stop();
    assert!(status.success());
    assert!(
        rest.iter().all(|line| line["body"]["in_reply_to"] != 2),
        "answered twice: {rest:?}"
    );
}

#[test]
fn a_leader_appends_a_followers_forward_and_replicates_it() {
    let mut node = RunningNode::start_in_cluster(&CLUSTER);
    node.elect_among_three();

    node.send(from_peer(
        "n1",
        json!({"type": "forward", "term": 1, "id": 5,
               "command": {"type": "write", "key": 1, "value": 3}}),
    ));

    let sent = node.receive_until(|message| {
        message
            .pointer("/body/entries")
            .and_then(Value::as_array)
            .is_some_and(|entries| {
                entries.iter().any(|entry| {
                    entry.pointer("/payload/forwarded/id") == Some(&json!(5))
                        && entry.pointer("/payload/forwarded/from") == Some(&json!("n1"))
                })
            })
    });
    assert_eq!(sent["body"]["type"], "append_entries");
    let (status, _) = node.stop();
    assert!(status.success());
}

#[test]
fn a_leader_answers_once_a_peer_acknowledges_the_entry() {
    let mut node = RunningNode::start_in_cluster(&CLUSTER);
    node.elect_among_three();

    node.send(client_request(
        2,
        json!({"type": "write", "key": 1, "value": 3}),
    ));
    // Each message reaches the loop in a task of its own, so the order of two sent together isn't
    // fixed
    node.receive_entry_sent(2, 1);
    node.send(ack_from_n1(1, 2));

    assert_eq!(node.receive_reply_to(2)["type"], "write_ok");
    node.send(client_request(3, json!({"type": "read", "key": 1})));
    node.receive_entry_sent(3, 1);
    node.send(ack_from_n1(1, 3));
    let read = node.receive_reply_to(3);
    assert_eq!(read["type"], "read_ok");
    assert_eq!(read["value"], 3);
    let (status, _) = node.stop();
    assert!(status.success());
}

#[test]
fn a_leader_whose_entry_was_replaced_answers_11() {
    let mut node = RunningNode::start_in_cluster(&CLUSTER);
    node.elect_among_three();
    node.send(client_request(
        2,
        json!({"type": "write", "key": 1, "value": 3}),
    ));
    node.receive_entry_sent(2, 1);

    // n1 leads term 2 and puts its own entry at the index the write was proposed at
    node.send(append_from_n1(
        2,
        1,
        json!([{"index": 2, "term": 2, "payload": "no_op"}]),
        2,
    ));

    let answer = node.receive_reply_to(2);
    assert_eq!(answer["code"], 11);
    let (status, _) = node.stop();
    assert!(status.success());
}

#[test]
fn of_two_clients_waiting_at_one_index_the_one_whose_entry_applies_gets_the_result() {
    let mut node = RunningNode::start_in_cluster(&CLUSTER);
    node.elect_among_three();
    // Three writes proposed in term 1, at indexes 2 to 4
    for msg_id in 2..=4 {
        node.send(client_request(
            msg_id,
            json!({"type": "write", "key": 1, "value": msg_id}),
        ));
    }
    node.receive_entry_sent(4, 1);

    // n1 leads term 2 and replaces index 2; the writes keep waiting, as (2, 1), (3, 1) and (4, 1)
    node.send(append_from_n1(
        2,
        1,
        json!([{"index": 2, "term": 2, "payload": "no_op"}]),
        1,
    ));
    node.receive_until(|message| message["body"]["type"] == "append_reply");

    // Its timeout, 2 to 4 s: it asks for votes in term 3 and n1 grants, its no-op is at index 3
    node.receive_until(|message| {
        message["body"]["type"] == "request_vote" && message["body"]["term"] == 3
    });
    node.send(from_peer(
        "n1",
        json!({"type": "vote_reply", "term": 3, "granted": true}),
    ));
    node.receive_entry_sent(3, 3);

    // A write at index 4 of term 3, where (4, 1) also waits
    node.send(client_request(
        5,
        json!({"type": "write", "key": 1, "value": 5}),
    ));
    node.receive_entry_sent(4, 3);
    node.send(ack_from_n1(3, 4));

    let mut answers = std::collections::BTreeMap::new();
    while answers.len() < 4 {
        let message = node.receive();
        if let Some(msg_id) = message["body"]["in_reply_to"].as_u64() {
            answers.insert(msg_id, message["body"].clone());
        }
    }
    for msg_id in 2..=4 {
        assert_eq!(answers[&msg_id]["code"], 11, "write {msg_id}");
    }
    assert_eq!(answers[&5]["type"], "write_ok");
    let (status, _) = node.stop();
    assert!(status.success());
}

#[test]
fn a_follower_applies_what_the_leader_committed_and_serves_it_once_it_leads() {
    let mut node = RunningNode::start_in_cluster(&CLUSTER);
    node.send(append_from_n1(
        1,
        0,
        json!([{"index": 1, "term": 1, "payload": {"command": {"type": "write", "key": 1, "value": 3}}}]),
        1,
    ));
    assert_eq!(node.receive()["body"]["type"], "append_reply");

    // Its timeout, 2 to 4 s: it asks for votes in term 2, n1 grants, it leads
    let request = node.receive();
    assert_eq!(request.pointer("/body/type"), Some(&json!("request_vote")));
    node.receive();
    node.send(from_peer(
        "n1",
        json!({"type": "vote_reply", "term": 2, "granted": true}),
    ));
    node.receive();
    node.receive();
    node.send(client_request(2, json!({"type": "read", "key": 1})));
    node.send(ack_from_n1(2, 3));

    let read = node.receive_reply_to(2);
    assert_eq!(read["type"], "read_ok");
    assert_eq!(read["value"], 3);
    let (status, _) = node.stop();
    assert!(status.success());
}

#[test]
fn a_whole_exchange_through_the_binary() {
    let mut node = RunningNode::start_leading();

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

// 8. Snapshots

fn install_snapshot_from_n1(term: u64, last_index: u64, last_term: u64, data: Value) -> Value {
    from_peer(
        "n1",
        json!({"type": "install_snapshot", "term": term, "leader": "n1",
               "snapshot": {"last_index": last_index, "last_term": last_term, "data": data}}),
    )
}

#[test]
fn an_installed_snapshot_is_acknowledged_loaded_and_answers_a_waiting_forward_13() {
    let mut node = RunningNode::start_in_cluster(&CLUSTER);
    forward_a_read_to_n1(&mut node, 2);

    node.send(install_snapshot_from_n1(1, 3, 1, json!([[1, 9]])));

    // Step 5 sends first, step 6 answers: the node can't tell what the snapshot covers
    node.receive_until(|message| {
        message.pointer("/body/outcome/accepted/match_index") == Some(&json!(3))
    });
    assert_eq!(node.receive_reply_to(2)["code"], 13);

    // The map holds the snapshot's pairs: a read forwarded now sees them once its entry applies
    node.send(client_request(3, json!({"type": "read", "key": 1})));
    let forward =
        node.receive_until(|message| message.pointer("/body/type") == Some(&json!("forward")));
    let id = forward.pointer("/body/id").and_then(Value::as_u64);
    node.send(append_from_n1(
        1,
        3,
        json!([{"index": 4, "term": 1, "payload": {"forwarded": {"from": "n0", "id": id,
            "command": {"type": "read", "key": 1}}}}]),
        4,
    ));
    let read = node.receive_reply_to(3);
    assert_eq!(read["type"], "read_ok");
    assert_eq!(read["value"], 9);
    let (status, _) = node.stop();
    assert!(status.success());
}

#[test]
fn a_node_whose_log_a_snapshot_emptied_logs_the_snapshots_index_as_its_last() {
    let mut node = RunningNode::start_in_cluster(&CLUSTER);
    node.send(install_snapshot_from_n1(1, 3, 1, json!([[1, 9]])));
    node.wait_for_error_line("Follower in term 1, last index 3");
    let (status, _) = node.stop();
    assert!(status.success());
}

#[test]
fn a_client_waiting_at_an_index_a_snapshot_covers_gets_13() {
    let mut node = RunningNode::start_in_cluster(&CLUSTER);
    node.elect_among_three();
    node.send(client_request(
        2,
        json!({"type": "write", "key": 1, "value": 3}),
    ));
    node.receive_entry_sent(2, 1);

    // n1 leads term 2 and sends its snapshot, which covers the index the write was proposed at
    node.send(install_snapshot_from_n1(2, 5, 2, json!([[1, 4]])));

    assert_eq!(node.receive_reply_to(2)["code"], 13);
    let (status, _) = node.stop();
    assert!(status.success());
}

#[test]
fn a_leader_with_a_long_uncommitted_log_takes_no_snapshot_until_something_commits() {
    let folder = fresh_folder();
    let mut node = RunningNode::spawn(Some(&folder), &fresh_folder(), None);
    node.send(init(1, &CLUSTER));
    assert_eq!(node.receive()["body"]["type"], "init_ok");
    node.elect_among_three();

    // More entries than a snapshot's threshold, none acknowledged
    for msg_id in 2..=106 {
        node.send(client_request(
            msg_id,
            json!({"type": "write", "key": msg_id, "value": 1}),
        ));
    }
    node.receive_entry_sent(106, 1);
    // The loop is in order: this answer means the 106th entry's step is over
    node.send(from_peer(
        "n2",
        json!({"type": "request_vote", "term": 1, "candidate": "n2", "last_index": 0, "last_term": 0}),
    ));
    node.receive_until(|message| message.pointer("/body/type") == Some(&json!("vote_reply")));
    assert!(!folder.join("snapshot").exists());

    // Once they commit, it takes one
    node.send(ack_from_n1(1, 106));
    node.wait_for_error_line("took a snapshot through index 106");
    let (status, _) = node.stop();
    assert!(status.success());
}
