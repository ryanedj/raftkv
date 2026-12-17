// Protocol 9 on the node, with the read switch on, and the exits of its table.

use node::disk::Disk;
use node::wire::Command;
use raft::Payload;
use serde_json::{Value, json};

use crate::common::{
    CLUSTER, RunningNode, ack_in_round_from_n1, append_from_n1, client_request, fresh_folder,
    from_peer, hear_n1_lead,
};

/// A node of three that heard n1 lead term 1, reading through an index, with a client's read of
/// key 1 sent to it as "msg_id" 2. Returns the node and the id its ReadIndex went to n1 under.
fn follower_holding_a_read() -> (RunningNode, u64) {
    let mut node = RunningNode::start_in_cluster_with(&["--read-index"], &CLUSTER);
    hear_n1_lead(&mut node);
    node.send(client_request(2, json!({"type": "read", "key": 1})));
    let asked =
        node.receive_until(|message| message.pointer("/body/type") == Some(&json!("read_index")));
    assert_eq!(asked.pointer("/dest"), Some(&json!("n1")));
    assert_eq!(asked.pointer("/body/term"), Some(&json!(1)));
    let id = asked
        .pointer("/body/id")
        .and_then(Value::as_u64)
        .expect("a ReadIndex has an id");
    (node, id)
}

// 1. A node leading alone

#[test]
fn a_single_node_answers_reads_through_the_index_and_logs_none() {
    let folder = fresh_folder();
    let mut node = RunningNode::start_in(&folder, &["--read-index"], &["n0"]);
    // The node's log says which read path it runs
    assert_eq!(
        node.wait_for_error_line("Reads go through"),
        "Reads go through a read index"
    );
    node.wait_for_leader();

    let missing = node.request(2, json!({"type": "read", "key": 1}));
    assert_eq!(missing["code"], 20);
    let written = node.request(3, json!({"type": "write", "key": 1, "value": 3}));
    assert_eq!(written["type"], "write_ok");
    let read = node.request(4, json!({"type": "read", "key": 1}));
    assert_eq!(read["type"], "read_ok");
    assert_eq!(read["value"], 3);
    node.stop_cleanly();

    // Only the no-op and the write are in the log
    let (_, saved) = Disk::open(&folder).expect("the log opens");
    assert_eq!(saved.log.len(), 2);
    assert!(
        saved
            .log
            .iter()
            .all(|entry| !matches!(entry.payload, Payload::Command(Command::Read { .. })))
    );
}

#[test]
fn without_the_switch_a_read_goes_through_the_log() {
    let folder = fresh_folder();
    let mut node = RunningNode::start_in(&folder, &[], &["n0"]);
    assert_eq!(
        node.wait_for_error_line("Reads go through"),
        "Reads go through the log"
    );
    node.wait_for_leader();

    let missing = node.request(2, json!({"type": "read", "key": 1}));
    assert_eq!(missing["code"], 20);
    node.stop_cleanly();

    let (_, saved) = Disk::open(&folder).expect("the log opens");
    assert!(
        saved
            .log
            .iter()
            .any(|entry| matches!(entry.payload, Payload::Command(Command::Read { .. })))
    );
}

// 2 to 4. A leader of three

#[test]
fn a_leader_of_three_answers_a_read_once_a_peer_echoes_a_round_sent_after_it() {
    let mut node = RunningNode::start_in_cluster_with(&["--read-index"], &CLUSTER);
    node.elect_among_three();
    node.send(client_request(2, json!({"type": "read", "key": 1})));

    // Nobody acknowledged anything yet: a few rounds go out, and no answer
    for _ in 0..6 {
        let message = node.receive();
        assert_ne!(
            message["body"]["in_reply_to"], 2,
            "answered early: {message}"
        );
    }

    // n1 takes the no-op and echoes a round past any the node sent, since the test can't know
    // which tick the read waited for
    node.send(ack_in_round_from_n1(1, 1_000_000, 1));
    let answer = node.receive_reply_to(2);
    assert_eq!(answer["code"], 20);
}

// 6. A follower answers once it has applied through the leader's index

#[test]
fn a_follower_asks_its_leader_for_an_index_and_answers_from_its_own_map() {
    let (mut node, id) = follower_holding_a_read();

    // The leader's index is 1, and the entry arrives committed: the answer holds its write
    node.send(from_peer(
        "n1",
        json!({"type": "read_index_reply", "term": 1, "id": id, "index": 1}),
    ));
    node.send(append_from_n1(
        1,
        0,
        json!([{"index": 1, "term": 1, "payload": {"command": {"type": "write", "key": 1, "value": 3}}}]),
        1,
    ));

    let answer = node.receive_reply_to(2);
    assert_eq!(answer["type"], "read_ok");
    assert_eq!(answer["value"], 3);
}

// Exits

#[test]
fn a_node_that_knows_no_leader_refuses_a_read_with_11() {
    let mut node = RunningNode::start_in_cluster_with(&["--read-index"], &CLUSTER);

    let answer = node.request(2, json!({"type": "read", "key": 1}));

    assert_eq!(answer["code"], 11);
    assert!(
        answer["text"]
            .as_str()
            .is_some_and(|text| text.contains("no leader")),
        "got {answer}"
    );
}

#[test]
fn a_term_change_refuses_a_read_waiting_for_its_leader_with_11() {
    let (mut node, _) = follower_holding_a_read();

    node.send(from_peer(
        "n2",
        json!({"type": "request_vote", "term": 2, "candidate": "n2", "last_index": 0, "last_term": 0}),
    ));

    assert_eq!(node.receive_reply_to(2)["code"], 11);
}

#[test]
fn a_leader_that_stops_leading_refuses_its_waiting_read_with_11() {
    let mut node = RunningNode::start_in_cluster_with(&["--read-index"], &CLUSTER);
    node.elect_among_three();
    // Nobody confirms the read
    node.send(client_request(2, json!({"type": "read", "key": 1})));

    node.send(from_peer(
        "n1",
        json!({"type": "request_vote", "term": 2, "candidate": "n1", "last_index": 1, "last_term": 1}),
    ));

    assert_eq!(node.receive_reply_to(2)["code"], 11);
}

#[test]
fn closing_stdin_answers_11_to_a_read_waiting_for_its_index() {
    let (node, _) = follower_holding_a_read();

    let (status, rest) = node.stop();

    assert!(status.success());
    let answers: Vec<_> = rest
        .iter()
        .filter(|message| message["body"]["in_reply_to"] == 2)
        .collect();
    assert_eq!(answers.len(), 1, "got {rest:?}");
    assert_eq!(
        answers.first().map(|answer| &answer["body"]["code"]),
        Some(&json!(11))
    );
}
