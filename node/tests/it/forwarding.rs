// A follower forwarding its clients' requests to the leader, through the binary.

use std::time::Duration;

use serde_json::{Value, json};

use crate::common::{
    CLUSTER, RunningNode, append_from_n1, forward_a_read_to_n1, forward_to_n1, hear_n1_lead,
};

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
    node.stop_cleanly();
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
    node.stop_cleanly();
}

#[test]
fn a_forward_never_appended_waits_through_the_leaders_heartbeats_and_gets_13_at_a_new_term() {
    let mut node = RunningNode::start_in_cluster(&CLUSTER);
    forward_a_read_to_n1(&mut node, 2);

    // n1 still leads term 1 and never appends it: no answer yet
    for _ in 0..5 {
        std::thread::sleep(Duration::from_millis(200));
        hear_n1_lead(&mut node);
    }
    node.send(append_from_n1(2, 0, json!([]), 0));

    let answer = node.receive_reply_to(2);
    assert_eq!(answer["code"], 13);
    node.stop_cleanly();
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
    node.stop_cleanly();
}

#[test]
fn a_forward_committed_by_the_message_that_changes_the_term_gets_its_result() {
    let mut node = RunningNode::start_in_cluster(&CLUSTER);
    let id = forward_a_read_to_n1(&mut node, 2);

    // Term 2's leader tells it the forward, appended in term 1, is committed
    node.send(json!({"src": "n1", "dest": "n0", "body": {
        "type": "append_entries", "term": 2, "leader": "n1", "previous_index": 0,
        "previous_term": 0, "leader_commit": 1, "round": 0,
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
