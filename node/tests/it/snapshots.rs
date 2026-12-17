// 8. Snapshots, through the binary.

use serde_json::{Value, json};

use crate::common::{
    CLUSTER, RunningNode, ack_from_n1, append_from_n1, client_request, forward_a_read_to_n1,
    fresh_folder, from_peer,
};

fn install_snapshot_from_n1(term: u64, last_index: u64, last_term: u64, data: Value) -> Value {
    from_peer(
        "n1",
        json!({"type": "install_snapshot", "term": term, "leader": "n1", "round": 0,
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
    node.stop_cleanly();
}

#[test]
fn a_node_whose_log_a_snapshot_emptied_logs_the_snapshots_index_as_its_last() {
    let mut node = RunningNode::start_in_cluster(&CLUSTER);
    node.send(install_snapshot_from_n1(1, 3, 1, json!([[1, 9]])));
    node.wait_for_error_line("Follower in term 1, last index 3");
    node.stop_cleanly();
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
    node.stop_cleanly();
}

#[test]
fn a_leader_with_a_long_uncommitted_log_takes_no_snapshot_until_something_commits() {
    let folder = fresh_folder();
    let mut node = RunningNode::start_in(&folder, &[], &CLUSTER);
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
    node.stop_cleanly();
}
