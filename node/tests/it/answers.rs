// A node's answers to its clients, through the binary.

use serde_json::{Value, json};

use crate::common::{CLUSTER, RunningNode, ack_from_n1, append_from_n1, client_request, from_peer};

#[test]
fn a_node_that_knows_no_leader_refuses_with_11() {
    let mut node = RunningNode::start_in_cluster(&CLUSTER);

    let refusal = node.request(2, json!({"type": "read", "key": 1}));

    assert_eq!(refusal["code"], 11);
    assert_eq!(refusal["text"], "no leader known");
    node.stop_cleanly();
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
    node.stop_cleanly();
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
    node.stop_cleanly();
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
    node.stop_cleanly();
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
    node.stop_cleanly();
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
    node.stop_cleanly();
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
