// Raft's exchanges with peers, through the binary.

use serde_json::{Value, json};

use crate::common::{CLUSTER, RunningNode, from_peer};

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
        json!({"type": "append_entries", "term": 1, "leader": "n0", "previous_index": 0, "previous_term": 0, "leader_commit": 0, "round": 1, "entries": [
            {"index": 1, "term": 1, "payload": "no_op"},
        ]})
    );

    node.stop_cleanly();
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
    node.stop_cleanly();
}

#[test]
fn a_heartbeat_from_a_peer_gets_its_reply() {
    let mut node = RunningNode::start_in_cluster(&CLUSTER);

    node.send(from_peer(
        "n1",
        json!({"type": "append_entries", "term": 1, "leader": "n1", "previous_index": 0, "previous_term": 0, "leader_commit": 0, "round": 5, "entries": []}),
    ));

    // The reply echoes the request's round
    assert_eq!(
        node.receive(),
        json!({"src": "n0", "dest": "n1", "body": {"type": "append_reply", "term": 1, "round": 5, "outcome": {"accepted": {"match_index": 0}}}})
    );
    node.stop_cleanly();
}

#[test]
fn an_entry_with_a_command_from_a_peer_is_acknowledged() {
    let mut node = RunningNode::start_in_cluster(&CLUSTER);

    node.send(from_peer(
        "n1",
        json!({"type": "append_entries", "term": 1, "leader": "n1", "previous_index": 0, "previous_term": 0, "leader_commit": 0, "round": 0, "entries": [
            {"index": 1, "term": 1, "payload": {"command": {"type": "cas", "key": 1, "from": 3, "to": 4}}},
        ]}),
    ));

    assert_eq!(
        node.receive(),
        json!({"src": "n0", "dest": "n1", "body": {"type": "append_reply", "term": 1, "round": 0, "outcome": {"accepted": {"match_index": 1}}}})
    );
    node.stop_cleanly();
}
