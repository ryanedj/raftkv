// Protocol 1's exits, without the disk (L5)

use std::time::Duration;

use serde_json::json;

use crate::common::{RunningNode, client_request, init};

#[test]
fn a_first_start_answers_init_ok() {
    let mut node = RunningNode::start();
    node.send(init(1, &["n0"]));
    let answer = node.receive();
    assert_eq!(
        answer,
        json!({"src": "n0", "dest": "c0", "body": {"type": "init_ok", "in_reply_to": 1}})
    );
    let (status, rest) = node.stop();
    assert!(status.success());
    assert!(rest.is_empty(), "unexpected lines: {rest:?}");
}

#[test]
fn a_message_before_init_is_dropped() {
    let mut node = RunningNode::start();
    node.send(client_request(1, json!({"type": "read", "key": 1})));
    // Handled before init: a timing assumption
    std::thread::sleep(Duration::from_millis(200));
    node.send(init(2, &["n0"]));
    let answer = node.receive();
    assert_eq!(answer["body"]["type"], "init_ok");
    assert_eq!(answer["body"]["in_reply_to"], 2);

    node.wait_for_leader();
    let read = node.request(3, json!({"type": "read", "key": 1}));
    assert_eq!(read["code"], 20);
    let (status, rest) = node.stop();
    assert!(status.success());
    assert!(rest.is_empty(), "unexpected lines: {rest:?}");
}

#[test]
fn a_line_that_isnt_json_exits_with_stdin_open() {
    let mut node = RunningNode::start_initialized();
    node.send_line("not json");
    let (status, errors) = node.wait_for_exit();
    assert_eq!(status.code(), Some(1));
    // main's line
    let last = errors.last().expect("a reason on stderr");
    assert!(last.contains("line 1 column"), "got {errors:?}");
    assert!(!last.starts_with('['), "got {errors:?}");
}

#[test]
fn a_line_that_isnt_utf8_exits_with_stdin_open() {
    let mut node = RunningNode::start_initialized();
    node.send_line(b"{\"key\": \"\xff\"}");
    let (status, errors) = node.wait_for_exit();
    assert_eq!(status.code(), Some(1));
    let last = errors.last().expect("a reason on stderr");
    assert!(last.contains("UTF-8"), "got {errors:?}");
}

#[test]
fn a_message_from_a_peer_that_isnt_rafts_exits_with_stdin_open() {
    let mut node = RunningNode::start_in_cluster(&["n0", "n1", "n2"]);
    node.send(json!({"src": "n1", "dest": "n0", "body": {"type": "nonsense"}}));
    let (status, errors) = node.wait_for_exit();
    assert_eq!(status.code(), Some(1));
    assert!(
        errors.iter().any(|line| line.contains("isn't Raft's")),
        "got {errors:?}"
    );
}

#[test]
fn an_entry_with_a_malformed_command_exits_with_stdin_open() {
    let mut node = RunningNode::start_in_cluster(&["n0", "n1", "n2"]);
    node.send(json!({"src": "n1", "dest": "n0", "body": {
        "type": "append_entries", "term": 1, "leader": "n1", "previous_index": 0, "previous_term": 0,
        "entries": [{"index": 1, "term": 1, "payload": {"command": {"type": "nonsense"}}}],
    }}));
    let (status, errors) = node.wait_for_exit();
    assert_eq!(status.code(), Some(1));
    assert!(
        errors.iter().any(|line| line.contains("isn't Raft's")),
        "got {errors:?}"
    );
}

#[test]
fn closing_stdin_answers_a_request_refused_before_it() {
    let mut node = RunningNode::start_initialized();
    node.send(client_request(
        2,
        json!({"type": "write", "key": 1, "value": 3}),
    ));
    let (status, rest) = node.stop();
    assert!(status.success());
    assert_eq!(rest.len(), 1, "one answer, got {rest:?}");
    assert_eq!(rest[0]["body"]["in_reply_to"], 2);
    assert_eq!(rest[0]["body"]["code"], 11);
}

#[test]
fn closing_stdin_answers_13_to_a_request_still_waiting_for_its_commit() {
    let mut node = RunningNode::start_in_cluster(&["n0", "n1", "n2"]);
    node.elect_among_three();
    node.send(client_request(
        2,
        json!({"type": "write", "key": 1, "value": 3}),
    ));
    // Nobody acknowledged it
    let (status, rest) = node.stop();
    assert!(status.success());
    let answer = rest
        .iter()
        .find(|line| line["body"]["in_reply_to"] == 2)
        .expect("an answer to the request");
    assert_eq!(answer["body"]["code"], 13);
}
