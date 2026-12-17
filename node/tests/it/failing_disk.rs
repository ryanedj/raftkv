// A file that fails on purpose: the node exits without sending what depended on the save.
// Built with "--features failpoints", which turns on the disk's fail points (fail-rs).

use serde_json::json;

use crate::common::{RunningNode, fresh_folder, init};

fn start_failing(failpoints: &str) -> RunningNode {
    let mut node = RunningNode::spawn(Some(&fresh_folder()), &fresh_folder(), Some(failpoints));
    node.send(init(1, &["n0", "n1", "n2"]));
    let answer = node.receive();
    assert_eq!(answer.pointer("/body/type"), Some(&json!("init_ok")));
    node
}

#[test]
fn a_failed_append_of_a_vote_exits_without_the_vote_reply() {
    let mut node = start_failing("disk-append=return");
    node.send(json!({"src": "n1", "dest": "n0", "body": {
        "type": "request_vote", "term": 1, "candidate": "n1", "last_index": 0, "last_term": 0,
    }}));

    let (status, errors, sent) = node.wait_for_exit_and_sent();
    assert_eq!(status.code(), Some(1));
    assert!(
        errors.iter().any(|line| line.contains("disk-append")),
        "got {errors:?}"
    );
    assert!(sent.is_empty(), "sent {sent:?}");
}

#[test]
fn a_failed_rename_of_an_installed_snapshot_exits_without_the_append_reply() {
    let mut node = start_failing("disk-rename=return");
    node.send(json!({"src": "n1", "dest": "n0", "body": {
        "type": "install_snapshot", "term": 1, "leader": "n1", "round": 0,
        "snapshot": {"last_index": 3, "last_term": 1, "data": [[1, 2]]},
    }}));

    let (status, errors, sent) = node.wait_for_exit_and_sent();
    assert_eq!(status.code(), Some(1));
    assert!(
        errors.iter().any(|line| line.contains("disk-rename")),
        "got {errors:?}"
    );
    assert!(sent.is_empty(), "sent {sent:?}");
}

#[test]
fn a_failed_sync_of_an_entry_exits_without_the_append_reply() {
    let mut node = start_failing("disk-sync=return");
    node.send(json!({"src": "n1", "dest": "n0", "body": {
        "type": "append_entries", "term": 1, "leader": "n1", "previous_index": 0,
        "previous_term": 0, "leader_commit": 0, "round": 0,
        "entries": [{"index": 1, "term": 1, "payload": "no_op"}],
    }}));

    let (status, errors, sent) = node.wait_for_exit_and_sent();
    assert_eq!(status.code(), Some(1));
    assert!(
        errors.iter().any(|line| line.contains("disk-sync")),
        "got {errors:?}"
    );
    assert!(sent.is_empty(), "sent {sent:?}");
}
