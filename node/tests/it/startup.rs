// Protocol 1's exits

use std::time::Duration;

use node::disk::Disk;
use node::wire::Command;
use raft::{Entry, Payload};
use serde_json::json;

use crate::common::{RunningNode, client_request, flip_byte, fresh_folder, init};

#[test]
fn saved_state_that_reads_back_whole_is_the_state_of_the_next_start() {
    let folder = fresh_folder();
    let mut node = RunningNode::start_in(&folder, &[], &["n0"]);
    assert!(node.wait_for_leader().starts_with("Leader in term 1"));
    let written = node.request(2, json!({"type": "write", "key": 1, "value": 3}));
    assert_eq!(written["type"], "write_ok");
    node.stop_cleanly();

    let mut node = RunningNode::start_in(&folder, &[], &["n0"]);
    // The saved term 1 carries on
    assert!(node.wait_for_leader().starts_with("Leader in term 2"));
    let read = node.request(2, json!({"type": "read", "key": 1}));
    assert_eq!(read["type"], "read_ok");
    assert_eq!(read["value"], 3);
}

#[test]
fn saved_state_that_is_damaged_exits_without_init_ok() {
    let folder = fresh_folder();
    let (mut disk, _) = Disk::open(&folder).expect("the log opens");
    let entries: Vec<Entry<Command>> = (1..=2)
        .map(|index| Entry {
            index,
            term: 1,
            payload: Payload::NoOp,
        })
        .collect();
    disk.save(None, &entries).expect("saves");
    drop(disk);
    // Inside the first record's JSON
    flip_byte(&folder, Some(8));

    let mut node = RunningNode::spawn(Some(&folder), &fresh_folder(), None);
    node.send(init(1, &["n0"]));
    let (status, errors, sent) = node.wait_for_exit_and_sent();
    assert_eq!(status.code(), Some(1));
    assert!(
        errors.iter().any(|line| line.contains("checksum")),
        "got {errors:?}"
    );
    assert!(sent.is_empty(), "sent {sent:?}");
}

#[test]
fn without_a_folder_each_start_makes_its_own_and_reloads_nothing() {
    let working = fresh_folder();
    let mut nodes = Vec::new();
    for _ in 0..2 {
        let mut node = RunningNode::spawn(None, &working, None);
        node.send(init(1, &["n0"]));
        assert_eq!(node.receive()["body"]["type"], "init_ok");
        nodes.push(node);
    }
    for node in &nodes {
        assert!(node.wait_for_leader().starts_with("Leader in term 1"));
    }
    let folders = std::fs::read_dir(&working)
        .expect("the working folder reads")
        .filter_map(Result::ok)
        .filter(|entry| {
            entry
                .file_name()
                .to_string_lossy()
                .starts_with("raftkv-n0-")
        })
        .count();
    assert_eq!(folders, 2);
}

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
        "leader_commit": 0, "round": 0,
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

// 8. Snapshots, and protocol 1, step 4: the map is rebuilt from the snapshot
#[test]
fn a_restart_after_a_snapshot_rebuilds_the_map_from_it() {
    let folder = fresh_folder();
    let mut node = RunningNode::start_in(&folder, &[], &["n0"]);
    node.wait_for_leader();
    // More entries than a snapshot's threshold, all at once
    for key in 1..=105 {
        node.send(client_request(
            key + 1,
            json!({"type": "write", "key": key, "value": key * 2}),
        ));
    }
    for _ in 1..=105 {
        assert_eq!(node.receive()["body"]["type"], "write_ok");
    }
    node.wait_for_error_line("took a snapshot");
    node.stop_cleanly();
    assert!(folder.join("snapshot").exists());

    let mut node = RunningNode::start_in(&folder, &[], &["n0"]);
    node.wait_for_leader();
    let first = node.request(2, json!({"type": "read", "key": 1}));
    let last = node.request(3, json!({"type": "read", "key": 105}));
    assert_eq!(
        (first["value"].as_u64(), last["value"].as_u64()),
        (Some(2), Some(210))
    );
}

#[test]
fn an_argument_it_doesnt_know_exits_before_stdin_is_read() {
    // A typo that would otherwise be taken for the folder
    let node = RunningNode::spawn_with(
        &["--read-idnex"],
        Some(&fresh_folder()),
        &fresh_folder(),
        None,
    );

    let (status, errors, sent) = node.wait_for_exit_and_sent();

    assert_eq!(status.code(), Some(1));
    assert!(
        errors
            .iter()
            .any(|line| line.contains("unexpected argument")),
        "got {errors:?}"
    );
    assert!(sent.is_empty(), "sent {sent:?}");
}

#[test]
fn a_second_folder_exits_before_stdin_is_read() {
    let node = RunningNode::spawn_with(&["a-folder"], Some(&fresh_folder()), &fresh_folder(), None);

    let (status, errors, sent) = node.wait_for_exit_and_sent();

    assert_eq!(status.code(), Some(1));
    assert!(
        errors
            .iter()
            .any(|line| line.contains("unexpected argument")),
        "got {errors:?}"
    );
    assert!(sent.is_empty(), "sent {sent:?}");
}

#[test]
fn the_switch_and_the_folder_come_in_either_order() {
    let folder = fresh_folder();
    let folder_argument = folder.to_str().expect("a folder name in UTF-8");
    let mut node = RunningNode::spawn_with(
        &[folder_argument, "--read-index"],
        None,
        &fresh_folder(),
        None,
    );
    node.send(init(1, &["n0"]));
    assert_eq!(node.receive()["body"]["type"], "init_ok");
    assert_eq!(
        node.wait_for_error_line("Reads go through"),
        "Reads go through a read index"
    );
    node.wait_for_leader();
    let written = node.request(2, json!({"type": "write", "key": 1, "value": 3}));
    assert_eq!(written["type"], "write_ok");
    node.stop_cleanly();

    // The folder was the one given: the no-op and the write are in it
    let (_, saved) = Disk::open(&folder).expect("the log opens");
    assert_eq!(saved.log.len(), 2);
}
