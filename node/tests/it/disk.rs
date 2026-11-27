// The on-disk log: replay, an entry replacing what follows it, a damaged last record dropped

use std::path::Path;

use node::disk::{Disk, Saved};
use node::map::Pairs;
use node::wire::Command;
use raft::{Entry, Payload, Save, Snapshot};
use serde_json::json;

use crate::common::fresh_folder;

fn entry(index: u64, term: u64) -> Entry<Command> {
    Entry {
        index,
        term,
        payload: Payload::Command(Command::Write {
            key: json!(1),
            value: json!(index),
        }),
    }
}

fn save(term: u64, vote: Option<&str>) -> Save {
    Save {
        term,
        vote: vote.map(ToString::to_string),
    }
}

fn open(folder: &Path) -> (Disk, Saved) {
    Disk::open(folder).expect("the log opens")
}

fn flip_byte(folder: &Path, from_start: Option<usize>) {
    let path = folder.join("log");
    let mut bytes = std::fs::read(&path).expect("the log reads");
    let at = from_start.unwrap_or(bytes.len() - 1);
    *bytes.get_mut(at).expect("a byte of the log") ^= 0xff;
    std::fs::write(&path, bytes).expect("the log writes");
}

#[test]
fn nothing_saved_is_a_first_start() {
    let (_, saved) = open(&fresh_folder());
    assert_eq!(
        saved,
        Saved {
            term: 0,
            vote: None,
            snapshot: None,
            log: vec![]
        }
    );
}

#[test]
fn what_was_saved_is_replayed() {
    let folder = fresh_folder();
    let (mut disk, _) = open(&folder);
    disk.save(Some(&save(2, Some("n1"))), &[entry(1, 1), entry(2, 2)])
        .expect("saves");
    // Every payload kind, and an id past what a JSON double holds exactly
    let no_op = Entry {
        index: 4,
        term: 2,
        payload: Payload::NoOp,
    };
    let forwarded = Entry {
        index: 5,
        term: 2,
        payload: Payload::Forwarded {
            from: "n2".to_string(),
            id: u64::MAX,
            command: Command::Read { key: json!(1) },
        },
    };
    disk.save(None, &[entry(3, 2), no_op.clone(), forwarded.clone()])
        .expect("saves");
    drop(disk);

    let (_, saved) = open(&folder);
    assert_eq!(saved.term, 2);
    assert_eq!(saved.vote.as_deref(), Some("n1"));
    assert_eq!(
        saved.log,
        vec![entry(1, 1), entry(2, 2), entry(3, 2), no_op, forwarded]
    );
}

#[test]
fn the_last_term_and_vote_wins() {
    let folder = fresh_folder();
    let (mut disk, _) = open(&folder);
    disk.save(Some(&save(1, Some("n1"))), &[]).expect("saves");
    disk.save(Some(&save(2, None)), &[]).expect("saves");
    disk.save(Some(&save(2, Some("n2"))), &[]).expect("saves");
    drop(disk);

    let (_, saved) = open(&folder);
    assert_eq!((saved.term, saved.vote.as_deref()), (2, Some("n2")));
}

#[test]
fn an_entry_replaces_every_entry_from_its_index_on() {
    let folder = fresh_folder();
    let (mut disk, _) = open(&folder);
    disk.save(None, &[entry(1, 1), entry(2, 1), entry(3, 1)])
        .expect("saves");
    disk.save(None, &[entry(2, 2)]).expect("saves");
    drop(disk);

    let (_, saved) = open(&folder);
    assert_eq!(saved.log, vec![entry(1, 1), entry(2, 2)]);
}

#[test]
fn a_cut_last_record_is_dropped_and_the_log_goes_on_from_there() {
    let folder = fresh_folder();
    let (mut disk, _) = open(&folder);
    disk.save(None, &[entry(1, 1)]).expect("saves");
    disk.save(None, &[entry(2, 1)]).expect("saves");
    drop(disk);
    let path = folder.join("log");
    let length = std::fs::metadata(&path).expect("the log exists").len();
    let file = std::fs::OpenOptions::new()
        .write(true)
        .open(&path)
        .expect("the log opens");
    file.set_len(length - 3).expect("the log is cut");
    drop(file);

    let (mut disk, saved) = open(&folder);
    assert_eq!(saved.log, vec![entry(1, 1)]);
    disk.save(None, &[entry(2, 3)]).expect("saves");
    drop(disk);
    assert_eq!(open(&folder).1.log, vec![entry(1, 1), entry(2, 3)]);
}

#[test]
fn a_cut_term_and_vote_record_leaves_the_one_before() {
    let folder = fresh_folder();
    let (mut disk, _) = open(&folder);
    disk.save(Some(&save(1, Some("n1"))), &[]).expect("saves");
    disk.save(Some(&save(2, Some("n2"))), &[]).expect("saves");
    drop(disk);
    let path = folder.join("log");
    let mut bytes = std::fs::read(&path).expect("the log reads");
    bytes.truncate(bytes.len() - 3);
    std::fs::write(&path, bytes).expect("the log writes");

    let (_, saved) = open(&folder);
    assert_eq!((saved.term, saved.vote.as_deref()), (1, Some("n1")));
}

// DESIGN, Assumptions: a synced byte never changes. If one did, a length past the end reads as a
// cut tail wherever it is, as in etcd's decoder, and the log is cut there.
#[test]
fn a_length_past_the_end_reads_as_a_cut_tail_wherever_it_is() {
    let folder = fresh_folder();
    let (mut disk, _) = open(&folder);
    disk.save(None, &[entry(1, 1), entry(2, 1)]).expect("saves");
    drop(disk);
    let path = folder.join("log");
    let mut bytes = std::fs::read(&path).expect("the log reads");
    // The first record's length, little-endian: its top byte
    *bytes.get_mut(3).expect("a byte of the log") = 0x7f;
    std::fs::write(&path, bytes).expect("the log writes");

    assert_eq!(open(&folder).1.log, vec![]);
}

#[test]
fn a_record_that_isnt_json_is_damage() {
    let folder = fresh_folder();
    let json = b"not json";
    let mut bytes = Vec::new();
    bytes.extend_from_slice(&(json.len() as u32).to_le_bytes());
    bytes.extend_from_slice(&crc32fast::hash(json).to_le_bytes());
    bytes.extend_from_slice(json);
    std::fs::write(folder.join("log"), bytes).expect("the log writes");

    let error = Disk::open(&folder).err().expect("damage is an error");
    assert!(error.contains("isn't readable"), "got {error}");
}

#[test]
fn an_entry_that_leaves_a_gap_is_damage() {
    for (entries, index) in [(vec![entry(1, 1), entry(3, 1)], 3), (vec![entry(0, 1)], 0)] {
        let folder = fresh_folder();
        let (mut disk, _) = open(&folder);
        for entry in entries {
            disk.save(None, &[entry]).expect("saves");
        }
        drop(disk);

        let error = Disk::open(&folder).err().expect("damage is an error");
        assert!(
            error.contains(&format!("holds index {index}")),
            "got {error}"
        );
    }
}

#[test]
fn a_last_record_failing_its_checksum_is_dropped() {
    let folder = fresh_folder();
    let (mut disk, _) = open(&folder);
    disk.save(None, &[entry(1, 1)]).expect("saves");
    disk.save(None, &[entry(2, 1)]).expect("saves");
    drop(disk);
    flip_byte(&folder, None);

    assert_eq!(open(&folder).1.log, vec![entry(1, 1)]);
}

#[test]
fn a_record_failing_its_checksum_before_the_last_is_damage() {
    let folder = fresh_folder();
    let (mut disk, _) = open(&folder);
    disk.save(None, &[entry(1, 1), entry(2, 1)]).expect("saves");
    drop(disk);
    // The first record's JSON starts after its 8 bytes of length and checksum
    flip_byte(&folder, Some(8));

    let error = Disk::open(&folder).err().expect("damage is an error");
    assert!(error.contains("checksum"), "got {error}");
}

// 8. Snapshots

fn snapshot(last_index: u64, last_term: u64) -> Snapshot<Pairs> {
    Snapshot {
        last_index,
        last_term,
        data: vec![(json!(1), json!(last_index))],
    }
}

/// A log of "count" entries of term 1, then a snapshot of the first three, as if the node
/// crashed between the snapshot's rename and the log's.
fn log_then_snapshot(count: u64, snapshot: &Snapshot<Pairs>) -> Saved {
    let folder = fresh_folder();
    let (mut disk, _) = open(&folder);
    let entries: Vec<_> = (1..=count).map(|index| entry(index, 1)).collect();
    disk.save(Some(&save(1, None)), &entries).expect("saves");
    disk.replace_snapshot(snapshot).expect("replaces");
    drop(disk);
    open(&folder).1
}

#[test]
fn a_snapshot_and_the_log_after_it_are_replayed() {
    let folder = fresh_folder();
    let (mut disk, _) = open(&folder);
    disk.replace_snapshot(&snapshot(3, 2)).expect("replaces");
    disk.replace_log(&save(2, Some("n1")), &[entry(4, 2)])
        .expect("replaces");
    // Later saves go on in the new file
    disk.save(None, &[entry(5, 2)]).expect("saves");
    drop(disk);

    let (_, saved) = open(&folder);
    assert_eq!(saved.term, 2);
    assert_eq!(saved.vote.as_deref(), Some("n1"));
    assert_eq!(saved.snapshot, Some(snapshot(3, 2)));
    assert_eq!(saved.log, vec![entry(4, 2), entry(5, 2)]);
}

#[test]
fn a_log_from_before_the_snapshot_keeps_what_follows_a_matching_last_entry() {
    let saved = log_then_snapshot(5, &snapshot(3, 1));

    assert_eq!(saved.log, vec![entry(4, 1), entry(5, 1)]);
}

#[test]
fn a_log_from_before_the_snapshot_is_dropped_when_its_entry_has_another_term() {
    // Figure 13, rule 7: the entries after it belong to a log the leader's snapshot replaced
    let saved = log_then_snapshot(5, &snapshot(3, 2));

    assert_eq!(saved.log, vec![]);
}

#[test]
fn a_log_from_before_the_snapshot_that_ends_before_it_is_dropped() {
    let saved = log_then_snapshot(2, &snapshot(3, 1));

    assert_eq!(saved.log, vec![]);
}

#[test]
fn a_damaged_snapshot_is_an_error() {
    for damage in [Some(8), None] {
        let folder = fresh_folder();
        let (mut disk, _) = open(&folder);
        disk.replace_snapshot(&snapshot(3, 1)).expect("replaces");
        drop(disk);
        let path = folder.join("snapshot");
        let mut bytes = std::fs::read(&path).expect("the snapshot reads");
        match damage {
            // A flipped byte
            Some(at) => *bytes.get_mut(at).expect("a byte") ^= 0xff,
            // A cut end
            None => bytes.truncate(bytes.len() - 1),
        }
        std::fs::write(&path, bytes).expect("the snapshot writes");

        let error = Disk::open(&folder).err().expect("damage is an error");
        assert!(error.contains("snapshot"), "got {error}");
    }
}

#[test]
fn a_log_that_starts_after_the_entry_following_the_snapshot_is_damage() {
    let folder = fresh_folder();
    let (mut disk, _) = open(&folder);
    disk.replace_snapshot(&snapshot(3, 1)).expect("replaces");
    disk.replace_log(&save(1, None), &[entry(9, 1)])
        .expect("replaces");
    drop(disk);

    let error = Disk::open(&folder).err().expect("damage is an error");
    assert!(error.contains("starts at index 9"), "got {error}");
}
