// The on-disk log: replay, an entry replacing what follows it, a damaged last record dropped

use std::path::Path;

use node::disk::{Disk, Saved};
use node::wire::Command;
use raft::{Entry, Payload, Save};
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
