//! The on-disk log and snapshot.
//!
//! The log is one append-only file of checksummed records. A record is the length of its JSON as
//! a little-endian "u32", the CRC-32 of the JSON as a little-endian "u32", then the JSON. The
//! snapshot is a file of its own holding one such record.

use std::fs::{File, OpenOptions};
use std::io::{self, Read, Write};
use std::path::{Path, PathBuf};

use raft::{Entry, Index, Save, Snapshot, Term};
use serde::{Deserialize, Serialize};

use crate::map::Pairs;
use crate::wire::Command;

#[derive(Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
enum Record {
    TermAndVote(Save),
    Entry(Entry<Command>),
}

/// What a replay found.
#[derive(Debug, PartialEq, Eq)]
pub struct Saved {
    pub term: Term,
    pub vote: Option<String>,
    pub snapshot: Option<Snapshot<Pairs>>,
    /// The entries after the snapshot.
    pub log: Vec<Entry<Command>>,
}

pub struct Disk {
    folder: PathBuf,
    file: File,
}

/// A record's bytes: its length, its checksum, its JSON.
fn encode(record: &impl Serialize) -> io::Result<Vec<u8>> {
    let json = serde_json::to_vec(record)?;
    let length = u32::try_from(json.len()).map_err(io::Error::other)?;
    let mut bytes = Vec::with_capacity(json.len() + 8);
    bytes.extend_from_slice(&length.to_le_bytes());
    bytes.extend_from_slice(&crc32fast::hash(&json).to_le_bytes());
    bytes.extend_from_slice(&json);
    Ok(bytes)
}

/// The bytes of the term and vote when given, then of the entries.
fn encode_records(save: Option<&Save>, entries: &[Entry<Command>]) -> io::Result<Vec<u8>> {
    let mut bytes = Vec::new();
    let records = save
        .map(|save| Record::TermAndVote(save.clone()))
        .into_iter()
        .chain(entries.iter().cloned().map(Record::Entry));
    for record in records {
        bytes.extend_from_slice(&encode(&record)?);
    }
    Ok(bytes)
}

/// The first record of "bytes": its JSON, its checksum, and what follows it. None when it is cut
/// short.
fn split_record(bytes: &[u8]) -> Option<(&[u8], u32, &[u8])> {
    let (length, after) = bytes.split_first_chunk::<4>()?;
    let (checksum, after) = after.split_first_chunk::<4>()?;
    let (json, after) = after.split_at_checked(u32::from_le_bytes(*length) as usize)?;
    Some((json, u32::from_le_bytes(*checksum), after))
}

/// Makes a file's name, or a folder's contents, reach the disk.
fn sync_folder(directory: &Path) -> io::Result<()> {
    let mut options = OpenOptions::new();
    options.read(true);
    #[cfg(windows)]
    {
        use std::os::windows::fs::OpenOptionsExt;
        // Windows opens a folder only with backup semantics, and syncs it with write access
        options.write(true).custom_flags(0x0200_0000);
    }
    options.open(directory).and_then(|handle| handle.sync_all())
}

/// Writes "bytes" to a temporary file, syncs it, renames it over "name" and syncs the folder.
fn replace_file(folder: &Path, name: &str, bytes: &[u8]) -> io::Result<()> {
    let temporary = folder.join(format!("{name}.tmp"));
    let mut file = File::create(&temporary)?;
    file.write_all(bytes)?;
    file.sync_data()?;
    fail::fail_point!("disk-rename", |_| Err(io::Error::other(
        "injected: disk-rename"
    )));
    std::fs::rename(&temporary, folder.join(name))?;
    sync_folder(folder)
}

impl Disk {
    /// Opens the log in "folder", creating both when missing, and replays it.
    pub fn open(folder: &Path) -> Result<(Disk, Saved), String> {
        let fail = |what: &str, error: io::Error| format!("{what} {}: {error}", folder.display());
        std::fs::create_dir_all(folder).map_err(|error| fail("can't create", error))?;
        let mut file = OpenOptions::new()
            .read(true)
            .append(true)
            .create(true)
            .open(folder.join("log"))
            .map_err(|error| fail("can't open the log in", error))?;

        // A new file's name must reach the disk too
        let parent = folder.join("..");
        for directory in [folder, parent.as_path()] {
            sync_folder(directory).map_err(|error| fail("can't sync", error))?;
        }

        let snapshot = match std::fs::read(folder.join("snapshot")) {
            Ok(bytes) => {
                let snapshot = split_record(&bytes)
                    .filter(|(json, checksum, after)| {
                        after.is_empty() && crc32fast::hash(json) == *checksum
                    })
                    .and_then(|(json, _, _)| serde_json::from_slice(json).ok())
                    .ok_or_else(|| format!("the snapshot in {} is damaged", folder.display()))?;
                Some(snapshot)
            }
            Err(error) if error.kind() == io::ErrorKind::NotFound => None,
            Err(error) => return Err(fail("can't read the snapshot in", error)),
        };

        let mut bytes = Vec::new();
        file.read_to_end(&mut bytes)
            .map_err(|error| fail("can't read the log in", error))?;
        let (saved, valid) = replay(&bytes, snapshot)?;

        // A dropped last record is cut off, so later appends don't follow it
        if valid < bytes.len() {
            // Not the append handle, Windows lets it write at the end only
            let cutter = OpenOptions::new()
                .write(true)
                .open(folder.join("log"))
                .map_err(|error| fail("can't open the log to cut it in", error))?;
            cutter
                .set_len(valid as u64)
                .and_then(|()| cutter.sync_all())
                .map_err(|error| fail("can't cut the log in", error))?;
        }
        let disk = Disk {
            folder: folder.to_path_buf(),
            file,
        };
        Ok((disk, saved))
    }

    /// Appends the term and vote if changed, then the entries, and syncs once.
    pub fn save(&mut self, save: Option<&Save>, entries: &[Entry<Command>]) -> io::Result<()> {
        let bytes = encode_records(save, entries)?;
        fail::fail_point!("disk-append", |_| Err(io::Error::other(
            "injected: disk-append"
        )));
        self.file.write_all(&bytes)?;
        fail::fail_point!("disk-sync", |_| Err(io::Error::other(
            "injected: disk-sync"
        )));
        self.file.sync_data()
    }

    /// 8, step 2. Replaces the snapshot file: a temporary file, synced, renamed over the old one.
    pub fn replace_snapshot(&mut self, snapshot: &Snapshot<Pairs>) -> io::Result<()> {
        replace_file(&self.folder, "snapshot", &encode(snapshot)?)
    }

    /// 8, step 2. Starts the log again with the term and vote and the entries after the snapshot,
    /// the same way.
    pub fn replace_log(&mut self, save: &Save, entries: &[Entry<Command>]) -> io::Result<()> {
        replace_file(&self.folder, "log", &encode_records(Some(save), entries)?)?;
        self.file = OpenOptions::new()
            .append(true)
            .open(self.folder.join("log"))?;
        Ok(())
    }
}

/// The saved state, and how many bytes of "bytes" it came from.
fn replay(bytes: &[u8], snapshot: Option<Snapshot<Pairs>>) -> Result<(Saved, usize), String> {
    let mut saved = Saved {
        term: 0,
        vote: None,
        snapshot,
        log: Vec::new(),
    };
    // The index of the first entry the log file holds
    let mut first: Option<Index> = None;
    let mut rest = bytes;
    let mut valid = 0;
    while !rest.is_empty() {
        // A record that is cut short, or whose checksum fails at the very end is dropped.
        let Some((json, checksum, after)) = split_record(rest) else {
            break;
        };
        if crc32fast::hash(json) != checksum {
            if after.is_empty() {
                break;
            }
            return Err(format!("a record at byte {valid} fails its checksum"));
        }
        let record: Record = serde_json::from_slice(json)
            .map_err(|error| format!("a record at byte {valid} isn't readable: {error}"))?;
        match record {
            Record::TermAndVote(save) => {
                saved.term = save.term;
                saved.vote = save.vote;
            }
            Record::Entry(entry) => {
                // An entry replaces every entry from its index on
                let start = *first.get_or_insert(entry.index);
                let kept = entry
                    .index
                    .checked_sub(start)
                    .and_then(|kept| usize::try_from(kept).ok())
                    .filter(|kept| entry.index != 0 && *kept <= saved.log.len());
                let Some(kept) = kept else {
                    return Err(format!(
                        "the record at byte {valid} holds index {}, after {} entries",
                        entry.index,
                        saved.log.len()
                    ));
                };
                saved.log.truncate(kept);
                saved.log.push(entry);
            }
        }
        valid = bytes.len() - after.len();
        rest = after;
    }

    // The entries the snapshot covers are skipped. A log from before it keeps what follows only
    // if it holds the snapshot's last entry with the same term (Figure 13, rules 6 and 7), which
    // matters when a crash came between the snapshot's rename and the log's
    let (base, base_term) = saved
        .snapshot
        .as_ref()
        .map_or((0, 0), |snapshot| (snapshot.last_index, snapshot.last_term));
    match first {
        Some(first) if first <= base => {
            let position = usize::try_from(base - first).unwrap_or(usize::MAX);
            if saved
                .log
                .get(position)
                .is_some_and(|entry| entry.term == base_term)
            {
                saved.log.drain(..=position);
            } else {
                saved.log.clear();
            }
        }
        Some(first) if first > base + 1 => {
            return Err(format!(
                "the log starts at index {first}, after a snapshot through {base}"
            ));
        }
        _ => {}
    }
    Ok((saved, valid))
}
