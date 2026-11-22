//! The on-disk log: one append-only file of checksummed records.
//!
//! A record is the length of its JSON as a little-endian "u32", the CRC-32 of the JSON as a
//! little-endian "u32", then the JSON.

use std::fs::{File, OpenOptions};
use std::io::{self, Read, Write};
use std::path::Path;

use raft::{Entry, Save, Term};
use serde::{Deserialize, Serialize};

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
    pub log: Vec<Entry<Command>>,
}

pub struct Disk {
    file: File,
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
            let mut options = OpenOptions::new();
            options.read(true);
            #[cfg(windows)]
            {
                use std::os::windows::fs::OpenOptionsExt;
                // Windows opens a folder only with backup semantics, and syncs it with write access
                options.write(true).custom_flags(0x0200_0000);
            }
            options
                .open(directory)
                .and_then(|handle| handle.sync_all())
                .map_err(|error| fail("can't sync", error))?;
        }

        let mut bytes = Vec::new();
        file.read_to_end(&mut bytes)
            .map_err(|error| fail("can't read the log in", error))?;
        let (saved, valid) = replay(&bytes)?;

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
        Ok((Disk { file }, saved))
    }

    /// Appends the term and vote if changed, then the entries, and syncs once.
    pub fn save(&mut self, save: Option<&Save>, entries: &[Entry<Command>]) -> io::Result<()> {
        let mut bytes = Vec::new();
        let records = save
            .map(|save| Record::TermAndVote(save.clone()))
            .into_iter()
            .chain(entries.iter().cloned().map(Record::Entry));
        for record in records {
            let json = serde_json::to_vec(&record)?;
            let length = u32::try_from(json.len()).map_err(io::Error::other)?;
            bytes.extend_from_slice(&length.to_le_bytes());
            bytes.extend_from_slice(&crc32fast::hash(&json).to_le_bytes());
            bytes.extend_from_slice(&json);
        }
        fail::fail_point!("disk-append", |_| Err(io::Error::other(
            "injected: disk-append"
        )));
        self.file.write_all(&bytes)?;
        fail::fail_point!("disk-sync", |_| Err(io::Error::other(
            "injected: disk-sync"
        )));
        self.file.sync_data()
    }
}

/// The saved state, and how many bytes of "bytes" it came from.
fn replay(bytes: &[u8]) -> Result<(Saved, usize), String> {
    let mut saved = Saved {
        term: 0,
        vote: None,
        log: Vec::new(),
    };
    let mut rest = bytes;
    let mut valid = 0;
    while !rest.is_empty() {
        // A record that is cut short, or whose checksum fails at the very end is dropped.
        let Some((length, after)) = rest.split_first_chunk::<4>() else {
            break;
        };
        let Some((checksum, after)) = after.split_first_chunk::<4>() else {
            break;
        };
        let Some((json, after)) = after.split_at_checked(u32::from_le_bytes(*length) as usize)
        else {
            break;
        };
        if crc32fast::hash(json) != u32::from_le_bytes(*checksum) {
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
                let kept = usize::try_from(entry.index.saturating_sub(1)).unwrap_or(usize::MAX);
                if entry.index == 0 || kept > saved.log.len() {
                    return Err(format!(
                        "the record at byte {valid} holds index {}, after {} entries",
                        entry.index,
                        saved.log.len()
                    ));
                }
                saved.log.truncate(kept);
                saved.log.push(entry);
            }
        }
        valid = bytes.len() - after.len();
        rest = after;
    }
    Ok((saved, valid))
}
