// What the cluster checks after every step of every node.

use std::collections::BTreeMap;

use raft::{Index, Role};

use super::{Cluster, Packet};
use crate::common::{Core, Entry, Input, Output, Payload, Snapshot, save};

fn command_of(entry: &Entry) -> Option<u64> {
    match entry.payload {
        Payload::Command(command) | Payload::Forwarded { command, .. } => Some(command),
        Payload::NoOp => None,
    }
}

/// The commands committed through "through", in order, from what nodes reported committed.
fn state_through(chosen: &BTreeMap<Index, Entry>, through: Index) -> Vec<u64> {
    let entries: Vec<&Entry> = chosen.range(1..=through).map(|(_, entry)| entry).collect();
    assert_eq!(entries.len() as Index, through, "an index nobody committed");
    entries.into_iter().filter_map(command_of).collect()
}

impl Cluster {
    pub(super) fn step(&mut self, node: &raft::NodeId, input: Input) {
        let core = self.cores.get_mut(node).expect("a node of the cluster");
        let output = core.step(input.clone());
        let (role, term, vote) = (core.role(), core.term(), core.vote().cloned());
        let leader_known = core.leader().is_some();
        if input != Input::Tick || output != Output::default() {
            self.note(format_args!(
                "{node} {input:?}: {role:?} in term {term}, {output:?}"
            ));
        }
        let label = &self.label;

        // A node's term never falls
        let saved = self.saved.entry(node.clone()).or_insert(save(0, None));
        assert!(
            term >= saved.term,
            "{label}: {node} fell from term {} to {term}",
            saved.term
        );

        // Nothing changes that the step didn't ask to save
        if let Some(save) = &output.save {
            *saved = save.clone();
        }
        assert_eq!(
            (saved.term, &saved.vote),
            (term, &vote),
            "{label}: {node} has a term or vote it didn't save"
        );

        // One vote per term
        if let Some(vote) = &vote {
            let first = self
                .ballots
                .entry((node.clone(), term))
                .or_insert_with(|| vote.clone());
            assert_eq!(first, vote, "{label}: {node} voted twice in term {term}");
        }

        // One leader per term, over the whole run
        if role == Role::Leader {
            let first = self.elected.entry(term).or_insert_with(|| node.clone());
            assert_eq!(first, node, "{label}: two leaders in term {term}");
        }

        // An installed snapshot is what was committed through its index, it moves the node's
        // commit point, and replaces the saved snapshot and what it covers of the saved log
        let saved_log = self.saved_logs.entry(node.clone()).or_default();
        if let Some(install) = &output.install {
            let seen = self.commit_seen.entry(node.clone()).or_default();
            assert!(
                install.last_index > *seen,
                "{label}: {node} installed a snapshot through {} after committing {seen}",
                install.last_index
            );
            assert_eq!(
                install.data,
                state_through(&self.chosen, install.last_index),
                "{label}: {node} installed a snapshot that isn't what was committed through {}",
                install.last_index
            );
            assert_eq!(
                self.chosen
                    .get(&install.last_index)
                    .map(|chosen| chosen.term),
                Some(install.last_term),
                "{label}: {node} installed a snapshot with the wrong last term"
            );
            if self.stormy {
                self.seen
                    .insert("a snapshot was installed while faults ran");
            }
            *seen = install.last_index;
            self.applied.insert(node.clone(), install.data.clone());
            let saved_base = self
                .saved_snapshots
                .get(node)
                .map_or(0, |snapshot| snapshot.last_index);
            let covered = (install.last_index - saved_base) as usize;
            if saved_log
                .get(covered.wrapping_sub(1))
                .is_some_and(|entry| entry.term == install.last_term)
            {
                saved_log.drain(..covered);
            } else {
                saved_log.clear();
            }
            self.saved_snapshots.insert(node.clone(), install.clone());
        }

        // The log holds what the steps asked to save, an entry replaces all from its index on
        let saved_base = self
            .saved_snapshots
            .get(node)
            .map_or(0, |snapshot| snapshot.last_index);
        if let Some(first) = output.entries.first() {
            let kept = (first.index - 1 - saved_base) as usize;

            // A leader only appends
            if role == Role::Leader {
                assert_eq!(kept, saved_log.len(), "{label}: {node} rewrote its log");
            }

            if let (Some(before), Some(cut)) =
                (saved_log.get(kept.wrapping_sub(1)), saved_log.get(kept))
                && self.stormy
                && before.term == cut.term
            {
                self.seen
                    .insert("a log was cut back partway through a term");
            }
            saved_log.truncate(kept);
        }
        saved_log.extend(output.entries.iter().cloned());
        let log = self.cores.get(node).expect("a node of the cluster").log();
        assert_eq!(saved_log, log, "{label}: {node} has a log it didn't save");

        // Logs that share an entry agree on everything before it, over what both still hold
        if !output.entries.is_empty() {
            let base_of = |core: &Core| core.snapshot().map_or(0, |snapshot| snapshot.last_index);
            let our_base = base_of(self.cores.get(node).expect("a node of the cluster"));
            for (other, core) in &self.cores {
                let start = our_base.max(base_of(core));
                let (Some(ours), Some(theirs)) = (
                    log.get((start - our_base) as usize..),
                    core.log().get((start - base_of(core)) as usize..),
                ) else {
                    continue;
                };
                let shared = ours
                    .iter()
                    .zip(theirs)
                    .rposition(|(ours, theirs)| ours.term == theirs.term);
                if let Some(last) = shared {
                    assert_eq!(
                        ours.get(..=last),
                        theirs.get(..=last),
                        "{label}: {node} and {other} share an entry but differ before it"
                    );
                }
            }
        }

        // A proposal is placed when the node leads, forwarded when it follows a known leader, and
        // dropped otherwise
        if matches!(input, Input::Propose(_)) {
            assert_eq!(
                output.proposed.is_some(),
                role == Role::Leader,
                "{label}: {node} placed a proposal, or refused one, wrongly"
            );
            assert_eq!(
                output.forwarded.is_some(),
                role != Role::Leader && leader_known,
                "{label}: {node} forwarded a proposal, or kept one, wrongly"
            );
        }

        // What a node commits continues without a gap from where it was, equals what any node
        // committed at that index, and stays in its log
        let seen = self.commit_seen.entry(node.clone()).or_default();
        let applied = self.applied.entry(node.clone()).or_default();
        for entry in &output.committed {
            assert_eq!(
                entry.index,
                *seen + 1,
                "{label}: {node} committed index {} after {seen}",
                entry.index
            );
            *seen = entry.index;
            applied.extend(command_of(entry));
            let first = self
                .chosen
                .entry(entry.index)
                .or_insert_with(|| entry.clone());
            assert_eq!(
                first, entry,
                "{label}: {node} committed a different entry at index {}",
                entry.index
            );
            // A command is committed at one index only, a forward appended twice would break it
            if let Payload::Command(command) | Payload::Forwarded { command, .. } = &entry.payload {
                let index = *self.command_index.entry(*command).or_insert(entry.index);
                assert_eq!(
                    index, entry.index,
                    "{label}: command {command} committed at indexes {index} and {}",
                    entry.index
                );
            }
            if matches!(entry.payload, Payload::Forwarded { .. }) {
                self.seen.insert("a forwarded command was committed");
            }
        }
        let commit_index = self
            .cores
            .get(node)
            .expect("a node of the cluster")
            .commit_index();
        assert_eq!(
            commit_index, *seen,
            "{label}: {node}'s commit index isn't what it reported committed or installed"
        );
        for entry in log.iter().take_while(|entry| entry.index <= commit_index) {
            assert_eq!(
                self.chosen.get(&entry.index),
                Some(entry),
                "{label}: {node} changed an entry it committed"
            );
        }
        if self.stormy && !output.committed.is_empty() {
            self.seen.insert("something was committed while faults ran");
        }

        // A read is answered once, from a state holding all that was committed before it began
        for read_id in &output.reads_ready {
            let floor = self
                .reads
                .remove(&(node.clone(), *read_id))
                .unwrap_or_else(|| {
                    panic!("{label}: {node} answered read {read_id} twice, or never took it")
                });
            assert!(
                commit_index >= floor,
                "{label}: {node} answered read {read_id} at commit index {commit_index}, after {floor} was committed before it began"
            );
            if self.stormy {
                self.seen.insert(if role == Role::Leader {
                    "a leader answered a read while faults ran"
                } else {
                    "a follower answered a read while faults ran"
                });
            }
        }
        for read_id in &output.reads_refused {
            assert!(
                self.reads.remove(&(node.clone(), *read_id)).is_some(),
                "{label}: {node} refused read {read_id} twice, or never took it"
            );
            assert!(
                !self.final_reads.contains(read_id),
                "{label}: {node} refused read {read_id}, started once faults stopped"
            );
            self.seen.insert("a read was refused");
        }

        for (to, message) in output.send {
            // One draw: lost, duplicated, delayed long, or on time
            let fate = if self.stormy {
                self.rng.rand_range(0..1000)
            } else {
                999
            };
            let hop = self.rng.rand_range(1..4);
            let delays = match fate {
                0..50 => vec![],
                50..80 => vec![hop, self.rng.rand_range(1..4)],
                80..110 => vec![self.rng.rand_range(10..50)],
                _ => vec![hop],
            };
            for delay in delays {
                let arrival = self.tick + u64::from(delay);
                self.arrivals.entry(arrival).or_default().push(Packet {
                    from: node.clone(),
                    to: to.clone(),
                    message: message.clone(),
                });
            }
        }

        // 7. A node snapshots once its log is long enough and it applied something new
        let core = self.cores.get(node).expect("a node of the cluster");
        let base = core.snapshot().map_or(0, |snapshot| snapshot.last_index);
        let commit_index = core.commit_index();
        // N = 10
        if core.log().len() > 10 && commit_index > base {
            let last_term = self
                .chosen
                .get(&commit_index)
                .expect("a committed entry")
                .term;
            let data = self.applied.get(node).cloned().unwrap_or_default();
            let label = &self.label;
            assert_eq!(
                data,
                state_through(&self.chosen, commit_index),
                "{label}: {node} would snapshot a state that isn't what was committed"
            );
            let snapshot = Snapshot {
                last_index: commit_index,
                last_term,
                data,
            };
            self.note(format_args!(
                "{node} snapshots through index {commit_index}"
            ));

            // The node's disk takes the snapshot, then the log after it
            self.saved_snapshots.insert(node.clone(), snapshot.clone());
            let saved_log = self.saved_logs.entry(node.clone()).or_default();
            saved_log.drain(..(commit_index - base) as usize);
            let core = self.cores.get_mut(node).expect("a node of the cluster");
            core.step(Input::Compacted(snapshot));
            assert_eq!(
                saved_log,
                core.log(),
                "{}: {node} has a log it didn't save after snapshotting",
                self.label
            );
            self.seen.insert("a node took a snapshot");
        }
    }
}
