// Whole clusters in one process, with faults drawn from a seed and checks after every step.
//
// A failing seed replays with its trace:
//   RAFT_SIM_SEED=7 cargo test -p raft sweep -- --nocapture

use std::collections::{BTreeMap, BTreeSet};
use std::fmt::Arguments;

use oorandom::Rand32;
use raft::{Index, NodeId, Role, Save, Term};

use crate::common::{Config, Core, Entry, Input, Message, Output, Payload, Snapshot};

fn command_of(entry: &Entry) -> Option<u64> {
    match entry.payload {
        Payload::Command(command) | Payload::Forwarded { command, .. } => Some(command),
        Payload::NoOp => None,
    }
}

struct Packet {
    from: NodeId,
    to: NodeId,
    message: Message,
}

struct Cluster {
    // Names the run in a failed check
    label: String,
    tick: u64,
    rng: Rand32,
    trace: Option<Vec<String>>,
    cores: BTreeMap<NodeId, Core>,
    // By the tick they arrive
    arrivals: BTreeMap<u64, Vec<Packet>>,

    // Faults
    stormy: bool,
    // Cut off from the rest; empty once healed
    island: BTreeSet<NodeId>,
    paused: BTreeSet<NodeId>,

    // The last command proposed
    command: u64,

    // What the checks remember
    saved: BTreeMap<NodeId, Save>,
    // The snapshot on each node's disk, and the log after it
    saved_snapshots: BTreeMap<NodeId, Snapshot>,
    saved_logs: BTreeMap<NodeId, Vec<Entry>>,
    ballots: BTreeMap<(NodeId, Term), NodeId>,
    elected: BTreeMap<Term, NodeId>,
    cut_within_a_term: bool,
    // How far each node's steps reported committed or installed, its state machine (the commands
    // applied, in order), and the entry any node committed at each index
    commit_seen: BTreeMap<NodeId, Index>,
    applied: BTreeMap<NodeId, Vec<u64>>,
    chosen: BTreeMap<Index, Entry>,
    committed_under_faults: bool,
    restarted_with_entries: bool,
    snapshot_taken: bool,
    snapshot_installed_under_faults: bool,
    restarted_from_snapshot: bool,
    // The index each command was committed at, and whether any forwarded one was
    command_index: BTreeMap<u64, Index>,
    forward_committed: bool,
}

impl Cluster {
    fn chance(&mut self, per_thousand: u32) -> bool {
        self.rng.rand_range(0..1000) < per_thousand
    }

    fn shuffle<T>(&mut self, items: &mut [T]) {
        for last in (1..items.len()).rev() {
            let other = self.rng.rand_range(0..last as u32 + 1);
            items.swap(last, other as usize);
        }
    }

    fn note(&mut self, line: Arguments) {
        if let Some(trace) = &mut self.trace {
            let line = format!("{}: {line}", self.tick);
            println!("{line}");
            trace.push(line);
        }
    }

    /// One tick of the cluster.
    fn advance(&mut self) {
        self.tick += 1;
        let tick = self.tick;

        // Deliver what arrives now, in a seeded order
        let mut arriving = self.arrivals.remove(&tick).unwrap_or_default();
        self.shuffle(&mut arriving);
        for packet in arriving {
            if self.paused.contains(&packet.to) {
                // It waits for the node to resume
                self.arrivals.entry(tick + 1).or_default().push(packet);
            } else if self.island.contains(&packet.from) == self.island.contains(&packet.to) {
                let input = Input::Message {
                    from: packet.from,
                    message: packet.message,
                };
                self.step(&packet.to, input);
            }
        }

        // Tick each node that runs, in a seeded order
        let mut awake: Vec<NodeId> = self
            .cores
            .keys()
            .filter(|node| !self.paused.contains(*node))
            .cloned()
            .collect();
        self.shuffle(&mut awake);
        for node in awake {
            self.step(&node, Input::Tick);
        }
    }

    fn step(&mut self, node: &NodeId, input: Input) {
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
        let saved = self.saved.entry(node.clone()).or_insert(Save {
            term: 0,
            vote: None,
        });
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
            self.snapshot_installed_under_faults |= self.stormy;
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
            {
                self.cut_within_a_term |= self.stormy && before.term == cut.term;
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
            self.forward_committed |= matches!(entry.payload, Payload::Forwarded { .. });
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
        self.committed_under_faults |= self.stormy && !output.committed.is_empty();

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
            self.snapshot_taken = true;
        }
    }
}

/// The commands committed through "through", in order, from what nodes reported committed.
fn state_through(chosen: &BTreeMap<Index, Entry>, through: Index) -> Vec<u64> {
    let entries: Vec<&Entry> = chosen.range(1..=through).map(|(_, entry)| entry).collect();
    assert_eq!(entries.len() as Index, through, "an index nobody committed");
    entries.into_iter().filter_map(command_of).collect()
}

/// Faults for a while, then none until a leader settles.
fn simulate(seed: u64, nodes: usize, traced: bool) -> Cluster {
    let mut rng = Rand32::new(seed);
    let ids: Vec<NodeId> = (0..nodes).map(|node| format!("n{node}")).collect();
    let cores = ids
        .iter()
        .map(|me| {
            let core = Core::new(Config {
                me: me.clone(),
                peers: ids.iter().filter(|peer| *peer != me).cloned().collect(),
                seed: u64::from(rng.rand_u32()),
                base_election_timeout: 10,
                heartbeat_interval: 3,
                term: 0,
                vote: None,
                snapshot: None,
                log: Vec::new(),
            });
            (me.clone(), core)
        })
        .collect();
    let mut cluster = Cluster {
        label: format!("seed {seed} on {nodes} nodes"),
        tick: 0,
        rng,
        trace: traced.then(Vec::new),
        cores,
        arrivals: BTreeMap::new(),
        stormy: true,
        island: BTreeSet::new(),
        paused: BTreeSet::new(),
        command: 0,
        saved: BTreeMap::new(),
        saved_snapshots: BTreeMap::new(),
        saved_logs: BTreeMap::new(),
        ballots: BTreeMap::new(),
        elected: BTreeMap::new(),
        cut_within_a_term: false,
        commit_seen: BTreeMap::new(),
        applied: BTreeMap::new(),
        chosen: BTreeMap::new(),
        committed_under_faults: false,
        restarted_with_entries: false,
        snapshot_taken: false,
        snapshot_installed_under_faults: false,
        restarted_from_snapshot: false,
        command_index: BTreeMap::new(),
        forward_committed: false,
    };

    for _ in 0..1000 {
        // The network splits or heals
        if cluster.chance(20) {
            let splits = cluster.chance(500);
            let island: BTreeSet<NodeId> = ids
                .iter()
                .filter(|_| splits && cluster.chance(500))
                .cloned()
                .collect();
            cluster.note(format_args!("island {island:?}"));
            cluster.island = island;
        }

        // A paused node resumes, a node pauses, the leader pauses on purpose
        let mut paused = cluster.paused.clone();
        paused.retain(|_| !cluster.chance(20));
        if cluster.chance(10) {
            let node = cluster.rng.rand_range(0..nodes as u32) as usize;
            paused.extend(ids.get(node).cloned());
        }
        if cluster.chance(10) {
            let newest_leader = cluster
                .cores
                .iter()
                .filter(|(_, core)| core.role() == Role::Leader)
                .max_by_key(|(_, core)| core.term())
                .map(|(leader, _)| leader.clone());
            paused.extend(newest_leader);
        }
        if paused != cluster.paused {
            cluster.note(format_args!("paused {paused:?}"));
            cluster.paused = paused;
        }

        // A node crashes and restarts from what its steps asked to save
        let crashed = cluster.rng.rand_range(0..nodes as u32) as usize;
        if let (Some(node), true) = (ids.get(crashed), cluster.chance(10)) {
            let saved = cluster.saved.get(node).cloned().unwrap_or(Save {
                term: 0,
                vote: None,
            });
            let log = cluster.saved_logs.get(node).cloned().unwrap_or_default();
            let snapshot = cluster.saved_snapshots.get(node).cloned();
            cluster.restarted_with_entries |= !log.is_empty();
            cluster.restarted_from_snapshot |= snapshot.is_some();
            cluster.note(format_args!(
                "{node} restarts in term {} with {} entries after a snapshot through {}",
                saved.term,
                log.len(),
                snapshot.as_ref().map_or(0, |snapshot| snapshot.last_index)
            ));
            // It starts again from its snapshot, and commits again from the entry after it
            cluster.commit_seen.insert(
                node.clone(),
                snapshot.as_ref().map_or(0, |snapshot| snapshot.last_index),
            );
            cluster.applied.insert(
                node.clone(),
                snapshot
                    .as_ref()
                    .map_or_else(Vec::new, |snapshot| snapshot.data.clone()),
            );
            let core = Core::new(Config {
                me: node.clone(),
                peers: ids.iter().filter(|peer| *peer != node).cloned().collect(),
                seed: u64::from(cluster.rng.rand_u32()),
                base_election_timeout: 10,
                heartbeat_interval: 3,
                term: saved.term,
                vote: saved.vote,
                snapshot,
                log,
            });
            cluster.cores.insert(node.clone(), core);
        }

        // A client asks a node that runs, only a leader keeps the command
        let asked = cluster.rng.rand_range(0..nodes as u32) as usize;
        if let Some(node) = ids
            .get(asked)
            .filter(|node| !cluster.paused.contains(*node))
        {
            cluster.command += 1;
            cluster.step(node, Input::Propose(cluster.command));
        }

        cluster.advance();
    }

    cluster.note(format_args!("faults stop"));
    cluster.stormy = false;
    cluster.island.clear();
    cluster.paused.clear();

    // One leader, followed by every node, for longer than any election takes, and one log
    let mut previous = BTreeSet::new();
    let mut steady_ticks = 0;
    let mut workload_left = 5;
    for _ in 0..400 {
        // A workload goes to the newest leader once there is one, then must commit everywhere
        let newest_leader = cluster
            .cores
            .iter()
            .filter(|(_, core)| core.role() == Role::Leader)
            .max_by_key(|(_, core)| core.term())
            .map(|(leader, _)| leader.clone());
        if let (Some(leader), true) = (newest_leader, workload_left > 0) {
            cluster.command += 1;
            cluster.step(&leader, Input::Propose(cluster.command));
            workload_left -= 1;
        }
        cluster.advance();
        // Each node's term and leader
        let views: BTreeSet<(Term, Option<NodeId>)> = cluster
            .cores
            .iter()
            .map(|(node, core)| {
                let leader = if core.role() == Role::Leader {
                    Some(node)
                } else {
                    core.leader()
                };
                (core.term(), leader.cloned())
            })
            .collect();
        // The same last entry and the same state machine everywhere, all of it committed
        let tips: BTreeSet<(Index, Term)> = cluster
            .cores
            .values()
            .map(|core| {
                core.log()
                    .last()
                    .map(|entry| (entry.index, entry.term))
                    .or_else(|| {
                        core.snapshot()
                            .map(|snapshot| (snapshot.last_index, snapshot.last_term))
                    })
                    .unwrap_or_default()
            })
            .collect();
        let states: BTreeSet<&Vec<u64>> = cluster.applied.values().collect();
        let everything_committed = cluster.cores.values().all(|core| {
            tips.iter()
                .all(|(last_index, _)| core.commit_index() == *last_index)
        });
        let settled = views.len() == 1
            && views.iter().all(|(_, leader)| leader.is_some())
            && tips.len() == 1
            && states.len() == 1
            && everything_committed
            && workload_left == 0;
        steady_ticks = if settled && views == previous {
            steady_ticks + 1
        } else {
            0
        };
        previous = views;
        if steady_ticks == 30 {
            return cluster;
        }
    }
    panic!("{}: no leader settled once faults stopped", cluster.label);
}

#[test]
fn the_sweep_holds_on_3_and_5_nodes() {
    let replayed = std::env::var("RAFT_SIM_SEED")
        .ok()
        .map(|seed| seed.parse::<u64>().expect("RAFT_SIM_SEED is a number"));
    let seeds = replayed.map_or(0..150, |seed| seed..seed + 1);

    let mut most_elected = 0;
    let mut cut_within_a_term = false;
    let mut committed_under_faults = false;
    let mut restarted_with_entries = false;
    let mut forward_committed = false;
    let mut snapshot_taken = false;
    let mut snapshot_installed_under_faults = false;
    let mut restarted_from_snapshot = false;
    for nodes in [3, 5] {
        for seed in seeds.clone() {
            let cluster = simulate(seed, nodes, replayed.is_some());
            most_elected = most_elected.max(cluster.elected.len());
            cut_within_a_term |= cluster.cut_within_a_term;
            committed_under_faults |= cluster.committed_under_faults;
            restarted_with_entries |= cluster.restarted_with_entries;
            forward_committed |= cluster.forward_committed;
            snapshot_taken |= cluster.snapshot_taken;
            snapshot_installed_under_faults |= cluster.snapshot_installed_under_faults;
            restarted_from_snapshot |= cluster.restarted_from_snapshot;
        }
    }

    // Several elections, a log cut back partway through a term, a restart, and snapshots taken,
    // installed and restarted from, somewhere in the sweep
    assert!(
        replayed.is_some() || most_elected >= 5,
        "at most {most_elected} leaders in a run"
    );
    assert!(
        replayed.is_some() || cut_within_a_term,
        "no log was cut back partway through a term"
    );
    assert!(
        replayed.is_some() || committed_under_faults,
        "nothing was committed while faults ran"
    );
    assert!(
        replayed.is_some() || restarted_with_entries,
        "no node holding entries restarted"
    );
    assert!(
        replayed.is_some() || forward_committed,
        "no forwarded command was committed"
    );
    assert!(
        replayed.is_some() || snapshot_taken,
        "no node took a snapshot"
    );
    assert!(
        replayed.is_some() || snapshot_installed_under_faults,
        "no snapshot was installed while faults ran"
    );
    assert!(
        replayed.is_some() || restarted_from_snapshot,
        "no node restarted from a snapshot"
    );
}

#[test]
fn a_seed_replays_the_same_run() {
    let trace_of = |seed| simulate(seed, 3, true).trace.expect("traced");

    let run = trace_of(11);

    assert!(run.len() > 100, "{} lines", run.len());
    assert_eq!(run, trace_of(11));
    assert_ne!(run, trace_of(12));
}
