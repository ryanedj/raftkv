// Whole clusters in one process, with faults drawn from a seed and checks after every step.
//
// A failing seed replays with its trace:
//   RAFT_SIM_SEED=7 cargo test -p raft sweep -- --nocapture

mod checks;

use std::collections::{BTreeMap, BTreeSet};
use std::fmt::Arguments;

use oorandom::Rand32;
use raft::{Index, NodeId, Role, Save, Term};

use crate::common::{Config, Core, Entry, Input, Message, Snapshot, save};

struct Packet {
    from: NodeId,
    to: NodeId,
    message: Message,
}

struct Cluster {
    // Names the run in a failed check
    label: String,
    ids: Vec<NodeId>,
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
    // How far each node's steps reported committed or installed, its state machine (the commands
    // applied, in order), and the entry any node committed at each index
    commit_seen: BTreeMap<NodeId, Index>,
    applied: BTreeMap<NodeId, Vec<u64>>,
    chosen: BTreeMap<Index, Entry>,
    // The index each command was committed at
    command_index: BTreeMap<u64, Index>,
    // The reads in flight by node and id, each with the highest index committed anywhere when
    // it began; the last id used, and the ids of the reads started once faults stopped
    reads: BTreeMap<(NodeId, u64), Index>,
    read_count: u64,
    final_reads: BTreeSet<u64>,
    // What happened that the sweep must see somewhere
    seen: BTreeSet<&'static str>,
}

impl Cluster {
    /// A node starts, or starts again from what it saved.
    fn start(&mut self, node: &NodeId, saved: Save, snapshot: Option<Snapshot>, log: Vec<Entry>) {
        let core = Core::new(Config {
            me: node.clone(),
            peers: self
                .ids
                .iter()
                .filter(|peer| *peer != node)
                .cloned()
                .collect(),
            seed: u64::from(self.rng.rand_u32()),
            base_election_timeout: 10,
            heartbeat_interval: 3,
            term: saved.term,
            vote: saved.vote,
            snapshot,
            log,
        });
        self.cores.insert(node.clone(), core);
    }

    /// The leader of the highest term, if any.
    fn newest_leader(&self) -> Option<NodeId> {
        self.cores
            .iter()
            .filter(|(_, core)| core.role() == Role::Leader)
            .max_by_key(|(_, core)| core.term())
            .map(|(leader, _)| leader.clone())
    }

    /// A client's read at a node that runs.
    fn read_at(&mut self, node: &NodeId) {
        self.read_count += 1;
        let floor = self.chosen.keys().next_back().copied().unwrap_or(0);
        self.reads.insert((node.clone(), self.read_count), floor);
        self.step(node, Input::Read(self.read_count));
    }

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
}

/// Faults for a while, then none until a leader settles.
fn simulate(seed: u64, nodes: usize, traced: bool) -> Cluster {
    let ids: Vec<NodeId> = (0..nodes).map(|node| format!("n{node}")).collect();
    let mut cluster = Cluster {
        label: format!("seed {seed} on {nodes} nodes"),
        ids: ids.clone(),
        tick: 0,
        rng: Rand32::new(seed),
        trace: traced.then(Vec::new),
        cores: BTreeMap::new(),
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
        commit_seen: BTreeMap::new(),
        applied: BTreeMap::new(),
        chosen: BTreeMap::new(),
        command_index: BTreeMap::new(),
        reads: BTreeMap::new(),
        read_count: 0,
        final_reads: BTreeSet::new(),
        seen: BTreeSet::new(),
    };
    // The generator's first draws seed the nodes, in order
    for me in &ids {
        cluster.start(me, save(0, None), None, Vec::new());
    }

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
            paused.extend(cluster.newest_leader());
        }
        if paused != cluster.paused {
            cluster.note(format_args!("paused {paused:?}"));
            cluster.paused = paused;
        }

        // A node crashes and restarts from what its steps asked to save
        let crashed = cluster.rng.rand_range(0..nodes as u32) as usize;
        if let (Some(node), true) = (ids.get(crashed), cluster.chance(10)) {
            let saved = cluster.saved.get(node).cloned().unwrap_or(save(0, None));
            let log = cluster.saved_logs.get(node).cloned().unwrap_or_default();
            let snapshot = cluster.saved_snapshots.get(node).cloned();
            if !log.is_empty() {
                cluster.seen.insert("a node holding entries restarted");
            }
            if snapshot.is_some() {
                cluster.seen.insert("a node restarted from a snapshot");
            }
            cluster.note(format_args!(
                "{node} restarts in term {} with {} entries after a snapshot through {}",
                saved.term,
                log.len(),
                snapshot.as_ref().map_or(0, |snapshot| snapshot.last_index)
            ));
            // The reads it held are gone with it
            cluster.reads.retain(|(holder, _), _| holder != node);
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
            cluster.start(node, saved, snapshot, log);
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

        // A client reads from a node that runs
        let asked = cluster.rng.rand_range(0..nodes as u32) as usize;
        if let Some(node) = ids
            .get(asked)
            .filter(|node| !cluster.paused.contains(*node))
            && cluster.chance(300)
        {
            cluster.read_at(node);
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
        if let (Some(leader), true) = (cluster.newest_leader(), workload_left > 0) {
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
        let tips: BTreeSet<(Index, Term)> = cluster.cores.values().map(Core::last_entry).collect();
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
            // A read at every node is answered, and none refused. The reads of the faults may
            // wait for good: a lost reply leaves one waiting until its node's term changes
            for node in &ids {
                cluster.read_at(node);
                cluster.final_reads.insert(cluster.read_count);
            }
            for _ in 0..60 {
                cluster.advance();
                if !cluster
                    .reads
                    .keys()
                    .any(|(_, read_id)| cluster.final_reads.contains(read_id))
                {
                    return cluster;
                }
            }
            panic!(
                "{}: a read wasn't answered once faults stopped: {:?}",
                cluster.label,
                cluster.reads.keys().collect::<Vec<_>>()
            );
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
    let mut seen = BTreeSet::new();
    for nodes in [3, 5] {
        for seed in seeds.clone() {
            let cluster = simulate(seed, nodes, replayed.is_some());
            most_elected = most_elected.max(cluster.elected.len());
            seen.extend(cluster.seen);
        }
    }

    // Several elections, and each of these somewhere in the sweep: a log cut back partway
    // through a term, a restart, snapshots taken, installed and restarted from, reads answered
    // by a leader and by a follower while faults ran, and one refused
    assert!(
        replayed.is_some() || most_elected >= 5,
        "at most {most_elected} leaders in a run"
    );
    for what in [
        "a log was cut back partway through a term",
        "something was committed while faults ran",
        "a node holding entries restarted",
        "a forwarded command was committed",
        "a node took a snapshot",
        "a snapshot was installed while faults ran",
        "a node restarted from a snapshot",
        "a leader answered a read while faults ran",
        "a follower answered a read while faults ran",
        "a read was refused",
    ] {
        assert!(
            replayed.is_some() || seen.contains(what),
            "never in the sweep: {what}"
        );
    }
}

#[test]
fn a_seed_replays_the_same_run() {
    let trace_of = |seed| simulate(seed, 3, true).trace.expect("traced");

    let run = trace_of(11);

    assert!(run.len() > 100, "{} lines", run.len());
    assert_eq!(run, trace_of(11));
    assert_ne!(run, trace_of(12));
}
