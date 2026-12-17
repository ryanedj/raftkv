// The core's types with numbers for commands, and what the step-by-step tests share.

use raft::{
    AppendEntries, AppendOutcome, AppendReply, Index, InstallSnapshot, NodeId, Role, Round, Save,
    Term, Ticks, VoteReply,
};

// A snapshot's data is the commands applied, in order
pub type Config = raft::Config<u64, Vec<u64>>;
pub type Core = raft::Core<u64, Vec<u64>>;
pub type Entry = raft::Entry<u64>;
pub type Input = raft::Input<u64, Vec<u64>>;
pub type Message = raft::Message<u64, Vec<u64>>;
pub type Output = raft::Output<u64, Vec<u64>>;
pub type Payload = raft::Payload<u64>;
pub type Snapshot = raft::Snapshot<Vec<u64>>;

pub const E: Ticks = 10;
pub const H: Ticks = 3;

pub fn config(me: &str, peers: &[&str]) -> Config {
    Config {
        me: me.to_string(),
        peers: peers.iter().map(ToString::to_string).collect(),
        seed: 1,
        base_election_timeout: E,
        heartbeat_interval: H,
        term: 0,
        vote: None,
        snapshot: None,
        log: Vec::new(),
    }
}

pub fn core(peers: &[&str]) -> Core {
    Core::new(config("n0", peers))
}

/// Ticks until the first output that does something, and how many it took.
pub fn tick_until_output(core: &mut Core) -> (Ticks, Output) {
    let mut ticks = 0;
    loop {
        ticks += 1;
        let output = core.step(Input::Tick);
        if output != Output::default() {
            return (ticks, output);
        }
        assert!(ticks <= 2 * E, "no output after {ticks} ticks");
    }
}

pub fn from(node: &str, message: Message) -> Input {
    Input::Message {
        from: node.to_string(),
        message,
    }
}

pub fn vote_reply(term: Term, granted: bool) -> Message {
    Message::VoteReply(VoteReply { term, granted })
}

pub fn append(
    term: Term,
    leader: &str,
    previous_index: Index,
    previous_term: Term,
    entries: &[Entry],
) -> Message {
    append_committing(term, leader, previous_index, previous_term, entries, 0)
}

pub fn append_committing(
    term: Term,
    leader: &str,
    previous_index: Index,
    previous_term: Term,
    entries: &[Entry],
    leader_commit: Index,
) -> Message {
    Message::AppendEntries(AppendEntries {
        term,
        leader: leader.to_string(),
        previous_index,
        previous_term,
        entries: entries.to_vec(),
        leader_commit,
        round: 0,
    })
}

/// The request as a leader sends it in this round, or the reply echoing that round. The other
/// helpers build messages of round 0.
pub fn in_round(round: Round, mut message: Message) -> Message {
    if let Message::AppendEntries(AppendEntries { round: sent, .. })
    | Message::AppendReply(AppendReply { round: sent, .. })
    | Message::InstallSnapshot(InstallSnapshot { round: sent, .. }) = &mut message
    {
        *sent = round;
    }
    message
}

pub fn heartbeat(term: Term, leader: &str) -> Message {
    append(term, leader, 0, 0, &[])
}

pub fn accepted(term: Term, match_index: Index) -> Message {
    Message::AppendReply(AppendReply {
        term,
        round: 0,
        outcome: AppendOutcome::Accepted { match_index },
    })
}

/// A refusal whose hint has no term, the leader goes straight to the hint's index.
pub fn refused(term: Term, previous_index: Index, hint_index: Index) -> Message {
    refused_at(term, previous_index, hint_index, 0)
}

pub fn refused_at(
    term: Term,
    previous_index: Index,
    hint_index: Index,
    hint_term: Term,
) -> Message {
    Message::AppendReply(AppendReply {
        term,
        round: 0,
        outcome: AppendOutcome::Refused {
            previous_index,
            hint_index,
            hint_term,
        },
    })
}

pub fn save(term: Term, vote: Option<&str>) -> Save {
    Save {
        term,
        vote: vote.map(ToString::to_string),
    }
}

pub fn entry(index: Index, term: Term) -> Entry {
    Entry {
        index,
        term,
        payload: Payload::NoOp,
    }
}

pub fn command(index: Index, term: Term, value: u64) -> Entry {
    Entry {
        index,
        term,
        payload: Payload::Command(value),
    }
}

pub fn log_of(terms: &[Term]) -> Vec<Entry> {
    (1..).zip(terms).map(|(i, term)| entry(i, *term)).collect()
}

/// A core of the given term holding these entries.
pub fn holding(term: Term, terms: &[Term]) -> Core {
    Core::new(Config {
        term,
        log: log_of(terms),
        ..config("n0", &["n1", "n2"])
    })
}

/// A leader of "term - 1"'s log, elected for "term", none of it acknowledged.
pub fn leader_of(term: Term, terms: &[Term]) -> Core {
    let mut core = holding(term - 1, terms);
    tick_until_output(&mut core);
    core.step(from("n2", vote_reply(term, true)));
    assert_eq!(core.role(), Role::Leader);
    core
}

/// A leader of term 1 among three nodes.
pub fn leader() -> Core {
    let mut core = core(&["n1", "n2"]);
    tick_until_output(&mut core);
    core.step(from("n1", vote_reply(1, true)));
    assert_eq!(core.role(), Role::Leader);
    core
}

/// A leader of term 1 whose followers hold its no-op.
pub fn acknowledged_leader() -> Core {
    let mut core = leader();
    core.step(from("n1", accepted(1, 1)));
    core.step(from("n2", accepted(1, 1)));
    core
}

/// A follower of term 1 that heard n1 lead.
pub fn follower() -> Core {
    let mut follower = core(&["n1", "n2"]);
    follower.step(from("n1", heartbeat(1, "n1")));
    follower
}

/// What a leader sends both of its peers.
pub fn to_both(message: &Message) -> [(NodeId, Message); 2] {
    ["n1", "n2"].map(|peer| (peer.to_string(), message.clone()))
}

pub fn snapshot(last_index: Index, last_term: Term) -> Snapshot {
    Snapshot {
        last_index,
        last_term,
        data: vec![last_index],
    }
}

pub fn install_snapshot(term: Term, leader: &str, snapshot: Snapshot) -> Message {
    Message::InstallSnapshot(InstallSnapshot {
        term,
        leader: leader.to_string(),
        snapshot,
        round: 0,
    })
}

/// A leader of term 2 holding a snapshot through 5 and the entry 6, whose no-op is at 7, after n1
/// refused its first request: n1 is behind the snapshot. Its round is 1.
pub fn leader_with_n1_behind_the_snapshot() -> Core {
    let mut core = Core::new(Config {
        term: 1,
        snapshot: Some(snapshot(5, 1)),
        log: vec![entry(6, 1)],
        ..config("n0", &["n1", "n2"])
    });
    tick_until_output(&mut core);
    core.step(from("n1", vote_reply(2, true)));
    assert_eq!(core.role(), Role::Leader);
    core.step(from("n1", refused_at(2, 6, 0, 0)));
    core
}

/// What the step sent to n1.
pub fn sent_to_n1(output: &Output) -> Vec<&Message> {
    output
        .send
        .iter()
        .filter(|(to, _)| to == "n1")
        .map(|(_, message)| message)
        .collect()
}
