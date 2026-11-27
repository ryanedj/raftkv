// The core's types with numbers for commands, and what the step-by-step tests share.

use raft::{AppendOutcome, Index, Save, Term, Ticks};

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
    Message::VoteReply { term, granted }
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
    Message::AppendEntries {
        term,
        leader: leader.to_string(),
        previous_index,
        previous_term,
        entries: entries.to_vec(),
        leader_commit,
    }
}

pub fn heartbeat(term: Term, leader: &str) -> Message {
    append(term, leader, 0, 0, &[])
}

pub fn accepted(term: Term, match_index: Index) -> Message {
    Message::AppendReply {
        term,
        outcome: AppendOutcome::Accepted { match_index },
    }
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
    Message::AppendReply {
        term,
        outcome: AppendOutcome::Refused {
            previous_index,
            hint_index,
            hint_term,
        },
    }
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
    assert_eq!(core.role(), raft::Role::Leader);
    core
}

/// A leader of term 1 among three nodes.
pub fn leader() -> Core {
    let mut core = core(&["n1", "n2"]);
    tick_until_output(&mut core);
    core.step(from("n1", vote_reply(1, true)));
    assert_eq!(core.role(), raft::Role::Leader);
    core
}
