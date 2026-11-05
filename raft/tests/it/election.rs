// Protocol 3, and the heartbeats of protocol 4, step by step.

use raft::{Config, Core, Entry, Input, Message, Output, Payload, Role, Save, Term, Ticks};

const E: Ticks = 10;
const H: Ticks = 3;

fn config(me: &str, peers: &[&str]) -> Config {
    Config {
        me: me.to_string(),
        peers: peers.iter().map(ToString::to_string).collect(),
        seed: 1,
        base_election_timeout: E,
        heartbeat_interval: H,
        term: 0,
        vote: None,
        log: Vec::new(),
    }
}

fn core(peers: &[&str]) -> Core {
    Core::new(config("n0", peers))
}

/// Ticks until the first output that does something, and how many it took.
fn tick_until_output(core: &mut Core) -> (Ticks, Output) {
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

fn from(node: &str, message: Message) -> Input {
    Input::Message {
        from: node.to_string(),
        message,
    }
}

fn request_vote(term: Term, candidate: &str, last_index: u64, last_term: Term) -> Message {
    Message::RequestVote {
        term,
        candidate: candidate.to_string(),
        last_index,
        last_term,
    }
}

fn vote_reply(term: Term, granted: bool) -> Message {
    Message::VoteReply { term, granted }
}

fn heartbeat(term: Term, leader: &str) -> Message {
    Message::AppendEntries {
        term,
        leader: leader.to_string(),
    }
}

fn save(term: Term, vote: Option<&str>) -> Save {
    Save {
        term,
        vote: vote.map(ToString::to_string),
    }
}

fn entry(index: u64, term: Term) -> Entry {
    Entry {
        index,
        term,
        payload: Payload::NoOp,
    }
}

fn granted(output: &Output) -> bool {
    match output.send.as_slice() {
        [(_, Message::VoteReply { granted, .. })] => *granted,
        other => panic!("expected one vote reply, got {other:?}"),
    }
}

/// A leader of term 1 among three nodes.
fn leader() -> Core {
    let mut core = core(&["n1", "n2"]);
    tick_until_output(&mut core);
    core.step(from("n1", vote_reply(1, true)));
    assert_eq!(core.role(), Role::Leader);
    core
}

// 1. Becoming a candidate

#[test]
fn the_timeout_fires_in_e_to_2e() {
    let mut drawn = std::collections::BTreeSet::new();
    for seed in 0..200 {
        let mut core = Core::new(Config {
            seed,
            ..config("n0", &["n1", "n2"])
        });
        let (ticks, _) = tick_until_output(&mut core);
        assert!((E..2 * E).contains(&ticks), "{ticks} ticks");
        drawn.insert(ticks);
    }
    assert_eq!(drawn.len(), E as usize, "every value of [E, 2E): {drawn:?}");
}

#[test]
fn the_same_seed_gives_the_same_timeouts() {
    let timeouts = |seed| {
        let mut core = Core::new(Config {
            seed,
            ..config("n0", &["n1", "n2"])
        });
        [
            tick_until_output(&mut core).0,
            tick_until_output(&mut core).0,
            tick_until_output(&mut core).0,
        ]
    };
    assert_eq!(timeouts(7), timeouts(7));
}

#[test]
fn a_candidate_saves_its_vote_and_asks_every_peer() {
    let mut core = Core::new(Config {
        log: vec![entry(1, 1), entry(2, 3)],
        term: 3,
        ..config("n0", &["n1", "n2"])
    });

    let (_, output) = tick_until_output(&mut core);

    assert_eq!(core.role(), Role::Candidate);
    assert_eq!(core.term(), 4);
    assert_eq!(output.save, Some(save(4, Some("n0"))));
    assert_eq!(
        output.send,
        ["n1", "n2"].map(|peer| (peer.to_string(), request_vote(4, "n0", 2, 3)))
    );
}

#[test]
fn a_single_node_elects_itself_and_sends_nothing() {
    let mut core = core(&[]);

    let (_, output) = tick_until_output(&mut core);

    assert_eq!(core.role(), Role::Leader);
    assert_eq!(output.save, Some(save(1, Some("n0"))));
    assert_eq!(output.entries, [entry(1, 1)]);
    assert!(output.send.is_empty());
}

// 3. A higher term

#[test]
fn a_higher_term_turns_a_candidate_into_a_follower_and_saves() {
    let mut core = core(&["n1", "n2"]);
    tick_until_output(&mut core);

    let output = core.step(from("n1", vote_reply(5, false)));

    assert_eq!(core.role(), Role::Follower);
    assert_eq!(core.term(), 5);
    assert_eq!(core.vote(), None);
    assert_eq!(output.save, Some(save(5, None)));
}

#[test]
fn a_higher_term_turns_a_leader_into_a_follower() {
    let mut core = leader();

    let output = core.step(from("n1", request_vote(5, "n1", 9, 5)));

    assert_eq!(core.role(), Role::Follower);
    assert_eq!(core.term(), 5);
    assert_eq!(output.save, Some(save(5, Some("n1"))));
}

#[test]
fn a_higher_term_forgets_the_leader_of_the_last_term() {
    let mut core = core(&["n1", "n2"]);
    core.step(from("n1", heartbeat(1, "n1")));
    assert_eq!(core.leader().map(String::as_str), Some("n1"));

    core.step(from("n2", request_vote(2, "n2", 0, 0)));

    assert_eq!(core.leader(), None);
}

#[test]
fn a_timeout_forgets_the_leader_of_the_last_term() {
    let mut core = core(&["n1", "n2"]);
    core.step(from("n1", heartbeat(1, "n1")));

    tick_until_output(&mut core);

    assert_eq!(core.term(), 2);
    assert_eq!(core.leader(), None);
}

// 4. Grant, or refuse

#[test]
fn a_vote_is_saved_with_its_reply() {
    let mut core = core(&["n1", "n2"]);

    let output = core.step(from("n1", request_vote(1, "n1", 0, 0)));

    assert_eq!(output.save, Some(save(1, Some("n1"))));
    assert_eq!(output.send, [("n1".to_string(), vote_reply(1, true))]);
}

#[test]
fn a_granted_vote_restarts_the_timer() {
    let mut untouched = core(&["n1", "n2"]);
    let (timeout, _) = tick_until_output(&mut untouched);
    let mut voter = core(&["n1", "n2"]);
    for _ in 1..timeout {
        voter.step(Input::Tick);
    }

    voter.step(from("n1", request_vote(1, "n1", 0, 0)));

    assert_eq!(voter.step(Input::Tick), Output::default());
    assert_eq!(voter.role(), Role::Follower);
}

#[test]
fn a_repeated_request_from_the_same_candidate_is_granted_again() {
    let mut core = core(&["n1", "n2"]);
    core.step(from("n1", request_vote(1, "n1", 0, 0)));

    let output = core.step(from("n1", request_vote(1, "n1", 0, 0)));

    assert!(granted(&output));
}

#[test]
fn a_second_candidate_in_a_term_is_refused() {
    let mut core = core(&["n1", "n2"]);
    core.step(from("n1", request_vote(1, "n1", 0, 0)));

    let output = core.step(from("n2", request_vote(1, "n2", 0, 0)));

    assert!(!granted(&output));
    assert_eq!(core.vote().map(String::as_str), Some("n1"));
    assert_eq!(output.save, None);
}

#[test]
fn a_candidate_has_voted_for_itself() {
    let mut core = core(&["n1", "n2"]);
    tick_until_output(&mut core);

    let output = core.step(from("n1", request_vote(1, "n1", 0, 0)));

    assert!(!granted(&output));
}

#[test]
fn a_stale_term_is_refused_and_told_the_current_one() {
    let mut core = Core::new(Config {
        term: 4,
        ..config("n0", &["n1", "n2"])
    });

    let output = core.step(from("n1", request_vote(3, "n1", 0, 0)));

    assert_eq!(output.send, [("n1".to_string(), vote_reply(4, false))]);
}

#[test]
fn a_lower_last_term_is_refused_whatever_its_length() {
    let mut core = Core::new(Config {
        log: vec![entry(1, 3)],
        term: 3,
        ..config("n0", &["n1", "n2"])
    });

    let output = core.step(from("n1", request_vote(4, "n1", 9, 2)));

    assert!(!granted(&output));
    assert_eq!(core.term(), 4, "the term is adopted even when refused");
}

#[test]
fn a_shorter_log_of_the_same_last_term_is_refused() {
    let mut core = Core::new(Config {
        log: vec![entry(1, 3), entry(2, 3)],
        term: 3,
        ..config("n0", &["n1", "n2"])
    });

    let output = core.step(from("n1", request_vote(4, "n1", 1, 3)));

    assert!(!granted(&output));
}

#[test]
fn a_higher_last_term_is_granted_though_shorter() {
    let mut core = Core::new(Config {
        log: vec![entry(1, 3), entry(2, 3)],
        term: 3,
        ..config("n0", &["n1", "n2"])
    });

    let output = core.step(from("n1", request_vote(5, "n1", 1, 4)));

    assert!(granted(&output));
}

#[test]
fn a_refused_vote_leaves_the_timer_running() {
    let mut untouched = core(&["n1", "n2"]);
    let (timeout, _) = tick_until_output(&mut untouched);
    let mut voter = Core::new(Config {
        vote: Some("n2".to_string()),
        term: 1,
        ..config("n0", &["n1", "n2"])
    });
    for _ in 1..timeout {
        voter.step(Input::Tick);
    }

    voter.step(from("n1", request_vote(1, "n1", 0, 0)));

    assert_ne!(voter.step(Input::Tick), Output::default());
    assert_eq!(voter.role(), Role::Candidate);
}

// 5. Count the votes of this term

#[test]
fn a_majority_of_three_is_two() {
    let mut core = core(&["n1", "n2"]);
    tick_until_output(&mut core);

    core.step(from("n1", vote_reply(1, true)));

    assert_eq!(core.role(), Role::Leader);
}

#[test]
fn a_duplicate_vote_counts_once() {
    let mut core = core(&["n1", "n2", "n3", "n4"]);
    tick_until_output(&mut core);

    core.step(from("n1", vote_reply(1, true)));
    core.step(from("n1", vote_reply(1, true)));

    assert_eq!(core.role(), Role::Candidate);
}

#[test]
fn a_majority_of_five_is_three() {
    let mut core = core(&["n1", "n2", "n3", "n4"]);
    tick_until_output(&mut core);

    core.step(from("n1", vote_reply(1, true)));
    assert_eq!(core.role(), Role::Candidate);
    core.step(from("n2", vote_reply(1, true)));

    assert_eq!(core.role(), Role::Leader);
}

#[test]
fn a_majority_of_four_is_three() {
    let mut core = core(&["n1", "n2", "n3"]);
    tick_until_output(&mut core);

    core.step(from("n1", vote_reply(1, true)));
    assert_eq!(core.role(), Role::Candidate);
    core.step(from("n2", vote_reply(1, true)));

    assert_eq!(core.role(), Role::Leader);
}

#[test]
fn a_vote_of_an_older_term_is_ignored() {
    let mut core = core(&["n1", "n2"]);
    tick_until_output(&mut core);
    tick_until_output(&mut core);
    assert_eq!(core.term(), 2);

    core.step(from("n1", vote_reply(1, true)));

    assert_eq!(core.role(), Role::Candidate);
}

#[test]
fn a_refusal_is_not_a_vote() {
    let mut core = core(&["n1", "n2"]);
    tick_until_output(&mut core);

    core.step(from("n1", vote_reply(1, false)));

    assert_eq!(core.role(), Role::Candidate);
}

#[test]
fn a_late_vote_leaves_a_leader_as_it_is() {
    let mut core = leader();

    let output = core.step(from("n2", vote_reply(1, true)));

    assert_eq!(output, Output::default());
    assert_eq!(core.log(), [entry(1, 1)]);
}

#[test]
fn a_split_vote_starts_a_new_term_with_a_new_timeout() {
    let mut timeouts = std::collections::BTreeSet::new();
    let mut core = core(&["n1", "n2"]);
    for term in 1..=20 {
        let (ticks, output) = tick_until_output(&mut core);
        assert_eq!(core.term(), term);
        assert_eq!(core.role(), Role::Candidate);
        assert_eq!(output.send.len(), 2);
        timeouts.insert(ticks);
    }
    assert!(timeouts.len() > 1, "drawn again: {timeouts:?}");
}

// A new leader

#[test]
fn a_new_leader_appends_a_no_op_of_its_term() {
    let mut core = Core::new(Config {
        log: vec![entry(1, 1), entry(2, 1)],
        term: 1,
        ..config("n0", &["n1", "n2"])
    });
    tick_until_output(&mut core);

    let output = core.step(from("n1", vote_reply(2, true)));

    assert_eq!(output.entries, [entry(3, 2)]);
    assert_eq!(core.log(), [entry(1, 1), entry(2, 1), entry(3, 2)]);
}

#[test]
fn a_new_leader_sends_its_first_heartbeat_at_once() {
    let mut core = core(&["n1", "n2"]);
    tick_until_output(&mut core);

    let output = core.step(from("n1", vote_reply(1, true)));

    assert_eq!(
        output.send,
        ["n1", "n2"].map(|peer| (peer.to_string(), heartbeat(1, "n0")))
    );
}

#[test]
fn a_leader_of_an_earlier_term_starts_again_at_once() {
    let mut core = leader();
    core.step(Input::Tick);
    core.step(from("n1", heartbeat(2, "n1")));
    assert_eq!(core.role(), Role::Follower);
    tick_until_output(&mut core);

    let output = core.step(from("n1", vote_reply(3, true)));

    assert_eq!(output.send.len(), 2);
}

// 4, the heartbeats

#[test]
fn a_leader_sends_a_heartbeat_every_h_ticks() {
    let mut core = leader();

    for _ in 0..3 {
        let (ticks, output) = tick_until_output(&mut core);
        assert_eq!(ticks, H);
        assert_eq!(
            output.send,
            ["n1", "n2"].map(|peer| (peer.to_string(), heartbeat(1, "n0")))
        );
    }
}

#[test]
fn a_leader_never_times_out() {
    let mut core = leader();

    for _ in 0..10 * E {
        core.step(Input::Tick);
    }

    assert_eq!(core.role(), Role::Leader);
    assert_eq!(core.term(), 1);
}

#[test]
fn a_heartbeat_restarts_the_timer_and_names_the_leader() {
    let mut core = core(&["n1", "n2"]);

    for _ in 0..10 * E {
        for _ in 0..E - 1 {
            assert_eq!(core.step(Input::Tick), Output::default());
        }
        core.step(from("n1", heartbeat(1, "n1")));
    }

    assert_eq!(core.role(), Role::Follower);
    assert_eq!(core.leader().map(String::as_str), Some("n1"));
}

#[test]
fn a_candidate_follows_a_leader_of_its_term() {
    let mut core = core(&["n1", "n2"]);
    tick_until_output(&mut core);

    let output = core.step(from("n1", heartbeat(1, "n1")));

    assert_eq!(core.role(), Role::Follower);
    assert_eq!(
        core.vote().map(String::as_str),
        Some("n0"),
        "its vote stays"
    );
    assert_eq!(output.save, None);
    assert_eq!(
        output.send,
        [("n1".to_string(), Message::AppendReply { term: 1 })]
    );
}

#[test]
fn a_heartbeat_of_a_higher_term_saves_it() {
    let mut core = core(&["n1", "n2"]);

    let output = core.step(from("n1", heartbeat(3, "n1")));

    assert_eq!(output.save, Some(save(3, None)));
    assert_eq!(core.leader().map(String::as_str), Some("n1"));
}

#[test]
fn a_stale_leader_is_told_the_current_term_and_leaves_the_timer_running() {
    let mut untouched = Core::new(Config {
        term: 4,
        ..config("n0", &["n1", "n2"])
    });
    let (timeout, _) = tick_until_output(&mut untouched);
    let mut follower = Core::new(Config {
        term: 4,
        ..config("n0", &["n1", "n2"])
    });
    for _ in 1..timeout {
        follower.step(Input::Tick);
    }

    let output = follower.step(from("n1", heartbeat(3, "n1")));

    assert_eq!(
        output.send,
        [("n1".to_string(), Message::AppendReply { term: 4 })]
    );
    assert_eq!(follower.leader(), None);
    assert_ne!(follower.step(Input::Tick), Output::default());
}

#[test]
fn a_stale_leader_steps_down_on_the_reply() {
    let mut core = leader();

    let output = core.step(from("n1", Message::AppendReply { term: 4 }));

    assert_eq!(core.role(), Role::Follower);
    assert_eq!(output.save, Some(save(4, None)));
}

#[test]
fn a_reply_of_its_own_term_changes_nothing() {
    let mut core = leader();

    let output = core.step(from("n1", Message::AppendReply { term: 1 }));

    assert_eq!(core.role(), Role::Leader);
    assert_eq!(output, Output::default());
}
