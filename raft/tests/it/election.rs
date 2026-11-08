// Protocol 3, step by step.

use raft::{Role, Term};

use crate::common::{
    Config, Core, E, Input, Message, Output, config, core, entry, from, heartbeat, leader, save,
    tick_until_output, vote_reply,
};

fn request_vote(term: Term, candidate: &str, last_index: u64, last_term: Term) -> Message {
    Message::RequestVote {
        term,
        candidate: candidate.to_string(),
        last_index,
        last_term,
    }
}

fn granted(output: &Output) -> bool {
    match output.send.as_slice() {
        [(_, Message::VoteReply { granted, .. })] => *granted,
        other => panic!("expected one vote reply, got {other:?}"),
    }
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
