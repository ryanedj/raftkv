// Protocol 4, the follower's side: steps 2 to 4.

use raft::Role;

use crate::common::{
    E, Input, Output, accepted, append, append_committing, command, core, entry, from, heartbeat,
    holding, log_of, refused_at, save, tick_until_output,
};

// 2. A leader of its term, or refuse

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
    assert_eq!(output.send, [("n1".to_string(), accepted(1, 0))]);
}

#[test]
fn a_candidate_follows_a_leader_of_its_term_even_when_it_refuses() {
    let mut core = core(&["n1", "n2"]);
    tick_until_output(&mut core);

    let output = core.step(from("n1", append(1, "n1", 5, 1, &[])));

    assert_eq!(output.send, [("n1".to_string(), refused_at(1, 5, 0, 0))]);
    assert_eq!(core.role(), Role::Follower);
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
    let mut untouched = holding(4, &[]);
    let (timeout, _) = tick_until_output(&mut untouched);
    let mut follower = holding(4, &[]);
    for _ in 1..timeout {
        follower.step(Input::Tick);
    }

    let output = follower.step(from("n1", heartbeat(3, "n1")));

    assert_eq!(output.send, [("n1".to_string(), refused_at(4, 0, 0, 0))]);
    assert_eq!(follower.leader(), None);
    assert_ne!(follower.step(Input::Tick), Output::default());
}

// 3. Check the entry before the new ones

#[test]
fn a_previous_index_of_0_always_matches() {
    let mut core = holding(3, &[3]);

    let output = core.step(from("n1", heartbeat(3, "n1")));

    assert_eq!(output.send, [("n1".to_string(), accepted(3, 0))]);
    assert_eq!(core.log(), [entry(1, 3)]);
}

#[test]
fn a_previous_entry_past_the_end_is_refused_with_the_hint() {
    let mut core = holding(1, &[1, 1]);

    let output = core.step(from("n1", append(2, "n1", 5, 2, &[entry(6, 2)])));

    assert_eq!(output.send, [("n1".to_string(), refused_at(2, 5, 2, 1))]);
    assert_eq!(output.entries, []);
    assert_eq!(core.log(), log_of(&[1, 1]));
}

#[test]
fn the_hint_skips_the_followers_entries_of_a_larger_term() {
    let mut core = holding(3, &[1, 1, 2, 2, 2, 2]);

    let output = core.step(from("n1", append(4, "n1", 6, 1, &[entry(7, 4)])));

    // Its entries at 3 to 6 are of term 2, more than the request's 1 so nothing there can match
    assert_eq!(output.send, [("n1".to_string(), refused_at(4, 6, 2, 1))]);
}

#[test]
fn a_previous_entry_of_another_term_is_refused_by_a_follower_that_keeps_following() {
    let (timeout, _) = tick_until_output(&mut holding(1, &[1, 1]));
    let mut core = holding(1, &[1, 1]);
    for _ in 1..timeout {
        core.step(Input::Tick);
    }

    let output = core.step(from("n1", append(3, "n1", 2, 2, &[entry(3, 3)])));

    assert_eq!(output.send, [("n1".to_string(), refused_at(3, 2, 2, 1))]);
    assert_eq!(core.log(), log_of(&[1, 1]));
    assert_eq!(core.leader().map(String::as_str), Some("n1"));
    assert_eq!(
        core.step(Input::Tick),
        Output::default(),
        "its timer restarted"
    );
}

// 4. Keep what matches, replace what conflicts

#[test]
fn new_entries_are_appended_and_asked_to_be_saved() {
    let mut core = core(&["n1", "n2"]);
    let entries = [command(1, 1, 7), command(2, 1, 8)];

    let output = core.step(from("n1", append(1, "n1", 0, 0, &entries)));

    assert_eq!(core.log(), entries);
    assert_eq!(output.entries, entries);
    assert_eq!(output.send, [("n1".to_string(), accepted(1, 2))]);
}

#[test]
fn the_same_request_again_changes_nothing() {
    let mut core = core(&["n1", "n2"]);
    let entries = [command(1, 1, 7), command(2, 1, 8)];
    core.step(from("n1", append(1, "n1", 0, 0, &entries)));

    let output = core.step(from("n1", append(1, "n1", 0, 0, &entries)));

    assert_eq!(core.log(), entries);
    assert_eq!(output.entries, []);
    assert_eq!(output.send, [("n1".to_string(), accepted(1, 2))]);
}

#[test]
fn a_late_shorter_request_keeps_what_follows_it() {
    let mut core = holding(1, &[1, 1, 1]);

    let output = core.step(from("n1", append(1, "n1", 0, 0, &[entry(1, 1)])));

    assert_eq!(core.log(), log_of(&[1, 1, 1]));
    assert_eq!(output.entries, []);
    assert_eq!(output.send, [("n1".to_string(), accepted(1, 1))]);
}

#[test]
fn a_heartbeat_acknowledges_only_its_previous_index() {
    let mut core = holding(1, &[1, 1, 1]);

    let output = core.step(from("n1", append(1, "n1", 1, 1, &[])));

    assert_eq!(core.log(), log_of(&[1, 1, 1]));
    assert_eq!(output.send, [("n1".to_string(), accepted(1, 1))]);
}

#[test]
fn a_conflict_replaces_from_that_entry_on() {
    let mut core = holding(1, &[1, 1, 1]);

    let output = core.step(from(
        "n1",
        append(2, "n1", 1, 1, &[entry(2, 1), entry(3, 2), entry(4, 2)]),
    ));

    assert_eq!(core.log(), log_of(&[1, 1, 2, 2]));
    assert_eq!(output.entries, [entry(3, 2), entry(4, 2)], "the new part");
    assert_eq!(output.send, [("n1".to_string(), accepted(2, 4))]);
}

#[test]
fn a_conflict_drops_what_follows_it_even_past_the_request() {
    let mut core = holding(1, &[1, 1, 1, 1]);

    let output = core.step(from("n1", append(2, "n1", 1, 1, &[entry(2, 2)])));

    assert_eq!(core.log(), log_of(&[1, 2]));
    assert_eq!(output.entries, [entry(2, 2)]);
    assert_eq!(output.send, [("n1".to_string(), accepted(2, 2))]);
}

#[test]
fn a_follower_commits_up_to_the_leaders_commit_index() {
    let mut core = core(&["n1", "n2"]);
    let entries = [command(1, 1, 7), command(2, 1, 8), command(3, 1, 9)];

    let output = core.step(from("n1", append_committing(1, "n1", 0, 0, &entries, 2)));

    assert_eq!(output.committed, [command(1, 1, 7), command(2, 1, 8)]);
    assert_eq!(core.commit_index(), 2);
}

#[test]
fn a_follower_commits_no_further_than_the_last_new_entry() {
    let mut core = holding(1, &[1, 1, 1]);

    let output = core.step(from("n1", append_committing(1, "n1", 1, 1, &[], 3)));

    assert_eq!(output.committed, [entry(1, 1)]);
    assert_eq!(core.commit_index(), 1);
}

#[test]
fn a_late_request_cant_move_the_commit_index_back() {
    let mut core = holding(1, &[1, 1, 1]);
    core.step(from("n1", append_committing(1, "n1", 2, 1, &[], 2)));

    let output = core.step(from("n1", append_committing(1, "n1", 1, 1, &[], 1)));

    assert_eq!(output.committed, []);
    assert_eq!(core.commit_index(), 2);
}

#[test]
fn a_refused_request_commits_nothing() {
    let mut core = holding(1, &[1, 1]);

    let output = core.step(from("n1", append_committing(1, "n1", 5, 1, &[], 2)));

    assert_eq!(output.committed, []);
    assert_eq!(core.commit_index(), 0);
}
