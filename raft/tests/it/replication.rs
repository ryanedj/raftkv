// Protocol 4, step by step, and Figure 7 of the paper.

use raft::{Index, NodeId, Role, Term};

use crate::common::{
    Config, Core, E, H, Input, Message, Output, accepted, append, append_committing, command,
    config, core, entry, from, heartbeat, holding, leader, leader_of, log_of, refused, refused_at,
    save, tick_until_output, vote_reply,
};

fn to_both(message: &Message) -> [(NodeId, Message); 2] {
    ["n1", "n2"].map(|peer| (peer.to_string(), message.clone()))
}

/// A leader of term 1 whose followers hold its no-op.
fn acknowledged_leader() -> Core {
    let mut core = leader();
    core.step(from("n1", accepted(1, 1)));
    core.step(from("n2", accepted(1, 1)));
    core
}

/// The previous index of what the next tick sends this peer.
fn previous_index_sent_to(core: &mut Core, peer: &str) -> Index {
    let sent = core.step(Input::Tick).send;
    sent.iter()
        .find_map(|(to, message)| match message {
            Message::AppendEntries { previous_index, .. } if to == peer => Some(*previous_index),
            _ => None,
        })
        .expect("a request to this peer")
}

// 1. Send each follower what it lacks

#[test]
fn a_new_leader_sends_its_no_op_at_once() {
    let mut core = core(&["n1", "n2"]);
    tick_until_output(&mut core);

    let output = core.step(from("n1", vote_reply(1, true)));

    assert_eq!(output.send, to_both(&append(1, "n0", 0, 0, &[entry(1, 1)])));
}

#[test]
fn a_new_leader_starts_after_its_last_entry() {
    let mut core = holding(3, &[1, 3]);
    tick_until_output(&mut core);

    let output = core.step(from("n1", vote_reply(4, true)));

    assert_eq!(output.send, to_both(&append(4, "n0", 2, 3, &[entry(3, 4)])));
}

#[test]
fn what_isnt_acknowledged_goes_again_on_each_tick() {
    let mut core = leader();

    for _ in 0..2 * H {
        assert_eq!(
            core.step(Input::Tick).send,
            to_both(&append(1, "n0", 0, 0, &[entry(1, 1)]))
        );
    }
}

#[test]
fn each_follower_gets_what_it_lacks() {
    let mut core = leader();
    core.step(from("n1", accepted(1, 1)));

    let output = core.step(Input::Tick);

    // n1 holds the entry already, and still gets the commit index it just made
    assert_eq!(
        output.send,
        [
            ("n1".to_string(), append_committing(1, "n0", 1, 1, &[], 1)),
            (
                "n2".to_string(),
                append_committing(1, "n0", 0, 0, &[entry(1, 1)], 1)
            )
        ]
    );
}

#[test]
fn a_commit_makes_every_follower_due_at_the_next_tick() {
    let mut core = leader();
    core.step(from("n1", accepted(1, 1)));

    let (ticks, output) = tick_until_output(&mut core);

    assert_eq!(ticks, 1);
    assert_eq!(output.send.len(), 2);
}

#[test]
fn proposals_between_two_ticks_share_one_message() {
    let mut core = acknowledged_leader();

    assert_eq!(core.step(Input::Propose(7)).send, []);
    assert_eq!(core.step(Input::Propose(8)).send, []);
    let output = core.step(Input::Tick);

    assert_eq!(
        output.send,
        to_both(&append_committing(
            1,
            "n0",
            1,
            1,
            &[command(2, 1, 7), command(3, 1, 8)],
            1
        ))
    );
}

#[test]
fn a_leader_sends_a_heartbeat_every_h_ticks() {
    let mut core = acknowledged_leader();
    // The commit made both followers due at the next tick, whatever H
    assert_eq!(
        core.step(Input::Tick).send,
        to_both(&append_committing(1, "n0", 1, 1, &[], 1))
    );

    for _ in 0..3 {
        let (ticks, output) = tick_until_output(&mut core);
        assert_eq!(ticks, H);
        assert_eq!(
            output.send,
            to_both(&append_committing(1, "n0", 1, 1, &[], 1))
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

// Propose

#[test]
fn a_leader_appends_a_proposal_with_its_term_and_asks_to_save_it() {
    let mut core = leader();

    let output = core.step(Input::Propose(7));

    assert_eq!(output.entries, [command(2, 1, 7)]);
    assert_eq!(core.log(), [entry(1, 1), command(2, 1, 7)]);
}

#[test]
fn a_follower_and_a_candidate_ignore_a_proposal() {
    let mut follower = core(&["n1", "n2"]);
    let mut candidate = core(&["n1", "n2"]);
    tick_until_output(&mut candidate);

    for core in [&mut follower, &mut candidate] {
        assert_eq!(core.step(Input::Propose(7)), Output::default());
        assert_eq!(core.log(), []);
    }
}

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

// 5. Take the reply into account

#[test]
fn an_acceptance_moves_next_forward() {
    let mut core = leader_of(2, &[1, 1, 1]);
    core.step(from("n1", refused(2, 3, 0)));
    assert_eq!(previous_index_sent_to(&mut core, "n1"), 0);

    core.step(from("n1", accepted(2, 2)));

    assert_eq!(previous_index_sent_to(&mut core, "n1"), 2);
}

#[test]
fn a_late_lower_acceptance_cant_move_next_back() {
    let mut core = leader_of(2, &[1, 1, 1]);
    core.step(from("n1", accepted(2, 2)));

    core.step(from("n1", accepted(2, 1)));

    assert_eq!(previous_index_sent_to(&mut core, "n1"), 3);
}

#[test]
fn a_late_lower_acceptance_cant_move_match_back() {
    let mut core = leader_of(2, &[1, 1, 1]);
    core.step(from("n1", accepted(2, 3)));
    core.step(from("n1", refused(2, 3, 0)));

    core.step(from("n1", accepted(2, 1)));

    assert_eq!(previous_index_sent_to(&mut core, "n1"), 3);
}

#[test]
fn a_leader_elected_again_forgets_what_followers_held() {
    let mut core = leader_of(2, &[1, 1, 1]);
    core.step(from("n1", accepted(2, 4)));
    core.step(from("n2", heartbeat(3, "n2")));
    tick_until_output(&mut core);
    core.step(from("n2", vote_reply(4, true)));
    core.step(from("n1", refused(4, 4, 0)));

    core.step(from("n1", accepted(4, 1)));

    assert_eq!(previous_index_sent_to(&mut core, "n1"), 1);
}

#[test]
fn a_leader_elected_again_starts_after_its_last_entry() {
    let mut core = leader_of(2, &[1, 1, 1]);
    core.step(from("n1", refused(2, 3, 0)));
    core.step(from("n2", heartbeat(3, "n2")));
    tick_until_output(&mut core);

    let output = core.step(from("n2", vote_reply(4, true)));

    assert_eq!(output.send, to_both(&append(4, "n0", 4, 2, &[entry(5, 4)])));
}

#[test]
fn a_refusal_lowers_next_by_one_and_resends_at_the_next_tick() {
    let mut core = leader_of(2, &[1, 1, 1]);

    let output = core.step(from("n1", refused(2, 3, 9)));

    assert_eq!(output, Output::default());
    assert_eq!(previous_index_sent_to(&mut core, "n1"), 2);
}

#[test]
fn the_hint_jumps_over_what_the_follower_lacks() {
    let mut core = leader_of(2, &[1, 1, 1, 1, 1]);

    core.step(from("n1", refused(2, 5, 1)));

    assert_eq!(previous_index_sent_to(&mut core, "n1"), 1);
}

#[test]
fn the_leader_skips_its_entries_of_a_larger_term_than_the_hint() {
    let mut core = leader_of(5, &[1, 1, 2, 2, 3, 3, 3]);

    // The follower holds term 2 at index 6, and the leader term 3 at 6 and 5, so neither can match
    core.step(from("n1", refused_at(5, 7, 6, 2)));

    assert_eq!(previous_index_sent_to(&mut core, "n1"), 4);
}

#[test]
fn a_refusal_of_an_earlier_next_is_ignored() {
    let mut core = leader_of(2, &[1, 1, 1, 1, 1]);
    core.step(from("n1", refused(2, 5, 4)));
    assert_eq!(previous_index_sent_to(&mut core, "n1"), 4);

    core.step(from("n1", refused(2, 5, 0)));

    assert_eq!(previous_index_sent_to(&mut core, "n1"), 4);
}

#[test]
fn next_stays_at_least_1() {
    let mut core = leader_of(2, &[]);
    assert_eq!(previous_index_sent_to(&mut core, "n1"), 0);

    core.step(from("n1", refused(2, 0, 0)));

    assert_eq!(previous_index_sent_to(&mut core, "n1"), 0);
}

#[test]
fn a_reply_of_an_older_term_is_ignored() {
    let mut core = leader_of(3, &[1, 1, 1]);

    core.step(from("n1", accepted(2, 4)));
    core.step(from("n1", refused(2, 3, 0)));

    assert_eq!(previous_index_sent_to(&mut core, "n1"), 3);
}

#[test]
fn a_reply_changes_nothing_on_a_node_that_no_longer_leads() {
    let mut core = leader();
    core.step(from("n1", append(2, "n1", 1, 1, &[entry(2, 2)])));

    let output = core.step(from("n1", accepted(2, 2)));

    assert_eq!(output, Output::default());
}

#[test]
fn a_stale_leader_steps_down_on_the_reply() {
    let mut core = leader();

    let output = core.step(from("n1", refused(4, 0, 0)));

    assert_eq!(core.role(), Role::Follower);
    assert_eq!(output.save, Some(save(4, None)));
}

#[test]
fn an_acknowledgement_sends_nothing_by_itself() {
    let mut core = leader();

    let output = core.step(from("n1", accepted(1, 1)));

    assert_eq!(core.role(), Role::Leader);
    assert_eq!(output.send, []);
    assert_eq!(output.entries, []);
}

// Figure 7: a leader of term 8 and each of its possible followers

#[test]
fn a_new_leader_brings_each_follower_of_figure_7_in_line() {
    let followers: [&[Term]; 6] = [
        &[1, 1, 1, 4, 4, 5, 5, 6, 6],
        &[1, 1, 1, 4],
        &[1, 1, 1, 4, 4, 5, 5, 6, 6, 6, 6],
        &[1, 1, 1, 4, 4, 5, 5, 6, 6, 6, 7, 7],
        &[1, 1, 1, 4, 4, 4, 4],
        &[1, 1, 1, 2, 2, 2, 3, 3, 3, 3, 3],
    ];

    for terms in followers {
        let mut leader = leader_of(8, &[1, 1, 1, 4, 4, 5, 5, 6, 6, 6]);
        let mut follower = Core::new(Config {
            term: 7,
            log: log_of(terms),
            ..config("n1", &["n0", "n2"])
        });

        for _ in 0..terms.len() + 1 {
            for (to, request) in leader.step(Input::Tick).send {
                if to == "n1" {
                    for (_, reply) in follower.step(from("n0", request)).send {
                        leader.step(from("n1", reply));
                    }
                }
            }
        }

        assert_eq!(follower.log(), leader.log(), "follower {terms:?}");
    }
}
