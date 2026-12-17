// Protocol 9, step by step.

use raft::{AppendEntries, AppendReply, InstallSnapshot, ReadIndex, ReadIndexReply, Role};

use crate::common::{
    Core, H, Input, Message, Output, accepted, acknowledged_leader, append, append_committing,
    config, core, entry, follower, from, heartbeat, holding, in_round, install_snapshot, leader,
    leader_of, leader_with_n1_behind_the_snapshot, refused, refused_at, sent_to_n1, snapshot,
    tick_until_output, to_both,
};

fn read_index(term: u64, id: u64) -> Message {
    Message::ReadIndex(ReadIndex { term, id })
}

fn read_index_reply(term: u64, id: u64, index: u64) -> Message {
    Message::ReadIndexReply(ReadIndexReply { term, id, index })
}

/// The id a follower asked its leader under, from the step that took the read.
fn asked_id(output: &Output) -> u64 {
    match output.send.as_slice() {
        [(_, Message::ReadIndex(ReadIndex { id, .. }))] => *id,
        other => panic!("one ReadIndex was expected, got {other:?}"),
    }
}

// 1. Not leading: ask the leader for a read index

#[test]
fn a_follower_that_knows_no_leader_refuses_a_read() {
    let mut core = core(&["n1", "n2"]);

    let output = core.step(Input::Read(7));

    assert_eq!(output.reads_refused, [7]);
    assert_eq!(output.send, []);
}

#[test]
fn a_follower_asks_its_leader_under_an_id_of_each_read() {
    let mut core = follower();

    let first = core.step(Input::Read(7));
    let second = core.step(Input::Read(8));

    assert_eq!(
        first.send,
        [("n1".to_string(), read_index(1, asked_id(&first)))]
    );
    assert_ne!(asked_id(&first), asked_id(&second));
}

// 2. The read waits for the next round

#[test]
fn a_read_waits_for_a_round_the_leader_sent_after_it() {
    let mut core = leader();

    assert_eq!(core.step(Input::Read(7)), Output::default());

    // n1 echoes round 1, sent before the read: the no-op commits, the read isn't confirmed
    let output = core.step(from("n1", in_round(1, accepted(1, 1))));
    assert_eq!(output.reads_ready, []);
    core.step(Input::Tick);
    let output = core.step(from("n2", in_round(2, accepted(1, 1))));
    assert_eq!(output.reads_ready, [7]);
}

#[test]
fn a_read_waits_for_the_no_op_to_commit() {
    let mut core = leader();
    core.step(Input::Read(7));
    core.step(Input::Tick);

    // A refusal of the leader's term confirms the round, but the no-op isn't committed
    let output = core.step(from("n1", in_round(2, refused(1, 0, 0))));
    assert_eq!(output.reads_ready, []);
    let output = core.step(from("n1", in_round(2, accepted(1, 1))));
    assert_eq!(output.reads_ready, [7]);
}

#[test]
fn a_read_waits_for_the_entries_of_earlier_terms_through_the_no_op() {
    // Its no-op is at index 4
    let mut core = leader_of(2, &[1, 1, 1]);
    core.step(Input::Read(7));
    core.step(Input::Tick);

    // Entries of an older term don't commit by counting
    let output = core.step(from("n1", in_round(2, accepted(2, 3))));
    assert_eq!(output.reads_ready, []);
    let output = core.step(from("n1", in_round(2, accepted(2, 4))));
    assert_eq!(output.reads_ready, [7]);
}

#[test]
fn a_leader_with_a_commit_needs_only_a_confirmed_round() {
    let mut core = acknowledged_leader();
    core.step(Input::Read(7));
    core.step(Input::Tick);

    let output = core.step(from("n2", in_round(2, refused(1, 1, 1))));

    assert_eq!(output.reads_ready, [7]);
}

#[test]
fn reads_queued_before_one_round_are_released_together() {
    let mut core = acknowledged_leader();
    core.step(Input::Read(7));
    core.step(Input::Read(8));
    core.step(Input::Tick);

    let output = core.step(from("n1", in_round(2, accepted(1, 1))));

    assert_eq!(output.reads_ready, [7, 8]);
}

#[test]
fn a_leader_answers_a_followers_read_with_its_index() {
    let mut core = acknowledged_leader();
    assert_eq!(core.step(from("n1", read_index(1, 55))), Output::default());
    core.step(Input::Tick);

    let output = core.step(from("n2", in_round(2, accepted(1, 1))));

    assert_eq!(
        output.send,
        [("n1".to_string(), read_index_reply(1, 55, 1))]
    );
    assert_eq!(output.reads_ready, []);
}

#[test]
fn a_read_index_of_another_term_or_sent_to_a_follower_is_dropped() {
    let mut leader = leader();
    let mut follower = follower();

    assert_eq!(leader.step(from("n1", read_index(0, 5))), Output::default());
    assert_eq!(
        follower.step(from("n2", read_index(1, 5))),
        Output::default()
    );
}

#[test]
fn a_single_node_answers_a_read_at_once() {
    let mut core = Core::new(config("n0", &[]));
    tick_until_output(&mut core);
    assert_eq!(core.role(), Role::Leader);

    let output = core.step(Input::Read(7));

    assert_eq!(output.reads_ready, [7]);
}

// 3. Send every follower the next round

#[test]
fn a_tick_with_a_read_waiting_sends_every_follower_a_round() {
    let mut core = acknowledged_leader();
    // The commit made both followers due at round 2, then nothing is due
    core.step(Input::Tick);
    assert_eq!(core.step(Input::Tick).send, []);
    core.step(Input::Read(7));

    let output = core.step(Input::Tick);

    assert_eq!(
        output.send,
        to_both(&in_round(4, append_committing(1, "n0", 1, 1, &[], 1)))
    );
}

// 3. A follower behind the snapshot

/// The leader with n1 behind the snapshot, its no-op (7) committed with n2.
fn leader_with_a_commit_and_n1_behind_the_snapshot() -> Core {
    let mut core = leader_with_n1_behind_the_snapshot();
    core.step(from("n2", in_round(1, accepted(2, 7))));
    core
}

#[test]
fn a_tick_with_a_read_waiting_sends_a_follower_behind_the_snapshot_an_empty_request_at_it() {
    let mut core = leader_with_a_commit_and_n1_behind_the_snapshot();
    core.step(Input::Read(7));

    let output = core.step(Input::Tick);

    // Not a snapshot: it isn't due
    assert_eq!(
        sent_to_n1(&output),
        [&in_round(2, append_committing(2, "n0", 5, 1, &[], 7))]
    );
}

#[test]
fn a_refusal_echoing_the_round_confirms_a_read_and_leaves_the_follower_in_the_snapshot() {
    let mut core = leader_with_a_commit_and_n1_behind_the_snapshot();
    core.step(Input::Read(7));
    core.step(Input::Tick);

    // n1 holds nothing at index 5
    let output = core.step(from("n1", in_round(2, refused_at(2, 5, 0, 0))));
    assert_eq!(output.reads_ready, [7]);

    // Its snapshot still goes at the third tick since the last one, and not before
    assert_eq!(sent_to_n1(&core.step(Input::Tick)), [] as [&Message; 0]);
    let output = core.step(Input::Tick);
    assert!(matches!(
        sent_to_n1(&output).as_slice(),
        [Message::InstallSnapshot(InstallSnapshot { round: 4, .. })]
    ));
}

#[test]
fn an_acceptance_moves_the_follower_past_the_snapshot() {
    let mut core = leader_with_a_commit_and_n1_behind_the_snapshot();
    core.step(Input::Read(7));
    core.step(Input::Tick);

    let output = core.step(from("n1", in_round(2, accepted(2, 5))));
    assert_eq!(output.reads_ready, [7]);

    // The entries after the snapshot go next
    let output = core.step(Input::Tick);
    assert!(matches!(
        sent_to_n1(&output).as_slice(),
        [Message::AppendEntries(AppendEntries { previous_index: 5, entries, .. })]
            if entries.len() == 2
    ));
}

#[test]
fn without_a_read_a_follower_behind_the_snapshot_hears_nothing_between_snapshots() {
    let mut core = leader_with_a_commit_and_n1_behind_the_snapshot();

    for _ in 1..H {
        assert_eq!(sent_to_n1(&core.step(Input::Tick)), [] as [&Message; 0]);
    }
    assert!(matches!(
        sent_to_n1(&core.step(Input::Tick)).as_slice(),
        [Message::InstallSnapshot(InstallSnapshot { .. })]
    ));
}

// 5. Refuse: a read changes nothing

#[test]
fn a_leader_that_steps_down_refuses_its_own_reads_and_replies_to_no_follower() {
    let mut core = acknowledged_leader();
    core.step(Input::Read(7));
    core.step(from("n1", read_index(1, 55)));

    let output = core.step(from("n2", heartbeat(2, "n2")));

    assert_eq!(output.reads_refused, [7]);
    assert!(
        !output
            .send
            .iter()
            .any(|(_, message)| matches!(message, Message::ReadIndexReply(_)))
    );
    // Its late replies of the old term change nothing
    assert_eq!(
        core.step(from("n1", in_round(2, accepted(1, 1)))),
        Output::default()
    );
}

// 6. Answer once this node has applied through the index

#[test]
fn a_follower_answers_once_its_commit_index_reaches_the_leaders_index() {
    let mut core = follower();
    let id = asked_id(&core.step(Input::Read(7)));

    // The leader's index is 1 and this node has committed nothing
    let output = core.step(from("n1", read_index_reply(1, id, 1)));
    assert_eq!(output, Output::default());

    let output = core.step(from(
        "n1",
        append_committing(1, "n1", 0, 0, &[entry(1, 1)], 1),
    ));
    assert_eq!(output.reads_ready, [7]);
    assert_eq!(output.committed, [entry(1, 1)]);
}

#[test]
fn a_follower_that_holds_the_index_answers_at_once() {
    let mut core = follower();
    let id = asked_id(&core.step(Input::Read(7)));

    let output = core.step(from("n1", read_index_reply(1, id, 0)));

    assert_eq!(output.reads_ready, [7]);
}

#[test]
fn an_installed_snapshot_that_reaches_the_index_releases_the_read() {
    let mut core = follower();
    let id = asked_id(&core.step(Input::Read(7)));
    core.step(from("n1", read_index_reply(1, id, 5)));

    let output = core.step(from("n1", install_snapshot(1, "n1", snapshot(5, 1))));

    assert_eq!(output.reads_ready, [7]);
}

#[test]
fn a_reply_that_arrives_twice_answers_once() {
    let mut core = follower();
    let id = asked_id(&core.step(Input::Read(7)));
    core.step(from("n1", read_index_reply(1, id, 0)));

    let output = core.step(from("n1", read_index_reply(1, id, 0)));

    assert_eq!(output, Output::default());
}

#[test]
fn a_term_change_refuses_the_reads_waiting_for_a_leader() {
    let mut core = follower();
    let asked = asked_id(&core.step(Input::Read(7)));
    let indexed = asked_id(&core.step(Input::Read(8)));
    core.step(from("n1", read_index_reply(1, indexed, 9)));

    let output = core.step(from("n2", heartbeat(2, "n2")));

    assert_eq!(output.reads_refused, [7, 8]);
    // The reply of the old term finds nothing waiting
    let output = core.step(from("n1", read_index_reply(1, asked, 0)));
    assert_eq!(output, Output::default());
}

#[test]
fn a_candidate_refuses_the_reads_waiting_for_a_leader() {
    let mut core = follower();
    core.step(Input::Read(7));

    let (_, output) = tick_until_output(&mut core);

    assert_eq!(output.reads_refused, [7]);
}

// A refusal of a passed term says nothing of its sender's leadership now

#[test]
fn a_refusal_of_a_request_of_the_same_term_echoes_its_round() {
    // Holds one entry, so a request after the third doesn't match
    let mut core = holding(5, &[1]);

    let output = core.step(from("n1", in_round(70, append(5, "n1", 3, 1, &[]))));

    assert!(matches!(
        output.send.as_slice(),
        [(
            _,
            Message::AppendReply(AppendReply {
                term: 5,
                round: 70,
                ..
            })
        )]
    ));
}

#[test]
fn a_refusal_of_a_request_of_a_passed_term_echoes_round_0() {
    // The sender may win term 5 later, and a late reply must not confirm a round of its term 3
    let mut core = holding(5, &[1]);

    let output = core.step(from("n1", in_round(70, append(3, "n1", 0, 0, &[]))));

    assert!(matches!(
        output.send.as_slice(),
        [(
            _,
            Message::AppendReply(AppendReply {
                term: 5,
                round: 0,
                ..
            })
        )]
    ));
}

#[test]
fn a_refusal_of_a_snapshot_of_a_passed_term_echoes_round_0() {
    let mut core = holding(5, &[1]);

    let output = core.step(from(
        "n1",
        in_round(70, install_snapshot(3, "n1", snapshot(5, 3))),
    ));

    assert!(matches!(
        output.send.as_slice(),
        [(
            _,
            Message::AppendReply(AppendReply {
                term: 5,
                round: 0,
                ..
            })
        )]
    ));
}

// A leader paused past a newer term

#[test]
fn a_paused_leader_never_answers_after_a_newer_term() {
    let mut core = acknowledged_leader();
    core.step(Input::Read(7));
    core.step(Input::Tick);

    // It resumes to find term 2 elected, and the round's replies arrive late
    let output = core.step(from("n1", heartbeat(2, "n1")));
    assert_eq!(output.reads_refused, [7]);
    for follower in ["n1", "n2"] {
        let late = core.step(from(follower, in_round(2, accepted(1, 1))));
        assert_eq!(late, Output::default());
    }
}
