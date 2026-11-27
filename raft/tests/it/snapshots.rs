// Protocol 8's snapshots, and Figure 13's receiver rules 6 and 7.

use raft::Role;

use crate::common::{
    Config, Core, H, Input, Message, Snapshot, accepted, append, append_committing, config, entry,
    from, holding, refused_at, save, tick_until_output, vote_reply,
};

fn snapshot(last_index: u64, last_term: u64) -> Snapshot {
    Snapshot {
        last_index,
        last_term,
        data: vec![last_index],
    }
}

fn install_snapshot(term: u64, leader: &str, snapshot: Snapshot) -> Message {
    Message::InstallSnapshot {
        term,
        leader: leader.to_string(),
        snapshot,
    }
}

/// A follower holding five entries of term 1, committed through the fourth.
fn follower_committed_through_4() -> Core {
    let mut core = holding(1, &[1, 1, 1, 1, 1]);
    core.step(from("n1", append_committing(1, "n1", 5, 1, &[], 4)));
    assert_eq!(core.commit_index(), 4);
    core
}

// 4. A leader of its term, or refuse

#[test]
fn a_snapshot_from_an_older_term_is_refused_with_a_hint() {
    let mut core = holding(3, &[1]);

    let output = core.step(from("n1", install_snapshot(2, "n1", snapshot(5, 2))));

    assert_eq!(output.install, None);
    assert_eq!(output.send, [("n1".to_string(), refused_at(3, 5, 1, 1))]);
    assert_eq!(core.log().len(), 1);
    assert_eq!(core.snapshot(), None);
}

#[test]
fn a_snapshot_from_a_leader_of_its_term_resets_the_election_timer_and_names_the_leader() {
    let mut core = holding(1, &[1]);
    for _ in 0..5 {
        core.step(Input::Tick);
    }

    core.step(from("n1", install_snapshot(1, "n1", snapshot(5, 1))));

    assert_eq!(core.leader(), Some(&"n1".to_string()));
    assert_eq!(core.role(), Role::Follower);
}

// 5. Nothing new: keep its own state

#[test]
fn a_snapshot_older_than_the_commit_index_changes_nothing() {
    let mut core = holding(1, &[1, 1, 1]);
    core.step(from("n1", append_committing(1, "n1", 3, 1, &[], 3)));

    let output = core.step(from("n1", install_snapshot(1, "n1", snapshot(2, 1))));

    assert_eq!(output.install, None);
    assert_eq!(output.send, [("n1".to_string(), accepted(1, 2))]);
    assert_eq!(core.log().len(), 3);
    assert_eq!(core.commit_index(), 3);
    assert_eq!(core.snapshot(), None);
}

// 6. Install it

#[test]
fn figure_13_rule_7_a_log_without_the_last_entry_is_discarded() {
    let mut core = holding(1, &[1, 1, 1]);

    let output = core.step(from("n1", install_snapshot(2, "n1", snapshot(5, 2))));

    assert_eq!(output.save, Some(save(2, None)));
    assert_eq!(output.install, Some(snapshot(5, 2)));
    assert_eq!(output.send, [("n1".to_string(), accepted(2, 5))]);
    assert_eq!(core.log(), []);
    assert_eq!(core.commit_index(), 5);
    assert_eq!(core.snapshot(), Some(&snapshot(5, 2)));
}

#[test]
fn figure_13_rule_7_a_log_holding_the_index_with_another_term_is_discarded() {
    // The Antithesis post's bug 3: a stale log that disagrees with the snapshot must not stay
    let mut core = holding(2, &[1, 1, 1, 1]);

    core.step(from("n1", install_snapshot(2, "n1", snapshot(3, 2))));

    assert_eq!(core.log(), []);
    assert_eq!(core.commit_index(), 3);
}

#[test]
fn figure_13_rule_6_the_entries_after_a_matching_last_entry_are_kept() {
    let mut core = holding(2, &[1, 1, 2, 2]);

    let output = core.step(from("n1", install_snapshot(2, "n1", snapshot(3, 2))));

    assert_eq!(output.install, Some(snapshot(3, 2)));
    assert_eq!(core.log(), [entry(4, 2)]);
    assert_eq!(core.commit_index(), 3);
    assert_eq!(output.committed, []);
}

#[test]
fn a_follower_that_installed_a_snapshot_accepts_the_entry_after_it() {
    let mut core = holding(1, &[1]);
    core.step(from("n1", install_snapshot(1, "n1", snapshot(5, 1))));

    let output = core.step(from("n1", append(1, "n1", 5, 1, &[entry(6, 1)])));

    assert_eq!(output.entries, [entry(6, 1)]);
    assert_eq!(output.send, [("n1".to_string(), accepted(1, 6))]);
    assert_eq!(core.log(), [entry(6, 1)]);
}

// 2. Compacted: drop the log the snapshot covers

#[test]
fn a_compacted_log_still_accepts_an_append_at_the_boundary() {
    let mut core = follower_committed_through_4();

    core.step(Input::Compacted(snapshot(4, 1)));
    let output = core.step(from("n1", append(1, "n1", 5, 1, &[entry(6, 1)])));

    assert_eq!(core.snapshot(), Some(&snapshot(4, 1)));
    assert_eq!(output.entries, [entry(6, 1)]);
    assert_eq!(output.send, [("n1".to_string(), accepted(1, 6))]);
    assert_eq!(core.log(), [entry(5, 1), entry(6, 1)]);
}

#[test]
fn an_append_whose_entries_the_snapshot_covers_adds_only_the_new_ones() {
    let mut core = follower_committed_through_4();
    core.step(Input::Compacted(snapshot(4, 1)));

    let output = core.step(from(
        "n1",
        append(
            1,
            "n1",
            2,
            1,
            &[entry(3, 1), entry(4, 1), entry(5, 1), entry(6, 1)],
        ),
    ));

    assert_eq!(output.entries, [entry(6, 1)]);
    assert_eq!(output.send, [("n1".to_string(), accepted(1, 6))]);
}

#[test]
fn a_snapshot_past_the_commit_index_is_not_taken() {
    let mut core = follower_committed_through_4();

    core.step(Input::Compacted(snapshot(5, 1)));

    assert_eq!(core.snapshot(), None);
    assert_eq!(core.log().len(), 5);
}

// A restart from a snapshot

#[test]
fn a_node_restarted_from_a_snapshot_starts_committed_through_it() {
    let core = Core::new(Config {
        term: 1,
        snapshot: Some(snapshot(5, 1)),
        ..config("n0", &["n1", "n2"])
    });

    assert_eq!(core.commit_index(), 5);
    assert_eq!(core.log(), []);
}

#[test]
fn a_snapshot_is_the_last_entry_when_the_log_after_it_is_empty() {
    let mut voter = Core::new(Config {
        term: 1,
        snapshot: Some(snapshot(5, 1)),
        ..config("n0", &["n1", "n2"])
    });
    let request = |last_index| Message::RequestVote {
        term: 2,
        candidate: "n1".to_string(),
        last_index,
        last_term: 1,
    };

    let behind = voter.step(from("n1", request(4)));
    let level = voter.step(from("n1", request(5)));

    assert_eq!(behind.send, [("n1".to_string(), vote_reply(2, false))]);
    assert_eq!(level.send, [("n1".to_string(), vote_reply(2, true))]);
}

// 3. The leader sends the snapshot to a follower behind it

#[test]
fn a_leader_sends_its_snapshot_to_a_follower_that_refuses_inside_it() {
    let mut core = Core::new(Config {
        term: 1,
        snapshot: Some(snapshot(5, 1)),
        log: vec![entry(6, 1)],
        ..config("n0", &["n1", "n2"])
    });
    tick_until_output(&mut core);
    core.step(from("n1", vote_reply(2, true)));
    assert_eq!(core.role(), Role::Leader);

    // n1 holds nothing: its refusal sends the leader's next index into the snapshot
    core.step(from("n1", refused_at(2, 6, 0, 0)));
    let mut sent = Vec::new();
    for _ in 0..H {
        sent.extend(core.step(Input::Tick).send);
    }

    let snapshots: Vec<_> = sent
        .iter()
        .filter(|(to, message)| to == "n1" && matches!(message, Message::InstallSnapshot { .. }))
        .collect();
    assert_eq!(
        snapshots,
        [&("n1".to_string(), install_snapshot(2, "n0", snapshot(5, 1)))]
    );

    // Its reply moves n1 on: the next request carries the entries after the snapshot
    core.step(from("n1", accepted(2, 5)));
    let output = core.step(Input::Tick);
    let to_n1: Vec<_> = output.send.iter().filter(|(to, _)| to == "n1").collect();
    assert_eq!(to_n1.len(), 1);
    assert!(matches!(
        to_n1.first(),
        Some((_, Message::AppendEntries { previous_index: 5, previous_term: 1, entries, .. }))
            if entries.len() == 2
    ));
}

#[test]
fn a_commit_does_not_make_a_follower_behind_the_snapshot_due() {
    let mut core = Core::new(Config {
        term: 1,
        snapshot: Some(snapshot(5, 1)),
        log: vec![entry(6, 1)],
        ..config("n0", &["n1", "n2"])
    });
    tick_until_output(&mut core);
    core.step(from("n1", vote_reply(2, true)));
    core.step(from("n1", refused_at(2, 6, 0, 0)));

    // n2 acknowledges the no-op, which commits it
    core.step(from("n2", accepted(2, 7)));
    assert_eq!(core.commit_index(), 7);

    // n2 is due at the next tick; n1 gets its snapshot only at its heartbeat
    let output = core.step(Input::Tick);
    assert!(output.send.iter().any(|(to, _)| to == "n2"));
    assert!(output.send.iter().all(|(to, _)| to != "n1"));
}
