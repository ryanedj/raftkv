// Protocol 5 step by step, and Figure 8 of the paper.

use raft::{Role, Term};

use crate::common::{
    Config, Core, Input, Message, Output, accepted, append, command, config, core, entry, from,
    heartbeat, leader, leader_of, tick_until_output, vote_reply,
};

/// A leader of term 1 among five nodes, with `proposals` commands appended.
fn leader_of_five(proposals: u64) -> Core {
    let mut core = Core::new(config("n0", &["n1", "n2", "n3", "n4"]));
    tick_until_output(&mut core);
    core.step(from("n1", vote_reply(1, true)));
    core.step(from("n2", vote_reply(1, true)));
    assert_eq!(core.role(), Role::Leader);
    for value in 0..proposals {
        core.step(Input::Propose(value));
    }
    core
}

// 1. The highest index held by a majority, the leader included

#[test]
fn one_acknowledgement_commits_on_3_nodes() {
    let mut core = leader();

    let output = core.step(from("n1", accepted(1, 1)));

    assert_eq!(output.committed, [entry(1, 1)]);
    assert_eq!(core.commit_index(), 1);
}

#[test]
fn it_takes_two_acknowledgements_on_5_nodes() {
    let mut core = leader_of_five(0);

    assert_eq!(core.step(from("n1", accepted(1, 1))).committed, []);
    let output = core.step(from("n2", accepted(1, 1)));

    assert_eq!(output.committed, [entry(1, 1)]);
}

#[test]
fn the_highest_index_a_majority_holds_is_committed() {
    let mut core = leader_of_five(4);

    assert_eq!(core.step(from("n1", accepted(1, 5))).committed, []);
    let output = core.step(from("n2", accepted(1, 3)));
    assert_eq!(
        output.committed,
        [entry(1, 1), command(2, 1, 0), command(3, 1, 1)]
    );
    let output = core.step(from("n3", accepted(1, 4)));

    assert_eq!(output.committed, [command(4, 1, 2)]);
    assert_eq!(core.commit_index(), 4);
}

#[test]
fn a_repeated_acknowledgement_commits_nothing_twice() {
    let mut core = leader();
    core.step(from("n1", accepted(1, 1)));

    let output = core.step(from("n1", accepted(1, 1)));

    assert_eq!(output.committed, []);
    assert_eq!(core.commit_index(), 1);
}

// 2. Commit it only if it's of the leader's own term

#[test]
fn an_entry_of_an_older_term_isnt_committed_by_counting() {
    let mut core = leader_of(2, &[1, 1, 1]);

    let output = core.step(from("n1", accepted(2, 3)));

    assert_eq!(output.committed, []);
    assert_eq!(core.commit_index(), 0);
}

#[test]
fn an_entry_of_the_leaders_term_commits_the_older_ones_before_it() {
    let mut core = leader_of(2, &[1, 1, 1]);
    core.step(from("n1", accepted(2, 3)));

    let output = core.step(from("n1", accepted(2, 4)));

    assert_eq!(
        output.committed,
        [entry(1, 1), entry(2, 1), entry(3, 1), entry(4, 2)]
    );
}

// 3. Everything up to it is committed

#[test]
fn a_node_alone_commits_its_no_op_at_once_and_a_proposal_at_the_next_tick() {
    let mut core = Core::new(config("n0", &[]));

    let (_, output) = tick_until_output(&mut core);
    assert_eq!(output.committed, [entry(1, 1)]);
    let output = core.step(Input::Propose(7));
    assert_eq!(output.committed, []);
    let output = core.step(Input::Tick);

    assert_eq!(output.committed, [command(2, 1, 7)]);
}

#[test]
fn a_reply_of_another_term_commits_nothing() {
    let mut core = leader_of(3, &[1, 1]);

    let output = core.step(from("n1", accepted(2, 3)));

    assert_eq!(output.committed, []);
    assert_eq!(core.commit_index(), 0);
}

#[test]
fn a_leader_elected_again_commits_only_what_is_new() {
    let mut core = leader_of(2, &[1, 1, 1]);
    core.step(from("n1", accepted(2, 4)));
    core.step(from("n2", heartbeat(3, "n2")));
    tick_until_output(&mut core);
    core.step(from("n2", vote_reply(4, true)));

    let output = core.step(from("n1", accepted(4, 5)));

    assert_eq!(output.committed, [entry(5, 4)]);
    assert_eq!(core.commit_index(), 5);
}

// Propose

#[test]
fn a_leader_says_where_a_proposal_went_and_the_others_say_nothing() {
    let mut follower = core(&["n1", "n2"]);
    let mut candidate = core(&["n1", "n2"]);
    tick_until_output(&mut candidate);
    let mut leader = leader();

    assert_eq!(leader.step(Input::Propose(7)).proposed, Some((2, 1)));
    assert_eq!(follower.step(Input::Propose(7)).proposed, None);
    assert_eq!(candidate.step(Input::Propose(7)).proposed, None);
}

// Figure 8 (page 8 of the paper, saved as `raft-paper-2026-10-30-page-8.png`): n0 to n4 are the
// figure's S1 to S5. Each leader appends a no-op, so the entry the figure gives a term is that
// leader's no-op.

fn message_to(output: &Output, to: &str) -> Message {
    let mut sent = output.send.iter().filter(|(peer, _)| peer == to);
    let (_, message) = sent.next().expect("a message to this node");
    assert!(sent.next().is_none(), "one message to {to}");
    message.clone()
}

/// Delivers a message and returns the one reply.
fn deliver(core: &mut Core, from_node: &str, message: Message) -> Message {
    let output = core.step(from(from_node, message));
    let [(to, reply)] = output.send.as_slice() else {
        panic!("one reply, got {:?}", output.send);
    };
    assert_eq!(to, from_node);
    reply.clone()
}

fn restarted(me: &str, term: Term, terms: &[Term]) -> Core {
    let peers: Vec<&str> = ["n0", "n1", "n2", "n3", "n4"]
        .into_iter()
        .filter(|node| *node != me)
        .collect();
    Core::new(Config {
        term,
        log: terms.iter().zip(1..).map(|(t, i)| entry(i, *t)).collect(),
        ..config(me, &peers)
    })
}

/// Ticks a core until it asks for votes in `term`, and returns its requests. The requests of the
/// terms it stands for before that are lost.
fn stands_for(core: &mut Core, term: Term) -> Output {
    loop {
        assert_ne!(
            core.role(),
            Role::Leader,
            "a leader never stands for a term"
        );
        let (_, output) = tick_until_output(core);
        assert!(
            core.term() <= term,
            "it already stands for term {}",
            core.term()
        );
        if core.term() == term {
            return output;
        }
    }
}

/// The figure's (c), from page 8 of the paper, reached from (a) through real steps: S1 leads term
/// 4 with `[1, 2, 4]`, S2 and S3 hold `[1, 2]`, S4 `[1]` and S5 `[1, 3]`. Nothing is committed.
///
/// A crash is a core dropped, and S1's restart a new core from its term, vote and log, as the disk
/// will give them at L5. S1's own requests would carry the entry of term 2 to S3 together with its
/// no-op, never alone, so the request that stops at index 2 is built by hand, and S1 gets the
/// replies S2 and S3 give it.
fn figure_8_at_c() -> [Core; 5] {
    // (a) All five hold an entry of term 1. S1 leads term 2, and its no-op reaches S2 only
    let mut s1 = restarted("n0", 1, &[1]);
    let mut s2 = restarted("n1", 1, &[1]);
    let mut s3 = restarted("n2", 1, &[1]);
    let mut s4 = restarted("n3", 1, &[1]);
    let mut s5 = restarted("n4", 1, &[1]);
    let asked = stands_for(&mut s1, 2);
    let reply = deliver(&mut s2, "n0", message_to(&asked, "n1"));
    s1.step(from("n1", reply));
    let reply = deliver(&mut s3, "n0", message_to(&asked, "n2"));
    let won = s1.step(from("n2", reply));
    assert_eq!(s1.role(), Role::Leader);
    let reply = deliver(&mut s2, "n0", message_to(&won, "n1"));
    s1.step(from("n1", reply));
    // S4 and S5 hear of term 2 as well; their replies are lost
    deliver(&mut s4, "n0", message_to(&asked, "n3"));
    deliver(&mut s5, "n0", message_to(&asked, "n4"));
    assert_eq!(s2.log(), [entry(1, 1), entry(2, 2)]);
    assert_eq!(s3.log(), [entry(1, 1)]);

    // (b) S1 crashes. S5 leads term 3, elected by S3 and S4, with its own entry at index 2
    let asked = stands_for(&mut s5, 3);
    let reply = deliver(&mut s3, "n4", message_to(&asked, "n2"));
    s5.step(from("n2", reply));
    let reply = deliver(&mut s4, "n4", message_to(&asked, "n3"));
    s5.step(from("n3", reply));
    assert_eq!(s5.role(), Role::Leader);
    assert_eq!(s5.log(), [entry(1, 1), entry(2, 3)]);

    // (c) S5 crashes and restarts as a follower, and so does S1, which stands for term 3 in vain
    // and then wins term 4 with S2 and S3
    let s5 = Core::new(Config {
        term: s5.term(),
        vote: s5.vote().cloned(),
        log: s5.log().to_vec(),
        ..config("n4", &["n0", "n1", "n2", "n3"])
    });
    let mut s1 = Core::new(Config {
        term: s1.term(),
        vote: s1.vote().cloned(),
        log: s1.log().to_vec(),
        ..config("n0", &["n1", "n2", "n3", "n4"])
    });
    let asked = stands_for(&mut s1, 4);
    let reply = deliver(&mut s2, "n0", message_to(&asked, "n1"));
    s1.step(from("n1", reply));
    let reply = deliver(&mut s3, "n0", message_to(&asked, "n2"));
    s1.step(from("n2", reply));
    assert_eq!(s1.role(), Role::Leader);

    // S1 continues replication of the entry of term 2: S2 holds it, S3 gets it
    let request = append(4, "n0", 1, 1, &[entry(2, 2)]);
    let reply = deliver(&mut s2, "n0", request.clone());
    let output = s1.step(from("n1", reply));
    assert_eq!(output.committed, []);
    let reply = deliver(&mut s3, "n0", request);
    let output = s1.step(from("n2", reply));
    assert_eq!(
        output.committed,
        [],
        "an entry of term 2 isn't committed by counting"
    );
    assert_eq!(s1.commit_index(), 0);
    assert_eq!(s3.log(), [entry(1, 1), entry(2, 2)]);
    assert_eq!(s4.log(), [entry(1, 1)]);
    assert_eq!(s5.log(), [entry(1, 1), entry(2, 3)]);
    [s1, s2, s3, s4, s5]
}

#[test]
fn figure_8_an_older_entry_on_a_majority_isnt_committed_and_can_be_replaced() {
    let mut cores = figure_8_at_c();
    let [_, s2, s3, s4, s5] = &mut cores;

    // (d) S1 crashes; S5 stands for term 5 and wins with S2, S3 and S4, whose last entries have
    // lower terms than its own
    let asked = stands_for(s5, 5);
    let mut followers = [(s2, "n1"), (s3, "n2"), (s4, "n3")];
    for (follower, name) in &mut followers {
        let reply = deliver(follower, "n4", message_to(&asked, name));
        s5.step(from(name, reply));
    }
    assert_eq!(s5.role(), Role::Leader);

    // It brings each one in line, and index 2 of term 2, held by S2 and S3, is replaced
    for _ in 0..6 {
        let output = s5.step(Input::Tick);
        for (follower, name) in &mut followers {
            for (_, request) in output.send.iter().filter(|(to, _)| to == name) {
                let reply = deliver(follower, "n4", request.clone());
                s5.step(from(name, reply));
            }
        }
    }

    for (follower, name) in &followers {
        assert_eq!(follower.log(), s5.log(), "{name}");
    }
    assert_eq!(s5.log().get(1), Some(&entry(2, 3)));
}

#[test]
fn figure_8_an_entry_of_the_leaders_term_commits_the_older_one_and_stops_s5() {
    let mut cores = figure_8_at_c();
    let [s1, s2, s3, s4, s5] = &mut cores;

    // (e) S1's no-op, of term 4, reaches S2 and S3: with it on a majority, so is everything before
    let output = s1.step(Input::Tick);
    let reply = deliver(s2, "n0", message_to(&output, "n1"));
    assert_eq!(s1.step(from("n1", reply)).committed, []);
    let reply = deliver(s3, "n0", message_to(&output, "n2"));
    let output = s1.step(from("n2", reply));

    assert_eq!(output.committed, [entry(1, 1), entry(2, 2), entry(3, 4)]);

    // S5 stands for term 5: S2 and S3 hold an entry of term 4, so they refuse; S4 grants
    let asked = stands_for(s5, 5);
    let mut granted = 0;
    for (voter, name) in [(&mut *s2, "n1"), (&mut *s3, "n2"), (&mut *s4, "n3")] {
        let Message::VoteReply { granted: yes, .. } =
            deliver(voter, "n4", message_to(&asked, name))
        else {
            panic!("a vote reply");
        };
        granted += usize::from(yes);
    }
    assert_eq!(granted, 1);
    assert_ne!(s5.role(), Role::Leader);
}
