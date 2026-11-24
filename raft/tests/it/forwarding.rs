// Protocol 6's forwarding.

use raft::Role;

use crate::common::{
    Entry, Input, Message, Output, Payload, core, from, heartbeat, leader, save, tick_until_output,
    vote_reply,
};

fn forward(term: u64, id: u64, command: u64) -> Message {
    Message::Forward { term, id, command }
}

fn forwarded_entry(index: u64, term: u64, id: u64, command: u64) -> Entry {
    Entry {
        index,
        term,
        payload: Payload::Forwarded {
            from: "n1".to_string(),
            id,
            command,
        },
    }
}

// 2. A follower forwards

#[test]
fn a_follower_that_knows_its_leader_forwards_and_appends_nothing() {
    let mut core = core(&["n1", "n2"]);
    core.step(from("n1", heartbeat(1, "n1")));

    let output = core.step(Input::Propose(7));

    let id = output.forwarded.expect("forwarded under an id");
    assert_eq!(output.send, [("n1".to_string(), forward(1, id, 7))]);
    assert_eq!(output.proposed, None);
    assert_eq!(output.entries, []);
    assert_eq!(core.log(), []);
}

#[test]
fn each_forward_gets_its_own_id() {
    let mut core = core(&["n1", "n2"]);
    core.step(from("n1", heartbeat(1, "n1")));

    let first = core.step(Input::Propose(7)).forwarded;
    let second = core.step(Input::Propose(8)).forwarded;

    assert_ne!(first, second);
}

#[test]
fn a_follower_that_knows_no_leader_drops_the_proposal() {
    let mut core = core(&["n1", "n2"]);

    assert_eq!(core.step(Input::Propose(7)), Output::default());
}

// 4. The leader takes the forward

#[test]
fn a_leader_appends_a_forward_of_its_term_with_the_followers_id() {
    let mut core = leader();

    let output = core.step(from("n1", forward(1, 5, 7)));

    assert_eq!(output.entries, [forwarded_entry(2, 1, 5, 7)]);
    assert_eq!(core.log().len(), 2);
    assert_eq!(output.send, []);
}

#[test]
fn a_repeated_forward_is_appended_once() {
    let mut core = leader();
    core.step(from("n1", forward(1, 5, 7)));

    let output = core.step(from("n1", forward(1, 5, 7)));

    assert_eq!(output, Output::default());
    assert_eq!(core.log().len(), 2);
}

#[test]
fn the_same_id_from_another_follower_is_another_forward() {
    let mut core = leader();
    core.step(from("n1", forward(1, 5, 7)));

    let output = core.step(from("n2", forward(1, 5, 8)));

    assert_eq!(output.entries.len(), 1);
    assert_eq!(core.log().len(), 3);
}

#[test]
fn a_forward_of_an_older_term_is_dropped() {
    let mut core = leader();

    let output = core.step(from("n1", forward(0, 5, 7)));

    assert_eq!(output, Output::default());
    assert_eq!(core.log().len(), 1);
}

#[test]
fn a_forward_of_a_higher_term_makes_the_leader_step_down_and_appends_nothing() {
    let mut core = leader();

    let output = core.step(from("n1", forward(2, 5, 7)));

    assert_eq!(core.role(), Role::Follower);
    assert_eq!(output.save, Some(save(2, None)));
    assert_eq!(output.entries, []);
}

#[test]
fn a_node_that_doesnt_lead_drops_a_forward() {
    let mut core = core(&["n1", "n2"]);

    let output = core.step(from("n1", forward(0, 5, 7)));

    assert_eq!(output, Output::default());
    assert_eq!(core.log(), []);
}

#[test]
fn a_new_leader_starts_with_no_record_of_forwards() {
    let mut core = leader();
    core.step(from("n1", forward(1, 5, 7)));
    core.step(from("n2", heartbeat(2, "n2")));
    tick_until_output(&mut core);
    core.step(from("n1", vote_reply(3, true)));
    assert_eq!(core.role(), Role::Leader);

    let output = core.step(from("n1", forward(3, 5, 7)));

    assert_eq!(output.entries, [forwarded_entry(4, 3, 5, 7)]);
}
