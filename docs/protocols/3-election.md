# 3. Election

**Inputs:** given by [2. Node loop](2-node-loop.md), through `core.step` at its step 2:
- a tick
- a `RequestVote` from a candidate
- a `VoteReply` from a voter

and the core's state: `term` and `vote` (saved), `role`, `election_elapsed` and `election_timeout` (in ticks), `votes_received`, the seeded `rng`.

**Output:** additions to the step's output: `save` (the term and vote, when they change) and `send` (requests and replies). As a new leader, its no-op entry in `entries`.

**Calls:**
- [4. Replication](4-replication.md), at step 5, as soon as the candidate becomes leader
- [9. Faster reads](9-faster-reads.md), at step 1 and step 3, whenever the term changes (the reads a node sent to its leader are refused), and at step 3 when a leader becomes a follower (its waiting reads are refused)

**Called by:**
- [2. Node loop](2-node-loop.md), at step 2, for each tick, `RequestVote` and `VoteReply`
- step 3 (`adopt_higher_term`) by every protocol that receives a message carrying a term: [4. Replication](4-replication.md), [6. Client request](6-client-request.md) (a forward), [8. Snapshots](8-snapshots.md), [9. Faster reads](9-faster-reads.md)

## Pseudo code

The [sequence diagram](3-election.puml) is the reference. Each numbered step below details the step with the same number in it.

```text
function on_tick_for_election(core, output):
    // 1. No leader heard and no vote granted for its timeout: become a candidate
    if core.role is Leader:
        return
    core.election_elapsed = core.election_elapsed + 1
    if core.election_elapsed < core.election_timeout:
        return
    core.term = core.term + 1
    core.vote = core.me
    core.role = Candidate
    core.leader = none
    core.votes_received = {core.me}
    core.election_elapsed = 0
    core.election_timeout = core.rng.between(base_election_timeout, 2 * base_election_timeout)
    output.save = (core.term, core.vote)
    refuse_waiting_reads(core, output)                               // calls 9
    if size(core.votes_received) >= majority(core):
        become_leader(core, output)
        return

    // 2. Ask every other node for its vote
    (last_index, last_term) = last_entry(core)
    for peer in core.peers:
        output.send.add(peer, RequestVote(core.term, core.me, last_index, last_term))


function adopt_higher_term(core, message_term, output):
    // 3. A higher term: adopt it, become a follower
    if message_term > core.term:
        was_leader = core.role is Leader
        core.term = message_term
        core.vote = none
        core.role = Follower
        core.leader = none
        output.save = (core.term, core.vote)
        refuse_waiting_reads(core, output)                           // calls 9
        if was_leader:
            refuse_pending_reads(core, output)                       // calls 9


function on_request_vote(core, from, request, output):
    adopt_higher_term(core, request.term, output)

    // 4. Grant, or refuse
    (last_index, last_term) = last_entry(core)
    candidate_log_up_to_date = request.last_term > last_term
                               or (request.last_term == last_term and request.last_index >= last_index)
    free_to_vote = core.vote is none or core.vote == request.candidate
    granted = request.term == core.term and free_to_vote and candidate_log_up_to_date
    if granted:
        core.vote = request.candidate
        core.election_elapsed = 0
        output.save = (core.term, core.vote)
    output.send.add(from, VoteReply(core.term, granted))


function on_vote_reply(core, from, reply, output):
    adopt_higher_term(core, reply.term, output)

    // 5. Count the votes of this term
    if core.role is not Candidate or reply.term != core.term or not reply.granted:
        return
    core.votes_received.add(from)
    if size(core.votes_received) >= majority(core):
        become_leader(core, output)

    // 6. No majority yet: a candidate that hears a leader of its term or a higher one
    //    becomes a follower (on_append_entries in 4, adopt_higher_term in 3);
    //    its timeout runs again: step 1


function become_leader(core, output):
    core.role = Leader
    (last_index, last_term) = last_entry(core)
    for peer in core.peers:
        core.next_index[peer] = last_index + 1
        core.match_index[peer] = 0
        core.acked_round[peer] = 0
    core.round = 0
    core.placed_forwards = empty                              // the forwards of this term ([6](6-client-request.md), step 4)
    append_to_own_log(core, NoOp, output)
    core.noop_index = last_index + 1
    send_entries_to_followers(core, output)                  // calls 4
```

`majority(core)` is half the number of nodes, rounded down, plus one. `last_entry(core)` is the index and term of the last log entry, or of the snapshot when the log after it is empty (8). `base_election_timeout` is E (DESIGN, Time and randomness). A new leader sends at once, since the no-op gives each follower something to send. `append_to_own_log(core, payload, output)` adds an entry of the current term after the last one, and puts it in the step's `entries`. A proposal goes through it too ([2. Node loop](2-node-loop.md)).

## Compared with

- The Antithesis post's bug 1 (HashiCorp Raft): a heartbeat handled outside the main loop raced the vote handler, and a node granted two votes in the same term. Here the core handles one input at a time, and step 4's vote is saved before its reply leaves (2, step 3), so a node can't vote twice in a term, even across a restart.
