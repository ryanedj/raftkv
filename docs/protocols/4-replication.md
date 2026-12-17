# 4. Replication

**Inputs:** given by [2. Node loop](2-node-loop.md), through `core.step` at its step 2:
- a tick, while this node leads
- an `AppendEntries` from a leader
- an `AppendReply` from a follower

and the core's state: `term`, `log`, `commit_index`, the snapshot's `last_index` and `last_term`, `leader` (the node it last heard leading this term); as leader, `next_index` and `match_index` for each follower, and the ticks since its last send to each.

**Output:** additions to the step's output: `entries` (a follower's new entries, from the index where they start), `send` (requests and replies), `committed` (entries newly committed on a follower).

**Calls:**
- [3. Election](3-election.md), step 3 (`adopt_higher_term`), at steps 2 and 5
- [5. Commit rule](5-commit-rule.md), at step 5, and at the end of step 1 (in a single-node cluster no reply ever comes, and the leader's own copy is a majority)
- [8. Snapshots](8-snapshots.md), at step 1, when the entry before `next_index` is inside the leader's snapshot
- [9. Faster reads](9-faster-reads.md), at step 1 (a new round each tick), step 4 (a follower's commit index rose: its reads waiting for an index may be ready) and step 5 (a reply confirms the round it echoes)

**Called by:**
- [2. Node loop](2-node-loop.md), at step 2, for each tick, `AppendEntries` and `AppendReply`
- [3. Election](3-election.md), at step 5, as soon as a candidate becomes leader

## Pseudo code

The [sequence diagram](4-replication.puml) is the reference. Each numbered step below details the step with the same number in it.

```text
function send_entries_to_followers(core, output):
    // 1. Send each follower what it lacks
    reads_waiting = start_round(core)                                 // calls 9
    for follower in core.peers:
        core.ticks_since_send[follower] = core.ticks_since_send[follower] + 1
        previous_index = core.next_index[follower] - 1
        new_entries = core.log from core.next_index[follower] to the end
        due_for_heartbeat = core.ticks_since_send[follower] >= heartbeat_interval
        if previous_index < core.snapshot.last_index:
            // a snapshot goes as often as a heartbeat (reads_waiting: step 1's `start_round`)
            if due_for_heartbeat:
                send_snapshot(core, follower, output)                 // calls 8
                core.ticks_since_send[follower] = 0
            else if reads_waiting:
                // the round goes in an empty request at the snapshot's last entry
                output.send.add(follower, AppendEntries(core.term, core.me,
                                                        core.snapshot.last_index, core.snapshot.last_term,
                                                        [], core.commit_index, core.round))
            continue
        if new_entries is empty and not due_for_heartbeat and not reads_waiting:
            continue
        output.send.add(follower, AppendEntries(core.term, core.me,
                                                previous_index, term_at(core, previous_index),
                                                new_entries, core.commit_index, core.round))
        core.ticks_since_send[follower] = 0
    advance_commit_index(core, output)                                // calls 5


function on_append_entries(core, from, request, output):
    // 2. A leader of its term, or refuse
    adopt_higher_term(core, request.term, output)                    // calls 3
    if request.term == core.term:
        core.role = Follower
        core.election_elapsed = 0
        core.leader = request.leader

    // 3. Check the entry before the new ones
    previous_matches = request.previous_index <= core.snapshot.last_index
                       or (request.previous_index <= last_index(core)
                           and term_at(core, request.previous_index) == request.previous_term)
    if request.term != core.term or not previous_matches:
        (hint_index, hint_term) = last_not_after_term(core, request.previous_index, request.previous_term)
        // a request of a term this node has passed says nothing of its sender's leadership now
        round = request.round if request.term == core.term else 0
        output.send.add(from, AppendReply(core.term, round, Refused,
                                          request.previous_index, hint_index, hint_term))
        return

    // 4. Keep what matches, replace what conflicts
    for entry in request.entries:
        if entry.index <= core.snapshot.last_index:
            continue
        if entry.index > last_index(core) or term_at(core, entry.index) != entry.term:
            drop core.log from entry.index to the end
            append request.entries from entry on to core.log
            output.entries = request.entries from entry on
            break
    last_sent_index = request.previous_index + size(request.entries)
    new_commit_index = min(request.leader_commit, last_sent_index)
    if new_commit_index > core.commit_index:
        output.committed = core.log from core.commit_index + 1 to new_commit_index
        core.commit_index = new_commit_index
        release_indexed_reads(core, output)                           // calls 9
    output.send.add(from, AppendReply(core.term, request.round, Accepted, last_sent_index))


function on_append_reply(core, from, reply, output):
    // 5. Take the reply into account
    adopt_higher_term(core, reply.term, output)                      // calls 3
    if core.role is not Leader or reply.term != core.term:
        return
    core.acked_round[from] = max(core.acked_round[from], reply.round)
    release_ready_reads(core, output)                                 // calls 9
    if reply is Accepted:
        core.match_index[from] = max(core.match_index[from], reply.match_index)
        core.next_index[from] = max(core.next_index[from], core.match_index[from] + 1)
        commit_before = core.commit_index
        advance_commit_index(core, output)                            // calls 5
        if core.commit_index > commit_before:
            // every follower is due at the next tick, which carries the new commit index,
            // except one behind the snapshot, whose snapshot goes once per heartbeat
            for follower in core.peers:
                if core.next_index[follower] > core.snapshot.last_index:
                    core.ticks_since_send[follower] = heartbeat_interval
    else if reply.previous_index == core.next_index[from] - 1:
        // skip back over every entry of ours whose term is larger than the follower's at its hint
        probe = reply.hint_index
        if reply.hint_term > 0:
            (probe, _) = last_not_after_term(core, reply.hint_index, reply.hint_term)
        core.next_index[from] = max(1, min(core.next_index[from] - 1, probe + 1))
```

`term_at(core, index)` is the term of the entry at `index`, or the snapshot's `last_term` when `index` is the snapshot's `last_index`. `last_not_after_term(core, index, term)` is the last entry at or before `index` (and no later than the log's last) whose term is no greater than `term`, as its index and term, or 0 and 0 when there is none. An index the snapshot covers counts only as the snapshot's last entry: when the scan reaches it and its term is larger, the result is 0 and 0, so the leader's next index falls into its snapshot and step 1 sends the snapshot. `last_index(core)` is the index of the last log entry, or the snapshot's `last_index` when the log after it is empty. `heartbeat_interval` is H (DESIGN, Time and randomness). `round` is the leader's round for the faster reads ([9. Faster reads](9-faster-reads.md)): every request carries it and every reply echoes it, accepted or refused, except the refusal of a request from a term this node has passed, which carries 0. That reply carries this node's higher term, and the sender may have won that very term since: it would take a round of its old leadership, echoed late, for one of its current term, and confirm a read no majority confirmed (the simulation found this, seed 61 on 3 nodes). A refused follower gets its next request at the next tick, by step 1.

A follower behind the snapshot would otherwise take no part in a round: its snapshot goes once per heartbeat. With a read waiting, it gets an empty request at the snapshot's last entry on each tick that doesn't carry the snapshot, so it can echo the round. It accepts if it holds that entry, with the snapshot's last index as its `match_index`, which moves its next index past the snapshot as for any acceptance. Otherwise it refuses, with a previous index above the leader's `next_index - 1` for it, so step 5 leaves its next index alone, and the snapshot still goes at the next heartbeat. The request doesn't reset `ticks_since_send`.

A follower learns a commit only through the `commit_index` of a request. Without the last lines of step 5, a commit would reach the followers at the next request that carries entries, or at the next heartbeat, 1 s under Maelstrom, which is as long as a client waits. A follower that forwarded a client's request answers it only once it has applied the entry ([6. Client request](6-client-request.md)), so it would stall for up to that second whenever the log is idle. Making every follower due at the next tick bounds that wait to a tick and a round trip. etcd sends the new commit index at once, after `maybeCommit` (`bcastAppend`, `raft.go` L1542-L1546); here it goes at the next tick, with any new entries, as everything else does.

## Compared with

- The paper (§5.3) offers an optional optimization: a refusal carries the term of the conflicting entry and the first index the follower holds for it, so the leader skips a whole term, and it doubts the optimization is needed. etcd's refusal carries a hint index and a term instead, found by `findConflictByTerm` on the follower (`raft.go` L1815-L1822), and its leader skips its own entries of a larger term (L1425-L1450), "at most once per term found in the leader's log". Steps 3 and 5 do the same. The simulation with forwarding found a follower with about 100 conflicting entries that took about 350 ticks to bring back at one index per round trip (DESIGN, Messages).
- The Students' Guide to Raft: a heartbeat must go through the same checks as any AppendEntries; a follower "MUST NOT truncate its log" when it already has the entries sent, since the request may be outdated; the commit index takes the min with "the index of the last new entry"; the leader sets `matchIndex` from the request it sent, never from its current state. Steps 3, 4 and 5 follow each point, step 5 through the index the reply carries (DESIGN, Messages).
