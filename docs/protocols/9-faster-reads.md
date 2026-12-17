# 9. Faster reads

**Inputs:** given by [2. Node loop](2-node-loop.md), when the node's read switch is on:
- a client's `read`, as the core's input `Read(read_id)`
- a `ReadIndex` from a follower, or a `ReadIndexReply` from the leader, through `core.step`
- and, through the other protocols, each tick, each `AppendReply`, each commit and each change of term

and the core's state: `term`, `role`, `leader`, `commit_index`, `noop_index` (the index of its no-op, set by [3. Election](3-election.md), step 5), `round` (the last round sent), `acked_round` for each follower, `pending_reads` (as leader: each with its `source`, `read_index` and `round`), `asked_reads` (as follower: the `read_id` of each read sent to the leader, by id) and `indexed_reads` (as follower: each read with the index the leader gave, waiting for this node's commit index to reach it). A `source` is a read of this node's own client (`Own(read_id)`) or a follower's (`Asked(node, id)`).

**Output:** additions to the step's output: `reads_ready` and `reads_refused`, each a list of `read_id` of this node's own clients, and `send` (`ReadIndex` and `ReadIndexReply`).

**Calls:**
- [3. Election](3-election.md), step 3 (`adopt_higher_term`), at steps 2 and 6
- [7. Apply to the map](7-apply.md), in `answer_reads`, to read the value without changing the map

**Called by:**
- [2. Node loop](2-node-loop.md), at step 1 for a read when the switch is on (`read_input`), at step 2 through `core.step` (steps 1, 2 and 6), and at step 6 (`answer_reads`)
- [4. Replication](4-replication.md), at step 1 (step 3), at step 5 (step 4) and at step 4, when a follower's commit index rises (step 6)
- [5. Commit rule](5-commit-rule.md), at step 3 (step 4)
- [3. Election](3-election.md), at step 1 and step 3, when the term changes (steps 5 and 6)
- [8. Snapshots](8-snapshots.md), at step 6, when an installed snapshot raises the commit index (step 6)

## Pseudo code

The [sequence diagram](9-faster-reads.puml) is the reference. Each numbered step below details the step with the same number in it.

```text
function on_read(core, read_id, output):
    // 1. Not leading: ask the leader for a read index
    if core.role is Leader:
        queue_read(core, Own(read_id), output)
        return
    if core.leader is none:
        output.reads_refused.add(read_id)
        return
    id = a new id from the core's seeded generator
    core.asked_reads[id] = read_id
    output.send.add(core.leader, ReadIndex(core.term, id))


function on_read_index(core, from, request, output):
    // 2. The read waits for the next round
    adopt_higher_term(core, request.term, output)                    // calls 3
    if core.role is Leader and request.term == core.term:
        queue_read(core, Asked(from, request.id), output)
    // otherwise it is dropped, with no reply


function queue_read(core, source, output):
    // 2. The read waits for the next round
    read_index = max(core.commit_index, core.noop_index)
    core.pending_reads.add(PendingRead(source, read_index, core.round + 1))
    release_ready_reads(core, output)                                // calls 4: ready at once in a single-node cluster


function start_round(core):
    // 3. Send every follower the next round
    core.round = core.round + 1
    return not core.pending_reads.is_empty()


function release_ready_reads(core, output):
    // 4. Confirmed by a majority, and committed far enough: answer or reply
    for read in core.pending_reads:
        followers_confirming = [f for f in core.peers if core.acked_round[f] >= read.round]
        confirmed = 1 + size(followers_confirming) >= majority(core)
        if confirmed and core.commit_index >= read.read_index:
            core.pending_reads.remove(read)
            if read.source is Own(read_id):
                output.reads_ready.add(read_id)
            else:
                output.send.add(read.source.node, ReadIndexReply(core.term, read.source.id, read.read_index))


function refuse_pending_reads(core, output):
    // 5. Refuse: a read changes nothing
    for read in core.pending_reads:
        if read.source is Own(read_id):
            output.reads_refused.add(read_id)
        // a follower's read gets no reply: its node refuses it when its own term changes (step 6)
    core.pending_reads = empty


function on_read_index_reply(core, reply, output):
    // 6. Answer once this node has applied through the index
    adopt_higher_term(core, reply.term, output)                      // calls 3
    read_id = core.asked_reads.remove(reply.id)
    if read_id is none:
        return
    core.indexed_reads.add(read_id, reply.index)
    release_indexed_reads(core, output)


function release_indexed_reads(core, output):
    // 6. Answer once this node has applied through the index
    for (read_id, index) in core.indexed_reads:
        if core.commit_index >= index:
            core.indexed_reads.remove(read_id)
            output.reads_ready.add(read_id)


function refuse_waiting_reads(core, output):
    // 6. Refuse when this node's term changes
    for read_id in core.asked_reads.values() and core.indexed_reads.read_ids():
        output.reads_refused.add(read_id)
    core.asked_reads = empty
    core.indexed_reads = empty


function read_input(request, command, read_requests):
    // step 1, the node's part (2, step 1)
    read_id = a new id
    read_requests[read_id] = (request, command)
    return Read(read_id)


function answer_reads(output, map, read_requests):
    // steps 4, 5 and 6, the node's part (2, step 6)
    for read_id in output.reads_refused:
        (request, _) = read_requests.remove(read_id)
        reply(request, Error(11, "no leader known, or it changed"))
    for read_id in output.reads_ready:
        (request, command) = read_requests.remove(read_id)
        reply(request, apply_to_map(map, command))                    // calls 7, a read changes nothing


function refuse_reads_when_inputs_close(read_requests):
    // 2, step 1 when the inputs close
    for read_id in read_requests:
        (request, _) = read_requests.remove(read_id)
        reply(request, Error(11, "the node is stopping"))
```

Where each is called:
- `start_round` at the start of [4. Replication](4-replication.md), step 1, on each tick: every AppendEntries of that tick carries `core.round`, and when it returns true every follower gets one, a heartbeat if it lacks nothing. A follower behind the snapshot gets an empty request at the snapshot's last entry instead (4, step 1), since its snapshot goes only once per heartbeat.
- `release_ready_reads` in step 5 of 4, after `acked_round[from] = max(acked_round[from], reply.round)` for any reply in the leader's term, accepted or refused (either way the follower took this node as leader, since a refusal of a request from a passed term carries round 0, [4. Replication](4-replication.md), step 3); and in [5. Commit rule](5-commit-rule.md), step 3, since a higher commit index can make a read ready.
- `refuse_pending_reads` and `refuse_waiting_reads` in [3. Election](3-election.md): the second whenever the term changes (step 1, when a node becomes a candidate, and step 3, when `adopt_higher_term` adopts a higher one), the first in step 3 when a leader becomes a follower.
- `release_indexed_reads` after every rise of a follower's commit index: in [4. Replication](4-replication.md), step 4, and in [8. Snapshots](8-snapshots.md), step 6.

The node answers a ready read at step 6 of [2. Node loop](2-node-loop.md), after applying the step's committed entries, from its map ([7. Apply to the map](7-apply.md)): since the commit index has reached the read's index and the loop applies every committed entry, the map holds everything committed before the read. That holds on a follower too: its commit index reached the leader's index, and it applies up to its own commit index in the same step. A single-node cluster is its own majority: a read is ready as soon as the no-op is committed. No reply ever comes in that cluster and a read doesn't raise the commit index, so `queue_read` checks `release_ready_reads` as soon as it queues the read. With several nodes that check releases nothing, since no follower has echoed the round after the read's. etcd answers at once when the leader is the only voter (`raft.go` L2139-L2148).

A read on a follower is a `ReadIndex` to the leader it last heard from. The leader treats it as a read of its own, from the same index and round, and replies with the index instead of answering. A request the leader doesn't take (it no longer leads the request's term) gets no reply, and a lost request or reply likewise: the read waits until the follower's term changes, where step 6 refuses it with `11`, or the client gives up (about 1 s), as for a forward ([6. Client request](6-client-request.md)). A read changes nothing, so the refusal is definite. A follower that knows no leader refuses at once, as in 6.

## Exits

| Exit | Answer | Definite? |
|---|---|---|
| A read ready on the node, the key exists | `read_ok`, the value | |
| A read ready on the node, no such key | `20 key-does-not-exist` | yes |
| The node knows no leader | `11 temporarily-unavailable`, no leader known | yes: a read changes nothing |
| The node's term changes while the read waits for the leader's index | `11` | yes |
| A leader stops leading while its own read waits | `11` | yes |
| The leader no longer leads the `ReadIndex`'s term, or a message is lost | none, until the follower's term changes (`11`) or the client gives up | a read counts as failed either way |
| Stdin closes while a read waits | `11` | yes |

## Compared with

- The paper, §8: a leader commits a no-op at the start of its term, then exchanges heartbeats with a majority before answering a read. `read_index` includes the no-op's index, so a read that arrives before the no-op commits waits for it, as etcd's `pendingReadIndexMessages` do.
- etcd: a follower forwards `MsgReadIndex` to its leader and drops it when it knows none (`raft.go` L1756-L1762); the leader postpones it until it has committed an entry in its term (L1354-L1360) and confirms with a heartbeat round (L2155-L2159); the follower keeps the returned index as a `ReadState` (L1763-L1768) and the application reads once it has applied that far (tikv's `raw_node.rs` L769-L772 says the same). Steps 1, 2, 4 and 6 do the same. etcd sends the confirming heartbeat to every peer whatever its state (`bcastHeartbeatWithCtx`, L728-L735, and `sendHeartbeat`, L694-L709, which carries no log position), as step 3 does for a follower behind the snapshot. etcd's request carries no term (L538-L544, the comment and the `if` that leave it off `MsgProp` and `MsgReadIndex`); here it carries one, like a forward, so the receiver runs the same higher-term rule as for every other message.
