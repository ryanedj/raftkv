# 9. Faster reads

**Inputs:** given by [2. Node loop](2-node-loop.md), when the node's read switch is on:
- a client's `read`, as the core's input `Read(read_id)`
- and, through the other protocols, each tick, each `AppendReply`, each commit and each change of term

and the core's state: `term`, `role`, `commit_index`, `noop_index` (the index of its no-op, set by [3. Election](3-election.md), step 5), `round` (the last round sent), `acked_round` for each follower, `pending_reads` (each with its `read_id`, `read_index` and `round`).

**Output:** additions to the step's output: `reads_ready` and `reads_refused`, each a list of `read_id`.

**Calls:** [7. Apply to the map](7-apply.md), in `answer_reads`, to read the value without changing the map.

**Called by:**
- [2. Node loop](2-node-loop.md), at step 1 for a read when the switch is on (`read_input`), at step 2 through `core.step` (steps 1 and 2), and at step 6 (`answer_reads`)
- [4. Replication](4-replication.md), at step 1 (step 3) and step 5 (step 4)
- [5. Commit rule](5-commit-rule.md), at step 3 (step 4)
- [3. Election](3-election.md), at step 3, when the node stops leading (step 5)

## Pseudo code

The [sequence diagram](9-faster-reads.puml) is the reference. Each numbered step below details the step with the same number in it.

```text
function on_read(core, read_id, output):
    // 1. Not leading: refuse, as in 6
    if core.role is not Leader:
        output.reads_refused.add(read_id)
        return

    // 2. The read waits for the next round
    read_index = max(core.commit_index, core.noop_index)
    core.pending_reads.add(PendingRead(read_id, read_index, core.round + 1))


function start_round(core):
    // 3. Send every follower the next round
    core.round = core.round + 1
    return not core.pending_reads.is_empty()


function release_ready_reads(core, output):
    // 4. Confirmed by a majority, and committed far enough: answer
    for read in core.pending_reads:
        followers_confirming = [f for f in core.peers if core.acked_round[f] >= read.round]
        confirmed = 1 + size(followers_confirming) >= majority(core)
        if confirmed and core.commit_index >= read.read_index:
            core.pending_reads.remove(read)
            output.reads_ready.add(read.read_id)


function refuse_pending_reads(core, output):
    // 5. Refuse: a read changes nothing
    for read in core.pending_reads:
        output.reads_refused.add(read.read_id)
    core.pending_reads = empty


function read_input(request, read_requests):
    // step 1, the node's part (2, step 1)
    read_id = a new id
    read_requests[read_id] = request
    return Read(read_id)


function answer_reads(output, map, read_requests):
    // steps 4 and 5, the node's part (2, step 6)
    for read_id in output.reads_refused:
        reply(read_requests.remove(read_id), Error(11, "not the leader"))
    for read_id in output.reads_ready:
        request = read_requests.remove(read_id)
        reply(request, apply_to_map(map, Entry(Read(request.key))))   // calls 7
```

Where each is called:
- `start_round` at the start of [4. Replication](4-replication.md), step 1, on each tick: every AppendEntries of that tick carries `core.round`, and when it returns true every follower gets one, a heartbeat if it lacks nothing.
- `release_ready_reads` in step 5 of 4, after `acked_round[from] = max(acked_round[from], reply.round)` for any reply in the leader's term, accepted or refused (either way the follower took this node as leader); and in [5. Commit rule](5-commit-rule.md), step 3, since a higher commit index can make a read ready.
- `refuse_pending_reads` in [3. Election](3-election.md), step 3, when `adopt_higher_term` turns a leader into a follower.

The node answers a ready read at step 6 of [2. Node loop](2-node-loop.md), after applying the step's committed entries, from its map ([7. Apply to the map](7-apply.md)): since the commit index has reached the read's index and the loop applies every committed entry, the map holds everything committed before the read. A single-node cluster is its own majority: a read is ready as soon as the no-op is committed.

## Compared with

- The paper, §8: a leader commits a no-op at the start of its term, then exchanges heartbeats with a majority before answering a read. `read_index` includes the no-op's index, so a read that arrives before the no-op commits waits for it, as etcd's `pendingReadIndexMessages` do.
