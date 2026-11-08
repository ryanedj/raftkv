# 5. Commit rule

**Inputs:** given by [4. Replication](4-replication.md), at its step 5, after a follower's match index went up, and at the end of its step 1, on each tick:
- `core`: the leader's state: `term`, `log`, `commit_index`, `match_index` for each follower, the snapshot's `last_index`

**Output:** a higher `commit_index` when one is allowed, and the entries newly committed added to the step's output (`committed`), in log order.

**Calls:** [9. Faster reads](9-faster-reads.md), at step 3: a higher commit index can make a waiting read ready.

**Called by:** [4. Replication](4-replication.md), at steps 1 and 5.

## Pseudo code

This protocol has no diagram of its own: its reference is step 5 of the [sequence diagram](4-replication.puml) of [4. Replication](4-replication.md).

```text
function advance_commit_index(core, output):
    // 1. The highest index held by a majority, the leader included
    held = [core.match_index[follower] for follower in core.peers] + [last_index(core)]
    sort held from highest to lowest
    majority_index = held[majority(core) - 1]

    // 2. Commit it only if it's of the leader's own term
    if majority_index <= core.commit_index:
        return
    if term_at(core, majority_index) != core.term:
        return

    // 3. Everything up to it is committed
    output.committed = core.log from core.commit_index + 1 to majority_index
    core.commit_index = majority_index
    release_ready_reads(core, output)                                 // calls 9
```

`majority(core)` and `term_at` are those of [3. Election](3-election.md) and [4. Replication](4-replication.md). An entry of an older term is never committed by counting, only with a later entry of the leader's term (paper §5.4.2). So a new leader's no-op ([3. Election](3-election.md), step 5) lets the entries before it commit without waiting for a client. The paper gives another reason for the no-op, in §8: a new leader needs it to learn which entries are committed.

## Compared with

- Figure 2, rules for leaders: "If there exists an N such that N > commitIndex, a majority of matchIndex[i] ≥ N, and log[N].term == currentTerm: set commitIndex = N". Step 1 finds the largest such N in one pass instead of trying each N. Taking the highest index a majority holds is enough, since if that one isn't of the leader's term, no lower one is (terms only grow along the log).
