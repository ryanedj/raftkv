# 8. Snapshots

**Inputs:**
- given by [2. Node loop](2-node-loop.md), at its step 7: the core, the map, the disk, after the step's entries are applied
- given by [4. Replication](4-replication.md), at its step 1: the leader's core and a follower whose next entry is inside the leader's snapshot
- an `InstallSnapshot` from a leader, through `core.step`

and the core's state: `term`, `vote`, `log`, `commit_index`, and `snapshot` (its `last_index`, `last_term` and `data`, the map it was taken from as a list of key-value pairs, or none before the first).

**Output:** a new snapshot on disk with the log cut after it; for a follower that installs one, `install` in the step's output (the snapshot to save and load) and a reply.

**Calls:**
- [4. Replication](4-replication.md), step 2's term rules, at step 4, and step 5, at step 7
- [5. Commit rule](5-commit-rule.md), at step 7, through 4's step 5
- [6. Client request](6-client-request.md), step 5 (`answer_clients_covered_by_snapshot`, which also answers every waiting forward `13`, since the node can't tell which entries the snapshot covers), at step 6
- [9. Faster reads](9-faster-reads.md), step 6 (`release_indexed_reads`), at step 6, since the commit index rose

**Called by:**
- [2. Node loop](2-node-loop.md), at step 7 (steps 1 and 2), and at steps 3 and 6 for an `install` (step 6)
- [4. Replication](4-replication.md), at step 1 (step 3)

## Pseudo code

The [sequence diagram](8-snapshots.puml) is the reference. Each numbered step below details the step with the same number in it.

```text
function take_snapshot(core, map, disk):
    // 1. Log long enough and something new applied: snapshot the map
    if size(core.log) <= snapshot_threshold or core.commit_index <= core.snapshot.last_index:
        return
    last_index = core.commit_index
    snapshot = Snapshot(last_index, term_at(core, last_index), pairs(map))

    // 2. Replace the snapshot file, then the log
    saved = disk.replace_snapshot(snapshot) and disk.replace_log(core.term, core.vote, core.log after last_index)
    if saved is Error:
        print(saved.error)
        exit(1)
    core.step(Compacted(snapshot))                                   // its output is empty


function on_compacted(core, snapshot):
    drop core.log up to snapshot.last_index
    core.snapshot = snapshot


function send_snapshot(core, follower, output):
    // 3. Send the whole snapshot
    output.send.add(follower, InstallSnapshot(core.term, core.me,
                                              core.snapshot.last_index, core.snapshot.last_term,
                                              core.snapshot.data, core.round))


function on_install_snapshot(core, from, request, output):
    // 4. A leader of its term, or refuse
    adopt_higher_term(core, request.term, output)                    // calls 3
    if request.term != core.term:
        (hint_index, hint_term) = last_not_after_term(core, request.last_index, request.last_term)
        // round 0, as for a request of a passed term in 4, step 3
        output.send.add(from, AppendReply(core.term, 0, Refused,
                                          request.last_index, hint_index, hint_term))
        return
    core.role = Follower
    core.election_elapsed = 0
    core.leader = request.leader

    // 5. Nothing new: keep its own state
    if request.last_index <= core.commit_index:
        output.send.add(from, AppendReply(core.term, request.round, Accepted, request.last_index))
        return

    // 6. Install it
    if request.last_index <= last_index(core) and term_at(core, request.last_index) == request.last_term:
        drop core.log up to request.last_index
    else:
        drop all of core.log
    core.snapshot = Snapshot(request.last_index, request.last_term, request.data)
    core.commit_index = request.last_index
    output.install = core.snapshot
    release_indexed_reads(core, output)                              // calls 9

    // 7. Reply; the leader takes it as in 4, step 5
    output.send.add(from, AppendReply(core.term, request.round, Accepted, request.last_index))


function save_installed_snapshot(snapshot, core, disk):
    // step 6, the node's part before the reply leaves (2, step 3)
    return disk.replace_snapshot(snapshot) and disk.replace_log(core.term, core.vote, core.log)


function load_installed_snapshot(snapshot, waiting_clients, waiting_forwards):
    // step 6, the node's part before later entries are applied (2, step 6)
    answer_clients_covered_by_snapshot(snapshot.last_index, waiting_clients, waiting_forwards)   // calls 6
    return map_from_snapshot(snapshot)
```

A failed replace stops the node, as a failed save does in [2. Node loop](2-node-loop.md), step 4: nothing was sent, and the next start reads the files that were renamed. `disk.replace_snapshot` and `disk.replace_log` each write a temporary file, sync it, rename it over the old one, then sync the folder (DESIGN, On-disk format). The snapshot comes first, so a crash between the two leaves a log whose covered entries are skipped at startup. `snapshot_threshold` is N, 100 entries under Maelstrom (DESIGN, Time and randomness). In `take_snapshot`, the commit index is also the last applied index, the loop applies every committed entry at its step 6, before step 7. The leader takes the reply in `on_append_reply` ([4. Replication](4-replication.md), step 5), so its match and next indexes move as for entries; it resends the snapshot at a later tick if the reply is lost.

## Compared with

- Figure 13's receiver rules 6 and 7 are step 6: keep the entries after the snapshot only when the log holds its last entry with the same term, otherwise discard the log. The Antithesis post's bug 3 came from HashiCorp Raft not discarding the log in that second case.
- MIT's Raft lab: a snapshot must "only advance the service's state", which step 5 ensures for a snapshot older than what the follower has committed.
