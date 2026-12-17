# 2. Node loop

**Inputs:** given by [1. Node startup](1-node-startup.md):
- `core`: the Raft core, started as a follower
- `map`: the key-value map, rebuilt from the snapshot
- `disk`: where the term, the vote, the log and the snapshot are saved
- `inputs`: the receiving end of the channel the handler feeds with every message after `init` (1, step 5): the other nodes' Raft messages and the clients' requests
- `runtime`: `maelstrom-node`'s runtime, to send and reply through
- `read_index`: the read switch, from the node's arguments (1): when on, a client's `read` goes through [9. Faster reads](9-faster-reads.md), otherwise through the log like a write

**Output:** none: the loop runs on a thread of its own until `inputs` closes, once stdin has closed ([1. Node startup](1-node-startup.md), step 6), or until the node exits, when Maelstrom kills it at the end of a test, a save fails (steps 4 and 7), or a message from another node or a send can only be a bug (steps 1 and 5).

**Calls:**
- [6. Client request](6-client-request.md), at steps 1 and 2 for each client request, at step 6 for each applied entry and, once they are applied, when the core's term changed, and at step 1 when `inputs` closes
- [7. Apply to the map](7-apply.md), at step 6
- [8. Snapshots](8-snapshots.md), at step 7, and at steps 3 and 6 when the core installed a snapshot sent by the leader
- [9. Faster reads](9-faster-reads.md), at step 1 for a read when the read index switch is on, and when `inputs` closes, at step 2 through `core.step` for a `ReadIndex` or `ReadIndexReply`, and at step 6 to answer reads

**Called by:** [1. Node startup](1-node-startup.md), at step 4; step 6 waits for it to end.

## Pseudo code

The [sequence diagram](2-node-loop.puml) is the reference. Each numbered step below details the step with the same number in it.

```text
function run_node_loop(core, map, disk, inputs, runtime, read_index):
    enter the runtime's tokio context
    next_tick = now() + tick_interval
    waiting_clients = empty
    waiting_forwards = empty
    read_requests = empty

    loop:
        // 1. Take the next input, one at a time
        message = inputs.recv_timeout(next_tick - now())
        if message is Disconnected:
            answer_clients_when_inputs_close(waiting_clients, waiting_forwards)   // calls 6
            refuse_reads_when_inputs_close(read_requests)                         // calls 9
            return
        if message is Timeout:
            input = Tick
            next_tick = next_tick + tick_interval
        else if message comes from another node:
            raft_message = parse(message.body)
            if raft_message is Error:
                print(raft_message.error)
                exit(1)
            input = Message(message.src, raft_message)
        else:
            command = command_for(message)                                // calls 6
            if command is none:
                continue
            if command is a read and read_index:
                input = read_input(message, command, read_requests)       // calls 9
            else:
                input = Propose(command)

        // 2. Step the core
        term_before = core.term
        output = core.step(input)
        if input is Propose:
            note_or_refuse(message, output, waiting_clients, waiting_forwards)   // calls 6

        // 3. Save, then sync
        if output.save is not none or output.entries is not empty:
            saved = disk.save(output.save, output.entries) and disk.sync()

            // 4. Print why and exit, sending nothing
            if saved is Error:
                print(saved.error)
                exit(1)
        if output.install is not none:
            saved = save_installed_snapshot(output.install, core, disk)  // calls 8
            if saved is Error:
                print(saved.error)
                exit(1)

        // 5. Send
        for (to, raft_message) in output.send:
            sent = runtime.send_async(to, raft_message)
            if sent is Error:
                print(sent.error)
                exit(1)

        // 6. Apply, in log order
        if output.install is not none:
            map = load_installed_snapshot(output.install, waiting_clients, waiting_forwards)   // calls 8
        for entry in output.committed:
            result = apply_to_map(map, entry)                             // calls 7
            answer_waiting_client(entry, result, waiting_clients, waiting_forwards, me)   // calls 6
        answer_reads(output, map, read_requests)                          // calls 9
        if core.term != term_before:
            answer_forwards_when_term_changes(waiting_forwards)           // calls 6

        // 7. Take a snapshot
        if core.log_length() > snapshot_threshold and core.commit_index > core.snapshot_last_index():
            take_snapshot(core, map, disk)                                // calls 8
```

`core.step` sends each input to its protocol: a `Tick` to [4. Replication](4-replication.md), step 1, when leading, otherwise to [3. Election](3-election.md), step 1; `RequestVote` and `VoteReply` to 3; `AppendEntries` and `AppendReply` to 4; `InstallSnapshot` to [8. Snapshots](8-snapshots.md); `Compacted` to 8; `Propose` to the leader's log, or as a `Forward` to the leader it knows when following; `Forward` to [6. Client request](6-client-request.md), step 4; `Read`, `ReadIndex` and `ReadIndexReply` to [9. Faster reads](9-faster-reads.md).

`output.proposed` is the index and term of the entry a proposal appended, or none when the core doesn't lead. `output.forwarded` is the id a proposal was forwarded under, or none, and both are none when no leader is known. `output.install` is a snapshot from the leader that the core installed, saved before anything is sent, loaded into the map before any later entry is applied. `disk.save` appends a term-and-vote record if they changed, then the new entries, which replace any entries from their index on when the log is replayed (DESIGN, On-disk format). Under Maelstrom, `tick_interval` is 50 ms and `snapshot_threshold` 100 entries (DESIGN, Time and randomness).

Sending goes through `maelstrom-node` (DESIGN, Maelstrom I/O). Entering the runtime's context once (tokio's `Handle::enter`) lets this thread call `send_async`, which spawns the send on the runtime. Raft's messages go one way with `send_async`, never `reply`: the runtime takes any message carrying `in_reply_to` as the answer to one of its own calls and drops it. Answers to clients (`reply` in [6. Client request](6-client-request.md) and [9. Faster reads](9-faster-reads.md)) do use the runtime's `reply`, spawned the same way. The saves and syncs of step 3 block only this thread, never the runtime's tasks, and every send of a step is spawned after its sync returns.

`send_async` fails only when a message can't be serialized, and a message from another node fails to parse only when the two disagree on its format. Every node runs one binary and the network doesn't corrupt, so either is a bug, and the node stops (DESIGN, Messages).
