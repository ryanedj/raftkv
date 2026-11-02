# 1. Node startup

**Inputs:** given by Maelstrom and the `maelstrom-node` runtime when the node starts:
- `init`: Maelstrom's first message to the node, with `node_id` (this node) and `node_ids` (every node, this one included); the runtime records both before calling the handler
- `disk`: what this node saved before, possibly nothing (a first start)

**Output:** a running node: its core and map, handed to [2. Node loop](2-node-loop.md) on a thread of its own, and `init_ok` sent by the runtime; or an exit, without `init_ok`. After that, every message handed to the loop.

**Calls:** [2. Node loop](2-node-loop.md), at step 4.

**Called by:** the user.

## Pseudo code

The [sequence diagram](1-node-startup.puml) is the reference. Each numbered step below details the step with the same number in it.

```text
function main():
    runtime = maelstrom_node_runtime(handler = NodeHandler(disk, inputs: unset))
    result = runtime.run()
    if result is Error:
        print(result.error)
        exit(1)


function NodeHandler.process(runtime, message):
    if message is init:
        // 1. Record this node's id and the others', then call the handler (the runtime does)
        me = runtime.node_id()
        peers = runtime.nodes() without me

        // 2. Load what was saved
        saved = disk.read_all()
        if saved is Nothing:
            saved = (term: 0, vote: none, snapshot: empty_snapshot, log: empty)

        // 3. Fail: no init_ok, the node exits
        if saved is Damaged:
            return Error(saved.reason)

        // 4. Rebuild the map, start the core, start the loop
        map = map_from_snapshot(saved.snapshot)
        seed = random_seed_from_os()
        core = new_core(me, peers, seed, saved.term, saved.vote, saved.snapshot, saved.log)
        (inputs_sender, inputs_receiver) = new_channel()
        set inputs to inputs_sender, once
        start a thread: run_node_loop(core, map, disk, inputs_receiver, runtime)    // calls 2
        return Ok

    // 5. Pass it to the loop
    if inputs is unset:
        return Ok
    inputs.send(message)
    return Ok
```

`empty_snapshot` is an empty map, with `last_index` and `last_term` both 0. The core keeps the snapshot so that, as leader, it can send it to a follower behind it ([8. Snapshots](8-snapshots.md), step 3). `disk.read_all` reads the snapshot file, then replays the log (DESIGN, On-disk format): the last term-and-vote record wins, an entry replaces every entry from its index on, entries the snapshot covers are skipped, and a cut or damaged last record is dropped, since it was never fully synced. A damaged record before the last one, or a snapshot file that doesn't read back, is `Damaged`.

The runtime sends `init_ok` after the handler returns, and none when it returns an error that isn't an RPC error; `run` then ends with that error (DESIGN, Maelstrom I/O). A message that arrives before step 4 has run (another node may start sending while this one loads) is dropped, as a lost message, which Raft tolerates. The channel is a std channel: sending into it never waits, so the runtime's tasks never block.

## Exits

| Exit | `init_ok` | Next |
|---|---|---|
| Nothing saved: a first start | sent | the loop, as a follower in term 0 |
| Saved state reads back whole | sent | the loop, as a follower in the saved term |
| Saved state damaged or unreadable | not sent | exit, with the reason printed |
| A message before step 4 | | dropped |
