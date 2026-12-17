# 1. Node startup

**Inputs:** given by Maelstrom and the `maelstrom-node` runtime when the node starts:
- `init`: Maelstrom's first message to the node, with `node_id` (this node) and `node_ids` (every node, this one included); the runtime records both before calling the handler
- `arguments`: the command line, `[--read-index] [FOLDER]`. `--read-index` is the read switch: the node answers reads through a read index ([9. Faster reads](9-faster-reads.md)), and without it through the log ([6. Client request](6-client-request.md)). Maelstrom passes whatever follows `--` on its own command line to each node
- `disk`: what this node saved before, possibly nothing (a first start). Its folder is the folder argument, with none, a new folder that is never reloaded

**Output:** a running node: its core and map, handed to [2. Node loop](2-node-loop.md) on a thread of its own, and `init_ok` sent by the runtime; or an exit, without `init_ok`. After that, every message handed to the loop, until stdin closes and the loop has handled them all, answering `13` (crash, an indefinite error, the request may still be applied, see the [error codes](6-client-request.md#error-codes)) to each client still waiting for a commit, and `11` to each read still waiting for a read index (a read changes nothing, so the error is definite).

**Calls:** [2. Node loop](2-node-loop.md), at step 4, and waits for it to end at step 6.

**Called by:** the user.

## Pseudo code

The [sequence diagram](1-node-startup.puml) is the reference. Each numbered step below details the step with the same number in it.

```text
function main(arguments):
    // an argument starting with "--" other than --read-index, or a second folder, is an error
    (read_index, folder) = parse(arguments)
    if arguments are invalid:
        print(why)
        exit(1)
    runtime = maelstrom_node_runtime(handler = NodeHandler(folder, read_index, inputs: unset))
    start a thread: copy each line of stdin to stdin_lines, until one isn't UTF-8
    result = runtime.run(stdin_lines)

    // 6. Stdin closed: the loop handles what it was handed, answers the clients still waiting
    //    with 13 (indefinite error, they may be applied), the reads waiting for a read index
    //    with 11, then stops
    if inputs is set:
        close inputs
        stopped = wait for the loop's thread to end
        if stopped is Error:
            print(stopped.error)
            exit(1)
        wait for the runtime's last sends
    if a line of stdin wasn't UTF-8:
        print why
        exit(1)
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
            saved = (term: 0, vote: none, snapshot: none, log: empty)

        // 3. Fail: no init_ok, the node exits
        if saved is Damaged:
            return Error(saved.reason)

        // 4. Rebuild the map, start the core, start the loop
        map = map_from_snapshot(saved.snapshot)
        seed = random_seed_from_os()
        core = new_core(me, peers, seed, saved.term, saved.vote, saved.snapshot, saved.log)
        (inputs_sender, inputs_receiver) = new_channel()
        set inputs to inputs_sender, once
        start a thread: run_node_loop(core, map, disk, inputs_receiver, runtime, read_index)    // calls 2
        return Ok

    // 5. Pass it to the loop
    if inputs is unset:
        return Ok
    if inputs.send(message) is Error:
        return Error("the node loop has stopped")
    return Ok
```

The arguments are checked before the runtime starts, so a node given an argument it doesn't know never reads stdin and sends no `init_ok`. Without that check a typo such as `--read-idnex` would be taken for the folder, and the run would read through the log without a word. The node prints which read path it runs at `init`, so its log records it, and Maelstrom's `jepsen.log` records the arguments it launched the node with (`launching <bin> [args]`).

With no snapshot, `map_from_snapshot` gives an empty map and the core counts its `last_index` and `last_term` as 0. The core keeps the snapshot so that, as leader, it can send it to a follower behind it ([8. Snapshots](8-snapshots.md), step 3). `disk.read_all` reads the snapshot file, then replays the log (DESIGN, On-disk format): the last term-and-vote record wins, an entry replaces every entry from its index on, entries the snapshot covers are skipped, and a cut or damaged last record is dropped, since it was never fully synced. A record whose checksum fails with bytes after it, a record that isn't readable, or a snapshot file that doesn't read back, is `Damaged`. A length running past the end of the file is a cut record wherever it sits, and is dropped with everything after it

The runtime sends `init_ok` after the handler returns, and none when it returns an error that isn't an RPC error; `run` then ends with that error (DESIGN, Maelstrom I/O). A message that arrives before step 4 has run (another node may start sending while this one loads) is dropped, as a lost message, which Raft tolerates. The channel is a std channel: sending into it never waits, so the runtime's tasks never block. A send fails only once the loop has stopped, which a panic would do, the handler's error then ends the runtime, so the node exits rather than read messages it never answers (DESIGN, Assumptions: a node follows the protocol or stops).

The node reads stdin on a thread of its own and hands the lines to the runtime (`maelstrom-node`'s `run_with`). tokio's own stdin read can't be cancelled, and a runtime waits for it when it ends, so an error would otherwise keep the node running until the next line came in. A line that isn't a JSON message ends the runtime with an error, and the node exits. That includes a line that isn't UTF-8, which JSON must be (RFC 8259, §8.1): on such a line the runtime would stop reading for good, so the thread stops there instead, the runtime sees the end of its input, and the node exits with the reason once the loop has answered what it was handed (step 6).

Step 6 runs when stdin closes. `run` returns once the runtime's own tasks are done, but the loop may still hold messages, and since it keeps the runtime, which keeps the handler and so `inputs`, the channel can't close by itself. Closing `inputs` lets the loop answer what it was handed and return ([2. Node loop](2-node-loop.md)); its answers go out before the node exits. Maelstrom never takes this path, since it kills each node at the end of a test, it makes the end of a run deterministic for the tests.

## Exits

| Exit | `init_ok` | Next |
|---|---|---|
| An argument other than `--read-index` that starts with `--`, or a second folder | not sent | exit, with the reason printed, before stdin is read |
| Nothing saved: a first start | sent | the loop, as a follower in term 0 |
| Saved state reads back whole | sent | the loop, as a follower in the saved term |
| Saved state damaged or unreadable | not sent | exit, with the reason printed |
| A message before step 4 | | dropped |
| A message once the loop has stopped | | exit, with the reason printed |
| A line that isn't a JSON message | | exit, with the reason printed |
| A message from another node that isn't Raft's | | exit, with the reason printed |
| Stdin closed | | every message handed to the loop handled, each client still waiting for a commit answered `13 crash`, an indefinite error since it may still be applied ([error codes](6-client-request.md#error-codes)), each read still waiting for a read index answered `11`, then exit |
