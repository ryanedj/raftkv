# 7. Apply to the map

**Inputs:** given by [2. Node loop](2-node-loop.md), at its step 6:
- `map`: the key-value map, keys and values as Maelstrom sends them (any JSON value)
- `entry`: a newly committed log entry, in log order: a client's command (appended by the leader, or forwarded to it by a follower, which then also carries the follower's id), or a leader's no-op

**Output:** the map after the entry, and the result to answer with: `read_ok` with the value, `write_ok`, `cas_ok`, or an error; nothing for a no-op.

**Calls:** none.

**Called by:** [2. Node loop](2-node-loop.md), at step 6, once per committed entry.

## Pseudo code

This protocol has no diagram of its own: its reference is step 6 of the [sequence diagram](2-node-loop.puml) of [2. Node loop](2-node-loop.md).

```text
function apply_to_map(map, entry):
    // 1. A no-op changes nothing
    if entry.command is NoOp:
        return Nothing

    // 2. Each operation, on its key (a forwarded entry's command is its payload's command)
    command = entry.command
    if command.type is Read:
        if command.key not in map:
            return Error(20, "key does not exist")
        return ReadOk(map[command.key])
    if command.type is Write:
        map[command.key] = command.value
        return WriteOk
    if command.type is Cas:
        if command.key not in map:
            return Error(20, "key does not exist")
        if map[command.key] != command.from:
            return Error(22, "expected " + command.from + ", found " + map[command.key])
        map[command.key] = command.to
        return CasOk
```

Every node applies the same entries in the same order, so every map goes through the same states; only the node holding the waiting client sends the result, the leader or the follower that forwarded it ([6. Client request](6-client-request.md), step 5). A read goes through the log like the others, so its answer reflects every entry committed before it (DESIGN, Goals: reads through the log first).

## Compared with

- Maelstrom's `lin-kv` workload: `cas` "Returns error 20 if the key doesn't exist, and 22 if the `from` value doesn't match"; a missing key isn't `null` in `lin-kv`, unlike its transactional workloads.
