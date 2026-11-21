# 6. Client request

**Inputs:** given by [2. Node loop](2-node-loop.md):
- `request`: a client's message, a `read`, `write` or `cas` unless something is wrong, with its `msg_id`. The client is bound to this node and never resends
- `proposed`: from the core's output for that request: the index and term of the entry it appended, or none when it doesn't lead
- `waiting_clients`: the requests this node proposed and hasn't answered, by entry index and term

**Output:** one answer per request, at most: refused at once, or answered when its entry is applied or covered by a snapshot.

With the read index switch on, a read goes through step 1 only, then to [9. Faster reads](9-faster-reads.md). Writes and `cas` always come here. The switch keeps both read paths, so their latency can be compared (DESIGN, Goals).

**Calls:** none. The map's result comes from [7. Apply to the map](7-apply.md), through the loop.

**Called by:**
- [2. Node loop](2-node-loop.md), at step 1, for each client's message (step 1), at step 2, right after the core's step for a request (steps 2 and 3), and at step 6, for each applied entry (step 4)
- [8. Snapshots](8-snapshots.md), when an installed snapshot covers entries this node was waiting on (step 4)
- [2. Node loop](2-node-loop.md), when its inputs close, for every client still waiting (step 4)

## Pseudo code

The [sequence diagram](6-client-request.puml) is the reference. Each numbered step below details the step with the same number in it.

```text
function command_for(request):
    // 1. Propose it, if it's a request
    if request.type is not read, write or cas:
        reply(request, Error(10, request.type + " is not supported"))
        return none
    if request lacks a field its type needs:
        reply(request, Error(12, "malformed " + request.type))
        return none
    return Command(request.type, request.key, request.value, request.from, request.to)


function note_or_refuse(request, proposed, core, waiting_clients):
    // 2. Refuse: nothing was proposed
    if proposed is none:
        reply(request, Error(11, "not the leader; last heard from: " + (core.leader or "none")))
        return

    // 3. Note who waits
    waiting_clients[(proposed.index, proposed.term)] = request


function answer_waiting_client(entry, result, waiting_clients):
    // 4. Answer, then forget it
    for (index, term) in waiting_clients where index == entry.index:
        request = waiting_clients.remove((index, term))
        if term == entry.term:
            reply(request, result)
        else:
            reply(request, Error(11, "another entry took its place; it will never be applied"))


function answer_clients_covered_by_snapshot(snapshot_last_index, waiting_clients):
    for (index, term) in waiting_clients where index <= snapshot_last_index:
        request = waiting_clients.remove((index, term))
        reply(request, Error(13, "covered by a snapshot; it may have been applied"))


function answer_clients_when_inputs_close(waiting_clients):
    for (index, term) in waiting_clients:
        request = waiting_clients.remove((index, term))
        reply(request, Error(13, "the node is stopping; it may be applied"))

    // 5. A node that stops leading keeps waiting_clients:
    //    each is answered as its entry gets applied, whoever commits it
```

`core.leader` is the leader the core last heard from this term ([4. Replication](4-replication.md), step 2). An entry is applied once ([2. Node loop](2-node-loop.md), step 6), so step 4 answers each request once.

`waiting_clients` is keyed by index and term, since one index can wait twice: a leader of term 1 proposes at index 7, loses it to a conflict, leads again in term 3 and proposes at 7 before anything is applied there. Keyed by index alone, the second request would replace the first, which would never be answered. The first isn't refused at that moment either, its entry may still be committed by a later leader that holds it. Once index 7 is applied, each waiting client is answered, the one of the entry's term with the result and the other with 11.

## Error codes

An answer to a client is a result or an error with a code. Maelstrom sorts each error as definite or indefinite: "A definite error means that the requested operation definitely did not (and never will) happen. An indefinite error means that the operation might have happened, or might never happen, or might happen at some later time." The checker reads the history with that in mind, so "it's important that you never return a definite error under indefinite conditions. When in doubt, indefinite is always safe" (Maelstrom's protocol, `maelstrom-480a819-doc-protocol.md` L144-L150).

| Code | Name | Definite? | This node answers it when |
|---|---|---|---|
| 10 | not-supported | yes | the request isn't a `read`, `write` or `cas` |
| 11 | temporarily-unavailable | yes | nothing was proposed (the node doesn't lead), or the entry can never commit because another took its place |
| 12 | malformed-request | yes | a field the request type needs is missing |
| 13 | crash | no | the request was proposed and the node can't tell what became of it: it stops, or a snapshot covers the entry. The entry may be committed and applied by the other nodes, or already was |
| 20 | key-does-not-exist | yes | a `read` or `cas` of a key that isn't in the map |
| 22 | precondition-failed | yes | a `cas` whose `from` isn't the stored value |

So 11 is for requests that did not and never will happen, and 13 for requests that still might: giving 11 to a proposed entry that another node commits would tell the checker a write never happened when it did. Code and name are Maelstrom's, from its table (L155-L165 of the same file).

## Exits

| Exit | Answer | Definite? |
|---|---|---|
| Not a `read`, `write` or `cas` | `10 not-supported` | yes: nothing was proposed |
| A `read`, `write` or `cas` missing a field | `12 malformed-request` | yes: nothing was proposed |
| The node doesn't lead | `11 temporarily-unavailable`, naming the leader last heard | yes: nothing was proposed |
| Its entry applied: `read` of a key that exists | `read_ok`, the value | |
| Its entry applied: `read` of a missing key | `20 key-does-not-exist` | yes |
| Its entry applied: `write` | `write_ok` | |
| Its entry applied: `cas`, the value matches | `cas_ok` | |
| Its entry applied: `cas` of a missing key | `20 key-does-not-exist` | yes: applied, with no effect |
| Its entry applied: `cas`, another value | `22 precondition-failed` | yes: applied, with no effect |
| Another entry applied at its index | `11 temporarily-unavailable` | yes: an entry never moves, so this one can never be committed |
| Its index covered by an installed snapshot | `13 crash` | no: it may be in the snapshot |
| Its inputs close while it waits (stdin closed) | `13 crash` | no: it may be applied later by the others |
| The node crashes, or the client gives up (~1 s) | none | the client counts it as indefinite, a read as failed |

## Compared with

- The paper (§8) refuses at a follower and names the leader, as step 2 does. Its serial numbers against duplicates aren't needed here, they guard against a client that retries with a new leader, and Maelstrom's clients never resend (DESIGN, Client requests).
- Maelstrom's protocol: "never return a definite error under indefinite conditions". Each definite answer above says why nothing happened, or why the request had no effect.
- Closing the inputs answers 13 (`crash`, an indefinite error: the request may still be applied) to each waiting client. Maelstrom's protocol: "When in doubt, indefinite is always safe". Maelstrom itself kills a node, and its stdin closes only after (`SOURCES.md`, L3 and L4).
- A message of an unknown type gets 10 from `maelstrom-node`'s `done` and from Maelstrom's Python demo node, as in step 1. Maelstrom's Go and Ruby demo nodes stop instead, which would let a client stop a node.
