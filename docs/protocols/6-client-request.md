# 6. Client request

**Inputs:** given by [2. Node loop](2-node-loop.md):
- `request`: a client's message, a `read`, `write` or `cas` unless something is wrong, with its `msg_id`. The client is bound to this node and never resends
- `proposed`: from the core's output for that request: the index and term of the entry it appended, or none when it doesn't lead
- `forwarded`: from the same output, the id the core forwarded the request to its leader under, or none
- `waiting_clients`: the requests this node proposed and hasn't answered, by entry index and term
- `waiting_forwards`: the requests this node forwarded and hasn't answered, by id

**Output:** one answer per request, at most: refused at once, or answered when its entry is applied, or `13` when a snapshot, a term change or the end of its inputs leaves it unknown.

With the read index switch on, a read goes through step 1 only, then to [9. Faster reads](9-faster-reads.md). Writes and `cas` always come here. The switch keeps both read paths, so their latency can be compared (DESIGN, Goals).

**Calls:** none. The map's result comes from [7. Apply to the map](7-apply.md), through the loop.

**Called by:**
- [2. Node loop](2-node-loop.md), at step 1, for each client's message (step 1), at step 2, right after the core's step for a request (steps 2 and 3), and at step 6, for each applied entry (step 5) and, once they are applied, when the core's term changed (step 6)
- [8. Snapshots](8-snapshots.md), when an installed snapshot covers entries this node was waiting on, or may cover its forwards (step 5)
- [2. Node loop](2-node-loop.md), when its inputs close, for every client still waiting (step 5)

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


function note_or_refuse(request, output, waiting_clients, waiting_forwards):
    // 2. Refuse: nothing was proposed or forwarded, no leader is known
    if output.proposed is none and output.forwarded is none:
        reply(request, Error(11, "no leader known"))
        return

    // 3. Note who waits
    if output.proposed is not none:
        waiting_clients[(output.proposed.index, output.proposed.term)] = request
    else:
        waiting_forwards[output.forwarded] = request


function core_takes_forward(core, from, forward):                // in the core
    // 4. The leader takes the forward
    adopt_higher_term(core, forward.term, output)                    // calls 3
    if core.role is Leader and forward.term == core.term and (from, forward.id) not in core.placed_forwards:
        core.placed_forwards.add((from, forward.id))
        append to the log: Entry(core.term, Forwarded(from, forward.id, forward.command))
    // otherwise it is dropped, with no reply


function answer_waiting_client(entry, result, waiting_clients, waiting_forwards, me):
    // 5. Answer, then forget it
    for (index, term) in waiting_clients where index == entry.index:
        request = waiting_clients.remove((index, term))
        if term == entry.term:
            reply(request, result)
        else:
            reply(request, Error(11, "another entry took its place; it will never be applied"))
    if entry.payload is Forwarded and entry.payload.from == me:
        request = waiting_forwards.remove(entry.payload.id)
        if request is not none:
            reply(request, result)


function answer_clients_covered_by_snapshot(snapshot_last_index, waiting_clients, waiting_forwards):
    for (index, term) in waiting_clients where index <= snapshot_last_index:
        request = waiting_clients.remove((index, term))
        reply(request, Error(13, "a snapshot was loaded; it may have been applied"))
    for id in waiting_forwards:
        request = waiting_forwards.remove(id)
        reply(request, Error(13, "a snapshot was loaded; it may have been applied"))


function answer_clients_when_inputs_close(waiting_clients, waiting_forwards):
    for (index, term) in waiting_clients:
        request = waiting_clients.remove((index, term))
        reply(request, Error(13, "the node is stopping; it may be applied"))
    for id in waiting_forwards:
        request = waiting_forwards.remove(id)
        reply(request, Error(13, "the node is stopping; it may be applied"))


function answer_forwards_when_term_changes(waiting_forwards):
    // 6. Forwards wait no longer, once the input's entries are applied: one the same input
    //    committed was answered with its result in step 5
    for id in waiting_forwards:
        request = waiting_forwards.remove(id)
        reply(request, Error(13, "the term changed; the old leader may have appended it"))

    // 7. A node that stops leading keeps waiting_clients:
    //    each is answered as its entry gets applied, whoever commits it
```

`core.leader` is the leader the core last heard from this term ([4. Replication](4-replication.md), step 2). `core.placed_forwards` is the forwards this core has appended as leader of its term, cleared when it becomes leader ([3. Election](3-election.md), step 5). An entry is applied once ([2. Node loop](2-node-loop.md), step 6), so step 5 answers each request once.

A forward carries the follower's term, a random id from the core's seeded generator, and the command. Step 4 first adopts a higher term, as for any message that carries one (Figure 2: "If RPC request or response contains term T > currentTerm: set currentTerm = T, convert to follower"). A correct run never reaches that case; a follower forwards only to the leader it heard in its own term, from that leader's message of that term, and terms never fall, so the receiver's term is at least the forward's. The call keeps the rule the same for every message. The leader appends it with the follower's id, so the follower finds its request when that entry applies, and sends no reply. A forward the leader doesn't append, because it no longer leads the forward's term or has appended that id already, gets no reply either: a repeated id is the network's duplicate of one already placed, and the others are answered by step 6 when the follower's term changes, or by the client giving up. A follower can't tell that another entry took its forward's place, since it never learns the entry's index, so a forward that is replaced is answered `13` at the term change, where an appended request gets `11`.

`waiting_clients` is keyed by index and term, since one index can wait twice: a leader of term 1 proposes at index 7, loses it to a conflict, leads again in term 3 and proposes at 7 before anything is applied there. Keyed by index alone, the second request would replace the first, which would never be answered. The first isn't refused at that moment either, its entry may still be committed by a later leader that holds it. Once index 7 is applied, each waiting client is answered, the one of the entry's term with the result and the other with 11.

## Error codes

An answer to a client is a result or an error with a code. Maelstrom sorts each error as definite or indefinite: "A definite error means that the requested operation definitely did not (and never will) happen. An indefinite error means that the operation might have happened, or might never happen, or might happen at some later time." The checker reads the history with that in mind, so "it's important that you never return a definite error under indefinite conditions. When in doubt, indefinite is always safe" (Maelstrom's protocol, `maelstrom-480a819-doc-protocol.md` L144-L150).

| Code | Name | Definite? | This node answers it when |
|---|---|---|---|
| 10 | not-supported | yes | the request isn't a `read`, `write` or `cas` |
| 11 | temporarily-unavailable | yes | nothing was proposed or forwarded (no leader is known), or the entry this node appended can never commit because another took its place |
| 12 | malformed-request | yes | a field the request type needs is missing |
| 13 | crash | no | the request was proposed or forwarded and the node can't tell what became of it: it stops, a snapshot covers the entry or may cover a forward, or its term changed while a forward waited. The entry may be committed and applied by the other nodes, or already was |
| 20 | key-does-not-exist | yes | a `read` or `cas` of a key that isn't in the map |
| 22 | precondition-failed | yes | a `cas` whose `from` isn't the stored value |

So 11 is for requests that did not and never will happen, and 13 for requests that still might: giving 11 to a proposed entry that another node commits would tell the checker a write never happened when it did. Code and name are Maelstrom's, from its table (L155-L165 of the same file).

## Exits

| Exit | Answer | Definite? |
|---|---|---|
| Not a `read`, `write` or `cas` | `10 not-supported` | yes: nothing was proposed |
| A `read`, `write` or `cas` missing a field | `12 malformed-request` | yes: nothing was proposed |
| The node knows no leader | `11 temporarily-unavailable`, no leader known | yes: nothing was proposed or forwarded |
| Its entry applied: `read` of a key that exists | `read_ok`, the value | |
| Its entry applied: `read` of a missing key | `20 key-does-not-exist` | yes |
| Its entry applied: `write` | `write_ok` | |
| Its entry applied: `cas`, the value matches | `cas_ok` | |
| Its entry applied: `cas` of a missing key | `20 key-does-not-exist` | yes: applied, with no effect |
| Its entry applied: `cas`, another value | `22 precondition-failed` | yes: applied, with no effect |
| Another entry applied at its index | `11 temporarily-unavailable` | yes: an entry never moves, so this one can never be committed |
| Its forward applied (an entry holding its id) | the same answers as for an appended request whose entry applied | |
| Its term changes while it waits on a forward | `13 crash` | no: the old leader may have appended it |
| A snapshot is loaded while it waits on a forward | `13 crash` | no: the snapshot may cover it |
| Its index covered by an installed snapshot | `13 crash` | no: it may be in the snapshot |
| Its inputs close while it waits (stdin closed) | `13 crash` | no: it may be applied later by the others |
| Its forward dropped (the leader no longer leads that term) or lost | none, until its term changes (`13`) | the client counts it as indefinite, a read as failed |
| The node crashes, or the client gives up (~1 s) | none | the client counts it as indefinite, a read as failed |

## Compared with

- The paper (§8) refuses at a follower and names the leader. Here a follower forwards, as etcd's raft does (`raft.go` L1712-L1721: a follower sends a proposal to its leader, or drops it without one) and as Maelstrom's chapter does (`04-committing.md` L133-L152, relaying the leader's answer). It matches its request when the entry applies, by an id the entry carries, as etcd's server does (`server.go` L1951-L2037: `IsRegistered(id)`, then `Trigger(id, …)`) and MIT's KV lab asks. The paper's serial numbers aren't needed, they guard against a client that retries with a new leader, and Maelstrom's clients never resend, the leader's `placed_forwards` guards against the network's duplicates instead (DESIGN, Client requests).
- A forward the leader can't place gets no reply. In etcd a follower passes a proposal on to the leader it knows and drops it only when it knows none (`raft.go` L1712-L1721), proposals carry no term (L538-L542), and one that never applies ends in a timeout error (`server.go` L2490-L2513). Here the forward carries its term, so a node that doesn't lead that term drops it, and the follower's term change answers `13`, indefinite.
- Maelstrom's protocol: "never return a definite error under indefinite conditions". Each definite answer above says why nothing happened, or why the request had no effect.
- Closing the inputs answers 13 (`crash`, an indefinite error: the request may still be applied) to each waiting client. Maelstrom's protocol: "When in doubt, indefinite is always safe". Maelstrom itself kills a node, and its stdin closes only after (`SOURCES.md`, L3 and L4).
- A message of an unknown type gets 10 from `maelstrom-node`'s `done` and from Maelstrom's Python demo node, as in step 1. Maelstrom's Go and Ruby demo nodes stop instead, which would let a client stop a node.
