# raftkv
A key-value store replicated with Raft, checked for linearizability by Maelstrom.

Status: L5 done, last changed 2026-11-22.

This document holds the scope and the design decisions, with the reason for each. The steps of each part are in the [protocols](protocols/), how raftkv is tested in [TESTING.md](TESTING.md), and how it is built in [DEVELOPMENT.md](DEVELOPMENT.md).

## What it does

Maelstrom starts several copies of a node, connects them through a simulated network, and sends `read`, `write` and `cas` requests to any of them. The nodes elect a leader. A follower that gets a request forwards it to the leader. The leader appends each request to its log and copies the log to the others. Once a majority holds an entry, it is committed. Each node applies committed entries to its key-value map in log order as it learns they are committed, and the node that took the client's request answers once its own map has applied the entry.

Meanwhile Maelstrom cuts the network into partitions. At the end it checks that the answers are linearizable, as if a single copy of the map had applied each operation at one instant between its request and its answer.

Each node has two parts. The core is Raft itself and does no I/O. It takes an input and returns what to save, send and apply. The rest of the node handles Maelstrom's messages, the timer and the disk.

## Goals

What I want to learn:
- Leader election, with terms, votes and randomized timeouts
- Log replication and the commit index, and why logs that agree on one entry agree on everything before it
- Why a leader can't answer reads from its own state without checking it's still the leader (stale reads)
- What must be on disk before replying (current term, vote, log), and what fsync guarantees
- Snapshots, and bringing a follower that fell behind the leader's snapshot up to date
- Linearizability, and how a checker finds violations
- Testing a distributed protocol by deterministic simulation

What it must do:
- Maelstrom's `lin-kv` passes with partitions, on 3 and 5 nodes.
- No node sends a vote or an acknowledgement before the state it depends on is on disk.
- Each node snapshots its map and drops the log the snapshot covers (paper §7). A follower behind the leader's snapshot receives it with InstallSnapshot (Figure 13). Snapshots happen often enough that Maelstrom's runs and the simulation go through them.
- A seeded simulation of whole clusters runs in `cargo test`, checks Raft's safety properties at every step, and replays any failing seed.
- Reads go through the log, then also through a read index, and the two latencies are compared.

## Non-goals

- Membership changes. The cluster is the node list Maelstrom gives at `init`.
- Byzantine faults. A node never lies.
- Performance, apart from the read comparison.

## Assumptions

- A node follows the protocol or stops. A restarted node keeps what it synced to disk and loses the rest.
- The network loses, delays and reorders messages, and partitions the nodes, as Maelstrom's `net.clj` describes. Maelstrom doesn't say it duplicates messages. The design assumes it may, and the simulation does.
- A node may pause and resume without knowing time passed, then receive messages from older terms.
- The disk keeps what fsync confirmed. An append not yet synced may be lost or cut short, but never leaves other bytes before its end. A synced byte never changes, the checksums are there for torn writes. Silent corruption is rare but real, with 0.065% of enterprise and 0.86% of nearline disks developing at least one checksum mismatch in 41 months (Bairavasundaram et al., FAST '08). If a synced byte did change, damage to a record's JSON stops the node, but damage to its length reads as a cut tail and the log is cut there, which can lose committed entries (Alagappan et al., FAST '18, on Truncate). That case is accepted, not handled.
- Safety never depends on clocks. Timeouts decide when to act, never what is correct, which rules out leases for reads (paper §8).

## Established practices

Before a protocol is final, I compare it with how the projects below handle the same cases. Quotes and pinned links are in `notes/SOURCES.md`.

| Source | What it is | What this project takes from it |
|---|---|---|
| The Raft paper (Ongaro and Ousterhout, extended version) | The protocol | Figure 2, the commit rule (§5.4.2), snapshots (§7, Figure 13), reads without the log (§8) |
| etcd-io/raft | The Go library behind etcd | Raft as a state machine with no I/O, time in ticks, election timeouts drawn in [E, 2E), replies to AppendEntries that carry an index. Not its unseeded random source |
| tikv/raft-rs | A Rust Raft derived from etcd's, behind TiKV | A message that depends on saved state leaves only after the save |
| jackyzha0/miniraft | A short Rust Raft written to be read | Ticks, a seeded RNG, inputs that return messages, a test cluster, Figure 8 as a test, a seeded simulation, a command as a type parameter. Not its map inside the core |
| eatonphil/raft-rs | A std-only Rust Raft over threads and TCP | The term and the vote in one checksummed, synced record. Not its page overwritten in place |
| etcd's write-ahead log | How etcd keeps Raft's state on disk | One append-only log of checksummed records, replayed at startup, with a torn tail dropped |
| LevelDB | Google's embedded key-value store | Replacing a small file by renaming a synced temporary file |
| redixhumayun/raft | A tokio Rust Raft | A mistake to avoid. Its log calls `flush`, which does nothing on a `File`, and never syncs |
| Maelstrom's Raft chapter | Jepsen's guide to a Raft key-value store on Maelstrom | The build order, and new entries sent in batches |
| MIT 6.5840's Raft lab | The Raft assignment of MIT's distributed systems course | Heartbeats built with the election, and InstallSnapshot in one message |
| The Students' Guide to Raft (Gjengset) | The mistakes MIT students make with Figure 2 | Heartbeats checked like any AppendEntries, no truncation of matching entries, the commit's min with the last new entry, the match index taken from the request sent |
| tikv's fail-rs, etcd's gofail | Fail points switched on by an environment variable in a special build | Failing-file tests on the real binary, with the hook out of normal builds |
| Jepsen's etcd test | How Jepsen tests a Raft system | Its faults (partition, kill, pause, clock). Kills and pauses go into the simulation, since Maelstrom's release only partitions |
| Maelstrom's protocol | Its message and error formats | When an error may be definite |
| Maelstrom's Rust demo and `maelstrom-node` | The official Rust example and the crate it's built on | The node's Maelstrom layer |
| Antithesis, *Finding bugs in Raft implementations* (2026) | Bugs found in four production Raft implementations | Three assumptions the paper leaves implicit (one input at a time, each response matched to its request, term and vote saved together), and a snapshot bug to test for |
| The rand book, *Reproducibility* | Which Rust random generators give the same numbers for a seed across versions | A named generator, never `StdRng` or `SmallRng` |

## Decisions

### Scope

- Snapshots are in v1, built last. *Why:* they complete the paper, and the Antithesis post found a production bug there. Membership changes stay out.

### The Raft core

- The core is a pure state machine, as in etcd's raft, tikv/raft-rs and miniraft. It has no I/O or clock access. *Why:* every scenario (Figure 8, split votes, partitions, restarts) runs as a seeded test in `cargo test` and fails the same way each time, and handling one input at a time is the Antithesis post's first assumption. 
- `step(input)` takes a tick, a message or a client command and returns an output, like the 3-tuple in etcd's README. The output lists what to save (term, vote, new entries), what to send, the newly committed entries, the entry a proposal appended, and any snapshot installed from the leader. The node saves and syncs, then sends, then applies and answers. *Why:* nothing stays pending in the core between calls, so the simulation can check each output, and the map stays outside the core, as in etcd and tikv. Rejected: tikv's `ready()` and `advance()`, where the work stays pending in the core between the two calls, and a core that holds the map (miniraft, eatonphil), which hides the order of saving and sending.
- A node whose save fails stops at once, since the core assumes every save worked. The leader also saves before sending. tikv lets it send first for speed, which this project doesn't need.
- A log entry holds its command as a type parameter of the core (`Core<C>`), the node's `Command` under Maelstrom and a number in the simulation, as in miniraft and openraft. The core only asks that it can be cloned. *Why:* the messages and the log stay plain JSON, the node applies an entry with no second parse, a malformed command fails where a peer's message is parsed, which already ends the node, and the compiler refuses core code that reads a command. The `no_std` boundary removes the standard library from the core; the core is also deliberately designed without I/O. The cost is `<C>` on the core's types. Rejected: opaque bytes, as in etcd, tikv and HashiCorp, whose bytes sit in a format that has a bytes type. JSON has none, so `serde_json` writes one number per byte, 121 characters for a `write` of 34. Also rejected: the command's JSON as text, which adds escaped quotes and two conversions in the node, each with an exit only a bug can reach.

### Time and randomness

- The core counts ticks and never reads a clock. The node's timer sends a tick at a fixed interval. Each election timeout is drawn in [E, 2E) ticks, as in etcd and Maelstrom's chapter, from an RNG seeded when the core is created, by the OS under Maelstrom and by the test in the simulation, as miniraft does. *Why:* a seed then replays the same run.
- The RNG is `oorandom`, also used for the simulation's faults. It has no dependencies and a range draw. *Why:* a seed must keep giving the same numbers. 
- Under Maelstrom the timing values are its Raft chapter's. A tick is 50 ms, the heartbeat H is 20 ticks (1 s) and E is 40 ticks (elections in 2 to 4 s). The simulation sets its own. *Why:* the chapter's Raft was tested with them. The cost is that requests during a leader change time out, since Maelstrom's clients wait 1 s, and each request waits up to one tick. The chapter has no snapshots, so N = 100 is this project's own value: a snapshot is taken once the log holds more than 100 entries, low enough for test runs to go through snapshots.

### Maelstrom I/O

- The node uses `maelstrom-node` 0.1.6, the crate of Maelstrom's own Rust demo. It runs on tokio and handles each message in its own task. To keep one input at a time, the node's handler only puts each message on a std channel. The loop runs on its own thread, so its syncs block nothing else. It waits on the channel with `recv_timeout` until the next tick, and sends through the crate after entering its runtime (tokio's `Handle::enter`). Stdin is read on a thread of the node's own and handed to the crate's `run_with`, since tokio's stdin read can't be cancelled and would keep a failing node running until the next line.
- The crate sends `init_ok` after the handler returns, and none if it fails with an error that isn't an RPC error, so the node loads its saved state in the `init` handler ([1. Node startup](protocols/1-node-startup.md)). It also drops any message carrying `in_reply_to` that none of its own calls waits for, so Raft's messages are sent with `send`. Only answers to clients use `reply`.
- *Why:* reading and answering Maelstrom's messages comes ready-made, from the official demo. The cost is tokio, futures and async-trait in `node`, and the channel.

### Testing

- A seeded simulation of whole clusters runs in `cargo test` and checks Raft's safety properties after every step. Maelstrom v0.2.4 (which only partitions the network) runs the real binary and checks the clients' history for linearizability. *Why both:* the simulation models this project's faults (restarts that keep only synced state, pauses, duplicates), and Maelstrom catches bugs of a store with clients (a stale read, a definite error for a request that then commits) that can leave every Raft invariant intact. Every exit in the protocols' tables has a test, and a file that fails on purpose checks that no node sends before what it depends on is synced. The details, and the checks are in [TESTING.md](TESTING.md).

### Heartbeats

- Heartbeats come with the election, as AppendEntries with no entries, as in MIT's Raft lab. *Why:* without them a leader is replaced at every timeout, and the simulation can't check for exactly one leader once faults stop. Rejected: Maelstrom's chapter, which has none until replication and steps leaders down on a timer.

### Messages

- A reply to AppendEntries says what it matches, as etcd's `MsgAppResp` and Raft's own online simulation do. A success carries the index of the last entry the request covered, and the leader keeps the larger of that and its match index. A refusal carries the request's previous index and a hint, the follower's last entry at or before that index whose term is no greater than the leader's there, with its term. The leader skips its own entries whose term is larger than the hint's, since none of them can match, and lowers its next index only if the refusal concerns the current one. *Why:* a late or repeated reply can't move the match index backward or past what the follower holds, and no request needs tracking. Rejected: request ids (Maelstrom's `msg_id`), which need a record of each request in flight, and Figure 2's fields alone (term and success), which a reordered reply makes wrong. The paper's optimization (§5.3, "if desired"), which it doubts is needed as it expects few inconsistent entries. The simulation with forwarding found a follower holding about 100, which took a leader about 350 ticks to bring back at one index per round trip.
- A forward is one more message, with the follower's term, a random id and the command. The leader puts the id in the entry, so the follower can answer its client when that entry applies, and sends no reply ([6. Client request](protocols/6-client-request.md)).
- A message from another node that doesn't parse as Raft's ends the node. *Why:* every node runs one binary and the network doesn't corrupt, so only a bug can send one, and a node follows the protocol or stops. Run on, such a bug looks like a partition. 

### Client requests

- A follower forwards a client request to the leader it last heard from, in the core. The leader appends it with the follower's id, and the follower answers the client from its own map once an entry with its id applies. A node that knows no leader refuses with `11 temporarily-unavailable`, definite since nothing was sent. *Why:* Maelstrom's clients are each bound to one node and never follow a hint, and refusing on followers, this decision's first version, had 80 to 91% of requests refused with `11` in 8 of 10 tests on 3 nodes and 74 to 94% in the 20 tests on 5 nodes, in the chapter's last run. That left 51 to 234 operations per test for the checker on 5 nodes, and 75 to 592 on 3. Maelstrom's chapter reached the same result ("almost all of our requests fail") and proxies to the leader. 
- A forward carries the follower's term and a random id from the core's seeded generator. The leader appends it only if the term is its own, keeps the ids it appended for that term and drops a repeated one, so a duplicated forward is appended once. A node that isn't leading that term drops the forward. The term lets a leader drop a forward from before its own term. The follower answers the client `13`, indefinite, when its term changes while it waits, since the old leader may have appended the request. *Why:* the simulation duplicates messages, and a `cas` appended twice applies twice. The cost is that when another entry takes a forwarded request's place, the follower can't tell and answers `13` at the term change, not a definite `11`.

### On-disk format

- One append-only log of checksummed records, like etcd's write-ahead log. Each step appends a term-and-vote record if they changed, then its new entries, and syncs once. At startup the log is replayed. The last term-and-vote record wins, an entry replaces every entry from its index on, and a damaged last record is dropped, since it was never fully synced and nothing that depended on it was sent. A length running past the end of the file reads as a cut record wherever it sits, as in etcd's decoder. The snapshot is a separate file, written to a temporary file, synced, renamed over the old one, and its folder synced. After a snapshot the log starts again in a new file. *Why:* one append and one sync per step, term and vote always written together (the Antithesis post's third assumption), and conflicts handled by appending. Rejected: a state file replaced on each change plus a log cut in place, which can take two syncs, a rename and a folder sync in one step; an embedded database (redb), which would hide the fsync lesson; eatonphil's page overwritten in place, where a torn write loses term and vote together.
- The log lives in a folder given as the node's first argument.
- A sync is `sync_data`. On Windows, std's `sync_data` is the same call as `sync_all` (`FlushFileBuffers`). A new log's folder and its parent are synced too (fsync(2)). A dropped last record is cut off the file before anything is appended.
- A record is its length and its checksum, both little-endian `u32`, then its JSON (`serde_json`). *Why:* `serde_json` is already needed for Maelstrom, keys and values stay the JSON they came as, and the log can be read in a text viewer.
- The checksum is CRC-32, with `crc32fast`, the most used CRC crate on crates.io.

### Snapshots

- InstallSnapshot sends the whole snapshot in one message, as etcd does and MIT's Raft lab asks. *Why:* a test run's map fits in one message, so there are no partial files, offsets or resends. 

### Reads

- The faster reads use a read index, as in the paper (§8) and etcd's default `ReadOnlySafe`. The leader answers from its map once a majority has acknowledged it after the read arrived and its map has applied everything committed before. *Why:* it needs no clock. Rejected: a lease, which saves a round trip but trusts clocks. A leader paused past its lease would answer stale reads, which etcd warns about and the simulation's pauses would catch.

### Cargo workspace

- Two crates: a core library and a binary. `raft` holds the core, with the simulation as its integration tests, and depends on `oorandom` and `serde`. `node` is the Maelstrom binary, a thin `main.rs` over a library (wire format, map, on-disk log, loop), and depends on `raft`, `maelstrom-node`, `tokio`, `async-trait`, `serde`, `serde_json`, `crc32fast` and `fail`. *Why:* the node's dependencies stay out of the core. 
- `node` has a `failpoints` feature, which turns on tikv's `fail` crate's fail points in the disk code (`disk-append`, `disk-sync`, and `disk-rename` at L6). Without it they compile to nothing. A test sets one with the `FAILPOINTS` variable on the real binary, as the docs of fail-rs and gofail show on a running binary. *Why:* the test must see the process exit with nothing sent, so the failure has to be switched on inside it. 
- `raft` is `#![no_std]`, using the `alloc` crate. *Why:* the core does not import the standard library, and its API and dependencies are deliberately kept free of file, socket, clock and thread access. `no_std` alone is not a universal I/O barrier: code could explicitly bring `std` back with `extern crate std`, which a review would catch. It also excludes std's `HashMap`, whose random seed changes iteration order between runs and would break replays (`BTreeMap` keeps a fixed order). `oorandom` is already `no_std`, and `serde` works with `alloc` instead of `std`. Its tests may still use std. Any dependency added to `raft` must support `no_std`.
- Lints, set once in the root `Cargo.toml` (`unsafe_code = "forbid"`, clippy's `unwrap_used` and `indexing_slicing`).

## Protocols

In `docs/protocols/`. Each has a `.puml` sequence diagram, which is the reference, and a `.md` with the pseudo code. A protocol with a single party has only the `.md`.

- 0. Overview and parties: [overview](protocols/0-overview.puml), [parties](protocols/0-parties.puml)
- 1. Node startup: [diagram](protocols/1-node-startup.puml), [pseudo code](protocols/1-node-startup.md)
- 2. Node loop: [diagram](protocols/2-node-loop.puml), [pseudo code](protocols/2-node-loop.md)
- 3. Election: [diagram](protocols/3-election.puml), [pseudo code](protocols/3-election.md). No pre-vote. A node back from a partition can force an extra election, which costs availability, not safety. Pre-vote (Ongaro's thesis §9.6, etcd's `PreVote`) is for a later version
- 4. Replication: [diagram](protocols/4-replication.puml), [pseudo code](protocols/4-replication.md). New entries go out on the next tick, as in Maelstrom's chapter, so requests between two ticks share one message per follower. etcd sends on each proposal instead. A new commit index also goes out on the next tick (1 s under Maelstrom, as long as a client waits), so a follower that forwarded a request learns of the commit within a tick
- 5. Commit rule: [pseudo code](protocols/5-commit-rule.md), no diagram (step 5 of 4)
- 6. Client request: [diagram](protocols/6-client-request.puml), [pseudo code](protocols/6-client-request.md). A follower forwards to its leader, and a forward is deduplicated by id for the leader's term. The paper's serial numbers guard against clients that retry, which Maelstrom's never do
- 7. Apply to the map: [pseudo code](protocols/7-apply.md), no diagram (step 6 of 2)
- 8. Snapshots: [diagram](protocols/8-snapshots.puml), [pseudo code](protocols/8-snapshots.md). Every node snapshots its own map, as in the paper (§7) and MIT's lab
- 9. Faster reads: [diagram](protocols/9-faster-reads.puml), [pseudo code](protocols/9-faster-reads.md). The confirming round goes out on the tick and serves every read of that tick. A switch keeps reads through the log (6) so the two can be measured

## Development

raftkv is built in steps L0 to L7, in Maelstrom's order, each reviewed against this document by the `raft-review` skill. The steps with what each is done when, the Claude skills made along the way, and the rules for commits and CI are in [DEVELOPMENT.md](DEVELOPMENT.md).

## Done when

- `cargo test --locked --workspace --all-features` passes on Windows and under WSL, including Figure 8 and the simulation's sweep on 3 and 5 nodes, and a failing seed replays the same run.
- Maelstrom v0.2.4's `lin-kv` passes the chapter's last run on 3 and 5 nodes, with reads through the log and with read index.
- The failing-file tests and the simulation's restarts show that no node sends a vote or an acknowledgement before what it depends on is synced.
- The latency of reads through the log and with read index is compared in the write-up, from Maelstrom's graphs.

## Later versions

- Membership changes
- Pre-vote
- Chained Raft
