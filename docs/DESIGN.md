# raftkv
A key-value store replicated with Raft, checked for linearizability by Maelstrom.

Status: L3 done, last changed 2026-11-08.

## What it does

Maelstrom starts several copies of a node, connects them through a simulated network, and sends `read`, `write` and `cas` requests to any of them. The nodes elect a leader. The leader appends each request to its log and copies the log to the others. Once a majority holds an entry, every node applies it to its key-value map, in log order, and the leader answers the client.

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
- The disk keeps what fsync confirmed.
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
| Jepsen's etcd test | How Jepsen tests a Raft system | Its faults (partition, kill, pause, clock). Kills and pauses go into the simulation, since Maelstrom's release only partitions |
| Maelstrom's protocol | Its message and error formats | When an error may be definite |
| Maelstrom's Rust demo and `maelstrom-node` | The official Rust example and the crate it's built on | The node's Maelstrom layer |
| Antithesis, *Finding bugs in Raft implementations* (2026) | Bugs found in four production Raft implementations | Three assumptions the paper leaves implicit (one input at a time, each response matched to its request, term and vote saved together), and a snapshot bug to test for |
| The rand book, *Reproducibility* | Which Rust random generators give the same numbers for a seed across versions | A named generator, never `StdRng` or `SmallRng` |

## Decisions

### Scope

- Snapshots are in v1, built last. *Why:* they complete the paper, and the Antithesis post found a production bug there. Membership changes stay out.

### The Raft core

- The core is a pure state machine, as in etcd's raft, tikv/raft-rs and miniraft. It never touches sockets, clocks or disk. *Why:* every scenario (Figure 8, split votes, partitions, restarts) runs as a seeded test in `cargo test` and fails the same way each time, and handling one input at a time is the Antithesis post's first assumption. 
- `step(input)` takes a tick, a message or a client command and returns an output, like the 3-tuple in etcd's README. The output lists what to save (term, vote, new entries), what to send, the newly committed entries, the entry a proposal appended, and any snapshot installed from the leader. The node saves and syncs, then sends, then applies and answers. *Why:* nothing stays pending in the core between calls, so the simulation can check each output, and the map stays outside the core, as in etcd and tikv. Rejected: tikv's `ready()` and `advance()`, where the work stays pending in the core between the two calls, and a core that holds the map (miniraft, eatonphil), which hides the order of saving and sending.
- A node whose save fails stops at once, since the core assumes every save worked. The leader also saves before sending. tikv lets it send first for speed, which this project doesn't need.
- A log entry holds its command as a type parameter of the core (`Core<C>`), the node's `Command` under Maelstrom and a number in the simulation, as in miniraft and openraft. The core only asks that it can be cloned. *Why:* the messages and the log stay plain JSON, the node applies an entry with no second parse, a malformed command fails where a peer's message is parsed, which already ends the node, and the compiler refuses core code that reads a command, as `no_std` refuses I/O. The cost is `<C>` on the core's types. Rejected: opaque bytes, as in etcd, tikv and HashiCorp, whose bytes sit in a format that has a bytes type. JSON has none, so `serde_json` writes one number per byte, 121 characters for a `write` of 34. Also rejected: the command's JSON as text, which adds escaped quotes and two conversions in the node, each with an exit only a bug can reach.

### Time and randomness

- The core counts ticks and never reads a clock. The node's timer sends a tick at a fixed interval. Each election timeout is drawn in [E, 2E) ticks, as in etcd and Maelstrom's chapter, from an RNG seeded when the core is created, by the OS under Maelstrom and by the test in the simulation, as miniraft does. *Why:* a seed then replays the same run.
- The RNG is `oorandom`, also used for the simulation's faults. It has no dependencies and a range draw. *Why:* a seed must keep giving the same numbers. 
- Under Maelstrom the timing values are its Raft chapter's. A tick is 50 ms, the heartbeat H is 20 ticks (1 s) and E is 40 ticks (elections in 2 to 4 s). The simulation sets its own. *Why:* the chapter's Raft was tested with them. The cost is that requests during a leader change time out, since Maelstrom's clients wait 1 s, and each request waits up to one tick. The chapter has no snapshots, so N = 100 is this project's own value: a snapshot is taken once the log holds more than 100 entries, low enough for test runs to go through snapshots.

### Maelstrom I/O

- The node uses `maelstrom-node` 0.1.6, the crate of Maelstrom's own Rust demo. It runs on tokio and handles each message in its own task. To keep one input at a time, the node's handler only puts each message on a std channel. The loop runs on its own thread, so its syncs block nothing else. It waits on the channel with `recv_timeout` until the next tick, and sends through the crate after entering its runtime (tokio's `Handle::enter`). Stdin is read on a thread of the node's own and handed to the crate's `run_with`, since tokio's stdin read can't be cancelled and would keep a failing node running until the next line.
- The crate sends `init_ok` after the handler returns, and none if it fails with an error that isn't an RPC error, so the node loads its saved state in the `init` handler ([1. Node startup](protocols/1-node-startup.md)). It also drops any message carrying `in_reply_to` that none of its own calls waits for, so Raft's messages are sent with `send`. Only answers to clients use `reply`.
- *Why:* reading and answering Maelstrom's messages comes ready-made, from the official demo. The cost is tokio, futures and async-trait in `node`, and the channel.

### Maelstrom

- Maelstrom v0.2.4, the latest release on 2026-11-06, which only partitions the network. Only the simulation crashes, restarts and pauses nodes. A Maelstrom kill wouldn't lose unsynced writes anyway (Jepsen's etcd test needs `--lazyfs` for that).
- Maelstrom is kept next to the simulation. The reference implementations don't use it. Those read here (miniraft, eatonphil, redixhumayun) test in-process, and none checks a client history for linearizability; Jepsen does that for etcd the database. *Why:* this project is a store with clients, and their bugs (a stale read, a definite error for a request that then commits) can leave every Raft invariant intact. Maelstrom also runs the real program and draws the latency graphs the read comparison needs.

### The simulation

- Written by hand, like miniraft's, as a cluster of cores in one process, with faults drawn from a seed and checks after every step. *Why:* it models this project's faults (restarts that keep only synced state, pauses, duplicates) with no dependency. 
- Faults and checks follow miniraft's, plus crashes, snapshots and a read check.
  - Each message may be lost, duplicated or delayed long. Each tick, the network may split or heal, a node may pause or resume (sometimes the leader on purpose), and a node may crash and restart from what it saved.
  - Faults run for a while, then stop until a leader settles, then a workload must commit on every node. Leaders also get unique commands during the faults, so logs differ partway through a term.
  - After every step it checks that there's at most one leader per term, a committed entry never changes, no two nodes apply different entries at one index, logs that share an entry agree on everything before it, a leader only appends, a node's log holds what its steps asked to save, a node's term and vote survive restarts, and a read returns the last write committed before it began, or a later one.
  - Across a sweep, it checks that commits under faults, several elections, a log cut back partway through a term, a snapshot install and a restart each happened at least once.
  - Once faults stop, it checks for exactly one leader and the same state on every node.
  - A sweep of seeds runs in `cargo test` on 3 and 5 nodes, and an environment variable replays one seed with a full trace.

### Heartbeats

- Heartbeats come with the election, as AppendEntries with no entries, as in MIT's Raft lab. *Why:* without them a leader is replaced at every timeout, and the simulation can't check for exactly one leader once faults stop. Rejected: Maelstrom's chapter, which has none until replication and steps leaders down on a timer.

### Messages

- A reply to AppendEntries says what it matches, as etcd's `MsgAppResp` and Raft's own online simulation do. A success carries the index of the last entry the request covered, and the leader keeps the larger of that and its match index. A refusal carries the request's previous index and the follower's last index as a hint, and the leader lowers its next index only if the refusal concerns the current one. *Why:* a late or repeated reply can't move the match index backward or past what the follower holds, and no request needs tracking. Rejected: request ids (Maelstrom's `msg_id`), which need a record of each request in flight, and Figure 2's fields alone (term and success), which a reordered reply makes wrong. The paper doubts a finer hint is needed (§5.3).
- A message from another node that doesn't parse as Raft's ends the node. *Why:* every node runs one binary and the network doesn't corrupt, so only a bug can send one, and a node follows the protocol or stops. Run on, such a bug looks like a partition. 

### Client requests

- A follower refuses a client request with `11 temporarily-unavailable`, naming the leader it last heard from, as the paper does (§8). The error is definite since nothing was proposed. *Why:* followers keep no state, and each request is proposed at most once. The cost is that Maelstrom's clients, each bound to one node and never following the hint, fail on followers, two requests in three on 3 nodes and four in five on 5. The history stays linearizable, and the availability graphs show the cost. Rejected: forwarding to the leader (Maelstrom's chapter, etcd), which serves every client but keeps each forwarded request at the follower.

### On-disk format

- One append-only log of checksummed records, like etcd's write-ahead log. Each step appends a term-and-vote record if they changed, then its new entries, and syncs once. At startup the log is replayed. The last term-and-vote record wins, an entry replaces every entry from its index on, and a damaged last record is dropped, since it was never fully synced and nothing that depended on it was sent. The snapshot is a separate file, written to a temporary file, synced, renamed over the old one, and its folder synced. After a snapshot the log starts again in a new file. *Why:* one append and one sync per step, term and vote always written together (the Antithesis post's third assumption), and conflicts handled by appending. Rejected: a state file replaced on each change plus a log cut in place, which can take two syncs, a rename and a folder sync in one step; an embedded database (redb), which would hide the fsync lesson; eatonphil's page overwritten in place, where a torn write loses term and vote together.
- A record is its length, its checksum and its JSON (`serde_json`). *Why:* `serde_json` is already needed for Maelstrom, keys and values stay the JSON they came as, and the log can be read in a text viewer.
- The checksum is CRC-32, with `crc32fast`, the most used CRC crate on crates.io on 2026-11-08. etcd uses CRC-32C, which only matters for reading etcd's own files. 

### Snapshots

- InstallSnapshot sends the whole snapshot in one message, as etcd does and MIT's Raft lab asks. *Why:* a test run's map fits in one message, so there are no partial files, offsets or resends. 

### Reads

- The faster reads use a read index, as in the paper (§8) and etcd's default `ReadOnlySafe`. The leader answers from its map once a majority has acknowledged it after the read arrived and its map has applied everything committed before. *Why:* it needs no clock. Rejected: a lease, which saves a round trip but trusts clocks. A leader paused past its lease would answer stale reads, which etcd warns about and the simulation's pauses would catch.

### Cargo workspace

- Two crates: a core library and a binary. `raft` holds the core, with the simulation as its integration tests, and depends on `oorandom` and `serde`. `node` is the Maelstrom binary, a thin `main.rs` over a library (wire format, map, on-disk log, loop), and depends on `raft`, `maelstrom-node`, `tokio`, `async-trait`, `serde`, `serde_json` and `crc32fast`. *Why:* the node's dependencies stay out of the core. 
- `raft` is `#![no_std]`, using the `alloc` crate. *Why:* the compiler then refuses files, sockets, clocks and threads in the core, and std's `HashMap` too, whose random seed changes iteration order between runs and would break replays (`BTreeMap` keeps a fixed order), unless the crate writes `extern crate std`, which a review would see. `oorandom` is already `no_std`, and `serde` works with `alloc` instead of `std`. Its tests may still use std. Any dependency added to `raft` must support `no_std`.
- Lints, set once in the root `Cargo.toml` (`unsafe_code = "forbid"`, clippy's `unwrap_used` and `indexing_slicing`).

## Protocols

In `docs/protocols/`. Each has a `.puml` sequence diagram, which is the reference, and a `.md` with the pseudo code. A protocol with a single party has only the `.md`.

- 0. Overview and parties: [overview](protocols/0-overview.puml), [parties](protocols/0-parties.puml)
- 1. Node startup: [diagram](protocols/1-node-startup.puml), [pseudo code](protocols/1-node-startup.md)
- 2. Node loop: [diagram](protocols/2-node-loop.puml), [pseudo code](protocols/2-node-loop.md)
- 3. Election: [diagram](protocols/3-election.puml), [pseudo code](protocols/3-election.md). No pre-vote. A node back from a partition can force an extra election, which costs availability, not safety. Pre-vote (Ongaro's thesis §9.6, etcd's `PreVote`) is for a later version
- 4. Replication: [diagram](protocols/4-replication.puml), [pseudo code](protocols/4-replication.md). New entries go out on the next tick, as in Maelstrom's chapter, so requests between two ticks share one message per follower. etcd sends on each proposal instead
- 5. Commit rule: [pseudo code](protocols/5-commit-rule.md), no diagram (step 5 of 4)
- 6. Client request: [diagram](protocols/6-client-request.puml), [pseudo code](protocols/6-client-request.md). No duplicate detection. The paper's serial numbers guard against clients that retry, and Maelstrom's clients never do
- 7. Apply to the map: [pseudo code](protocols/7-apply.md), no diagram (step 6 of 2)
- 8. Snapshots: [diagram](protocols/8-snapshots.puml), [pseudo code](protocols/8-snapshots.md). Every node snapshots its own map, as in the paper (§7) and MIT's lab
- 9. Faster reads: [diagram](protocols/9-faster-reads.puml), [pseudo code](protocols/9-faster-reads.md). The confirming round goes out on the tick and serves every read of that tick. A switch keeps reads through the log (6) so the two can be measured

## Tests

- Integration tests, one test binary per crate (`tests/it/main.rs`), one module per topic.
- Unit tests (`#[cfg(test)] mod tests` in a source file) only for what the public API can't reach, such as a node loop that has stopped.
- `raft/tests/it/` covers election (3), replication (4), commit with Figure 8 replayed step by step (5), snapshots with Figure 13's rules 6 and 7 (8), faster reads (9), and the simulation. Known scenarios are written step by step, and the simulation covers the rest.
- `node/tests/it/` covers Maelstrom's messages, the map (one test per row of [6. Client request](protocols/6-client-request.md)'s exits table that the map decides), the on-disk log (replay, an entry replacing what follows it, a damaged last record dropped), and one test per row of [1. Node startup](protocols/1-node-startup.md)'s exits table.
- A file that fails on purpose on an append, a sync or a rename checks that the node then exits without sending.
- Each build step below also has a Maelstrom run, through `scripts/lin-kv.sh`, which exits with Maelstrom's code (0 valid, 1 invalid, 2 unknown, 3 when the run couldn't happen).
- CI (GitHub Actions), on each push and pull request to `main`: `cargo fmt --check` and `cargo clippy` with warnings as errors on Ubuntu, `cargo test` on Ubuntu and Windows (as tikv/raft-rs tests on several systems), and `scripts/lin-kv.sh` with the last options that can give a verdict, which must pass: one node until L4, then the chapter's last run. Before L4 a 3-node run is invalid with clients and says nothing without them, so L2's and L3's are run by hand.

## Claude skills

Each is made at the step where its task first appears, with 3 prompts that should trigger it and 2 that shouldn't, checked by hand, as in Tally.

| Skill | From | Purpose | Step |
|---|---|---|---|
| `raft-review` | A copy of Tally's `tally-review`, with its `checks.sh` plus `cargo test`, and a check of claims | Review a finished step against this document and the protocols, and check its claims against their saved sources; report problems with a suggested fix, editing no file | L0 |
| `raft-maelstrom` | The counterpart of Tally's `tally-demo` | Run a `lin-kv` test from a bundled script under WSL, then explain the result, the partitions and the node logs against this document | L1 |
| `raft-seed` (optional) | New | Replay a failing simulation seed with its trace and explain it step by step against the protocols | L2 |

## Build order

In Maelstrom's order, as PLAN.md says. Each step ends with its tests and a Maelstrom run. Code starts once the design is done and checked for anything copied from its sources.


| Step | What | Done when |
|---|---|---|
| L0 | This document and protocols 0 to 9; the Cargo workspace, `.gitignore`, `CLAUDE.md`, `git init` and skill `raft-review`; Maelstrom v0.2.4 under WSL2, with a JDK, Graphviz and Gnuplot | Written |
| L1 | A single-node store without Raft (protocols 1, 2, 7) on `maelstrom-node`, and skill `raft-maelstrom` | `lin-kv` passes with `--node-count 1` and fails with `--node-count 2`, as the Maelstrom chapter shows |
| L2 | Election (3) with empty heartbeats (the part of 4 with no entries), the core's types, `step`, ticks and the seeded RNG, and the simulation with its election checks. Clients still reach each node's own map | Its tests pass, and in Maelstrom 3 nodes elect leaders through partitions (node logs), in a run with `--rate 0`, as in the chapter |
| L3 | Replication (4), without the commit index, which comes with 5, and `Propose` in the core, called only by the simulation. Clients still reach each node's own map | Log Matching holds in the simulation with lost, duplicated and delayed messages |
| L4 | Commit and answers (5, 6) | Figure 8's test passes, the simulation's checks hold, and the chapter's last run (`--concurrency 4n --rate 30 --time-limit 60 --nemesis partition --nemesis-interval 10 --test-count 10`) passes on 3 and 5 nodes |
| L5 | The on-disk log, its failing-file tests, and restarts in the simulation | The disk tests pass, and the simulation's crashes and restarts never break a check |
| L6 | Snapshots (8) | The simulation installs snapshots under faults, and the L4 run passes with N = 100 |
| L7 | Faster reads (9), with the read switch | The simulation's read check holds with pauses, the L4 run passes with both switches, and Maelstrom's latency graphs are compared |
| Optional | Pre-vote, membership changes, Chained Raft compared with this one | |

## Done when

- `cargo test` passes on Windows and under WSL, including Figure 8 and the simulation's sweep on 3 and 5 nodes, and a failing seed replays the same run.
- Maelstrom v0.2.4's `lin-kv` passes the chapter's last run on 3 and 5 nodes, with reads through the log and with read index.
- The failing-file tests and the simulation's restarts show that no node sends a vote or an acknowledgement before what it depends on is synced.
- The latency of reads through the log and with read index is compared in the write-up, from Maelstrom's graphs.
- Each skill triggers on its prompts and does what its description says.

## Later versions

- Membership changes
- Pre-vote
- Chained Raft
