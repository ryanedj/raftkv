# raftkv

A key-value store replicated with Raft, checked for linearizability by Maelstrom.

Status: L7 done (faster reads through a read index), last changed 2026-12-03.

This document describes the scope of raftkv and explains its design decisions. See the [protocols](protocols/) for pseudocode and diagrams, [TESTING.md](TESTING.md) for tests and [DEVELOPMENT.md](DEVELOPMENT.md) for the implementation stages.

## What it does

Maelstrom starts several copies of a node, connects them through a simulated network, and sends `read`, `write` and `cas` requests to any of them. The nodes elect a leader. A follower that gets a request forwards it to the leader. The leader appends each request to its log and copies the log to the others. Once a majority holds an entry from the leader's current term, the leader can commit it and all preceding entries.

Each node applies entries to its key-value map in log order as it learns they are committed. The node that received the client's request answers once it has applied the entry.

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
- Byzantine faults. Nodes are assumed to follow the protocol.
- Performance, apart from the read comparison.

## Assumptions

- **Nodes:** a node follows the protocol or stops. On restart, it keeps only what was synced to disk.
- **Network:** messages may be lost, delayed or reordered, and nodes partitioned, as Maelstrom's `net.clj` describes. It does not specify duplication, but the design tolerates it and the simulation tests it.
- **Pauses:** a node may resume unaware of elapsed time and receive messages from older terms.
- **Clocks:** timeouts determine when nodes act. Protocol safety is independent of clocks, which rules out read leases (paper §8).

**Disk model:** data synced with `fsync` survives a crash. An unsynced append may be lost or cut short. If any of it survives, it is an intact prefix of the append. The model assumes synced bytes remain unchanged. Checksums detect torn records.

Silent corruption is a known limitation. In the FAST '08 study by Bairavasundaram et al., 0.065% of enterprise and 0.86% of nearline disks developed at least one checksum mismatch in 41 months. If a synced record's JSON changes, the node stops. If its length changes, it may be interpreted as a cut tail and truncated, losing committed entries (Alagappan et al., FAST '18, *Truncate*). The design does not handle silent corruption.

## Established practices

Before finalizing a protocol, I compare it with how the projects below handle the same cases. The links point to the versions I checked. I keep the relevant quotes and line numbers in my private notes.

| Source | What it is | What this project takes from it |
|---|---|---|
| [The Raft paper](https://raft.github.io/raft.pdf) (Ongaro and Ousterhout, extended version) | The protocol | Figure 2, the commit rule (§5.4.2), snapshots (§7, Figure 13), reads without the log (§8) |
| [etcd-io/raft](https://github.com/etcd-io/raft/tree/c51f010c851edd0dada5af41bafbf68e54617767) | The Go library behind etcd | Raft as a state machine with no I/O, time in ticks, election timeouts drawn in [E, 2E), replies to AppendEntries that carry an index. Not its unseeded random source |
| [tikv/raft-rs](https://github.com/tikv/raft-rs/tree/ad13f3d90780f53aea2488c6a4b76c0d334bf136) | A Rust Raft derived from etcd's, behind TiKV | A message that depends on saved state leaves only after the save, and one handler function per message type called from the step |
| [hashicorp/raft](https://github.com/hashicorp/raft/tree/v1.8.0) | HashiCorp's Go Raft library | A struct per message handed whole to its handler (`appendEntries(rpc, cmd)`). Two choices compared and not followed: commands as opaque bytes, and reads served only on the leader (`VerifyLeader`) |
| [jackyzha0/miniraft](https://github.com/jackyzha0/miniraft/tree/c568b501b3051c9963fe99856b0b060b9f29f5c0) | A short Rust Raft written to be read | Ticks, a seeded RNG, inputs that return messages, a test cluster, Figure 8 as a test, a seeded simulation, a command as a type parameter, a struct per message. Not its map inside the core |
| [openraft](https://github.com/databendlabs/openraft/tree/v0.9.21) | A Rust Raft library | The command as a type parameter |
| [eatonphil/raft-rs](https://github.com/eatonphil/raft-rs/tree/2167f65f6831ab3d29c6704762015c884d6afb2d) | A std-only Rust Raft over threads and TCP | The term and the vote in one checksummed, synced record. Not its page overwritten in place |
| [etcd's write-ahead log](https://github.com/etcd-io/etcd/tree/v3.6.16/server/storage/wal) | How etcd keeps Raft's state on disk | One append-only log of checksummed records, replayed at startup, with a torn tail dropped |
| [LevelDB](https://github.com/google/leveldb/tree/1.23) | Google's embedded key-value store | Replacing a small file by renaming a synced temporary file |
| [redixhumayun/raft](https://github.com/redixhumayun/raft/tree/8b5f73a7e35aa82cf2aa14f4f467abbcec96c145) | A tokio Rust Raft | Its log calls `flush`, which does nothing on a `File`, without syncing the data |
| [Bairavasundaram et al., FAST '08](https://www.usenix.org/conference/fast-08/analysis-data-corruption-storage-stack) | A study of data corruption on 1.53 million disks over 41 months | How often a synced byte changes: the risk the disk model accepts |
| [Alagappan et al., FAST '18](https://www.usenix.org/conference/fast18/presentation/alagappan) | How consensus systems recover from a damaged log | A damaged length read as a cut tail loses committed entries (*Truncate*), the case the disk model accepts |
| [Maelstrom's Raft chapter](https://github.com/jepsen-io/maelstrom/tree/480a8197026db356cd999d4e74018964d19b399a/doc/06-raft) | Jepsen's guide to a Raft key-value store on Maelstrom | The build order, and new entries sent in batches |
| [MIT 6.5840's Raft lab](https://pdos.csail.mit.edu/6.824/labs/lab-raft1.html) | The Raft assignment of MIT's distributed systems course | Heartbeats built with the election, and InstallSnapshot in one message |
| [The Students' Guide to Raft](https://thesquareplanet.com/blog/students-guide-to-raft/) (Gjengset) | The mistakes MIT students make with Figure 2 | Heartbeats checked like any AppendEntries, no truncation of matching entries, the commit's min with the last new entry, the match index taken from the request sent |
| [tikv's fail-rs](https://github.com/tikv/fail-rs/tree/v0.5.1), [etcd's gofail](https://github.com/etcd-io/gofail/tree/v0.2.0) | Fail points switched on by an environment variable in a special build | Failing-file tests on the real binary, with the hook out of normal builds |
| [Jepsen's etcd test](https://github.com/jepsen-io/etcd/tree/b47cc401f27bfb7c28afd9ac088b5f0dca4501b8) | How Jepsen tests a Raft system | Its faults (partition, kill, pause, clock). Kills and pauses go into the simulation, since Maelstrom's release only partitions |
| [Maelstrom's protocol](https://github.com/jepsen-io/maelstrom/blob/480a8197026db356cd999d4e74018964d19b399a/doc/protocol.md) | Its message and error formats | When an error may be definite |
| [Protobuf's JSON mapping](https://github.com/protocolbuffers/protocolbuffers.github.io/blob/7712b0c36f911534ef07b755900aa142efc39b9f/content/programming-guides/json.md) | How protobuf messages are written as JSON | `bytes` travel as base64 strings, one reason commands and snapshots are typed |
| [Maelstrom's Rust demo](https://github.com/jepsen-io/maelstrom/tree/v0.2.4/demo/rust) and [`maelstrom-node`](https://docs.rs/maelstrom-node/0.1.6) | The official Rust example and the crate it's built on | The node's Maelstrom layer |
| [Antithesis, *Finding bugs in Raft implementations*](https://antithesis.com/blog/2026/finding-bugs-in-raft-implementations/) (2026) | Bugs found in four production Raft implementations | Three assumptions the paper leaves implicit (one input at a time, each response matched to its request, term and vote saved together), and a snapshot bug to test for |
| [The rand book, *Reproducibility*](https://rust-random.github.io/book/crate-reprod.html) | Which Rust random generators give the same numbers for a seed across versions | A named generator with reproducible output instead of `StdRng` or `SmallRng` |

## Decisions

### Scope

V1 includes snapshots and has a fixed cluster membership. I wanted to cover the paper's snapshot protocol, particularly after reading about a production snapshot bug in the Antithesis post.

### The Raft core

**Pure state machine.** As in etcd's Raft, tikv/raft-rs and miniraft, the core has no I/O or clock access and handles one input at a time. This makes scenarios such as elections, partitions, Figure 8 and restarts reproducible in seeded `cargo test` runs. Processing inputs sequentially is also one of the assumptions highlighted by Antithesis.

**One `step` per input.** `step(input)` accepts a tick, Raft message or client command and returns:

- Changes to save (term, vote and entries)
- Messages to send
- Newly committed entries to apply
- The entry appended for a proposal, if any
- A snapshot installed from a leader, if any

The node saves and syncs the changes, sends the messages, then applies committed entries and answers clients. If a save fails, the node stops because the core assumes the save succeeded. The leader follows the same order. tikv lets its leader send before saving for performance, which is outside the scope of this project.

Nothing remains pending in the core between calls to `step`, so the simulation can inspect each output.

I chose this over tikv's `ready()`/`advance()` cycle, which leaves work pending in the core, and over keeping the map inside the core (as in miniraft and eatonphil), which obscures the save/send/apply boundary.

**Typed payloads.** The core is `Core<C, S>`:

- `C` is the command: a node `Command` in Maelstrom, a number in simulation. It only needs to be cloneable.
- `S` is snapshot data: `[key, value]` pairs in the node (the map's keys aren't always strings, so it can't be a JSON object), or the ordered list of applied commands in simulation.

The compiler prevents the core from inspecting the contents of a command. Messages and log records stay in plain JSON. The node parses a command when it receives it and can apply it without parsing it again. Malformed peer data therefore stops the receiving node before it acknowledges the message.

Raft's safety does not depend on the payload type. With opaque bytes, every node would decode the command when applying it, after commitment. miniraft and openraft also use typed commands.

The typed snapshot lets the simulation compare an installed snapshot with the committed commands. The trade-off is carrying the generic parameters through the core's types.

I considered opaque bytes, as used by etcd, tikv and HashiCorp. Their wire formats have a byte type, whereas Maelstrom uses JSON. `serde_json` would encode bytes as an array of numbers (121 characters for a 34-character `write`), and protobuf's JSON mapping would encode them as base64. Storing the command's JSON as a string would add escaped quotes and two conversions in the node, each with another possible error path. Typed payloads fit Maelstrom's JSON format better.

### Time and randomness

The core measures time in ticks supplied by the node at a fixed interval. Each election timeout is drawn from `[E, 2E)`, as in etcd and Maelstrom's chapter.

I use `oorandom` for the election timeouts and the simulation's faults because it has no dependencies, supports range draws and gives reproducible sequences for a fixed seed. The simulation provides the seed in tests. The OS provides it when running under Maelstrom.

The timing values come from Maelstrom's Raft chapter, which was tested with them. The snapshot threshold `N` is specific to raftkv because the chapter does not cover snapshots:

| Setting | Value |
|---|---|
| Tick | 50 ms |
| Heartbeat (`H`) | 20 ticks (1 s) |
| Election timeout (`[E, 2E)`) | 40 to 79 ticks (2 to just under 4 s) |
| Snapshot threshold (`N`) | More than 100 log entries, with something newly applied |

The simulation uses its own timing values. Maelstrom clients wait 1 s, so requests during a leader change time out, and each request waits up to one tick before it goes out.

The snapshot threshold is this project's choice, low enough to exercise snapshots in tests. Requiring newly applied entries prevents a leader stuck in a minority with an uncommitted tail from rewriting its files on every step. If that tail exceeds `N`, each later commit can still trigger a snapshot.

### Maelstrom I/O

`node` uses `maelstrom-node` 0.1.6, the crate from Maelstrom's Rust demo. It uses tokio and runs handlers in separate tasks. To keep Raft sequential:

1. Handlers enqueue messages on a standard channel.
2. A dedicated thread runs the node loop, using `recv_timeout` to wait for messages until the next tick.
3. The loop enters the tokio runtime context (`Handle::enter`) to send messages. Its disk syncs do not block the runtime's tasks.
4. A separate stdin thread feeds `run_with`, because tokio's stdin read cannot be cancelled and might otherwise keep a failed node alive.

The `init` handler loads the saved state before `init_ok` is sent. An error other than an RPC error prevents `init_ok`. Raft messages use `send`, not `reply`: the crate discards unmatched `in_reply_to` messages. Only client answers use `reply`.

This reuses the official Maelstrom layer at the cost of tokio, futures, async-trait and a channel in `node`. See [node startup](protocols/1-node-startup.md) and [node loop](protocols/2-node-loop.md).

### Testing

The project is tested in two ways:

- **Seeded cluster simulation:** checks safety after every step, including crashes, restarts, pauses, message loss, reordering and duplication.
- **Maelstrom v0.2.4:** runs the real binary under partitions and checks client-visible linearizability.

The simulation checks the protocol directly. Maelstrom can catch stale reads or a definite error for a request that later commits, even when Raft's invariants still hold. Every exit in the protocols' tables has a test, and failing-file tests check that dependent messages are not sent before a sync. Details are in [TESTING.md](TESTING.md).

### Heartbeats

Heartbeats are empty `AppendEntries`, introduced alongside elections as in MIT's Raft lab. Without them a leader would be replaced on each election timeout, and the simulation couldn't check for exactly one leader once faults stop. Maelstrom's chapter introduces heartbeats later, during replication, and initially uses a timer to make leaders step down. I introduced heartbeats with elections instead.

### Messages and replication

**AppendEntries replies identify what was checked.** An accepted reply carries the last index covered by its request, as etcd's `MsgAppResp` does. The leader updates the follower's `match_index` to the larger of its current value and the index in the reply.

On refusal, the follower returns the request's previous index along with a hint containing an index and term. The hint identifies its last entry at or before that index whose term is no greater than the term in the request. The leader skips its own entries with terms greater than the hint's term and lowers `next_index` only when the refusal concerns the current position.

This prevents late or duplicate replies from moving `match_index` backwards or beyond what the follower holds. Tracking requests by `msg_id` would require keeping a record of each request in flight. Figure 2's term and success flag alone are insufficient when replies can be reordered.

The conflict hint follows etcd's variation of the optional optimization in paper §5.3. The paper questions whether the optimization is necessary. During the forwarding simulation, a follower had about 100 conflicting entries and took roughly 350 ticks to catch up when the leader probed one index per round trip.

**Forward messages** carry the follower's term, a random id and the command. The leader writes the id into the entry. The forwarding node answers when it applies that entry. There is no separate forward reply (see [client requests](protocols/6-client-request.md)).

**Malformed Raft messages** from peers stop the node. All peers run the same binary and the network is assumed not to corrupt messages. Continuing after a malformed message would make a bug look like a partition.

### Client requests

**Forwarding from followers.** A follower uses the leader it last heard from. The leader appends the request with the follower's id. The follower replies from its own map after applying the entry. A node with no known leader returns the definite error `11 temporarily-unavailable`, because it has not sent the request.

Maelstrom binds each client to one node and does not follow leader hints. In my initial implementation, followers refused requests. This left very few operations for the checker in the chapter's full workload:

| Run | Requests refused with `11` | Operations left per test for checking |
|---|---|---|
| 3 nodes | 80–91% in 8 of 10 tests | 75–592 |
| 5 nodes | 74–94% in 20 tests | 51–234 |

Maelstrom's chapter encounters the same problem and proxies requests to the leader.

**Forwards are deduplicated within a leader's term.** Each carries a seeded random id and the follower's term. The leader accepts a forward only if its term matches the leader's term. It keeps the `(follower, id)` pairs it has appended during that term and drops duplicates. Any node that is not leading in the forward's term drops the message. Without deduplication, a duplicated `cas` could be applied twice.

If the follower changes term while waiting, it returns indefinite error `13`: the old leader may have appended the command. When a different entry replaces a forwarded command, the follower cannot distinguish that case and also returns `13` on the term change rather than definite error `11`.

### On-disk format

**Append-only WAL.** Like etcd's write-ahead log, the log consists of checksummed records. A step appends a term-and-vote record if either changed, followed by any new entries, then syncs once.

On restart, the last term-and-vote record wins. An entry at an existing index replaces that entry and everything after it. Under the disk model above, a damaged final record is discarded because it was not fully synced and no message depended on it. A length extending past the end of the file is treated as a cut tail, wherever it occurs (as in etcd's decoder).

Each record contains:

| Field | Encoding |
|---|---|
| Length | Little-endian `u32` |
| Checksum | Little-endian `u32`, CRC-32 via `crc32fast`, the most used CRC crate on crates.io |
| Payload | JSON via `serde_json` |

`serde_json` is already needed for Maelstrom. Keys and values retain their JSON representation, and the log payloads can be read in a text viewer. The log directory is normally supplied as the node's folder argument (`node [--read-index] [FOLDER]`). In Maelstrom runs, which supply no such argument, the node creates a temporary per-node directory (see [TESTING.md](TESTING.md#running-maelstrom)). A dropped tail is truncated before another append.

**Sync behavior.** The file uses `sync_data` (`FlushFileBuffers` on Windows, as with `sync_all`). New log directories and their parent are synced as well. Term and vote are always saved together, as recommended by the Antithesis post.

**Snapshot file.** The snapshot is stored separately from the log as a single record in the same checksummed format, as in etcd's `snapshotter.go`. The node writes it to a temporary file, syncs it, renames it over the old snapshot and syncs the directory. The log is then replaced by a new file. A damaged snapshot is detected when it is read.

This format keeps term and vote together and handles conflicting entries by appending.

### Snapshots

`InstallSnapshot` sends the whole snapshot in one message, as in etcd and MIT's Raft lab. The test map is small enough that chunking, partial files and resend offsets are unnecessary. See [snapshots](protocols/8-snapshots.md).

### Reads

**The switch.** A node answers reads through the log, like writes, unless it is started with `--read-index`. The flag is an argument of the node (`node [--read-index] [FOLDER]`), given to Maelstrom after `--` (`scripts/lin-kv.sh … -- --read-index`). Maelstrom passes what follows `--` to each node and logs it, so each run's `jepsen.log` shows which path it ran, which matters for the latency comparison. An environment variable would have reached the node as well, but no store records it, and one left set in a shell carries into the next run. Any other argument starting with `--`, and a second folder, stop the node before it reads stdin, otherwise a typo would be taken for the folder and the run would read through the log without a word.

**Read index.** The design follows the paper (§8) and etcd's default `ReadOnlySafe`. The leader must have committed its current-term no-op, confirmed its leadership with a majority after the read arrived, and applied everything committed before the read. It can then answer from its map.

I chose read index because it does not rely on clocks. A lease saves a round trip but can allow stale reads if a leader pauses longer than the lease, as the paper and etcd discuss. The simulation includes pauses to test this case.

**Rounds.** The leader counts its ticks as rounds. Each `AppendEntries` carries the round, each reply echoes it, and a read waits for a majority to echo a round sent after the read arrived. With a read waiting, every follower gets a request on each tick, a heartbeat if it lacks nothing, and a follower behind the snapshot an empty request at the snapshot's last entry, since its snapshot goes only once per heartbeat. etcd's confirming heartbeat likewise goes to every peer whatever its state. A reply to a request of a term the replier has passed echoes round 0. Without that, a delayed request of a node's old leadership would be refused with the replier's term, which may be the very term the node has won since, and its round would confirm a read of the new leadership that no majority confirmed. The simulation found this on seed 61 with 3 nodes. A single-node cluster is its own majority and gets no reply, so its reads are checked as soon as they are queued.

**Follower reads.** A follower sends a `ReadIndex` request to its last known leader. The leader confirms its leadership in the next round and returns the index. The follower answers from its own map once it has applied through that index.

- No known leader: definite error `11`.
- Term changes during a pending read: definite error `11`, since reads change nothing. So does a node that stops with a read waiting.
- Lost request or reply: the read waits for a term change or for the client to give up, as with forwarded requests.

**Latency.** The chapter's last run (60 s, partitions every 10 s, 10 tests), pooled over the tests, one run per cell, measured from Maelstrom's `history.edn`:

| Nodes | Reads through | Ok reads | Median | 90th percentile | 99th percentile |
|---|---|---|---|---|---|
| 3 | the log | 3314 | 66.2 ms | 100.9 ms | 110.5 ms |
| 3 | a read index | 3317 | 32.6 ms | 53.5 ms | 61.8 ms |
| 5 | the log | 2715 | 72.4 ms | 101.5 ms | 109.3 ms |
| 5 | a read index | 2931 | 33.6 ms | 54.3 ms | 104.3 ms |

The index rows are from the runs after the last change to the protocol (a follower behind the snapshot also takes part in a round). Before it, the same two runs gave a median of 34.0 ms on 3 nodes and 32.4 ms on 5, and 99th percentiles of 85.0 and 61.0 ms.

A read through the index takes about half as long at the median. Partitions are random in each run, so the number of reads refused or timed out differs between runs by more than the paths do, and the tail (the maximum is 0.5 to 1 s on every row) comes from a few reads around partitions. I read the halving as a read through the log waiting for a tick, a commit round trip and a second tick, and one through the index for a tick and a round trip. Maelstrom's graphs don't separate it, in `latency-raw.png` every operation is a point, with reads in the same colour as writes and cas, and `latency-quantiles.png` has two points per test, with every kind of operation and the refusals in the medians, so I took the numbers from the histories. The quantile graphs I looked at point the same way (lower medians with the index).

This follows etcd's forwarded `MsgReadIndex` approach. I considered three alternatives:

- Returning the value from the leader, as in Maelstrom's proxy approach. Forwarded requests currently use the follower's own map.
- Keeping follower reads on the logged path. Only about 1 in 3 (or 1 in 5) reads would then use read index, and Maelstrom's latency graphs do not separate requests by node.
- Refusing follower reads and giving a leader hint, as in the paper's §8 approach. HashiCorp's `VerifyLeader` also serves reads on the leader. This would lead to the high refusal rate shown in Client requests, making the latency comparison less useful.

### Cargo workspace

| Crate | Responsibility | Dependencies |
|---|---|---|
| `raft` | `#![no_std]` core and simulation integration tests | `oorandom`, `serde` |
| `node` | Maelstrom binary, thin `main.rs`, wire format, map, disk and loop | `raft`, `maelstrom-node`, `tokio`, `async-trait`, `serde`, `serde_json`, `crc32fast`, `fail` |

The split keeps the node's dependencies out of the core.

`raft` uses `alloc` without the standard library. Its API and dependencies are deliberately kept independent of files, sockets, clocks and threads. `no_std` alone does not prevent I/O because code could explicitly import `std` with `extern crate std`. That would need to be caught during review.

`BTreeMap` provides deterministic iteration order. The randomly seeded `HashMap` in std could change the order between runs and break replay. `oorandom` supports `no_std`, and `serde` works with `alloc`. Tests can use std. Any new core dependency must support `no_std`.

The `node` crate's `failpoints` feature enables the `fail` crate's disk hooks (`disk-append`, `disk-sync`, and, from L6, `disk-rename`). Tests use `FAILPOINTS` to inject failures into the running binary, following the examples in the fail-rs and gofail documentation. This lets the tests check that the process exits without sending messages that depend on the failed save. The hooks compile away in normal builds.

Workspace lints in the root `Cargo.toml` forbid unsafe code and Clippy's `unwrap_used` and `indexing_slicing`.

## Protocols

The protocols are in `docs/protocols/`. The `.puml` sequence diagrams are the references for the pseudocode in the `.md` files. Protocols with a single party use the relevant step of another protocol's diagram.

- 0. Overview and parties: [overview](protocols/0-overview.puml), [parties](protocols/0-parties.puml)
- 1. Node startup: [diagram](protocols/1-node-startup.puml), [pseudo code](protocols/1-node-startup.md)
- 2. Node loop: [diagram](protocols/2-node-loop.puml), [pseudo code](protocols/2-node-loop.md)
- 3. Election: [diagram](protocols/3-election.puml), [pseudo code](protocols/3-election.md). No pre-vote. A node returning from a partition can force an extra election and temporarily reduce availability without affecting safety. Pre-vote (Ongaro's thesis §9.6, etcd's `PreVote`) is for a later version
- 4. Replication: [diagram](protocols/4-replication.puml), [pseudo code](protocols/4-replication.md). New entries go out on the next tick, as in Maelstrom's chapter, so requests between two ticks share one message per follower. etcd sends on each proposal instead. A new commit index also goes out on the next tick for followers that are not behind the snapshot. Otherwise, an idle follower could wait until the next heartbeat (1 s under Maelstrom, as long as a client waits). Sending it on the next tick bounds that extra wait to a tick and a round trip
- 5. Commit rule: [pseudo code](protocols/5-commit-rule.md), no diagram (step 5 of 4)
- 6. Client request: [diagram](protocols/6-client-request.puml), [pseudo code](protocols/6-client-request.md). A follower forwards to its leader, and a forward is deduplicated by id for the leader's term. The paper's serial numbers guard against client retries. Maelstrom clients do not retry requests
- 7. Apply to the map: [pseudo code](protocols/7-apply.md), no diagram (step 6 of 2)
- 8. Snapshots: [diagram](protocols/8-snapshots.puml), [pseudo code](protocols/8-snapshots.md). Every node snapshots its own map, as in the paper (§7) and MIT's lab
- 9. Faster reads: [diagram](protocols/9-faster-reads.puml), [pseudo code](protocols/9-faster-reads.md). The confirming round goes out on the next tick and covers pending reads from the leader and followers. The switch is the node's `--read-index` argument, and without it reads go through the log (6), so the two can be measured

## Development

raftkv is built in steps L0 to L7, in Maelstrom's order, each reviewed against this document by the `raft-review` skill. [DEVELOPMENT.md](DEVELOPMENT.md) lists the stages and their acceptance criteria, the Claude skills, and the commit and CI conventions.

## Done when

- `cargo test --locked --workspace --all-features` passes on Windows and under WSL, including Figure 8 and the simulation's sweep on 3 and 5 nodes, and a failing seed replays the same run.
- Maelstrom v0.2.4's `lin-kv` passes the chapter's last run on 3 and 5 nodes, with reads through the log and with read index.
- The failing-file tests and the simulation's restarts show that no node sends a vote or an acknowledgement before what it depends on is synced.
- The latency of reads through the log and with read index is compared in the table of Reads, from Maelstrom's histories, with its graphs looked at.

## Later versions

- Membership changes
- Pre-vote
- Chained Raft
