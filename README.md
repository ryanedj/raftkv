# raftkv

A key-value store replicated with Raft, in Rust, and checked for linearizability by [Maelstrom](https://github.com/jepsen-io/maelstrom)'s `lin-kv` workload.

This project was created as a learning exercise and is not intended for production use.

Status: the design is done (last changed 2026-11-08), and the build is at L3. Leaders copy their logs to their followers through partitions, in Maelstrom and in a seeded simulation, but nothing commits yet and clients still reach each node's own map, so `lin-kv` passes on one node only, until L4.

## How it works

```mermaid
flowchart LR
    accTitle: How raftkv works
    accDescr: Maelstrom's clients send read, write and cas requests to the nodes over a simulated network that it can partition. Each node hands one input at a time to its Raft core, which does no I/O and returns what to save, send and apply. The node saves to disk, then sends, then applies to its key-value map and answers. Maelstrom's checker reads the clients' history and checks that it is linearizable.

    subgraph maelstrom["Maelstrom"]
        clients["<b>Clients</b><br/>read · write · cas"]
        net["<b>Network</b><br/>delays · partitions"]
        checker["<b>Checker</b><br/>linearizable?"]
    end

    subgraph node["Each node"]
        io["<b>Node</b><br/>messages · timer · disk"]
        core["<b>Raft core</b><br/>no I/O"]
        map["<b>Key-value map</b>"]
        disk[("<b>Disk</b><br/>log · term and vote · snapshot")]
    end

    clients -- "① a request" --> io
    io -- "② one input at a time" --> core
    core -- "③ what to save, send and apply" --> io
    io -- "④ saved and synced first" --> disk
    io <-- "⑤ then Raft's messages" --> net
    io -- "⑥ committed entries, in order" --> map
    io -- "⑦ the answer" --> clients
    clients -.-> checker

    classDef maelstromNode fill:#fff4e6,stroke:#f08c00,stroke-width:2px,color:#212529
    classDef nodeNode fill:#e7f5ff,stroke:#1c7ed6,stroke-width:2px,color:#212529
    classDef storeNode fill:#f8f9fa,stroke:#868e96,stroke-width:1.5px,color:#212529

    class clients,net,checker maelstromNode
    class io,core,map nodeNode
    class disk storeNode

    style maelstrom fill:transparent,stroke:#f08c00,stroke-dasharray:5 5
    style node fill:transparent,stroke:#1c7ed6,stroke-dasharray:5 5
```

Maelstrom starts several nodes, connects them through a simulated network, and sends `read`, `write` and `cas` requests to any of them. The nodes elect a leader, which appends each request to its log and copies the log to the others. Once a majority holds an entry, every node applies it to its map, in log order, and the leader answers. Meanwhile Maelstrom partitions the network, and at the end it checks that the answers are linearizable: as if a single copy of the map had applied each operation at one instant between its request and its answer.

Each node has two parts. The Raft core takes one input at a time (a tick, a message or a client request) and returns what to save, what to send and what to apply, without touching sockets, clocks or the disk. The rest of the node handles Maelstrom's messages, the timer and the disk.

## Why

I want to learn:
- leader election, with terms, votes and randomized timeouts;
- log replication and the commit index;
- why a leader can't answer reads from its own state without checking it still leads;
- what must be on disk before replying, and what fsync guarantees;
- snapshots, and bringing a follower that fell behind up to date;
- linearizability, and how a checker finds violations;
- testing a distributed protocol by deterministic simulation.

## What it must do

- Pass Maelstrom's `lin-kv` with partitions, on 3 and 5 nodes.
- Never send a vote or an acknowledgement before the state it depends on is synced to disk.
- Snapshot each node's map and drop the log it covers, and send the snapshot to a follower that fell behind it.
- Run a seeded simulation of whole clusters in `cargo test`, checking Raft's safety properties at every step, and replay any failing seed.
- Serve reads through the log, then also through a read index, and compare the two latencies.

## Limits

- No membership changes (the cluster is the node list Maelstrom gives at startup).
- No Byzantine faults.
- Performance isn't a goal, apart from the read comparison.

## Design notes

- The Raft core is a pure state machine, the same inputs give the same outputs, so the simulation can replay any run from its seed.
- Each step's term, vote and new entries go to disk in one append and one sync, before anything that depends on them is sent.
- A follower refuses a client's request and names the leader it last heard from, rather than forwarding it.

The design, with the reason for each choice and the projects it was compared with, is in [docs/DESIGN.md](docs/DESIGN.md). Each protocol has a sequence diagram and pseudo code in [docs/protocols/](docs/protocols/). [PLAN.md](PLAN.md) is the plan the design started from.

## Repository layout

| Path | What |
|---|---|
| `raft/` | the Raft core, `no_std`, with the simulation as its tests |
| `node/` | the Maelstrom node: its messages, the key-value map, the loop, the disk |
| `docs/` | design and protocols |
| `scripts/` | `lin-kv.sh`, the Maelstrom run |
| `.github/` | CI workflow |
| `.claude/` | Claude Code settings and raftkv's skills |

## Run the tests

On Windows or Linux, the same checks as CI:

```sh
cargo fmt --check
cargo clippy --all-targets -- -D warnings
cargo test
```

## Run Maelstrom

Maelstrom runs on Linux, here under WSL. It needs a JDK (11 or later), Graphviz and Gnuplot, and [Maelstrom v0.2.4](https://github.com/jepsen-io/maelstrom/releases/tag/v0.2.4) unpacked in `~/maelstrom`. Elsewhere, set `MAELSTROM` to the Linux path of its `maelstrom` script, from Git Bash too: `MAELSTROM=/opt/maelstrom/maelstrom bash scripts/lin-kv.sh`.

With the script, from Git Bash or Linux:

```sh
bash scripts/lin-kv.sh                                      # the Raft chapter's single-node run
bash scripts/lin-kv.sh --node-count 3 --rate 0 --nemesis partition   # any options for `maelstrom test`
```

It builds the node, runs `maelstrom test -w lin-kv`, and prints the verdict, the partitions, the node logs and where the run is kept, under `~/.cache/raftkv-maelstrom/store/`. From Git Bash, it runs itself again under WSL. Its exit code is Maelstrom's: 0 valid, 1 invalid, 2 unknown, or 3 when the run couldn't happen (no Java, no Maelstrom, a failed build).

By hand, from the repository's root on Linux:

```sh
cargo build -p node
~/maelstrom/maelstrom test -w lin-kv --bin target/debug/node --node-count 1 --time-limit 10 --rate 10 --concurrency 2n
```

Maelstrom then writes the run under `store/` in the current folder, which git ignores. In Claude Code, `/raft-maelstrom` runs the script and analyzes the results.

## CI

Each push and pull request to `main` runs `cargo fmt --check` and `cargo clippy` with warnings as errors on Ubuntu, `cargo test` on Ubuntu and Windows, and `scripts/lin-kv.sh` with the last options that can give a verdict (one node until L4), which must give a valid run.

## Roadmap

- [x] L0: the design, the protocols, the workspace and the review skill
- [x] L1: a single-node store without Raft, and the Maelstrom skill
- [x] L2: leader election, the core's types, and the simulation
- [x] L3: log replication
- [ ] L4: committing and answering clients
- [ ] L5: the on-disk log, and restarts in the simulation
- [ ] L6: snapshots
- [ ] L7: faster reads through a read index

Optional: pre-vote, membership changes, and Chained Raft compared with this one.
