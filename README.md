# raftkv

A key-value store replicated with Raft, in Rust, and checked for linearizability by [Maelstrom](https://github.com/jepsen-io/maelstrom)'s `lin-kv` workload.

This project was created as a learning exercise and is not intended for production use.

**Status:** the first half of L6, followers forward client requests to the leader, is done. Snapshots and faster reads (L7) remain.

## How it works

```mermaid
flowchart LR
    accTitle: How raftkv works
    accDescr: Maelstrom's clients send read, write and cas requests to the nodes over a simulated network that it can partition. Each node hands one input at a time to its Raft core, which does no I/O and returns what to save, send and apply. The node saves and syncs before sending, then applies committed entries to its key-value map and answers. Maelstrom's checker reads the clients' history and checks that it is linearizable.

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

Maelstrom sends `read`, `write` and `cas` requests to any node through a simulated network. The nodes elect a leader, which appends requests to its log and replicates them to the others. An entry is committed once a majority holds it. Each node applies committed entries in log order as it learns they are committed; the leader answers a client once its own map has applied that client's entry.

Maelstrom can partition the network. Its checker then tests whether the clients' answers are linearizable: whether the operations can be ordered consistently with their start and finish times, as if one copy of the map had applied them one at a time.

## Architecture

- **The Raft core** (`raft/`) is a pure, deterministic state machine. `step(input)` takes a tick, a message or a client command, and returns what to save, send and apply. It has no I/O, clock or thread access; it is `#![no_std]`, uses ticks for time and receives a seeded random generator. Given the same initial state, seed and sequence of inputs, it produces the same outputs, so the simulation can replay a run.
- **The node** (`node/`) handles Maelstrom's messages, the timer, the key-value map and the on-disk log. It gives the core one input at a time, saves and syncs the output, then sends messages and applies committed entries.
- A follower forwards a client's request to the leader it last heard from, and answers the client once it has applied the entry.

The design and the reasons for each choice are in [docs/DESIGN.md](docs/DESIGN.md). Each protocol has a sequence diagram and pseudocode in [docs/protocols/](docs/protocols/).

## What I want to learn

- Leader election, with terms, votes and randomized timeouts.
- Log replication and the commit index.
- Why a leader can't answer reads from its own state without checking it still leads.
- What must be on disk before replying, and what `fsync` guarantees.
- Snapshots, and bringing a follower that fell behind up to date.
- Linearizability, and how a checker finds violations.
- Testing a distributed protocol by deterministic simulation.

## What it must do

- Pass Maelstrom's `lin-kv` with partitions, on 3 and 5 nodes.
- Never send a vote or acknowledgement before the state it depends on is synced to disk.
- Snapshot each node's map and drop the log it covers, and send the snapshot to a follower that fell behind it.
- Run a seeded simulation of whole clusters in `cargo test`, checking Raft's safety properties at every step, and replay any failing seed.
- Serve reads through the log, then also through a read index, and compare the two latencies.

## Limits

- No membership changes (the cluster is the node list Maelstrom gives at startup).
- No Byzantine faults.
- Performance isn't a goal, apart from the read comparison.

## Repository layout

| Path | What |
|---|---|
| `raft/` | The Raft core, `no_std`, with the simulation as its tests |
| `node/` | The Maelstrom node: messages, key-value map, loop and disk |
| `docs/` | Design, protocols, testing and development documentation |
| `scripts/` | `lin-kv.sh`, the Maelstrom runner |
| `.github/` | CI workflow |
| `.claude/` | Claude Code settings and raftkv's skills |

## Run it

You need a recent stable Rust toolchain. Run the workspace tests with:

```sh
cargo test --locked --workspace --all-features
```

### Maelstrom

Maelstrom runs on Linux (this project uses WSL). It needs JDK 11 or later, Graphviz and Gnuplot. The following installs the packages and downloads Maelstrom v0.2.4 into your home directory:

```sh
sudo apt install openjdk-17-jdk graphviz gnuplot
curl -sSfL https://github.com/jepsen-io/maelstrom/releases/download/v0.2.4/maelstrom.tar.bz2 | tar -xj -C "$HOME"
```

From the repository root, on Linux:

```sh
bash scripts/lin-kv.sh
bash scripts/lin-kv.sh --node-count 3 --rate 30 --nemesis partition
```

The first command runs a short single-node workload; the second runs three nodes with network partitions. A valid run ends with `Everything looks good!`. See [TESTING.md](docs/TESTING.md) for test options, script behaviour and manual checks.

## Development

The project is built in stages L0 to L7. The design (L0), single-node store (L1), election (L2), replication (L3), commit and client answers (L4), and on-disk log (L5) are done, and so is forwarding to the leader, the first half of L6. Snapshots and faster reads through a read index (L7) remain. The roadmap, Claude skills, commit conventions and CI workflow are in [DEVELOPMENT.md](docs/DEVELOPMENT.md).
