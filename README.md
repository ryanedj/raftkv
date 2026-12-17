# raftkv

A key-value store written in Rust, replicated with Raft and checked for linearizability by [Maelstrom](https://github.com/jepsen-io/maelstrom)'s `lin-kv` workload.

This project was created as a learning exercise and is not intended for production use.

**Status:** L7 complete (faster reads through a read index). The optional steps remain.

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

Maelstrom sends `read`, `write` and `cas` requests to any node through a simulated network. The nodes elect a leader, and followers forward client requests to it. The leader appends requests to its log and replicates them to the other nodes. An entry from the leader's current term is committed once a majority holds it, along with all preceding entries.

Each node applies committed entries to its map in log order. The node that received the client's request answers once it has applied the corresponding entry.

Maelstrom can partition the network during the test. Its checker then checks whether the history is linearizable, as if one copy of the map had applied each operation at some instant between its request and its response.

## Architecture

- **The Raft core** (`raft/`) is a pure, deterministic state machine. `step(input)` takes a tick, a message or a client command, and returns what to save, send and apply. It uses `#![no_std]`, counts ticks and receives a seeded random generator. The core has no I/O, clock or thread access. The simulation can replay a run by giving the core the same initial state, seed and sequence of inputs.
- **The node** (`node/`) handles Maelstrom's messages, the timer, the key-value map and the on-disk log. It gives the core one input at a time, saves and syncs the output, then sends messages and applies committed entries.

The design and the reasons for each choice are in [docs/DESIGN.md](docs/DESIGN.md). The sequence diagrams and protocol pseudocode are in [docs/protocols/](docs/protocols/).

## Run it

Install a recent stable Rust toolchain using [rustup](https://rustup.rs/). Run all commands from the repository root.

### Rust tests

On Linux or Windows:

```sh
cargo test --locked --workspace --all-features
```

This runs both crates' tests, including the seeded cluster simulation and disk-failure tests. You do not need Maelstrom to run them.

### Maelstrom

Run Maelstrom on Linux (WSL2 on Windows), with Rust installed in that environment as well. On Ubuntu or Debian, install the dependencies and download Maelstrom v0.2.4:

```sh
sudo apt update
sudo apt install openjdk-17-jdk graphviz gnuplot curl bzip2
curl -fsSL https://github.com/jepsen-io/maelstrom/releases/download/v0.2.4/maelstrom.tar.bz2 | tar -xj -C "$HOME"
```

Run a short single-node test, then a three-node workload with network partitions:

```sh
bash scripts/lin-kv.sh
bash scripts/lin-kv.sh --node-count 3 --rate 30 --nemesis partition
```

The script builds the node and runs Maelstrom's `lin-kv` workload. A valid run ends with `Everything looks good!` and exits with code `0`.

See [TESTING.md](docs/TESTING.md) for the full setup, seed replay, three- and five-node tests, and how to read the results.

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
- Sync the state a vote or acknowledgement depends on before sending it.
- Snapshot each node's map, discard the log entries it covers and send the snapshot to followers that fall behind it.
- Run a seeded simulation of whole clusters in `cargo test`, checking Raft's safety properties at every step, and replay any failing seed.
- Answer reads through the log and through a read index (`node --read-index`), and compare their latencies: at the median, about 33 ms against 66 ms on 3 nodes ([DESIGN.md](docs/DESIGN.md#reads)).

## Limits

- No membership changes (the cluster is the node list Maelstrom gives at startup).
- No Byzantine faults.
- Performance isn't a goal, apart from the read comparison.

## Repository layout

| Path | What |
|---|---|
| `raft/` | The `no_std` Raft core, its tests and the seeded simulation |
| `node/` | The Maelstrom node: messages, key-value map, loop and disk |
| `docs/` | Design, protocols, testing and development documentation |
| `scripts/` | `lin-kv.sh`, the Maelstrom runner |
| `.github/` | CI workflow |
| `.claude/` | Claude Code settings and raftkv's skills |

## Development

The roadmap (L0–L7), Claude skills, commit conventions and CI workflow are in [DEVELOPMENT.md](docs/DEVELOPMENT.md).
