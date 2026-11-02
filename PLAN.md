# Raft key-value store in Rust

Implement Raft from the paper, build a replicated key-value store on it, and let Maelstrom check that it's linearizable under partitions.

**Design:** [docs/DESIGN.md](docs/DESIGN.md), which replaces the plan below where they differ.

## What it is

Raft keeps a log replicated across several nodes, so they agree on the order of commands even when nodes crash or the network splits, as long as a majority can still talk. On top of it sits a key-value store: every read, write and compare-and-set goes through the log.

Maelstrom's `lin-kv` workload sends client requests, cuts the network into partitions, and checks that the store is *linearizable*: it behaves as if there were a single copy that applies each operation at one instant.

## What I'll learn

- Leader election: terms, votes, randomized timeouts
- Log replication: the commit index, and why logs that agree on one entry agree on everything before it
- Why a leader can't answer reads from its own state without checking it's still the leader (stale reads)
- What must be on disk before replying (current term, vote, log): the same `fsync` lesson as Tally
- Linearizability, and how a checker finds violations
- Optional: snapshots and log compaction, adding and removing nodes

## Plan

1. **Read.** The Raft paper (extended version), Figure 2 above all, then the Students' Guide to Raft.
2. **Build in Maelstrom's order** (its Raft chapter): a single-node store first, then leader election, then log replication, then committing and applying entries. After each step, run `lin-kv` with partitions (`--nemesis partition`).
3. **Reads.** First send every read through the log (simplest correct choice). Then try a faster scheme (read index or leases) and measure the difference.
4. **Optional.** Move the network layer onto `turmoil`, so seeded, repeatable fault tests run inside `cargo test`.
5. **Write-up.** One page listing every bug the checker found, and why it was a bug.

## Links

- Raft: https://raft.github.io/
- Raft paper, extended version: https://raft.github.io/raft.pdf
- The Secret Lives of Data, a guided walk-through of Raft: https://thesecretlivesofdata.com/raft/
- Students' Guide to Raft (Jon Gjengset): https://thesquareplanet.com/blog/students-guide-to-raft/
- Simplifying Raft with Chaining (Howard, Crooks, Abraham): https://decentralizedthoughts.github.io/2021-07-17-simplifying-raft-with-chaining/
- tikv/raft-rs, the Rust port of etcd's raft (core only): https://github.com/tikv/raft-rs
- miniraft, a short Rust Raft : https://github.com/jackyzha0/miniraft
- eatonphil/raft-rs, a std-only Rust Raft: https://github.com/eatonphil/raft-rs
- redixhumayun/raft, a tokio Rust Raft: https://github.com/redixhumayun/raft
- Maelstrom's Raft chapter: https://github.com/jepsen-io/maelstrom/tree/main/doc/06-raft
- Maelstrom workloads (`lin-kv`): https://github.com/jepsen-io/maelstrom/blob/main/doc/workloads.md
- turmoil (network simulation for tokio): https://github.com/tokio-rs/turmoil
- Consistency models map (Jepsen): https://jepsen.io/consistency
- *Designing Data-Intensive Applications* (Kleppmann), chapters on replication and on consistency and consensus: https://dataintensive.net/
