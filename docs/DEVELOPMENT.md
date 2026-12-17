# Developing raftkv

How raftkv is built: the order of the steps, the Claude skills made along the way, and the rules for commits and CI. The design is in [DESIGN.md](DESIGN.md), and how it is tested is in [TESTING.md](TESTING.md).

## Progress

- [x] L0: the design, the protocols, the workspace and the review skill
- [x] L1: a single-node store without Raft, and the Maelstrom skill
- [x] L2: leader election, the core's types, and the simulation
- [x] L3: log replication
- [x] L4: committing and answering clients
- [x] L5: the on-disk log, and restarts in the simulation
- [x] L6: forwarding to the leader, and snapshots
- [x] L7: faster reads through a read index

Optional: pre-vote, membership changes, and Chained Raft compared with this one.

## Build order

The steps follow Maelstrom's order, as in [PLAN.md](../PLAN.md). Each step has its own tests; Maelstrom runs are included where specified below.

| Step | What | Done when |
|---|---|---|
| L0 | `DESIGN.md` and protocols 0 to 9; the Cargo workspace, `.gitignore`, `CLAUDE.md`, `git init` and skill `raft-review`; Maelstrom v0.2.4 under WSL2, with a JDK, Graphviz and Gnuplot | Written |
| L1 | A single-node store without Raft (protocols 1, 2, 7) on `maelstrom-node`, and skill `raft-maelstrom` | `lin-kv` passes with `--node-count 1` and fails with `--node-count 2`, as the Maelstrom chapter shows |
| L2 | Election (3) with empty heartbeats (the part of 4 with no entries), the core's types, `step`, ticks and the seeded RNG, and the simulation with its election checks. Clients still reach each node's own map | Its tests pass, and in Maelstrom 3 nodes elect leaders through partitions (node logs), in a run with `--rate 0`, as in the chapter |
| L3 | Replication (4), without the commit index, which comes with 5, and `Propose` in the core, called only by the simulation. Clients still reach each node's own map | Log Matching holds in the simulation with lost, duplicated and delayed messages |
| L4 | Commit and answers (5, 6) | Figure 8's test passes, the simulation's checks hold, and the chapter's last run (`--concurrency 4n --rate 30 --time-limit 60 --nemesis partition --nemesis-interval 10 --test-count 10`) passes on 3 and 5 nodes |
| L5 | The on-disk log, its failing-file tests, and restarts in the simulation | The disk tests pass, and the simulation's crashes and restarts never break a check |
| L6 | Forwarding to the leader (6) and snapshots (8) | The simulation installs snapshots under faults, the L4 run passes with N = 100 on 3 and 5 nodes, and `11` comes only from a node that knows no leader or from a replaced entry |
| L7 | Faster reads (9), with the read switch | The simulation's read check holds with pauses, the L4 run passes with both switches, and the read latencies are compared from Maelstrom's histories, its graphs looked at |
| Optional | Pre-vote, membership changes, Chained Raft compared with this one | |

## Claude skills

Each skill is introduced when its task first appears.

| Skill | From | Purpose | Step |
|---|---|---|---|
| `raft-review` | A copy of Tally's `tally-review`, with its `checks.sh` plus `cargo test`, and a check of claims | Review a finished step against DESIGN.md and the protocols, and check its claims against their saved sources; report problems with a suggested fix, editing no file | L0 |
| `raft-maelstrom` | The counterpart of Tally's `tally-demo` | Run a `lin-kv` test from a bundled script under WSL, then explain the result, the partitions and the node logs against DESIGN.md | L1 |
| `raft-seed` (optional) | New | Replay a failing simulation seed with its trace and explain it step by step against the protocols | L2 |

## Commits and CI

Commit messages follow [Conventional Commits](https://www.conventionalcommits.org/en/v1.0.0/): `type(scope): description`, with the types `feat`, `fix`, `test`, `docs`, `refactor`, `ci` and `chore`. The scope is a crate name (`raft`, `node`), left out when a change spans several.

CI (GitHub Actions), on each push and pull request to `main`, runs the formatting, Clippy and test commands documented in [TESTING.md](TESTING.md#running-the-tests), on Ubuntu and Windows as described there. It also runs the Maelstrom workload described in [TESTING.md](TESTING.md#running-maelstrom). The Maelstrom CI run uses the chapter's last run on 3 nodes since L4, and the single-node run before then. Since L7 it runs twice, in parallel jobs: with reads through the log and with `-- --read-index`.
