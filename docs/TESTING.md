# Testing raftkv

How raftkv is tested: the tests in each crate, the seeded simulation, Maelstrom, and the checks. The design is in [DESIGN.md](DESIGN.md), and the build steps are in [DEVELOPMENT.md](DEVELOPMENT.md).

## Running the tests

CI runs these commands on Ubuntu, and `cargo test` on Windows too. It then runs Maelstrom as described in [Running Maelstrom](#running-maelstrom).

```sh
cargo fmt --all --check
cargo clippy --locked --workspace --all-targets --all-features -- -D warnings
cargo test --locked --workspace --all-features
```

`--all-features` enables the node's `failpoints` feature, which the failing-disk tests need. A plain `cargo test` skips them.

The seeded simulation is part of `cargo test`: a sweep of 150 seeds on 3 nodes and on 5. A failing run names its seed. To replay it with its full trace:

```sh
RAFT_SIM_SEED=7 cargo test -p raft sweep -- --nocapture
```

## Tests

- Integration tests, one test binary per crate (`tests/it/main.rs`), one module per topic.
- Unit tests (`#[cfg(test)] mod tests` in a source file) only for what the public API can't reach, such as a node loop that has stopped.
- `raft/tests/it/` covers election (3), replication (4), commit with Figure 8 replayed step by step (5), snapshots with Figure 13's rules 6 and 7 (8), faster reads (9), and the simulation. Known scenarios are written step by step, and the simulation covers the rest.
- `node/tests/it/` covers Maelstrom's messages, the map (one test per row of [6. Client request](protocols/6-client-request.md)'s exits table that the map decides), the on-disk log (replay of every payload kind, an entry replacing what follows it, a damaged last record dropped), and one test per row of [1. Node startup](protocols/1-node-startup.md)'s exits table.
- A file that fails on purpose on an append, a sync or a rename (fail points set with `FAILPOINTS`, built with the `failpoints` feature) checks that the node then exits without sending.
- Each build step has the Maelstrom run specified in [DEVELOPMENT.md](DEVELOPMENT.md#build-order), through `scripts/lin-kv.sh`. The script returns Maelstrom's code: 0 valid, 1 invalid, 2 unknown, 3 when the run couldn't happen.

## The simulation

The simulation is a cluster of cores in one process. Faults are drawn from a seed, and checks run after every step. It models this project's faults without an external dependency, restarts keep only synced state, nodes can pause, and messages can be lost, duplicated or delayed. A failing seed can be replayed with its trace.

During a run:

- Each tick, the network may split or heal, a node may pause or resume (sometimes the leader on purpose), and a node may crash and restart from what it saved.
- Faults run for a while, then stop until a leader settles, a workload must then commit on every node. Leaders also get unique commands during faults, so logs differ partway through a term.
- After every step, the simulation checks that there is at most one leader per term, committed entries never change, nodes never apply different entries at one index, logs that share an entry agree on everything before it, leaders only append, saved state matches the node's requested saves, terms and votes survive restarts, a proposal is forwarded exactly when the node follows a known leader, and a command is committed at one index only (a forward appended twice would break it).
- Across a sweep, a forwarded entry must also have been committed at least once.
- The read check ensures a read returns the last write committed before it began, or a later one.
- Across a sweep, it checks that commits under faults, several elections, a log cut back partway through a term, a snapshot install and a restart each happened at least once.
- Once faults stop, it checks for exactly one leader and the same state on every node.

A sweep of seeds runs in `cargo test` on 3 and 5 nodes. The environment variable shown above replays one seed with a full trace.

## Maelstrom

Maelstrom v0.2.4 runs the real binary and checks the clients' history for linearizability. Its network nemesis partitions the network, the in-process simulation additionally tests crashes, restarts and pauses.

The two approaches cover different failure modes. The simulation checks Raft's safety properties after every step. Maelstrom catches client-visible bugs, such as stale reads or a definite error for a request that later commits, that can leave Raft invariants intact. Maelstrom also produces the latency graphs needed for the read comparison.

## Running Maelstrom

Setup is in the [README](../README.md). `scripts/lin-kv.sh` takes the options of `maelstrom test`, without options it runs the short single-node workload:

```sh
bash scripts/lin-kv.sh
bash scripts/lin-kv.sh --node-count 3 --rate 0 --nemesis partition
```

### Script behaviour

The script builds the node, runs `maelstrom test -w lin-kv`, and prints the verdict, failed and unknown operations by kind and error, partitions, node logs, and the location of the run. Runs are kept under `~/.cache/raftkv-maelstrom/store/`, in a folder per run (`latest` points to the last run). From Git Bash, it invokes itself under WSL. Set `MAELSTROM` to the Linux path of the `maelstrom` script if it isn't in `~/maelstrom`.

Maelstrom's exit codes are returned: 0 valid, 1 invalid, 2 unknown, and 3 when the run couldn't happen (for example, no Java, no Maelstrom, a failed build, or another run is already in progress). With `--test-count N`, the code reports the tests as a whole, while the script's detailed report covers the last test run.

A valid run ends with `:valid? true` and `Everything looks good!`. Some operations fail by design from L4: a node that has heard no leader answers `11` (`temporarily-unavailable`), most `cas` requests get `22`, a key not yet written gives `20`, and a request forwarded across a change of term gets `13`, which Maelstrom records as `:info` for a write or cas and `:fail` for a read, since it treats reads as idempotent ([DESIGN.md](DESIGN.md), Client requests).

Maelstrom gives the node no data-directory argument. Each node therefore makes a `raftkv-<id>-<seed>` folder in `/tmp`; the script deletes old `raftkv-*` folders before each run.

### CI run

The chapter's last run on 3 nodes, which must be valid, takes about 11 minutes:

```sh
bash scripts/lin-kv.sh --node-count 3 --concurrency 4n --rate 30 --time-limit 60 --nemesis partition --nemesis-interval 10 --test-count 10
```

### Manual run

From the repository root on Linux, Maelstrom writes the run under `store/` in the current folder, which Git ignores:

```sh
cargo build -p node
~/maelstrom/maelstrom test -w lin-kv --bin target/debug/node --node-count 1 --time-limit 10 --rate 10 --concurrency 2n
```

## Checked by hand

These checks are not covered by CI or the skills.

- **The chapter's last run on 5 nodes.** [Done when](DESIGN.md#done-when) asks for 3 and 5 nodes, while CI runs only 3, since a run of 10 tests takes about 11 minutes. It must exit 0. `/raft-maelstrom` with the same options runs one test per call:

  ```sh
  bash scripts/lin-kv.sh --node-count 5 --concurrency 4n --rate 30 --time-limit 60 --nemesis partition --nemesis-interval 10 --test-count 10
  ```

- **The nodes' logs in a Maelstrom run.** Check for at most one leader per term and no node exiting, and read each node's last term and index (a follower's index can fall when its log is cut back). The simulation asserts its checks after every step, but in a Maelstrom run this requires a reader or `/raft-maelstrom`'s report. The `lin-kv` verdict covers only the clients' history. In WSL:

  ```sh
  cd ~/.cache/raftkv-maelstrom/store/latest
  grep -h '^Leader in term' node-logs/*.log | cut -d' ' -f4 | tr -d , | sort -n | uniq -d   # two leaders in a term
  grep -H -E "panicked|save failed|isn't Raft's|send failed" node-logs/*.log               # a node that exited
  for f in node-logs/*.log; do echo "$f: $(grep ' in term ' "$f" | tail -1)"; done          # last role, term, index
  ```
- **From L7, read latency.** Compare reads through the log and with the read index using Maelstrom's graphs, as specified in [DESIGN.md](DESIGN.md#done-when).
