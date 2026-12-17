# Testing raftkv

How to set up and run the Rust tests and Maelstrom, interpret their results and understand what is tested. See [DESIGN.md](DESIGN.md) for the design and [DEVELOPMENT.md](DEVELOPMENT.md) for the implementation stages.

## Prerequisites

The Rust tests run on Linux and Windows. Maelstrom runs on Linux (WSL2 on Windows). Claude Code and the project's Claude skills are not needed to run any of the tests below.

Run commands from the repository root unless stated otherwise.

### Rust

Install a recent stable Rust toolchain using [rustup](https://rustup.rs/). Follow its platform-specific instructions, including those for the native linker on Windows. On Ubuntu or Debian, install the build tools if they are missing:

```sh
sudo apt update
sudo apt install build-essential curl
```

Install the components used for formatting and linting:

```sh
rustup component add rustfmt clippy
```

Check the installation:

```sh
rustc --version
cargo --version
cargo fmt --version
cargo clippy --version
```

### Maelstrom

Skip this setup if you only want to run the Rust tests.

On Windows, use WSL2 with a Linux distribution such as Ubuntu. If WSL is not installed, see the [WSL installation guide](https://learn.microsoft.com/en-us/windows/wsl/install). Install Rust inside WSL as well so that you can build the Linux binary there.

Maelstrom needs a JDK (11 or later), Graphviz and Gnuplot. On Ubuntu or Debian (including under WSL):

```sh
sudo apt update
sudo apt install openjdk-17-jdk graphviz gnuplot curl bzip2
```

Download the version used by this project, Maelstrom v0.2.4, into your home directory:

```sh
curl -fsSL https://github.com/jepsen-io/maelstrom/releases/download/v0.2.4/maelstrom.tar.bz2 | tar -xj -C "$HOME"
```

Check that the dependencies and Maelstrom are available:

```sh
java -version
dot -V
gnuplot --version
"$HOME/maelstrom/maelstrom" --help
```

The runner looks for Maelstrom in `~/maelstrom`. If it is installed elsewhere, set `MAELSTROM` to the Linux path of its executable script before running the tests:

```sh
export MAELSTROM=/path/to/maelstrom/maelstrom
```

## Running the tests

### All Rust tests

```sh
cargo test --locked --workspace --all-features
```

This runs both crates' tests, including the simulation and disk-failure tests. `--all-features` enables the node's `failpoints` feature. A plain `cargo test` skips the disk-failure tests. You do not need Maelstrom.

### One crate at a time

The Raft core, including the simulation:

```sh
cargo test --locked -p raft
```

The node, including the disk-failure tests:

```sh
cargo test --locked -p node --all-features
```

### Formatting and linting

```sh
cargo fmt --all --check
cargo clippy --locked --workspace --all-targets --all-features -- -D warnings
```

Both commands should exit successfully.

## Running the simulation

The simulation runs as part of the Raft crate's tests. To run only the seed sweep:

```sh
cargo test --locked -p raft sweep
```

It sweeps 150 seeds on clusters of 3 and 5 nodes. If a run fails, the test prints its seed. Replace `7` below with that seed to replay the run and print its full trace.

On Linux, WSL or Bash:

```sh
RAFT_SIM_SEED=7 cargo test -p raft sweep -- --nocapture
```

On Windows PowerShell:

```powershell
$env:RAFT_SIM_SEED = "7"
cargo test -p raft sweep -- --nocapture
Remove-Item Env:RAFT_SIM_SEED
```

The last PowerShell command removes the environment variable so later runs use the full sweep again.

## Running Maelstrom

Run these commands from the repository root in a Linux shell. From Git Bash on Windows, `scripts/lin-kv.sh` also invokes itself under WSL.

The runner builds the node and calls `maelstrom test -w lin-kv`. It accepts Maelstrom's test options.

### Single-node test

Without options, the script runs a short single-node workload:

```sh
bash scripts/lin-kv.sh
```

Use this to check that the node works with Maelstrom before testing replication.

### Three nodes with network partitions

```sh
bash scripts/lin-kv.sh --node-count 3 --rate 30 --nemesis partition
```

Maelstrom sends client requests while partitioning the network. Its checker tests whether the resulting history is linearizable.

To observe elections through partitions without sending client requests, use `--rate 0` instead:

```sh
bash scripts/lin-kv.sh --node-count 3 --rate 0 --nemesis partition
```

Inspect the node logs for leader changes. With `--rate 0`, Maelstrom sends no client operations.

### CI workload (3 nodes)

The full workload from Maelstrom's Raft chapter runs 10 tests of 60 seconds each. A run on 3 nodes takes about 11 minutes:

```sh
bash scripts/lin-kv.sh --node-count 3 --concurrency 4n --rate 30 --time-limit 60 --nemesis partition --nemesis-interval 10 --test-count 10
```

### Full workload (5 nodes)

Repeat the same workload on 5 nodes. CI only runs the three-node version, so this is a manual check:

```sh
bash scripts/lin-kv.sh --node-count 5 --concurrency 4n --rate 30 --time-limit 60 --nemesis partition --nemesis-interval 10 --test-count 10
```

### Reads through a read index

By default a `read` goes through the log, like a write. With the node's `--read-index` argument, a read goes through a read index instead ([9. Faster reads](protocols/9-faster-reads.md)). Maelstrom passes whatever follows `--` on its command line to each node, so add it at the end of any command above:

```sh
bash scripts/lin-kv.sh --node-count 3 --concurrency 4n --rate 30 --time-limit 60 --nemesis partition --nemesis-interval 10 --test-count 10 -- --read-index
```

Each run records which path it used. The store's `jepsen.log` has the line `launching <node> ["--read-index"]`, with no arguments for reads through the log, and each node's log starts with `Reads go through a read index` or `Reads go through the log`:

```sh
grep -h launching ~/.cache/raftkv-maelstrom/store/latest/jepsen.log | head -1
grep -h "Reads go through" ~/.cache/raftkv-maelstrom/store/latest/node-logs/*.log
```

The node stops, before `init_ok`, on any other argument that starts with `--` and on a second folder, so a misspelled flag can't pass for the folder and leave a run on the wrong path. CI runs the three-node workload with each path.

Both workloads must exit with code `0`. Under Maelstrom, a snapshot is taken when the log has more than 100 entries and something new has been applied since the last snapshot. Check the logs to see if the workloads exercised snapshot creation and installation.

### Running without the script

To invoke Maelstrom directly, build the binary on Linux and give Maelstrom its path:

```sh
cargo build -p node
~/maelstrom/maelstrom test -w lin-kv --bin target/debug/node --node-count 1 --time-limit 10 --rate 10 --concurrency 2n
```

This writes the run under `store/` in the current directory, which Git ignores.

## Reading Maelstrom's results

### Verdict and exit codes

The runner prints the verdict, failed and unknown operations by kind and error, partitions, node logs, and the location of the run.

A valid run ends with `:valid? true` and `Everything looks good!`.

| Exit code | Meaning |
|---|---|
| `0` | Valid |
| `1` | Invalid |
| `2` | Unknown (the checker could not establish a verdict) |
| `3` | The run could not happen (for example, missing Java or Maelstrom, a failed build, or another run already in progress) |

With `--test-count N`, the exit code reports the tests as a whole, but the script's detailed report covers the last test run.

### Expected client errors

A valid run does not mean every request succeeded. Some operations fail by design:

| Error | When it occurs |
|---|---|
| `11` | The node knows no leader, or a different entry replaced a client's uncommitted entry. With a read index, also a read whose leader changed, or that was waiting when the node stopped: a read changes nothing, so the error is definite. |
| `13` | The outcome is unknown, for example when a forwarded request crosses a change of term or a snapshot covers a pending request. |
| `20` | The requested key does not exist. |
| `22` | A `cas` request's expected value does not match the stored value. |

Maelstrom records `13` as `:info` for a `write` or `cas` and as `:fail` for a `read`, since it treats reads as idempotent. See [6. Client request](protocols/6-client-request.md#error-codes) for the error semantics.

### Run files and logs

The runner keeps each run in a separate directory under:

```text
~/.cache/raftkv-maelstrom/store/
```

`latest` points to the last run. Open that directory in Linux or WSL to inspect the results, node logs and graphs:

```sh
cd ~/.cache/raftkv-maelstrom/store/latest
ls
```

The following checks use the node logs. The linearizability verdict alone does not check these properties.

**Election safety:** look for more than one leader in the same term. There should be no output.

```sh
grep -h '^Leader in term' node-logs/*.log | cut -d' ' -f4 | tr -d , | sort -n | uniq -d
```

**Unexpected exits:** look for the following errors. There should be no output.

```sh
grep -H -E "panicked|save failed|isn't Raft's|send failed" node-logs/*.log
```

**Final role, term and index of each node:** a follower's last log index can fall when conflicting entries are cut back.

```sh
for f in node-logs/*.log; do echo "$f: $(grep ' in term ' "$f" | tail -1)"; done
```

**Snapshots:** count snapshots taken or installed by each node.

```sh
grep -c -E "took a snapshot|installed a snapshot" node-logs/*.log
```

A valid run can finish without installing a snapshot. Check for installations in the logs if you want to test that path. The simulation checks that snapshot installation occurs under faults.

Maelstrom gives the node no data-directory argument, so each node creates a `raftkv-<id>-<seed>` directory in `/tmp`. The runner deletes old `raftkv-*` directories before each run.

### If a run cannot start

- Check that Java and Maelstrom are installed in the Linux environment in which the script runs. If Maelstrom is elsewhere, check `MAELSTROM`.
- Check that Cargo is available in that environment and that `cargo build -p node` succeeds.
- If the runner reports another run in progress, let that run finish before retrying.
- For missing formatting or linting components, run `rustup component add rustfmt clippy`.

## What the tests cover

The simulation checks Raft's safety properties after every step and includes crashes, restarts and pauses. Maelstrom runs the real binary under network partitions and checks the clients' history for linearizability. For example, it can detect a stale read or a definite error for a request that later commits, even if the Raft invariants hold.

### Crate tests

Each crate has one integration test binary (`tests/it/main.rs`), with one module per topic. Unit tests (`#[cfg(test)] mod tests`) cover cases that cannot be reached through the public API, such as a node loop that has stopped.

**Raft core (`raft/tests/it/`):**

- Election and log replication.
- Commitment, including Figure 8 of the Raft paper replayed step by step.
- Snapshots, including rules 6 and 7 of Figure 13.
- Reads through a read index, step by step: a read waits for a round sent after it and for the no-op, a refusal of the leader's term confirms a round, a refusal of a term the follower has passed echoes round 0, a single node answers at once, and a follower asks its leader and answers once its commit index reaches the leader's index.
- The seeded cluster simulation.

The integration tests replay known scenarios step by step. The simulation exercises combinations of faults.

**Node (`node/tests/it/`):**

- Maelstrom messages and the key-value map, including the applicable cases in the [client request exits table](protocols/6-client-request.md).
- Startup, with one test per row of the [node startup exits table](protocols/1-node-startup.md).
- Log replay: each payload kind, replacing entries from a given index, and dropping a damaged last record.
- Snapshot files: replaying the remaining log, handling a log from before the snapshot according to Figure 13's rules 6 and 7, rejecting damaged snapshots or gaps after them, and rebuilding the map on restart.
- Snapshot handling: acknowledging and loading an installed snapshot, returning `13` to covered clients and waiting forwards, and not taking a snapshot of an uncommitted tail until something commits.
- Reads: with `--read-index`, a single node answers reads without logging them, a leader of three answers once a peer echoes a later round, a follower sends `read_index` to its leader and answers from its own map, and a read with no leader, a changed term or a closed stdin gets `11`. Without it, a read is in the log. The [startup exits](protocols/1-node-startup.md) for an unknown argument and a second folder, and the switch and folder in either order.

**Disk failures:** tests set `FAILPOINTS` on the running binary to make an append, sync or rename fail. With the `failpoints` feature enabled, they check that the node exits without sending the vote or acknowledgement that depends on the failed save (including acknowledgements of installed snapshots).

### The simulation

The simulation runs a cluster of Raft cores in one process without external dependencies. It uses a seed to generate and replay the following faults:

- Network partitions, healing, and lost, duplicated or delayed messages.
- Pauses and resumes, including deliberate pauses of the leader.
- Crashes and restarts that retain only synced state.

Leaders receive unique commands while faults are active, so their logs can diverge partway through a term. Clients also read at random nodes that run, through a read index. Once faults stop, the cluster must elect a stable leader and commit a workload on every node, and a read at each node must be answered.

Each node's simulated state machine is the list of commands it has applied. It takes a snapshot when its log has more than 10 entries and something new has been applied since the last snapshot. Restarts load the saved snapshot and log.

**Checks after every step:**

| Property | What is checked |
|---|---|
| Election safety | At most one leader per term. |
| Log matching | Logs that share an entry agree on everything before it that both still hold. |
| Leader append-only | Leaders only append to their logs. |
| Commitment | Committed entries stay unchanged. All nodes agree on the entry applied at a given index. |
| Persistence | Saved state matches the requested saves. Terms and votes survive restarts. |
| Forwarding | A proposal is forwarded if and only if the node follows a known leader. A command commits at only one index. |
| Snapshots | A taken or installed snapshot matches the commands committed through its index and the term of its last entry. Later commits continue from the node's previous commit index or the installed snapshot's index. |
| Reads | A read is answered or refused once, by the node it was sent to. Each read records the highest index committed on any node when it begins, and the node must have committed at least that far when it answers: a read returns the last write committed before it began, or a later one, from a leader or a follower, with pauses and partitions. A node that restarts forgets its reads. |

**Checks across a seed sweep:** the sweep must exercise each of these at least once:

- A forwarded entry committed
- Commits under faults
- Multiple elections
- A log cut back partway through a term
- A snapshot taken and a snapshot installed during faults
- Restarts, including one from a snapshot
- A read answered by a leader and one answered by a follower during faults, and a read refused

**Once faults stop:** exactly one leader remains, all nodes converge to the same state, and a read started at each node is answered, none refused. The reads of the faults may wait for good, since a lost reply leaves a follower's read waiting until its term changes.

**Whether the read check can fail**, checked on 2026-11-28 and again on 2026-12-02 (output kept in the private notes, `notes/sources/runs/2026-12-02-read-check-teeth.md`) by breaking the code and reverting it: with the majority test of `release_ready_reads` switched off, the sweep fails on seed 0 with 3 nodes ("n2 answered read 73 at commit index 152, after 160 was committed before it began"), and with the round-0 rule of a refusal from a passed term reverted, on seed 61 with 3 nodes.

## Continuous integration

GitHub Actions runs the formatting, Clippy and full Rust test commands from [Running the tests](#running-the-tests) on Ubuntu, and the Rust tests on Windows. It also runs the [three-node Maelstrom workload](#ci-workload-3-nodes), twice in parallel: with reads through the log and [through a read index](#reads-through-a-read-index).

CI does not run the full five-node workload or inspect node logs. You can use the log commands above or the `raft-maelstrom` skill to inspect a run. The skill runs one test per call, even with `--test-count N`.

Each development step also has its own acceptance tests, listed in [DEVELOPMENT.md](DEVELOPMENT.md#build-order).

## Comparing read latencies

Run the [full workload](#ci-workload-3-nodes) once without and once with [`-- --read-index`](#reads-through-a-read-index). In the two stores I looked at (kept in the private notes), Maelstrom's `latency-raw.png` plots every operation as a point, with its own series for reads (`read ok`, `read fail`) but in colours close to the writes' and the cas', and `latency-quantiles.png` has two points per test, for every kind of operation together. To pool the reads of several stores, `notes/tools/read-latency.sh` (kept in the private notes) pairs each read's `:invoke` and `:ok` in `history.edn` and prints the median and the percentiles. The results of L7 are in [DESIGN.md](DESIGN.md#reads).
