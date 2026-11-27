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
| `11` | The node knows no leader, or a different entry replaced a client's uncommitted entry. |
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
- The seeded cluster simulation.

The integration tests replay known scenarios step by step. The simulation exercises combinations of faults.

**Node (`node/tests/it/`):**

- Maelstrom messages and the key-value map, including the applicable cases in the [client request exits table](protocols/6-client-request.md).
- Startup, with one test per row of the [node startup exits table](protocols/1-node-startup.md).
- Log replay: each payload kind, replacing entries from a given index, and dropping a damaged last record.
- Snapshot files: replaying the remaining log, handling a log from before the snapshot according to Figure 13's rules 6 and 7, rejecting damaged snapshots or gaps after them, and rebuilding the map on restart.
- Snapshot handling: acknowledging and loading an installed snapshot, returning `13` to covered clients and waiting forwards, and not taking a snapshot of an uncommitted tail until something commits.

**Disk failures:** tests set `FAILPOINTS` on the running binary to make an append, sync or rename fail. With the `failpoints` feature enabled, they check that the node exits without sending the vote or acknowledgement that depends on the failed save (including acknowledgements of installed snapshots).

### The simulation

The simulation runs a cluster of Raft cores in one process without external dependencies. It uses a seed to generate and replay the following faults:

- Network partitions, healing, and lost, duplicated or delayed messages.
- Pauses and resumes, including deliberate pauses of the leader.
- Crashes and restarts that retain only synced state.

Leaders receive unique commands while faults are active, so their logs can diverge partway through a term. Once faults stop, the cluster must elect a stable leader and commit a workload on every node.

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

**Checks across a seed sweep:** the sweep must exercise each of these at least once:

- A forwarded entry committed
- Commits under faults
- Multiple elections
- A log cut back partway through a term
- A snapshot taken and a snapshot installed during faults
- Restarts, including one from a snapshot

**Once faults stop:** exactly one leader remains and all nodes converge to the same state.

## Continuous integration

GitHub Actions runs the formatting, Clippy and full Rust test commands from [Running the tests](#running-the-tests) on Ubuntu, and the Rust tests on Windows. It also runs the [three-node Maelstrom workload](#ci-workload-3-nodes).

CI does not run the full five-node workload or inspect node logs. You can use the log commands above or the `raft-maelstrom` skill to inspect a run. The skill runs one test per call, even with `--test-count N`.

Each development step also has its own acceptance tests, listed in [DEVELOPMENT.md](DEVELOPMENT.md#build-order).

## Planned for L7: faster reads

The read-index path is not yet implemented. When L7 is complete:

- Add tests for [9. Faster reads](protocols/9-faster-reads.md) and a simulation check that a read returns the last write committed before the read began, or a later one, whether it starts on a leader or a follower. Include pauses in these tests.
- Run the full Maelstrom workloads with both read paths (reads through the log and reads using a read index).
- Compare their read latencies using Maelstrom's graphs, as described in [DESIGN.md](DESIGN.md).
