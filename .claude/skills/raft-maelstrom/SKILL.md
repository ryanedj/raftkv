---
name: raft-maelstrom
description: Run Maelstrom's lin-kv test against raftkv's node from a bundled script under WSL, then explain the verdict, the partitions and the node logs against docs/DESIGN.md. Use it whenever the user asks to run Maelstrom or lin-kv, whether a build step passes its Maelstrom run, or whether the store stays linearizable on some number of nodes or under partitions, even without the word "Maelstrom" (for example "does it stay linearizable with two nodes?" or "run the chapter's single-node test"). Not for cargo test or the simulation, and not for reviewing code, which is raft-review.
argument-hint: "[maelstrom test options, e.g. --node-count 3 --time-limit 20 --nemesis partition; add -- --read-index for reads through a read index]"
context: fork
agent: general-purpose
background: false
allowed-tools:
  - Bash(bash "${CLAUDE_PROJECT_DIR}/scripts/lin-kv.sh")
  - Bash(bash "${CLAUDE_PROJECT_DIR}/scripts/lin-kv.sh" *)
---

# Run and explain a Maelstrom test of raftkv

You are running one Maelstrom `lin-kv` test of raftkv's node and explaining it to the user, who designs and builds raftkv to learn. Explain what happened. Don't edit any file or fix anything you find: your report goes back to the main session, where fixes are decided.

Request: $ARGUMENTS

## Run it

The request gives `maelstrom test` options, or says in words what to run. Turn it into options, keeping any given as they are. With no request, use no options: the script then runs the Raft chapter's single-node test (`--node-count 1 --time-limit 10 --rate 10 --concurrency 2n`). If the request gives no option but `--test-count`, add those four.

Each call runs one test, which takes its `--time-limit` plus about 12 s, as measured, so allow 20 s. If one test would take more than about 8 minutes (`--time-limit` above about 460), don't start it: say so and stop.

Run this with the Bash tool, with a timeout of 600000 ms, putting the options at the end:

```bash
bash "${CLAUDE_PROJECT_DIR}/scripts/lin-kv.sh"
```

With `--test-count N` and N above 1, run it N times instead, one call after the other, each with the other options and `--test-count 1`, and stop after the first test that isn't valid. Jepsen does the same with `--test-count`, so the verdict is the same.

Reads go through the log by default. The request may ask for reads through a read index (L7): then `-- --read-index` goes at the very end of the options, in every call, since Maelstrom hands whatever follows `--` to each node. State in the report which path ran, from the line `launching <node> ["--read-index"]` in the store's `jepsen.log` (no arguments for the log path) or from the first line of a node's log, `Reads go through a read index` or `Reads go through the log`.

## What you are reading

- The script builds the node under WSL, then runs `maelstrom test -w lin-kv` with the options. Maelstrom starts the nodes, sends each one `init`, then its clients send `read`, `write` and `cas` on a few keys, each client bound to one node. `--nemesis partition` cuts the network now and then.
- lin-kv checks each key on its own: each key's history must be linearizable, as if a single copy applied each operation at one instant between its request and its answer. In the history, each op is an `:invoke`, then `:ok` (it happened), `:fail` (it definitely didn't) or `:info` (unknown: a `write` or `cas` that timed out or got an indefinite error; a `read` ends `:fail` either way, since it changes nothing). Knossos, the checker, leaves `:fail` ops out, since they can't have changed the state.
- Keys: lin-kv gives each key two workers per node, so with `--concurrency 2n` every worker is on the same key. It moves to the next key once 20 distinct processes have used one, and a worker gets a new process only after an `:info`. So a run without timeouts uses only key 0. On each key, one worker per node reads, and the others write and cas values from 0 to 4, so most cas get `22`.
- The script's exit code is Maelstrom's (0 when every test is valid, 1 at the first invalid test, 2 at the first unknown one), or 3 when the run couldn't happen (no Java, no Maelstrom, a failed build, or another run in progress: the script allows one at a time, so wait for it, don't start a second). A non-zero code is a result to explain, not a failure of this skill.
- The script also prints the failed and unknown ops by kind and error, counted from `history.txt`, since `results.edn` only counts them.
- The node logs are each node's stderr. maelstrom-node's runtime logs every message it receives and sends (`Received`, `Sent`). The script prints only the other lines, and the first and last lines of each log.
- The store directory at the end holds the whole run: `results.edn`, `history.txt`, `jepsen.log`, `node-logs/`, and `independent/<key>/` for each key. Read them when the printed summary isn't enough.

## Before judging

Read in `docs/DESIGN.md`: "What it does", "Assumptions", "Client requests", and the build order in `docs/DEVELOPMENT.md`. Work out the current step from the Status line, and what that step's row expects. At L1 the node has no Raft yet, so one node passes and two nodes must fail, since each holds a map of its own. From L2 each node logs its role and term when they change, and from L3 its last index, as in `Leader in term 3, last index 7`. At L2 and L3, a 3-node run uses `--rate 0`, so no client runs and the verdict says little, what counts is that those lines show leaders, at most one per term, and new leaders after partitions. From L3 the last index should also rise on every node, as each leader's no-op reaches the others. A node prints that line only when its role or term changes, so a follower under a steady leader shows its index once, and a low number there doesn't mean replication failed. From L4 clients go through Raft, and these failures are expected: 11 "no leader known" from a node that has heard no leader (on one node only before its first election, 2 to 4 s in; on 3 and 5 nodes during elections and partitions), 22 for most cas, 20 for a read or cas of a key not yet written, 11 "another entry took its place" after a leader change for a request the node appended itself, 13 for a request a follower forwarded when its term changed, and `:info` for a write or cas that got 13 or whose answer took over 1 s, as during a leader change ("Time and randomness"). A follower forwards the requests it gets to its leader (DESIGN's "Client requests"), so most requests should now be answered by an applied entry, not refused: a run where most are still refused with 11 is worth reporting. From L6's snapshots, a node prints `took a snapshot through index N` when its log passes 100 entries and something new was applied, and `installed a snapshot through index N` when a leader's snapshot brought it up to date (a follower that fell behind a partition, as the leader's log no longer holds what it lacks): count both per node, a run of 60 s at the chapter's rate should show some of the first, and a 13 whose text says "a snapshot was loaded" is expected after an install. From L7, with the read index, a read is answered after a round with a majority, not by an entry: expect the same `11` for no leader, and also `11` ("no leader known, or it changed") for a read whose leader or term changed while it waited, and for none of them a `13`, since a read changes nothing. A follower's read waits for its leader's reply, so one lost to a partition ends as a client timeout (a failed read) or, once the follower's term changes, an `11`. A failure the step expects is the expected result, not a bug. The answers a node may give are in the exits table of `docs/protocols/6-client-request.md`.

## Report

Start with one line: whether the run went through (built, Maelstrom ran, a new store directory), or which step failed. If a step failed, quote its output, say what it points to, and stop there.

With several tests, give one line per test first: its verdict and its store directory. Then items 1 to 5 for the last test run: the one that wasn't valid, or the last one.

Then:

1. The options, and the verdict (valid, invalid or unknown, from `:valid?`), and whether it's what DESIGN expects at this step. For example:

   > 1. Options `--node-count 2 --time-limit 10 --rate 10 --concurrency 2n`. Invalid, as L1 expects: without Raft, each node holds a map of its own.
2. The counts: ops ok, failed and unknown, by kind, from `:stats`. Then each line of the script's breakdown by error, explained against the exits table and DESIGN. An error the table doesn't list goes under "Unexpected".
3. For each key that isn't linearizable: the ops that can't be ordered, with their processes and times, and why a single copy couldn't give them (for example, a write of 2, then a read of 4 with no write of 4 between).
4. The partitions, if any: when each started and healed, and which nodes it cut off.
5. The node logs: anything beside the runtime's lines, such as errors, panics or a node that exited.

End with "Unexpected:", then each thing in the run that differs from DESIGN or the step's row: what you saw, the section of DESIGN it disagrees with, and what it could mean, without a fix. Or "nothing".

Write plainly: short sentences, no bold, in the numbered items too. Say when you're not sure.
