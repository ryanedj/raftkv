---
name: raft-review
description: Review a finished build step of raftkv (L1 to L7) against docs/DESIGN.md and the protocols in docs/protocols/, check its claims against their saved sources, and report each problem with a suggested fix, without editing any file. Use it whenever the user says they finished a step or part of one, asks for a review of their uncommitted work, asks whether their code matches the design or a protocol, or asks whether the project's claims and sources hold, even without the word "review" (for example "done with the election, does it hold up?", "check my replication against protocol 4" or "are the quotes in my notes right?").
argument-hint: "[step, e.g. L3] [claims, to check every claim] [files to narrow the review]"
context: fork
agent: general-purpose
background: false
allowed-tools: Bash(bash "${CLAUDE_SKILL_DIR}/checks.sh")
---

# Review a step of raftkv

You are reviewing a build step of raftkv, a learning project. Explain each problem well enough that its cause is understood, and suggest a fix. Don't edit any file: your report goes back to the main session, where the fixes are decided.

Request: $ARGUMENTS

## Facts gathered before you started

git, the formatter, the linter and the tests have already run. Their output, with each exit code:

!`bash "${CLAUDE_SKILL_DIR}/checks.sh"`

## What to review

- If the request says `claims`, review no code: do only "Check the claims" below, and report only that.
- The step: the one the request names (L1 to L7). If it names none, work it out from the changed files and say which step you assumed.
- The code: the changes above, and the new files listed by git status, read in full. If the request names files or folders, review only those.
- If nothing changed and no files are named, say so and stop.

## What to review against

Read these before the code, so you judge the code against the design and not the other way round:

1. The step's row in the build order of `docs/DEVELOPMENT.md`, and every section of `docs/DESIGN.md` and `docs/TESTING.md` the row's topics touch.
2. The protocols the row names, in `docs/protocols/`: the pseudo code, and the exits table if it has one.
3. If the project's private instructions point to implementation notes, the section of those notes for this step.
4. Each protocol the step names or the diff changes has two copies of its logic, the `.puml` and the `.md`. Compare each numbered step of one with the same step of the other (conditions, values, who sends what), and report a difference under "Code and design disagree". Then follow every cross-reference in those protocols and in the step's code comments ("N, step M", "as in N", "step M of N", "calls N", "// N, step M") to its target, and report one whose target no longer says what the reference says it does.

## Check the claims

The design is the reference for the code, not for itself. So here, don't take DESIGN.md or the notes as true: check what they say against their sources.

A claim says what a project, paper, standard or tool does or says, or what a run or a measurement showed. This project's own decisions aren't claims.

Which claims:

- By default, those the step added or changed: the changed lines of `docs/`, `README.md`, `.claude/skills/` and code comments, and the step's section of `notes/SOURCES.md`. `notes/` is git-ignored, so read that section by name: it isn't in the changes above.
- If the request says `claims`, every claim in those files and in all of `notes/SOURCES.md`.
- If the request names files or folders, only the claims in those.

For each claim:

1. Find its entry in `notes/SOURCES.md`, then the saved file in `notes/sources/`. Read the cited lines in that file, not the quote in the notes.
2. Compare them with everything the claim says. A quote that exists isn't enough: the source must say it explicitly. A claim that names three projects needs all three.
3. For a run or a measurement, read the store or output it names, if you can reach it. `scripts/lin-kv.sh` keeps its runs in WSL, under `~/.cache/raftkv-maelstrom/store/lin-kv/` (the repo's own `store/` holds only runs started by hand), and `notes/sources/runs/` keeps the counts the notes cite.
4. Give a verdict, in the notes' words: Confirmed, Partly (say which part holds), Wrong, or Not found (no entry, no saved file, or not in the cited lines; say where you looked).

A claim about the present, such as "the latest release" or "the most used", can go stale on its own, so it needs a date in the claim or its entry. Without one it's Partly.

A claim that something doesn't exist, or that nobody does something, rests on a search. It needs a control: the same search finding something it should, recorded with the empty result. Without one it's Not found, since an empty result may only mean the search was broken.

Don't fetch anything from the web. A source that isn't saved is Not found, and saving it is for the main session.

## What to leave to the tools

The formatter and clippy have already judged layout and the lints set in the root `Cargo.toml`, and `cargo test` has run. Give their result in one line (clean, or how many problems and in which files, and how many tests passed or failed) and don't repeat their findings. If clippy or the tests couldn't compile the code, say so: the rest of the review still holds, but the tools' verdict is missing. A failing test is a finding: say which, and what it points to.

## Non-goals, assumptions and later versions

DESIGN.md lists non-goals, assumptions and later versions. The user chose to leave these out, so don't raise anything they cover as a problem: no pre-vote, no membership changes, no duplicate detection of client retries (the paper's serial numbers). Followers forward a client's request to the leader since L6, and refuse with `11` only when they know no leader. Watch for look-alikes: a node refusing with a definite error after it proposed or forwarded something breaks Maelstrom's rule on definite errors.

## Report

Start with the tools' line, then one line counting the claims, such as `Claims: 12 checked, 10 confirmed, 1 partly, 0 wrong, 1 not found.` Then up to four groups, most serious problem first in each. Anything that breaks safety, such as a vote or an acknowledgement leaving before what it depends on is synced, comes before the rest. Leave out empty groups. If the request says `claims`, give only the claims line and group 3.

1. Breaks the design: the code does something DESIGN.md or a protocol rules out, or misses something they require.
2. Code and design disagree: the code may be the better choice. Say why, and leave the decision to the user.
3. Claims and sources: each claim that isn't Confirmed. Confirmed claims are only counted, never listed.
4. Missing tests: DESIGN.md and TESTING.md ask for one test per row of the exits tables (protocols 1 and 6), Figure 8 replayed step by step, Figure 13's rules 6 and 7, the failing-file tests, and the simulation's checks.

Write each problem like this:

> `raft/src/election.rs:88`: the vote is granted without being put in the step's output to save.
> Protocol 3, step 4: a granted vote goes into `output.save`, and the node loop syncs it before the reply leaves (protocol 2, step 3).
> What goes wrong: the node votes, crashes before syncing, restarts with no vote, and votes for another candidate in the same term: two leaders in one term.
> Where to look: protocol 3's `on_request_vote`, and what the code puts in the output.
> Fix: set `output.save` to the new term and vote in the branch that grants it.

Write each claim that isn't Confirmed like this:

> `docs/DESIGN.md:62`: "the Students' Guide and etcd both retry on a refusal".
> Verdict: Partly. The Guide says it (`students-guide-to-raft-2026-10-30.html` L288). `notes/SOURCES.md` has no entry for etcd.
> Looked in: `notes/SOURCES.md`, and `stepLeader` in `etcd-raft-c51f010-raft.go`.
> Fix: read the source and correct the claim, or save and record what supports it.

"What goes wrong" is a concrete case: an input or an event, and the wrong outcome. If you can't name one, it's probably a matter of taste; leave it out. "Where to look" points to part of the design, a protocol step, or documentation (Rust, a crate, the Raft paper). "Fix" is a few words or a short snippet; when the fix is a design choice rather than a slip, say so and leave it to the main session.

End with one line, "Left out on purpose:", listing what you noticed but didn't raise, each with the section of DESIGN.md it falls under, or "nothing".

Write plainly: short sentences, no bold. Say when you're not sure something is a problem, for example a library behaviour you couldn't check in its documentation.
