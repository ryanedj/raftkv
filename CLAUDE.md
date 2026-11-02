# raftkv

A Raft key-value store. An experimental learning project, not a product: don't worry about backward compatibility. It implements Raft from the paper, with a replicated key-value store on top, checked by Maelstrom's `lin-kv` workload and by a seeded simulation of whole clusters.

## Working rules

- Never run `git commit` or `git push`. The user reviews and commits every change.
- The sources are inspiration only: never copy code or text from them, the reference Raft implementations included.

## Where things are

- `docs/DESIGN.md`: every decision, the non-goals and assumptions, the build order. The source of truth.
- `docs/protocols/`: one protocol per pair of files. The `.puml` sequence diagram is the reference; the `.md` pseudo code details it.
- `.claude/skills/`: the project's skills, created as the build goes.
