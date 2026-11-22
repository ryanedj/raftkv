# raftkv

A Raft key-value store. An experimental learning project, not a product: don't worry about backward compatibility. It implements Raft from the paper, with a replicated key-value store on top, checked by Maelstrom's `lin-kv` workload and by a seeded simulation of whole clusters.

## Working rules

- Never run `git commit` or `git push`. The user reviews and commits every change.
- The sources are inspiration only: never copy code or text from them, the reference Raft implementations included.

## Commit messages

- [Conventional Commits 1.0.0](https://www.conventionalcommits.org/en/v1.0.0/): `type(scope): description`, with the types `feat`, `fix`, `test`, `docs`, `refactor`, `ci` and `chore`. The scope is a crate name (`raft`, `node`), left out when a change spans several. A `!` after the type or scope marks a breaking change.
- The description is lowercase and imperative, with no final period, and ends with the build step in parentheses when there is one: `feat: add leader election (L2)`.
- At most 3 lines: the description, a blank line, and one line of body summing up what changed, each within 72 characters. No trailers.

## Where things are

- `docs/DESIGN.md`: every decision, the non-goals and assumptions. The source of truth.
- `docs/TESTING.md`: how it's tested, and the checks only a person can run. `docs/DEVELOPMENT.md`: the build order, the skills, CI.
- `docs/protocols/`: one protocol per pair of files. The `.puml` sequence diagram is the reference; the `.md` pseudo code details it.
- `.claude/skills/`: the project's skills, created as the build goes.
