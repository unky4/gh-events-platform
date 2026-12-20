# Learner Guide — how to run this project

## Setup (once)

1. `git init`, create a **private** GitHub repo, push this scaffold as the first commit.
2. Don't open `docs/teacher/` until you've finished the module it covers.

## Each session

- **Discussion phases** (Discuss, Propose, Challenge, Decide): use a chat or the coding agent in
  "talk, don't code" mode. Start with:
  > Read AGENTS.md and LEARNING_LOG.md, then continue from where we left off.

  If you use a chat that can't see the repo, paste `AGENTS.md`, `LEARNING_LOG.md`, the
  relevant module from `docs/curriculum.md` and `docs/teacher/teacher-notes.md`.

- **Build phase**: use the coding agent inside the repo. It reads `CLAUDE.md` / `AGENTS.md` automatically.
- **End every session** by asking the AI to update `LEARNING_LOG.md`, then commit.

## Git workflow

- One branch per module: `module-01-ingestion`.
- Small commits as you go (Conventional Commits: `feat(ingest): ...`, `docs(adr): ...`, `test(silver): ...`).
- The ADR is committed **before** the code it describes, so the history shows decision → implementation.
- Open a PR into `main` when the module is done; write a short description; merge it yourself.
- Tag finished modules: `git tag module-01-done`.
- Flip the repo to public when it's presentable. The history comes with it.

## Useful commands for the AI

`just show me` · `reveal reference` · `quiz me` · `interview me` · `status` · `skip phase`
