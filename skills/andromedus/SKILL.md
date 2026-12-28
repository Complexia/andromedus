---
name: andromedus
description: Build, run and verify local Andromedus apps. Use for a reactive TypeScript backend with SQLite, React live queries and mutations, a no-account starter, or an explicitly requested Andromedus preview.
---

# Andromedus

## Start locally

Inspect the repository and its AGENTS.md first. Use a trusted directory. Check
for an existing andromedus.json, package scripts and backend before scaffolding.

- New full-stack app with Bun and Node 22.13+ available? Run
  `bunx andromedus@latest create taskboard --start --json` in its parent. Pick an
  unused lowercase name. Keep @latest so Bun skips older cached CLIs. The command installs dependencies and runs both
  servers in the foreground. Keep it alive. Read the first JSON line from stdout.
- Existing installed starter? Run `bunx andromedus start --json` inside it.
  Use `--frontend-port 5174 --port 8788` if the default ports are busy.
- Existing frontend? In a Bun project without a backend, run `bun add andromedus`,
  `bunx andromedus init --backend`, then `bunx andromedus dev`. Run the app's
  own frontend script separately. Avoid overwriting hosted configuration.
- If the project has the MCP server with `--allow-local`, use create_local
  with a name or start_local instead of launching a second process.
  Use inspect_local to verify it and stop_local when done.

No account, login, cloud project or payment details are required locally.
Wait for ready and accountRequired=false. Open the reported frontend URL.
Check the backend /healthz and the database engine. If the runtime falls
back to JSON, use Node 22.13+ or Bun for SQLite. If installation fails, fix
dependencies in the created directory and run start there.

## Change and test

Read the generated AGENTS.md. Edit app.jsx, andromedus/schema.ts and
andromedus/tasks.ts as needed. Keep generated files machine-owned. Use
validated queries for reads and mutations for transactional changes.
Check authorization in backend functions before handling private data.
The sample board is shared and has no local sign-in.

Run `bunx andromedus codegen --check` and `bun run build` in the starter.
Add a task in one tab, check it off in another and reload to verify persistence.
Report the working URL, checks and restart command. Ctrl+C stops both servers.

## Publishing is separate

Only publish on explicit request. `bun run preview` uploads a publicly editable
demo that expires after 72 hours if unclaimed. Use synthetic data. The owner
signs in to claim a hosted project. Never show tokens, server keys, claim links,
.env.local, .andromedus or raw diagnostic output in shared messages.

Read [agent setup](https://andromedus.dev/docs/agents) or the
[SDK reference](https://andromedus.dev/llms-full.txt) for details.
