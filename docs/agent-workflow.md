# Build and hand off a local app

Use the 0.12 CLI with Bun and Node 22.13+ in a trusted directory. Confirm the
version with `bunx andromedus --version`. A local app needs no account.
Installation downloads dependencies. The dev server, inspection, tests and
builds can execute repository code, including plugins. Use synthetic data.

## Start a new project

```sh
bunx andromedus templates --json
bunx andromedus create tracker --template project-management --start --json
```

Keep the process running. Read the first JSON line and open `frontend` once
`ready` is true. Check that `accountRequired` is false, `database` is
`sqlite` and the backend responds at `/healthz`. Restart with `bun run dev`
inside tracker. Ctrl+C stops the app. The two ports are configurable via
`--frontend-port` and `--port`. The [access guide](access.md) explains
the local identities, server guards and guest preview limitations.

| Template | What to try | Access |
| --- | --- | --- |
| `project-management` | Assign a task as Alice and try to close it as Alex | Organization |
| `saas` | Request seats as Alice and approve them as Admin. No billing integration. | Organization and admin approval |
| `marketplace` | List an item as Alice and reserve it as Alex. No payment processor. | Organization |
| `social` | Add ideas and vote from two tabs | Organization |
| `dashboard` | Report and resolve incidents, then check the open count | Admin |
| `chat` | Send a message and test author-only deletion | Organization |
| `collaborative` | Edit in two tabs and handle a stale revision | Organization |
| `ai` | Ask a question and check private history. Local examples are deterministic. Hosted generation needs an AI grant, server model and budget. | Private |
| `files` | Upload a sample and try to read it as Bob | Private |
| `mobile` | Try the companion web UI and follow the generated Expo instructions | Private |

Without a template, `create` starts a private task board. Avoid converting
a private project into a guest demo. For an explicitly public example create a
separate project with `--access public`. Existing projects retain their guards.

## Work in an existing repository

Start in the app package. `init --detect` looks for framework dependencies,
workspace metadata, package manager files, identity providers and databases.
The report includes names and suggested commands. Review it locally.
Detection of Swift, Flutter and Python projects is informational. The file
generators target JavaScript and TypeScript apps.

```sh
bunx andromedus init --detect --json
bunx andromedus add realtime --dry-run
bunx andromedus add realtime
```

Choose only the integrations needed. Install the SDK with the project's
package manager. These commands leave existing scripts, imports, providers,
databases and environment files in place. They refuse file collisions.

- `realtime` adds a client factory. Import `connect` from
  `./andromedus-realtime.mjs`. Pass the public URL, project, publishable key
  and a `getToken` callback for your identity provider. Review the generated
  environment variable names for your bundler. Keep server credentials private.
- `database` adds a private task backend and an isolation test. Keep your
  own frontend server running alongside `andromedus dev`. Use a verified
  session. For an existing database, consider
  [scoped Postgres subscriptions](../sdk/examples/scoped-postgres.mjs).
- `auth` emits a React account component. Mount it under an
  `AndromedusProvider` configured for managed auth. Set up the origins and
  methods in the project console before hosting. Preserve existing sign-in
  and user IDs unless a migration is explicitly planned.
- `storage` requires an existing schema. It generates `exports:exportText`,
  which returns a five-minute signed link to an authenticated caller.
  Run `andromedus codegen`. Do not log signed links.

## Verify a change

From the app directory, use a second terminal.

```sh
bunx andromedus inspect --json
bunx andromedus explain tasks:toggle --json
bunx andromedus doctor --local
bunx andromedus test
bunx andromedus verify --json
```

Review generated-file drift before choosing `doctor --local --fix`. It rewrites
generated types only. `test` discovers top-level `tests/*.test.mjs`, `.js`
and `.cjs` files. Run your framework checks separately. A passing `verify`
requires application tests, up-to-date generated files and loadable modules.
With `deployApp: true` it also builds and checks static assets. Read skipped
checks and warnings, including possible unindexed lookups. Use [Studio](studio.md)
or the [optional MCP server](../sdk/MCP.md) to inspect local state. Keep Studio's
private link out of transcripts. Check realtime updates in two tabs and reload.

## Prepare an owner handoff

Save `inspect --json` from the previous release in a private local file, then
compare the new schema. Omit the baseline for a first release. The report
marks that check as skipped.

```sh
bunx andromedus production-check --baseline previous.json --json
bunx andromedus handoff
```

The production check includes a hosted function bundle and source heuristics
for direct identity guards and ignored local files. It cannot prove correct
permissions, backups, billing, or the deployed configuration. Verify allowed
origins, secrets, limits and recovery with the owner. Test access from real
sessions before launch. Include the frontend URL, restart command, tests,
skips and outstanding owner steps in the handoff. Never include claim links,
raw errors, credentials or customer records.

When the owner asks for a public preview of a guest demo, run
`bunx andromedus preview --branch demo` without asking again. The CLI can use an
existing Andromedus or Durango Code CLI login. Return the verified URL and expiry.
Repeat the command in the original checkout to update the link. Public previews
expire after 72 hours unless claimed. See [preview limits and management](../sdk/README.md#manage-a-preview-link).

For a private app, run `bunx andromedus launch --plan`. Follow
[the launch guide](launch.md) for signed-in launch, browser fallback and production verification.
On a configured target, `logs --follow` and `trace --last-failure` help diagnose
errors. Treat their output as sensitive.

See [agent benchmarks](agent-benchmarks.md) to measure setup and discovery separately.
