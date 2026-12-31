# Andromedus MCP server

Start `andromedus mcp` in the project directory. Use a separate server process per project.
The server speaks [MCP 2025-11-25](https://modelcontextprotocol.io/specification/2025-11-25/basic/lifecycle)
over stdio. Send one UTF-8 JSON-RPC message per line. Start with `initialize` and
`notifications/initialized`, then use `tools/list`, `tools/call`, or `ping`.
Tool results contain JSON in the first text block. Tool errors set `isError`.
Cancellation is best effort. Check preview status before retrying an interrupted build.

```json
{
  "mcpServers": {
    "andromedus": { "command": "andromedus", "args": ["mcp"] }
  }
}
```

## Local apps

Use a trusted working directory. For Codex, set the following in config.toml
and set the server working directory to your project or its parent.

```toml
[mcp_servers.andromedus]
command = "bunx"
args = ["andromedus@0.21.10", "mcp", "--allow-local"]
```

For Claude Code or Cursor use the JSON configuration above with command
`bunx` and args `["andromedus@0.21.10", "mcp", "--allow-local"]`.
The flag permits installing dependencies, executing project code including Vite
plugins and writing local files. It grants no preview publishing tools.
Leave it off in untrusted projects. No account is required.

1. Call `create_local` with `{"name":"taskboard"}` to install and run a new
   project in a fresh subdirectory. Alternatively call `start_local` with
   `{}` inside an installed starter.
2. Call `inspect_local` with `{}`. When ready, open the returned frontend URL.
   The response also identifies the backend URL and database engine.
3. Call `stop_local` with `{}` to close the servers. Data stays on disk.
   Restart with `start_local`. Each session manages one project. Closing stdin
   also stops the servers. For a new session, select the created directory.

### Inspect a local app

With `--allow-local`, call `inspect_project` before starting to identify the framework,
package manager and existing database or auth libraries. The remaining inspection
tools need an app started by this MCP session. Pass `{}` unless noted.

| Tool | Result |
| --- | --- |
| `get_schema` | Schema version, columns, indexes and record counts |
| `list_functions` | Function paths, visibility, argument names and registered workers |
| `inspect_permissions` | Configured access, auth mode, public and internal entry points |
| `diagnose_local` | Module failures, dead letters and errors in the last 100 calls |
| `get_local_errors` | Latest 20 failures with execution IDs |
| `explain_failure` | Pass `{"id":"<execution ID>"}` to look up a recent failure and troubleshooting hint |
| `inspect_usage` | Local connections, topics, jobs, queues and workflows |

Public functions can still require an identity. Test permissions with multiple
users. For a private browser view of records, run `andromedus studio` in the app
directory yourself. Keep its private URL out of agent conversations.

### Exercise a trusted project

Start with `andromedus mcp --allow-local --allow-local-calls` to also enable
`run_query`, `run_mutation` and `verify_application`. These run project code with
your permissions. Mutations persist and application code may contact external
services. Use test data and stub integrations. Cancellation cannot undo writes.

For example, in a fresh protected starter call `run_mutation` with

```json
{"path":"tasks:create","identity":"alice","input":{"roomId":"demo","title":"Sample"}}
```

Then call `run_query` with

```json
{"path":"tasks:list","identity":"alice","input":{"roomId":"demo"}}
```

Repeat with `bob` to test isolation. `alice` and `alex` belong to alpha, `admin`
is an alpha administrator and `bob` belongs to beta. `guest` has a guest identity
and `anonymous` sends no user token. The server only invokes public queries and
mutations in this session's running app. The input object is limited to 16 KiB.
Responses include result type and array length, never record contents.

Call `verify_application` with `{}` to run the CLI verification checks in the
selected project. The result includes statuses and finding codes. Run
`andromedus verify` locally to see details. An explicitly skipped check has
not been verified.

## Read-only preview tools

Each branch must have a matching active local cloud preview record. These tools
do not accept production targets, credentials, arbitrary paths, SQL or shell commands.

| Tool | Required string arguments | Output |
| --- | --- | --- |
| `diagnose_preview` | `branch` | Release health, failure counts and trace IDs |
| `inspect_database` | `branch` | Schema version and per-table counts, up to 256 tables |
| `get_errors` | `branch` | Last 20 failed executions, without raw messages or arguments |
| `trace_request` | `branch`, `id` | Timings, table names and execution counters |
| `compare_previews` | `left`, `right` | Release IDs, shareable URLs, schema versions and row counts |

## Optional build tools

Pass `--allow-build` only for a trusted project. Publishing executes the project's local
build and backend modules with the user's permissions. The build uses a separate
process to keep the stdio channel clean. This is not an execution sandbox.
Treat published files and preview data as public. Do not include sensitive data.

| Tool | Required string arguments | Action |
| --- | --- | --- |
| `create_application` | `name` | Scaffold a Vite application in a new child directory |
| `create_preview` | `branch` | Build the current directory and publish or update a preview |
| `fork_application` | `source`, `destination` | Publish the current code with data from a source preview into a new preview |

After scaffolding, install dependencies in the new directory and start the server there
to work on that project. The server never switches directories automatically.

## Read production diagnostics

In a trusted checkout linked to an existing project, start
`andromedus mcp --allow-diagnostics`. This adds one read-only tool to the
default preview inspection tools. Call `diagnose_production` with `{}`. It
uses the linked project's OS grant. It accepts no URL, project, token or
filter. It cannot publish a release.

The result includes recent execution summaries from the default hub, a
project usage forecast when enough data exists, and any budget warning.
Use execution IDs to investigate failures in the console. Requests, raw
errors and user identifiers stay out of this report. A missing forecast
means there is insufficient data. Check billing for actual charges.
See [Production operations](https://andromedus.dev/docs/operations).

## Production tools

Enable `andromedus mcp --allow-production` only in the trusted app directory
when the owner wants the agent to manage a hosted release. This permission
includes `diagnose_production`, executing tests, builds and backend modules, publishing updates and
reverting a compatible release. Local execution and public preview tools have
separate flags. Production tools use the directory’s OS credential store and
ignore CI tokens. No tool accepts a deployment URL, project ID or credential.

1. Call `plan_launch` with `{}`. Review configured access and authentication.
2. For a new project call `request_owner_approval`. Give the owner the returned
   URL and code privately. Only the owner should sign in, review access and
   enter the code. Poll `get_launch_status` every three seconds until approved.
   For an existing project the owner can use the CLI’s `link <project-slug>`.
3. Only after a request to publish, call `deploy_application`. Check `ok`,
   `checks` and `pending`. Follow up with `verify_deployment`. Test real sign-in
   and account isolation separately.
4. Use `inspect_production`, `inspect_costs` and `list_releases` to review the
   project. For an explicitly requested compatible rollback call
   `rollback_release` with `{"release":"<active backend release UUID>"}`.
   All other tools take `{}`. Verify after a change or interruption.
