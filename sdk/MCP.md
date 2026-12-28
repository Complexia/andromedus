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
args = ["andromedus@0.11.0", "mcp", "--allow-local"]
```

For Claude Code or Cursor use the JSON configuration above with command
`bunx` and args `["andromedus@0.11.0", "mcp", "--allow-local"]`.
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

## Read-only tools

Each branch must have a matching active local cloud preview record. The server
does not accept production targets, credentials, arbitrary paths, SQL or shell commands.

| Tool | Required string arguments | Output |
| --- | --- | --- |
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
