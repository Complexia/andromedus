# Andromedus Studio

Studio is a read-only browser for a running local Andromedus backend. No account
or hosted project is required. You can inspect SQLite records, review function
failures and follow realtime subscriptions while developing an app.

## Open Studio

Start your installed starter in one terminal.

```sh
andromedus start
```

In another terminal, in the same project directory, run

```sh
andromedus studio
```

Open the **private link** printed in the second terminal. Keep both processes
running. Studio chooses a free port on 127.0.0.1. Pass `--port 4400` to choose
one. Use Ctrl+C to close Studio without stopping your app.

Backend-only projects can use `andromedus dev` in the first terminal. Studio
requires the default generated local `.env.local` block and
`.andromedus/local.json`. It ignores shell overrides and refuses hosted URLs.
If the backend restarts on another port, restart Studio too.

## Debug a change

1. Add a task through the app. In **Overview**, check the new call and its
   execution time. Select **Database** and open `tasks` to see the record,
   column definitions and indexes. Results are paginated in groups of 25.
2. Open a second browser tab with the app. **Realtime** shows connections and
   subscribed topics. Select a topic to see up to 100 presence sessions by
   connection alias. A subscriber appears here only if it publishes presence.
3. In **Functions**, check registered paths, visibility and argument names.
   Use **Activity** → **Show failures only** to locate a failed execution among
   the latest 100 calls. Compare the troubleshooting hint with your handler
   and validators. Check the development terminal for module load failures.
4. **Jobs** shows queue counts and scheduled work. **Storage** lists file
   metadata. These views show up to 50 scheduled jobs and 50 files.

Studio refreshes every five seconds while the tab is visible. Use **Pause**
to inspect a particular result and **Refresh** to fetch another snapshot.
Studio does not freeze writes in your app, so records can change between pages.

## Privacy

The link grants read access across **all** users and organizations in this
local project. It carries a temporary key in the URL fragment. Studio removes
the fragment from the address bar and retains the key in tab session storage.
The output of `andromedus studio --json` includes the same private link.
Keep it out of logs, screenshots, issue reports and agent messages.

Studio masks common credential fields and truncates long cell values. Other
app data, including personal information, can still appear in records and
topic names. Use synthetic data, keep the server on your machine and close it
when finished. Studio does not expose raw function arguments, error messages,
presence payloads or a SQL console.

For agent workflows, see the [MCP server guide](../sdk/MCP.md). Its inspection
tools return metadata and counts. Invoking local functions requires a separate
opt-in.
