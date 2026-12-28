# Access control and local tests

A new `andromedus create` app starts with a private task board. You can build,
test and switch between local users without an account. Hosted apps use managed
sign-in by default. Each signed-in person has an identity specific to that app.

```sh
bunx andromedus create inbox --start
```

Open the printed frontend URL in two tabs. Add a task as Alice. Click Bob in
one tab and check that the task disappears there. Return to Alice to see it
again. Use fictional data. Anyone who can reach your development server can
simulate these accounts.

## Choose an access model

| Create option | Who can read and write the generated tasks |
| --- | --- |
| `--access private` (default) | Each signed-in user sees only their own board. |
| `--access organization` | Members of the same organization share a board. |
| `--access admin` | All users with the admin role share one application-wide board. |
| `--access public` | Anyone, including a client with no session, can read and change the board. |

Protected modes require managed sign-in. Explicit `--auth guest` and
`--auth none` create public demos unless you request a conflicting protected
mode, which the CLI rejects. Use `--access public` only for intentionally shared
data. A guest-only, unclaimed preview cannot open a protected board. Enable
account sign-in on a claimed app before testing protected access online.

Existing apps and the backend-only `init --backend` demo keep their previous
behavior. The CLI generates checks in function code. Editing `andromedus.json`
does not rewrite those checks, protect new functions or migrate existing data.

### Local users

| URL suffix | Simulated identity |
| --- | --- |
| `?as=alice`, `?as=alex` | Different users in organization alpha |
| `?as=bob` | User in organization beta |
| `?as=admin` | Administrator in organization alpha |
| `?as=guest` | Anonymous guest with a signed session |
| `?as=anonymous` | No session |

Use `andromedus start` for these fixtures. It serves a loopback-only Vite plugin
that issues local tokens for known names. Changing users reloads the frontend,
clearing the current query cache. Production builds ignore this selector.
Keep the server on loopback and keep local keys and data out of version control.

## Protect reads and writes

Resolve the scope in every public handler. Here is how the private starter limits
an indexed query and checks a direct lookup before writing.

```ts
import { requireAccess, requireRow } from "andromedus/access";
import { v } from "andromedus/values";
import { mutation, query } from "./_generated/server";

export const list = query({
  args: { roomId: v.string() },
  handler: async (ctx, { roomId }) => {
    const { scopeId } = requireAccess(ctx, "private");
    return ctx.db.query("tasks")
      .withIndex("by_room", q => q.eq("scopeId", scopeId).eq("roomId", roomId))
      .collect();
  },
});

export const complete = mutation({
  args: { id: v.id("tasks") },
  handler: async (ctx, { id }) => {
    const { scopeId } = requireAccess(ctx, "private");
    requireRow(scopeId, await ctx.db.get("tasks", id));
    await ctx.db.patch("tasks", id, { done: true });
  },
});
```

Set `scopeId` and `createdBy` on insert from the verified scope and user ID.
Never accept an owner, role or organization supplied in request arguments.
Check the scope before exposing file links or returning a row by ID.
`requireRow` returns the row on success and gives the same error for missing
and out-of-scope rows. The helpers enforce access only where called.

### Organization membership and administrators

For small hosted teams, put a JSON map keyed by verified app user ID in the
server-only `APP_MEMBERSHIPS` setting. Replace the example IDs with real IDs
from your app. Give administrators the admin role only when they need access
across the application.

```json
{
  "member-id": { "organizationId": "alpha" },
  "operator-id": { "organizationId": "alpha", "roles": ["admin"] }
}
```

Load the JSON into a local secret variable and apply it to the intended
environment. For example, in development run
`bunx andromedus env set APP_MEMBERSHIPS --from-env TEAM_JSON --environment dev`.
Deploy the updated environment and retest both permitted and denied requests.

When set, this map overrides organization and role claims. Unknown members or
invalid JSON receive no access to the corresponding protected boards. Without
the setting, the helper reads `organizationId` and `roles` from the trusted
identity. Only let your server or identity provider assign these claims.
For frequently changing grants, look up membership in a table in the same
transaction as each operation.

## Test without a cloud account

Run `bun run test` in the starter with Node 22.13 or later installed.
The tests in `tests/` use `node --test`. The `andromedus/test` helper starts a
fresh in-memory SQLite backend on loopback with temporary credentials.

```js
import assert from "node:assert/strict";
import { test } from "node:test";
import { testApp } from "andromedus/test";

test("Bob cannot change Alice's task", async () => {
  const app = await testApp();
  try {
    const alice = await app.asUser("alice");
    const bob = await app.asUser("bob");
    const id = await alice.mutation("tasks:create", { title: "Pack", roomId: "demo" });
    assert.deepEqual(await bob.query("tasks:list", { roomId: "demo" }), []);
    await assert.rejects(bob.mutation("tasks:toggle", { id }), { code: "forbidden" });
  } finally {
    await app.close();
  }
});
```

- Use `app.anonymous()` for no token or `await app.asUser("guest", { isAnonymous: true })` for a guest.
- Pass `organizationId`, `roles` or `claims` as the second argument to `asUser`.
  Tests supply these explicitly. Browser fixture names have no special privileges here.
- Call `query`, `mutation`, `action` or `watch` with a generated function reference
  or a path like `tasks:list`. Call the unsubscribe function returned by `watch` when done.
- Use `app.server` for privileged fixture setup. Check permissions with the user clients.
- Run `await app.runDueWork(Date.now() + 60000)` to process a batch of jobs and
  webhook-backed queue messages due within a minute. Application time, token
  expiry and timers still follow the system clock.
- Supply `cwd`, `functionsDir`, `functionEnv` or a `fetch` fixture to `testApp`
  as needed. The emulator defaults to an empty function environment and blocks
  its own outbound fetches. Project modules execute with your process privileges.
  Run tests only in trusted projects.

The `files` template includes a signed upload and download test. The `mobile`
template includes an Expo entry point and checks that two sessions for one user
share notes while a different user sees an empty inbox. Follow each generated
project's `AGENTS.md` for setup and verification.
