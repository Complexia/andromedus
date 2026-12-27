# Connect a read-only user directory

Use this interface when your application already has an account system.
JWT verification can authenticate an individual connection. The directory is
separately opt-in and lists accounts even when they have no active connection.

1. Mount the [example handler](../sdk/examples/external-directory.mjs) at
   `POST /users` relative to your connector endpoint. Restrict the incoming
   request body to 4 KiB at your application boundary and serve over HTTPS.
2. Provide a project-scoped, read-only provider listing function. The example
   includes profile adapters for Clerk, WorkOS, Auth0 and Supabase. Map only
   the approved fields and keep provider keys in your application.
3. Configure the same unique, randomly generated connector secret on the
   application server and in the project's connector settings. Grant Users
   explicitly. Keep the directory disabled for other projects and tenants.
4. In Users, search for a known account, paginate, and expand an account to
   check its external ID. Disconnecting the connector removes console access.
   Revoke its credential at the application too.

An example using a server-side Clerk client follows. Supply a client scoped
to this project. For shared providers apply your application's organization
restrictions before reading rows. Never trust a client-provided tenant ID.

```js
import { directoryHandler, directoryProfiles } from "./external-directory.mjs";

export const postUsers = directoryHandler({
  secret: process.env.CONNECTOR_SECRET,
  profile: directoryProfiles.clerk,
  async list({ query, cursor, limit }) {
    if (cursor && !/^\d{1,8}$/.test(cursor)) throw Error("Invalid offset");
    const offset = Number(cursor ?? 0);
    const { data, totalCount } = await clerk.users.getUserList({
      limit, offset, ...(query ? { query } : {}),
    });
    const next = offset + data.length;
    return { rows: data, nextCursor: data.length && next < totalCount ? String(next) : null };
  },
});
```

## Application-provided protocol

Accept a server-to-server JSON POST with a bearer credential. Verify it before
reading the body. Accept only `query` (up to 120 characters, default empty)
and `cursor` (opaque string up to 512 characters or null). Use parameterized
filters, a stable sort order and bounded page sizes. Disallow arbitrary
actions, field projections and raw provider filters. Audit access without
logging names, search strings, credentials, responses or cursor contents.

```json
{
  "users": [{
    "id": "person_42",
    "subject": "external_42",
    "provider": "Example",
    "name": "Alex",
    "email": "alex@example.org",
    "emailVerified": true,
    "disabled": false,
    "createdAt": "2026-01-01T12:00:00Z",
    "lastSeenAt": "2026-03-02T09:00:00Z",
    "connections": 1,
    "organizations": ["Example"]
  }],
  "nextCursor": null,
  "stats": { "registered": 1, "new7d": 0, "active7d": 1, "disabled": 0, "online": 1 }
}
```

Return up to 100 users with unique, nonempty application IDs. Other fields
are optional. Omit unknown values. Use ISO timestamps, strings up to 512
characters and up to 50 approved organization names per user. Return the
next page cursor or null. Optional statistics are nonnegative integer counts.
Define activity according to a documented application event. Supply online
and connection counts only when measured. A last sign-in alone cannot show
current presence. The console reveals email addresses on click, so omit or
redact them on the server when the owner should have limited access.
