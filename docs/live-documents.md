# Live documents

A live document is a JSON object that every connected client shares. Edit it
like an ordinary object. Changes show at once, reach other clients in about
50 ms, are saved in the background and keep working offline.

Use one for state that changes often and that people look at together: a
player's save, a shared world, a whiteboard, a form several people fill in.
Use [functions and tables](../sdk/README.md#backend-as-code) for data you
query, and for rules a client must not be able to bypass.

```ts
import { createAndromedusClient } from "andromedus";

const client = createAndromedusClient({ url, project, publishableKey, getToken });
const save = client.doc<{ coins: number; pos: { x: number; y: number } }>(`user/${userId}`, { persist: true });

await save.ready;
save.change(d => { d.pos = { x: 4, y: 2 }; });
save.add("coins", 5);
save.subscribe(() => render(save.data));
```

In React, `useLiveDoc` from `andromedus/react` returns `data`, `status`,
`error`, `change`, `set` and `add`, and closes the document on unmount.

## Reading and changing

| | |
| --- | --- |
| `doc.data` | The document with your own changes already in it. Never modify it directly. |
| `doc.change(d => { ... })` | Edits a draft. Only fields that end up different are sent. |
| `doc.set(value)` | Makes the document equal to `value`, sending only the differences. |
| `doc.add(path, n)` | Adds to a number, so everyone's additions count. |
| `doc.saved()` | Resolves once every change so far is on the server's disk. |
| `doc.status` | `loading`, `live`, `offline`, `denied` or `closed`. |
| `doc.pending` | True while a change is not saved yet. |
| `doc.close()` | Sends what is left and disconnects. Call it once for every `client.doc()`. |

When two people change the same field, the change that reaches the server last
wins. Different fields never conflict. A list counts as one field, so keep
things people edit at the same time in an object with an id for each entry.

Call `change` as often as you like, for example on every frame. The client
sends at most one message every `flushMs` (250 by default, at least 50) and
combines everything in between.

## Offline and reloads

An open document keeps working without a connection and sends its changes when
the connection returns. With `persist: true` the document and any unsent
changes are also stored on the device, so they survive a reload. Pass
AsyncStorage instead of `true` in React Native. Persistence requires a token
with a user ID. Each account has its own cache and queue. Changing accounts
closes open documents. Open them again for the new user (`useLiveDoc` does
this automatically). Local storage is readable by code on the same origin,
so leave persistence off on shared devices with sensitive data.

Each change is applied exactly once, even if the connection drops while it is
being confirmed. Changes are written to disk about once a second. If the
server stops before that, clients send them again.

## Who can open a document

A document id is `space/name`. Access is refused unless one of these applies.

- `user/<id>` belongs to the signed-in user with that id. No setup needed.
- The user's token grants it. Your backend decides:

  ```ts
  const { token } = await live.tokens.create({
    user: { id: player.id },
    docs: ["world/lobby"],            // open and change
    docsRead: ["world/scoreboard"],   // open only
    docPrefixes: ["team-42/"],        // everything in a space
  });
  ```

- The project uses the `open` auth mode. Even then `user/...` stays private.

Anyone who can change a document can change all of it. Do not rely on one for
scores, purchases or anything else a player could gain from changing. Keep
those on the server.

## From your server

```ts
const live = createLiveServer({ url, project, secretKey });
await live.docs.get("world/lobby");                                  // { id, data, version } or null
await live.docs.change("world/lobby", [{ path: ["round"], add: 1 }]); // or { path, value }, { path, delete: true }
await live.docs.set("world/lobby", { round: 1 });
await live.docs.list("world", { limit: 100 });
await live.docs.delete("world/lobby");
```

Connected clients see these changes immediately.

## Cost and limits

All documents in a space are held together and written together, about once a
second while something changes. A normal journal write covers many players
and edits in one row. Snapshots and older retry receipts use additional rows.
Each document keeps recent client IDs inline and stores one receipt per
older client ID until you delete the document. You also pay for messages and
for the time the space is active. An open document that nobody changes costs next to nothing.

| | |
| --- | --- |
| Document size | 1 MiB of JSON, nested at most 32 levels |
| Connections to one space | 2,000, within your plan's connection limit |
| Messages from one connection | 40 a second |

The space is what scales. Give each world, room or match its own space
(`match-81/state`) when it is busy, or when you expect more than 2,000 people
in one. `user/...` documents are spread out for you.

## Self-hosting

Live documents need the `LIVE_DOCS` binding and the `v5` migration from
`runtime/wrangler.jsonc`. Without them the other features work as before.
Run `node scripts/smoke-docs.mjs` from `runtime/`, after building the SDK, to
test them in local workerd.
