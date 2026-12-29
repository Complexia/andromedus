# Move one private checkpoint from a browser to a backend

In a fresh directory with the Andromedus CLI installed, copy schema.ts and
checkpoints.ts into andromedus/, then run `andromedus dev`. In an existing
project, merge the table definition without replacing your schema. Adapt the
level validator and payload to the actual save. Use app authentication or a
server-issued player JWT. Each identity has one slot. A guest and a newly
signed-in account may be distinct, so resolve ownership before importing.

Copy import.mjs to the client. No client SDK is needed. After the player
confirms which local save belongs to them, pause gameplay and account switching.

```js
const remote = checkpoints({ base, publishableKey, token });
const outcome = await importCheckpoint(localStorage, "campaign-v1", remote);
```

Keep the original key. On failure, reload both copies before trying again.
On review-existing or review-changes let the player compare copies. Never
blindly replay a stale write at the latest revision. On verified, test a reload
on a second device before moving reads to the server. For subsequent checkpoints
pass the last revision from load() to save(level, revision). A conflict is an
application result even on HTTP 200. A timeout may mean the write committed.

This example trusts personal level selection. Keep competitive results,
currencies and entitlements behind separate validated server operations.

## Independent alternatives

For a live document, call commitBatch from native.mjs with the connection
options above plus doc set to user/<authenticated ID>. Send one batch such as
`{t:"change", c:crypto.randomUUID(), n:1, ops:[{p:["level"],v:3}]}`.
Persist the batch before sending and reuse it on retry. This socket writes a
document independently of the SQL checkpoint example.

For binary snapshots, use files.mjs on the server. Check the player's access,
call upload(bytes), then publish the returned receipt in a private row only if
the slot revision still matches. Authorize restore against that row. Keep the
previous file until the new one is verified. Schedule cleanup of unreferenced
files after the retry window. Do not include this module in the game bundle.
