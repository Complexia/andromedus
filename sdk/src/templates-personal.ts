import type { Template } from "./templates.js";

const testHeader = `import { test } from "node:test";
import assert from "node:assert/strict";
import { testApp } from "andromedus/test";
`;

const files: Template = {
  id: "files",
  title: "Private files",
  description: "Upload files with a scoped permit. Only their owner can issue a short-lived download link.",
  access: "private",
  instructions: [
    "Signed links give anyone holding them access until expiry. Never log or persist them.",
    "Files are limited to 1 MiB. Add cleanup for abandoned uploads before scaling.",
  ],
  schema: `  files: defineTable({
    scopeId: v.string(),
    storageId: v.string(),
    name: v.string(),
    bytes: v.number(),
  }).index("by_owner", ["scopeId"]).index("by_file", ["storageId"]),`,
  backend: `import { requireAccess, requireRow } from "andromedus/access";
import { v } from "andromedus/values";
import { mutation, query } from "./_generated/server";

export const list = query({
  args: {},
  handler: async ctx => {
    const { scopeId } = requireAccess(ctx, "private");
    return ctx.db.query("files").withIndex("by_owner", q => q.eq("scopeId", scopeId))
      .order("desc", "_creationTime").collect();
  },
});

export const begin = mutation({
  args: { name: v.string() },
  handler: async (ctx, { name }) => {
    const { scopeId } = requireAccess(ctx, "private");
    if (!name.trim() || name.length > 180) throw new Error("Choose a shorter file name.");
    const { uploadUrl } = await ctx.storage.generateUploadUrl({
      access: "private", maxBytes: 1048576, expiresInSeconds: 120,
      contentType: "application/octet-stream", metadata: { scopeId, name, filename: name },
    });
    return uploadUrl;
  },
});

export const finish = mutation({
  args: { storageId: v.string() },
  handler: async (ctx, { storageId }) => {
    const { scopeId } = requireAccess(ctx, "private");
    const file = await ctx.storage.getMetadata(storageId);
    // Ownership comes from signed upload metadata, never from the submitted ID.
    if (!file || file.access !== "private" || file.metadata?.scopeId !== scopeId ||
        typeof file.metadata.name !== "string") throw new Error("File unavailable.");
    const [existing] = await ctx.db.query("files").withIndex("by_file", q => q.eq("storageId", storageId)).collect();
    if (existing) return requireRow(scopeId, existing)._id;
    return ctx.db.insert("files", { scopeId, storageId, name: file.metadata.name, bytes: file.sizeBytes });
  },
});

export const download = mutation({
  args: { id: v.id("files") },
  handler: async (ctx, { id }) => {
    const { scopeId } = requireAccess(ctx, "private");
    const file = requireRow(scopeId, await ctx.db.get("files", id));
    const url = await ctx.storage.getUrl(file.storageId, { expiresInSeconds: 60 });
    if (!url) throw new Error("File unavailable.");
    return url;
  },
});
`,
  board: `function Board() {
  const { data, error, liveStatus } = useLiveQuery(api.workspace.list, {});
  const begin = useLiveMutation(api.workspace.begin);
  const finish = useLiveMutation(api.workspace.finish);
  const download = useLiveMutation(api.workspace.download);
  const [busy, setBusy] = useState(false);
  const [failure, setFailure] = useState("");
  async function run(work) {
    setBusy(true);
    setFailure("");
    try { await work(); }
    catch (err) { setFailure(err.message); }
    finally { setBusy(false); }
  }
  async function upload(file) {
    if (file.size > 1048576) throw new Error("Choose a file up to 1 MiB.");
    const url = await begin({ name: file.name });
    const res = await fetch(url, { method: "POST", body: file, headers: { "Content-Type": "application/octet-stream" } });
    if (!res.ok) throw new Error("Upload failed. Choose the file again.");
    const { storageId } = await res.json();
    await finish({ storageId });
  }
  async function save(file) {
    const url = await download({ id: file._id });
    const res = await fetch(url);
    if (!res.ok) throw new Error("Download failed.");
    const link = document.createElement("a");
    link.href = URL.createObjectURL(new Blob([await res.arrayBuffer()], { type: "application/octet-stream" }));
    link.download = file.name;
    link.click();
    setTimeout(() => URL.revokeObjectURL(link.href), 10000);
  }
  return <>
    <header>ANDROMEDUS / STORAGE<small>{liveStatus}</small></header>
    <h1>My files</h1>
    <p>Choose a file up to 1 MiB. Only you can request download links.</p>
    <input type="file" aria-label="Upload file" disabled={busy} onChange={event => {
      const file = event.target.files[0];
      event.target.value = "";
      if (file) run(() => upload(file));
    }} />
    {busy && <p role="status">Transferring file…</p>}
    {(error || failure) && <p role="alert">{failure || error.message}</p>}
    {data?.map(file => <article key={file._id}>
      <span>{file.name}<small>{file.bytes} bytes</small></span>
      <button disabled={busy} onClick={() => run(() => save(file))}>Download</button>
    </article>)}
  </>;
}`,
  stylesheet: `input[type=file]{width:100%;margin-bottom:20px}article{display:flex;align-items:center;justify-content:space-between;gap:20px;border-bottom:1px solid #d3ded6;padding:14px 0;overflow-wrap:anywhere}article small{display:block;color:#54635e}`,
  test: testHeader + `
test("signed binary upload and owner-only download", async () => {
  const app = await testApp();
  try {
    const alice = await app.asUser("alice");
    const bob = await app.asUser("bob");
    const name = "hello.txt";
    await assert.rejects(app.anonymous().mutation("workspace:begin", { name }));
    const url = await alice.mutation("workspace:begin", { name });
    const response = await fetch(url, {
      method: "POST", body: "hello", headers: { "Content-Type": "application/octet-stream" },
    });
    assert.equal(response.ok, true);
    const { storageId } = await response.json();
    await assert.rejects(bob.mutation("workspace:finish", { storageId }));
    const id = await alice.mutation("workspace:finish", { storageId });
    assert.equal(await alice.mutation("workspace:finish", { storageId }), id);
    assert.deepEqual(await bob.query("workspace:list", {}), []);
    await assert.rejects(bob.mutation("workspace:download", { id }), { code: "forbidden" });
    const download = await alice.mutation("workspace:download", { id });
    const unsigned = new URL(download);
    unsigned.search = "";
    assert.equal((await fetch(unsigned)).ok, false);
    assert.equal(await (await fetch(download)).text(), "hello");
  } finally { await app.close(); }
});
`,
};

const expo = `import React, { useEffect, useState } from "react";
import { AppState, Button, FlatList, Text, TextInput, View } from "react-native";
import { createReactNativeLiveClient } from "andromedus/react-native";
import { makeFunctionReference } from "andromedus/functions";

const list = makeFunctionReference("workspace:list");
const send = makeFunctionReference("workspace:send");

// iOS Simulator shares this Mac's loopback interface. Keep the development
// server private. Supply the port printed by andromedus start if it changes.
async function fixture() {
  const origin = process.env.EXPO_PUBLIC_DEV_ORIGIN || "http://127.0.0.1:5173";
  if (!__DEV__ || !/^http:\\/\\/127\\.0\\.0\\.1:\\d+$/.test(origin)) throw new Error("Local simulator only.");
  const res = await fetch(origin + "/__andromedus/identity/alice", {
    method: "POST", headers: { Origin: origin, "X-Andromedus-Fixture": "1" },
  });
  if (!res.ok) throw new Error("Start the web app and check EXPO_PUBLIC_DEV_ORIGIN.");
  return res.json();
}

// Use a stable connection object. Remount with key={user.id} on account change.
export function Inbox({ connection }) {
  const [client, setClient] = useState(null);
  const [notes, setNotes] = useState([]);
  const [text, setText] = useState("");
  const [error, setError] = useState("");
  const [busy, setBusy] = useState(false);
  useEffect(() => {
    const live = createReactNativeLiveClient({ ...connection, appState: AppState });
    setClient(live);
    const stop = live.watchQuery(list, {}, setNotes, err => setError(err.message));
    return () => { stop(); live.dispose(); };
  }, [connection]);
  async function add() {
    setError("");
    setBusy(true);
    try { await client.mutation(send, { text: text.trim() }); setText(""); }
    catch (err) { setError(err.message); }
    finally { setBusy(false); }
  }
  return <View style={{ flex: 1, padding: 24, paddingTop: 72 }}>
    <Text style={{ fontSize: 32, fontWeight: "600" }}>My inbox</Text>
    <TextInput accessibilityLabel="Note" placeholder="A note to myself" maxLength={280}
      value={text} onChangeText={setText} editable={!busy} style={{ paddingVertical: 20 }} />
    <Button title="Send" onPress={add} disabled={!client || !text.trim() || busy} />
    {!!error && <Text accessibilityRole="alert">{error}</Text>}
    <FlatList data={notes} keyExtractor={item => item._id}
      renderItem={({ item }) => <Text style={{ paddingVertical: 16 }}>{item.text}</Text>} />
  </View>;
}

export default function App() {
  const [connection, setConnection] = useState(null);
  const [status, setStatus] = useState("Connecting…");
  useEffect(() => {
    if (!__DEV__) { setStatus("Connect your signed-in account to Inbox."); return; }
    fixture().then(({ url, project, publishableKey }) => setConnection({
      url, project, publishableKey, getToken: async () => (await fixture()).token,
    })).catch(err => setStatus(err.message));
  }, []);
  return connection ? <Inbox connection={connection} /> : <Text style={{ margin: 72 }}>{status}</Text>;
}
`;

const mobile: Template = {
  id: "mobile",
  title: "Mobile inbox",
  description: "Sync a private inbox between a browser and an Expo client through one live query.",
  access: "private",
  instructions: [
    "Run bun run dev. In a separate blank Expo project install andromedus and copy ExpoApp.js over App.js.",
    "Run bunx expo start --ios with iOS Simulator. The default connection uses Alice on loopback.",
    "If Vite chooses another port, set EXPO_PUBLIC_DEV_ORIGIN to the printed frontend URL before starting Expo.",
    "Send a note. Check that the browser at ?as=alice receives it and ?as=bob does not.",
    "For real devices and release builds, render the exported Inbox with a stable connection containing",
    "url, project, publishableKey and getToken from your app session. Remount on sign-out or user change.",
    "Use HTTPS. Never bundle a signing secret, a server key or an end user token in an app.",
  ],
  extraFiles: { "ExpoApp.js": expo },
  schema: `  notes: defineTable({
    scopeId: v.string(),
    text: v.string(),
  }).index("by_owner", ["scopeId"]),`,
  backend: `import { requireAccess } from "andromedus/access";
import { v } from "andromedus/values";
import { mutation, query } from "./_generated/server";

export const list = query({
  args: {},
  handler: async ctx => {
    const { scopeId } = requireAccess(ctx, "private");
    return ctx.db.query("notes").withIndex("by_owner", q => q.eq("scopeId", scopeId))
      .order("desc", "_creationTime").collect();
  },
});

export const send = mutation({
  args: { text: v.string() },
  handler: async (ctx, { text }) => {
    const { scopeId } = requireAccess(ctx, "private");
    if (!text.trim() || text.length > 280) throw new Error("Write a note with 1 to 280 characters.");
    return ctx.db.insert("notes", { scopeId, text: text.trim() });
  },
});
`,
  board: `function Board() {
  const { data, error, liveStatus } = useLiveQuery(api.workspace.list, {});
  const send = useLiveMutation(api.workspace.send);
  const [text, setText] = useState("");
  const [failure, setFailure] = useState("");
  const [busy, setBusy] = useState(false);
  async function add(event) {
    event.preventDefault();
    if (!text.trim() || busy) return;
    setFailure("");
    setBusy(true);
    try { await send({ text: text.trim() }); setText(""); }
    catch (err) { setFailure(err.message); }
    finally { setBusy(false); }
  }
  return <>
    <header>ANDROMEDUS / MOBILE<small>{liveStatus}</small></header>
    <h1>My inbox</h1>
    <p>Send yourself a note. Your inbox syncs across devices.</p>
    <form onSubmit={add}>
      <input aria-label="Note" placeholder="A note to myself" maxLength={280} disabled={busy}
        value={text} onChange={event => setText(event.target.value)} />
      <button disabled={!text.trim() || busy}>Send</button>
    </form>
    {(error || failure) && <p role="alert">{failure || error.message}</p>}
    {data?.map(note => <article key={note._id}>{note.text}</article>)}
  </>;
}`,
  stylesheet: "article{padding:14px 0;border-bottom:1px solid #d3ded6;overflow-wrap:anywhere}",
  test: testHeader + `
test("only a second session for the same user can read my notes", async () => {
  const app = await testApp();
  try {
    const web = await app.asUser("alice");
    const phone = await app.asUser("alice");
    const other = await app.asUser("bob");
    await assert.rejects(app.anonymous().mutation("workspace:send", { text: "no" }));
    await assert.rejects(web.mutation("workspace:send", { text: "   " }));
    await phone.mutation("workspace:send", { text: "from my phone" });
    assert.equal((await web.query("workspace:list", {}))[0].text, "from my phone");
    assert.deepEqual(await other.query("workspace:list", {}), []);
  } finally { await app.close(); }
});
`,
};

export const personal: Template[] = [files, mobile];
