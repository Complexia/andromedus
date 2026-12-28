import type { Template } from "./templates.js";

const imports = `import { requireAccess } from "andromedus/access";
import { AppError } from "andromedus/functions";
import { v } from "andromedus/values";
import { mutation, query } from "./_generated/server";
`;

const test = (
  title: string,
  assertions: string,
) => `import { test } from "node:test";
import assert from "node:assert/strict";
import { testApp } from "andromedus/test";

test("${title}", async () => {
  const app = await testApp();
  try {
    const alice = await app.asUser("alice", { organizationId: "alpha" });
    const alex = await app.asUser("alex", { organizationId: "alpha" });
    const bob = await app.asUser("bob", { organizationId: "beta" });
    const guest = app.anonymous();
${assertions}
  } finally {
    await app.close();
  }
});
`;

const chat: Template = {
  id: "chat",
  title: "Team chat",
  access: "organization",
  description:
    "A live organization chat with a bounded timeline and author-only deletion.",
  instructions: [
    "Send a message as Alice, reply as Alex and check that Bob has a separate timeline.",
  ],
  schema: `  messages: defineTable({
    scopeId: v.string(),
    author: v.string(),
    body: v.string(),
  }).index("by_team", ["scopeId"]),`,
  backend:
    imports +
    `import { requireRow } from "andromedus/access";

export const timeline = query({
  args: {},
  handler: async (ctx) => {
    const { scopeId, userId } = requireAccess(ctx, "organization");
    const messages = await ctx.db.query("messages")
      .withIndex("by_team", q => q.eq("scopeId", scopeId))
      .order("desc", "_creationTime").take(50);
    return messages.map(({ _id, _creationTime, author, body }) => ({
      id: _id, sent: _creationTime, author, body, mine: author === userId,
    }));
  },
});

export const send = mutation({
  args: { body: v.string() },
  handler: async (ctx, { body }) => {
    const { scopeId, userId } = requireAccess(ctx, "organization");
    if (!body.trim() || body.length > 2000) {
      throw new AppError("Write 1–2000 characters.", { code: "invalid" });
    }
    return ctx.db.insert("messages", { scopeId, author: userId, body: body.trim() });
  },
});

export const remove = mutation({
  args: { id: v.id("messages") },
  handler: async (ctx, { id }) => {
    const { scopeId, userId } = requireAccess(ctx, "organization");
    const row = requireRow(scopeId, await ctx.db.get("messages", id));
    if (row.author !== userId) throw new AppError("Access denied.", { code: "forbidden" });
    await ctx.db.delete("messages", id);
    return null;
  },
});
`,
  board: `function Board() {
  const { data, error, liveStatus } = useLiveQuery(api.workspace.timeline, {});
  const send = useLiveMutation(api.workspace.send);
  const remove = useLiveMutation(api.workspace.remove);
  const [text, setText] = useState("");
  const [busy, setBusy] = useState(false);
  const [failure, setFailure] = useState("");
  async function perform(action) {
    if (busy) return;
    setBusy(true);
    setFailure("");
    try { await action(); }
    catch (e) { setFailure(e.message); }
    finally { setBusy(false); }
  }
  return <>
    <header>TEAM / CHAT<small>{liveStatus}</small></header>
    <h1>Team room</h1>
    <p>Latest 50 messages · Only visible to this organization</p>
    <form onSubmit={event => {
      event.preventDefault();
      if (text.trim()) perform(async () => { await send({ body: text }); setText(""); });
    }}>
      <input aria-label="Message" value={text} placeholder="Message the team…" disabled={busy}
        onChange={e => setText(e.target.value)} maxLength={2000} />
      <button disabled={busy || !text.trim()}>Send</button>
    </form>
    {(failure || error) && <p role="alert">{failure || error.message}</p>}
    {!error && !data && <p>Loading messages…</p>}
    {data?.length === 0 && <p>Start the conversation with your team.</p>}
    <section aria-label="Latest messages" aria-live="polite">
      {data?.map(message => <article key={message.id}>
        <strong>{message.mine ? "You" : message.author}</strong>
        <time>{new Date(message.sent).toLocaleTimeString()}</time>
        {message.mine && <button disabled={busy}
          onClick={() => perform(() => remove({ id: message.id }))}>Delete</button>}
        <p>{message.body}</p>
      </article>)}
    </section>
  </>;
}`,
  stylesheet: `article{margin:14px 0;padding:16px 20px;border-radius:16px;background:#fff;border:1px solid #d3ded6;overflow-wrap:anywhere}
article time{margin-left:14px;font-size:12px;color:#54635e}
article button{float:right;padding:0;border:0;background:none;color:#982a25;font-size:14px}
article p{white-space:pre-wrap;margin:8px 0 0;color:#192932}
form+p{margin-top:18px}`,
  test: test(
    "members share messages, only the sender can remove them",
    `    const id = await alice.mutation("workspace:send", { body: " Hello " });
    const [received] = await alex.query("workspace:timeline", {});
    assert.equal(received.body, "Hello");
    assert.equal(received.mine, false);
    assert.equal((await alice.query("workspace:timeline", {}))[0].mine, true);
    assert.deepEqual(await bob.query("workspace:timeline", {}), []);
    await assert.rejects(guest.query("workspace:timeline", {}));
    await assert.rejects(guest.mutation("workspace:send", { body: "spoof" }));
    await assert.rejects(alice.mutation("workspace:send", { body: " " }), { code: "invalid" });
    for (const other of [alex, bob]) {
      await assert.rejects(other.mutation("workspace:remove", { id }), { code: "forbidden" });
    }
    await alice.mutation("workspace:remove", { id });
    assert.deepEqual(await alex.query("workspace:timeline", {}), []);`,
  ),
};

const collaborative: Template = {
  id: "collaborative",
  title: "Collaborative document",
  access: "organization",
  description:
    "One live document per organization with revision checks that preserve unsaved edits on conflict.",
  instructions: [
    "Open Alice and Alex in separate tabs, edit both drafts, save one and review the other before merging.",
  ],
  schema: `  documents: defineTable({
    scopeId: v.string(),
    body: v.string(),
    revision: v.number(),
  }).uniqueIndex("by_team", ["scopeId"]),`,
  backend:
    imports +
    `
export const read = query({
  args: {},
  handler: async (ctx) => {
    const { scopeId } = requireAccess(ctx, "organization");
    const doc = await ctx.db.query("documents")
      .withIndex("by_team", q => q.eq("scopeId", scopeId)).unique();
    return { body: doc?.body ?? "", revision: doc?.revision ?? 0 };
  },
});

export const save = mutation({
  args: { body: v.string(), expected: v.number() },
  handler: async (ctx, { body, expected }) => {
    const { scopeId } = requireAccess(ctx, "organization");
    if (body.length > 20000) throw new AppError("Limit 20,000 characters.", { code: "invalid" });
    const doc = await ctx.db.query("documents")
      .withIndex("by_team", q => q.eq("scopeId", scopeId)).unique();
    if ((doc?.revision ?? 0) !== expected) {
      throw new AppError("The document changed. Review the latest revision.", { code: "conflict" });
    }
    const revision = expected + 1;
    if (doc) await ctx.db.patch("documents", doc._id, { body, revision });
    else await ctx.db.insert("documents", { scopeId, body, revision });
    return revision;
  },
});
`,
  board: `function Board() {
  const { data: doc, error, liveStatus } = useLiveQuery(api.workspace.read, {});
  const save = useLiveMutation(api.workspace.save);
  const [draft, setDraft] = useState(null);
  const [saving, setSaving] = useState(false);
  const [failure, setFailure] = useState("");
  const [saved, setSaved] = useState(null);
  const waiting = saved !== null && (!doc || doc.revision < saved);
  const changed = draft && doc && draft.expected !== doc.revision;
  async function commit() {
    if (!draft || saving || changed || waiting) return;
    setSaving(true);
    setFailure("");
    try {
      const revision = await save(draft);
      setSaved(revision);
      setDraft(null);
    } catch (e) { setFailure(e.message); }
    finally { setSaving(false); }
  }
  return <>
    <header>TEAM / NOTES<small>{liveStatus}</small></header>
    <h1>Working draft</h1>
    <p>One document shared with your organization. Save to publish changes to teammates.</p>
    {(failure || error) && <p role="alert">{failure || error.message}</p>}
    {!doc && !error && <p>Opening document…</p>}
    {doc && <>
      <textarea aria-label="Your draft" maxLength={20000} placeholder="Start writing…"
        disabled={saving || waiting} value={draft?.body ?? doc.body}
        onChange={e => setDraft({ body: e.target.value, expected: draft?.expected ?? doc.revision })} />
      {changed && <aside>
        <strong>New revision {doc.revision} available</strong>
        <p>Compare the saved text below with your draft above. Merge any changes into your draft before saving.</p>
        <pre>{doc.body || "(empty document)"}</pre>
        <button onClick={() => { setDraft({ ...draft, expected: doc.revision }); setFailure(""); }}
          disabled={saving}>Keep my edited draft</button>
        <button className="discard" disabled={saving} onClick={() => { setDraft(null); setFailure(""); }}>Discard draft</button>
      </aside>}
      <footer>
        <span>Revision {doc.revision} · {saving ? "Saving…" : waiting ? "Syncing…" : draft ? "Unsaved" : "Up to date"}</span>
        <button disabled={saving || !draft || !!changed || waiting} onClick={commit}>Save</button>
      </footer>
    </>}
  </>;
}`,
  stylesheet: `textarea{width:100%;min-height:32vh;resize:vertical;border:1px solid #b7c7be;border-radius:14px;padding:20px;font:17px/1.65 Georgia,serif}
footer{display:flex;align-items:center;justify-content:space-between;gap:12px;margin-top:12px}
aside{background:#fff0d8;padding:18px;border-radius:12px;margin-top:16px}
aside p{margin-bottom:12px}pre{white-space:pre-wrap;overflow-wrap:anywhere;background:white;padding:14px;border-radius:8px}
aside button{margin:4px 6px 4px 0;padding:10px}.discard{background:white;color:#8b3423}`,
  test: test(
    "a stale draft cannot overwrite the current revision",
    `    const first = { body: "Shared plan", expected: 0 };
    assert.equal(await alice.mutation("workspace:save", first), 1);
    assert.deepEqual(await alex.query("workspace:read", {}), { body: first.body, revision: 1 });
    await assert.rejects(alex.mutation("workspace:save", { ...first, body: "Old" }), { code: "conflict" });
    assert.equal(await alex.mutation("workspace:save", { body: "Reviewed", expected: 1 }), 2);
    assert.deepEqual(await bob.query("workspace:read", {}), { body: "", revision: 0 });
    await bob.mutation("workspace:save", { body: "Private", expected: 0 });
    await assert.rejects(guest.mutation("workspace:save", first));
    await assert.rejects(guest.query("workspace:read", {}));
    assert.deepEqual(await alice.query("workspace:read", {}), { body: "Reviewed", revision: 2 });`,
  ),
};

export const team: Template[] = [chat, collaborative];
