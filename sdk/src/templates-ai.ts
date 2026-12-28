import type { Template } from "./templates.js";

export const ai: Template = {
  id: "ai",
  title: "Private assistant",
  access: "private",
  description:
    "Store each user's prompts and answers privately. Use sample responses locally or configure a hosted model.",
  instructions: [
    "Local replies are deterministic examples. No model or key is needed.",
    "Hosted generation requires an operator AI grant and ASSISTANT_MODEL on the server. Set budgets and rate limits before offering paid inference.",
    "With a configured model, prompts leave this app. Review provider privacy settings first.",
  ],
  schema: `  turns: defineTable({
    scopeId: v.string(), prompt: v.string(), reply: v.string(), model: v.string(),
  }).index("by_scope", ["scopeId"]),`,
  backend: `import { v } from "andromedus/values";
import { requireAccess } from "andromedus/access";
import { action, internalMutation, query } from "./_generated/server";
import { internal } from "./_generated/api";

export const list = query({
  args: {},
  handler: async (ctx) => {
    const { scopeId } = requireAccess(ctx, "private");
    return ctx.db.query("turns").withIndex("by_scope", q => q.eq("scopeId", scopeId))
      .order("desc", "_creationTime").take(30);
  },
});

export const save = internalMutation({
  args: { scopeId: v.string(), prompt: v.string(), reply: v.string(), model: v.string() },
  handler: async (ctx, args) => ctx.db.insert("turns", args),
});

export const ask = action({
  args: { prompt: v.string() },
  handler: async (ctx, args): Promise<string> => {
    const { scopeId } = requireAccess(ctx, "private");
    const prompt = args.prompt.trim();
    if (!prompt || prompt.length > 2000) throw Error("Enter a prompt of up to 2000 characters.");
    const model = ctx.env.ASSISTANT_MODEL;
    const reply = model
      ? await ctx.ai.generate({ model, prompt, idempotencyKey: crypto.randomUUID() })
      : "Example reply · Try breaking “" + prompt + "” into three steps. Define the goal, build one test case and check the result.";
    await ctx.runMutation(internal.workspace.save, { scopeId, prompt, reply, model: model || "Local example" });
    return reply;
  },
});
`,
  board: `import { useLiveAction } from "andromedus/react";

function Board() {
  const { data, error, liveStatus } = useLiveQuery(api.workspace.list, {});
  const ask = useLiveAction(api.workspace.ask);
  const [prompt, setPrompt] = useState("");
  const [failure, setFailure] = useState("");
  async function submit(e) {
    e.preventDefault();
    if (ask.isPending || !prompt.trim()) return;
    setFailure("");
    try {
      await ask({ prompt });
      setPrompt("");
    } catch (err) { setFailure(err.message); }
  }
  return <>
    <header>PRIVATE / ASSISTANT <small>{liveStatus}</small></header>
    <h1>Scratchpad</h1>
    <p>Save a question and its answer. Replies are examples until a server model is configured. Configured models receive your question.</p>
    <form onSubmit={submit}>
      <input aria-label="Question" placeholder="What are you working on?" value={prompt} maxLength={2000} disabled={ask.isPending} onChange={e => setPrompt(e.target.value)} />
      <button disabled={ask.isPending || !prompt.trim()}>{ask.isPending ? "Waiting…" : "Ask"}</button>
    </form>
    {data && !data.length && <button className="example" onClick={() => setPrompt("How do I plan a release?")}>Try a sample question</button>}
    {(error || failure) && <p role="alert">{failure || error.message}</p>}
    {data?.map(turn => <article key={turn._id}><small>{turn.model}</small>
      <h2>{turn.prompt}</h2><p>{turn.reply}</p>
    </article>)}
  </>;
}`,
  stylesheet: `
.example{margin-top:18px;background:white;color:#155646}
article{overflow-wrap:anywhere;padding:18px 0;border-bottom:1px solid #d3ded6}
article p{white-space:pre-wrap;margin:0}article h2{font-size:20px;margin:8px 0}
`,
  test: `import { test } from "node:test";
import assert from "node:assert/strict";
import { testApp } from "andromedus/test";

test("assistant history is private and only actions can save replies", async () => {
  const app = await testApp();
  try {
    const alice = await app.asUser("alice");
    const bob = await app.asUser("bob");
    const args = { prompt: "Plan a release" };
    await assert.rejects(app.anonymous().action("workspace:ask", args));
    await assert.rejects(alice.action("workspace:ask", { prompt: " " }));
    await assert.rejects(bob.mutation("workspace:save", { ...args, model: "fake", reply: "fake", scopeId: "user:alice" }));
    const reply = await alice.action("workspace:ask", args);
    assert.match(reply, /Example reply/);
    assert.equal((await alice.query("workspace:list", {}))[0].reply, reply);
    assert.deepEqual(await bob.query("workspace:list", {}), []);
  } finally { await app.close(); }
});
`,
};
