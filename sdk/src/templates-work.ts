import type { Template } from "./templates.js";

// Expand the common shell at scaffold time. Generated projects only carry the
// schema, business logic, UI and authorization tests for the requested example.
function collection(options: {
  id: string;
  title: string;
  description: string;
  table: string;
  access: Template["access"];
  fields: string;
  initial: string;
  transition: string;
  action: string;
  render: string;
  placeholder: string;
  add: string;
  examples: string[];
  test: string;
  metric: string;
  input?: string;
  form?: string;
  summary?: string;
  filter?: string;
}): Template {
  const {
    id,
    title,
    description,
    table,
    access,
    fields,
    initial,
    transition,
    action,
    render,
    placeholder,
    add,
    examples,
    test,
    metric,
    input,
    form,
    summary,
    filter,
  } = options;
  return {
    id,
    title,
    description,
    access,
    instructions: [
      description,
      "Use Load examples on an empty board to add sample data.",
    ],
    schema: `  ${table}: defineTable({
    scopeId: v.string(),
    createdBy: v.string(),
    title: v.string(),
    ${fields}
  }).index("by_scope", ["scopeId"]),`,
    backend: `import { requireAccess, requireRow } from "andromedus/access";
import { v } from "andromedus/values";
import { query, mutation } from "./_generated/server";

export const list = query({
  args: {},
  handler: async (ctx) => {
    const { scopeId, userId } = requireAccess(ctx, "${access}");
    const rows = await ctx.db.query("${table}")
      .withIndex("by_scope", q => q.eq("scopeId", scopeId))
      .order("desc", "_creationTime").take(100);
    return { rows, userId };
  },
});

export const add = mutation({
  args: { title: v.string()${input ? ", value: v.number()" : ""} },
  handler: async (ctx, args) => {
    const { scopeId, userId } = requireAccess(ctx, "${access}");
    const title = args.title.trim();
    if (!title || title.length > 140) throw Error("Enter 1–140 characters");
    ${input ?? ""}
    return ctx.db.insert("${table}", { scopeId, createdBy: userId, title, ${initial} });
  },
});

export const ${action} = mutation({
  args: { id: v.id("${table}") },
  handler: async (ctx, { id }) => {
    const { scopeId, userId } = requireAccess(ctx, "${access}");
    const row = requireRow(scopeId, await ctx.db.get("${table}", id));
    ${transition}
  },
});
`,
    board: `function Board() {
  const { data, error, liveStatus } = useLiveQuery(api.workspace.list, {});
  const add = useLiveMutation(api.workspace.add);
  const change = useLiveMutation(api.workspace.${action});
  const [busy, setBusy] = useState(false);
  const [failure, setFailure] = useState("");
  const [search, setSearch] = useState("");
  const rows = data?.rows ?? [];
  const me = data?.userId;
  async function run(fn) {
    if (busy) return;
    setBusy(true);
    setFailure("");
    try { await fn(); } catch (err) { setFailure(err.message); }
    finally { setBusy(false); }
  }
  function submit(event) {
    event.preventDefault();
    const form = event.currentTarget;
    const fields = new FormData(form);
    run(async () => {
      await add({ title: fields.get("title")${input ? ', value: Number(fields.get("value"))' : ""} });
      form.reset();
    });
  }
  const examples = ${JSON.stringify(examples.map((title, i) => (input ? { title, value: [50, 120, 75][i] } : { title })))};
  const visible = rows.filter(row => row.title.toLowerCase().includes(search.toLowerCase()));
  return <>
    <header>${access.toUpperCase()} / ${title.toUpperCase()} <small>{liveStatus}</small></header>
    <h1>${title}</h1>
    <p>${description}</p>
    <form onSubmit={submit}>
      <input name="title" aria-label="${placeholder}" placeholder="${placeholder}" required maxLength={140} />
      ${form ?? ""}
      <button disabled={busy || !data}>${add}</button>
    </form>
    {(failure || error) && <p role="alert">{failure || error.message}</p>}
    {data && !rows.length && <button className="sample" disabled={busy} onClick={() => run(async () => {
      for (const entry of examples) await add(entry);
    })}>Load examples</button>}
    {rows.length > 0 && <>
      <section className="totals"><strong>{${metric}}</strong><input type="search" aria-label="Filter" placeholder="Filter…" value={search} onChange={e => setSearch(e.target.value)} /></section>
      ${summary ?? ""}
      {visible${filter ?? ""}.map(row => {
        const apply = () => run(() => change({ id: row._id }));
        return <article key={row._id}>
          <div><strong>{row.title}</strong><small>{row.createdBy === me ? "You" : row.createdBy}</small></div>
          ${render}
        </article>;
      })}
      {visible.length === 0 && <p>No matches</p>}
      {rows.length === 100 && <p>Showing the latest 100 records. Totals and filters apply to these records.</p>}
    </>}
  </>;
}`,
    stylesheet: workStyles,
    test: `import { test } from "node:test";
import assert from "node:assert/strict";
import { testApp } from "andromedus/test";

test("${title} · workflow and access boundaries", async () => {
  const app = await testApp();
  try {
    const alice = await app.asUser("alice", { organizationId: "alpha", roles: ["admin"] });
    const alex = await app.asUser("alex", { organizationId: "alpha" });
    const bob = await app.asUser("bob", { organizationId: "beta" });
    const entry = { title: ${JSON.stringify(examples[0])}${input ? ", value: 50" : ""} };
    const id = await alice.mutation("workspace:add", entry);
    const list = async user => (await user.query("workspace:list", {})).rows;
    const change = user => user.mutation("workspace:${action}", { id });
    assert.equal((await list(alice))[0]._id, id);
    await assert.rejects(app.anonymous().mutation("workspace:add", entry));
    await assert.rejects(alice.mutation("workspace:add", { ...entry, title: " " }));
    await assert.rejects(change(bob), { code: "forbidden" });
    ${access === "admin" ? 'await assert.rejects(list(bob), { code: "forbidden" });' : "assert.deepEqual(await list(bob), []);"}
    ${test}
  } finally { await app.close(); }
});
`,
  };
}

const workStyles = `
main{max-width:820px}form,article,.totals{display:flex;align-items:center;gap:12px;flex-wrap:wrap}
form input{min-width:12ch}form input[type=number]{max-width:10ch}
article,.totals{justify-content:space-between;padding:18px 0;border-bottom:1px solid #d3ded6}
article div{flex:1;min-width:120px;overflow-wrap:anywhere}
article small{display:block;color:#526a62}article button{font-size:14px;padding:8px 14px}
.sample{margin-top:24px;background:#e2f0e9;color:#155646}
.totals input{font:inherit;border:0;border-radius:6px;padding:8px;width:12ch}
meter{display:block;width:100%;accent-color:#155646}
`;
const amount =
  'if (!Number.isSafeInteger(args.value) || args.value < 1 || args.value > 1000000) throw Error("Enter a whole number from 1 to 1,000,000");';
const numeric = (label: string) =>
  `<input name="value" type="number" required min="1" max="1000000" step="1" aria-label="${label}" placeholder="${label}" />`;

export const work = [
  collection({
    id: "marketplace",
    title: "Team exchange",
    access: "organization",
    table: "listings",
    description:
      "List items for your team. Switch to a teammate to reserve one. No payments are collected.",
    fields: "price: v.number(), buyer: v.string(),",
    initial: 'price: args.value, buyer: ""',
    input: amount,
    form: numeric("USD"),
    placeholder: "Item for sale",
    add: "List item",
    examples: ["Standing desk", "Studio lamp", "Drawing tablet"],
    action: "reserve",
    transition: `if (row.createdBy === userId) throw Error("Choose another seller’s item");
    if (row.buyer) throw Error("Already reserved");
    await ctx.db.patch("listings", id, { buyer: userId });`,
    metric: 'rows.filter(r => !r.buyer).length + " available"',
    render: `<strong>${"$"}{row.price}</strong>{row.buyer ? <span>{row.buyer === me ? "Reserved by you" : "Reserved"}</span> :
          <button disabled={busy || me === row.createdBy} onClick={apply}>Reserve</button>}`,
    test: `await assert.rejects(change(alice));
    await change(alex);
    await assert.rejects(change(alex));
    assert.equal((await list(alice))[0].buyer, "alex");`,
  }),
  collection({
    id: "project-management",
    title: "Project tracker",
    access: "organization",
    table: "issues",
    description:
      "Pick up a task, mark it complete or return it to the backlog. Only the assignee can close it.",
    fields: "stage: v.string(), assignee: v.string(),",
    initial: 'stage: "Backlog", assignee: ""',
    placeholder: "What needs doing?",
    add: "Add issue",
    examples: ["Draft launch notes", "Test on mobile", "Check accessibility"],
    action: "advance",
    transition: `if (row.assignee && row.assignee !== userId) throw Error("Assigned to a teammate");
    const stage = row.stage === "Backlog" ? "Active" : row.stage === "Active" ? "Done" : "Backlog";
    await ctx.db.patch("issues", id, { stage, assignee: stage === "Backlog" ? "" : userId });`,
    metric:
      'rows.filter(r => r.stage === "Done").length + " of " + rows.length + " complete"',
    render: `<span>{row.stage} {row.assignee}</span>
          <button disabled={busy || !!row.assignee && row.assignee !== me} onClick={apply}>
            {{Backlog:"Assign to me",Active:"Complete",Done:"Reopen"}[row.stage]}
          </button>`,
    test: `await change(alex);
    await assert.rejects(change(alice));
    await change(alex);
    assert.equal((await list(alice))[0].stage, "Done");
    await change(alex);
    assert.equal((await list(alice))[0].assignee, "");`,
  }),
  collection({
    id: "saas",
    title: "Seat requests",
    access: "organization",
    table: "requests",
    description:
      "Request software seats for your team. An administrator in your organization can approve requests from other members. Billing is external.",
    fields: "seats: v.number(), approvedBy: v.string(),",
    initial: 'seats: args.value, approvedBy: ""',
    input: amount,
    form: numeric("Seats"),
    placeholder: "Subscription",
    add: "Request seats",
    examples: ["Design tools", "Code hosting", "Team calendar"],
    action: "approve",
    transition: `requireAccess(ctx, "admin");
    if (row.createdBy === userId || row.approvedBy) throw Error("Choose a pending request by a teammate");
    await ctx.db.patch("requests", id, { approvedBy: userId });`,
    metric:
      'rows.reduce((n,r) => n + (r.approvedBy ? r.seats : 0), 0) + " seats approved"',
    render: `<span>{row.seats} seats</span>{row.approvedBy ? <span>Approved by {row.approvedBy}</span> :
          row.createdBy === me ? "Pending" : <button disabled={busy} onClick={apply}>Approve as admin</button>}`,
    test: `await assert.rejects(change(alice));
    await assert.rejects(change(alex), { code: "forbidden" });
    const admin = await app.asUser("admin", { organizationId: "alpha", roles: ["admin"] });
    await change(admin);
    assert.equal((await list(alex))[0].approvedBy, "admin");`,
  }),
  collection({
    id: "social",
    title: "Idea wall",
    access: "organization",
    table: "ideas",
    description:
      "Share ideas with your organization. Vote once per idea or withdraw your vote.",
    fields: "voters: v.array(v.string()),",
    initial: "voters: []",
    placeholder: "Share an idea",
    add: "Post",
    examples: ["Community office hours", "Team library", "Weekly demos"],
    action: "vote",
    transition: `const voters = row.voters.includes(userId) ? row.voters.filter(voter => voter !== userId) : [...row.voters, userId];
    if (voters.length > 500) throw Error("Vote limit reached");
    await ctx.db.patch("ideas", id, { voters });`,
    metric: 'rows.reduce((n,r) => n + r.voters.length, 0) + " votes"',
    filter: ".sort((a,b) => b.voters.length - a.voters.length)",
    render: `<button disabled={busy} aria-pressed={row.voters.includes(me)} onClick={apply}>
            {row.voters.includes(me) ? "Withdraw" : "Vote"} · {row.voters.length}
          </button>`,
    test: `await change(alex);
    await change(alice);
    assert.equal((await list(alice))[0].voters.length, 2);
    await change(alex);
    assert.deepEqual((await list(alex))[0].voters, ["alice"]);`,
  }),
  collection({
    id: "dashboard",
    title: "Operations dashboard",
    access: "admin",
    table: "incidents",
    description:
      "Record incidents and track the number of affected users. Resolving an incident updates the totals for every administrator.",
    fields: "users: v.number(), resolved: v.boolean(),",
    initial: "users: args.value, resolved: false",
    input: amount,
    form: numeric("Users"),
    placeholder: "Incident",
    add: "Report",
    examples: ["Uploads delayed", "Mobile sync lag", "Search latency"],
    action: "resolve",
    transition: `if (row.resolved) throw Error("Already resolved");
    await ctx.db.patch("incidents", id, { resolved: true });`,
    metric:
      'rows.reduce((n,r) => n + (r.resolved ? 0 : r.users), 0) + " affected across open incidents"',
    summary: `<p>{rows.filter(r => r.resolved).length} of {rows.length} resolved
        <meter aria-label="Resolved incidents" max={rows.length} value={rows.filter(r => r.resolved).length} /></p>`,
    render: `<span>{row.users} users</span><button disabled={busy || row.resolved} onClick={apply}>{row.resolved ? "Resolved" : "Resolve"}</button>`,
    test: `await change(alice);
    assert.equal((await list(alice))[0].resolved, true);
    await assert.rejects(change(alice));`,
  }),
];
