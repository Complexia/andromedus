import { existsSync, mkdirSync, writeFileSync } from "node:fs";
import { join, resolve } from "node:path";
import { scaffoldBackendProject } from "./codegen.js";
import type { AccessMode } from "./access.js";

export type StarterAuth = "none" | "guest" | "managed";

export function starterAccess(value: unknown): AccessMode | undefined {
  if (value === undefined || value === "private" || value === "organization" || value === "admin" || value === "public") return value;
  throw new Error("Use --access private, organization, admin or public.");
}

const descriptions: Record<AccessMode, [string, string]> = {
  private: ["My tasks", "Only you can see and edit these tasks."],
  organization: ["Team tasks", "Members of your organization can see and edit these tasks."],
  admin: ["Admin tasks", "Only administrators can see and edit these tasks."],
  public: ["Shared tasks", "Anyone with this link can edit the board."],
};

export function createApp(cwd: string, name: string, version: string, requestedAuth?: StarterAuth, requestedAccess?: AccessMode, options?: {
  title?: string;
  board?: string;
  stylesheet?: string;
  instructions?: string[];
}) {
  const access = requestedAccess ?? (requestedAuth === "guest" || requestedAuth === "none" ? "public" : "private");
  const secure = access !== "public";
  const auth = requestedAuth ?? (secure ? "managed" : "guest");
  if (secure && auth !== "managed") throw new Error("Protected starters require managed authentication. Use --access public for a guest demo.");
  const [heading, intro] = descriptions[access];
  if (!/^[a-z][a-z0-9-]{0,58}$/.test(name))
    throw new Error("Choose a lowercase app name, e.g. andromedus create taskboard");
  const displayName = name.split("-").filter(Boolean).map(word => word[0]!.toUpperCase() + word.slice(1)).join(" ");
  const dir = resolve(cwd, name);
  if (existsSync(dir)) throw new Error("Destination already exists: " + name);
  mkdirSync(dir);
  const write = (file: string, body: string) => writeFileSync(join(dir, file), body, { flag: "wx" });
  write(
    "package.json",
    JSON.stringify(
      {
        name,
        private: true,
        type: "module",
        scripts: { test: "node --test", dev: "andromedus start", "dev:frontend": "vite", build: "vite build", preview: "andromedus preview" },
        dependencies: {
          andromedus: "^" + version,
          react: "^19.1.0",
          "react-dom": "^19.1.0",
          "@tanstack/react-query": "^5.90.0",
        },
        devDependencies: { vite: "^6.4.1" },
      },
      null,
      2,
    ) + "\n",
  );
  write("andromedus.json", JSON.stringify({ auth, access, deployApp: true }, null, 2) + "\n");
  write("AGENTS.md", [
    "# " + displayName,
    "",
    "Run bun install once, then bun run dev in this folder. Keep it running while testing.",
    "For automation run bunx andromedus start --json. Open the reported frontend URL.",
    "No account is needed locally. Ctrl+C stops the frontend and backend.",
    "",
    "Edit app.jsx, andromedus/schema.ts and andromedus/tasks.ts. The CLI regenerates",
    "andromedus/_generated. Run bunx andromedus codegen --check and bun run build.",
    "Run bun run test to check the generated task functions. Verify an edit in two tabs and reload.",
    "The hosted auth mode is " + auth + ". The generated access model is " + access + ".",
    ...(secure ? [
      "Local identities are simulated. Test ?as=alice, ?as=bob and ?as=guest with sample data.",
      "Anyone with local access can switch identities. Never expose the dev server.",
      "Keep server-side scope checks on queries and direct ID writes. Changing config alone does not change access.",
      "Hosted use needs managed sign-in. Anonymous preview guests cannot access these tasks.",
      ...(access === "organization" || access === "admin" ? [
        'Use Users to invite members and assign roles. A server APP_MEMBERSHIPS map overrides managed grants.',
        'Example: {"USER_ID":{"organizationId":"alpha","roles":["admin"]}}. Omit roles for members.',
      ] : []),
    ] : ["This shared demo needs no local sign-in. Never store private data here."]),
    "",
    ...(options?.instructions ?? []),
    ...(secure || auth === "guest" ? [
      "Run bunx andromedus launch --plan before hosting. With owner approval, use bunx andromedus launch.",
      "Run bunx andromedus verify --production. Local data stays local.",
    ] : []),
    ...(secure ? ["Test real sign-in and account isolation on the hosted app."] : []),
    ...(access === "private" ? ["Use bunx andromedus preview --private for a separate, short-lived private test deployment."] : []),
    "Keep .env.local, .andromedus, server keys and claim links private.",
    "bun run preview publishes a PUBLIC temporary app. Only publish when requested.",
    "See https://andromedus.dev/docs/agents for local tools and ownership handoff.",
    "",
  ].join("\n"));
  write(".gitignore", "node_modules/\n.env*\n.andromedus/\ndist/\n");
  write(
    "vite.config.js",
    'export default { resolve: { dedupe: ["react", "react-dom", "@tanstack/react-query"] } };\n',
  );
  write(
    "index.html",
    `<!doctype html>
<html lang="en"><head><meta charset="UTF-8"><meta name="viewport" content="width=device-width, initial-scale=1">
<title>${name} · ${options?.title ?? heading}</title></head>
<body><main id="root"></main><script type="module" src="/app.jsx"></script></body></html>`,
  );
  write(
    "app.jsx",
    `import React, { useState } from "react";
import { createRoot } from "react-dom/client";
import { QueryClient, QueryClientProvider } from "@tanstack/react-query";
import { AndromedusProvider, useLiveMutation, useLiveQuery${auth === "none" ? "" : ", SignIn, UserButton, useUser"} } from "andromedus/react";
import { api } from "./andromedus/_generated/api";
import "./style.css";

${options?.board ?? `function Board() {
  const [title, setTitle] = useState("");
  const { data: tasks, error, liveStatus } = useLiveQuery(api.tasks.list, { roomId: "demo" });
  const create = useLiveMutation(api.tasks.create);
  const toggle = useLiveMutation(api.tasks.toggle);
  const [failure, setFailure] = useState("");
  const [busy, setBusy] = useState(false);
  async function add(e) {
    e.preventDefault();
    if (!title.trim() || busy) return;
    setBusy(true);
    setFailure("");
    try {
      await create({ title: title.trim(), roomId: "demo" });
      setTitle("");
    } catch (err) { setFailure(err.message); }
    finally { setBusy(false); }
  }
  return <>
    <header>ANDROMEDUS  /  ${name}<small>{liveStatus}</small></header>
    <h1>${heading}</h1>
    <p>${intro} Open another tab to see changes live.</p>
    <form onSubmit={add}>
      <input aria-label="Task title" placeholder="Add a task…" value={title} disabled={busy} maxLength={120}
        onChange={e => setTitle(e.target.value)} />
      <button disabled={busy || !title.trim()}>Add</button>
    </form>
    {(error || failure) && <p role="alert">{failure || error.message}</p>}
    {tasks?.map(task => <label key={task._id}>
      <input type="checkbox" checked={task.done}
        onChange={() => toggle({ id: task._id }).catch(e => setFailure(e.message))} />
      <span>{task.title}</span>
    </label>)}
  </>;
}`}

${auth === "none" ? "" : `// Local emulation never contacts the managed service.
const local = import.meta.env.DEV && /^https?:\\/\\/(localhost|127\\.0\\.0\\.1)(:|\\/|$)/.test(import.meta.env.VITE_ANDROMEDUS_URL);

function App() {
  const { user, methods, isLoading } = useUser();
  const [showLogin, setShowLogin] = useState(false);
  if (isLoading) return <p role="status">Checking session…</p>;
  if (!user${secure ? " || user.isAnonymous" : ""}) return (
    <div className="welcome">
      <div className="board-icon" aria-hidden="true">
        <svg width="24" height="24" viewBox="0 0 24 24" fill="none" stroke="currentColor" strokeWidth="2" strokeLinecap="round">
          <path d="m3 6 2 2 4-5M3 16l2 2 4-5M13 6h8m-8 10h8" />
        </svg>
      </div>
      <SignIn${secure ? " allowGuest={false}" : ""} title="Join ${displayName}" />
    </div>
  );
  return <>
    <div className="account">
      <UserButton />
      {user.isAnonymous && methods && Object.entries(methods).some(([method, on]) => on && method !== "guest" && method !== "mfa") &&
        <button className="login" onClick={() => setShowLogin(!showLogin)}>{showLogin ? "Close" : "Sign in"}</button>}
    </div>
    {showLogin && <SignIn className="signin" />}
    <Board />
  </>;
}

`}${secure ? `// Local identities have separate credentials and React Query caches. Switching
// via a full navigation also clears transient form state and subscriptions.
const identities = ["alice", "alex", "bob", "admin", "guest", "anonymous"];
const requested = local && new URLSearchParams(location.search).get("as");
const identity = identities.includes(requested) ? requested : "${access === "admin" ? "admin" : "alice"}";

async function getLocalToken() {
  const response = await fetch("/__andromedus/identity/" + identity, {
    method: "POST",
    headers: { "X-Andromedus-Fixture": "1" },
  });
  if (!response.ok) throw new Error("Start this app with andromedus start to use local identities.");
  return (await response.json()).token;
}

function LocalApp() {
  return <>
    <nav aria-label="Simulated local users">
      <strong>Test as</strong>
      {identities.map(id => <a key={id} href={"?as=" + id}
        aria-current={identity === id ? "page" : undefined}>{id}</a>)}
    </nav>
    <Board />
  </>;
}

` : ""}createRoot(document.getElementById("root")).render(
  <QueryClientProvider client={new QueryClient(${secure ? `{
    defaultOptions: { queries: {
      retry: (attempt, error) => attempt < 3 && !["forbidden", "unauthorized"].includes(error.code),
    } },
  }` : ""})}>
    <AndromedusProvider url={import.meta.env.VITE_ANDROMEDUS_URL}
      project={import.meta.env.VITE_ANDROMEDUS_PROJECT}
      publishableKey={import.meta.env.VITE_ANDROMEDUS_PUBLISHABLE_KEY}${auth === "none" ? "" : `
      auth={local ? undefined : "${auth}"}${secure ? '\n      getToken={local ? getLocalToken : undefined}' : ''}`}>
      ${auth === "none" ? "<Board />" : secure ? "{local ? <LocalApp /> : <App />}" : "{local ? <Board /> : <App />}"}
    </AndromedusProvider>
  </QueryClientProvider>
);
`,
  );
  write(
    "style.css",
    `*{box-sizing:border-box}body{margin:0;font:16px/1.5 system-ui;color:#192932;background:#f8f8f4}
main{max-width:620px;margin:12vh auto;padding:24px}
${secure ? `nav{display:flex;align-items:center;flex-wrap:wrap;gap:6px;margin-bottom:30px;font-size:14px}
nav a{padding:4px 8px;border-radius:6px;color:#155646}
nav a[aria-current]{background:#155646;color:white;text-decoration:none}` : ""}
${auth === "none" ? "" : `.welcome,.signin{border:1px solid #d3ded6;border-radius:20px;background:#fff;padding:clamp(20px,5vw,36px);box-shadow:0 12px 40px #173d3209}
.welcome{max-width:434px;margin:auto}
.board-icon{display:grid;place-items:center;width:48px;height:48px;margin-bottom:20px;color:#155646;background:#deefe6;border-radius:14px}
.signin{margin:0 auto 32px}
.account{display:flex;align-items:center;justify-content:space-between;gap:12px;flex-wrap:wrap;margin-bottom:26px}
.login{font-size:14px;padding:6px 14px}
`}header{display:flex;justify-content:space-between;font:13px monospace;color:#226254}
h1{font-size:clamp(40px,7vw,62px);margin:36px 0 0;letter-spacing:-.065em}
p{color:#54635e;margin:4px 0 32px}p[role=alert]{color:#a02a22}
form,label{display:flex;gap:14px;align-items:center;padding:17px 0;border-bottom:1px solid #d3ded6}
form input,button{padding:12px;border:1px solid #b7c7be;border-radius:8px;font:inherit}
form input{min-width:0;flex:1}button{background:#155646;color:white;padding-inline:26px;cursor:pointer}
button:disabled{opacity:.55}label{cursor:pointer;overflow-wrap:anywhere}input[type=checkbox]{width:20px;height:20px;flex:none;accent-color:#155646}
input:checked+span{text-decoration:line-through;color:#697771}
${options?.stylesheet ?? ""}`,
  );
  scaffoldBackendProject(dir, { access });
  mkdirSync(join(dir, "tests"));
  write("tests/tasks.test.mjs", starterTest(access));
  return dir;
}

export function starterTest(access: AccessMode) {
  return `import { test } from "node:test";
import assert from "node:assert/strict";
import { testApp } from "andromedus/test";

test("task permissions for ${access} access", async () => {
  const app = await testApp();
  try {
    const alice = await app.asUser("alice", { organizationId: "alpha", roles: ["admin"] });
    const room = { roomId: "demo" };
    const id = await alice.mutation("tasks:create", { title: "Board", ...room });
    assert.equal((await alice.query("tasks:list", room)).length, 1);
    const anonymous = app.anonymous();
    ${access === "public" ? `assert.equal((await anonymous.query("tasks:list", room))[0]._id, id);
    await anonymous.mutation("tasks:toggle", { id });` :
    `await assert.rejects(anonymous.query("tasks:list", room));
    await assert.rejects(anonymous.mutation("tasks:create", { title: "Denied", ...room }));
    const bob = await app.asUser("bob", { organizationId: "beta" });
    ${access === "admin" ? 'await assert.rejects(bob.query("tasks:list", room), { code: "forbidden" });' : 'assert.deepEqual(await bob.query("tasks:list", room), []);'}
    await assert.rejects(bob.mutation("tasks:toggle", { id }), { code: "forbidden" });
    await assert.rejects(bob.mutation("tasks:remove", { id }), { code: "forbidden" });
    assert.equal((await alice.query("tasks:list", room))[0].done, false);
    ${access === "organization" ? `const alex = await app.asUser("alex", { organizationId: "alpha" });
    assert.equal((await alex.query("tasks:list", room))[0]._id, id);
    await alex.mutation("tasks:toggle", { id });` : 'await alice.mutation("tasks:toggle", { id });'}`}
    assert.equal((await alice.query("tasks:list", room))[0].done, true);
    await alice.mutation("tasks:remove", { id });
    assert.deepEqual(await alice.query("tasks:list", room), []);
  } finally {
    await app.close();
  }
});
`;
}
