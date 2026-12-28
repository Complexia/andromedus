import { existsSync, mkdirSync, writeFileSync } from "node:fs";
import { join, resolve } from "node:path";
import { scaffoldBackendProject } from "./codegen.js";

export type StarterAuth = "none" | "guest" | "managed";

export function createApp(cwd: string, name: string, version: string, auth: StarterAuth = "guest") {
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
        scripts: { dev: "andromedus start", "dev:frontend": "vite", build: "vite build", preview: "andromedus preview" },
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
  write("andromedus.json", JSON.stringify({ auth, deployApp: true }, null, 2) + "\n");
  write("AGENTS.md", [
    "# " + displayName,
    "",
    "Run bun install once, then bun run dev in this folder. Keep it running while testing.",
    "For automation run bunx andromedus start --json. Open the reported frontend URL.",
    "No account is needed locally. Ctrl+C stops the frontend and backend.",
    "",
    "Edit app.jsx, andromedus/schema.ts and andromedus/tasks.ts. The CLI regenerates",
    "andromedus/_generated. Run bunx andromedus codegen --check and bun run build.",
    "Verify an edit in two tabs and reload. This shared demo has no local sign-in.",
    "The hosted auth mode is " + auth + ". Enforce ownership in functions before storing private data.",
    "",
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
<title>${name} · Shared tasks</title></head>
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

function Board() {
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
    <h1>Shared tasks</h1>
    <p>Anyone with this link can edit the board. Open another tab to see changes live.</p>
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
}

${auth === "none" ? "" : `// Local emulation uses the shared board without contacting the managed service.
const local = import.meta.env.DEV && /^https?:\\/\\/(localhost|127\\.0\\.0\\.1)(:|\\/|$)/.test(import.meta.env.VITE_ANDROMEDUS_URL);

function App() {
  const { user, methods, isLoading } = useUser();
  const [showLogin, setShowLogin] = useState(false);
  if (isLoading) return <p role="status">Checking session…</p>;
  if (!user) return (
    <div className="welcome">
      <div className="board-icon" aria-hidden="true">
        <svg width="24" height="24" viewBox="0 0 24 24" fill="none" stroke="currentColor" strokeWidth="2" strokeLinecap="round">
          <path d="m3 6 2 2 4-5M3 16l2 2 4-5M13 6h8m-8 10h8" />
        </svg>
      </div>
      <SignIn title="Join ${displayName}" />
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

`}createRoot(document.getElementById("root")).render(
  <QueryClientProvider client={new QueryClient()}>
    <AndromedusProvider url={import.meta.env.VITE_ANDROMEDUS_URL}
      project={import.meta.env.VITE_ANDROMEDUS_PROJECT}
      publishableKey={import.meta.env.VITE_ANDROMEDUS_PUBLISHABLE_KEY}${auth === "none" ? "" : `
      auth={local ? undefined : "${auth}"}`}>
      ${auth === "none" ? "<Board />" : "{local ? <Board /> : <App />}"}
    </AndromedusProvider>
  </QueryClientProvider>
);
`,
  );
  write(
    "style.css",
    `*{box-sizing:border-box}body{margin:0;font:16px/1.5 system-ui;color:#192932;background:#f8f8f4}
main{max-width:620px;margin:12vh auto;padding:24px}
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
input:checked+span{text-decoration:line-through;color:#697771}`,
  );
  scaffoldBackendProject(dir);
  return dir;
}
