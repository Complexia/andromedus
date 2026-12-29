import { expect, test } from "bun:test";
import { LocalSession } from "./mcp-local.js";
import { createMcpSession } from "./mcp.js";

const request = (method: string, params = {}, id = 1) => JSON.stringify({ jsonrpc: "2.0", id, method, params });
const tool = (name: string, args: object) => request("tools/call", { name, arguments: args });

test("MCP is read-only by default, rejects overrides and redacts logs, schema and build failures", async () => {
  const calls: string[][] = [];
  const send = createMcpSession(false, async argv => {
    calls.push(argv);
    if (argv[0] === "schema") return {
      version: 1, snapshot: "private", tables: [{name: "notes", rowCount: 12, rows: ["private"]}],
    };
    if (argv[0] === "trace") return {
      logs: [{ id: 1, path: "notes:get", traceId: "tr_12", userId: "private", error: "private",
        detail: { rowsRead: 3, params: "private" } }],
    };
    throw new Error("private");
  });
  expect(await send("}")).toMatchObject({ error: { code: -32700 } });
  expect(await send(request("initialize", { protocolVersion: "2025-11-25" }))).toMatchObject({result: { protocolVersion: "2025-11-25" }});
  const tools = JSON.stringify(await send(request("tools/list")));
  expect(tools).toContain("compare_previews");
  expect(tools).not.toContain("create_preview");
  for (const input of [tool("create_preview", {branch:"x"}), tool("get_errors", {branch:"--url"}),
    tool("trace_request",{branch:"demo",id:"../bad"}), tool("inspect_database", {branch:"demo",url:"https://bad.invalid"})]) {
    expect(await send(input)).toMatchObject({ error: { code: -32602 } });
  }
  // JSON-RPC notifications must never execute a tool.
  expect(await send(JSON.stringify({jsonrpc:"2.0",method:"tools/call",params:{name:"get_errors",arguments:{branch:"x"}}}))).toBeUndefined();
  expect(calls).toHaveLength(0);
  const db = JSON.stringify(await send(tool("inspect_database",{ branch:"feature/test" })));
  expect(db).toContain("rowCount");
  expect(db).not.toContain("private");
  const trace = JSON.stringify(await send(tool("trace_request",{branch:"demo",id:"tr_12"})));
  expect(trace).toContain("rowsRead");
  expect(trace).not.toContain("private");
  const fail = JSON.stringify(await send(tool("get_errors",{branch:"demo"})));
  expect(fail).toContain("isError");
  expect(fail).not.toContain("private");
  expect(calls).toEqual([
    ["schema","status","--preview","feature/test"],
    ["trace","tr_12","--preview","demo"],
    ["logs","--errors","--limit","20","--preview","demo"],
  ]);
});

test("opt-in fork binds source and destination and never exposes management tokens", async () => {
  const calls: string[][] = [];
  const send = createMcpSession(true, async argv => {
    calls.push(argv);
    return { url: "https://mossbell-fern.durango.run", release: "abc", claim: "private" };
  });
  await send(request("initialize"));
  const result = JSON.stringify(await send(tool("fork_application",{source:"base",destination:"fork"})));
  expect(calls).toEqual([["preview","--branch","fork","--from","base"]]);
  expect(result).toContain("durango.run");
  expect(result).not.toContain("private");
});

test("cancelled preview operations produce no response", async () => {
  const send = createMcpSession(true, async (_,signal) => {
    await new Promise(resolve => signal.addEventListener("abort", resolve, {once:true}));
    return {};
  });
  await send(request("initialize"));
  const result = send(tool("create_preview",{branch:"demo"}));
  await send(JSON.stringify({jsonrpc:"2.0",method:"notifications/cancelled",params:{requestId:1}}));
  expect(await result).toBeUndefined();
});

test("diagnose_preview limits output to health and trace identifiers", async () => {
  const send = createMcpSession(false, async (argv) => {
    expect(argv).toEqual(["doctor", "--preview", "mossbell"]);
    return {
      healthy: false,
      findings: ["recent_failures"],
      claim: "sensitive",
      sample: { traceIds: ["tr-1"], payload: "sensitive" },
    };
  });
  await send(request("initialize"));
  const result = JSON.stringify(await send(tool("diagnose_preview", { branch: "mossbell" })));
  expect(result).toContain("tr-1");
  expect(result).not.toContain("sensitive");
});

test("local execution and hosted publishing are independent capabilities", async () => {
  for (const allowBuild of [false, true]) {
    const send = createMcpSession(allowBuild, async () => ({}));
    await send(request("initialize"));
    expect(JSON.stringify(await send(request("tools/list")))).not.toContain("start_local");
    expect(await send(tool("start_local", {}))).toMatchObject({ error: { code: -32602 } });
  }
  const send = createMcpSession(false, async () => ({}), new LocalSession("."));
  await send(request("initialize"));
  const names = JSON.stringify(await send(request("tools/list")));
  expect(names).toContain("create_local");
  expect(names).not.toContain("create_preview");
  for (const input of [tool("start_local", { cwd: "/" }), tool("create_local", { name: "../app" }),
    tool("create_preview", { branch: "demo" }), tool("create_local", { name: "ok", args: "--share" })]) {
    expect(await send(input)).toMatchObject({ error: { code: -32602 } });
  }
  expect(await send(tool("inspect_local", {}))).toMatchObject({ result: {
    content: [{type: "text", text: JSON.stringify({running:false, ready:false})}],
  } });
});

test("local calls require separate consent, fixture identities and bounded arguments", async () => {
  const local = new LocalSession(".");
  const read = createMcpSession(false, async () => ({}), local);
  const run = createMcpSession(false, async () => ({}), local, true);
  for (const send of [read, run]) await send(request("initialize"));
  const args = { path: "tasks:list", identity: "alice", input: {} };
  const names = JSON.stringify(await read(request("tools/list")));
  expect(names).toContain("get_schema");
  for (const name of ["run_query", "run_mutation", "verify_application"]) {
    expect(names).not.toContain(name);
    expect(await read(tool(name, name === "verify_application" ? {} : args))).toMatchObject({ error: { code: -32602 } });
    expect(JSON.stringify(await run(request("tools/list")))).toContain(name);
  }
  for (const invalid of [
    { url: "https://example.org" }, { path: "../app:query" }, { identity: "owner" },
    { identity: "alice", token: "forged" }, { input: [] }, { input: { text: "a".repeat(16385) } },
  ]) {
    expect(await run(tool("run_query", { ...args, ...invalid }))).toMatchObject({ error: { code: -32602 } });
  }
  expect(await run(tool("run_query", args))).toMatchObject({ result: { isError: true } });
});

test("production is opt-in, pins the project and projects safe fields only", async () => {
  const id = "12345678-1234-1234-1234-123456789abc";
  const calls: string[][] = [];
  const invoke = async (argv: string[]) => {
    calls.push(argv);
    return {
      ok: true, secretKey: "SECRET", token: "SECRET", ownerId: "SECRET", handoffUrl: "SECRET",
      url: "https://wrong.invalid/SECRET", backendRelease: id, code: "and_cli_SECRET",
      checks: { SECRET: true, authentication: true }, pending: ["real_sign_in","SECRET"],
      providers: ["email","SECRET"], costs: { plan: "free", monthlyCents: 0, SECRET: true },
      status: "pending", verificationUrl: "https://andromedus.dev/launch/" + id, userCode: "0000-A1F2",
    };
  };
  const off = createMcpSession(true,invoke);
  await off(request("initialize"));
  expect(JSON.stringify(await off(request("tools/list")))).not.toContain("deploy_application");
  expect(await off(tool("deploy_application",{}))).toMatchObject({error:{code:-32602}});
  const send = createMcpSession(false, invoke, undefined, false, true);
  await send(request("initialize"));
  expect(await send(tool("deploy_application",{project:"other"}))).toMatchObject({error:{code:-32602}});
  expect(await send(tool("rollback_release",{release:"--production"}))).toMatchObject({error:{code:-32602}});
  const requestResult=JSON.stringify(await send(tool("request_owner_approval",{})));
  expect(requestResult).toContain("0000-A1F2");
  expect(requestResult).not.toContain("SECRET");
  for (const name of ["get_launch_status","deploy_application","verify_deployment","inspect_costs","list_releases","rollback_release"]) {
    const result=JSON.stringify(await send(tool(name,name==="rollback_release"?{release:id}:{})));
    expect(result).not.toContain("SECRET");
    expect(result).toContain(id);
  }
  expect(calls).toEqual([
    ["launch","--approval-only","--device"],["launch","--status"],["deploy","--production"],
    ["verify","--production"],["costs"],["releases"],["rollback","--confirm",id],
  ]);
});
