import { updateBudget, type Reservation } from "./payer-budget";
import { expect, test } from "bun:test";
import { Database } from "bun:sqlite";
import { provider, type CapabilityRequest } from "./capabilities";
import type { LiveSql } from "./hub-core";

function ledger() {
  const db = new Database(":memory:");
  db.run("CREATE TABLE _live_fn_spend(subject TEXT PRIMARY KEY, day INTEGER,cents INTEGER)");
  const sql = {
    exec: (statement: string, ...values: any[]) => db.query(statement).all(...values),
    transactionSync: (fn: () => unknown) => db.transaction(fn)(),
  } as LiveSql;
  const hub = {
    idFromName: (id: string) => id,
    get: () => ({ providerBudget: async (req: Reservation) => updateBudget(sql, req, req.day * 86_400_000) }),
  } as unknown as DurableObjectNamespace;
  return { db, sql, hub };
}

test("provider grants are release, model and handler scoped, failed calls consume the shared daily reservation", async () => {
  const { db, sql, hub } = ledger();
  let calls = 0;
  const call = provider({
    LIVE_HUB: hub,
    LIVE_GRANTS: JSON.stringify([
      {
        project: "test",
        release: "r",
        path: "a",
        models: ["one"],
        payer: "trial",
        email: false,
        maxCents: 5,
        subjectCents: 5,
        dailyCents: 10,
      },
    ]),
    LIVE_PROVIDER: {
      fetch: async () =>
        ++calls === 1 ? new Response(null, { status: 503 }) : Response.json({ value: "ok" }),
    } as unknown as Fetcher,
  });
  const req: CapabilityRequest = {
    project: "test",
    release: "r",
    path: "a",
    subject: "alice",
    operation: "ai",
    input: { model: "one", prompt: "test", idempotencyKey: "a" },
  };
  for (const change of [
    { project: "other" },
    { path: "b" },
    { release: "old" },
    { input: { ...req.input, model: "two" } },
  ]) {
    await expect(call(sql, { ...req, ...change }, 0)).rejects.toThrow("unavailable");
  }
  expect(calls).toBe(0);
  await expect(call(sql, req, 0)).rejects.toThrow("rejected");
  await expect(call(sql, req, 0)).rejects.toThrow("budget");
  expect(await call(sql, { ...req, subject: "bob" }, 0)).toBe("ok");
  await expect(call(sql, { ...req, subject: "c" }, 0)).rejects.toThrow("budget");
  expect(await call(sql, req, 24 * 60 * 60 * 1000)).toBe("ok");
  expect(calls).toBe(3);
  db.close();
});

import { sendToAccount } from "./provider-accounts";
test("opt-in provider accounts pin destination, payer, model, recipient and cost ceiling", async () => {
  const accounts = JSON.stringify([
    {
      project: "demo",
      payer: "trial",
      durango: { key: "ai-key", model: "one", ceilingCents: 2 },
      futuremail: {
        key: "mail-key",
        from: "sender@example.invalid",
        recipients: ["test@example.invalid"],
        ceilingCents: 1,
      },
    },
  ]);
  const req: CapabilityRequest = {
    project: "demo",
    operation: "ai",
    subject: "s",
    path: "worker",
    release: "1",
    input: { model: "one", prompt: "text", idempotencyKey: "one\n" },
  };
  const mail: CapabilityRequest = {
    ...req,
    operation: "email",
    input: { to: "test@example.invalid", text: "x", subject: "test", idempotencyKey: "two" },
  };
  const sent: Request[] = [];
  const send = (async (url: string, init: RequestInit) => {
    sent.push(new Request(url, init));
    return Response.json({ id: "mail", choices: [{ message: { content: "summary" } }] });
  }) as typeof fetch;
  for (const bad of [
    { ...req, project: "different" },
    { ...req, input: { ...req.input, model: "two" } },
    { ...mail, input: { ...mail.input, to: "another@example.invalid" } },
  ])
    await expect(sendToAccount(accounts, bad, "trial", 2, send)).rejects.toThrow();
  await expect(sendToAccount(accounts, req, "wrong", 2, send)).rejects.toThrow();
  await expect(sendToAccount(accounts, req, "trial", 1, send)).rejects.toThrow();
  expect(sent.length).toBe(0);
  expect(await sendToAccount(accounts, req, "trial", 2, send)).toBe("summary");
  expect(await sendToAccount(accounts, { ...req, release: "2" }, "trial", 2, send)).toBe("summary");
  expect(await sendToAccount(accounts, mail, "trial", 1, send)).toBe("mail");
  expect(sent[0]!.url).toBe("https://durango.sh/api/v1/chat/completions");
  expect(sent[0]!.redirect).toBe("error");
  expect(sent[0]!.headers.get("idempotency-key")).toBe(sent[1]!.headers.get("idempotency-key"));
  expect(sent[2]!.url).toBe("https://api.futuremail.dev/v1/emails");
  expect(sent[2]!.headers.get("authorization")).toBe("Bearer mail-key");
});

test("a payer ceiling spans projects, refunds confirmed amounts once and retains unknown charges", async () => {
  const shared = ledger(),
    a = ledger(),
    b = ledger();
  const grants = ["a", "b"].map((project) => ({
    project,
    release: "r",
    path: "mail",
    email: true,
    payer: "account",
    maxCents: 5,
    dailyCents: 10,
    subjectCents: 5,
    payerDailyCents: 7,
  }));
  let calls = 0;
  const binding = {
    LIVE_HUB: shared.hub,
    LIVE_PROVIDER: {
      fetch: async () => Response.json({ value: "ok", chargedCents: ++calls === 1 ? 2 : undefined }),
    } as unknown as Fetcher,
  };
  const request: CapabilityRequest = {
    project: "a",
    release: "r",
    path: "mail",
    subject: "a",
    operation: "email",
    input: { to: "address", subject: "test", text: "test", idempotencyKey: "first" },
  };
  const invalid = provider({
    ...binding,
    LIVE_GRANTS: JSON.stringify(grants.map((g) => ({ ...g, payerDailyCents: undefined }))),
  });
  await expect(invalid(a.sql, request, 0)).rejects.toThrow("Inconsistent");
  const call = provider({ ...binding, LIVE_GRANTS: JSON.stringify(grants) });
  const report: number[][] = [];
  await call(a.sql, request, 0, (reserved, charged) => report.push([reserved, charged ?? -1]));
  expect(report).toEqual([
    [5, -1],
    [0, 2],
  ]);
  expect(a.sql.exec("SELECT cents FROM _live_fn_spend")).toEqual([{ cents: 2 }, { cents: 2 }]);
  await call(b.sql, { ...request, project: "b" }, 0);
  await expect(call(a.sql, { ...request, subject: "other" }, 0)).rejects.toThrow("Payer budget");
  expect(calls).toBe(2);
  expect(a.sql.exec("SELECT cents FROM _live_fn_spend WHERE subject='total'")).toEqual([{ cents: 2 }]);
  const item = { id: "pending", payer: "account", maximum: 5, limit: 7, day: 1 };
  expect(updateBudget(shared.sql, item, 86_400_000)).toBe(true);
  expect(updateBudget(shared.sql, { ...item, charged: 1 }, 86_400_000)).toBe(true);
  expect(updateBudget(shared.sql, { ...item, charged: 1 }, 86_400_000)).toBe(false);
  for (const l of [shared, a, b]) l.db.close();
});
