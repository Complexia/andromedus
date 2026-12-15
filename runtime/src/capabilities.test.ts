import { expect, test } from "bun:test";
import { Database } from "bun:sqlite";
import { provider, type CapabilityRequest } from "./capabilities";
import type { LiveSql } from "./hub-core";

test("provider grants are release, model and handler scoped, failed calls consume the shared daily reservation", async () => {
  const db = new Database(":memory:");
  db.run("CREATE TABLE _live_fn_spend(subject TEXT PRIMARY KEY, day INTEGER,cents INTEGER)");
  const sql = {
    exec: (statement: string, ...values: any[]) => db.query(statement).all(...values),
    transactionSync: (fn: () => unknown) => db.transaction(fn)(),
  } as LiveSql;
  let calls = 0;
  const call = provider({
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
