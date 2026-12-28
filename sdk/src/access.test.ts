import { expect, test } from "bun:test";
import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { createApp } from "./starter.js";
import { testApp, type TestOptions } from "./test.js";
import type { AccessMode } from "./access.js";

type App = Awaited<ReturnType<typeof testApp>>;
async function starter(mode: AccessMode, run: (app: App) => Promise<void>, options: TestOptions = {}) {
  const root = mkdtempSync(join(tmpdir(), "andromedus-test-"));
  try {
    const cwd = createApp(root, "board", "1.0.0", undefined, mode);
    const app = await testApp({ cwd, ...options });
    try { await run(app); } finally { await app.close(); }
  } finally { rmSync(root, { recursive: true, force: true }); }
}

const room = { roomId: "demo" };
for (const mode of ["private", "organization", "admin", "public"] as const) {
  test("starter protects reads, creates, direct updates and deletes for " + mode, () =>
    starter(mode, async app => {
      const alice = await app.asUser("alice", { organizationId: "alpha", roles: ["admin"] });
      const alex = await app.asUser("alex", { organizationId: "alpha" });
      const bob = await app.asUser("bob", { organizationId: "beta" });
      const id = await alice.mutation("tasks:create", { title: "Board", ...room });
      if (mode === "public") {
        await app.anonymous().mutation("tasks:toggle", { id });
        expect(await bob.query("tasks:list", room)).toMatchObject([{ _id: id, done: true }]);
        return;
      }
      for (const denied of [app.anonymous(), await app.asUser("guest", { isAnonymous: true, organizationId: "alpha", roles: ["admin"] })]) {
        await expect(denied.query("tasks:list", room)).rejects.toThrow();
        await expect(denied.mutation("tasks:create", { title: "Denied", ...room })).rejects.toThrow();
      }
      if (mode === "admin") {
        await expect(bob.query("tasks:list", room)).rejects.toMatchObject({ code: "forbidden" });
        await expect(alex.mutation("tasks:create", { title: "Denied", ...room })).rejects.toMatchObject({ code: "forbidden" });
      } else {
        expect(await bob.query("tasks:list", room)).toEqual([]);
        await bob.mutation("tasks:create", { title: "Separate board", ...room });
      }
      await expect(bob.mutation("tasks:toggle", { id })).rejects.toMatchObject({ code: "forbidden" });
      await expect(bob.mutation("tasks:remove", { id })).rejects.toMatchObject({ code: "forbidden" });
      expect(await alice.query("tasks:list", room)).toMatchObject([{ _id: id, done: false, createdBy: "alice" }]);
      const editor = mode === "organization" ? alex : alice;
      await editor.mutation("tasks:toggle", { id });
      expect(await alice.query("tasks:list", room)).toMatchObject([{ _id: id, done: true }]);
      await editor.mutation("tasks:remove", { id });
      expect(await alice.query("tasks:list", room)).toEqual([]);
    }));
}

test("server grants take priority over token claims", () =>
  starter("admin", async app => {
    const admin = await app.asUser("alice");
    const former = await app.asUser("bob", { roles: ["admin"] });
    expect(await admin.query("tasks:list", room)).toEqual([]);
    await expect(former.query("tasks:list", room)).rejects.toMatchObject({ code: "forbidden" });
  }, { functionEnv: { APP_MEMBERSHIPS: JSON.stringify({ alice: { roles: ["admin"] } }) } }));

test("a subscription sees only the viewer's partition", () =>
  starter("private", async app => {
    const alice = await app.asUser("alice");
    const bob = await app.asUser("bob");
    await bob.mutation("tasks:create", { title: "Private", ...room });
    const observed = await new Promise<unknown[]>((resolve, reject) => {
      const frames: unknown[] = [];
      const off = alice.watch("tasks:list", room, value => {
        frames.push(value);
        if (frames.length === 1) void alice.mutation("tasks:create", { title: "My task", ...room }).catch(reject);
        else { off(); resolve(frames); }
      }, reject);
    });
    expect(observed).toMatchObject([[], [{ title: "My task", createdBy: "alice" }]]);
  }));

test("advancing only the scheduler runs deferred work once and uses the fetch fixture", async () => {
  let deliveries = 0;
  await starter("private", async app => {
    const job = await app.server.scheduler.runAfter(60000, "digest", {}, { webhookUrl: "https://fixtures.invalid/digest" });
    expect((await app.runDueWork()).jobsRan).toBe(0);
    const future = Date.now() + 120000;
    expect((await app.runDueWork(future)).jobsRan).toBe(1);
    expect((await app.runDueWork(future)).jobsRan).toBe(0);
    expect((await app.server.scheduler.get(job.id))?.status).toBe("completed");
    expect(deliveries).toBe(1);
  }, { fetch: async () => { deliveries++; return new Response("ok"); } });
});

test("invalid grants and inherited object keys cannot grant access", async () => {
  for (const grants of ["{", "{}", "null"]) {
    await starter("organization", async app => {
      const user = await app.asUser("constructor", { organizationId: "alpha" });
      await expect(user.query("tasks:list", room)).rejects.toMatchObject({ code: "forbidden" });
    }, { functionEnv: { APP_MEMBERSHIPS: grants } });
  }
});
