import { describe, expect, test } from "bun:test";
import { documentExpiry, closeDocHubs, DOC_HUBS, docHub, documentRequest, openDocument } from "./docs-routes";
import { TIER_LIMIT_PRESETS } from "./limits";
import type { LiveEnv, LiveProjectConfig } from "./types";

const project = {
  id: "p1", slug: "game", tier: "pro", status: "active", limits: TIER_LIMIT_PRESETS.pro,
  authConfig: { mode: "mixed", allowAnonymous: true }, signingSecret: "s", apiKeys: [],
} as unknown as LiveProjectConfig;

function env(reply: (hub: string, path: string, body: any) => Response) {
  const calls: string[] = [];
  const LIVE_DOCS = {
    idFromName: (name: string) => name,
    get: (name: string) => ({
      fetch: async (url: string, init: RequestInit) => {
        const path = new URL(url).pathname;
        calls.push(name + path);
        return reply(name.split(":").pop()!, path, init.body ? JSON.parse(init.body as string) : undefined);
      },
    }),
  };
  return { env: { LIVE_DOCS } as unknown as LiveEnv, calls };
}

describe("document routes", () => {
  test("both kinds of preview expire, permanent and claimed projects survive", () => {
    const expiresAt = new Date(12345).toISOString();
    expect(documentExpiry({isAnonymous:true, expiresAt})).toBe(12345);
    expect(documentExpiry({isAnonymous:false, protectedApp:true, expiresAt})).toBe(12345);
    expect(documentExpiry({isAnonymous:false, protectedApp:true})).toBe(Infinity);
    expect(documentExpiry({isAnonymous:false, expiresAt:null})).toBe(Infinity);
  });
  test("a space stays together and personal documents spread out", () => {
    const hubs = (ids: string[]) => new Set(ids.map(docHub));
    const many = Array.from({ length: 500 }, (_, i) => i);
    expect(hubs(many.map(i => "world/" + i)).size).toBe(1);
    expect(hubs(many.map(i => "user/" + i)).size).toBe(4);
    const spaces = hubs(many.map(i => i + "/state"));
    expect(spaces.size).toBeGreaterThan(50);
    for (const hub of spaces) expect(Number(hub.slice(5))).toBeLessThan(DOC_HUBS);
  });

  test("lists personal documents in order across objects", async () => {
    const ids = Array.from({ length: 20 }, (_, i) => "user/" + String(i).padStart(2, "0"));
    const { env: bound, calls } = env((hub, _path, body) => Response.json({ docs: ids.filter(id => docHub(id) === hub && id > (body.after ?? "")).slice(0, body.limit).map(id => ({ id })) }));
    const page = async (after?: string) => ((await (await documentRequest(bound, project, "list", { space: "user", limit: 7, after })).json()) as { docs: { id: string }[] }).docs.map(doc => doc.id);
    expect(await page()).toEqual(ids.slice(0, 7));
    expect(await page(ids[6])).toEqual(ids.slice(7, 14));
    expect(calls).toHaveLength(8);
    for (const bad of [{}, { space: "a b" }, { space: "a", limit: 0 }, { space: "a", prefix: 1 }])
      await expect(documentRequest(bound, project, "list", bad)).rejects.toThrow();
  });

  test("nothing reaches a document without access", async () => {
    const { env: bound, calls } = env(() => new Response());
    const open = (doc: string, user: string | null) => openDocument(bound, project, new URL("https://x/docs/ws?doc=" + encodeURIComponent(doc)), true, user ? { id: user } : null, null);
    expect((await open("user/ada", "bob")).status).toBe(403);
    expect((await open("world/1", null)).status).toBe(403);
    expect((await open("world", "bob")).status).toBe(400);
    expect(calls).toEqual([]);
    expect((await open("user/bob", "bob")).status).toBe(200);
    expect(calls).toHaveLength(1);
  });

  test("purging reaches every object and reports a failure", async () => {
    const good = env(() => Response.json({ purged: true, closedSockets: 1 }));
    expect(await closeDocHubs(good.env, "p1")).toBe(DOC_HUBS);
    expect(new Set(good.calls).size).toBe(DOC_HUBS);
    const bad = env(hub => hub === "docs-9" ? new Response("{}", { status: 500 }) : Response.json({ closedSockets: 0 }));
    await expect(closeDocHubs(bad.env, "p1")).rejects.toThrow("cleanup failed");
    expect(bad.calls).toHaveLength(DOC_HUBS);
    expect(await closeDocHubs({} as LiveEnv, "p1")).toBe(0);
    await expect(documentRequest({} as LiveEnv, project, "get", { id: "a/b" })).rejects.toThrow("not set up");
  });
});
