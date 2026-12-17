import { afterEach, beforeEach, describe, expect, test } from "bun:test";
import { QueryClient, QueryClientProvider } from "@tanstack/react-query";
import { Window } from "happy-dom";
import { mkdirSync, mkdtempSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import React, { act } from "react";
import { createRoot, type Root } from "react-dom/client";
import { createLiveClient } from "./client.js";
import { runCodegen } from "./codegen.js";
import { startLocalDevServer } from "./dev-server.js";
import { anyApi } from "./functions.js";
import {
  AndromedusProvider,
  useLiveMutation,
  useLivePaginatedQuery,
  type PaginatedQueryStatus,
} from "./react.js";
import { defineSchema, defineTable } from "./schema.js";
import { createLiveServer } from "./server.js";
import { AndromedusError } from "./types.js";
import { v } from "./values.js";

let happyWindow: Window | null = null;
const originalGlobals = new Map<string, unknown>();

function installDom(): void {
  happyWindow = new Window({ url: "http://localhost:3000" });
  const keys = [
    "window",
    "document",
    "navigator",
    "HTMLElement",
    "Element",
    "Node",
    "MutationObserver",
    "requestAnimationFrame",
    "cancelAnimationFrame",
  ] as const;
  for (const key of keys) {
    originalGlobals.set(key, (globalThis as Record<string, unknown>)[key]);
    (globalThis as Record<string, unknown>)[key] = (happyWindow as unknown as Record<string, unknown>)[key];
  }
  (globalThis as Record<string, unknown>).IS_REACT_ACT_ENVIRONMENT = true;
}

function uninstallDom(): void {
  for (const [key, val] of originalGlobals.entries()) {
    if (val === undefined) {
      delete (globalThis as Record<string, unknown>)[key];
    } else {
      (globalThis as Record<string, unknown>)[key] = val;
    }
  }
  originalGlobals.clear();
  happyWindow?.close();
  happyWindow = null;
}

async function waitFor(predicate: () => boolean, timeoutMs = 4_000): Promise<void> {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    if (predicate()) return;
    await new Promise((r) => setTimeout(r, 15));
  }
  throw new Error(`waitFor timed out after ${timeoutMs}ms`);
}

describe("Andromedus Phase 4 full-stack E2E (optimistic updates, reactive pagination, search/vector, storage, workflows & snapshots)", () => {
  beforeEach(() => installDom());
  afterEach(() => uninstallDom());

  test("exercises all 6 Phase 4 pillars end-to-end against real SQLite dev server, WebSockets, and React hooks", async () => {
    const cwd = mkdtempSync(join(tmpdir(), "andromedus-phase4-e2e-"));
    const functionsDir = join(cwd, "andromedus");
    mkdirSync(functionsDir, { recursive: true });

    writeFileSync(
      join(functionsDir, "schema.ts"),
      `import { defineSchema, defineTable } from "andromedus/schema";
import { v } from "andromedus/values";

export default defineSchema({
  notes: defineTable({
    roomId: v.string(),
    body: v.string(),
    embedding: v.array(v.number()),
    attachmentId: v.optional(v.string()),
  })
    .index("by_room", ["roomId"])
    .searchIndex("by_body", { searchField: "body", filterFields: ["roomId"] })
    .vectorIndex("by_embedding", { vectorField: "embedding", dimensions: 3, filterFields: ["roomId"] }),
});
`,
    );

    writeFileSync(
      join(functionsDir, "notes.ts"),
      `import { v } from "andromedus/values";
import { action, mutation, query } from "./_generated/server";

export const listPaginated = query({
  args: {
    roomId: v.string(),
    cursor: v.optional(v.nullable(v.string())),
    limit: v.optional(v.number()),
  },
  handler: async (ctx, args) => {
    return ctx.db
      .query("notes")
      .withIndex("by_room", (q) => q.eq("roomId", args.roomId))
      .order("asc")
      .paginate({ cursor: args.cursor ?? null, limit: args.limit ?? 2 });
  },
});

export const create = mutation({
  args: {
    roomId: v.string(),
    body: v.string(),
    embedding: v.array(v.number()),
    fail: v.optional(v.boolean()),
  },
  handler: async (ctx, args) => {
    if (args.fail) {
      throw new Error("rejected_by_server");
    }
    return ctx.db.insert("notes", {
      roomId: args.roomId,
      body: args.body,
      embedding: args.embedding,
    });
  },
});

export const searchNotes = query({
  args: { roomId: v.string(), q: v.string() },
  handler: async (ctx, args) => {
    return ctx.db
      .query("notes")
      .withSearchIndex("by_body", (s) => s.search("body", args.q).eq("roomId", args.roomId))
      .take(10);
  },
});

export const similarNotes = query({
  args: { roomId: v.string(), vector: v.array(v.number()) },
  handler: async (ctx, args) => {
    return ctx.db.vectorSearch("notes", "by_embedding", {
      vector: args.vector,
      filter: { roomId: args.roomId },
      limit: 5,
    });
  },
});

export const uploadAsset = action({
  args: { text: v.string() },
  handler: async (ctx, args) => {
    const meta = await ctx.storage.store(args.text, { contentType: "text/plain" });
    const url = await ctx.storage.getUrl(meta.storageId, { expiresInSeconds: 300 });
    return { storageId: meta.storageId, url, sizeBytes: meta.sizeBytes };
  },
});
`,
    );

    runCodegen(functionsDir);

    const dispatchedExternalCalls: Array<{ url: string; body: Record<string, unknown> }> = [];
    const nativeFetch = globalThis.fetch.bind(globalThis);

    const server = await startLocalDevServer({
      cwd,
      port: 0,
      functionsDir,
      watchFunctions: false,
      tickIntervalMs: 0,
      fetch: (async (input: RequestInfo | URL, init?: RequestInit) => {
        const url = typeof input === "string" ? input : input instanceof URL ? input.toString() : input.url;
        if (url.startsWith("https://runner.example.test/")) {
          dispatchedExternalCalls.push({
            url,
            body: JSON.parse(String(init?.body ?? "{}")) as Record<string, unknown>,
          });
          return new Response(JSON.stringify({ accepted: true }), { status: 202 });
        }
        return nativeFetch(input, init);
      }) as typeof fetch,
    });

    const liveServer = createLiveServer({
      url: server.url,
      project: server.project,
      secretKey: server.credentials.secretKey,
    });

    let paginatedFetchCount = 0;
    const countingFetch: typeof fetch = (async (input: RequestInfo | URL, init?: RequestInit) => {
      const url = typeof input === "string" ? input : input instanceof URL ? input.toString() : input.url;
      if (url.endsWith("/fn/query") && typeof init?.body === "string") {
        const parsed = JSON.parse(init.body) as { path?: string };
        if (parsed.path === "notes:listPaginated") paginatedFetchCount += 1;
      }
      return nativeFetch(input, init);
    }) as typeof fetch;

    const client = createLiveClient({
      url: server.url,
      project: server.project,
      publishableKey: server.credentials.publishableKey,
      fetch: countingFetch,
      transport: "http",
      idleCloseMs: 60_000,
    });

    const queryClient = new QueryClient({
      defaultOptions: { queries: { retry: false } },
    });

    const container = document.createElement("div");
    document.body.appendChild(container);
    let root: Root | null = null;

    let loadMoreFn: ((n: number) => void) | null = null;
    let latestStatus: PaginatedQueryStatus = "LoadingFirstPage";
    let createOptimisticFn: ((args: { roomId: string; body: string; embedding: number[]; fail?: boolean }) => Promise<string>) | null = null;

    function NotesFeed() {
      const paginated = useLivePaginatedQuery(
        anyApi.notes.listPaginated,
        { roomId: "alpha" },
        { initialNumItems: 2 },
      );
      const createNote = useLiveMutation(anyApi.notes.create).withOptimisticUpdate(
        (localStore, rawArgs) => {
          const args = rawArgs as { roomId: string; body: string; embedding: number[] };
          localStore.updatePaginatedQuery(anyApi.notes.listPaginated, { roomId: args.roomId }, (pages) => {
            if (pages.length === 0) return pages;
            const optimisticRow = {
              _id: `optimistic_${args.body}`,
              _creationTime: Date.now() + 999_999,
              roomId: args.roomId,
              body: args.body,
              embedding: args.embedding,
            };
            const last = pages[pages.length - 1]!;
            return [
              ...pages.slice(0, -1),
              { ...last, items: [...last.items, optimisticRow] },
            ];
          });
        },
      );

      loadMoreFn = paginated.loadMore;
      latestStatus = paginated.status;
      createOptimisticFn = createNote as unknown as typeof createOptimisticFn;

      const bodies = (paginated.results as Array<{ body: string }>).map((n) => n.body).join("|");
      return React.createElement("div", { "data-testid": "feed" }, bodies);
    }

    try {
      // Seed 3 notes so page 1 has 2 items and page 2 has 1 item
      await liveServer.fn.mutation("notes:create", { roomId: "alpha", body: "realtime sql engine", embedding: [1, 0, 0] });
      await new Promise((r) => setTimeout(r, 5));
      await liveServer.fn.mutation("notes:create", { roomId: "alpha", body: "cloudflare durable objects", embedding: [0, 1, 0] });
      await new Promise((r) => setTimeout(r, 5));
      await liveServer.fn.mutation("notes:create", { roomId: "alpha", body: "vector search embeddings", embedding: [0, 0, 1] });
      await liveServer.fn.mutation("notes:create", { roomId: "beta", body: "realtime sql in beta", embedding: [1, 0, 0] });

      root = createRoot(container);
      await act(async () => {
        root!.render(
          React.createElement(
            QueryClientProvider,
            { client: queryClient },
            React.createElement(AndromedusProvider, {
              client,
              children: React.createElement(NotesFeed),
            }),
          ),
        );
      });

      const feedText = () => container.querySelector('[data-testid="feed"]')?.textContent ?? "";

      // 1. Reactive Cursor Pagination: page 1 -> CanLoadMore -> loadMore -> Exhausted
      await waitFor(() => latestStatus === "CanLoadMore" && client.getStatus() === "connected");
      expect(feedText()).toBe("realtime sql engine|cloudflare durable objects");
      expect(paginatedFetchCount).toBe(1);

      await act(async () => {
        loadMoreFn!(2);
      });
      await waitFor(() => latestStatus === "Exhausted");
      expect(feedText()).toBe("realtime sql engine|cloudflare durable objects|vector search embeddings");
      expect(paginatedFetchCount).toBe(2);

      // 2. Optimistic Update Rollback on Error!
      await act(async () => {
        await expect(
          createOptimisticFn!({ roomId: "alpha", body: "will-rollback", embedding: [0.5, 0.5, 0], fail: true }),
        ).rejects.toThrow();
      });
      // Rolled back cleanly!
      expect(feedText()).toBe("realtime sql engine|cloudflare durable objects|vector search embeddings");

      // 3. Optimistic Update Success + Server Reconciliation!
      await act(async () => {
        await createOptimisticFn!({ roomId: "alpha", body: "optimistic live note", embedding: [0.9, 0.1, 0] });
      });
      await waitFor(
        () =>
          feedText() ===
          "realtime sql engine|cloudflare durable objects|vector search embeddings|optimistic live note",
      );
      expect(feedText()).toBe(
        "realtime sql engine|cloudflare durable objects|vector search embeddings|optimistic live note",
      );

      // 4. Unified Full-Text & Vector Search (isolated to roomId = "alpha"!)
      const ftsHits = (await client.query(anyApi.notes.searchNotes, { roomId: "alpha", q: "realtime sql" })) as Array<{
        body: string;
      }>;
      expect(ftsHits).toHaveLength(1);
      expect(ftsHits[0]!.body).toBe("realtime sql engine");

      const vecHits = (await client.query(anyApi.notes.similarNotes, { roomId: "alpha", vector: [0.95, 0.05, 0] })) as Array<{
        _score: number;
        doc: { roomId: string; body: string };
      }>;
      expect(vecHits.length).toBeGreaterThanOrEqual(2);
      expect(vecHits[0]!.doc.body).toBe("realtime sql engine");
      expect(vecHits[0]!._score).toBeGreaterThan(0.95);
      expect(vecHits.every((h) => h.doc.roomId === "alpha")).toBe(true);

      // 5. Built-In File Storage (ctx.storage in action + signed download URL + multipart upload)
      const uploaded = (await client.action(anyApi.notes.uploadAsset, { text: "hello phase 4 storage" })) as {
        storageId: string;
        url: string;
        sizeBytes: number;
      };
      expect(uploaded.sizeBytes).toBe(21);
      const downloadedRes = await nativeFetch(uploaded.url);
      expect(downloadedRes.status).toBe(200);
      expect(await downloadedRes.text()).toBe("hello phase 4 storage");

      const mp = await liveServer.storage.createMultipart({ contentType: "text/plain" });
      const p1 = await liveServer.storage.uploadPart(mp.uploadId, 1, new TextEncoder().encode("part-1-"));
      const p2 = await liveServer.storage.uploadPart(mp.uploadId, 2, new TextEncoder().encode("part-2"));
      const mpFile = await liveServer.storage.completeMultipart(mp.uploadId, [
        { partNumber: 1, etag: p1.etag },
        { partNumber: 2, etag: p2.etag },
      ]);
      const mpBytes = await liveServer.storage.get(mpFile.storageId);
      expect(new TextDecoder().decode(mpBytes)).toBe("part-1-part-2");

      // 6. Heavy-Compute Workflow External Callback Bridge
      const wf = await liveServer.workflows.create("render-video", { params: { clipId: "c1" } });
      const dispatch = await liveServer.workflows.dispatchExternal(wf.id, "transcode", {
        url: "https://runner.example.test/jobs",
        payload: { resolution: "4k" },
        timeoutMs: 60_000,
      });
      expect(dispatch.status).toBe("waiting_callback");
      expect(dispatchedExternalCalls).toHaveLength(1);
      const cbToken = dispatchedExternalCalls[0]!.body.callbackToken as string;
      const cbUrl = dispatchedExternalCalls[0]!.body.callbackUrl as string;

      // External compute worker calls callbackUrl with ONLY callbackToken (no secretKey!)
      const cbRes = await nativeFetch(cbUrl, {
        method: "POST",
        headers: {
          "content-type": "application/json",
          "X-Andromedus-Callback-Token": cbToken,
        },
        body: JSON.stringify({ ok: true, output: { mp4: "https://cdn.example.test/out.mp4" } }),
      });
      expect(cbRes.status).toBe(200);
      const wfAfter = await liveServer.workflows.get(wf.id);
      const step = wfAfter?.steps.find((s) => s.name === "transcode");
      expect(step?.status).toBe("completed");
      expect(step?.output).toEqual({ mp4: "https://cdn.example.test/out.mp4" });

      // 7. Safer Rollbacks, Schema Compatibility Fencing & Point-in-Time Snapshots
      const snap = await liveServer.snapshots.create("before-wipe");
      expect(snap.rowCount).toBe(5);

      const history = await liveServer.schema.history();
      expect(history.length).toBeGreaterThanOrEqual(1);

      // Stale expectedVersion rejected with 409 conflict
      const breakingSchema = defineSchema({
        notes: defineTable({ roomId: v.string() }), // drops body & embedding!
      });
      await expect(
        liveServer.schema.apply(breakingSchema, { expectedVersion: 999 }),
      ).rejects.toBeInstanceOf(AndromedusError);

      // Breaking schema without allowBreaking rejected with 409 conflict
      await expect(
        liveServer.schema.apply(breakingSchema),
      ).rejects.toBeInstanceOf(AndromedusError);

      // Wipe notes table, then restore snapshot!
      await liveServer.db.mutate([{ sql: `DELETE FROM "notes"` }], ["notes"]);
      const afterWipe = await liveServer.db.query(`SELECT COUNT(*) AS cnt FROM "notes"`);
      expect(Number(afterWipe.rows[0]?.cnt ?? 0)).toBe(0);

      const restored = await liveServer.snapshots.restore(snap.id);
      expect(restored.ok).toBe(true);
      expect(restored.restoredRows).toBe(5);
      const afterRestore = await liveServer.db.query(`SELECT COUNT(*) AS cnt FROM "notes"`);
      expect(Number(afterRestore.rows[0]?.cnt ?? 0)).toBe(5);
    } finally {
      if (root) {
        await act(async () => {
          root!.unmount();
        });
      }
      client.disconnect();
      queryClient.clear();
      await server.close();
      rmSync(cwd, { recursive: true, force: true });
    }
  });
});
