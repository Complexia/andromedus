import { afterEach, beforeEach, describe, expect, test } from "bun:test";
import { QueryClient, QueryClientProvider } from "@tanstack/react-query";
import { Window } from "happy-dom";
import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import React, { act } from "react";
import { createRoot, type Root } from "react-dom/client";
import { createLiveClient } from "./client.js";
import { runCodegen, scaffoldBackendProject } from "./codegen.js";
import { startLocalDevServer } from "./dev-server.js";
import { anyApi } from "./functions.js";
import {
  createPostgresOutboxRelay,
  createPostgresWalCdcProcessor,
  type PostgresQueryExecutor,
} from "./postgres.js";
import { AndromedusProvider, useLiveMutation, useLiveQuery } from "./react.js";
import { createLiveServer } from "./server.js";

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

// Helpers to encode real Postgres pgoutput v1 binary messages
function concatBytes(...chunks: Uint8Array[]): Uint8Array {
  const total = chunks.reduce((sum, c) => sum + c.byteLength, 0);
  const out = new Uint8Array(total);
  let offset = 0;
  for (const c of chunks) {
    out.set(c, offset);
    offset += c.byteLength;
  }
  return out;
}

const enc = new TextEncoder();

function cstring(s: string): Uint8Array {
  return concatBytes(enc.encode(s), new Uint8Array([0]));
}

function u8(v: number): Uint8Array {
  return new Uint8Array([v]);
}

function u16(v: number): Uint8Array {
  const b = new Uint8Array(2);
  new DataView(b.buffer).setUint16(0, v, false);
  return b;
}

function u32(v: number): Uint8Array {
  const b = new Uint8Array(4);
  new DataView(b.buffer).setUint32(0, v, false);
  return b;
}

function i32(v: number): Uint8Array {
  const b = new Uint8Array(4);
  new DataView(b.buffer).setInt32(0, v, false);
  return b;
}

function u64(v: bigint): Uint8Array {
  const b = new Uint8Array(8);
  new DataView(b.buffer).setBigUint64(0, v, false);
  return b;
}

function encodePgRelation(relId: number, table: string, cols: Array<{ name: string; oid: number }>): Uint8Array {
  const parts: Uint8Array[] = [
    u8("R".charCodeAt(0)),
    u32(relId),
    cstring("public"),
    cstring(table),
    u8("f".charCodeAt(0)), // REPLICA IDENTITY FULL
    u16(cols.length),
  ];
  for (const col of cols) {
    parts.push(u8(0), cstring(col.name), u32(col.oid), i32(-1));
  }
  return concatBytes(...parts);
}

function encodePgTuple(values: Array<string | null>): Uint8Array {
  const parts: Uint8Array[] = [u16(values.length)];
  for (const val of values) {
    if (val === null) {
      parts.push(u8("n".charCodeAt(0)));
    } else {
      const bytes = enc.encode(val);
      parts.push(u8("t".charCodeAt(0)), u32(bytes.byteLength), bytes);
    }
  }
  return concatBytes(...parts);
}

function encodePgBegin(lsn: bigint, xid: number): Uint8Array {
  return concatBytes(u8("B".charCodeAt(0)), u64(lsn), u64(0n), u32(xid));
}

function encodePgCommit(lsn: bigint): Uint8Array {
  return concatBytes(u8("C".charCodeAt(0)), u8(0), u64(lsn), u64(lsn), u64(0n));
}

function encodePgUpdate(relId: number, oldVals: Array<string | null>, newVals: Array<string | null>): Uint8Array {
  return concatBytes(
    u8("U".charCodeAt(0)),
    u32(relId),
    u8("O".charCodeAt(0)),
    encodePgTuple(oldVals),
    u8("N".charCodeAt(0)),
    encodePgTuple(newVals),
  );
}

describe("Andromedus Phase 3 full-stack E2E (zero-refetch row.diff + room isolation + Postgres Outbox & WAL CDC)", () => {
  beforeEach(() => installDom());
  afterEach(() => uninstallDom());

  test("patches React useLiveQuery in place with zero DB re-reads across mutations, Postgres Outbox, and binary pgoutput WAL CDC", async () => {
    const cwd = mkdtempSync(join(tmpdir(), "andromedus-phase3-e2e-"));
    const { functionsDir } = scaffoldBackendProject(cwd);
    runCodegen(functionsDir);

    const server = await startLocalDevServer({
      cwd,
      port: 0,
      functionsDir,
      watchFunctions: false,
      tickIntervalMs: 0,
    });

    const queryFetchCounts = new Map<string, number>();
    const nativeFetch = globalThis.fetch.bind(globalThis);
    const countingFetch: typeof fetch = (async (input: RequestInfo | URL, init?: RequestInit) => {
      const url = typeof input === "string" ? input : input instanceof URL ? input.toString() : input.url;
      if (url.endsWith("/fn/query") && typeof init?.body === "string") {
        const parsed = JSON.parse(init.body) as { path?: string; args?: { roomId?: string } };
        const key = `${parsed.path ?? ""}:${parsed.args?.roomId ?? ""}`;
        queryFetchCounts.set(key, (queryFetchCounts.get(key) ?? 0) + 1);
      }
      return nativeFetch(input, init);
    }) as typeof fetch;

    const client = createLiveClient({
      url: server.url,
      project: server.project,
      publishableKey: server.credentials.publishableKey,
      fetch: countingFetch,
      idleCloseMs: 60_000,
    });

    const liveServer = createLiveServer({
      url: server.url,
      project: server.project,
      secretKey: server.credentials.secretKey,
    });

    const queryClient = new QueryClient({
      defaultOptions: { queries: { retry: false } },
    });

    const container = document.createElement("div");
    document.body.appendChild(container);
    let root: Root | null = null;
    let createTaskFn: ((args: { roomId: string; title: string }) => Promise<string>) | null = null;

    function RoomBoard({ roomId }: { roomId: string }) {
      const { data } = useLiveQuery(anyApi.tasks.list, { roomId });
      const createTask = useLiveMutation(anyApi.tasks.create);
      if (roomId === "room-a") {
        createTaskFn = createTask as unknown as (args: { roomId: string; title: string }) => Promise<string>;
      }
      const titles = Array.isArray(data)
        ? (data as Array<{ title: string }>).map((t) => t.title).join("|")
        : "";
      return React.createElement("div", { "data-room": roomId }, titles);
    }

    try {
      root = createRoot(container);
      await act(async () => {
        root!.render(
          React.createElement(
            QueryClientProvider,
            { client: queryClient },
            React.createElement(AndromedusProvider, {
              client,
              children: [
                React.createElement(RoomBoard, { key: "a", roomId: "room-a" }),
                React.createElement(RoomBoard, { key: "b", roomId: "room-b" }),
              ],
            }),
          ),
        );
      });

      const roomAEl = () => container.querySelector('[data-room="room-a"]')?.textContent ?? "";
      const roomBEl = () => container.querySelector('[data-room="room-b"]')?.textContent ?? "";

      // Wait for initial queries & live WS subscriptions to establish
      await waitFor(
        () =>
          queryFetchCounts.get("tasks:list:room-a") === 1 &&
          queryFetchCounts.get("tasks:list:room-b") === 1 &&
          client.getStatus() === "connected",
      );
      await new Promise((r) => setTimeout(r, 80));

      // 1. Mutation in room-a -> Room A patches IN-PLACE via row.diff (ZERO refetch!), Room B stays untouched
      await act(async () => {
        await createTaskFn!({ roomId: "room-a", title: "Alpha Task" });
      });

      await waitFor(() => roomAEl().includes("Alpha Task"));
      await new Promise((r) => setTimeout(r, 60));
      expect(roomAEl()).toBe("Alpha Task");
      expect(roomBEl()).toBe("");
      expect(queryFetchCounts.get("tasks:list:room-a")).toBe(1); // ZERO DB re-reads!
      expect(queryFetchCounts.get("tasks:list:room-b")).toBe(1); // Room B never woken up!

      // 2. External Postgres Writer via Transactional Outbox Relay -> streams into room-b live!
      const pgOutboxRows: Array<{
        seq: number;
        table_name: string;
        op: "insert" | "update" | "delete";
        row_id: string;
        before_json: Record<string, unknown> | null;
        after_json: Record<string, unknown> | null;
        created_at: string;
        published_at: string | null;
      }> = [
        {
          seq: 101,
          table_name: "tasks",
          op: "insert",
          row_id: "pg_task_1",
          before_json: null,
          after_json: {
            _id: "pg_task_1",
            _creationTime: Date.now() + 50,
            roomId: "room-b",
            title: "From Postgres Outbox",
            done: false,
            createdBy: "rust-worker",
          },
          created_at: new Date().toISOString(),
          published_at: null,
        },
      ];

      const mockPg: PostgresQueryExecutor = {
        async query<Row extends Record<string, unknown> = Record<string, unknown>>(
          sql: string,
          params?: readonly unknown[],
        ) {
          if (/^\s*SELECT\b/i.test(sql)) {
            return { rows: pgOutboxRows.filter((r) => r.published_at === null) as unknown as Row[] };
          }
          if (/^\s*UPDATE\b/i.test(sql)) {
            const seqs = new Set(((params?.[0] as number[] | undefined) ?? []).map(Number));
            for (const row of pgOutboxRows) {
              if (seqs.has(row.seq)) row.published_at = new Date().toISOString();
            }
          }
          return { rows: [] as Row[] };
        },
      };

      const relay = createPostgresOutboxRelay({ db: mockPg, target: liveServer.cdc });
      const flushRes = await relay.flushOnce();
      expect(flushRes.processed).toBe(1);
      expect(pgOutboxRows[0]!.published_at).not.toBeNull();

      await waitFor(() => roomBEl().includes("From Postgres Outbox"));
      expect(roomBEl()).toBe("From Postgres Outbox");
      expect(roomAEl()).toBe("Alpha Task");
      expect(queryFetchCounts.get("tasks:list:room-a")).toBe(1); // ZERO refetches!
      expect(queryFetchCounts.get("tasks:list:room-b")).toBe(1); // ZERO refetches!

      // 3. External Postgres WAL pgoutput binary stream moves pg_task_1 from room-b -> room-a!
      const walProcessor = createPostgresWalCdcProcessor({ target: liveServer.cdc });
      const ts = String(Date.now() + 100);
      await walProcessor.processPgOutput(
        encodePgRelation(42, "tasks", [
          { name: "_id", oid: 25 },
          { name: "_creationTime", oid: 701 },
          { name: "roomId", oid: 25 },
          { name: "title", oid: 25 },
          { name: "done", oid: 16 },
        ]),
      );
      await walProcessor.processPgOutput(encodePgBegin(0x200n, 7));
      await walProcessor.processPgOutput(
        encodePgUpdate(
          42,
          ["pg_task_1", ts, "room-b", "From Postgres Outbox", "f"],
          ["pg_task_1", ts, "room-a", "Moved via WAL CDC", "t"],
        ),
      );
      const walCommit = await walProcessor.processPgOutput(encodePgCommit(0x200n));
      expect(walCommit?.flushed).toBe(true);
      expect(walCommit?.changesCount).toBe(1);

      await waitFor(() => roomAEl().includes("Moved via WAL CDC") && roomBEl() === "");
      // tasks:list uses .order("desc"), so the newer WAL task (Date.now() + 100) sorts first!
      expect(roomAEl()).toBe("Moved via WAL CDC|Alpha Task");
      expect(roomBEl()).toBe("");
      // STILL ZERO extra HTTP refetches on BOTH rooms!
      expect(queryFetchCounts.get("tasks:list:room-a")).toBe(1);
      expect(queryFetchCounts.get("tasks:list:room-b")).toBe(1);

      // 4. Verify live CDC & reactivity telemetry
      const cdcStatus = await liveServer.cdc.status();
      expect(cdcStatus.latestSeq).toBeGreaterThanOrEqual(3);
      expect(cdcStatus.reactivity.activeSubscriptions).toBe(2);
      expect(cdcStatus.reactivity.totalDeltasPushed).toBeGreaterThanOrEqual(4);
      expect(cdcStatus.reactivity.totalSkippedNonMatching).toBeGreaterThanOrEqual(2);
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
