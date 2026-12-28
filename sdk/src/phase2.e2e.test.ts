import { afterEach, describe, expect, test } from "bun:test";
import { QueryClient, QueryClientProvider } from "@tanstack/react-query";
import { Window } from "happy-dom";
import { mkdtempSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { act, createElement } from "react";
import { createRoot, type Root } from "react-dom/client";
import { createAndromedusClient } from "./client.js";
import { runCodegen, scaffoldBackendProject } from "./codegen.js";
import { startLocalDevServer } from "./dev-server.js";
import {
  AndromedusProvider,
  anyApi,
  useLiveMutation,
  useLiveQuery,
  type LiveMutationHandle,
} from "./react.js";
import { AndromedusError, type LiveEventMessage } from "./types.js";

let activeDom: Window | null = null;
let activeRoot: Root | null = null;

function setupDom(): HTMLElement {
  const win = new Window({ url: "http://localhost:3000/" });
  activeDom = win;
  (globalThis as Record<string, unknown>).IS_REACT_ACT_ENVIRONMENT = true;
  (globalThis as Record<string, unknown>).window = win;
  (globalThis as Record<string, unknown>).document = win.document;
  (globalThis as Record<string, unknown>).navigator = win.navigator;
  (globalThis as Record<string, unknown>).HTMLElement = win.HTMLElement;
  const container = win.document.createElement("div");
  win.document.body.appendChild(container);
  return container as unknown as HTMLElement;
}

afterEach(async () => {
  if (activeRoot) {
    await act(async () => {
      activeRoot?.unmount();
    });
    activeRoot = null;
  }
  if (activeDom) {
    await activeDom.happyDOM.close();
    activeDom = null;
  }
  delete (globalThis as Record<string, unknown>).window;
  delete (globalThis as Record<string, unknown>).document;
  delete (globalThis as Record<string, unknown>).navigator;
  delete (globalThis as Record<string, unknown>).HTMLElement;
  delete (globalThis as Record<string, unknown>).IS_REACT_ACT_ENVIRONMENT;
});

async function waitFor(predicate: () => boolean, timeoutMs = 5_000): Promise<void> {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    if (predicate()) return;
    await act(async () => {
      await new Promise((r) => setTimeout(r, 25));
    });
  }
  throw new Error(`Timed out after ${timeoutMs}ms waiting for condition.`);
}

describe("Andromedus Phase 2 full-stack E2E (codegen + SQLite dev server + real WS + React hooks)", () => {
  test("auto-invalidates useLiveQuery over real WebSocket on mutation, validates Standard Schema v1, and hot-reloads", async () => {
    const dir = mkdtempSync(join(tmpdir(), "andromedus-phase2-e2e-"));
    try {
      // 1. Scaffold starter backend (`schema.ts`, `tasks.ts`, `_generated/*`)
      const scaffold = scaffoldBackendProject(dir);
      expect(scaffold.createdFiles).toContain("schema.ts");
      expect(scaffold.createdFiles).toContain("tasks.ts");

      // Add a second module with a Zod-like Standard Schema v1 validator & hot-reloadable query
      writeFileSync(
        join(scaffold.functionsDir, "validated.ts"),
        `import { mutation, query } from "./_generated/server";

const zodLikeTaskSchema = {
  "~standard": {
    version: 1 as const,
    vendor: "zod",
    validate(value: unknown) {
      if (!value || typeof value !== "object" || Array.isArray(value)) {
        return { issues: [{ message: "Expected object", path: [] }] };
      }
      const obj = value as Record<string, unknown>;
      if (typeof obj.title !== "string" || obj.title.trim().length < 3) {
        return {
          issues: [{ message: "title must be at least 3 characters", path: ["title"] }],
        };
      }
      if (typeof obj.roomId !== "string" || obj.roomId.length === 0) {
        return {
          issues: [{ message: "roomId is required", path: ["roomId"] }],
        };
      }
      return { value: { title: obj.title.trim(), roomId: obj.roomId } };
    },
  },
};

export const createValidated = mutation({
  args: zodLikeTaskSchema,
  handler: async (ctx, args) => {
    return ctx.db.insert("tasks", {
      title: args.title,
      done: false,
      roomId: args.roomId,
    });
  },
});

export const banner = query({
  args: {},
  handler: async () => "banner-v1",
});
`,
        "utf8",
      );

      const cg = runCodegen(scaffold.functionsDir);
      expect(cg.hasSchema).toBe(true);
      expect(cg.moduleCount).toBe(2);

      // 2. Start real local SQLite dev server with BackendRuntime + watchFunctions
      const reloads: string[] = [];
      const dev = await startLocalDevServer({
        cwd: dir,
        port: 0,
        project: "phase2-e2e",
        storageBackend: "sqlite",
        tickIntervalMs: 0,
        watchFunctions: true,
        onFunctionsReload: (info) => reloads.push(...info.changedFiles),
      });

      const client = createAndromedusClient({
        url: dev.url,
        project: dev.project,
        publishableKey: dev.credentials.publishableKey,
        fetch: globalThis.fetch.bind(globalThis),
        WebSocket: globalThis.WebSocket as any,
        pingIntervalMs: 0,
      });

      const reloadEvents: LiveEventMessage[] = [];
      const unsubReload = client.subscribe("__fn:reload", {
        onEvent: (msg) => reloadEvents.push(msg),
      });

      try {
        expect(dev.backend).not.toBeNull();
        expect(dev.storageBackend).toContain("sqlite");

        // 3. Mount real React tree with QueryClientProvider + AndromedusProvider in happy-dom
        const container = setupDom();
        const queryClient = new QueryClient({
          defaultOptions: {
            queries: {
              retry: false,
              staleTime: 60_000,
            },
          },
        });

        let createTaskHandle: LiveMutationHandle<any, any> | null = null;
        let createValidatedHandle: LiveMutationHandle<any, any> | null = null;

        function TaskBoard() {
          const tasksQuery = useLiveQuery(anyApi.tasks.list, { roomId: "alpha" });
          const bannerQuery = useLiveQuery(anyApi.validated.banner, {});
          const createTask = useLiveMutation(anyApi.tasks.create);
          const createValidated = useLiveMutation(anyApi.validated.createValidated);

          createTaskHandle = createTask;
          createValidatedHandle = createValidated;

          const tasks = Array.isArray(tasksQuery.data)
            ? (tasksQuery.data as Array<{ _id: string; title: string }>)
            : [];

          return createElement(
            "div",
            null,
            createElement("span", { "data-testid": "status" }, tasksQuery.liveStatus),
            createElement("span", { "data-testid": "banner" }, String(bannerQuery.data ?? "")),
            createElement(
              "ul",
              { "data-testid": "tasks" },
              ...tasks.map((t) => createElement("li", { key: t._id }, t.title)),
            ),
          );
        }

        activeRoot = createRoot(container);
        await act(async () => {
          activeRoot!.render(
            createElement(
              QueryClientProvider,
              { client: queryClient },
              createElement(AndromedusProvider, {
                client,
                children: createElement(TaskBoard),
              }),
            ),
          );
        });

        // Wait for initial query + WebSocket connection + table subscription to settle
        await waitFor(
          () =>
            client.getStatus() === "connected" &&
            container.querySelector('[data-testid="banner"]')?.textContent === "banner-v1",
        );
        // Small settle window so server processes the auto-subscribed `__fn:table:tasks` frame
        await act(async () => {
          await new Promise((r) => setTimeout(r, 60));
        });

        expect(container.querySelectorAll('[data-testid="tasks"] li')).toHaveLength(0);

        // 4. Run mutation via useLiveMutation -> automatic __fn:table:tasks WS invalidation updates UI!
        let insertedId: unknown;
        await act(async () => {
          insertedId = await createTaskHandle!({ roomId: "alpha", title: "Ship Phase 2" });
        });
        expect(typeof insertedId).toBe("string");

        await waitFor(() =>
          (container.querySelector('[data-testid="tasks"]')?.textContent ?? "").includes("Ship Phase 2"),
        );
        expect(container.querySelectorAll('[data-testid="tasks"] li')).toHaveLength(1);
        expect(container.querySelector('[data-testid="tasks"] li')?.textContent).toBe("Ship Phase 2");

        // 5. Standard Schema v1 validation: invalid args reject with AndromedusError("invalid")
        let caughtErr: unknown = null;
        await act(async () => {
          try {
            await createValidatedHandle!({ roomId: "alpha", title: "no" });
          } catch (err) {
            caughtErr = err;
          }
        });
        expect(caughtErr).toBeInstanceOf(AndromedusError);
        expect((caughtErr as AndromedusError).code).toBe("invalid");
        expect((caughtErr as AndromedusError).message).toContain("at least 3 characters");

        // Valid Standard Schema v1 args succeed, trim title, and also live-update the UI!
        await act(async () => {
          await createValidatedHandle!({ roomId: "alpha", title: "  Validated Task  " });
        });
        await waitFor(() => container.querySelectorAll('[data-testid="tasks"] li').length === 2);
        const titles = Array.from(container.querySelectorAll('[data-testid="tasks"] li')).map(
          (el) => el.textContent,
        );
        expect(titles).toContain("Ship Phase 2");
        expect(titles).toContain("Validated Task");

        // 6. Hot-reload `validated.ts` on disk -> triggers __fn:reload WS event and live-updates UI banner!
        // Allow the OS watcher to attach before editing, as in dev-functions.test.ts.
        await new Promise((resolve) => setTimeout(resolve, 120));
        writeFileSync(
          join(scaffold.functionsDir, "validated.ts"),
          `import { query } from "./_generated/server";

export const banner = query({
  args: {},
  handler: async () => "banner-v2-hot-reloaded",
});
`,
          "utf8",
        );

        // Wait for the edit itself, even if startup also emitted a reload.
        await waitFor(() => reloads.includes("validated.ts") && reloadEvents.some(event =>
          (event.payload as { changedFiles: string[] }).changedFiles.includes("validated.ts")
        ), 15_000);
        expect(reloadEvents[0]!.topic).toBe("__fn:reload");
        expect(reloadEvents[0]!.event).toBe("functions.reloaded");

        await waitFor(
          () => container.querySelector('[data-testid="banner"]')?.textContent === "banner-v2-hot-reloaded",
          5_000,
        );
      } finally {
        if (activeRoot) {
          await act(async () => {
            activeRoot?.unmount();
          });
          activeRoot = null;
        }
        unsubReload();
        client.disconnect();
        await dev.close();
      }
    } finally {
      rmSync(dir, { recursive: true, force: true });
    }
  }, 25_000);
});
