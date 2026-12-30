import { afterEach, describe, expect, test } from "bun:test";
import { onlineManager, QueryClient, QueryClientProvider } from "@tanstack/react-query";
import { Window } from "happy-dom";
import { act, StrictMode, useLayoutEffect, useState } from "react";
import { createRoot, type Root } from "react-dom/client";
import { renderToStaticMarkup } from "react-dom/server";
import {
  AndromedusProvider,
  AndromedusClient,
  DurangoSignInButton,
  useUser, SignIn, UserButton,
  DurangoLiveProvider,
  anyApi,
  makeFunctionReference,
  useJob,
  useLiveAction,
  useLiveAuth,
  useLiveEvent,
  useLiveMutation,
  useLivePaginatedQuery,
  useLiveQuery, useLiveSnapshot,
  useLiveStatus,
  useLiveClient,
  usePresence,
  useLiveDoc,
  type ClientFetchLike,
  type LiveActionHandle,
  type LiveMutationHandle,
  type PaginateResult,
  type UseLivePaginatedQueryResult,
} from "./react.js";
import { ROW_DIFF_EVENT, type QueryReactivitySpec } from "./reactivity.js";
import { startLocalDevServer } from "./dev-server.js";
import { createLiveServer } from "./server.js";
import { AndromedusError } from "./types.js";
import type {
  LiveEventMessage,
  ServerLiveMessage,
  WebSocketCloseEventLike,
  WebSocketConstructorOptions,
  WebSocketLike,
  WebSocketMessageEventLike,
} from "./types.js";

class MockReactWebSocket implements WebSocketLike {
  static instances: MockReactWebSocket[] = [];
  readonly url: string;
  readonly protocols?: string | string[];
  readonly options?: WebSocketConstructorOptions;
  readyState = 0;
  readonly sent: string[] = [];

  private readonly openListeners = new Set<() => void>();
  private readonly messageListeners = new Set<(e: WebSocketMessageEventLike) => void>();
  private readonly closeListeners = new Set<(e: WebSocketCloseEventLike) => void>();
  private readonly errorListeners = new Set<(e: unknown) => void>();

  constructor(
    url: string,
    protocols?: string | string[],
    options?: WebSocketConstructorOptions,
  ) {
    this.url = url;
    this.protocols = protocols;
    this.options = options;
    MockReactWebSocket.instances.push(this);
  }

  addEventListener(type: "open", listener: () => void): void;
  addEventListener(type: "message", listener: (e: WebSocketMessageEventLike) => void): void;
  addEventListener(type: "close", listener: (e: WebSocketCloseEventLike) => void): void;
  addEventListener(type: "error", listener: (e: unknown) => void): void;
  addEventListener(type: string, listener: (...args: any[]) => void): void {
    if (type === "open") this.openListeners.add(listener);
    else if (type === "message") this.messageListeners.add(listener);
    else if (type === "close") this.closeListeners.add(listener);
    else if (type === "error") this.errorListeners.add(listener);
  }

  send(data: string): void {
    this.sent.push(data);
  }

  close(code?: number, reason?: string): void {
    if (this.readyState === 3) return;
    this.readyState = 3;
    for (const fn of this.closeListeners) fn({ code, reason, wasClean: true });
  }

  simulateOpen(): void {
    this.readyState = 1;
    for (const fn of this.openListeners) fn();
  }

  simulateServerMessage(msg: ServerLiveMessage): void {
    const data = JSON.stringify(msg);
    for (const fn of this.messageListeners) fn({ data });
  }

  sentJson(): unknown[] {
    return this.sent.filter((s) => s !== "ping").map((s) => JSON.parse(s));
  }
}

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
  MockReactWebSocket.instances = [];
});

async function flushUpdates(): Promise<void> {
  await new Promise((r) => setTimeout(r, 15));
}

describe("React hooks & SSR", () => {
  test("SSR renders cleanly from prefetched QueryClient with zero WebSockets opened", () => {
    MockReactWebSocket.instances = [];
    const queryClient = new QueryClient();
    queryClient.setQueryData(["todos"], [{ id: "1", title: "SSR item" }]);

    function Page() {
      const status = useLiveStatus();
      const auth = useLiveAuth();
      const q = useLiveQuery<{ id: string; title: string }[]>({
        queryKey: ["todos"],
        queryFn: async () => [{ id: "1", title: "Fetched" }],
        topic: "todos:global",
      });
      const presence = usePresence("room:1", { typing: false });
      useLiveEvent("alerts", () => {});

      return (
        <div>
          <span data-status={status}>{status}</span>
          <span data-auth={String(auth.authenticated)}>{auth.user?.name ?? "anon"}</span>
          <span data-count={presence.count}>{q.data?.[0]?.title ?? "empty"}</span>
        </div>
      );
    }

    const html = renderToStaticMarkup(
      <QueryClientProvider client={queryClient}>
        <DurangoLiveProvider
          url="https://live.durango.sh"
          project="ssr-app"
          WebSocket={MockReactWebSocket}
          pingIntervalMs={0}
        >
          <Page />
        </DurangoLiveProvider>
      </QueryClientProvider>,
    );

    expect(html).toContain("idle");
    expect(html).toContain("anon");
    expect(html).toContain("SSR item");
    // Critical SSR invariant: no WebSocket was ever instantiated on the server!
    expect(MockReactWebSocket.instances).toHaveLength(0);
  });

  test("useLiveQuery patches cache with direct deltas (zero refetches) and refetches on invalidate & resync", async () => {
    const container = setupDom();
    const queryClient = new QueryClient({
      defaultOptions: { queries: { retry: false, staleTime: 60_000 } },
    });

    let fetchCount = 0;
    const serverItems = [{ id: "1", title: "Initial" }];

    function TodoView() {
      const q = useLiveQuery<{ id: string; title: string }[]>({
        queryKey: ["todos", "org_7"],
        queryFn: async () => {
          fetchCount += 1;
          return [...serverItems];
        },
        topic: "todos:org_7",
        shardKey: "org_7",
        onEvent: (prev, msg) => {
          if (msg.event === "todo.added" && prev) {
            return [...prev, msg.payload as { id: string; title: string }];
          }
          return undefined;
        },
      });
      return (
        <div id="out">
          {q.liveStatus}|{(q.data ?? []).map((x) => x.title).join(",")}
        </div>
      );
    }

    activeRoot = createRoot(container);
    await act(async () => {
      activeRoot!.render(
        <QueryClientProvider client={queryClient}>
          <DurangoLiveProvider
            url="https://live.durango.sh"
            project="demo"
            WebSocket={MockReactWebSocket}
            lifecycle={{ subscribe: () => () => {} }}
            pingIntervalMs={0}
            idleCloseMs={50}
          >
            <TodoView />
          </DurangoLiveProvider>
        </QueryClientProvider>,
      );
      await flushUpdates();
    });

    expect(fetchCount).toBe(1);
    expect(MockReactWebSocket.instances).toHaveLength(1);
    const ws = MockReactWebSocket.instances[0]!;
    expect(ws.url).toBe("wss://live.durango.sh/v1/projects/demo/ws?shardKey=org_7");

    await act(async () => {
      ws.simulateOpen();
      await flushUpdates();
    });
    expect(container.textContent).toBe("connected|Initial");

    // 1. Direct delta patches TanStack Query cache with ZERO extra queryFn calls!
    await act(async () => {
      ws.simulateServerMessage({
        type: "event",
        topic: "todos:org_7",
        seq: 1,
        kind: "delta",
        event: "todo.added",
        payload: { id: "2", title: "Delta Item" },
        ts: Date.now(),
      });
      await flushUpdates();
    });
    expect(fetchCount).toBe(1); // Zero DB reads!
    expect(container.textContent).toBe("connected|Initial,Delta Item");

    // 2. Invalidation event triggers automatic refetch
    serverItems.push({ id: "2", title: "Delta Item" }, { id: "3", title: "Refetched" });
    await act(async () => {
      ws.simulateServerMessage({
        type: "event",
        topic: "todos:org_7",
        seq: 2,
        kind: "invalidate",
        event: "invalidate",
        payload: null,
        ts: Date.now(),
      });
      await flushUpdates();
    });
    expect(fetchCount).toBe(2);
    expect(container.textContent).toBe("connected|Initial,Delta Item,Refetched");

    // 3. Resync also triggers refetch
    serverItems.push({ id: "4", title: "After Resync" });
    await act(async () => {
      ws.simulateServerMessage({ type: "resync", topic: "todos:org_7", seq: 50 });
      await flushUpdates();
    });
    expect(fetchCount).toBe(3);
    expect(container.textContent).toBe("connected|Initial,Delta Item,Refetched,After Resync");
  });

  test("useLiveAuth, usePresence, useLiveEvent, and in-band token prop updates work seamlessly", async () => {
    const container = setupDom();
    const receivedEvents: LiveEventMessage[] = [];
    let setExternalToken!: (tok: string) => void;

    function Room() {
      const auth = useLiveAuth();
      const { peers, count } = usePresence("doc:5", { cursor: 1 });
      useLiveEvent("doc:5", (ev) => receivedEvents.push(ev));

      return (
        <div id="room">
          {auth.authenticated ? auth.user?.name : "guest"}|{count}|{peers.map((p) => p.name).join(",")}
        </div>
      );
    }

    function Harness() {
      const [token, setToken] = useState("jwt-1");
      setExternalToken = setToken;
      return (
        <DurangoLiveProvider
          url="https://live.durango.sh"
          project="collab"
          token={token}
          WebSocket={MockReactWebSocket}
          lifecycle={{ subscribe: () => () => {} }}
          pingIntervalMs={0}
        >
          <Room />
        </DurangoLiveProvider>
      );
    }

    activeRoot = createRoot(container);
    await act(async () => {
      activeRoot!.render(<Harness />);
      await flushUpdates();
    });

    expect(MockReactWebSocket.instances).toHaveLength(1);
    const ws = MockReactWebSocket.instances[0]!;

    await act(async () => {
      ws.simulateOpen();
      ws.simulateServerMessage({
        type: "hello",
        connId: "c1",
        project: "collab",
        hub: "global",
        user: { id: "u1", name: "Ada" },
        expiresAt: Date.now() + 600_000,
      });
      ws.simulateServerMessage({
        type: "presence",
        topic: "doc:5",
        peers: [{ id: "p1", userId: "u1", name: "Ada", data: { cursor: 1 }, updatedAt: 1 }],
      });
      ws.simulateServerMessage({
        type: "event",
        topic: "doc:5",
        seq: 1,
        kind: "delta",
        event: "ping",
        payload: { hello: true },
        ts: 1,
      });
      await flushUpdates();
    });

    expect(container.textContent).toBe("Ada|1|Ada");
    expect(receivedEvents).toHaveLength(1);

    // Updating `token` prop on DurangoLiveProvider refreshes auth in-band WITHOUT reconnecting!
    await act(async () => {
      setExternalToken("jwt-2");
      await flushUpdates();
    });

    expect(MockReactWebSocket.instances).toHaveLength(1);
    expect(ws.sentJson().at(-1)).toEqual({ type: "auth", token: "jwt-2" });

    await act(async () => {
      ws.simulateServerMessage({
        type: "auth_ok",
        user: { id: "u1", name: "Ada v2" },
        expiresAt: Date.now() + 900_000,
      });
      await flushUpdates();
    });

    expect(container.textContent).toBe("Ada v2|1|Ada");
  });

  test("Phase 2 useLiveQuery(fnRef, args) fetches via RPC, auto-subscribes to __fn:table:* & __fn:reload, and refetches on invalidation", async () => {
    const container = setupDom();
    const queryClient = new QueryClient({
      defaultOptions: { queries: { retry: false, staleTime: 60_000 } },
    });

    const listTasks = makeFunctionReference<
      "query",
      { roomId: string },
      Array<{ _id: string; title: string }>
    >("tasks:list");

    const tasksState = [{ _id: "t1", title: "Alpha" }];
    let rpcCalls = 0;
    const mockFetch: ClientFetchLike = async (input, init) => {
      const url = typeof input === "string" ? input : input instanceof URL ? input.toString() : input.url;
      const body = typeof init?.body === "string" ? JSON.parse(init.body) : {};
      expect(url).toContain("/fn/query");
      expect(body.path).toBe("tasks:list");
      expect(body.args).toEqual({ roomId: "r1" });
      rpcCalls += 1;
      return new Response(
        JSON.stringify({ value: [...tasksState], tables: ["tasks"] }),
        { status: 200, headers: { "content-type": "application/json" } },
      );
    };

    function TaskList() {
      const q = useLiveQuery(listTasks, { roomId: "r1" });
      return (
        <div id="tasks">
          {q.liveStatus}|{(q.data ?? []).map((t) => t.title).join(",")}
        </div>
      );
    }

    activeRoot = createRoot(container);
    await act(async () => {
      activeRoot!.render(
        <QueryClientProvider client={queryClient}>
          <AndromedusProvider
            url="https://api.andromedus.dev"
            project="demo"
            publishableKey="and_pub_1"
            WebSocket={MockReactWebSocket}
            fetch={mockFetch}
            lifecycle={{ subscribe: () => () => {} }}
            pingIntervalMs={0}
            idleCloseMs={0}
          >
            <TaskList />
          </AndromedusProvider>
        </QueryClientProvider>,
      );
      await flushUpdates();
    });

    expect(rpcCalls).toBe(1);
    expect(MockReactWebSocket.instances).toHaveLength(1);
    const ws = MockReactWebSocket.instances[0]!;

    await act(async () => {
      ws.simulateOpen();
      await flushUpdates();
    });

    expect(container.textContent).toBe("connected|Alpha");
    const subscribedTopics = (ws.sentJson() as Array<{ type: string; topic?: string }>)
      .filter((m) => m.type === "subscribe")
      .map((m) => m.topic);
    expect(subscribedTopics).toContain("__fn:reload");
    expect(subscribedTopics).toContain("__fn:table:tasks");

    // Server invalidation on __fn:table:tasks triggers automatic refetch!
    tasksState.push({ _id: "t2", title: "Beta" });
    await act(async () => {
      ws.simulateServerMessage({
        type: "event",
        topic: "__fn:table:tasks",
        seq: 1,
        kind: "invalidate",
        event: "invalidate",
        payload: null,
        ts: Date.now(),
      });
      await flushUpdates();
    });

    expect(rpcCalls).toBe(2);
    expect(container.textContent).toBe("connected|Alpha,Beta");

    // Hot-reload invalidation on __fn:reload also refetches
    tasksState.push({ _id: "t3", title: "Gamma" });
    await act(async () => {
      ws.simulateServerMessage({
        type: "event",
        topic: "__fn:reload",
        seq: 1,
        kind: "invalidate",
        event: "reload",
        payload: null,
        ts: Date.now(),
      });
      await flushUpdates();
    });

    expect(rpcCalls).toBe(3);
    expect(container.textContent).toBe("connected|Alpha,Beta,Gamma");
  });

  test('Phase 2 useLiveQuery(fnRef, "skip") skips fetch and WebSocket subscription cleanly', async () => {
    const container = setupDom();
    const queryClient = new QueryClient({
      defaultOptions: { queries: { retry: false } },
    });

    const listTasks = makeFunctionReference<
      "query",
      { roomId: string },
      Array<{ _id: string; title: string }>
    >("tasks:list");

    let rpcCalls = 0;
    const mockFetch: ClientFetchLike = async () => {
      rpcCalls += 1;
      return new Response(JSON.stringify({ value: [], tables: ["tasks"] }), {
        status: 200,
        headers: { "content-type": "application/json" },
      });
    };

    function SkippedView() {
      const q = useLiveQuery(listTasks, "skip");
      return (
        <div id="skipped">
          {q.fetchStatus}|{q.data === undefined ? "none" : "has"}
        </div>
      );
    }

    activeRoot = createRoot(container);
    await act(async () => {
      activeRoot!.render(
        <QueryClientProvider client={queryClient}>
          <AndromedusProvider
            url="https://api.andromedus.dev"
            project="demo"
            WebSocket={MockReactWebSocket}
            fetch={mockFetch}
            lifecycle={{ subscribe: () => () => {} }}
            pingIntervalMs={0}
          >
            <SkippedView />
          </AndromedusProvider>
        </QueryClientProvider>,
      );
      await flushUpdates();
    });

    expect(rpcCalls).toBe(0);
    expect(MockReactWebSocket.instances).toHaveLength(0);
    expect(container.textContent).toBe("idle|none");
  });

  test("Phase 2 useLiveMutation and useLiveAction support direct await, .mutate(), isPending, error, and reset()", async () => {
    const container = setupDom();
    const queryClient = new QueryClient();

    const createTaskRef = makeFunctionReference<"mutation", { title: string }, { _id: string }>(
      "tasks:create",
    );
    const summarizeRef = makeFunctionReference<"action", { id: string }, { summary: string }>(
      "ai:summarize",
    );

    let failNextMutation = false;
    let resolveDeferred: ((res: Response) => void) | null = null;
    const mockFetch: ClientFetchLike = async (input, init) => {
      const url = typeof input === "string" ? input : input instanceof URL ? input.toString() : input.url;
      const body = typeof init?.body === "string" ? JSON.parse(init.body) : {};

      if (url.includes("/fn/mutation")) {
        if (failNextMutation) {
          failNextMutation = false;
          return new Response(
            JSON.stringify({ error: "invalid", message: "Title cannot be empty" }),
            { status: 400, headers: { "content-type": "application/json" } },
          );
        }
        if (body.args?.title === "Deferred") {
          return new Promise<Response>((resolve) => {
            resolveDeferred = resolve;
          });
        }
        return new Response(JSON.stringify({ value: { _id: `id_${body.args?.title}` } }), {
          status: 200,
          headers: { "content-type": "application/json" },
        });
      }

      if (url.includes("/fn/action")) {
        return new Response(
          JSON.stringify({ value: { summary: `Summary of ${body.args?.id}` } }),
          { status: 200, headers: { "content-type": "application/json" } },
        );
      }

      return new Response("Not found", { status: 404 });
    };

    const hookEvents: string[] = [];
    let latestMut!: LiveMutationHandle<{ title: string }, { _id: string }>;
    let latestAct!: LiveActionHandle<{ id: string }, { summary: string }>;

    function Controls() {
      const createTask = useLiveMutation(createTaskRef, {
        onSuccess: (data) => {
          hookEvents.push(`success:${data._id}`);
        },
        onError: (err) => {
          hookEvents.push(`error:${err.code}`);
        },
        onSettled: () => {
          hookEvents.push("settled");
        },
      });
      const summarize = useLiveAction(summarizeRef);
      latestMut = createTask;
      latestAct = summarize;

      return (
        <div id="ctrl">
          {String(createTask.isPending)}|{createTask.data?._id ?? "none"}|
          {createTask.error?.message ?? "ok"}|{summarize.data?.summary ?? "no-sum"}
        </div>
      );
    }

    activeRoot = createRoot(container);
    await act(async () => {
      activeRoot!.render(
        <QueryClientProvider client={queryClient}>
          <AndromedusProvider
            url="https://api.andromedus.dev"
            project="demo"
            WebSocket={MockReactWebSocket}
            fetch={mockFetch}
            lifecycle={{ subscribe: () => () => {} }}
            pingIntervalMs={0}
          >
            <Controls />
          </AndromedusProvider>
        </QueryClientProvider>,
      );
      await flushUpdates();
    });

    expect(container.textContent).toBe("false|none|ok|no-sum");

    // 1. Convex-style direct await
    let created!: { _id: string };
    await act(async () => {
      created = await latestMut({ title: "First" });
    });
    expect(created).toEqual({ _id: "id_First" });
    expect(container.textContent).toBe("false|id_First|ok|no-sum");
    expect(hookEvents).toEqual(["success:id_First", "settled"]);

    // 2. TanStack-style .mutate() with pending state
    await act(async () => {
      latestMut.mutate({ title: "Deferred" });
      await flushUpdates();
    });
    expect(latestMut.isPending).toBe(true);
    expect(container.textContent).toContain("true|");

    await act(async () => {
      resolveDeferred!(
        new Response(JSON.stringify({ value: { _id: "id_Deferred" } }), {
          status: 200,
          headers: { "content-type": "application/json" },
        }),
      );
      await flushUpdates();
    });
    expect(latestMut.isPending).toBe(false);
    expect(latestMut.data).toEqual({ _id: "id_Deferred" });

    // 3. Error handling & reset()
    failNextMutation = true;
    await act(async () => {
      latestMut.mutate({ title: "" });
      await flushUpdates();
    });
    expect(latestMut.error).toBeInstanceOf(AndromedusError);
    expect(latestMut.error?.code).toBe("invalid");
    expect(container.textContent).toContain("Title cannot be empty");
    expect(hookEvents).toContain("error:invalid");

    await act(async () => {
      latestMut.reset();
    });
    expect(latestMut.error).toBeNull();
    expect(latestMut.data).toBeUndefined();

    // 4. useLiveAction direct await
    let summary!: { summary: string };
    await act(async () => {
      summary = await latestAct({ id: "t42" });
    });
    expect(summary).toEqual({ summary: "Summary of t42" });
    expect(container.textContent).toBe("false|none|ok|Summary of t42");
  });

  test("Phase 3 useLiveQuery subscribes to fine-grained __fn:sub:<id> and patches row.diff deltas with zero extra fetches", async () => {
    const container = setupDom();
    const queryClient = new QueryClient({
      defaultOptions: { queries: { retry: false } },
    });

    type TaskRow = { _id: string; _creationTime: number; title: string; roomId?: string };
    let fetchCount = 0;
    const serverTasks: TaskRow[] = [
      { _id: "t1", _creationTime: 10, title: "Initial Task", roomId: "a" },
    ];
    const reactivitySpec: QueryReactivitySpec = {
      subscriptionId: "s_roomA",
      subscriptionTopic: "__fn:sub:s_roomA",
      mode: "row_list",
      table: "tasks",
      order: { field: "_creationTime", direction: "asc" },
      resultCount: 1,
      isDone: true,
      readSet: [
        {
          kind: "scan",
          table: "tasks",
          where: { roomId: "a" },
          resultShape: "list",
        },
      ],
      tables: ["tasks"],
    };

    const mockFetch: ClientFetchLike = async () => {
      fetchCount += 1;
      const rows =
        fetchCount === 1
          ? [...serverTasks]
          : [{ _id: "t3", _creationTime: 30, title: "Refetched Task", roomId: "a" }];
      return new Response(
        JSON.stringify({
          value: rows,
          tables: ["tasks"],
          reactivity: reactivitySpec,
        }),
        { status: 200, headers: { "content-type": "application/json" } },
      );
    };

    function RoomTasks() {
      const q = useLiveQuery(anyApi.tasks.list, { roomId: "a" });
      const items = (q.data ?? []) as TaskRow[];
      return (
        <div id="room-tasks">
          {q.liveStatus}|{items.map((t) => t.title).join(",")}
        </div>
      );
    }

    activeRoot = createRoot(container);
    await act(async () => {
      activeRoot!.render(
        <QueryClientProvider client={queryClient}>
          <AndromedusProvider
            url="https://api.andromedus.dev"
            project="demo"
            WebSocket={MockReactWebSocket}
            fetch={mockFetch}
            lifecycle={{ subscribe: () => () => {} }}
            pingIntervalMs={0}
          >
            <RoomTasks />
          </AndromedusProvider>
        </QueryClientProvider>,
      );
      await flushUpdates();
    });

    const ws = MockReactWebSocket.instances[0]!;
    await act(async () => {
      ws.simulateOpen();
      ws.simulateServerMessage({
        type: "hello",
        connId: "c_p3",
        project: "demo",
        hub: "global",
        user: null,
        expiresAt: null,
      });
      await flushUpdates();
    });

    expect(fetchCount).toBe(1);
    expect(container.textContent).toBe("connected|Initial Task");

    const subscribedTopics = (ws.sentJson() as Array<Record<string, unknown>>)
      .filter((m) => m.type === "subscribe")
      .map((m) => m.topic as string);
    expect(subscribedTopics).toContain("__fn:reload");
    expect(subscribedTopics).toContain("__fn:sub:s_roomA");
    expect(subscribedTopics).not.toContain("__fn:table:tasks");

    // 1. Push a row.diff upsert delta -> updates React UI in-place with ZERO extra fetches!
    await act(async () => {
      ws.simulateServerMessage({
        type: "event",
        topic: "__fn:sub:s_roomA",
        seq: 1,
        kind: "delta",
        event: ROW_DIFF_EVENT,
        payload: {
          table: "tasks",
          mode: "row_list",
          commitSeq: 2,
          ops: [
            {
              op: "upsert",
              id: "t2",
              row: { _id: "t2", _creationTime: 20, title: "Delta Task" },
            },
          ],
        },
        ts: Date.now(),
      });
      await flushUpdates();
    });

    expect(fetchCount).toBe(1);
    expect(container.textContent).toBe("connected|Initial Task,Delta Task");

    // 2. Push a row.diff remove delta -> removes t1 in-place with ZERO extra fetches!
    await act(async () => {
      ws.simulateServerMessage({
        type: "event",
        topic: "__fn:sub:s_roomA",
        seq: 2,
        kind: "delta",
        event: ROW_DIFF_EVENT,
        payload: {
          table: "tasks",
          mode: "row_list",
          commitSeq: 3,
          ops: [{ op: "remove", id: "t1" }],
        },
        ts: Date.now(),
      });
      await flushUpdates();
    });

    expect(fetchCount).toBe(1);
    expect(container.textContent).toBe("connected|Delta Task");

    // 3. Push an invalidate event on __fn:sub:s_roomA -> triggers HTTP refetch!
    await act(async () => {
      ws.simulateServerMessage({
        type: "event",
        topic: "__fn:sub:s_roomA",
        seq: 3,
        kind: "invalidate",
        event: "invalidate",
        payload: null,
        ts: Date.now(),
      });
      await flushUpdates();
    });

    expect(fetchCount).toBe(2);
    expect(container.textContent).toBe("connected|Refetched Task");
  });

  test("Phase 3 useLiveQuery resets reactivitySpec cleanly when args change", async () => {
    const container = setupDom();
    const queryClient = new QueryClient({
      defaultOptions: { queries: { retry: false } },
    });

    type TaskRow = { _id: string; _creationTime: number; title: string };
    const mockFetch: ClientFetchLike = async (_input, init) => {
      const body = JSON.parse(String(init?.body ?? "{}")) as { args?: { roomId?: string } };
      const room = body.args?.roomId ?? "a";
      const spec: QueryReactivitySpec = {
        subscriptionId: `s_room_${room}`,
        subscriptionTopic: `__fn:sub:s_room_${room}`,
        mode: "row_list",
        table: "tasks",
        order: { field: "_creationTime", direction: "asc" },
        readSet: [{ kind: "scan", table: "tasks", where: { roomId: room }, resultShape: "list" }],
        tables: ["tasks"],
      };
      return new Response(
        JSON.stringify({
          value: [{ _id: `t_${room}`, _creationTime: 10, title: `Room ${room}` }],
          tables: ["tasks"],
          reactivity: spec,
        }),
        { status: 200, headers: { "content-type": "application/json" } },
      );
    };

    let setRoomOuter!: (r: string) => void;
    function SwitchableRoom() {
      const [roomId, setRoomId] = useState("a");
      setRoomOuter = setRoomId;
      const q = useLiveQuery(anyApi.tasks.list, { roomId });
      const items = (q.data ?? []) as TaskRow[];
      return <div id="switchable">{items.map((t) => t.title).join(",")}</div>;
    }

    activeRoot = createRoot(container);
    await act(async () => {
      activeRoot!.render(
        <QueryClientProvider client={queryClient}>
          <AndromedusProvider
            url="https://api.andromedus.dev"
            project="demo"
            WebSocket={MockReactWebSocket}
            fetch={mockFetch}
            lifecycle={{ subscribe: () => () => {} }}
            pingIntervalMs={0}
          >
            <SwitchableRoom />
          </AndromedusProvider>
        </QueryClientProvider>,
      );
      await flushUpdates();
    });

    const ws = MockReactWebSocket.instances[0]!;
    await act(async () => {
      ws.simulateOpen();
      await flushUpdates();
    });
    expect(container.textContent).toBe("Room a");

    await act(async () => {
      setRoomOuter("b");
      await flushUpdates();
    });
    expect(container.textContent).toBe("Room b");

    const sent = ws.sentJson() as Array<Record<string, unknown>>;
    const subscribedTopics = sent
      .filter((m) => m.type === "subscribe")
      .map((m) => m.topic as string);
    const unsubscribedTopics = sent
      .filter((m) => m.type === "unsubscribe")
      .map((m) => m.topic as string);
    expect(subscribedTopics).toContain("__fn:sub:s_room_a");
    expect(subscribedTopics).toContain("__fn:sub:s_room_b");
    expect(unsubscribedTopics).toContain("__fn:sub:s_room_a");
  });

  test("Phase 4 useLiveMutation optimisticUpdate + .withOptimisticUpdate(): instant 0ms UI, automatic rollback on error, and reconciliation on success", async () => {
    const container = setupDom();
    const queryClient = new QueryClient({
      defaultOptions: { queries: { retry: false, staleTime: 60_000 } },
    });

    type TaskRow = { _id: string; _creationTime: number; title: string; roomId: string };
    const listTasksRef = makeFunctionReference<"query", { roomId: string }, TaskRow[]>(
      "tasks:list",
    );
    const createTaskRef = makeFunctionReference<
      "mutation",
      { roomId: string; title: string },
      { _id: string }
    >("tasks:create");

    const serverTasks: TaskRow[] = [
      { _id: "t1", _creationTime: 10, title: "Alpha", roomId: "r1" },
    ];
    let queryFetches = 0;
    let pendingResolve: ((res: Response) => void) | null = null;
    const spec: QueryReactivitySpec = {
      subscriptionId: "s_opt_r1",
      subscriptionTopic: "__fn:sub:s_opt_r1",
      mode: "row_list",
      table: "tasks",
      order: { field: "_creationTime", direction: "asc" },
      readSet: [{ kind: "scan", table: "tasks", where: { roomId: "r1" }, resultShape: "list" }],
      tables: ["tasks"],
    };

    const mockFetch: ClientFetchLike = async (input) => {
      const url = typeof input === "string" ? input : input instanceof URL ? input.toString() : input.url;
      if (url.includes("/fn/query")) {
        queryFetches += 1;
        return new Response(
          JSON.stringify({ value: [...serverTasks], tables: ["tasks"], reactivity: spec }),
          { status: 200, headers: { "content-type": "application/json" } },
        );
      }
      if (url.includes("/fn/mutation")) {
        return new Promise<Response>((resolve) => {
          pendingResolve = resolve;
        });
      }
      return new Response("Not found", { status: 404 });
    };

    let optionsMut!: LiveMutationHandle<{ roomId: string; title: string }, { _id: string }>;
    let fluentMut!: LiveMutationHandle<{ roomId: string; title: string }, { _id: string }>;
    let seenAllQueriesCount = 0;

    function Board() {
      const q = useLiveQuery(listTasksRef, { roomId: "r1" });
      const createViaOptions = useLiveMutation(createTaskRef, {
        optimisticUpdate: (store, args) => {
          const all = store.getAllQueries(listTasksRef);
          seenAllQueriesCount = all.length;
          const prev = store.getQuery(listTasksRef, { roomId: args.roomId }) ?? [];
          store.setQuery(listTasksRef, { roomId: args.roomId }, [
            ...prev,
            { _id: "temp_opt", _creationTime: 999, title: `${args.title} (optimistic)`, roomId: args.roomId },
          ]);
        },
      });
      const createViaFluent = useLiveMutation(createTaskRef).withOptimisticUpdate((store, args) => {
        const prev = store.getQuery(listTasksRef, { roomId: args.roomId }) ?? [];
        store.setQuery(listTasksRef, { roomId: args.roomId }, [
          ...prev,
          { _id: "temp_fluent", _creationTime: 1000, title: `${args.title} (fluent)`, roomId: args.roomId },
        ]);
      });

      optionsMut = createViaOptions;
      fluentMut = createViaFluent;

      return <div id="opt">{(q.data ?? []).map((t) => t.title).join(",")}</div>;
    }

    activeRoot = createRoot(container);
    await act(async () => {
      activeRoot!.render(
        <QueryClientProvider client={queryClient}>
          <AndromedusProvider
            url="https://api.andromedus.dev"
            project="demo"
            WebSocket={MockReactWebSocket}
            fetch={mockFetch}
            lifecycle={{ subscribe: () => () => {} }}
            pingIntervalMs={0}
          >
            <Board />
          </AndromedusProvider>
        </QueryClientProvider>,
      );
      await flushUpdates();
    });

    const ws = MockReactWebSocket.instances[0]!;
    await act(async () => {
      ws.simulateOpen();
      await flushUpdates();
    });

    expect(queryFetches).toBe(1);
    expect(container.textContent).toBe("Alpha");

    // 1. Instant 0ms optimistic update -> then automatic rollback on mutation error!
    let failedPromise!: Promise<{ _id: string }>;
    await act(async () => {
      failedPromise = optionsMut({ roomId: "r1", title: "Doomed" });
      await flushUpdates();
    });
    expect(seenAllQueriesCount).toBe(1);
    // UI already shows optimistic row while server request is still pending!
    expect(container.textContent).toBe("Alpha,Doomed (optimistic)");
    expect(queryFetches).toBe(1);

    await act(async () => {
      pendingResolve!(
        new Response(JSON.stringify({ error: "forbidden", message: "Nope" }), {
          status: 403,
          headers: { "content-type": "application/json" },
        }),
      );
      await expect(failedPromise).rejects.toThrow("Nope");
      await flushUpdates();
    });
    // Rolled back automatically to pre-optimistic snapshot with zero extra fetches!
    expect(container.textContent).toBe("Alpha");
    expect(queryFetches).toBe(1);

    // 2. Fluent .withOptimisticUpdate() -> instant UI update, then clean invalidation reconciliation on success
    let okPromise!: Promise<{ _id: string }>;
    await act(async () => {
      okPromise = fluentMut({ roomId: "r1", title: "Beta" });
      await flushUpdates();
    });
    expect(container.textContent).toBe("Alpha,Beta (fluent)");

    serverTasks.push({ _id: "t2", _creationTime: 20, title: "Beta (server)", roomId: "r1" });
    await act(async () => {
      pendingResolve!(
        new Response(JSON.stringify({ value: { _id: "t2" } }), {
          status: 200,
          headers: { "content-type": "application/json" },
        }),
      );
      expect(await okPromise).toEqual({ _id: "t2" });
      await flushUpdates();
    });
    // Reconciled cleanly with authoritative server data via invalidation!
    expect(queryFetches).toBe(2);
    expect(container.textContent).toBe("Alpha,Beta (server)");

    // 3. When an authoritative row.diff arrives while mutation is in flight, no redundant refetch is triggered!
    let diffPromise!: Promise<{ _id: string }>;
    await act(async () => {
      diffPromise = fluentMut({ roomId: "r1", title: "Gamma" });
      await flushUpdates();
    });
    expect(container.textContent).toBe("Alpha,Beta (server),Gamma (fluent)");

    await act(async () => {
      ws.simulateServerMessage({
        type: "event",
        topic: "__fn:sub:s_opt_r1",
        seq: 1,
        kind: "delta",
        event: ROW_DIFF_EVENT,
        payload: {
          table: "tasks",
          mode: "row_list",
          commitSeq: 5,
          ops: [
            { op: "remove", id: "temp_fluent" },
            {
              op: "upsert",
              id: "t3",
              row: { _id: "t3", _creationTime: 30, title: "Gamma (diff)", roomId: "r1" },
            },
          ],
        },
        ts: Date.now(),
      });
      await flushUpdates();
    });

    await act(async () => {
      pendingResolve!(
        new Response(JSON.stringify({ value: { _id: "t3" } }), {
          status: 200,
          headers: { "content-type": "application/json" },
        }),
      );
      await diffPromise;
      await flushUpdates();
    });
    // Zero extra HTTP fetches because server row.diff already updated the touched key!
    expect(queryFetches).toBe(2);
    expect(container.textContent).toBe("Alpha,Beta (server),Gamma (diff)");
  });

  test("Phase 4 useLivePaginatedQuery loads pages, patches row.diff across loaded pages with zero refetches/duplicates, and respects unloaded tail", async () => {
    const container = setupDom();
    const queryClient = new QueryClient({
      defaultOptions: { queries: { retry: false, staleTime: 60_000 } },
    });

    type MsgRow = { _id: string; _creationTime: number; body: string; roomId: string };
    const feedRef = makeFunctionReference<
      "query",
      { roomId: string; cursor?: string | null; limit: number },
      PaginateResult<MsgRow>
    >("messages:feed");

    const spec: QueryReactivitySpec = {
      subscriptionId: "s_feed_r1",
      subscriptionTopic: "__fn:sub:s_feed_r1",
      mode: "row_paginated",
      table: "messages",
      order: { field: "_creationTime", direction: "asc" },
      readSet: [{ kind: "scan", table: "messages", where: { roomId: "r1" }, resultShape: "paginated" }],
      tables: ["messages"],
    };

    const page1Data: PaginateResult<MsgRow> = {
      items: [
        { _id: "m1", _creationTime: 10, body: "One", roomId: "r1" },
        { _id: "m2", _creationTime: 20, body: "Two", roomId: "r1" },
      ],
      nextCursor: "cur_p2",
      isDone: false,
    };
    const page2Data: PaginateResult<MsgRow> = {
      items: [
        { _id: "m3", _creationTime: 30, body: "Three", roomId: "r1" },
        { _id: "m4", _creationTime: 40, body: "Four", roomId: "r1" },
      ],
      nextCursor: null,
      isDone: true,
    };

    let fetchCount = 0;
    const seenArgs: Array<{ cursor: string | null; limit: number }> = [];
    const mockFetch: ClientFetchLike = async (_input, init) => {
      fetchCount += 1;
      const body = JSON.parse(String(init?.body ?? "{}")) as {
        args: { roomId: string; cursor: string | null; limit: number };
      };
      seenArgs.push({ cursor: body.args.cursor, limit: body.args.limit });
      if (body.args.cursor === null) {
        return new Response(
          JSON.stringify({ value: page1Data, tables: ["messages"], reactivity: spec }),
          { status: 200, headers: { "content-type": "application/json" } },
        );
      }
      return new Response(
        JSON.stringify({ value: page2Data, tables: ["messages"] }),
        { status: 200, headers: { "content-type": "application/json" } },
      );
    };

    let latestFeed!: UseLivePaginatedQueryResult<MsgRow>;

    function Feed() {
      const feed = useLivePaginatedQuery(feedRef, { roomId: "r1" }, { initialNumItems: 2 });
      latestFeed = feed;
      return (
        <div id="feed">
          {feed.status}|{feed.results.map((m) => `${m._id}:${m.body}`).join(",")}
        </div>
      );
    }

    activeRoot = createRoot(container);
    await act(async () => {
      activeRoot!.render(
        <QueryClientProvider client={queryClient}>
          <AndromedusProvider
            url="https://api.andromedus.dev"
            project="demo"
            WebSocket={MockReactWebSocket}
            fetch={mockFetch}
            lifecycle={{ subscribe: () => () => {} }}
            pingIntervalMs={0}
          >
            <Feed />
          </AndromedusProvider>
        </QueryClientProvider>,
      );
      await flushUpdates();
    });

    const ws = MockReactWebSocket.instances[0]!;
    await act(async () => {
      ws.simulateOpen();
      await flushUpdates();
    });

    // Page 1 loaded -> CanLoadMore
    expect(fetchCount).toBe(1);
    expect(seenArgs[0]).toEqual({ cursor: null, limit: 2 });
    expect(latestFeed.status).toBe("CanLoadMore");
    expect(latestFeed.isLoading).toBe(false);
    expect(latestFeed.pages).toHaveLength(1);
    expect(container.textContent).toBe("CanLoadMore|m1:One,m2:Two");

    // Insert beyond unloaded tail (creationTime 50 > tail 20 while CanLoadMore) -> IGNORED cleanly!
    await act(async () => {
      ws.simulateServerMessage({
        type: "event",
        topic: "__fn:sub:s_feed_r1",
        seq: 1,
        kind: "delta",
        event: ROW_DIFF_EVENT,
        payload: {
          table: "messages",
          mode: "row_paginated",
          commitSeq: 1,
          ops: [
            {
              op: "upsert",
              id: "m99",
              row: { _id: "m99", _creationTime: 50, body: "BeyondTail", roomId: "r1" },
            },
          ],
        },
        ts: Date.now(),
      });
      await flushUpdates();
    });
    expect(fetchCount).toBe(1);
    expect(container.textContent).toBe("CanLoadMore|m1:One,m2:Two");

    // Load page 2 -> Exhausted
    await act(async () => {
      await latestFeed.loadMore(2);
      await flushUpdates();
    });
    expect(fetchCount).toBe(2);
    expect(seenArgs[1]).toEqual({ cursor: "cur_p2", limit: 2 });
    expect(latestFeed.status).toBe("Exhausted");
    expect(latestFeed.pages).toHaveLength(2);
    expect(container.textContent).toBe("Exhausted|m1:One,m2:Two,m3:Three,m4:Four");

    // Live row.diff: update m2 in page 1, delete m3 in page 2, insert m2b between page 1 & 2, insert m5 at tail (now Exhausted!)
    // ZERO extra HTTP fetches, ZERO duplicates!
    await act(async () => {
      ws.simulateServerMessage({
        type: "event",
        topic: "__fn:sub:s_feed_r1",
        seq: 2,
        kind: "delta",
        event: ROW_DIFF_EVENT,
        payload: {
          table: "messages",
          mode: "row_paginated",
          commitSeq: 2,
          ops: [
            {
              op: "upsert",
              id: "m2",
              row: { _id: "m2", _creationTime: 20, body: "TwoEdited", roomId: "r1" },
            },
            { op: "remove", id: "m3" },
            {
              op: "upsert",
              id: "m2b",
              row: { _id: "m2b", _creationTime: 25, body: "TwoPointFive", roomId: "r1" },
            },
            {
              op: "upsert",
              id: "m5",
              row: { _id: "m5", _creationTime: 50, body: "Five", roomId: "r1" },
            },
          ],
        },
        ts: Date.now(),
      });
      await flushUpdates();
    });

    expect(fetchCount).toBe(2); // Zero extra HTTP fetches!
    expect(latestFeed.results.map((r) => r._id)).toEqual(["m1", "m2", "m2b", "m4", "m5"]);
    expect(new Set(latestFeed.results.map((r) => r._id)).size).toBe(5); // Zero duplicates!
    expect(container.textContent).toBe(
      "Exhausted|m1:One,m2:TwoEdited,m2b:TwoPointFive,m4:Four,m5:Five",
    );

    // Invalidation refreshes BOTH loaded pages sequentially (preserving the user's 2-page window)
    await act(async () => {
      ws.simulateServerMessage({
        type: "event",
        topic: "__fn:sub:s_feed_r1",
        seq: 3,
        kind: "invalidate",
        event: "invalidate",
        payload: null,
        ts: Date.now(),
      });
      await flushUpdates();
    });
    expect(fetchCount).toBe(4); // Re-fetched page 1 + page 2!
    expect(latestFeed.pages).toHaveLength(2);
    expect(container.textContent).toBe("Exhausted|m1:One,m2:Two,m3:Three,m4:Four");
  });

  test("Phase 4 OptimisticLocalStore.updatePaginatedQuery updates and rolls back useLivePaginatedQuery seamlessly", async () => {
    const container = setupDom();
    const queryClient = new QueryClient({
      defaultOptions: { queries: { retry: false, staleTime: 60_000 } },
    });

    type MsgRow = { _id: string; _creationTime: number; body: string; roomId: string };
    const feedRef = makeFunctionReference<
      "query",
      { roomId: string; cursor?: string | null; limit: number },
      PaginateResult<MsgRow>
    >("messages:feed");
    const sendMsgRef = makeFunctionReference<
      "mutation",
      { roomId: string; body: string },
      { _id: string }
    >("messages:send");

    let rejectSend!: (res: Response) => void;
    const mockFetch: ClientFetchLike = async (input) => {
      const url = typeof input === "string" ? input : input instanceof URL ? input.toString() : input.url;
      if (url.includes("/fn/query")) {
        return new Response(
          JSON.stringify({
            value: {
              items: [{ _id: "m1", _creationTime: 10, body: "First", roomId: "r1" }],
              nextCursor: null,
              isDone: true,
            },
            tables: ["messages"],
          }),
          { status: 200, headers: { "content-type": "application/json" } },
        );
      }
      return new Promise<Response>((resolve) => {
        rejectSend = resolve;
      });
    };

    let sendMut!: LiveMutationHandle<{ roomId: string; body: string }, { _id: string }>;
    function PaginatedOptView() {
      const feed = useLivePaginatedQuery(feedRef, { roomId: "r1" }, { initialNumItems: 10 });
      const send = useLiveMutation(sendMsgRef).withOptimisticUpdate((store, args) => {
        store.updatePaginatedQuery(feedRef, { roomId: args.roomId }, (pages) => {
          if (pages.length === 0) return pages;
          const last = pages[pages.length - 1]!;
          return [
            ...pages.slice(0, -1),
            {
              ...last,
              items: [
                ...last.items,
                { _id: "tmp_m", _creationTime: 99, body: args.body, roomId: args.roomId },
              ],
            },
          ];
        });
      });
      sendMut = send;
      return <div id="pag-opt">{feed.results.map((m) => m.body).join(",")}</div>;
    }

    activeRoot = createRoot(container);
    await act(async () => {
      activeRoot!.render(
        <QueryClientProvider client={queryClient}>
          <AndromedusProvider
            url="https://api.andromedus.dev"
            project="demo"
            WebSocket={MockReactWebSocket}
            fetch={mockFetch}
            lifecycle={{ subscribe: () => () => {} }}
            pingIntervalMs={0}
          >
            <PaginatedOptView />
          </AndromedusProvider>
        </QueryClientProvider>,
      );
      await flushUpdates();
    });
    expect(container.textContent).toBe("First");

    let sendPromise!: Promise<{ _id: string }>;
    await act(async () => {
      sendPromise = sendMut({ roomId: "r1", body: "OptimisticMsg" });
      await flushUpdates();
    });
    expect(container.textContent).toBe("First,OptimisticMsg");

    await act(async () => {
      rejectSend(
        new Response(JSON.stringify({ error: "invalid", message: "Too long" }), {
          status: 400,
          headers: { "content-type": "application/json" },
        }),
      );
      await expect(sendPromise).rejects.toThrow("Too long");
      await flushUpdates();
    });
    expect(container.textContent).toBe("First");
  });
});

test("typed caches follow client, auth and shard and replay from the hosted snapshot", async () => {
  const container = setupDom();
  const qc = new QueryClient({ defaultOptions: { queries: { retry: false, staleTime: Infinity } } });
  const ref = makeFunctionReference<"query", {}, string>("profile:get");
  const requests: string[] = [];
  const make = (shardKey: string) => new AndromedusClient({
    url: "https://api.andromedus.dev", project: "demo", token: "secret-a", shardKey,
    WebSocket: MockReactWebSocket, pingIntervalMs: 0, idleCloseMs: 0,
    fetch: async (_, init) => {
      const owner = new Headers(init?.headers).get("authorization") === "Bearer secret-a" ? "a" : "b";
      requests.push(owner);
      return Response.json({ value: owner + shardKey, tables: ["profiles"], tableSeq: { profiles: 0 } });
    },
  });
  const one = make("1"), two = make("2");
  function Profile({ client }: { client: AndromedusClient }) {
    const q = useLiveQuery(ref, {}, { client });
    return <span>{q.data}</span>;
  }
  activeRoot = createRoot(container);
  await act(async () => {
    activeRoot!.render(<QueryClientProvider client={qc}><Profile client={one}/><Profile client={two}/></QueryClientProvider>);
    await flushUpdates();
  });
  await act(flushUpdates);
  expect(container.textContent).toBe("a1a2");
  const ws = MockReactWebSocket.instances[0]!;
  await act(async () => {
    ws.simulateOpen();
    await flushUpdates();
  });
  expect(ws.sentJson()).toContainEqual({ type: "subscribe", topic: "__fn:dirty:profiles", since: 0 });
  await act(async () => {
    const change = one.setToken("secret-b");
    ws.simulateServerMessage({ type: "auth_ok", user: { id: "b" }, expiresAt: null });
    await change;
    await flushUpdates();
  });
  await act(flushUpdates);
  expect(container.textContent).toBe("b1a2");
  expect(requests).toEqual(["a", "a", "b"]);
  expect(JSON.stringify(qc.getQueryCache().getAll().map(q => q.queryKey))).not.toContain("secret-");
});

test("opt-in queue dispatches in order once online and cancels writes on logout", async () => {
  const container = setupDom();
  const qc = new QueryClient();
  const writes: number[] = [];
  const client = new AndromedusClient({
    url: "https://api.andromedus.dev", project: "demo", token: "s1",
    fetch: async (_url, init) => {
      const payload = JSON.parse(String(init?.body));
      writes.push(payload.args.index);
      expect(payload.idempotencyKey).toBeTruthy();
      return Response.json({ value: payload.args.index });
    },
  });
  const save = makeFunctionReference<"mutation", { index: number }, number>("notes:save");
  let mutate!: LiveMutationHandle<{ index: number }, number>;
  function Editor() {
    mutate = useLiveMutation(save, { client, offline: "queue" });
    return <span>{String(mutate.isPending)}</span>;
  }
  activeRoot = createRoot(container);
  try {
    onlineManager.setOnline(false);
    await act(async () => {
      activeRoot!.render(<QueryClientProvider client={qc}><Editor/></QueryClientProvider>);
    });
    let pending!: Promise<number[]>;
    await act(async () => {
      const input = { index: 1 };
      pending = Promise.all([mutate(input), mutate({ index: 2 })]);
      input.index = 44;
      await flushUpdates();
    });
    expect(container.textContent).toBe("true");
    expect(writes).toEqual([]);
    await act(async () => {
      onlineManager.setOnline(true);
      expect(await pending).toEqual([1, 2]);
      onlineManager.setOnline(false);
      const never = mutate({ index: 3 });
      await client.setToken(null);
      await expect(never).rejects.toThrow(/session/i);
      onlineManager.setOnline(true);
    });
    expect(writes).toEqual([1, 2]);
  } finally {
    onlineManager.setOnline(true);
  }
});

test("DurangoSignInButton checks popup identity and state, cancels pending sign-in and expires sessions", async () => {
  const container = setupDom();
  const sessions: Array<string | null> = [];
  let popup!: { closed: boolean; close: () => void };
  let state: string | null = null;
  window.open = ((url: string) => {
    state = new URL(url).searchParams.get("state");
    popup = { closed: false, close() { this.closed = true; } };
    return popup;
  }) as unknown as typeof window.open;
  const click = () => act(async () => { container.querySelector("button")!.click(); });
  const receive = (nonce: string | null, origin = "https://andromedus.dev", source: object = popup) => {
    const event = new activeDom!.MessageEvent("message", {
      origin,
      source: source as any,
      data: { type: "andromedus:session", state: nonce, token: "secret-token", expiresAt: Date.now() + 100 },
    });
    activeDom!.dispatchEvent(event);
  };
  activeRoot = createRoot(container);
  await act(async () => {
    activeRoot!.render(<DurangoSignInButton project="demo" onSession={session => sessions.push(session?.token ?? null)} />);
  });
  await click();
  expect(state).toHaveLength(64);
  expect(container.textContent).toContain("Cancel sign-in");
  await act(async () => {
    receive("incorrect-state");
    receive(state, "https://other.invalid");
    receive(state, "https://andromedus.dev", {});
  });
  expect(sessions).toEqual([]);
  await click();
  expect(popup.closed).toBe(true);
  await click();
  await act(async () => { receive(state); });
  expect(sessions).toEqual(["secret-token"]);
  expect(container.textContent).toContain("Sign out");
  expect(container.textContent).not.toContain("secret-token");
  await click();
  expect(sessions.at(-1)).toBeNull();
  await click();
  await act(async () => { receive(state); });
  await act(async () => { await new Promise(resolve => setTimeout(resolve, 150)); });
  expect(sessions).toEqual(["secret-token", null, "secret-token", null]);
  expect(container.querySelector("[role=status]")?.textContent).toContain("expired");
});

test("a multi-table hosted commit invalidates each affected query once even with multiple observers", async () => {
  const container = setupDom();
  const qc = new QueryClient({ defaultOptions: { queries: { retry: false, staleTime: Infinity } } });
  const counts: string[] = [];
  const client = new AndromedusClient({
    url: "https://api.andromedus.dev", project: "demo", WebSocket: MockReactWebSocket,
    pingIntervalMs: 0, idleCloseMs: 0,
    fetch: async (_, init) => {
      const table = JSON.parse(String(init?.body)).args.table;
      counts.push(table);
      return Response.json({ value: table, tables: [table], tableSeq: { [table]: counts.length > 2 ? 2 : 0 } });
    },
  });
  const ref = makeFunctionReference<"query", {table: string}, string>("tasks:summary");
  function Pane({table}: {table: string}) {
    const q = useLiveQuery(ref, {table}, {client});
    return <span>{q.data}</span>;
  }
  activeRoot = createRoot(container);
  await act(async () => {
    activeRoot!.render(<QueryClientProvider client={qc}>
      <Pane table="users"/><Pane table="users"/><Pane table="notes"/>
    </QueryClientProvider>);
    await flushUpdates();
  });
  const ws = MockReactWebSocket.instances[0]!;
  await act(async () => { ws.simulateOpen(); await flushUpdates(); });
  expect(counts).toEqual(["users","notes"]);
  const dirty = (table: string) => ws.simulateServerMessage({
    type: "event", topic: "__fn:dirty:" + table, seq: 1, kind: "invalidate", event: "invalidate",
    payload: { commitSeq: 42, tables: ["users", "notes"] }, ts: Date.now(),
  });
  await act(async () => { dirty("notes"); await flushUpdates(); });
  expect(counts).toEqual(["users","notes","users","notes"]);
  await act(async () => { dirty("users"); await flushUpdates(); });
  expect(counts).toHaveLength(4);
  const replay = (seq: number) => ws.simulateServerMessage({
    type: "event", topic: "__fn:dirty:users", seq, kind: "invalidate", event: "invalidate",
    payload: { commitSeq: 42 + seq, tables: ["users"] }, ts: Date.now(),
  });
  await act(async () => { replay(2); await flushUpdates(); });
  expect(counts).toHaveLength(4);
  await act(async () => { replay(3); await flushUpdates(); });
  expect(counts).toEqual(["users","notes","users","notes","users"]);
});

test("offline persistence rehydrates only a matching principal and project", async () => {
  const container = setupDom();
  const ref = makeFunctionReference<"query", {}, string>("drafts:latest");
  const storage = window.localStorage;
  let requests = 0;
  const render = async (project: string, scope: string) => {
    const client = new AndromedusClient({
      url: "https://api.andromedus.dev", project, token: "secret-token",
      WebSocket: MockReactWebSocket, pingIntervalMs: 0, idleCloseMs: 0,
      fetch: async () => {
        requests++;
        return Response.json({ value: "draft", tables: ["drafts"] });
      },
    });
    function View() {
      const q = useLiveQuery(ref, {}, { client, persist: { storage, scope } });
      return <span>{q.data ?? "pending"}</span>;
    }
    await act(async () => {
      activeRoot!.render(<QueryClientProvider client={new QueryClient()}><View/></QueryClientProvider>);
      await flushUpdates();
    });
    await act(flushUpdates);
    return container.textContent;
  };
  activeRoot = createRoot(container);
  try {
    expect(await render("app","a")).toBe("draft");
    expect(storage.key(0)).not.toContain("secret-token");
    onlineManager.setOnline(false);
    expect(await render("app","a")).toBe("draft");
    expect(await render("app","b")).toBe("pending");
    expect(await render("app-2","a")).toBe("pending");
    expect(requests).toBe(1);
  } finally {
    await act(async () => { activeRoot?.unmount(); activeRoot = null; onlineManager.setOnline(true); });
  }
});

test("removing an owned provider cancels queued work before reconnection", async () => {
  const container = setupDom();
  const save = makeFunctionReference<"mutation", { index: number }, number>("notes:save");
  let mutate!: LiveMutationHandle<{ index: number }, number>;
  let writes = 0;
  function Editor() {
    mutate = useLiveMutation(save, { offline: "queue" });
    return null;
  }
  activeRoot = createRoot(container);
  try {
    onlineManager.setOnline(false);
    await act(async () => {
      activeRoot!.render(
        <DurangoLiveProvider url="https://api.andromedus.dev" project="demo" token="session"
          fetch={async () => { writes++; return Response.json({ value: 1 }); }}>
          <Editor />
        </DurangoLiveProvider>,
      );
    });
    let completion!: Promise<unknown>;
    await act(async () => {
      completion = mutate({ index: 1 }).catch(err => err);
      await flushUpdates();
    });
    await act(async () => { activeRoot?.unmount(); activeRoot = null; });
    onlineManager.setOnline(true);
    expect((await completion as Error).message).toMatch(/session/i);
    expect(writes).toBe(0);
  } finally {
    onlineManager.setOnline(true);
  }
});

for (const asyncStorage of [false, true]) test("persisted hosted mutations resume by subject, reuse receipts and surface conflicts and expiry, async=" + asyncStorage, async () => {
  const container = setupDom();
  const storage = window.localStorage;
  const ref = makeFunctionReference<"mutation", { index: number }, number>("notes:save");
  const token = (sub: string) => "stub." + btoa(JSON.stringify({ sub })) + ".stub";
  const requests: Array<{ idempotencyKey: string; expectedSubject: string; args: { index: number } }> = [];
  const failures: string[] = [];
  let mutate!: LiveMutationHandle<{ index: number }, number>;
  const adapter = asyncStorage ? {
    getItem: async (k:string) => storage.getItem(k),
    getAllKeys: async () => Object.keys(storage),
    setItem: async (k:string, v:string) => storage.setItem(k,v),
    removeItem: async (k:string) => storage.removeItem(k),
  } : storage;
  function Editor({ userId }: { userId: string }) {
    mutate = useLiveMutation(ref, { offline: { storage: adapter, userId, scope: "tenant", onReplayError: e => failures.push(e.code) } });
    return null;
  }
  const render = async (sub: string, userId = sub) => {
    activeRoot = createRoot(container);
    await act(async () => {
      activeRoot!.render(
        <DurangoLiveProvider url="https://api.andromedus.dev" project="demo" token={token(sub)}
          fetch={async (_url, init) => {
            const payload = JSON.parse(String(init?.body));
            requests.push(payload);
            if (requests.length === 1) throw new Error("Response lost");
            if (payload.args.index === 2) return Response.json({ code: "conflict" }, { status: 409 });
            return Response.json({ value: payload.args.index });
          }}>
          <Editor userId={userId}/>
        </DurangoLiveProvider>,
      );
    });
    await act(flushUpdates);
  };
  const close = async () => {
    await act(async () => { activeRoot?.unmount(); activeRoot = null; });
  };
  try {
    onlineManager.setOnline(false);
    await render("ada");
    const pending: Promise<unknown>[] = [];
    await act(async () => {
      for (const index of [1, 2, 3]) pending.push(mutate({ index }).catch(err => err));
      await flushUpdates();
    });
    expect(storage.length).toBe(3);
    const saved = new Map<number, string>();
    for (let i = 0; i < storage.length; i++) {
      const key = storage.key(i)!;
      const raw = storage.getItem(key)!;
      expect(key + raw).not.toContain(token("ada"));
      const write = JSON.parse(raw);
      saved.set(write.args.index, write.key);
      if (write.args.index === 3) storage.setItem(key, JSON.stringify({ ...write, expiresAt: Date.now() - 1 }));
    }
    await close();
    await Promise.all(pending);
    onlineManager.setOnline(true);
    await render("bob");
    expect(requests).toEqual([]);
    expect(storage.length).toBe(3);
    await close();
    await render("bob", "ada");
    expect(requests).toEqual([]);
    expect(failures).toContain("unauthorized");
    expect(failures).toContain("timeout");
    await close();
    await render("ada");
    await act(async () => { await new Promise(resolve => setTimeout(resolve, 550)); });
    expect(requests.map(r => r.expectedSubject)).toEqual(["ada", "ada", "ada"]);
    expect(requests.map(r => r.idempotencyKey)).toEqual([saved.get(1)!, saved.get(1)!, saved.get(2)!]);
    expect(failures).toContain("conflict");
    expect(storage.length).toBe(0);
  } finally {
    onlineManager.setOnline(true);
  }
});

test("managed sign-in is idle during SSR and restores the browser account only once in StrictMode", async () => {
  const calls: string[] = [];
  const methods = { guest: true, email: true, google: false };
  const fetch: ClientFetchLike = async (input) => {
    const action = String(input).split("/").at(-1)!;
    calls.push(action);
    const session = action === "sign-out" ? null : {
      token: "test-grant", expiresAt: Date.now() + 300000,
      user: { id: "account", name: "Emery", email: "emery@example.com", provider: "email", isAnonymous: false, image: null },
    };
    return Response.json({ methods, session });
  };
  function Profile() {
    const { user } = useUser();
    return user ? <UserButton /> : <SignIn />;
  }
  const app = (
    <StrictMode>
      <AndromedusProvider url="https://edge.example" project="board" publishableKey="public" auth="managed" fetch={fetch}>
        <Profile />
      </AndromedusProvider>
    </StrictMode>
  );
  expect(renderToStaticMarkup(app)).toContain("Checking session");
  expect(calls).toHaveLength(0);
  const container = setupDom();
  activeRoot = createRoot(container);
  await act(async () => { activeRoot!.render(app); });
  expect(container.textContent).toContain("Emery");
  expect(container.innerHTML).not.toContain("test-grant");
  expect(calls).toEqual(["session"]);
  await act(async () => { container.querySelector("button")!.click(); });
  expect(calls).toEqual(["session", "sign-out"]);
  expect(container.textContent).toContain("Email me a code");
  expect(container.textContent).toContain("Continue as guest");
  expect(container.textContent).not.toContain("Google");
  expect(container.textContent).not.toContain("Emery");
  expect(MockReactWebSocket.instances).toHaveLength(0);
});

test("protected sign-in hides guest access and explains guest-only previews", async () => {
  const container = setupDom();
  activeRoot = createRoot(container);
  for (const email of [true, false]) {
    const methods = { guest: true, email, google: false };
    const fetch: ClientFetchLike = async () => Response.json({ methods, session: null });
    await act(async () => {
      activeRoot!.render(
        <AndromedusProvider key={String(email)} url="https://edge.example" project="board"
          publishableKey="public" auth="lazy" fetch={fetch}>
          <SignIn allowGuest={false} />
        </AndromedusProvider>,
      );
    });
    expect(container.textContent).not.toContain("Continue as guest");
    expect(container.textContent).toContain(email ? "Email me a code" : "This app requires an account");
  }
});

test("managed auth rejects a second identity source", () => {
  expect(() => renderToStaticMarkup(
    <AndromedusProvider url="https://edge.example" project="board" publishableKey="public"
      auth="managed" getToken={() => "external"}><SignIn /></AndromedusProvider>,
  )).toThrow("without an external token provider");
});

test("Google can ask for email confirmation with standalone email sign-in off", async () => {
  const container = setupDom();
  const methods = { guest: false, email: false, google: true };
  const email = "member@example.com";
  const challenge = "opaque-google-challenge";
  let submitted: unknown;
  const fetch: ClientFetchLike = async (input, init) => {
    const action = String(input).split("/").at(-1)!;
    if (action === "session") return Response.json({ methods, session: null });
    if (action === "exchange") return Response.json({ methods, session: null, verification: { email, challenge, provider: "google" } });
    if (action === "send-code") {
      expect(JSON.parse(String(init?.body))).toMatchObject({ email, challenge, purpose: "social", turnstile: "widget-proof" });
      return Response.json({ ok: true });
    }
    if (action !== "verify-code") throw new Error("Unexpected action " + action);
    submitted = JSON.parse(String(init?.body));
    return Response.json({ methods, session: {
      token: "grant", expiresAt: Date.now() + 300000,
      user: { id: "member", name: "Taylor", email, provider: "google", isAnonymous: false, image: null },
    } });
  };
  const popup = { closed: false, close() { this.closed = true; }, location: { replace(href: string) {
    const state = new URL(href).searchParams.get("state");
    activeDom!.dispatchEvent(new activeDom!.MessageEvent("message", {
      origin: "https://andromedus.dev", source: popup as any,
      data: { type: "andromedus:challenge", state, code: "widget-proof" },
    }));
  } } };
  window.open = ((href: string) => {
    popup.closed = false;
    if (href === "about:blank") return popup;
    const state = new URL(href).searchParams.get("state");
    queueMicrotask(() => {
      activeDom!.dispatchEvent(new activeDom!.MessageEvent("message", {
        origin: "https://andromedus.dev", source: popup as any,
        data: { type: "andromedus:google", state, code: "d".repeat(64) },
      }));
    });
    return popup;
  }) as unknown as typeof window.open;
  activeRoot = createRoot(container);
  await act(async () => {
    activeRoot!.render(
      <AndromedusProvider url="https://edge.example" project="board" publishableKey="public" auth="managed" fetch={fetch}>
        <SignIn /><UserButton />
      </AndromedusProvider>,
    );
  });
  expect(container.textContent).toContain("Continue with Google");
  expect(container.querySelector("input")).toBeNull();
  await act(async () => { container.querySelector("button")!.click(); });
  expect(container.textContent).toContain("Confirm your email");
  expect(container.textContent).toContain(email);
  expect(container.innerHTML).not.toContain(challenge);
  expect(container.querySelector("input")).toBeNull();
  await act(async () => {
    container.querySelector("button")!.click();
    await new Promise(resolve => setTimeout(resolve, 15));
  });
  expect(container.textContent).toContain("Check your inbox");
  const field = container.querySelector("input")!;
  await act(async () => {
    const set = Object.getOwnPropertyDescriptor(Object.getPrototypeOf(field), "value")!.set!;
    set.call(field, "123456");
    field.dispatchEvent(new window.Event("input", { bubbles: true }));
  });
  await act(async () => {
    container.querySelector("form")!.dispatchEvent(new window.Event("submit", { bubbles: true, cancelable: true }));
  });
  expect(submitted).toEqual({ email, otp: "123456", purpose: "social", challenge });
  expect(container.textContent).toContain("Taylor");
  expect(container.textContent).not.toContain("Confirm your email");
});

test("one snapshot observer replaces balance, history and summary together on replay", async () => {
  const container = setupDom();
  const qc = new QueryClient({ defaultOptions: { queries: { retry: false, staleTime: Infinity } } });
  const seen = new Set<string>();
  let revision = 0;
  const client = new AndromedusClient({
    url: "https://api.andromedus.dev",
    project: "demo",
    WebSocket: MockReactWebSocket,
    pingIntervalMs: 0,
    idleCloseMs: 0,
    fetch: async (_, init) => {
      const payload = JSON.parse(String(init?.body));
      expect(payload.path).toBe("@snapshot");
      expect(payload.args.calls.map((c: { path: string }) => c.path)).toEqual([
        "app:balance",
        "app:history",
        "app:summary",
      ]);
      revision++;
      return Response.json({
        value: { balance: revision, history: [revision], summary: revision },
        tables: ["accounts", "entries"],
        tableSeq: { accounts: revision, entries: revision },
      });
    },
  });
  function View() {
    const { data } = useLiveSnapshot(
      {
        balance: anyApi.app.balance,
        history: makeFunctionReference<"query", {}, number[]>("app:history"),
        summary: anyApi.app.summary,
      },
      { balance: {}, history: {}, summary: {} },
      { client },
    );
    if (data) seen.add([data.balance, data.history[0], data.summary].join("/"));
    return null;
  }
  activeRoot = createRoot(container);
  await act(async () => {
    activeRoot!.render(
      <QueryClientProvider client={qc}>
        <View />
      </QueryClientProvider>,
    );
    await flushUpdates();
  });
  const ws = MockReactWebSocket.instances[0]!;
  await act(async () => {
    ws.simulateOpen();
    await flushUpdates();
  });
  await act(async () => {
    ws.simulateServerMessage({
      type: "event",
      topic: "__fn:dirty:entries",
      seq: 2,
      kind: "invalidate",
      event: "invalidate",
      payload: { commitSeq: 42, tables: ["accounts", "entries"] },
      ts: Date.now(),
    });
    await flushUpdates();
  });
  await act(flushUpdates);
  expect([...seen]).toEqual(["1/1/1", "2/2/2"]);
});

test("skipped and GC'd queries cleanly re-subscribe and receive live updates when un-skipped or remounted", async () => {
  const container = setupDom();
  const qc = new QueryClient({
    defaultOptions: { queries: { retry: false, staleTime: 60_000, gcTime: 0 } },
  });
  const listTasks = makeFunctionReference<
    "query",
    { roomId: string },
    Array<{ _id: string; title: string }>
  >("tasks:list");

  const items = [{ _id: "t1", title: "Initial" }];
  let fetchCount = 0;
  const mockFetch: ClientFetchLike = async () => {
    fetchCount += 1;
    return Response.json({ value: [...items], tables: ["tasks"] });
  };

  let setMode!: (m: "skip" | "active") => void;
  let setEnabledOuter!: (e: boolean) => void;
  function View() {
    const [mode, setM] = useState<"skip" | "active">("skip");
    const [enabled, setE] = useState(false);
    setMode = setM;
    setEnabledOuter = setE;
    const q = useLiveQuery(listTasks, mode === "skip" ? "skip" : { roomId: "r1" }, { enabled });
    return <div id="res">{(q.data ?? []).map((t) => t.title).join(",")}</div>;
  }

  activeRoot = createRoot(container);
  await act(async () => {
    activeRoot!.render(
      <QueryClientProvider client={qc}>
        <AndromedusProvider
          url="https://api.andromedus.dev"
          project="demo"
          WebSocket={MockReactWebSocket}
          fetch={mockFetch}
          lifecycle={{ subscribe: () => () => {} }}
          pingIntervalMs={0}
          idleCloseMs={50}
        >
          <View />
        </AndromedusProvider>
      </QueryClientProvider>,
    );
    await flushUpdates();
  });
  expect(fetchCount).toBe(0);
  expect(MockReactWebSocket.instances).toHaveLength(0);

  // 1. Un-skip & enable -> fetches and subscribes to __fn:table:tasks
  await act(async () => {
    setMode("active");
    setEnabledOuter(true);
    await flushUpdates();
  });
  const ws = MockReactWebSocket.instances[0]!;
  await act(async () => {
    ws.simulateOpen();
    await flushUpdates();
  });
  expect(fetchCount).toBe(1);
  expect(container.textContent).toBe("Initial");

  // 2. Disable + GC the query cache entry while component stays mounted, then re-enable!
  await act(async () => {
    setEnabledOuter(false);
    qc.removeQueries();
    await flushUpdates();
  });
  items.push({ _id: "t2", title: "AfterGC" });
  await act(async () => {
    setEnabledOuter(true);
    await flushUpdates();
  });
  expect(fetchCount).toBe(2);
  expect(container.textContent).toBe("Initial,AfterGC");

  // 3. Live invalidation MUST still reach the re-created query after GC!
  items.push({ _id: "t3", title: "LiveAfterGC" });
  await act(async () => {
    const activeWs = MockReactWebSocket.instances.at(-1)!;
    if (activeWs.readyState !== 1) activeWs.simulateOpen();
    await flushUpdates();
    activeWs.simulateServerMessage({
      type: "event",
      topic: "__fn:table:tasks",
      seq: 1,
      kind: "invalidate",
      event: "invalidate",
      payload: null,
      ts: Date.now(),
    });
    await flushUpdates();
  });
  expect(fetchCount).toBe(3);
  expect(container.textContent).toBe("Initial,AfterGC,LiveAfterGC");
});

test("legacy useLiveQuery continues receiving deltas and invalidations after auth switches", async () => {
  const container = setupDom();
  const qc = new QueryClient({
    defaultOptions: { queries: { retry: false, staleTime: 60_000 } },
  });
  const STABLE_KEY = ["todos", "legacy"] as const;
  let fetchCount = 0;
  const serverItems = [{ id: "1", title: "One" }];

  const client = new AndromedusClient({
    url: "https://live.durango.sh",
    project: "demo",
    token: "jwt-user-a",
    WebSocket: MockReactWebSocket,
    lifecycle: { subscribe: () => () => {} },
    pingIntervalMs: 0,
    idleCloseMs: 0,
  });

  function LegacyTodos() {
    const q = useLiveQuery<{ id: string; title: string }[]>({
      client,
      queryKey: STABLE_KEY,
      queryFn: async () => {
        fetchCount += 1;
        return [...serverItems];
      },
      topic: "todos:shared",
      onEvent: (prev, msg) => {
        if (msg.event === "todo.added" && prev) {
          return [...prev, msg.payload as { id: string; title: string }];
        }
        return undefined;
      },
    });
    return <div>{(q.data ?? []).map((x) => x.title).join(",")}</div>;
  }

  activeRoot = createRoot(container);
  await act(async () => {
    activeRoot!.render(
      <QueryClientProvider client={qc}>
        <LegacyTodos />
      </QueryClientProvider>,
    );
    await flushUpdates();
  });

  const ws = MockReactWebSocket.instances[0]!;
  await act(async () => {
    ws.simulateOpen();
    await flushUpdates();
  });
  expect(fetchCount).toBe(1);
  expect(container.textContent).toBe("One");

  // Switch auth token in-band (bumps client cacheScope while STABLE_KEY is unchanged)
  await act(async () => {
    const change = client.setToken("jwt-user-b");
    ws.simulateServerMessage({ type: "auth_ok", user: { id: "user-b" }, expiresAt: null });
    await change;
    await flushUpdates();
  });
  expect(MockReactWebSocket.instances).toHaveLength(1); // Socket stayed open even with idleCloseMs: 0!

  // Direct delta after auth switch MUST NOT be dropped!
  await act(async () => {
    ws.simulateServerMessage({
      type: "event",
      topic: "todos:shared",
      seq: 1,
      kind: "delta",
      event: "todo.added",
      payload: { id: "2", title: "AfterAuthSwitch" },
      ts: Date.now(),
    });
    await flushUpdates();
  });
  expect(fetchCount).toBe(1);
  expect(container.textContent).toBe("One,AfterAuthSwitch");

  // Invalidation after auth switch MUST also work!
  serverItems.push({ id: "2", title: "AfterAuthSwitch" }, { id: "3", title: "Refetched" });
  await act(async () => {
    ws.simulateServerMessage({
      type: "event",
      topic: "todos:shared",
      seq: 2,
      kind: "invalidate",
      event: "invalidate",
      payload: null,
      ts: Date.now(),
    });
    await flushUpdates();
  });
  expect(fetchCount).toBe(2);
  expect(container.textContent).toBe("One,AfterAuthSwitch,Refetched");
});

test("<AndromedusProvider> forwards transport and rpcTimeoutMs options to AndromedusClient", async () => {
  const container = setupDom();
  let httpCalls = 0;
  let capturedClient: AndromedusClient | null = null;

  function Inspector() {
    capturedClient = useLiveClient();
    return <span>{capturedClient.transport}</span>;
  }

  activeRoot = createRoot(container);
  await act(async () => {
    activeRoot!.render(
      <AndromedusProvider
        url="https://api.andromedus.dev"
        project="demo"
        transport="ws"
        rpcTimeoutMs={400}
        WebSocket={MockReactWebSocket}
        fetch={async () => {
          httpCalls += 1;
          return Response.json({ value: "http" });
        }}
        lifecycle={{ subscribe: () => () => {} }}
        pingIntervalMs={0}
      >
        <Inspector />
      </AndromedusProvider>,
    );
    await flushUpdates();
  });

  expect(container.textContent).toBe("ws");
  expect(capturedClient).not.toBeNull();
  expect(capturedClient!.transport).toBe("ws");

  // Calling query() uses WS rpc_req (zero HTTP fetch calls) and honors forwarded rpcTimeoutMs
  const p = capturedClient!.query(anyApi.tasks.list, { room: "r1" });
  await flushUpdates();
  expect(httpCalls).toBe(0);
  expect(MockReactWebSocket.instances).toHaveLength(1);
  const ws = MockReactWebSocket.instances[0]!;
  ws.simulateOpen();
  await flushUpdates();

  const req = ws.sentJson().find((m: any) => m.type === "rpc_req") as { id: string };
  expect(req).toBeDefined();
  ws.simulateServerMessage({ type: "rpc_res", id: req.id, ok: true, value: ["from-ws"] });
  expect(await p).toEqual(["from-ws"]);

  // Verify rpcTimeoutMs was forwarded too
  const pTimeout = capturedClient!.query(anyApi.tasks.list, { room: "stalled" });
  await expect(pTimeout).rejects.toMatchObject({ code: "timeout", status: 408 });
});

test("useLiveQuery does not re-render on connection status changes unless liveStatus is read", async () => {
  const container = setupDom();
  const qc = new QueryClient({ defaultOptions: { queries: { retry: false, staleTime: Infinity } } });
  const listItemsRef = makeFunctionReference<"query", Record<string, never>, string[]>("items:list");
  const client = new AndromedusClient({
    url: "https://api.andromedus.dev",
    project: "demo",
    WebSocket: MockReactWebSocket,
    pingIntervalMs: 0,
    idleCloseMs: 0,
    fetch: async () => Response.json({ value: ["a", "b"], tables: ["items"], tableSeq: { items: 1 } }),
  });

  let unreadRenders = 0;
  let readRenders = 0;
  const observed = { status: "" };

  function IgnoresStatus() {
    unreadRenders += 1;
    const { data } = useLiveQuery(listItemsRef, {}, { client, select: (rows) => rows.length });
    return <span data-unread={data ?? -1} />;
  }

  function ReadsStatus() {
    readRenders += 1;
    const { data, liveStatus } = useLiveQuery(listItemsRef, {}, { client });
    observed.status = liveStatus;
    return <span data-status={liveStatus} data-count={Array.isArray(data) ? data.length : -1} />;
  }

  activeRoot = createRoot(container);
  await act(async () => {
    activeRoot!.render(
      <QueryClientProvider client={qc}>
        <IgnoresStatus />
        <ReadsStatus />
      </QueryClientProvider>,
    );
    await flushUpdates();
  });

  const baselineUnread = unreadRenders;
  const baselineRead = readRenders;
  const ws = MockReactWebSocket.instances[0]!;

  await act(async () => {
    ws.simulateOpen();
    await flushUpdates();
  });
  expect(observed.status).toBe("connected");
  expect(readRenders).toBeGreaterThan(baselineRead);
  expect(unreadRenders).toBe(baselineUnread);

  await act(async () => {
    ws.close(1006, "drop");
    await flushUpdates();
  });
  expect(observed.status).toBe("reconnecting");
  expect(unreadRenders).toBe(baselineUnread);
  expect(container.querySelector("[data-unread]")?.getAttribute("data-unread")).toBe("2");
});

test("typed watchers share one subscription and a late async read cannot overwrite fresh data", async () => {
  const container = setupDom();
  const ref = makeFunctionReference<"query", {}, string>("drafts:latest");
  let release!: () => void;
  const ready = new Promise<void>(resolve => { release = resolve; });
  const storage = {
    async getItem() { await ready; return JSON.stringify({savedAt:Date.now(),value:"old"}); },
    async getAllKeys(){return [];}, async removeItem(){}, async setItem(){},
  };
  const client = new AndromedusClient({ url:"https://api.andromedus.dev", project:"demo",
    WebSocket: MockReactWebSocket, pingIntervalMs:0, idleCloseMs:0, transport:"ws" });
  function View() {
    const q = useLiveQuery(ref, {}, { client, persist:{storage,scope:"a"} });
    return <span>{q.data}</span>;
  }
  activeRoot = createRoot(container);
  const qc = new QueryClient();
  const render = async (both:boolean) => act(async () => {
    activeRoot!.render(<QueryClientProvider client={qc}><View/>{both && <View/>}</QueryClientProvider>);
  });
  try {
    await render(true);
    await act(flushUpdates);
    const ws = MockReactWebSocket.instances[0]!;
    await act(async () => { ws.simulateOpen(); await flushUpdates(); });
    expect(ws.sentJson()).toHaveLength(1);
    const {subId} = ws.sentJson()[0] as {subId:string};
    await act(async () => {
      ws.simulateServerMessage({type:"query_data",subId,version:1,value:"fresh"});
      release(); await flushUpdates();
    });
    expect(container.textContent).toBe("freshfresh");
    await render(false);
    expect(ws.sentJson()).toHaveLength(1);
    await act(async () => { activeRoot?.unmount(); activeRoot=null; });
    expect(ws.sentJson().at(-1)).toEqual({type:"query_unsubscribe",subId});
  } finally {
    await act(async () => { activeRoot?.unmount(); activeRoot=null; });
    client.dispose(); qc.clear();
  }
});

test("useLiveDoc shows, edits and shares a document, also in StrictMode", async () => {
  const dev = await startLocalDevServer({ port: 0, project: "docs", dbPath: ":memory:", functionsDir: false, persistCredentials: false });
  const server = createLiveServer({ url: dev.url, project: dev.project, secretKey: dev.credentials.secretKey });
  await server.docs.set("room/1", { clicks: 1 });
  const { token } = await server.tokens.create({ user: { id: "ada" }, docPrefixes: ["room/"] });
  const client = new AndromedusClient({ url: dev.url, project: dev.project, publishableKey: dev.credentials.publishableKey, token });
  let show = (_: string | null) => {};
  function Room() {
    const [id, setId] = useState<string | null>("room/1");
    show = setId;
    const { data, status, change } = useLiveDoc<{ clicks?: number }>(id);
    return <button onClick={() => change(d => { d.clicks = (d.clicks ?? 0) + 1; })}>{`${status} ${data.clicks ?? "none"}`}</button>;
  }
  const app = <StrictMode><AndromedusProvider client={client}><Room /></AndromedusProvider></StrictMode>;
  expect(renderToStaticMarkup(app)).toContain("loading none");
  const container = setupDom();
  const shows = async (text: string) => {
    for (let i = 0; i < 200 && container.textContent !== text; i++) await act(() => new Promise(resolve => setTimeout(resolve, 10)));
    expect(container.textContent).toBe(text);
  };
  try {
    activeRoot = createRoot(container);
    await act(async () => { activeRoot!.render(app); });
    await shows("live 1");
    await act(async () => { container.querySelector("button")!.click(); });
    expect(container.textContent).toBe("live 2");
    await act(async () => {
      while ((await server.docs.get<{ clicks: number }>("room/1"))!.data.clicks < 2) await Bun.sleep(10);
      await server.docs.change("room/1", [{ path: ["clicks"], add: 10 }]);
    });
    await shows("live 12");
    await act(async () => { show("room/2"); });
    await shows("live none");
    await act(async () => { show(null); });
    await shows("loading none");
  } finally {
    client.dispose();
    await dev.close();
  }
});


for (const mode of ["external", "provider", "forwarded"]) test(`useLiveDoc never commits a previous account's document, client=${mode}`, async () => {
  const dev = await startLocalDevServer({ port: 0, project: "docs", dbPath: ":memory:", functionsDir: false, persistCredentials: false });
  const config = { url: dev.url, project: dev.project, publishableKey: dev.credentials.publishableKey };
  const server = createLiveServer({ ...config, secretKey: dev.credentials.secretKey });
  await server.docs.set("user/ada", { secret: "private" });
  const session = async (id: string) => {
    const { token } = await server.tokens.create({ user: { id } });
    return { token, client: new AndromedusClient({ ...config, token }) };
  };
  const ada = await session("ada"), bob = await session("bob");
  let original: unknown;
  const stale: boolean[] = [];
  function Save({ account }: { account: typeof ada }) {
    const fromProvider = useLiveClient();
    const client = mode === "external" ? account.client : mode === "forwarded" ? fromProvider : undefined;
    const { doc, data, status } = useLiveDoc("user/ada", { client });
    useLayoutEffect(() => {
      if (account === ada) original = doc;
      else stale.push(doc === original || !!data.secret);
    });
    return <span>{status}</span>;
  }
  const container = setupDom();
  const render = async (account: typeof ada, status: string) => {
    const provider = mode === "external" ? <AndromedusProvider client={account.client}><Save account={account} /></AndromedusProvider>
      : <AndromedusProvider {...config} token={account.token}><Save account={account} /></AndromedusProvider>;
    await act(async () => { activeRoot!.render(provider); });
    for (let i = 0; i < 150 && container.textContent !== status; i++) await act(() => Bun.sleep(10));
    expect(container.textContent).toBe(status);
  };
  try {
    activeRoot = createRoot(container);
    await render(ada, "live");
    expect(original).toBeTruthy();
    await render(bob, "denied");
    expect(stale.length).toBeGreaterThan(0);
    expect(stale).not.toContain(true);
  } finally {
    await act(async () => { activeRoot?.unmount(); activeRoot = null; });
    ada.client.dispose();
    bob.client.dispose();
    await dev.close();
  }
});

test("useJob clears the previous result across account changes without a QueryClient", async () => {
  const container = setupDom();
  let requests = 0;
  const client = new AndromedusClient({
    url: "https://example.invalid", project: "demo", token: "alice",
    fetch: async () => {
      requests++;
      if (requests > 1) return Response.json({ code: "not_found" }, { status: 404 });
      return Response.json({ value: {
        id: "demo", status: "completed", result: "private", attempts: 1, progress: 100, createdAt: 1, updatedAt: 2,
      } });
    },
  });
  function Result({ id }: { id: string | null }) {
    const { job, isLoading, error } = useJob<string>(id, { client });
    return <div>{job?.result ?? error?.code ?? (isLoading ? "loading" : "idle")}</div>;
  }
  expect(renderToStaticMarkup(<Result id="demo" />)).toContain("loading");
  expect(requests).toBe(0);
  activeRoot = createRoot(container);
  await act(async () => { activeRoot!.render(<Result id="demo" />); });
  expect(container.textContent).toBe("private");
  await act(async () => { await client.setToken("bob"); });
  expect(container.textContent).toBe("not_found");
  await act(async () => { activeRoot!.render(<Result id={null} />); });
  expect(container.textContent).toBe("idle");
  expect(requests).toBe(2);
  client.dispose();
});
