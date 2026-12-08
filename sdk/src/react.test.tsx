import { afterEach, describe, expect, test } from "bun:test";
import { QueryClient, QueryClientProvider } from "@tanstack/react-query";
import { Window } from "happy-dom";
import { act, useState } from "react";
import { createRoot, type Root } from "react-dom/client";
import { renderToStaticMarkup } from "react-dom/server";
import {
  DurangoLiveProvider,
  useLiveAuth,
  useLiveEvent,
  useLiveQuery,
  useLiveStatus,
  usePresence,
} from "./react.js";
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
});
