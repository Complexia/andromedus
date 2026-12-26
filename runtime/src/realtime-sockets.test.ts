import { expect, test } from "bun:test";
import { scopedSockets } from "./realtime-sockets";

test("quarantines broken sockets during wake and after revocation even when close throws", () => {
  const closed: number[] = [];
  const peer = (id: string, broken = false) => ({
    readyState: WebSocket.OPEN,
    deserializeAttachment() { if (!id) throw Error("corrupt"); return id; },
    close(code: number) { if (broken) throw Error("dying"); closed.push(code); },
  }) as unknown as WebSocket;
  const stale = peer("stale", true), active = peer("active");
  const sockets = [peer("", true), stale, peer("old"), active];
  const ctx = { getWebSockets: () => sockets } as unknown as DurableObjectState;
  const live = new Set(["active", "stale"]);
  const hub = scopedSockets(ctx);
  hub.prune<string>(id => live.has(id));
  expect(ctx.getWebSockets()).toEqual([stale, active]);
  live.delete("stale");
  hub.prune<string>(id => live.has(id));
  expect(ctx.getWebSockets()).toEqual([active]);
  expect(hub.attachment(stale)).toBeNull();
  expect(closed).toEqual([4001]);
  const fresh = { getWebSockets: () => sockets } as unknown as DurableObjectState;
  const wake = scopedSockets(fresh);
  wake.prune<string>(id => live.has(id));
  expect(fresh.getWebSockets()).toEqual([active]);
  expect(wake.attachment(stale)).toBeNull();
});
