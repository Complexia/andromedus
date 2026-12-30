import { test, expect } from "bun:test";
import { AndromedusClient } from "./client.js";
import { startLocalDevServer } from "./dev-server.js";
import { createLiveServer } from "./server.js";

test("authenticated stream sends only current binary state over the existing socket", async () => {
  const dev = await startLocalDevServer({ port: 0, dbPath: ":memory:", functionsDir: false, project: "race" });
  const clients: AndromedusClient[] = [];
  try {
    const server = createLiveServer({ url: dev.url, project: "race", secretKey: dev.credentials.secretKey });
    const received: string[] = [];
    let ready = 0;
    const join = async (id: string, room = "race") => {
      const { token } = await server.tokens.create({ user: { id }, topics: ["auth:stream:locked:" + room] });
      const client = new AndromedusClient({
        url: dev.url, project: "race", publishableKey: dev.credentials.publishableKey, token,
        onSubscribed: () => { ready++; },
      });
      clients.push(client);
      return client.stream(room, { hz: 20, restricted: true, onBatch: samples => {
        for (const s of samples) received.push(id + ":" + s.userId + ":" + s.data.join("-"));
      } });
    };
    const player = await join("ada");
    await join("bob");
    await join("other", "elsewhere");
    for (let i = 0; ready < 3 && i < 100; i++) await Bun.sleep(10);
    expect(ready).toBe(3);
    expect(() => player.send(new Uint8Array(513))).toThrow();
    const data = Uint8Array.of(255, 0);
    for (let i = 0; i <= 99; i++) {
      data[1] = i;
      expect(player.send(data)).toBe(true);
    }
    data.fill(0);
    await Bun.sleep(180);
    expect(received).toEqual(["bob:ada:255-0", "bob:ada:255-99"]);
    player.close();
    expect(player.send(data)).toBe(false);
  } finally {
    for (const c of clients) c.dispose();
    await dev.close();
  }
});
