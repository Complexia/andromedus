import { expect, setSystemTime, test } from "bun:test";
import { createAndromedusClient, makeFunctionReference } from "./index.js";
import { createClientToken } from "./server.js";
import { createDirectPlayer, type DirectProposal, type DirectRegistration } from "./sessions.js";

const join = makeFunctionReference<"mutation", { room: string; publicKey: string }, DirectRegistration>("cup:join");
const token = (id = "alice", issuer = "example", sid = "one") =>
  createClientToken({ secret: crypto.randomUUID(), user: { id }, issuer, claims: { sid } });
const proposal = (room: string): DirectProposal => ({
  room, actor: "alice", players: ["alice", "bob"], version: "v1", transcript: "[[0,1,1,2]]",
});

function deferred() {
  let resolve!: () => void;
  const promise = new Promise<void>(done => { resolve = done; });
  return { promise, resolve };
}

async function fixture(subtle?: SubtleCrypto) {
  const initial = await token();
  const calls: string[] = [];
  const reply = {
    players: ["alice", "bob"],
    actor: "alice",
    ttl: 900_000,
    rematches: ["cup:1"] as string[] | undefined,
    key: "",
    status: 200,
    before: async () => {},
  };
  let reads = 0;
  const client = createAndromedusClient({
    url: "http://127.0.0.1:3400", project: "cup", transport: "http",
    getToken: () => { reads++; return initial; },
    fetch: async (_, init) => {
      const { args } = JSON.parse(String(init?.body));
      calls.push(args.room);
      await reply.before();
      if (reply.status !== 200) return Response.json({ message: "Denied" }, { status: reply.status });
      const grant = {
        actor: reply.actor, publicKey: reply.key || args.publicKey,
        expiresAt: Date.now() + reply.ttl, proof: "P".repeat(43),
      };
      return Response.json({ value: { grant, players: reply.players, rematches: reply.rematches } });
    },
  });
  const player = createDirectPlayer(client, join, { subtle });
  return { client, player, calls, reply, reads: () => reads };
}

test("one concurrent join covers only the explicitly assigned rooms and signs each board locally", async () => {
  const { client, player, calls, reads, reply } = await fixture();
  const [first, second, duplicate] = await Promise.all([player.join("cup:0"), player.join("cup:1"), player.join("cup:0")]);
  expect(second.rooms).toEqual(["cup:0", "cup:1"]);
  expect(Object.isFrozen(second.rooms) && Object.isFrozen(second.players) && Object.isFrozen(second)).toBe(true);
  const a = await first.approve(proposal(first.room));
  const b = await second.approve(proposal(second.room));
  expect(b.publicKey).toBe(a.publicKey);
  expect(b.room).toBe(second.room);
  expect(b.signature).not.toBe(a.signature);
  expect(duplicate.expiresAt).toBe(second.expiresAt);
  expect(calls).toEqual(["cup:0"]);
  expect(reads()).toBe(1);
  reply.rematches = undefined;
  await player.join("cup:2");
  expect(calls).toEqual(["cup:0", "cup:2"]);
  expect(reads()).toBe(2);
  client.dispose();
});

test("room, actor and player order are checked before signing and a later edit cannot retarget approval", async () => {
  const { player, calls, client } = await fixture();
  const seat = await player.join("cup:0");
  for (const change of [{ actor: "bob" }, { room: "cup:1" }, { players: ["bob", "alice"] }, { players: ["alice", "charlie"] }])
    await expect(seat.approve({ ...proposal(seat.room), ...change })).rejects.toThrow("seat");
  const local = proposal(seat.room);
  const pending = seat.approve(local);
  Object.assign(local, { room: "cup:1", transcript: "invalid" });
  expect((await pending).room).toBe(seat.room);
  expect(calls).toHaveLength(1);
  client.dispose();
});

test("refresh of the same login and ordinary disconnect preserve the original deadline", async () => {
  const { player, client, calls } = await fixture();
  const seat = await player.join("cup:0");
  client.disconnect();
  await client.setToken(await token());
  const next = await player.join("cup:1");
  expect(next.expiresAt).toBe(seat.expiresAt);
  expect((await next.approve(proposal(next.room))).expiresAt).toBe(seat.expiresAt);
  expect(calls).toHaveLength(1);
  client.dispose();
});

test("changing login, provider or issuer, logout, discard, clear and dispose invalidate issued seats", async () => {
  for (const mode of ["subject", "issuer", "sid", "logout", "provider", "discard", "dispose", "clear"]) {
    const { player, client, calls } = await fixture();
    const seat = await player.join("cup:0");
    if (mode === "subject") await client.setToken(await token("bob"));
    if (mode === "issuer") await client.setToken(await token("alice", "other"));
    if (mode === "sid") await client.setToken(await token("alice", "example", "two"));
    if (mode === "logout") await client.setToken(null);
    if (mode === "provider") client.setTokenProvider(() => null);
    if (mode === "discard") client.disconnect({ discardSession: true });
    if (mode === "dispose") client.dispose();
    if (mode === "clear") player.clear();
    await expect(seat.approve(proposal(seat.room))).rejects.toThrow("changed");
    expect(calls).toHaveLength(1);
    client.dispose();
  }
});

test("logout during a join cannot populate the next session", async () => {
  const { client, player, reply, calls } = await fixture();
  const started = deferred(), resume = deferred();
  reply.before = () => { started.resolve(); return resume.promise; };
  const pending = player.join("cup:0");
  await started.promise;
  await client.setToken(null);
  resume.resolve();
  await expect(pending).rejects.toThrow("changed");
  client.setTokenProvider(undefined);
  await client.setToken(await token());
  reply.rematches = [];
  await player.join("cup:1");
  expect(calls).toEqual(["cup:0", "cup:1"]);
  client.dispose();
});

test("clearing a player during a signature discards its result", async () => {
  const started = deferred(), resume = deferred();
  const api = crypto.subtle;
  const { player, client } = await fixture({
    generateKey: api.generateKey.bind(api), exportKey: api.exportKey.bind(api),
    async sign(...args: Parameters<SubtleCrypto["sign"]>) {
      started.resolve();
      await resume.promise;
      return api.sign(...args);
    },
  } as SubtleCrypto);
  const seat = await player.join("cup:0");
  const pending = seat.approve(proposal(seat.room));
  await started.promise;
  player.clear();
  resume.resolve();
  await expect(pending).rejects.toThrow("changed");
  client.dispose();
});

test("expiry renews once on approval, refuses a reassigned room and never changes actors silently", async () => {
  const { player, client, reply, calls } = await fixture();
  try {
    reply.ttl = 1000;
    const seat = await player.join("cup:0");
    const original = await seat.approve(proposal(seat.room));
    expect(original.until).toBe(seat.expiresAt);
    setSystemTime(seat.expiresAt);
    const renewed = await Promise.all([seat.approve(proposal(seat.room)), seat.approve(proposal(seat.room))]);
    expect(renewed[0].publicKey).not.toBe(original.publicKey);
    expect(renewed[0].publicKey).toBe(renewed[1].publicKey);
    expect(calls).toHaveLength(2);
    setSystemTime(renewed[0].expiresAt);
    reply.players = ["alice", "carol"];
    await expect(seat.approve(proposal(seat.room))).rejects.toThrow("changed");
    reply.actor = "carol";
    await expect(player.join("cup:2")).rejects.toThrow("changed");
    await expect(seat.approve(proposal(seat.room))).rejects.toThrow("changed");
    expect(calls).toHaveLength(4);
  } finally { setSystemTime(); client.dispose(); }
});

test("bad grants and partial or ambiguous assignments never enter the cache", async () => {
  const { player, client, reply, calls } = await fixture();
  await expect(player.join("cup:00")).rejects.toThrow();
  expect(calls).toHaveLength(0);
  const valid = { ...reply };
  const invalid = [{ ttl: -1 }, { key: "mismatch" }, { actor: "outsider" }, { players: ["alice", "alice"] },
    { rematches: null }, { rematches: ["cup:0"] }, { rematches: ["cup:1", "cup:1"] }, { rematches: ["cup:1", "cup:256"] },
    { rematches: Array.from({ length: 256 }, (_, i) => "other:" + i) }];
  for (const change of invalid) {
    Object.assign(reply, valid, change);
    await expect(player.join("cup:0")).rejects.toThrow();
  }
  reply.rematches = Array.from({ length: 255 }, (_, i) => "cup:" + (i + 1));
  await player.join("cup:0");
  await player.join("cup:255");
  expect(calls).toHaveLength(invalid.length + 1);
  reply.rematches = [];
  await player.join("other:0");
  await player.join("cup:0");
  expect(calls).toHaveLength(invalid.length + 3);
  client.dispose();
});

test("a failed registration is shared by waiters for that room and does not block another", async () => {
  const { player, client, calls, reply } = await fixture();
  reply.rematches = [];
  reply.before = async () => { reply.actor = calls.length === 1 ? "unknown" : "alice"; };
  const results = await Promise.allSettled([player.join("cup:0"), player.join("cup:0"), player.join("cup:2")]);
  expect(results.map(r => r.status)).toEqual(["rejected", "rejected", "fulfilled"]);
  await player.join("cup:0");
  expect(calls).toEqual(["cup:0", "cup:2", "cup:0"]);
  client.dispose();
});

test("an authentication failure invalidates the current login but a delayed failure for an old token does not", async () => {
  const { player, client, reply } = await fixture();
  const seat = await player.join("cup:0");
  const started = deferred(), resume = deferred();
  reply.before = () => { started.resolve(); return resume.promise; };
  reply.status = 401;
  const delayed = player.join("cup:2");
  await started.promise;
  await client.setToken(await token());
  resume.resolve();
  await expect(delayed).rejects.toThrow("Denied");
  expect((await seat.approve(proposal(seat.room))).actor).toBe("alice");
  reply.status = 403;
  await expect(player.join("cup:2")).rejects.toThrow("Denied");
  expect((await seat.approve(proposal(seat.room))).actor).toBe("alice");
  reply.status = 401;
  await expect(player.join("cup:2")).rejects.toThrow("Denied");
  await expect(seat.approve(proposal(seat.room))).rejects.toThrow("changed");
  client.dispose();
});

test("a new login can take its own seat without inheriting the other player's key", async () => {
  const { client, player, calls, reply } = await fixture();
  const alice = await player.join("cup:0");
  const original = await alice.approve(proposal(alice.room));
  client.setTokenProvider(undefined);
  await client.setToken(await token("bob"));
  reply.actor = "bob";
  reply.rematches = ["cup:0"];
  const bob = await player.join("cup:1");
  const approval = await bob.approve({ ...proposal(bob.room), actor: "bob" });
  expect(approval.actor).toBe("bob");
  expect(approval.publicKey).not.toBe(original.publicKey);
  await expect(alice.approve(proposal(alice.room))).rejects.toThrow("changed");
  expect(calls).toEqual(["cup:0", "cup:1"]);
  client.dispose();
});

test("an expired signature after a device pause can be retried with the unexpired grant", async () => {
  const api = crypto.subtle;
  let pause = true;
  const { player, client, calls } = await fixture({
    generateKey: api.generateKey.bind(api), exportKey: api.exportKey.bind(api),
    async sign(...args: Parameters<SubtleCrypto["sign"]>) {
      if (pause) setSystemTime(Date.now() + 61_000);
      pause = false;
      return api.sign(...args);
    },
  } as SubtleCrypto);
  try {
    const seat = await player.join("cup:0");
    await expect(seat.approve(proposal(seat.room))).rejects.toThrow("expired");
    const approval = await seat.approve(proposal(seat.room));
    expect(approval.until).toBeGreaterThan(Date.now());
    expect(approval.expiresAt).toBe(seat.expiresAt);
    expect(calls).toHaveLength(1);
  } finally { setSystemTime(); client.dispose(); }
});
