import { expect, test } from "bun:test";
import { existsSync, readFileSync } from "node:fs";
import { StreamRelay } from "./stream-relay";
import { readStreamBatch, streamHeader, streamUpdate } from "./stream";

test("local and hosted servers ship the same codec and relay", () => {
  for (const name of ["stream.ts", "stream-relay.ts"]) {
    const sdk = import.meta.dir + "/../../sdk/src/" + name;
    if (existsSync(sdk)) expect(readFileSync(sdk, "utf8")).toBe(readFileSync(import.meta.dir + "/" + name, "utf8"));
  }
});

test("complete batches go out immediately and each timing group shares one timer", () => {
  const topic = "auth:stream:locked:" + "x".repeat(64);
  const peers = Array.from({ length: 33 }, (_, i) => ({ id: String(i).padStart(255, "a") }));
  const a = new Set(peers);
  const b = new Set(peers.slice(0, 2));
  const ticks = new Map<number, () => void>();
  const deliveries: Uint8Array[] = [];
  let charges = 0;
  const relay = new StreamRelay<{ id: string }>({
    now: () => 0,
    members: (_, key) => key === topic ? a : b,
    identity: peer => peer.id,
    schedule: (run, delay) => { expect(ticks.has(delay)).toBe(false); ticks.set(delay, run); },
    deliver: (_, bytes) => deliveries.push(bytes),
    charge: () => charges++,
  });
  const frame = streamUpdate(streamHeader(topic), new Uint8Array(512));
  const sender = peers[0]!;
  expect(relay.accept(sender, frame)).toBe("limit_exceeded");
  a.delete(peers[32]!);
  for (const peer of a) expect(relay.accept(peer, frame)).toBeUndefined();
  expect(relay.accept(sender, streamUpdate(streamHeader("auth:stream:b"), Uint8Array.of(2)))).toBeUndefined();
  expect([...ticks.keys()]).toEqual([16, 6]);
  expect(charges).toBe(33);
  expect(deliveries).toHaveLength(32);
  ticks.get(6)!();
  ticks.get(16)!();
  expect(deliveries).toHaveLength(33);
  expect(new Set(deliveries).size).toBe(2);
  expect(readStreamBatch(deliveries[0]!)?.samples).toHaveLength(32);
  expect(readStreamBatch(deliveries[32]!)?.topic).toBe("auth:stream:b");
  expect(readStreamBatch(deliveries[0]!.subarray(0, -1))).toBeUndefined();
  expect(readStreamBatch(frame)).toBeUndefined();
  for (const invalid of [frame.slice(0, 2), streamHeader(topic), new Uint8Array([...frame, 1]), Uint8Array.of(0xa1, 1, 255, 0)]) {
    expect(relay.accept(sender, invalid)).toBe("invalid");
  }
  expect(charges).toBe(33);
  expect(ticks.size).toBe(2);
});

test("timers stay bounded across room churn and never resend a completed batch", () => {
  const a = { id: "a" }, b = { id: "b" };
  const first = new Set([a, b]);
  const second = new Set([a, b]);
  const timers: { delay: number; run: () => void }[] = [];
  const received: string[] = [];
  const relay = new StreamRelay<typeof a>({
    now: () => 0,
    members: (_, topic) => topic.endsWith("a") ? first : second,
    identity: peer => peer.id,
    schedule: (run, delay) => timers.push({ run, delay }),
    deliver: (peer, bytes) => {
      if (peer !== b) return;
      const batch = readStreamBatch(bytes)!;
      received.push(batch.topic + "=" + batch.samples[0]!.userId + "/" + batch.samples[0]!.data[0]);
    },
    charge: () => {},
  });
  const send = (peer: typeof a, room: string, value: number) =>
    relay.accept(peer, streamUpdate(streamHeader("auth:stream:" + room), Uint8Array.of(value)));
  send(a, "a", 1);
  send(a, "b", 2);
  send(b, "a", 3);
  expect(received).toEqual(["auth:stream:a=a/1"]);
  // Slot reuse cannot carry an old encoded ID into a new session.
  a.id = "new";
  send(a, "a", 4);
  for (let i = 0; i < 5; i++) first.add({ id: String(i) });
  send(a, "a", 5);
  expect(timers.map(t => t.delay)).toEqual([6]);
  timers.shift()!.run();
  // The revoked sender's other update was discarded.
  expect(received).toEqual(["auth:stream:a=a/1", "auth:stream:a=new/5"]);
  send(a, "a", 6);
  expect(timers.map(t => t.delay)).toEqual([12]);
  first.clear();
  timers.shift()!.run();
  expect(timers).toHaveLength(0);
  expect(received).toHaveLength(2);
});

test("a delayed 30 Hz update drains before the next position arrives", () => {
  const members = new Set(Array.from({ length: 8 }, (_, i) => ({ id: String(i) })));
  const [source, observer] = [...members];
  const header = streamHeader("auth:stream:demo");
  let now = 0;
  const timer: { run: () => void; at: number }[] = [];
  const samples: number[] = [];
  const relay = new StreamRelay<{ id: string }>({
    now: () => now,
    members: () => members,
    identity: peer => peer.id,
    schedule: (run, delay) => timer.push({ run, at: now + delay }),
    deliver: (peer, bytes) => {
      if (peer === observer) samples.push(readStreamBatch(bytes)!.samples[0]!.data[0]!);
    },
    charge: () => {},
  });
  for (let i = 0; i < 180; i++) {
    // Alternating 18 ms of network delay leaves only 15 ms between some arrivals.
    now = i * 1000 / 30 + (i % 2 === 0 ? 18 : 0);
    if (timer[0] && timer[0].at <= now) timer.shift()!.run();
    expect(relay.accept(source!, streamUpdate(header, Uint8Array.of(i)))).toBeUndefined();
  }
  timer.shift()!.run();
  expect(samples).toEqual(Array.from({length: 180}, (_, i) => i));
});

test("a delayed admission cannot move a peer backwards across batches", () => {
  const a = {}, b = {};
  const rooms = [new Set([a,b]), new Set([a,b])];
  const timers: (() => void)[] = [];
  const samples: number[] = [];
  const relay = new StreamRelay<object>({
    now: () => 0, identity: () => "a", charge: () => {},
    members: (_, topic) => rooms[topic.endsWith("a") ? 0 : 1],
    schedule: fn => timers.push(fn),
    deliver: (peer, data) => {
      if (peer === b) samples.push(readStreamBatch(data)!.samples[0]!.data[0]!);
    },
  });
  const send = (n: number, room = "a") =>
    relay.accept(a, streamUpdate(streamHeader("auth:stream:" + room), Uint8Array.of(n)), n);
  send(4);
  send(3);
  timers.shift()!();
  send(1);
  send(2, "b");
  timers.shift()!();
  expect(samples).toEqual([4, 2]);
});

test("established sockets absorb a 400 ms stall without increasing sustained rate or initial credit", () => {
  for (const hz of [20, 30]) {
    const source = {}, members = new Set([source]);
    let now = 0, charges = 0;
    const relay = new StreamRelay<object>({
      now: () => now, members: () => members, identity: () => "driver",
      deliver() {}, charge: () => { charges++; },
    });
    const frames = ["a","b"].map(name => streamUpdate(streamHeader("auth:stream:" + name), Uint8Array.of(1)));
    const send = () => relay.accept(source, frames[charges % 2]!);
    for (let i = 0; i < hz * 4; i++) {
      now = i < hz ? i * 1000 / hz : Math.max(1400, i * 1000 / hz);
      expect(send()).toBeUndefined();
    }
    now += 1000;
    for (let i = 0; i < 16; i++) expect(send()).toBeUndefined();
    expect(send()).toBe("limit_exceeded");
    now += 100;
    for (let i = 0; i < 3; i++) expect(send()).toBeUndefined();
    expect(send()).toBe("limit_exceeded");
    for (let i = 0; i < 58; i++) expect(send()).toBe("limit_exceeded");
    expect(send()).toBe("close");
    const fresh = {};
    members.clear();
    members.add(fresh);
    for (let i = 0; i < 8; i++) expect(relay.accept(fresh, frames[0]!)).toBeUndefined();
    expect(relay.accept(fresh, frames[0]!)).toBe("limit_exceeded");
  }
});

test("partial batches accelerate only under sustained high cadence and slow down again", () => {
  for (const [size, slow, fast] of [[8, 12, 10], [32, 16, 14]] as const) {
    const members = new Set(Array.from({length: size}, () => ({})));
    const frame = streamUpdate(streamHeader("auth:stream:test"), Uint8Array.of(1));
    let now = 0, delay = 0;
    const queue: (() => void)[] = [];
    const relay = new StreamRelay<object>({
      now: () => now, members: () => members, identity: () => "driver", charge() {}, deliver() {},
      schedule(run, ms) { delay = ms; queue.push(run); },
    });
    for (const [hz, expected] of [[20, slow], [30, fast], [10, slow]] as const) {
      const start = now;
      for (let i = 0; i < hz; i++) {
        now = start + i * 1000 / hz;
        for (const peer of members) expect(relay.accept(peer, frame)).toBeUndefined();
        expect(queue.length).toBe(1);
        queue.shift()!();
      }
      expect(delay).toBe(expected);
      now = start + 1000;
    }
  }
});

function fastRoom() {
  const sender = { id: "first" }, observer = { id: "other" };
  const members = new Set([sender, observer]);
  const timers: (() => void)[] = [];
  const received: number[] = [];
  let now = 0, charges = 0, arrival = 0;
  const relay = new StreamRelay<typeof sender>({
    now: () => now, members: () => members, identity: peer => peer.id || undefined,
    schedule(run) { timers.push(run); },
    charge() { charges++; },
    deliver(peer, data) {
      if (peer !== observer) return;
      const samples = readStreamBatch(data)!.samples;
      const others = samples.filter(x => x.userId !== observer.id);
      expect(others.length).toBeLessThanOrEqual(1);
      for (const sample of others) {
        expect(sample.userId).toBe(sender.id);
        received.push(sample.data[0]!);
      }
    },
  });
  const header = streamHeader("auth:stream:fast");
  const send = (value: number, peer = sender, seq = ++arrival) =>
    expect(relay.accept(peer, streamUpdate(header, Uint8Array.of(value)), seq)).toBeUndefined();
  function tick(ms = 6) {
    expect(timers).toHaveLength(1);
    now += ms;
    timers.shift()!();
  }
  for (let i = 0; i < 16; i++) {
    now = i * 34;
    send(i);
    send(i, observer);
    tick();
  }
  received.length = 0;
  charges = 0;
  return { send, tick, advance(ms: number) { now += ms; }, sender, observer, members, timers, received, charges: () => charges };
}

test("fast rooms collapse a backlog to one newest position without replay or unmetered writes", () => {
  const r = fastRoom();
  r.advance(180);
  for (const n of [1, 2, 3, 4]) r.send(n);
  r.send(0, r.sender, 1); // An earlier admission completes late.
  r.tick();
  expect(r.received).toEqual([4]);
  expect(r.charges()).toBe(5);
  expect(r.timers).toHaveLength(0);
});

test("recovery lasts one tick across drains, then ordinary jitter can again carry a sample", () => {
  const r = fastRoom();
  r.advance(170);
  r.send(1);
  r.send(2);
  r.tick();
  r.send(3);
  r.send(4);
  r.tick();
  expect(r.received).toEqual([2, 4]);
  r.advance(24);
  r.send(5);
  r.send(6);
  r.tick();
  r.tick();
  expect(r.received).toEqual([2, 4, 5, 6]);
});

test("the immediate full-room drain retains the newest sample and uses the original timer", () => {
  const r = fastRoom();
  r.send(1);
  r.send(2);
  r.send(3, r.observer);
  expect(r.received).toEqual([1]);
  r.tick();
  expect(r.received).toEqual([1, 2]);
  expect(r.timers).toHaveLength(0);
});

test("a late timer sends only the newest position", () => {
  const r = fastRoom();
  r.send(1);
  r.send(2);
  r.tick(21);
  expect(r.received).toEqual([2]);
  expect(r.timers).toHaveLength(0);
});

test("a carried position cannot cross a change in identity, authorization or membership", () => {
  for (const mode of ["reauth", "leave", "recipient", "replace"]) {
    const r = fastRoom();
    r.send(1);
    r.send(2);
    r.tick();
    if (mode === "reauth") r.sender.id = "new";
    if (mode === "recipient") r.observer.id = "";
    if (mode === "leave") {
      r.members.delete(r.sender);
      r.members.add({ id: "replacement" });
    }
    if (mode === "replace") {
      r.sender.id = "new";
      r.send(3);
    }
    r.tick();
    expect(r.received).toEqual(mode === "replace" ? [1, 3] : [1]);
    expect(r.timers).toHaveLength(0);
  }
});

test("32 players at 30 Hz recover jittered updates within the existing fanout budget", () => {
  const players = Array.from({ length: 32 }, (_, i) => ({ id: "driver" + i, i, arrival: 0 }));
  const members = new Set(players);
  const header = streamHeader("auth:stream:race");
  const seconds = 10;
  let seed = 457452;
  const random = () => (seed = seed * 16807 % 2147483647) / 2147483647;
  const events = [];
  for (let tick = 0; tick < seconds * 30; tick++) {
    const frame = streamUpdate(header, new Uint8Array(16));
    for (const player of players) {
      const lag = random() * 38 + (random() < 0.09 ? random() * 55 : 0);
      // Each socket preserves ordering when an earlier packet stalls.
      player.arrival = Math.max(player.arrival, (tick + player.i / players.length) * 1000 / 30 + lag);
      events.push({ at: player.arrival, player, frame });
    }
  }
  let now = 0, charges = 0, deliveries = 0, frames = 0;
  let timer: { at: number; run: () => void } | undefined;
  const relay = new StreamRelay<typeof players[number]>({
    now: () => now, members: () => members, identity: player => player.id,
    charge() { charges++; },
    schedule(run, delay) {
      if (timer) throw Error("duplicate room timer");
      timer = { at: now + delay, run };
    },
    deliver(target, data) {
      if (target !== players[0]) return;
      frames++;
      deliveries += new Set(readStreamBatch(data)!.samples.map(sample => sample.userId)).size;
    },
  });
  function drain(until: number) {
    while (timer && timer.at <= until) {
      now = timer.at;
      const run = timer.run;
      timer = undefined;
      run();
    }
  }
  for (const { at, player, frame } of events.sort((a, b) => a.at - b.at)) {
    drain(at);
    now = at;
    expect(relay.accept(player, frame)).toBeUndefined();
  }
  drain(Infinity);
  expect(charges).toBe(events.length);
  expect(deliveries / charges).toBeGreaterThan(0.97);
  expect(frames / seconds).toBeLessThanOrEqual(77);
});

test("compact and legacy readers share a relay across drops, churn and reauthentication", () => {
  const a = { id: "player-one" },
    b = { id: "player-two" },
    legacy = { id: "player-three" };
  const topic = "auth:stream:race";
  const members = new Set([a, b, legacy]);
  const timers: Array<() => void> = [],
    frames: Uint8Array[] = [];
  let drop = true,
    time = 0;
  const relay = new StreamRelay<typeof a>({
    now: () => time,
    members: () => members,
    identity: (s) => s.id,
    charge() {},
    schedule: (run) => timers.push(run),
    deliver(s, bytes) {
      if (s === legacy)
        expect(readStreamBatch(bytes)?.samples[0]?.userId).toBe(a.id);
      if (s === b) {
        if (drop) {
          drop = false;
          return false;
        }
        frames.push(bytes);
      }
    },
  });
  const dictionary = { epoch: 0, ids: [] as string[] };
  const read = (bytes: Uint8Array) =>
    readStreamBatch(bytes, () => dictionary)?.samples[0]?.userId;
  const send = () => {
    time += 40;
    relay.accept(a, streamUpdate(streamHeader(topic), Uint8Array.of(10)));
    timers.shift()!();
  };
  expect(relay.negotiate(b, topic, 2)).toBe(2);
  expect(relay.negotiate(legacy, topic)).toBe(1);
  send();
  send();
  const bind = frames.pop()!;
  expect(read(bind.subarray(0, -1))).toBeUndefined();
  expect(dictionary.epoch).toBe(0);
  expect(read(bind)).toBe(a.id);
  send();
  const short = frames.pop()!;
  expect(short.length).toBeLessThan(bind.length);
  expect(readStreamBatch(short)).toBeUndefined();
  expect(read(short)).toBe(a.id);
  relay.reset(b, members, false);
  send();
  expect(frames.pop()![0]).toBe(0xa4);
  a.id = "changed-principal";
  send();
  expect(read(frames.pop()!)).toBe(a.id);
  send();
  expect(read(frames.pop()!)).toBe(a.id);
  expect(read(short)).toBeUndefined();
  expect(read(bind)).toBeUndefined();
  relay.reset(a, members, true);
  members.delete(a);
  a.id = "new-player";
  members.add(a);
  send();
  expect(read(frames.pop()!)).toBe(a.id);
  relay.reset(b, members, true);
  expect(relay.negotiate(b, topic, 2)).toBe(2);
  send();
  expect(read(frames.pop()!)).toBe(a.id);
});

test("the entire 32-slot dictionary fits with maximum identities and payloads", () => {
  const topic = "auth:stream:locked:" + "x".repeat(64);
  const peers = Array.from({ length: 32 }, (_, i) => ({
    id: String(i).padStart(255, "y"),
  }));
  const members = new Set(peers);
  const frames: Uint8Array[] = [];
  const relay = new StreamRelay<(typeof peers)[number]>({
    now: () => 0,
    members: () => members,
    identity: (s) => s.id,
    charge() {},
    schedule() {},
    deliver(s, bytes) {
      if (s === peers[0]) frames.push(bytes);
    },
  });
  const dictionary = { epoch: 0, ids: [] as string[] };
  const frame = streamUpdate(streamHeader(topic), new Uint8Array(512));
  for (const peer of peers) relay.negotiate(peer, topic, 2);
  for (let i = 0; i < 2; i++)
    for (const peer of peers) relay.accept(peer, frame);
  expect(frames.map((f) => f[0])).toEqual([0xa4, 0xa3]);
  for (const bytes of frames) {
    expect(
      readStreamBatch(bytes, () => dictionary)?.samples.map((s) => s.userId),
    ).toEqual(peers.map((p) => p.id));
  }
});

test("ordered delivery after a long stall can hit burst protection even below 30 Hz", () => {
  const a = {},
    b = {};
  const peers = new Set([a, b]);
  const frame = streamUpdate(
    streamHeader("auth:stream:burst"),
    Uint8Array.of(1),
  );
  for (const hz of [29, 30]) {
    let now = 0;
    const relay = new StreamRelay<object>({
      now: () => now,
      members: () => peers,
      identity: (p) => (p === a ? "a" : "b"),
      charge() {},
      schedule() {},
      deliver() {},
    });
    for (let i = 0; i < hz; i++) {
      now = (1000 * i) / hz;
      expect(relay.accept(a, frame)).toBeUndefined();
    }
    now = 1700;
    const burst = Array.from({ length: Math.floor(hz * 0.7) }, () =>
      relay.accept(a, frame),
    );
    expect(burst.filter((code) => !code)).toHaveLength(16);
    expect(burst.slice(16).every((code) => code === "limit_exceeded")).toBe(
      true,
    );
    now += 34;
    expect(relay.accept(a, frame)).toBeUndefined();
  }
});

test("20 Hz pairs share one compact frame only after all readers opt in and bind", () => {
  const a = { id: "a" }, b = { id: "b" };
  const members = new Set([a,b]);
  const topic = "auth:stream:paired", header = streamHeader(topic);
  const dictionary = { epoch: 0, ids: [] as string[] };
  let now = 0;
  const queue: (()=>void)[] = [], frames: Uint8Array[] = [];
  const relay = new StreamRelay<typeof a>({
    now: () => now, members: () => members, identity: peer => peer.id, charge() {},
    deliver(peer, batch) { if (peer === b) frames.push(batch); },
    schedule(run) { queue.push(run); },
  });
  const send = (n: number, peer = a) => relay.accept(peer, streamUpdate(header, Uint8Array.of(n)));
  const read = () => readStreamBatch(frames.shift()!, () => dictionary)!;
  for (const peer of members) relay.negotiate(peer, topic, 2, true);
  for (let i=0; i<12; i++) {
    now = i*50;
    send(i); send(i,b);
    read();
    queue.shift()!();
  }
  now += 50;
  send(21); send(22); send(23);
  queue.shift()!();
  expect(queue).toHaveLength(0);
  expect(frames).toHaveLength(1);
  const packed = frames[0]!;
  expect(packed[0]).toBe(0xa5);
  const pair = read();
  expect(pair.previous?.[0]?.data[0]).toBe(22);
  expect(pair.samples[0]?.data[0]).toBe(23);
  expect(readStreamBatch(packed.subarray(0,-1),()=>dictionary)).toBeUndefined();
  expect(readStreamBatch(packed,()=>({ epoch:0,ids:[] }))).toBeUndefined();
  const bad = packed.slice();
  bad[header.length+4] = 160;
  expect(readStreamBatch(bad,()=>dictionary)).toBeUndefined();
  const dup = new Uint8Array([...packed,...packed.slice(header.length+4)]);
  expect(readStreamBatch(dup,()=>dictionary)).toBeUndefined();
  relay.negotiate(b,topic,2);
  now+=50;
  send(24);send(25);
  queue.shift()!();
  expect(frames[0]![0]).not.toBe(0xa5);
  expect(read().samples[0]?.data[0]).toBe(25);
  expect(queue).toHaveLength(0);
});

test("late shared timer drains on the next ingress without duplicating its wakeup", () => {
  const a={}, b={}, observer={};
  const members = new Set([a,b,observer]);
  const timers: (()=>void)[] = [];
  const delivered: number[] = [];
  let now = 0;
  const relay = new StreamRelay<object>({
    now:()=>now, members:()=>members, identity: peer=>peer===a?"a":"b",
    schedule(run){timers.push(run);},charge(){},
    deliver(peer, bytes) { if(peer===observer) delivered.push(readStreamBatch(bytes)!.samples.length); },
  });
  const frame = streamUpdate(streamHeader("auth:stream:race"),Uint8Array.of(1));
  relay.accept(a,frame);
  now=7;
  relay.accept(b,frame);
  expect(delivered).toEqual([2]);
  expect(timers).toHaveLength(1);
  timers.shift()!();
  expect(delivered).toEqual([2]);
});

test("maximum-size collisions fall back to two bounded frames even with all paired readers", () => {
  const peers = Array.from({length:32},(_,i)=>({id:"driver"+i}));
  const members=new Set(peers);
  const topic="auth:stream:race";
  const frame=streamUpdate(streamHeader(topic), new Uint8Array(512));
  let now=0;
  const queue: (()=>void)[]=[], frames:Uint8Array[]=[];
  const relay = new StreamRelay<typeof peers[number]>({
    now:()=>now,members:()=>members,identity:p=>p.id,charge(){},
    deliver(p,data){if(p===peers[0]) frames.push(data);},
    schedule(run){queue.push(run);},
  });
  for(const p of peers)relay.negotiate(p,topic,2,true);
  for(let i=0;i<11;i++){
    for(const p of peers)relay.accept(p,frame);
    queue.shift()!();
    now+=50;
  }
  frames.length=0;
  for(const p of peers.slice(1)){relay.accept(p,frame); relay.accept(p,frame);}
  relay.accept(peers[0]!,frame);
  queue.shift()!();
  expect(frames.map(f=>f[0])).toEqual([0xa3,0xa3]);
  expect(frames.every(f=>f.length<=25000)).toBe(true);
});

test("server waits do not compress 30 Hz credit or grant credit twice for late arrivals", () => {
  let now = 0;
  const sender = {}, members = new Set([sender]);
  const relay = new StreamRelay<object>({
    now: () => now, identity: () => "driver", members: () => members,
    charge() {}, deliver() {},
  });
  const frame = streamUpdate(streamHeader("auth:stream:motion"), Uint8Array.of(1));
  const send = (at: number) => relay.accept(sender, frame, undefined, undefined, at);
  for (let i = 0; i < 8; i++) expect(send(0)).toBeUndefined();
  // 30 Hz events queued for a second, then admitted together.
  now = 1000;
  for (let i = 1; i <= 30; i++) expect(send(Math.ceil(i * 1000 / 30))).toBeUndefined();
  expect(send(500)).toBe("limit_exceeded");
  expect(send(1000)).toBe("limit_exceeded");
  // A true burst at ingress still hits the original ceiling.
  now = 2000;
  for (let i = 0; i < 16; i++) expect(send(2000)).toBeUndefined();
  expect(send(2000)).toBe("limit_exceeded");
});
