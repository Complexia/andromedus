import { describe, expect, test } from "bun:test";
import { createDirectSession, defineDirectSettlement, directBatchRoom, replayDirectSession, type DirectGame } from "./sessions.js";
import { v } from "./values.js";

const options = { room: "pair_1", players: ["a", "b"], actor: "a" };
const game: DirectGame<string, number> = {
  version: "v1",
  input: v.int(),
  initial: ({ round }) => String(round),
  apply: (state, n, { actor }) => state + actor + n,
  finished: s => s.endsWith("9"),
};

function pair(rules = game) {
  const a = createDirectSession(rules, options);
  const b = createDirectSession(rules, { ...options, actor: "b" });
  return { a, b };
}

describe("direct sessions", () => {
  test("batch rooms are canonical, bounded and distinct from legacy room IDs", () => {
    expect(directBatchRoom("cup", 0)).toBe("cup:0");
    expect(directBatchRoom("g".repeat(92), 255)).toHaveLength(96);
    for (const slot of [-1, 256, 0.5, NaN]) expect(() => directBatchRoom("g", slot)).toThrow();
    for (const id of ["", "other:0", "g".repeat(93)]) expect(() => directBatchRoom(id, 0)).toThrow();
    for (const room of [":0", "cup:01", "cup:256", "cup:1:0", "cup:-1", "cup:0.0"])
      expect(() => createDirectSession(game, { ...options, room })).toThrow();
    const room = directBatchRoom("cup", 255);
    const a = createDirectSession(game, { ...options, room });
    const b = createDirectSession(game, { ...options, actor: "b", room });
    b.receive(a.push(9));
    a.receive(b.seal());
    b.receive(a.seal());
    expect(replayDirectSession(game, a.proposal())).toEqual(["1a9"]);
    const rules = { ...game, players: () => options.players };
    for (const maxWaitMs of [-1, 0, 1.5, 2001, Infinity])
      expect(() => defineDirectSettlement({ ...rules, batch: { maxWaitMs } })).toThrow();
    expect(() => defineDirectSettlement({ ...rules, batch: {}, commit() {} } as never)).toThrow();
  });

  test("simultaneous edits, crossed finishes, portable replay and rematches", () => {
    const { a, b } = pair();
    const x = a.push(1), y = b.push(2);
    expect(a.state).toBe("1a1");
    a.receive(y);
    b.receive(x);
    expect(a.state).toBe("1a1b2");
    expect(b.state).toBe(a.state);
    const last = b.push(9);
    const earlier = a.push(9);
    const ack = b.seal();
    b.receive(earlier);
    a.receive(last);
    a.receive(ack);
    expect(a.needsSeal).toBe(true);
    expect(() => a.proposal()).toThrow();
    expect(() => a.nextRound()).toThrow();
    b.receive(a.seal());
    expect(a.state).toBe("1a1b2a9");
    expect(a.proposal().transcript).toEqual(b.proposal().transcript);
    expect(() => a.push(1)).toThrow();
    expect(() => b.seal()).toThrow();
    a.nextRound();
    b.nextRound();
    expect(() => a.receive(last)).toThrow();
    a.receive(b.push(9));
    b.receive(a.seal());
    a.receive(b.seal());
    const cached = JSON.parse(JSON.stringify(b.proposal()));
    expect(replayDirectSession(game, cached)).toEqual(["1a1b2a9", "2b9"]);
    expect(() => replayDirectSession({ ...game, version: "v2" }, cached)).toThrow();
    expect(() => replayDirectSession(game, { ...cached, actor: "c" })).toThrow();
  });

  test("a crossed edit invalidates a speculative finish and both peers can keep playing", () => {
    const { a, b } = pair({ ...game, finished: s => s === "1b9" || s.length === 7 });
    const x = a.push(2), y = b.push(9);
    const early = b.seal();
    b.receive(x);
    a.receive(y);
    a.receive(early);
    expect(a.needsSeal).toBe(true);
    expect(() => a.push(3)).toThrow();
    b.receive(a.seal());
    expect(b.sealed).toBe(false);
    expect(a.finished).toBe(false);
    a.receive(b.push(3));
    a.receive(b.seal());
    b.receive(a.seal());
    expect(a.state).toBe("1a2b9b3");
    expect(b.state).toBe(a.state);
    expect(a.sealed && b.sealed).toBe(true);
  });

  test("arbitrary interleavings converge across many snapshot boundaries", () => {
    let seed = 31;
    const random = () => (seed = (Math.imul(seed, 1664525) + 1013904223) >>> 0);
    for (let run = 0; run < 12; run++) {
      const { a, b } = pair();
      const left: string[] = [], right: string[] = [];
      for (let i = 0; i < 420; i++) {
        const edit = random() % 9;
        if (random() & 16) left.push(b.push(edit));
        else right.push(a.push(edit));
        if (left.length && random() % 3 === 0) a.receive(left.shift()!);
        if (right.length && random() % 3 === 0) b.receive(right.shift()!);
      }
      left.forEach(a.receive);
      right.forEach(b.receive);
      a.receive(b.push(9));
      a.receive(b.seal());
      b.receive(a.seal());
      expect(a.state).toBe(b.state);
      expect(a.proposal().transcript).toBe(b.proposal().transcript);
      expect(replayDirectSession(game, a.proposal())).toEqual([a.state]);
    }
  });

  test("reject malformed, stale, self-authored, oversized and non-monotonic frames before advancing", () => {
    const { a, b } = pair();
    const wire = b.push(2);
    const frame = JSON.parse(wire);
    for (const [i, bad] of [[0, "other"], [1, "v2"], [2, 2], [3, 0], [4, 2], [5, 0], [5, 9], [6, "x"]] as const) {
      const copy = [...frame];
      copy[i] = bad;
      expect(() => a.receive(JSON.stringify(copy))).toThrow();
    }
    expect(() => a.receive("#")).toThrow();
    expect(() => a.receive(" ".repeat(4097))).toThrow();
    expect(() => a.push(Infinity)).toThrow();
    expect(() => a.push(0.1)).toThrow();
    expect(() => a.seal()).toThrow();
    a.receive(wire);
    expect(() => a.receive(wire)).toThrow();
    expect(a.state).toBe("1b2");
    b.receive(a.push(3));
    expect(b.state).toEqual(a.state);
  });

  test("reject invalid metadata, timed rules and partial, invalid or oversized histories", () => {
    for (const players of [["a"], ["a", "a"], ["c", "d"]])
      expect(() => createDirectSession(game, { ...options, players })).toThrow();
    expect(() => createDirectSession(game, { ...options, room: "bad room" })).toThrow();
    expect(() => createDirectSession({ ...game, step: (() => {}) as never }, options)).toThrow();
    const proposal = { ...options, version: game.version };
    for (const transcript of ["x", "[]", "[[]]", "[[1]]", "[[2,9]]", "[[0,1]]", "[[0,9,0,1]]",
        "[[0,1e999]]", "[[0,1.2]]", JSON.stringify(Array(33).fill([0,9])),
        JSON.stringify([Array(8193).fill([0,1]).flat()]), " ".repeat(49152)])
      expect(() => replayDirectSession(game, { ...proposal, transcript })).toThrow();
  });

  test("failed reducers leave state, snapshots and sequence numbers intact", () => {
    const rules = {
      ...game,
      initial: () => ({ n: 0 }),
      apply: (s: { n: number }, n: number) => {
        s.n += n;
        if (n < 0) throw Error("negative");
        return s;
      },
      finished: (s: { n: number }) => s.n >= 2,
    };
    const a = createDirectSession(rules, options);
    a.state.n = 22;
    a.push(1);
    expect(() => a.push(-1)).toThrow("negative");
    expect(a.state.n).toBe(1);
    expect(JSON.parse(a.push(1))[4]).toBe(2);
    expect(a.finished).toBe(true);
  });
});

test("ephemeral play drops confirmed history, bounds one-sided bursts and can exceed the replay limit", () => {
  const rules = {
    version: "practice", input: v.int(), initial: () => 1,
    apply: (n: number, i: number) => i === 0 ? 0 : ((n * 17 + i) % 1000000) + 1,
    finished: (n: number) => !n,
  };
  const a = createDirectSession(rules, { ...options, ephemeral: true });
  const b = createDirectSession(rules, { ...options, ephemeral: true, actor: "b" });
  for (let i=0; i<5000; i++) {
    const x = a.push(1), y = b.push(2);
    a.receive(y);
    b.receive(x);
  }
  let pauses = 0;
  for (let i=0; i<4096; i++) {
    b.receive(a.push(3));
    if (a.needsSeal) {
      b.receive(a.seal());
      expect(a.paused).toBe(true);
      a.receive(b.seal());
      expect(a.paused || b.paused).toBe(false);
      pauses++;
    }
  }
  let expected = 1;
  for (let i=0; i<5000; i++) expected = rules.apply(rules.apply(expected, 1), 2);
  for (let i=0; i<4096; i++) expected = rules.apply(expected, 3);
  expect(a.state).toBe(expected);
  expect(b.state).toBe(expected);
  expect(pauses).toBe(8);
  for (let i=0; i<35; i++) {
    b.receive(a.push(0));
    a.receive(b.seal());
    b.receive(a.seal());
    expect(a.sealed && b.sealed).toBe(true);
    expect(() => a.proposal()).toThrow("discard");
    a.nextRound();
    b.nextRound();
  }
});

test("a late or misrouted approval cannot complete an earlier vote", async () => {
  const settle = defineDirectSettlement({
    ...game,
    players: () => options.players,
    hub: () => "east",
    result: value => value.length,
  });
  let actor = "a", hub = "west", now = 1, until = 0;
  let data: string | null = null;
  const stored: object[] = [];
  const ctx = {
    auth: { requireUser: () => ({ id: actor }) },
    __session: {
      read: async () => ({ path: "test:finish", hub, now, data: until > now ? data : null }),
      write: async (value: string | null, expiry: number) => { data = value; until = expiry; },
    },
    db: {
      get: async () => stored[0],
      insert: async (_: string, row: object) => { stored.push(row); },
    },
  };
  const submit = () => settle.handler(ctx, { ...options, actor, version: "v1", transcript: "[[0,9]]" });
  await expect(submit()).rejects.toThrow("assigned session hub");
  hub = "east";
  expect(await submit()).toEqual({ status: "pending", until: 30001 });
  now = 30001;
  actor = "b";
  expect(await submit()).toEqual({ status: "pending", until: 60001 });
  expect(stored).toHaveLength(0);
  actor = "a";
  expect(await submit()).toEqual({ status: "committed", results: [3] });
  expect(await submit()).toEqual({ status: "committed", results: [3] });
  expect(stored).toHaveLength(1);
});
