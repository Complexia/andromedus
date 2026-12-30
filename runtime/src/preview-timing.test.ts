import { expect, test } from "bun:test";
import { PreviewTiming } from "./preview-timing";

test("edge phase durations partition total time and hub durations are nested", () => {
  let time = 100;
  const trace = new PreviewTiming(time, () => time);
  time += 9;
  trace.configDone();
  time += 3;
  trace.authDone();
  time += 4;
  trace.dispatch();
  time += 321;
  const out = trace.finish(Response.json({ value: 1 }), "regional", {
    source: "coalesced", access: 300, execution: 7,
  });
  expect(out.headers.get("server-timing")).toBe(
    'config;dur=9;desc="regional", auth;dur=3, route;dur=4, rpc;dur=321, edge;dur=337, access;dur=300;desc="coalesced", exec;dur=7',
  );
  expect(out.headers.get("access-control-expose-headers")).toContain("Server-Timing");
});

test("no timing information on denied responses or invented hub times on a cold route", () => {
  const trace = new PreviewTiming(100, () => 100);
  trace.configDone();
  trace.authDone();
  trace.dispatch();
  for (const status of [401, 403, 404, 429, 503]) {
    const out = trace.finish(new Response(null, { status }), "memory");
    expect(out.headers.has("server-timing")).toBe(false);
    expect(out.headers.has("access-control-expose-headers")).toBe(false);
  }
  const cold = trace.finish(Response.json({}), "control");
  expect(cold.headers.get("server-timing")).not.toContain("exec;");
});
