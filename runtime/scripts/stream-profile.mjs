// Prepare runs on a trusted host. Only transfer each runner's temporary file
// over a private channel. No API key with server privileges leaves this process.
import { readFileSync, writeFileSync, mkdirSync } from "node:fs";
import { randomUUID } from "node:crypto";
import { join } from "node:path";
import { setTimeout as wait } from "node:timers/promises";
import { createLiveServer } from "../../sdk/dist/server.js";
import { JoinError } from "./stream-join.mjs";
import { matrix, trial, compare } from "./stream-trial.mjs";

const [action, file, mode, when] = process.argv.slice(2);
if (action === "prepare") {
  const {
    ANDROMEDUS_URL: url,
    ANDROMEDUS_PROJECT: project,
    ANDROMEDUS_SECRET_KEY: secretKey,
    ANDROMEDUS_PUBLISHABLE_KEY: publishableKey,
    ANDROMEDUS_HUB: hub,
  } = process.env;
  if (
    !project ||
    !url ||
    !secretKey ||
    !publishableKey ||
    publishableKey === secretKey
  )
    throw Error("Missing or invalid test credentials");
  const origin = new URL(url);
  if (
    origin.origin !== url ||
    (origin.protocol !== "https:" &&
      !(
        origin.protocol === "http:" &&
        ["localhost", "127.0.0.1"].includes(origin.hostname)
      ))
  )
    throw Error("Use a trusted HTTPS origin or loopback");
  if (!["matrix", "pair", "control"].includes(mode))
    throw Error("Choose matrix, pair or control");
  const runners = mode === "control" ? 1 : 2;
  let start = Date.parse(when);
  if (
    !Number.isFinite(start) ||
    start < Date.now() + 30000 ||
    start > Date.now() + 600000
  )
    throw Error("Choose a UTC start 30 seconds to 10 minutes ahead");
  const cases =
    mode === "matrix"
      ? matrix()
      : [{ n: 32, hz: 30, seconds: 45, stall: false }];
  const rooms = ["a", "b"].map((x) => "p" + x + randomUUID().slice(0, 8));
  const plan = cases.map((spec, i) => {
    const row = { ...spec, start, room: rooms[i % 2] };
    // Leave enough runway for browsers establishing 32 simultaneous sockets.
    start += (spec.seconds + 24) * 1000;
    return row;
  });
  mkdirSync(file, { mode: 0o700 });
  const live = createLiveServer({ url, project, secretKey });
  const tokens = [];
  for (let i = 0; i < 32; i += 4)
    tokens.push(
      ...(await Promise.all(
        Array.from(
          { length: 4 },
          async (_, j) =>
            (
              await live.tokens.create({
                user: { id: "driver" + (i + j) },
                topics: rooms.map((room) => "auth:stream:locked:" + room),
                expiresInSeconds: 1800,
              })
            ).token,
        ),
      )),
    );
  for (let index = 0; index < runners; index++) {
    const config = {
      url,
      project,
      hub,
      publishableKey,
      runners,
      index,
      tokens: tokens.map((t, i) => (i % runners === index ? t : null)),
    };
    writeFileSync(
      join(file, index + ".json"),
      JSON.stringify({ config, plan }),
      { mode: 0o600, flag: "wx" },
    );
  }
  console.error(
    "Created",
    runners,
    "private runner file(s). First start",
    new Date(plan[0].start).toISOString(),
  );
} else if (action === "run") {
  const { config, plan } = JSON.parse(readFileSync(file, "utf8"));
  for (const p of plan) {
    await wait(Math.max(0, p.start - Date.now() - 21000));
    let row;
    try {
      row = await trial(config, p);
    } catch (error) {
      if (!(error instanceof JoinError)) throw error;
      // Keep the paired runners aligned. Do not pass off incomplete cohorts
      // as lower delivery or silently drop their failed attempts.
      console.log(
        JSON.stringify({
          ...p,
          index: config.index,
          joinFailure: error.report,
        }),
      );
      process.exitCode = 1;
      if (error.report.terminal) break;
      continue;
    }
    console.log(JSON.stringify(row));
    if (
      row.duplicate ||
      row.invalid ||
      row.stale ||
      row.close.timedOut ||
      row.close.unclean ||
      row.final !== (row.n * (row.n - 1)) / row.runners ||
      Object.keys(row.errors).length
    )
      process.exitCode = 1;
  }
} else if (action === "compare") {
  const load = (path) =>
    readFileSync(path, "utf8")
      .trim()
      .split("\n")
      .map((x) => JSON.parse(x));
  const a = load(file),
    b = load(mode);
  if (a.length !== b.length) throw Error("Incomplete pair");
  for (let i = 0; i < a.length; i++) {
    if ([a[i], b[i]].some((row) => row.joinFailure || row.interrupted || row.missed)) {
      console.log(
        JSON.stringify({
          start: [a[i].start, b[i].start],
          joinFailure: [a[i].joinFailure, b[i].joinFailure],
          interrupted: [!!a[i].interrupted, !!b[i].interrupted],
          missed: [!!a[i].missed, !!b[i].missed],
        }),
      );
      process.exitCode = 1;
    } else {
      console.log(JSON.stringify(compare(a[i], b[i])));
    }
  }
} else
  throw Error(
    "Expected prepare DIRECTORY matrix|pair|control UTC_START, run FILE or compare LOG0 LOG1",
  );
