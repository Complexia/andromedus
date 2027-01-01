// Run in a dedicated Chrome worker on a trusted secure origin. Keep credentials
// in memory only. Reopen the same plan after tab loss to recover finished rows.
import { trial } from "./stream-trial.mjs";
import { JoinError } from "./stream-join.mjs";

export async function runBrowserPlan(id, input, report) {
  if (typeof id !== "string" || !/^[a-zA-Z0-9_-]{1,64}$/.test(id)) throw Error("Invalid run ID");
  const name = "stream-trial-" + id + ".json";
  return navigator.locks.request(name, { ifAvailable: true }, async (lock) => {
    if (!lock) throw Error("Trial already running");
    const root = await navigator.storage.getDirectory();
    const file = await root.getFileHandle(name, { create: true });
    const previous = await (await file.getFile()).text();
    const save = async (state) => {
      const writer = await file.createWritable();
      await writer.write(JSON.stringify(state));
      await writer.close();
    };
    return resumePlan(input, previous && JSON.parse(previous), save, report);
  });
}

export async function resumePlan(
  { config, plan }, previous, save, report = () => {}, run = trial,
  wait = (ms) => new Promise((resolve) => setTimeout(resolve, ms)),
) {
  // Identify the exact cohort without copying the runner file to disk.
  const index = config.index ?? 0;
  const identity = JSON.stringify([
    new URL(config.url).origin, config.project, config.hub, index, config.runners ?? 1,
    config.compactStreams !== false, !!config.streamPings,
    plan.map(({ room, start, n, hz, seconds, stall, holdMs, exposeHold }) =>
      [room, start, n, hz, seconds, stall, holdMs, exposeHold]),
  ]);
  if (previous && previous.identity !== identity) throw Error("Mismatched trial plan");
  const rows = previous ? previous.rows : [];
  for (const row of rows) report(row);
  if (rows.at(-1)?.joinFailure?.terminal) return rows;
  for (let i = rows.length; i < plan.length; i++) {
    const p = plan[i];
    const key = { room: p.room, start: p.start, index };
    let row;
    if (previous?.running === i) {
      row = { ...key, interrupted: true };
    } else {
      const delay = p.start - Date.now() - 21000;
      if (delay > 0) await wait(delay);
      if (Date.now() >= p.start - 400) {
        row = { ...key, missed: true };
      } else {
        await save({ identity, rows, running: i });
        try {
          row = await run(config, p);
        } catch (error) {
          if (!(error instanceof JoinError)) throw error;
          row = { ...key, joinFailure: error.report };
        }
      }
    }
    rows.push(row);
    await save({ identity, rows });
    report(row);
    if (row.joinFailure?.terminal) break;
  }
  return rows;
}
