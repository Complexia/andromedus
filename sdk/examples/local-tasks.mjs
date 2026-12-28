// In a fresh Bun project, run bun add andromedus && bunx andromedus init --backend.
// Save this file at the project root and run bun local-tasks.mjs.
import assert from "node:assert/strict";
import { startLocalDevServer } from "andromedus/dev";
import { createLiveServer } from "andromedus/server";

const dev = await startLocalDevServer({
  host: "127.0.0.1",
  port: 0,
  dbPath: ":memory:",
  storageBackend: "sqlite",
  functionEnv: {},
});
try {
  const live = createLiveServer({
    url: dev.url,
    project: dev.project,
    secretKey: dev.credentials.secretKey,
  });
  const list = roomId => live.fn.query("tasks:list", { roomId });
  const id = await live.fn.mutation("tasks:create", { roomId: "blue", title: "Ship" });
  const [task] = await list("blue");
  assert.equal(task._id, id);
  assert.equal(task.done, false);
  assert.deepEqual(await list("green"), []);
  await live.fn.mutation("tasks:toggle", { id });
  const [updated] = await list("blue");
  assert.equal(updated.done, true);
  console.log("Blue has one completed task. Green is empty.");
} finally {
  await dev.close();
}
