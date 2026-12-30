import assert from "node:assert/strict";
import { rivals } from "./stream-rivals.mjs";
import { syncReplay } from "./stream-replays.mjs";

let options, sent;
const room = rivals({stream(_, opts) {
  options = opts;
  return {send(data) { sent = data.slice(); return true; }, close() {}};
}}, "demo", "local");
assert.equal(room.update(3, 4, 5, 0), true);
assert.equal(room.update(3, 4, 5, 0), false);
assert.equal(sent.length, 16);
options.onBatch([{userId:"peer", data:sent},{userId:"local", data:sent}]);
const seen = [];
room.draw((...args) => seen.push(args));
assert.deepEqual(seen, [["peer",3,4,5,0]]);
room.close();

const original = globalThis.fetch;
let uploads = 0, attempts = 0;
try {
  globalThis.fetch = async () => { uploads++; return Response.json({ storageId:"storage" }); };
  let run = { id:"run", userId:"ada", bytes: new Blob([new Uint8Array(96000)]) };
  const checkpoint = async next => { run = next; };
  const client = {
    hasTokenSubject: () => false,
    mutation: async () => "fixture",
    mutationWithId: async (id, _, args) => {
      assert.equal(id, "run");
      assert.equal(args.storageId, "storage");
      if (!attempts++) throw Error("response lost");
      return "file";
    },
  };
  await syncReplay(client, {}, run, checkpoint);
  assert.equal(uploads, 0);
  client.hasTokenSubject = () => true;
  await assert.rejects(syncReplay(client, {}, run, checkpoint), /response lost/);
  await syncReplay(client, {}, run, checkpoint);
  assert.equal(uploads, 1);
  assert.equal(run.fileId, "file");
} finally { globalThis.fetch = original; }
