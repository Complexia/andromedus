import assert from "node:assert/strict";
import { testApp } from "andromedus/test";

const app = await testApp();
try {
  const first = await app.asUser("pilot");
  const second = await app.asUser("pilot");
  const other = await app.asUser("ranger");
  const guest = await app.asUser("guest", { isAnonymous: true });
  const empty = { lights: 0, moves: 0, revision: 0 };
  assert.deepEqual(await first.query("relay:board", {}), empty);
  await assert.rejects(app.anonymous().query("relay:board", {}));
  await assert.rejects(guest.mutation("relay:play", { cell: 3, revision: 0 }));
  await assert.rejects(first.mutation("relay:play", { cell: 9, revision: 0 }));

  let observed = -1;
  const subscription = second.watch("relay:board", {}, state => { observed = state.revision; });
  async function expectRevision(revision) {
    for (let i = 0; i < 200 && observed !== revision; i++) await new Promise(r => setTimeout(r, 20));
    assert.equal(observed, revision);
  }
  try {
    await expectRevision(0);
    for (const [revision, cell] of [0, 2, 4, 6, 8].entries()) {
      assert.equal(await first.mutation("relay:play", { cell, revision }), true);
    }
    await expectRevision(5);
    assert.equal(await second.mutation("relay:play", { cell: -1, revision: 4 }), false);
    assert.equal(await second.mutation("relay:play", { cell: 0, revision: 5 }), false);
    assert.deepEqual(await second.query("relay:board", {}), { lights: 511, moves: 5, revision: 5 });
    assert.deepEqual(await other.query("relay:board", {}), empty);
    assert.equal(await second.mutation("relay:play", { cell: -1, revision: 5 }), true);
    assert.deepEqual(await first.query("relay:board", {}), { ...empty, revision: 6 });
  } finally {
    subscription();
  }
  console.log("Lantern Relay verified across two sessions and an independent player.");
} finally {
  await app.close();
}
