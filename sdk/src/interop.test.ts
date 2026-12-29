import { expect, test } from "bun:test";
import { cpSync, mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { startLocalDevServer } from "./dev-server.js";

test("native HTTP checkpoint migration preserves both copies and separates owners", async () => {
  const cwd = mkdtempSync(join(tmpdir(), "native-save-"));
  const examples = join(import.meta.dirname, "../examples/checkpoints");
  try {
    const { checkpoints, importCheckpoint } = await import(join(examples, "import.mjs"));
    const functionsDir = join(cwd, "andromedus");
    for (const file of ["schema.ts","checkpoints.ts"]) cpSync(join(examples, file), join(functionsDir, file));
    const dev = await startLocalDevServer({ cwd, port: 0, functionsDir, project: "castle", dbPath: ":memory:" });
    try {
      const base = dev.url + "/v1/projects/castle";
      const { publishableKey, secretKey } = dev.credentials;
      async function player(id: string) {
        const response = await fetch(base + "/tokens", { method: "POST", headers: {
          Authorization: "Bearer " + secretKey, "Content-Type": "application/json",
        }, body: JSON.stringify({user: {id}}) });
        const { token } = await response.json() as {token: string};
        return checkpoints({base, token, publishableKey});
      }
      const a = await player("ada"), b = await player("bob");
      const local = { getItem: () => '{"level":3}' };
      expect(await importCheckpoint(local, "slot", a)).toBe("verified");
      expect(await importCheckpoint(local, "slot", a)).toBe("review-existing");
      expect(await a.save(4, 1)).toMatchObject({revision: 2});
      expect(await a.save(8, 1)).toEqual({conflict: true});
      expect(await a.load()).toEqual({level:4, revision:2});
      expect(await b.load()).toEqual({level:0, revision:0});
      await expect(checkpoints({base, publishableKey, token:"bad"}).load()).rejects.toThrow();
      await expect(importCheckpoint({getItem: () => '{"level":4,"coins":5}'}, "slot", b)).rejects.toThrow();
      let count = 0;
      expect(await importCheckpoint({getItem: () => JSON.stringify({level: ++count})}, "slot", b)).toBe("review-changes");
    } finally { await dev.close(); }
  } finally { rmSync(cwd, {recursive:true, force:true}); }
});

test("native socket retries, private files and document boundaries", async () => {
  const examples = join(import.meta.dirname, "../examples/checkpoints");
  const { commitBatch } = await import(join(examples, "native.mjs"));
  const { privateSnapshots } = await import(join(examples, "files.mjs"));
  const cwd = mkdtempSync(join(tmpdir(), "native-files-"));
  const dev = await startLocalDevServer({ cwd, port: 0, functionsDir: false, project: "castle", dbPath: ":memory:" });
  try {
    const base = dev.url + "/v1/projects/castle";
    const { publishableKey, secretKey } = dev.credentials;
    async function post(path: string, body: object) {
      return fetch(base + path, { method: "POST", headers: {
        Authorization: "Bearer " + secretKey, "Content-Type": "application/json",
      }, body: JSON.stringify(body) });
    }
    const { token } = await (await post("/tokens", {user:{id:"ada"}})).json() as {token:string};
    const id = "user/ada", conn = { base, doc:id, token, publishableKey };
    const batch = { t:"change", c:crypto.randomUUID(), n:1, ops:[{p:["visits"],add:1}] };
    await commitBatch(conn, batch);
    await commitBatch(conn, batch);
    expect(await (await post("/docs/get", {id})).json()).toMatchObject({doc:{data:{visits:1}}});
    const exact = "a".repeat(1024*1024 - '{"x":""}'.length);
    const replace = (x: string) => post("/docs/change", {id, ops:[{p:[],v:{x}}]});
    expect((await replace(exact)).ok).toBeTrue();
    expect((await replace(exact + "a")).ok).toBeFalse();
    const files = privateSnapshots(base, secretKey);
    const snapshot = new Uint8Array(2*1024*1024).fill(39);
    const ref = await files.upload(snapshot);
    expect((await fetch(base+"/storage/files/"+ref.storageId)).ok).toBeFalse();
    expect(await files.restore(ref)).toEqual(snapshot);
    await expect(files.restore({...ref, sha256:"incorrect"})).rejects.toThrow("Snapshot mismatch");
  } finally {
    await dev.close();
    rmSync(cwd, {recursive:true, force:true});
  }
});
