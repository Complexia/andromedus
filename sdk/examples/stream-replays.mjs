// Pair with the files starter. Save a new immutable run locally first, e.g.
// { id: crypto.randomUUID(), userId, bytes: Blob }. Pass the same record back
// after reconnect. checkpoint writes to the game's own IndexedDB save slot.
export async function syncReplay(client, workspace, run, checkpoint) {
  const active = () => client.hasTokenSubject(run.userId);
  if (run.fileId || !active()) return run;
  if (!run.storageId) {
    const upload = await client.mutation(workspace.begin, { name: run.id + ".bin" });
    if (!active()) return run;
    const response = await fetch(upload, {
      method: "POST", redirect: "error", body: run.bytes,
      headers: { "Content-Type": "application/octet-stream" },
    });
    if (!response.ok) throw Error("Replay upload failed");
    const { storageId } = await response.json();
    if (!storageId) throw Error("Missing replay ID");
    run = { ...run, storageId };
    await checkpoint(run);
  }
  if (!active()) return run;
  const fileId = await client.mutationWithId(run.id, workspace.finish, { storageId: run.storageId });
  run = { ...run, fileId };
  await checkpoint(run);
  return run;
}
