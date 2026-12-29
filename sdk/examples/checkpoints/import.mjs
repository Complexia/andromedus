// Copy into your frontend. Freeze the player identity and pause local writes for this import.
// Pass a trusted project base URL including /v1/projects/<slug> and a player token.
export function checkpoints({ base, publishableKey, token }) {
  async function call(kind, path, args) {
    const response = await fetch(base + "/fn/" + kind, {
      method: "POST", redirect: "error", signal: AbortSignal.timeout(15000),
      headers: {
        "Content-Type": "application/json",
        "X-Andromedus-Publishable-Key": publishableKey,
        Authorization: "Bearer " + token,
      },
      body: JSON.stringify({ path, args }),
    });
    if (!response.ok) throw Error("Checkpoint request failed (" + response.status + ")");
    return (await response.json()).value;
  }
  return {
    load: () => call("query", "checkpoints:load", {}),
    save: (level, revision) => call("mutation", "checkpoints:save", { level, revision }),
  };
}

// Opt in one key at a time. Never delete local progress or replace a remote save.
// This recipe migrates ONLY a { level } record. Extend its schema before migrating more.
export async function importCheckpoint(storage, key, remote) {
  const raw = storage.getItem(key);
  if (raw === null) return "missing";
  const save = JSON.parse(raw);
  if (!save || Object.keys(save).length !== 1 || !Number.isSafeInteger(save.level) ||
      save.level < 1 || save.level > 999) throw Error("Review the local save format");
  const result = await remote.save(save.level, 0);
  if (result.conflict) return "review-existing";
  const copy = await remote.load();
  if (copy.level !== save.level || copy.revision !== 1 || storage.getItem(key) !== raw)
    return "review-changes";
  return "verified";
}
