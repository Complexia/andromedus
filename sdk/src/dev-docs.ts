import { DOC_CLOSE, docAccess, DocEngine, parseDocId, parseDocOps, type DocObject, type DocPeer, type DocSnapshot, type StoredDoc } from "./doc-engine.js";
import type { DevStorage } from "./dev-storage.js";
import { DurangoLiveError, type LiveUser } from "./types.js";

/** Cannot be a real hub name, so state keys and documents never mix. */
const HUB = "~docs";
const receiptsHub = (id: string) => "~doc-receipts:" + id;
interface Row { v: number; b: number; s: [string, number][]; d: DocObject }

export type DocAdmission = { access: Pick<DocPeer, "doc" | "user" | "write" | "clients"> } | { code: number; reason: string };

/** Live documents for the local server. Same rules as hosted, simpler storage. */
export function createDevDocs(storage: DevStorage) {
  const save = (id: string, { json, bytes, version, seen }: DocSnapshot) => storage.kvSet(HUB, id,
    `{"v":${version},"b":${bytes},"s":${JSON.stringify(seen)},"d":${json}}`, null, Date.now());
  const engine = new DocEngine({
    commitMs: 250,
    store: {
      receipts: {
        get(id, key) {
          const row = storage.kvGet(receiptsHub(id), "receipt:" + JSON.stringify(key), Date.now());
          return row ? Number(row.value) : undefined;
        },
        put(id, key, n) { storage.kvSet(receiptsHub(id), "receipt:" + JSON.stringify(key), String(n), null, Date.now()); },
      },
      load(id): StoredDoc | null {
        const row = storage.kvGet(HUB, id, Date.now());
        if (!row) return null;
        const { v, s, d } = JSON.parse(row.value) as Row;
        return { data: d, version: v, seen: s };
      },
      commit(writes) { for (const write of writes) save(write.id, write.snapshot()); },
      release() {},
      remove(id) {
        const hub = receiptsHub(id);
        for (;;) {
          const rows = storage.kvList(hub, "", 256, Date.now());
          for (const row of rows) storage.kvDelete(hub, row.key, Date.now());
          if (rows.length < 256) break;
        }
        storage.kvDelete(HUB, id, Date.now());
      },
    },
    failed: error => console.error("Live documents could not be saved:", error),
  });

  const checked = <R>(run: () => R): R => {
    try { return run(); }
    catch (error) {
      throw new DurangoLiveError(error instanceof RangeError ? "payload_too_large" : "invalid", (error as Error).message);
    }
  };

  return {
    /** Who may open the document in `url`, or how to close the connection. */
    admit(url: URL, user: LiveUser | null): DocAdmission {
      const doc = url.searchParams.get("doc") ?? "";
      try {
        const access = docAccess(doc, user);
        if (!access) return { code: DOC_CLOSE.forbidden, reason: "No access. Sign in, or grant this document in the token." };
        const clients = (url.searchParams.get("clients") ?? "").split(",").filter(id => /^[\w-]{1,40}$/.test(id));
        return { access: { doc, user: user?.id ?? "", write: access === "write", clients } };
      } catch (error) {
        return { code: DOC_CLOSE.invalid, reason: (error as Error).message };
      }
    },

    open(transport: Pick<DocPeer, "send" | "close">, access: Omit<DocPeer, "send" | "close">) {
      const peer: DocPeer = { ...access, send: text => transport.send(text), close: (code, reason) => transport.close(code, reason) };
      engine.open(peer);
      return {
        onMessage(data: string | Uint8Array) {
          if (typeof data !== "string") return peer.close(DOC_CLOSE.invalid, "Unexpected message.");
          if (data === "ping") return peer.send("pong");
          engine.receive(peer, data);
        },
        onClose: () => engine.close(peer),
      };
    },

    request(action: string, body: Record<string, unknown>) {
      if (action === "list") {
        const { space, prefix = "", after = "", limit = 100 } = body;
        if (typeof prefix !== "string" || typeof after !== "string" || typeof limit !== "number" || !Number.isInteger(limit) || limit < 1 || limit > 1000)
          throw new DurangoLiveError("invalid", "Expected a space, and optionally a prefix, after and a limit from 1 to 1000.");
        checked(() => parseDocId(space + "/x"));
        const docs = storage.kvList(HUB, space + "/" + prefix, 1_000_000, Date.now()).filter(row => row.key > after)
          .sort((a, b) => a.key < b.key ? -1 : 1).slice(0, limit)
          .map(row => { const { v, b } = JSON.parse(row.value) as Row; return { id: row.key, version: v, bytes: b, updatedAt: row.updatedAt }; });
        return { docs };
      }
      const { id } = checked(() => parseDocId(body.id));
      if (action === "change") {
        const version = checked(() => engine.change(id, parseDocOps(body.ops)));
        engine.commit();
        return { version };
      }
      const { data, version } = engine.read(id);
      if (action === "get") return { doc: version ? { id, data, version } : null };
      engine.remove(id);
      return { deleted: version > 0 };
    },

    close() {
      engine.commit();
      engine.reset(1001, "server_shutdown");
    },
  };
}
