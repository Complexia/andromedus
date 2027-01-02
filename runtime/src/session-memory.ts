import { LiveError } from "./types";

// One pool per HostedFunctions (one project hub). Nothing here is a durable
// receipt. A new hub or release must acquire a new fence from SQLite.
type Slot = { data: string; until: number };
const bytes = new TextEncoder();
export class SessionMemory {
  private readonly rooms = new Map<string, Slot>();
  // Compact batch votes must not compete with the existing 16 KiB rooms.
  private readonly votes = new Map<string, Slot>();

  clear() {
    this.rooms.clear();
    this.votes.clear();
  }

  // A scheduling hint only. Do not create locks from arbitrary caller keys.
  activeKey(path: string, room: unknown) {
    if (typeof room !== "string" || room.length > 96) return;
    const key = JSON.stringify([path, room]);
    return (room.includes(":") ? this.votes : this.rooms).has(key) ? key : undefined;
  }

  begin(path: string, room: string, now: number, batch = false) {
    if (typeof room !== "string") throw Error("Invalid room");
    const address = batch ? /^([a-zA-Z0-9_-]{1,92}):(0|[1-9]\d{0,2})$/.exec(room) : null;
    if (batch ? !address || Number(address[2]) >= 256 : !/^[a-zA-Z0-9_-]{1,96}$/.test(room)) throw Error("Invalid room");
    const pool = batch ? this.votes : this.rooms;
    const capacity = batch ? 256 : 128;
    const key = JSON.stringify([path, room]);
    const previous = pool.get(key);
    let deadline = 0;
    let next: Slot | null | undefined;
    return {
      key,
      batch: address ? { id: ":" + address[1], slot: Number(address[2]) } : undefined,
      data: previous && previous.until > now ? previous.data : null,
      stage(data: string | null, until: number, actor?: string) {
        if (next !== undefined) throw Error("Only one session update per mutation");
        if (data === null) {
          if (batch && (!previous || until !== previous.until)) throw Error("Invalid batch approval");
          deadline = until;
          next = null;
          return;
        }
        if (
          typeof data !== "string" ||
          bytes.encode(data).length > (batch ? 2048 : 16384) ||
          !Number.isSafeInteger(until) ||
          until <= now ||
          until > now + (batch ? 30_000 : 3600000)
        )
          throw Error("Invalid session update");
        if (batch) {
          const vote = JSON.parse(data);
          if (!actor || vote.actor !== actor || vote.until !== until || (previous && previous.until > now) ||
              typeof vote.fingerprint !== "string" || !/^[0-9a-f]{64}$/.test(vote.fingerprint))
            throw Error("Invalid batch vote");
        }
        next = { data, until };
      },
      // Run immediately before the synchronous SQLite transaction. Never
      // publish a speculative write if the isolate fails or the DB rolls back.
      ready: (at: number) => {
        if (pool.get(key) !== previous) return false;
        if ((next && next.until <= at) || (deadline && deadline <= at)) return false;
        if (next && !previous && pool.size >= capacity) {
          for (const [id, slot] of pool) if (slot.until <= at) pool.delete(id);
          if (pool.size >= capacity) throw new LiveError("limit_exceeded", "Session capacity exhausted.");
        }
        return true;
      },
      commit: () => {
        if (next === null) pool.delete(key);
        else if (next) pool.set(key, next);
      },
    };
  }
}
