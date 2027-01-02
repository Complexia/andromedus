import { LiveError } from "./types";

// One pool per HostedFunctions (one project hub). Nothing here is a durable
// receipt. A new hub or release must acquire a new fence from SQLite.
type Slot = { data: string; until: number };
const bytes = new TextEncoder();
export class SessionMemory {
  private readonly rooms = new Map<string, Slot>();

  clear() {
    this.rooms.clear();
  }

  // A scheduling hint only. Do not create locks from arbitrary caller keys.
  activeKey(path: string, room: unknown) {
    if (typeof room !== "string" || room.length > 96) return;
    const key = JSON.stringify([path, room]);
    return this.rooms.has(key) ? key : undefined;
  }

  begin(path: string, room: string, now: number) {
    if (typeof room !== "string" || !/^[a-zA-Z0-9_-]{1,96}$/.test(room)) throw Error("Invalid room");
    const key = JSON.stringify([path, room]);
    const previous = this.rooms.get(key);
    let deadline = 0;
    let next: Slot | null | undefined;
    return {
      key,
      data: previous && previous.until > now ? previous.data : null,
      stage(data: string | null, until: number) {
        if (next !== undefined) throw Error("Only one session update per mutation");
        if (data === null) {
          deadline = until;
          next = null;
          return;
        }
        if (
          typeof data !== "string" ||
          bytes.encode(data).length > 16384 ||
          !Number.isSafeInteger(until) ||
          until <= now ||
          until > now + 3600000
        )
          throw Error("Invalid session update");
        next = { data, until };
      },
      // Run immediately before the synchronous SQLite transaction. Never
      // publish a speculative write if the isolate fails or the DB rolls back.
      ready: (at: number) => {
        if (this.rooms.get(key) !== previous) return false;
        if ((next && next.until <= at) || (deadline && deadline <= at)) return false;
        if (next && !previous && this.rooms.size >= 128) {
          for (const [id, slot] of this.rooms) if (slot.until <= at) this.rooms.delete(id);
          if (this.rooms.size >= 128) throw new LiveError("limit_exceeded", "Session capacity exhausted.");
        }
        return true;
      },
      commit: () => {
        if (next === null) this.rooms.delete(key);
        else if (next) this.rooms.set(key, next);
      },
    };
  }
}
