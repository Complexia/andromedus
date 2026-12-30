import type { HubTiming } from "./preview-timing";
import { LiveError, type LiveProjectConfig } from "./types";

// Only the preview's global Durable Object can reuse this check. It is also
// the object that must acknowledge claim, suspension and purge. Bound reuse
// from the start of the lookup even if a notification is delayed.
export const PREVIEW_CHECK_MS = 3_000;
const REFRESH_LEAD_MS = 750;

export function singleHubPreview(p: LiveProjectConfig): boolean {
  return p.isAnonymous === true && p.status === "active" && p.limits.maxShards === 1 &&
    !!p.configVersion && !!p.expiresAt && !p.protectedApp && !p.account;
}

type Load = () => Promise<LiveProjectConfig | null>;

export class PreviewAccess {
  constructor(
    private readonly now: () => number = Date.now,
    private readonly waitUntil?: (task: Promise<void>) => void,
    private readonly schedule?: (run: () => void, ms: number) => () => void,
  ) {}

  private generation = 0;
  private lastRead?: number;
  private nextBurst?: number;
  private cancelRefresh?: () => void;
  private checked?: { snapshot: string; until: number };
  private pending?: { result: Promise<LiveProjectConfig | null>; until: number };

  invalidate() {
    this.generation++;
    this.lastRead = this.nextBurst = undefined;
    this.cancelTimer();
    this.checked = undefined;
    this.pending = undefined;
  }

  // The router verifies each credential. Match its complete normalized
  // configuration here, including key hashes, signing keys and origin policy.
  // Never cache a caller identity, JWT or function result.
  async verify(project: LiveProjectConfig, load: Load, fresh = false, trace?: Pick<HubTiming, "source">) {
    const start = this.now();
    const expires = Date.parse(project.expiresAt ?? "");
    if (!singleHubPreview(project) || !(expires > start))
      throw new LiveError("forbidden", "Inactive preview.");
    const snapshot = JSON.stringify(project);
    const generation = this.generation;
    const checked = this.checked;
    const hit = !fresh && checked && start < checked.until && snapshot === checked.snapshot;
    if (!hit) {
      if (trace) trace.source = !fresh && this.pending && start < this.pending.until ? "coalesced" : "lookup";
      if (!fresh) this.cancelTimer();
      await this.refresh(load, snapshot, start, generation, fresh);
      this.assertCurrent(generation);
    } else if (trace) {
      trace.source = "confirmed";
    }
    if (!fresh && (this.lastRead === undefined || start >= this.lastRead)) {
      // Learn the interval between bursts, without retaining caller identity.
      // A blocking check alone never starts a timer.
      const gap = start - (this.lastRead ?? start);
      if (gap >= 1000) this.nextBurst = gap >= 5000 && gap <= 8000 ? start + gap : undefined;
      this.lastRead = start;
      if (hit) this.refreshAhead(load, snapshot, generation, start, expires, checked.until);
    }
    return generation;
  }

  // Internal RPC only. Never extend the check on a routing lookup. The
  // actual request must still verify its credentials and pass verify().
  confirmed(slug: string): LiveProjectConfig | null {
    const now = this.now();
    if (!this.checked || now >= this.checked.until) return null;
    const project = JSON.parse(this.checked.snapshot) as LiveProjectConfig;
    return project.slug === slug && Date.parse(project.expiresAt!) > now ? project : null;
  }

  private cancelTimer() {
    this.cancelRefresh?.();
    this.cancelRefresh = undefined;
  }

  private refreshAhead(load: Load, snapshot: string, generation: number, start: number, expires: number, until: number) {
    const waitUntil = this.waitUntil;
    if (!waitUntil) return;
    if (!this.pending && until - start <= REFRESH_LEAD_MS) {
      this.cancelTimer();
      waitUntil(this.refresh(load, snapshot, start, generation, false).catch(() => {}));
      return;
    }
    // Only a repeat read arms one speculative check. Anchor it to demand,
    // not the previous lookup, so sparse bursts don't turn into polling.
    // A read in the gap after expiry always blocks and cancels this timer.
    // For spaced bursts, move the same check nearer the next expected
    // read. A bad prediction costs a miss, never a longer authorization.
    const delay = Math.max(PREVIEW_CHECK_MS - REFRESH_LEAD_MS, (this.nextBurst ?? start) - start - PREVIEW_CHECK_MS / 2);
    if (!this.schedule || this.cancelRefresh || expires <= start + delay + REFRESH_LEAD_MS) return;
    const expected = this.pending?.until ?? until;
    const cancel = this.schedule(() => {
      if (this.cancelRefresh !== cancel) return;
      this.cancelRefresh = undefined;
      const now = this.now();
      if (generation !== this.generation || this.pending || this.checked?.until !== expected ||
          this.checked.snapshot !== snapshot || now >= start + delay + REFRESH_LEAD_MS) return;
      waitUntil(this.refresh(load, snapshot, now, generation, false).catch(() => {}));
    }, delay);
    this.cancelRefresh = cancel;
  }

  private async refresh(load: Load, snapshot: string, start: number, generation: number, fresh: boolean) {
    const lookup = !fresh && this.pending && start < this.pending.until
      ? this.pending : { result: load(), until: start + PREVIEW_CHECK_MS };
    if (!fresh) this.pending = lookup;
    let current: LiveProjectConfig | null;
    try {
      current = await lookup.result;
    } catch {
      throw new LiveError("unavailable", "Cannot verify preview access.");
    } finally {
      if (this.pending === lookup) this.pending = undefined;
    }
    this.assertCurrent(generation);
    if (!current || !singleHubPreview(current) || JSON.stringify(current) !== snapshot ||
        !(Date.parse(current.expiresAt!) > this.now())) {
      this.invalidate();
      throw new LiveError("forbidden", "Preview access changed.");
    }
    if (this.now() >= lookup.until)
      throw new LiveError("unavailable", "Preview check timed out.");
    if (!fresh) this.checked = { snapshot, until: lookup.until };
  }

  assertCurrent(generation: number) {
    if (generation !== this.generation) throw new LiveError("forbidden", "Preview access changed.");
  }
}
