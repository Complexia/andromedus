import type { HubTiming } from "./preview-timing";
import { LiveError, type LiveProjectConfig } from "./types";

// Only the preview's global Durable Object can reuse this check. It is also
// the object that must acknowledge claim, suspension and purge. Bound reuse
// from the start of the lookup even if a notification is delayed.
export const PREVIEW_CHECK_MS = 3_000;
const REFRESH_LEAD_MS = 750;
const ADVANCE_MS = PREVIEW_CHECK_MS - REFRESH_LEAD_MS;
const MAX_GAP_MS = 8_000;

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
  private activeSince?: number;
  private lastGap?: number;
  private nextBurst?: number;
  private timer?: { cancel: () => void; final: boolean };
  private checked?: { snapshot: string; until: number };
  private pending?: { result: Promise<LiveProjectConfig | null>; until: number };

  invalidate() {
    this.generation++;
    this.lastRead = this.activeSince = this.lastGap = this.nextBurst = undefined;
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
      if (this.activeSince === undefined || gap > MAX_GAP_MS) {
        this.activeSince = start;
        this.lastGap = this.nextBurst = undefined;
      } else if (gap >= 1000) {
        // After sustained traffic or a short gap, wait for a second
        // long gap before switching to a single later check.
        const expectLong = this.lastGap === undefined
          ? (this.lastRead ?? start) - this.activeSince < PREVIEW_CHECK_MS
          : this.lastGap >= 5000;
        this.nextBurst = gap >= 5000 && expectLong ? start + gap : undefined;
        this.lastGap = gap;
      }
      this.lastRead = start;
      if (hit && gap <= MAX_GAP_MS) this.refreshAhead(load, snapshot, generation, start, expires, checked.until);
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

  // A regional router has only an ID. If this hub's last matching check
  // lapsed, do the required control lookup here so the next call can reuse
  // it. A routing request alone never counts as activity or arms timers.
  async resolveRoute(slug: string, load: Load) {
    const checked = this.checked;
    if (!checked) return null;
    const project = JSON.parse(checked.snapshot) as LiveProjectConfig;
    const start = this.now();
    if (project.slug !== slug || !(Date.parse(project.expiresAt!) > start)) return null;
    if (start < checked.until) return { project, refreshed: false };
    const generation = this.generation;
    this.cancelTimer();
    await this.refresh(load, checked.snapshot, start, generation, false);
    this.assertCurrent(generation);
    return this.confirmed(slug) ? { project, refreshed: true } : null;
  }

  private cancelTimer() {
    this.timer?.cancel();
    this.timer = undefined;
  }

  private refreshAhead(load: Load, snapshot: string, generation: number, start: number, expires: number, until: number) {
    const waitUntil = this.waitUntil;
    if (!waitUntil) return;
    if (this.timer?.final) this.cancelTimer();
    if (!this.pending && until - start <= REFRESH_LEAD_MS) {
      this.cancelTimer();
      waitUntil(this.refresh(load, snapshot, start, generation, false).catch(() => {}));
      return;
    }
    const delay = Math.max(ADVANCE_MS, (this.nextBurst ?? start) - start - PREVIEW_CHECK_MS / 2);
    this.arm(load, snapshot, generation, expires, this.pending?.until ?? until, start + delay, false);
  }

  private arm(load: Load, snapshot: string, generation: number, expires: number, expected: number, at: number, tail: boolean) {
    const waitUntil = this.waitUntil;
    if (!waitUntil || !this.schedule || this.timer || expires <= at + REFRESH_LEAD_MS) return;
    const cancel = this.schedule(() => {
      if (this.timer?.cancel !== cancel) return;
      this.timer = undefined;
      const now = this.now();
      if (generation !== this.generation || this.pending || this.checked?.until !== expected ||
          this.checked.snapshot !== snapshot || now >= at + REFRESH_LEAD_MS) return;
      waitUntil(this.refresh(load, snapshot, now, generation, false).then(() => {
        // Only established traffic gets one final check to bridge a change
        // in cadence. New demand replaces it. No timer chain after that.
        if (tail || generation !== this.generation || this.nextBurst !== undefined ||
            this.lastRead === undefined || this.activeSince === undefined ||
            this.lastRead - this.activeSince < PREVIEW_CHECK_MS) return;
        this.arm(load, snapshot, generation, expires, now + PREVIEW_CHECK_MS,
          this.lastRead + 2 * ADVANCE_MS, true);
      }).catch(() => {}));
    }, Math.max(0, at - this.now()));
    this.timer = { cancel, final: tail };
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
