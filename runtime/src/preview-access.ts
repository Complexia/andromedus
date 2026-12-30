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
  private cancelRefresh?: () => void;
  private checked?: { snapshot: string; until: number };
  private pending?: { result: Promise<LiveProjectConfig | null>; until: number };

  invalidate() {
    this.generation++;
    this.cancelTimer();
    this.checked = undefined;
    this.pending = undefined;
  }

  // The router verifies each credential. Match its complete normalized
  // configuration here, including key hashes, signing keys and origin policy.
  // Never cache a caller identity, JWT or function result.
  async verify(project: LiveProjectConfig, load: Load, fresh = false) {
    const start = this.now();
    const expires = Date.parse(project.expiresAt ?? "");
    if (!singleHubPreview(project) || !(expires > start))
      throw new LiveError("forbidden", "Inactive preview.");
    const snapshot = JSON.stringify(project);
    const generation = this.generation;
    if (!fresh && this.checked && start < this.checked.until && snapshot === this.checked.snapshot) {
      this.refreshAhead(load, snapshot, generation, start, expires, this.checked.until);
    } else {
      if (!fresh) this.cancelTimer();
      await this.refresh(load, snapshot, start, generation, fresh);
    }
    return generation;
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
    if (!this.schedule || this.cancelRefresh || expires <= start + PREVIEW_CHECK_MS) return;
    const expected = this.pending?.until ?? until;
    const cancel = this.schedule(() => {
      if (this.cancelRefresh !== cancel) return;
      this.cancelRefresh = undefined;
      const now = this.now();
      if (generation !== this.generation || this.pending || this.checked?.until !== expected ||
          this.checked.snapshot !== snapshot || now >= start + PREVIEW_CHECK_MS) return;
      waitUntil(this.refresh(load, snapshot, now, generation, false).catch(() => {}));
    }, PREVIEW_CHECK_MS - REFRESH_LEAD_MS);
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
