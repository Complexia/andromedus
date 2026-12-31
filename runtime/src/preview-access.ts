import type { HubTiming } from "./preview-timing";
import { LiveError, type LiveProjectConfig } from "./types";

export function localPreview(p: LiveProjectConfig): boolean {
  return p.localPreview === true && p.isAnonymous === true && p.status === "active" &&
    p.limits.maxShards === 1 && !!p.configVersion && !!p.expiresAt && !p.protectedApp &&
    !p.account && !p.unmetered && !p.authConfig.jwksUrl && !p.authConfig.jwks && !p.deployKeys?.length;
}

export const PREVIEW_HEADER = "x-durango-live-preview-policy";

// A retired project may never re-enrol, even if a lookup races the control
// transaction or the hub restarts before the transaction commits.
interface PolicyStore {
  read(): string | false | undefined;
  write(value: string | false): void;
}

type Load = () => Promise<LiveProjectConfig | null>;

export class PreviewAccess {
  constructor(
    private readonly now: () => number = Date.now,
    private readonly store?: PolicyStore,
  ) {}

  private policy?: string | false;
  private loaded = false;
  private generation = 0;
  private pending?: Promise<LiveProjectConfig | null>;

  private stored() {
    if (!this.loaded) {
      this.policy = this.store?.read();
      this.loaded = true;
    }
    return this.policy;
  }

  retire() {
    this.invalidate();
    this.store?.write(false);
    this.loaded = true;
    this.policy = false;
  }

  disconnect() {
    if (this.stored()) this.retire();
    else this.invalidate();
  }

  invalidate() {
    this.generation++;
    this.pending = undefined;
  }

  // The router verifies each credential. Match its complete normalized
  // configuration here, including key hashes, signing keys and origin policy.
  // Never cache a caller identity, JWT or function result.
  async verify(project: LiveProjectConfig, load: Load, fresh = false, trace?: Pick<HubTiming, "source">) {
    const start = this.now();
    if (!localPreview(project) || !(Date.parse(project.expiresAt!) > start))
      throw new LiveError("forbidden", "Inactive preview.");
    const snapshot = JSON.stringify(project);
    const generation = this.generation;
    const policy = this.stored();
    if (!fresh && policy) {
      if (policy !== snapshot) throw new LiveError("forbidden", "Preview access changed.");
      if (trace) trace.source = "local";
      return generation;
    }
    // Only a hub-originated, uncached control response can install authority.
    // An administrative read or a retired policy always checks independently.
    const direct = fresh || policy === false;
    if (trace) trace.source = !direct && this.pending ? "coalesced" : "lookup";
    const lookup = !direct && this.pending ? this.pending : load();
    if (!direct) this.pending = lookup;
    let current: LiveProjectConfig | null;
    try {
      current = await lookup;
    } catch {
      throw new LiveError("unavailable", "Cannot verify preview access.");
    } finally {
      if (this.pending === lookup) this.pending = undefined;
    }
    this.assertCurrent(generation);
    if (!current || !localPreview(current) || JSON.stringify(current) !== snapshot ||
        !(Date.parse(current.expiresAt!) > this.now())) {
      this.disconnect();
      throw new LiveError("forbidden", "Preview access changed.");
    }
    if (!direct && this.store && this.policy === undefined) {
      this.store.write(snapshot);
      this.policy = snapshot;
    }
    return generation;
  }

  resolveRoute(slug: string): LiveProjectConfig | null {
    const policy = this.stored();
    if (!policy) return null;
    const project = JSON.parse(policy) as LiveProjectConfig;
    return localPreview(project) && project.slug === slug && Date.parse(project.expiresAt!) > this.now()
      ? project : null;
  }

  assertCurrent(generation: number) {
    if (generation !== this.generation) throw new LiveError("forbidden", "Preview access changed.");
  }
}
