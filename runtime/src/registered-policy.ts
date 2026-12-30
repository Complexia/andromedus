import type { LiveProjectConfig } from "./types";

export function registered(project: LiveProjectConfig, now: number) {
  return !!project.registeredRoute && project.status === "active" && !!project.configVersion &&
    !project.isAnonymous && !project.expiresAt && !project.protectedApp && !project.unmetered &&
    !!project.account && project.account.mode !== "shadow" &&
    project.authConfig.mode !== "jwks" && !project.authConfig.jwksUrl && !project.authConfig.jwks &&
    (project.account.periodEnd == null || project.account.periodEnd > now);
}

export function validRoute(project: LiveProjectConfig, now: number) {
  return registered(project, now) && !!project.routeUntil && project.routeUntil > now;
}

type Load = () => Promise<LiveProjectConfig | null>;

// One authority per project, irrespective of the number of execution shards.
// Retirement never waits on an outstanding load (the writer can hold the
// database lock that this load is waiting for).
export class RegisteredPolicy {
  private generation = 0;
  private pending?: Promise<LiveProjectConfig | null>;

  constructor(private storage: {
    read(): LiveProjectConfig | undefined;
    write(value: LiveProjectConfig | null): void;
  }, private now = Date.now) {}

  retire() {
    this.generation++;
    this.pending = undefined;
    this.storage.write(null);
  }

  current(slug: string) {
    const policy = this.storage.read();
    return policy?.slug === slug && validRoute(policy, this.now()) ? policy : null;
  }

  async resolve(id: string, slug: string, load: Load) {
    const current = this.storage.read();
    if (current && validRoute(current, this.now()))
      return current.id === id && current.slug === slug ? current : null;
    const generation = this.generation;
    const started = this.now();
    const pending = this.pending ??= load();
    try {
      const project = await pending;
      if (generation !== this.generation || !project || project.id !== id || project.slug !== slug ||
          !validRoute(project, this.now()) || project.routeUntil! > started + 86_400_000 + 5_000) return null;
      // Deployment grants have their own validation path. Keep them out of
      // the durable ordinary-call snapshot.
      const { deployKeys: _, ...policy } = project;
      if (this.pending === pending) this.storage.write(policy);
      return policy;
    } finally {
      if (this.pending === pending) this.pending = undefined;
    }
  }
}
