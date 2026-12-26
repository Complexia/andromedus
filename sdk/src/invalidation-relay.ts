import { MAX_REALTIME_INVALIDATE_TOPICS, type InvalidateRealtimeTopicsResult } from "./realtime.js";

export interface ProcessRealtimeOutboxBatchResult {
  ok: boolean;
  skipped: boolean;
  claimed: number;
  published: number;
  failed: number;
  unresolvableCleaned: number;
  topicsSent: number;
  delivered: number;
  hasMore: boolean;
  lastSeq: number | null;
  maxAcknowledgedAgeMs?: number;
  error?: string;
}

export interface PruneRealtimeOutboxResult {
  deletedPublished: number;
  deletedStalePending: number;
  deletedTotal: number;
}

export interface InvalidationRow {
  seq: number;
  ownerUserId: string | null;
  suffixes: string[];
  topics: string[];
}

/** Run inside the claiming transaction. An explicit null audience means discard. Throw for retryable lookups. */
export async function deliverInvalidations(
  normalizedRows: readonly InvalidationRow[],
  batchSize: number,
  resolveAudience: (owner: string) => Promise<string | null>,
  invalidate: (topics: string[]) => Promise<InvalidateRealtimeTopicsResult>,
  acknowledge: (seqs: number[]) => Promise<void>,
): Promise<ProcessRealtimeOutboxBatchResult> {
  const audienceCache = new Map<string, string | null>();
  for (const row of normalizedRows) {
    if (!row.ownerUserId || row.suffixes.length === 0) continue;
    if (audienceCache.has(row.ownerUserId)) continue;
    const root = await resolveAudience(row.ownerUserId);
    audienceCache.set(row.ownerUserId, root);
  }

  const emptyRowSeqs: number[] = [];
  const deliverableRows: Array<{ seq: number; topics: string[] }> = [];
  const uniqueTopics = new Set<string>();
  let overflowed = false;
  let lastAdmittedSeq: number | null = null;

  for (const row of normalizedRows) {
    const rowTopicSet = new Set<string>();
    if (row.ownerUserId && row.suffixes.length > 0) {
      const root = audienceCache.get(row.ownerUserId) ?? null;
      if (root) {
        for (const suffix of row.suffixes) {
          rowTopicSet.add(`${root}:${suffix}`);
        }
      }
    }
    for (const topic of row.topics) {
      rowTopicSet.add(topic);
    }

    if (rowTopicSet.size === 0) {
      // Poison / unresolvable / banned / deleted owner with no explicit topics:
      // mark published so it cannot wedge the queue forever.
      emptyRowSeqs.push(row.seq);
      lastAdmittedSeq = row.seq;
      continue;
    }

    const rowTopics = [...rowTopicSet];
    let additionalTopics = 0;
    for (const topic of rowTopics) {
      if (!uniqueTopics.has(topic)) additionalTopics += 1;
    }

    // Bound the PG transaction to at most one /invalidate chunk (<= 100 unique topics).
    // Always admit at least 1 deliverable row so a single oversized row cannot stall the queue.
    if (
      deliverableRows.length > 0 &&
      uniqueTopics.size + additionalTopics > MAX_REALTIME_INVALIDATE_TOPICS
    ) {
      overflowed = true;
      break;
    }

    deliverableRows.push({ seq: row.seq, topics: rowTopics });
    for (const topic of rowTopics) {
      uniqueTopics.add(topic);
    }
    lastAdmittedSeq = row.seq;
  }

  const topicsToSend = [...uniqueTopics];
  const confirmedDeliverableSeqs: number[] = [];
  let delivered = 0;
  let deliveryOk = true;
  let skipped = false;
  let error: string | undefined;

  if (topicsToSend.length > 0) {
    let result: InvalidateRealtimeTopicsResult;
    try {
      result = await invalidate(topicsToSend);
    } catch (err) {
      result = {
        ok: false,
        skipped: false,
        status: 0,
        code: "exception",
        error: err instanceof Error ? err.message : String(err),
        seqs: {},
        delivered: 0,
        batches: 0,
      };
    }

    if (result.skipped) {
      skipped = true;
      deliveryOk = false;
    } else {
      delivered = result.delivered;
      const seqsMap = result.seqs ?? {};
      for (const row of deliverableRows) {
        if (row.topics.every((topic) => Number.isSafeInteger(seqsMap[topic]))) {
          confirmedDeliverableSeqs.push(row.seq);
        }
      }
      const allConfirmed = confirmedDeliverableSeqs.length === deliverableRows.length;
      deliveryOk = result.ok && allConfirmed;
      if (!deliveryOk) {
        error = !result.ok
          ? result.error
          : "Realtime invalidation response did not confirm all topics with valid sequence numbers.";
      }
    }
  }

  const seqsToMarkPublished = skipped
    ? []
    : [...emptyRowSeqs, ...confirmedDeliverableSeqs];

  if (seqsToMarkPublished.length) await acknowledge(seqsToMarkPublished);

  const failed = skipped ? 0 : deliverableRows.length - confirmedDeliverableSeqs.length;
  const hasMore = deliveryOk && (overflowed || normalizedRows.length >= batchSize);

  return {
    ok: deliveryOk,
    skipped,
    claimed: normalizedRows.length,
    published: seqsToMarkPublished.length,
    failed,
    unresolvableCleaned: skipped ? 0 : emptyRowSeqs.length,
    topicsSent: topicsToSend.length,
    delivered,
    hasMore,
    lastSeq: lastAdmittedSeq,
    ...(error ? { error } : {}),
  };
}
export const DEFAULT_RELAY_DEBOUNCE_MS = 50;
export const DEFAULT_RELAY_POLL_INTERVAL_MS = 1_000;
export const DEFAULT_RELAY_PRUNE_INTERVAL_MS = 5 * 60_000;
export const DEFAULT_RELAY_INITIAL_RECONNECT_MS = 500;
export const DEFAULT_RELAY_MAX_RECONNECT_MS = 15_000;
export const DEFAULT_RELAY_ERROR_BACKOFF_BASE_MS = 500;
export const DEFAULT_RELAY_ERROR_BACKOFF_MAX_MS = 30_000;
export const DEFAULT_RELAY_MAX_DRAIN_BATCHES = 20;

export interface PgListenClientLike {
  connect(): Promise<unknown>;
  query(sql: string): Promise<unknown>;
  end(): Promise<unknown>;
  on(event: "notification", listener: (msg: { channel?: string; payload?: string }) => void): unknown;
  on(event: "error", listener: (err: Error) => void): unknown;
  on(event: "end", listener: () => void): unknown;
  removeAllListeners?(): unknown;
}

export interface RealtimeOutboxRelayOptions {
  channel: string;
  connectionString: string;
  debounceMs?: number;
  pollIntervalMs?: number;
  pruneIntervalMs?: number;
  initialReconnectDelayMs?: number;
  maxReconnectDelayMs?: number;
  errorBackoffBaseMs?: number;
  errorBackoffMaxMs?: number;
  maxDrainBatches?: number;
  now?: () => number;
  log?: (message: string, extra?: Record<string, unknown>) => void;
  processBatch: () => Promise<ProcessRealtimeOutboxBatchResult>;
  prune: () => Promise<PruneRealtimeOutboxResult>;
  createListenerClient: (connectionString: string) => PgListenClientLike;
}

export interface RealtimeOutboxRelayStats {
  running: boolean;
  listenerConnected: boolean;
  batchesProcessed: number;
  failedBatches: number;
  unconfirmedRows: number;
  batchDurationMs: number;
  lastAcknowledgedAgeMs: number;
  discardedRows: number;
  staleRowsPruned: number;

  rowsPublished: number;
  topicsSent: number;
  notificationsReceived: number;
  reconnectCount: number;
  consecutiveErrors: number;
  backoffUntilMs: number;
  lastError: string | null;
}

export class RealtimeOutboxRelay {
  private readonly channel: string;
  private readonly connectionString: string;
  private readonly debounceMs: number;
  private readonly pollIntervalMs: number;
  private readonly pruneIntervalMs: number;
  private readonly initialReconnectDelayMs: number;
  private readonly maxReconnectDelayMs: number;
  private readonly errorBackoffBaseMs: number;
  private readonly errorBackoffMaxMs: number;
  private readonly maxDrainBatches: number;
  private readonly now: () => number;
  private readonly log?: (message: string, extra?: Record<string, unknown>) => void;
  private readonly processBatch: () => Promise<ProcessRealtimeOutboxBatchResult>;
  private readonly prune: () => Promise<PruneRealtimeOutboxResult>;
  private readonly createListenerClient: (connectionString: string) => PgListenClientLike;

  private running = false;
  private listenerClient: PgListenClientLike | null = null;
  private listenerConnected = false;
  private reconnectDelayMs: number;
  private reconnectTimer: ReturnType<typeof setTimeout> | null = null;
  private debounceTimer: ReturnType<typeof setTimeout> | null = null;
  private pollTimer: ReturnType<typeof setTimeout> | null = null;
  private backoffTimer: ReturnType<typeof setTimeout> | null = null;
  private pruneTimer: ReturnType<typeof setInterval> | null = null;

  private inFlightConnect: Promise<void> | null = null;
  private inFlightFlush: Promise<ProcessRealtimeOutboxBatchResult | null> | null = null;
  private inFlightPrune: Promise<void> | null = null;
  private pendingFlushAfterCurrent = false;

  private batchesProcessed = 0;
  private failedBatches = 0;
  private unconfirmedRows = 0;
  private batchDurationMs = 0;
  private lastAcknowledgedAgeMs = 0;
  private discardedRows = 0;
  private staleRowsPruned = 0;

  private rowsPublished = 0;
  private topicsSent = 0;
  private notificationsReceived = 0;
  private reconnectCount = 0;
  private consecutiveErrors = 0;
  private backoffUntilMs = 0;
  private lastError: string | null = null;

  constructor(options: RealtimeOutboxRelayOptions) {
    if (!/^[a-z_][a-z0-9_]{0,62}$/.test(options.channel)) throw new Error("Invalid LISTEN channel.");
    this.channel = options.channel;
    this.connectionString = options.connectionString;
    this.debounceMs = Math.max(0, options.debounceMs ?? DEFAULT_RELAY_DEBOUNCE_MS);
    this.pollIntervalMs = Math.max(50, options.pollIntervalMs ?? DEFAULT_RELAY_POLL_INTERVAL_MS);
    this.pruneIntervalMs = Math.max(0, options.pruneIntervalMs ?? DEFAULT_RELAY_PRUNE_INTERVAL_MS);
    this.initialReconnectDelayMs = Math.max(
      50,
      options.initialReconnectDelayMs ?? DEFAULT_RELAY_INITIAL_RECONNECT_MS,
    );
    this.maxReconnectDelayMs = Math.max(
      this.initialReconnectDelayMs,
      options.maxReconnectDelayMs ?? DEFAULT_RELAY_MAX_RECONNECT_MS,
    );
    this.errorBackoffBaseMs = Math.max(
      10,
      options.errorBackoffBaseMs ?? DEFAULT_RELAY_ERROR_BACKOFF_BASE_MS,
    );
    this.errorBackoffMaxMs = Math.max(
      this.errorBackoffBaseMs,
      options.errorBackoffMaxMs ?? DEFAULT_RELAY_ERROR_BACKOFF_MAX_MS,
    );
    this.maxDrainBatches = Math.max(1, options.maxDrainBatches ?? DEFAULT_RELAY_MAX_DRAIN_BATCHES);
    this.now = options.now ?? Date.now;
    this.reconnectDelayMs = this.initialReconnectDelayMs;
    this.log = options.log;
    this.processBatch = options.processBatch;
    this.prune = options.prune;
    this.createListenerClient = options.createListenerClient;
  }

  get isRunning(): boolean {
    return this.running;
  }

  get stats(): RealtimeOutboxRelayStats {
    return {
      running: this.running,
      listenerConnected: this.listenerConnected,
      batchesProcessed: this.batchesProcessed,
      failedBatches: this.failedBatches,
      unconfirmedRows: this.unconfirmedRows,
      batchDurationMs: this.batchDurationMs,
      lastAcknowledgedAgeMs: this.lastAcknowledgedAgeMs,
      discardedRows: this.discardedRows,
      staleRowsPruned: this.staleRowsPruned,

      rowsPublished: this.rowsPublished,
      topicsSent: this.topicsSent,
      notificationsReceived: this.notificationsReceived,
      reconnectCount: this.reconnectCount,
      consecutiveErrors: this.consecutiveErrors,
      backoffUntilMs: this.backoffUntilMs,
      lastError: this.lastError,
    };
  }

  async start(): Promise<void> {
    if (this.running) return;
    this.running = true;
    this.reconnectDelayMs = this.initialReconnectDelayMs;
    this.consecutiveErrors = 0;
    this.backoffUntilMs = 0;

    // Start dedicated LISTEN connection asynchronously so initial boot never fails
    // permanently on a transient Postgres hiccup; fallback polling still runs.
    this.launchConnectListener();

    // Schedule fallback poll loop.
    this.schedulePoll(0);

    // Schedule periodic prune loop.
    if (this.pruneIntervalMs > 0) {
      this.pruneTimer = setInterval(() => {
        void this.runPrune();
      }, this.pruneIntervalMs);
      this.pruneTimer.unref?.();
    }
  }

  async stop(): Promise<void> {
    if (
      !this.running &&
      !this.listenerClient &&
      !this.inFlightConnect &&
      !this.inFlightFlush &&
      !this.inFlightPrune
    ) {
      return;
    }
    this.running = false;
    this.pendingFlushAfterCurrent = false;

    if (this.debounceTimer !== null) {
      clearTimeout(this.debounceTimer);
      this.debounceTimer = null;
    }
    if (this.pollTimer !== null) {
      clearTimeout(this.pollTimer);
      this.pollTimer = null;
    }
    if (this.backoffTimer !== null) {
      clearTimeout(this.backoffTimer);
      this.backoffTimer = null;
    }
    if (this.reconnectTimer !== null) {
      clearTimeout(this.reconnectTimer);
      this.reconnectTimer = null;
    }
    if (this.pruneTimer !== null) {
      clearInterval(this.pruneTimer);
      this.pruneTimer = null;
    }

    const client = this.listenerClient;
    this.listenerClient = null;
    this.listenerConnected = false;
    if (client) {
      await this.teardownListenerClient(client);
    }

    if (this.inFlightConnect) {
      await this.inFlightConnect.catch(() => {});
    }
    if (this.inFlightFlush) {
      await this.inFlightFlush.catch(() => {});
    }
    if (this.inFlightPrune) {
      await this.inFlightPrune.catch(() => {});
    }
  }

  /**
   * Triggers a coalesced flush (used by `LISTEN` notifications).
   * Respects active error backoff so upstream 503 outages cannot trigger a 20x/s retry storm.
   */
  notify(): void {
    if (!this.running) return;
    this.notificationsReceived += 1;

    if (this.isInBackoff()) {
      this.ensureBackoffTimer();
      return;
    }

    if (this.inFlightFlush) {
      this.pendingFlushAfterCurrent = true;
      return;
    }

    if (this.debounceTimer !== null) {
      return;
    }

    if (this.debounceMs === 0) {
      void this.flushOnce();
      return;
    }

    this.debounceTimer = setTimeout(() => {
      this.debounceTimer = null;
      if (!this.running || this.isInBackoff()) return;
      void this.flushOnce();
    }, this.debounceMs);
    this.debounceTimer.unref?.();
  }

  /**
   * Runs one non-overlapping flush (draining consecutive batches up to `maxDrainBatches`).
   */
  flushOnce(): Promise<ProcessRealtimeOutboxBatchResult | null> {
    if (this.inFlightFlush) {
      return this.inFlightFlush;
    }

    const run = this.executeFlushLoop().finally(() => {
      if (this.inFlightFlush === run) {
        this.inFlightFlush = null;
      }
      if (this.pendingFlushAfterCurrent && this.running) {
        this.pendingFlushAfterCurrent = false;
        if (this.isInBackoff()) {
          this.ensureBackoffTimer();
        } else {
          this.scheduleDebouncedFollowUp();
        }
      }
    });

    this.inFlightFlush = run;
    return run;
  }

  private isInBackoff(): boolean {
    return this.backoffUntilMs > this.now();
  }

  private remainingBackoffMs(): number {
    return Math.max(0, this.backoffUntilMs - this.now());
  }

  private recordFlushFailure(): void {
    this.failedBatches += 1;
    this.consecutiveErrors += 1;
    const delay = Math.min(
      this.errorBackoffMaxMs,
      this.errorBackoffBaseMs * 2 ** (this.consecutiveErrors - 1),
    );
    this.backoffUntilMs = this.now() + delay;
    if (this.debounceTimer !== null) {
      clearTimeout(this.debounceTimer);
      this.debounceTimer = null;
    }
    this.ensureBackoffTimer();
  }

  private recordFlushSuccess(): void {
    this.consecutiveErrors = 0;
    this.backoffUntilMs = 0;
    if (this.backoffTimer !== null) {
      clearTimeout(this.backoffTimer);
      this.backoffTimer = null;
    }
  }

  private ensureBackoffTimer(): void {
    if (!this.running || this.backoffTimer !== null) return;
    const delay = this.remainingBackoffMs();
    if (delay <= 0) return;
    this.backoffTimer = setTimeout(() => {
      this.backoffTimer = null;
      if (!this.running) return;
      if (this.isInBackoff()) {
        this.ensureBackoffTimer();
        return;
      }
      void this.flushOnce();
    }, delay);
    this.backoffTimer.unref?.();
  }

  private scheduleDebouncedFollowUp(): void {
    if (!this.running || this.debounceTimer !== null || this.isInBackoff()) return;
    if (this.debounceMs === 0) {
      void this.flushOnce();
      return;
    }
    this.debounceTimer = setTimeout(() => {
      this.debounceTimer = null;
      if (!this.running || this.isInBackoff()) return;
      void this.flushOnce();
    }, this.debounceMs);
    this.debounceTimer.unref?.();
  }

  private schedulePoll(delayMs: number): void {
    if (!this.running) return;
    if (this.pollTimer !== null) {
      clearTimeout(this.pollTimer);
      this.pollTimer = null;
    }
    const effectiveDelay = Math.max(delayMs, this.remainingBackoffMs());
    this.pollTimer = setTimeout(() => {
      this.pollTimer = null;
      if (!this.running) return;
      if (this.isInBackoff()) {
        this.schedulePoll(this.pollIntervalMs);
        return;
      }
      void this.flushOnce().finally(() => {
        if (this.running) {
          this.schedulePoll(this.pollIntervalMs);
        }
      });
    }, effectiveDelay);
    this.pollTimer.unref?.();
  }

  private async executeFlushLoop(): Promise<ProcessRealtimeOutboxBatchResult | null> {
    let lastResult: ProcessRealtimeOutboxBatchResult | null = null;
    try {
      for (let i = 0; i < this.maxDrainBatches; i++) {
        const start = this.now();
        const result = await this.processBatch();
        lastResult = result;

        if (result.claimed > 0) {
          this.batchesProcessed += 1;
          this.batchDurationMs += Math.max(0, this.now() - start);
          this.discardedRows += result.unresolvableCleaned;
          this.unconfirmedRows += result.failed;
          if (result.published && result.maxAcknowledgedAgeMs !== undefined) {
            this.lastAcknowledgedAgeMs = result.maxAcknowledgedAgeMs;
          }
          this.rowsPublished += result.published;
          this.topicsSent += result.topicsSent;
        }

        const batchFailed = (!result.ok && !result.skipped) || result.failed > 0;
        if (batchFailed) {
          this.recordFlushFailure();
          if (result.error) {
            this.lastError = result.error;
            this.log?.("realtime outbox batch failed; backing off before retry", {
              claimed: result.claimed,
              published: result.published,
              failed: result.failed,
              backoffMs: this.remainingBackoffMs(),
              error: result.error,
            });
          }
          break;
        }

        if (result.skipped) {
          break;
        }

        this.lastError = null;
        this.recordFlushSuccess();
        if (!this.running || !result.hasMore) {
          break;
        }
      }
    } catch (err) {
      const message = err instanceof Error ? err.message : String(err);
      this.lastError = message;
      this.recordFlushFailure();
      this.log?.("realtime outbox flush error; backing off before retry", {
        backoffMs: this.remainingBackoffMs(),
        error: message,
      });
    }
    return lastResult;
  }

  private async runPrune(): Promise<void> {
    if (!this.running || this.inFlightPrune) return;
    const run = (async () => {
      try {
        const res = await this.prune();
        this.staleRowsPruned += res.deletedStalePending;
        if (res.deletedTotal > 0) {
          this.log?.("pruned realtime outbox", {
            deletedPublished: res.deletedPublished,
            deletedStalePending: res.deletedStalePending,
          });
        }
      } catch (err) {
        const message = err instanceof Error ? err.message : String(err);
        this.lastError = message;
        this.log?.("realtime outbox prune error", { error: message });
      }
    })().finally(() => {
      if (this.inFlightPrune === run) {
        this.inFlightPrune = null;
      }
    });
    this.inFlightPrune = run;
    await run;
  }

  private teardownListenerClient(client: PgListenClientLike): Promise<unknown> {
    client.removeAllListeners?.();
    // Always keep a no-op error handler attached during client.end() so late socket
    // error events can never crash the runner process as uncaught EventEmitter errors.
    client.on("error", () => {});
    return client.end().catch(() => {});
  }

  private launchConnectListener(): void {
    if (!this.running) return;
    const run = this.connectListener().finally(() => {
      if (this.inFlightConnect === run) {
        this.inFlightConnect = null;
      }
    });
    this.inFlightConnect = run;
  }

  private async connectListener(): Promise<void> {
    if (!this.running) return;
    const client = this.createListenerClient(this.connectionString);
    this.listenerClient = client;

    let disconnected = false;
    const handleDisconnect = (reason?: unknown) => {
      if (disconnected) return;
      disconnected = true;
      this.listenerConnected = false;
      if (this.listenerClient === client) {
        this.listenerClient = null;
      }
      void this.teardownListenerClient(client);

      if (!this.running) return;
      if (reason) {
        const message = reason instanceof Error ? reason.message : String(reason);
        this.lastError = message;
        this.log?.("realtime outbox listener disconnected; reconnecting", {
          error: message,
          delayMs: this.reconnectDelayMs,
        });
      }
      this.scheduleReconnect();
    };

    client.on("error", (err) => handleDisconnect(err));
    client.on("end", () => handleDisconnect());
    client.on("notification", (msg) => {
      if (msg.channel === this.channel) {
        this.notify();
      }
    });

    try {
      await client.connect();
      if (!this.running) {
        if (this.listenerClient === client) this.listenerClient = null;
        await this.teardownListenerClient(client);
        return;
      }
      await client.query(`LISTEN ${this.channel}`);
      if (!this.running) {
        if (this.listenerClient === client) this.listenerClient = null;
        await this.teardownListenerClient(client);
        return;
      }
      this.listenerConnected = true;
      this.reconnectDelayMs = this.initialReconnectDelayMs;
      // Flush immediately after connect/reconnect unless in error backoff.
      if (!this.isInBackoff()) {
        void this.flushOnce();
      }
    } catch (err) {
      handleDisconnect(err);
    }
  }

  private scheduleReconnect(): void {
    if (!this.running || this.reconnectTimer !== null) return;
    const delay = this.reconnectDelayMs;
    this.reconnectDelayMs = Math.min(this.maxReconnectDelayMs, this.reconnectDelayMs * 2);
    this.reconnectCount += 1;
    this.reconnectTimer = setTimeout(() => {
      this.reconnectTimer = null;
      if (!this.running) return;
      this.launchConnectListener();
    }, delay);
    this.reconnectTimer.unref?.();
  }
}

export function createRealtimeOutboxRelay(
  options: RealtimeOutboxRelayOptions,
): RealtimeOutboxRelay {
  return new RealtimeOutboxRelay(options);
}
