import { setTimeout as delay } from "node:timers/promises";

import { cancelResponseBody } from "./cancelResponseBody.js";
import {
  type DiscoveryCacheStorageOptions,
  type DiscoveryJournal,
  type DiscoveryJournalEvent,
  isProcessAlive,
  type ResolvedDiscoveryStorage,
  resolveDiscoveryStorage,
} from "./DiscoveryDocumentJournal.js";

/**
 * Options for {@link DiscoveryDocumentCache}.
 *
 * `timeoutMs` and `ttl` keep their original meaning. The storage keys
 * (`cacheDir`/`directory`/`dir`, `namespace`/`business`/`tenant`,
 * `cacheFile`/`journalFile`, ...) opt into a shared, crash-tolerant disk
 * layer so several instances on one machine reuse one another's documents
 * and coordinate a single upstream fetch per URL. When none of the storage
 * keys is set the cache stays purely in-memory.
 */
export type DiscoveryDocumentCacheOptions = DiscoveryCacheStorageOptions;

interface CachedDocument {
  data: unknown;
  expiresAt: number;
}

type CoordinationResult =
  | { data: unknown; kind: "disk" }
  | { kind: "leader"; release: () => void };

/**
 * Caches OAuth/OIDC discovery documents (e.g.
 * `/.well-known/openid-configuration`).
 *
 * In-memory behavior:
 * - entries are served until their TTL expires;
 * - concurrent requests for one URL are coalesced into a single fetch;
 * - `clear(url)`/`clear()` invalidates entries and prevents in-flight
 *   fetches from repopulating the cache.
 *
 * With disk storage configured the cache additionally:
 * - restores still-valid documents after a process restart;
 * - coordinates fetches across instances sharing the storage directory so
 *   only one instance fetches a given URL at a time;
 * - persists events as an append-only JSON-lines journal, so an interrupted
 *   save loses at most the partial final line;
 * - propagates `clear()` tombstones to every live instance on the next
 *   access (and via a filesystem watcher when supported);
 * - isolates businesses/tenants into separate namespace directories.
 */
export class DiscoveryDocumentCache {
  /** Business/tenant namespace this cache is isolated under. */
  public get namespace(): string {
    return this.#storage?.namespace ?? "default";
  }

  public get size(): number {
    this.#refreshFromDisk();
    return this.#cache.size;
  }

  /** Absolute path of the JSON-lines journal, or `undefined` for memory-only caches. */
  public get storagePath(): string | undefined {
    return this.#storage?.journalPath;
  }

  #cache: Map<string, CachedDocument> = new Map();

  #destroyed = false;

  #generation = 0;

  #inFlight: Map<string, Promise<unknown>> = new Map();

  #journal: DiscoveryJournal | null;

  #lockWaitMs: number;

  #pollIntervalMs: number;

  #staleLockMs: number;

  #storage: null | ResolvedDiscoveryStorage;

  #timeoutMs: number;

  #ttl: number;

  #urlGenerations: Map<string, number> = new Map();

  /**
   * @param options - configuration options
   * @param options.timeoutMs - timeout in miliseconds for the upstream fetch
   * @param options.ttl - time-to-live in miliseconds
   */
  public constructor(options: DiscoveryDocumentCacheOptions | string = {}) {
    const resolvedOptions =
      typeof options === "string" ? { cacheDir: options } : options;

    this.#timeoutMs = resolvedOptions.timeoutMs ?? 10_000; // default 10 seconds
    this.#ttl = resolvedOptions.ttl ?? 3_600_000; // default 1 hour

    this.#storage = resolveDiscoveryStorage(resolvedOptions, this.#timeoutMs);
    this.#journal = this.#storage?.journal ?? null;
    this.#lockWaitMs = this.#storage?.lockWaitMs ?? this.#timeoutMs + 15_000;
    this.#pollIntervalMs = this.#storage?.pollIntervalMs ?? 10;
    this.#staleLockMs = this.#storage?.staleLockMs ?? 30_000;

    if (this.#journal) {
      for (const event of this.#journal.initialEvents) {
        this.#applyJournalEvent(event);
      }

      if (this.#storage?.watch) {
        this.#journal.startWatching(() => {
          this.#refreshFromDisk();
        });
      }
    }
  }

  /**
   * @param url - optional URL to clear. if omitted, clears all cached documents.
   */
  public clear(url?: string): void {
    if (url) {
      this.#cache.delete(url);
      this.#inFlight.delete(url);
      this.#urlGenerations.set(url, (this.#urlGenerations.get(url) ?? 0) + 1);
      this.#appendJournal({ ts: Date.now(), type: "delete", url });
      return;
    }

    this.#cache.clear();
    this.#inFlight.clear();
    this.#urlGenerations.clear();
    this.#generation += 1;
    this.#appendJournal({ ts: Date.now(), type: "clear" });
  }

  /** Alias for {@link destroy} for callers that prefer a `close` name. */
  public close(): void {
    this.destroy();
  }

  /** Stop filesystem watchers and release resources held by this cache. */
  public destroy(): void {
    this.#destroyed = true;
    this.#journal?.close();
  }

  /**
   * fetches a discovery document from the given URL.
   * uses cached value if available and not expired.
   * coalesces concurrent requests for the same URL to prevent duplicate fetches.
   *
   * @param url - the discovery document URL (e.g., /.well-known/openid-configuration)
   * @returns the discovery document as a JSON object
   * @throws Error if the fetch fails or returns non-OK status
   */
  public async get(url: string): Promise<unknown> {
    this.#refreshFromDisk();

    const now = Date.now();
    const cached = this.#cache.get(url);

    // return cached value if still valid
    if (cached && cached.expiresAt > now) {
      return cached.data;
    }

    // check if there’s already an in-flight request for this URL
    const inFlight = this.#inFlight.get(url);

    if (inFlight) {
      return inFlight;
    }

    // create a new fetch promise and store it
    const fetchPromise = this.#journal
      ? this.#getWithSharedStorage(url)
      : this.#fetchAndCache(
          url,
          this.#generation,
          this.#urlGenerations.get(url) ?? 0,
          false,
        );

    this.#inFlight.set(url, fetchPromise);

    try {
      const data = await fetchPromise;
      return data;
    } finally {
      // clean up in-flight promise after completion
      // (success or failure)
      if (this.#inFlight.get(url) === fetchPromise) {
        this.#inFlight.delete(url);
      }
    }
  }

  /**
   * @param url - the URL to check
   * @returns true if the URL is cached and nott expired
   */
  public has(url: string): boolean {
    this.#refreshFromDisk();

    const cached = this.#cache.get(url);

    if (!cached) {
      return false;
    }

    const now = Date.now();

    if (cached.expiresAt <= now) {
      // expired, remove from cache
      this.#cache.delete(url);
      return false;
    }

    return true;
  }

  #appendJournal(event: DiscoveryJournalEvent): void {
    this.#journal?.appendEvent(event);
  }

  #applyJournalEvent(event: DiscoveryJournalEvent): void {
    switch (event.type) {
      case "clear": {
        this.#cache.clear();
        this.#inFlight.clear();
        this.#urlGenerations.clear();
        this.#generation += 1;
        break;
      }
      case "delete": {
        this.#cache.delete(event.url);
        this.#inFlight.delete(event.url);
        // Invalidate any fetch that was already in flight locally when the
        // revocation was journaled by another instance.
        this.#urlGenerations.set(
          event.url,
          (this.#urlGenerations.get(event.url) ?? 0) + 1,
        );
        break;
      }
      case "put": {
        if (event.expiresAt > Date.now()) {
          this.#cache.set(event.url, {
            data: event.data,
            expiresAt: event.expiresAt,
          });
        } else {
          this.#cache.delete(event.url);
        }
        break;
      }
    }
  }

  /**
   * Become the single instance allowed to fetch `url`, or wait for the
   * instance holding the per-URL lock and serve its journaled result.
   */
  async #coordinateCrossInstanceFetch(
    url: string,
  ): Promise<CoordinationResult> {
    const journal = this.#journal as DiscoveryJournal;
    const deadline = Date.now() + this.#lockWaitMs;
    let attempt = 0;

    for (;;) {
      this.#refreshFromDisk();

      const cached = this.#cache.get(url);
      if (cached && cached.expiresAt > Date.now()) {
        return { data: cached.data, kind: "disk" };
      }

      const lock = journal.tryAcquireUrlLock(url);
      if (lock !== "held") {
        return { kind: "leader", release: lock.release };
      }

      if (this.#reapStaleUrlLock(url)) {
        continue;
      }

      if (Date.now() >= deadline) {
        throw new Error(
          `Timed out waiting for another instance to fetch discovery document from ${url}`,
        );
      }

      const waitMs = Math.min(
        this.#pollIntervalMs * 2 ** Math.min(attempt, 4),
        50,
      );
      attempt += 1;
      await delay(waitMs);
    }
  }

  async #fetchAndCache(
    url: string,
    generation: number,
    urlGeneration: number,
    persist: boolean,
  ): Promise<unknown> {
    const data = await this.#fetchDocument(url);

    // calculate expiration time AFTER fetch completes
    const expiresAt = Date.now() + this.#ttl;

    // Apply invalidations (including clears from other instances) that landed
    // while the fetch was pending so the generation guard below sees them.
    if (persist) {
      this.#refreshFromDisk();
    }

    // A clear that occurred while the fetch was pending invalidates its result.
    if (
      this.#generation === generation &&
      (this.#urlGenerations.get(url) ?? 0) === urlGeneration
    ) {
      this.#cache.set(url, {
        data,
        expiresAt,
      });

      if (persist) {
        this.#appendJournal({
          data,
          expiresAt,
          ts: Date.now(),
          type: "put",
          url,
        });
      }
    }

    return data;
  }

  async #fetchDocument(url: string): Promise<unknown> {
    // fetch fresh document, bounded by the configured timeout
    let res: Response;
    try {
      res = await fetch(url, {
        signal: AbortSignal.timeout(this.#timeoutMs),
      });
    } catch (error) {
      if (
        error instanceof Error &&
        (error.name === "AbortError" || error.name === "TimeoutError")
      ) {
        throw new Error(
          `Failed to fetch discovery document from ${url}: timed out after ${this.#timeoutMs}ms`,
        );
      }
      throw error;
    }

    if (!res.ok) {
      await cancelResponseBody(res);
      throw new Error(
        `Failed to fetch discovery document from ${url}: ${res.status} ${res.statusText}`,
      );
    }

    return await res.json();
  }

  async #getWithSharedStorage(url: string): Promise<unknown> {
    const coordination = await this.#coordinateCrossInstanceFetch(url);

    if (coordination.kind === "disk") {
      return coordination.data;
    }

    try {
      return await this.#fetchAndCache(
        url,
        this.#generation,
        this.#urlGenerations.get(url) ?? 0,
        true,
      );
    } finally {
      coordination.release();
    }
  }

  /** Remove a lock whose holder process is gone or whose age is beyond the threshold. */
  #reapStaleUrlLock(url: string): boolean {
    const journal = this.#journal;
    if (!journal) {
      return false;
    }

    const info = journal.readLockInfo(url);
    if (!info) {
      return false;
    }

    const ageMs = Date.now() - info.at;
    const holderAlive =
      info.pid === undefined ? true : isProcessAlive(info.pid);

    if (!holderAlive || ageMs > this.#staleLockMs) {
      journal.removeUrlLock(url);
      return true;
    }

    return false;
  }

  /** Apply journal events appended by this or another instance since the last poll. */
  #refreshFromDisk(): void {
    const journal = this.#journal;
    if (!journal || this.#destroyed) {
      return;
    }

    let events: DiscoveryJournalEvent[];
    try {
      events = journal.pollEvents();
    } catch {
      // A transient disk/read problem must not break the in-memory fast path;
      // the next access retries the poll.
      return;
    }

    for (const event of events) {
      this.#applyJournalEvent(event);
    }
  }
}

/** Aliases for callers that refer to the durable variant by an explicit name. */
export const PersistentDiscoveryDocumentCache = DiscoveryDocumentCache;
export const DurableDiscoveryDocumentCache = DiscoveryDocumentCache;
export const DiskDiscoveryDocumentCache = DiscoveryDocumentCache;

/** Factory counterpart to `new DiscoveryDocumentCache(options)`. */
export function createDiscoveryDocumentCache(
  options?: DiscoveryDocumentCacheOptions | string,
): DiscoveryDocumentCache {
  return new DiscoveryDocumentCache(options);
}

export { DiscoveryJournal } from "./DiscoveryDocumentJournal.js";
export {
  DiscoveryJournal as DiscoveryCacheStore,
  DiscoveryJournal as DiscoveryDocumentStore,
  encodeBusinessNamespace,
  isProcessAlive,
  DiscoveryJournal as JsonlJournal,
} from "./DiscoveryDocumentJournal.js";
export type {
  DiscoveryJournalEvent,
  ResolvedDiscoveryStorage,
} from "./DiscoveryDocumentJournal.js";
