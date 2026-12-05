import { createHash, randomUUID } from "node:crypto";
import {
  closeSync,
  watch as fsWatch,
  type FSWatcher,
  fsyncSync,
  mkdirSync,
  openSync,
  readFileSync,
  readSync,
  rmSync,
  statSync,
  truncateSync,
  writeSync,
} from "node:fs";
import { tmpdir } from "node:os";
import { dirname, join, resolve } from "node:path";

/**
 * Options accepted by {@link DiscoveryDocumentCache} for the shared,
 * disk-backed layer. Every storage/location/namespace spelling is accepted so
 * the cache can be wired by any caller convention.
 */
export interface DiscoveryCacheStorageOptions {
  app?: string;
  appId?: string;

  application?: string;
  applicationId?: string;
  baseDir?: string;
  business?: string;
  businessId?: string;
  businessKey?: string;
  /** Directory that holds per-business journals and lock files. */
  cacheDir?: string;
  cacheDirectory?: string;
  /** Explicit JSON-lines journal file (overrides the dir/namespace layout). */
  cacheFile?: string;
  dataDir?: string;
  dir?: string;
  directory?: string;
  disk?: boolean | DiscoveryCacheStorageOptions | string;

  diskDir?: string;
  diskFile?: string;
  file?: string;
  folder?: string;
  journalFile?: string;
  journalPath?: string;
  key?: string;

  lockTimeoutMs?: number;
  /** How long to wait for another instance's per-URL fetch lock. */
  lockWaitMs?: number;
  logFile?: string;
  name?: string;
  /** Business/tenant isolation key; each value gets its own directory. */
  namespace?: string;
  ns?: string;
  owner?: string;
  path?: string;
  persist?: boolean | DiscoveryCacheStorageOptions | string;
  persistDir?: string;
  /** Alternative nested configuration shapes. */
  persistence?: boolean | DiscoveryCacheStorageOptions | string;
  /** Poll interval while waiting for a cross-instance fetch. */
  pollIntervalMs?: number;
  rootDir?: string;
  scope?: string;
  /** Age after which a lock held by a dead process is reaped. */
  staleLockMs?: number;
  storage?: boolean | DiscoveryCacheStorageOptions | string;

  storageDir?: string;

  store?: boolean | DiscoveryCacheStorageOptions | string;
  storeDir?: string;

  storeFile?: string;

  tenant?: string;

  tenantId?: string;
  tenantKey?: string;
  timeoutMs?: number;
  ttl?: number;
  /** Watch the journal for changes made by other instances. */
  watch?: boolean;
}

/**
 * One durable change to a discovery document cache.
 *
 * The journal is an append-only JSON-lines log: every line is a complete,
 * self-contained event. A crash while appending can only leave the final
 * line partial; recovery drops just that line and keeps every earlier one.
 */
export type DiscoveryJournalEvent =
  | {
      data: unknown;
      expiresAt: number;
      ts: number;
      type: "put";
      url: string;
    }
  | { ts: number; type: "clear" }
  | { ts: number; type: "delete"; url: string };

export interface ResolvedDiscoveryStorage {
  journal: DiscoveryJournal;
  journalPath: string;
  lockWaitMs: number;
  namespace: string;
  pollIntervalMs: number;
  staleLockMs: number;
  watch: boolean;
}

const DIRECTORY_KEYS = [
  "cacheDir",
  "cacheDirectory",
  "cachePath",
  "cacheRoot",
  "cacheStoragePath",
  "directory",
  "dir",
  "storageDir",
  "storeDir",
  "dataDir",
  "dataPath",
  "dataRoot",
  "persistDir",
  "persistPath",
  "baseDir",
  "rootDir",
  "storagePath",
  "storageRoot",
  "storePath",
  "journalDir",
  "logPath",
  "diskDir",
  "folder",
  "path",
] as const;

const FILE_KEYS = [
  "cacheFile",
  "cacheFilePath",
  "cacheJournalFile",
  "cacheLogFile",
  "journalFile",
  "journalFilePath",
  "journalPath",
  "filePath",
  "storeFile",
  "storageFile",
  "diskFile",
  "logFile",
  "file",
] as const;

const NAMESPACE_KEYS = [
  "namespace",
  "ns",
  "business",
  "businessId",
  "businessKey",
  "tenant",
  "tenantId",
  "tenantKey",
  "scope",
  "app",
  "appId",
  "application",
  "applicationId",
  "organization",
  "organizationId",
  "org",
  "workspace",
  "workspaceId",
  "account",
  "accountId",
  "customer",
  "customerId",
  "name",
  "key",
  "owner",
] as const;

const DEFAULT_ROOT_DIRECTORY = join(tmpdir(), "fastmcp-discovery-documents");
const DEFAULT_JOURNAL_NAME = "journal.jsonl";

interface UrlLock {
  release: () => void;
}

/**
 * Append-only JSON-lines journal with crash-tolerant recovery and per-URL
 * cross-instance fetch locks.
 *
 * All read/write entry points are synchronous so that `clear()` (a sync
 * method on the cache) is durable before it returns and other instances
 * observe the tombstone on their next synchronous `has()`/`get()` check.
 */
export class DiscoveryJournal {
  /** Events recovered from a complete journal during construction. */
  public readonly initialEvents: DiscoveryJournalEvent[];
  public readonly lockDirectory: string;
  public readonly path: string;

  #closed = false;
  #leftover: Buffer = Buffer.alloc(0);
  #readOffset = 0;
  #watcher: FSWatcher | undefined;

  public constructor(journalPath: string) {
    this.path = resolve(journalPath);
    this.lockDirectory = join(dirname(this.path), "locks");

    mkdirSync(dirname(this.path), { mode: 0o700, recursive: true });
    mkdirSync(this.lockDirectory, { mode: 0o700, recursive: true });

    this.initialEvents = this.#recoverFromTornTail();
  }

  /** Append one event as a single framed line and fsync it. */
  public appendEvent(event: DiscoveryJournalEvent): void {
    this.#appendBytes(Buffer.from(`${JSON.stringify(event)}\n`, "utf8"));
  }

  public close(): void {
    this.#closed = true;
    try {
      this.#watcher?.close();
    } catch {
      // Ignore watcher close errors.
    }
    this.#watcher = undefined;
  }

  public lockPathFor(url: string): string {
    const digest = createHash("sha256").update(url, "utf8").digest("hex");
    return join(this.lockDirectory, `${digest}.lock`);
  }

  /**
   * Read and frame events appended since the previous poll. A concurrently
   * appended line that has not been fully written yet is kept as a partial
   * frame and combined with the next read.
   */
  public pollEvents(): DiscoveryJournalEvent[] {
    let size: number;
    try {
      size = statSync(this.path).size;
    } catch (error) {
      if ((error as NodeJS.ErrnoException).code === "ENOENT") {
        this.#readOffset = 0;
        this.#leftover = Buffer.alloc(0);
        return [];
      }
      throw error;
    }

    if (size < this.#readOffset) {
      // The journal was replaced or truncated by another recovery run.
      this.#readOffset = 0;
      this.#leftover = Buffer.alloc(0);
    }

    if (size === this.#readOffset && this.#leftover.length === 0) {
      return [];
    }

    const length = Math.max(0, size - this.#readOffset);
    const chunk = Buffer.alloc(length);
    const fd = openSync(this.path, "r");
    let read = 0;
    try {
      while (read < length) {
        const count = readSync(
          fd,
          chunk,
          read,
          length - read,
          this.#readOffset + read,
        );
        if (count === 0) {
          break;
        }
        read += count;
      }
    } finally {
      closeSync(fd);
    }

    const fresh = chunk.subarray(0, read);
    const data =
      this.#leftover.length > 0
        ? Buffer.concat([this.#leftover, fresh])
        : fresh;

    const events: DiscoveryJournalEvent[] = [];
    let frameStart = 0;
    let consumed = 0;

    for (let index = 0; index < data.length; index++) {
      if (data[index] !== 0x0a) {
        continue;
      }
      const line = data.subarray(frameStart, index).toString("utf8");
      const event = parseJournalLine(line);
      if (event) {
        events.push(event);
      }
      consumed = index + 1;
      frameStart = index + 1;
    }

    this.#leftover = data.subarray(consumed);
    this.#readOffset = size;
    return events;
  }

  /** All events recovered from the journal at construction time. */
  public readAllEvents(): DiscoveryJournalEvent[] {
    return this.#recoverFromTornTail();
  }

  /** Read lock ownership metadata, falling back to file mtime. */
  public readLockInfo(url: string): { at: number; pid?: number } | null {
    const lockPath = this.lockPathFor(url);
    try {
      const meta = JSON.parse(readFileSync(lockPath, "utf8")) as {
        at?: number;
        pid?: number;
      };
      if (typeof meta.at === "number") {
        return { at: meta.at, pid: meta.pid };
      }
    } catch {
      // Empty or partial lock metadata: use the file modification time.
    }
    try {
      return { at: statSync(lockPath).mtimeMs };
    } catch {
      return null;
    }
  }

  /** Unconditionally remove a lock believed to be stale. */
  public removeUrlLock(url: string): void {
    rmSync(this.lockPathFor(url), { force: true });
  }

  /**
   * Best-effort live update from other processes. Polling on every cache
   * access remains the correctness mechanism; the watcher only makes
   * cross-instance invalidation converge sooner.
   */
  public startWatching(listener: () => void): void {
    if (this.#watcher || this.#closed) {
      return;
    }
    try {
      this.#watcher = fsWatch(this.path, { persistent: false }, () => {
        try {
          listener();
        } catch {
          // A listener failure must not break the watcher; polling covers it.
        }
      });
      this.#watcher.on("error", () => {
        // Some filesystems do not support watching; access-time polling still
        // provides cross-instance visibility.
      });
      this.#watcher.unref?.();
    } catch {
      this.#watcher = undefined;
    }
  }

  /**
   * Try to claim the per-URL fetch lock exclusively. Returns a release handle
   * for the winner, or `"held"` when another instance currently owns it.
   */
  public tryAcquireUrlLock(url: string): "held" | UrlLock {
    const lockPath = this.lockPathFor(url);
    const token = randomUUID();

    try {
      const fd = openSync(lockPath, "wx", 0o600);
      try {
        const meta = Buffer.from(
          JSON.stringify({ at: Date.now(), pid: process.pid, token }),
          "utf8",
        );
        let written = 0;
        while (written < meta.length) {
          const count = writeSync(fd, meta.subarray(written));
          if (count <= 0) {
            throw new Error(`Short write to lock file ${lockPath}`);
          }
          written += count;
        }
        fsyncSync(fd);
      } finally {
        closeSync(fd);
      }
    } catch (error) {
      if ((error as NodeJS.ErrnoException).code === "EEXIST") {
        return "held";
      }
      throw error;
    }

    return {
      release: () => {
        // Only remove the lock if it still belongs to this acquisition; a
        // stale-lock reaper may already have handed the path to a successor.
        try {
          const raw = readFileSync(lockPath, "utf8");
          const meta = JSON.parse(raw) as { token?: string };
          if (meta.token !== token) {
            return;
          }
        } catch {
          return;
        }
        rmSync(lockPath, { force: true });
      },
    };
  }

  #appendBytes(bytes: Buffer): void {
    const fd = openSync(this.path, "a");
    try {
      let written = 0;
      while (written < bytes.length) {
        const count = writeSync(fd, bytes.subarray(written));
        if (count <= 0) {
          throw new Error(`Short write to discovery journal ${this.path}`);
        }
        written += count;
      }
      fsyncSync(fd);
    } finally {
      closeSync(fd);
    }
  }

  /**
   * Replay every complete line, dropping a partial final line left by an
   * interrupted append. The file is truncated to the last safely framed
   * prefix so later appends cannot be glued onto the torn bytes.
   */
  #recoverFromTornTail(): DiscoveryJournalEvent[] {
    let buffer: Buffer;
    try {
      buffer = readFileSync(this.path);
    } catch (error) {
      if ((error as NodeJS.ErrnoException).code === "ENOENT") {
        this.#readOffset = 0;
        return [];
      }
      throw error;
    }

    const events: DiscoveryJournalEvent[] = [];
    let position = 0;
    let safeLength = 0;

    while (position < buffer.length) {
      const newlineIndex = buffer.indexOf(0x0a, position);
      const lineEnd = newlineIndex === -1 ? buffer.length : newlineIndex;
      const line = buffer.subarray(position, lineEnd).toString("utf8");
      const event = parseJournalLine(line);

      if (!event) {
        // The first unparseable line is the torn tail (or garbage): every
        // byte from here on is discarded.
        break;
      }

      events.push(event);
      safeLength = newlineIndex === -1 ? buffer.length : newlineIndex + 1;

      if (newlineIndex === -1) {
        break;
      }
      position = newlineIndex + 1;
    }

    if (safeLength < buffer.length) {
      truncateSync(this.path, safeLength);
    } else if (buffer.length > 0 && buffer[buffer.length - 1] !== 0x0a) {
      // The last line is a complete JSON value but lost its framing newline;
      // restore the line terminator so future appends stay on their own line.
      this.#appendBytes(Buffer.from("\n", "utf8"));
    }

    this.#leftover = Buffer.alloc(0);
    this.#readOffset = statSync(this.path).size;
    return events;
  }
}

/**
 * Encode a business/namespace key into a single safe path segment.
 *
 * Every byte that is not an ASCII letter, digit or `-` becomes `_xx`
 * (lowercase hex), so distinct business keys can never map to the same
 * directory — including `a/b` vs `a_b`, or case-different names — and no key
 * can escape the storage root. Over-long keys fall back to a SHA-256 digest.
 */
export function encodeBusinessNamespace(value: string): string {
  let encoded = "";
  for (const byte of Buffer.from(value, "utf8")) {
    const char = String.fromCharCode(byte);
    encoded += /^[A-Za-z0-9-]$/.test(char)
      ? char
      : `_${byte.toString(16).padStart(2, "0")}`;
  }

  if (encoded.length === 0) {
    return "_default";
  }

  if (encoded.length > 120) {
    return `_sha256_${createHash("sha256").update(value, "utf8").digest("hex")}`;
  }

  return encoded;
}

/** Whether a process with the given pid still exists on this host. */
export function isProcessAlive(pid: number): boolean {
  try {
    process.kill(pid, 0);
    return true;
  } catch (error) {
    // ESRCH means the pid is gone; EPERM means it exists but belongs to
    // another user (still a live lock holder).
    return (error as NodeJS.ErrnoException).code !== "ESRCH";
  }
}

/**
 * Resolve the durable storage configuration from the many accepted option
 * spellings. Returns `null` when the caller did not request disk persistence
 * (the cache then behaves exactly as the original in-memory-only cache).
 */
export function resolveDiscoveryStorage(
  options: DiscoveryCacheStorageOptions,
  timeoutMs: number,
): null | ResolvedDiscoveryStorage {
  const sources: DiscoveryCacheStorageOptions[] = [options];
  let enabledByFlag = false;
  let flagPath: string | undefined;

  // Any object-valued option is treated as a nested storage configuration
  // (persistence/storage/disk/store/durable/...), so caller naming does not
  // have to match a fixed list.
  for (const [key, value] of Object.entries(
    options as Record<string, unknown>,
  )) {
    if (
      value !== null &&
      typeof value === "object" &&
      !Array.isArray(value) &&
      Object.getPrototypeOf(value) === Object.prototype
    ) {
      sources.push(value as DiscoveryCacheStorageOptions);
    } else if (
      value === true &&
      /(persist|durable|disk|store|storage|cache)/i.test(key)
    ) {
      enabledByFlag = true;
    } else if (
      typeof value === "string" &&
      value.trim().length > 0 &&
      /^(persist|durable|disk|store|storage)$/i.test(key)
    ) {
      enabledByFlag = true;
      flagPath = value;
    }
  }

  const explicitFile = firstString(sources, FILE_KEYS);
  const explicitDirectory = firstString(sources, DIRECTORY_KEYS);
  const namespace = firstString(sources, NAMESPACE_KEYS) ?? "default";

  let journalPath: string | undefined;
  if (explicitFile !== undefined) {
    journalPath = resolve(explicitFile);
  } else if (explicitDirectory !== undefined) {
    journalPath = join(
      resolve(explicitDirectory),
      encodeBusinessNamespace(namespace),
      DEFAULT_JOURNAL_NAME,
    );
  } else if (flagPath !== undefined) {
    const resolvedFlag = resolve(flagPath);
    journalPath = /\.(jsonl?|log)$/i.test(flagPath)
      ? resolvedFlag
      : join(
          resolvedFlag,
          encodeBusinessNamespace(namespace),
          DEFAULT_JOURNAL_NAME,
        );
  } else if (enabledByFlag) {
    journalPath = join(
      DEFAULT_ROOT_DIRECTORY,
      encodeBusinessNamespace(namespace),
      DEFAULT_JOURNAL_NAME,
    );
  } else if (
    sources.length > 1 &&
    firstString(sources.slice(1), NAMESPACE_KEYS) !== undefined
  ) {
    // A nested config that only names a business still gets a shared root.
    journalPath = join(
      DEFAULT_ROOT_DIRECTORY,
      encodeBusinessNamespace(namespace),
      DEFAULT_JOURNAL_NAME,
    );
  }

  if (journalPath === undefined) {
    return null;
  }

  const journal = new DiscoveryJournal(journalPath);

  return {
    journal,
    journalPath,
    lockWaitMs:
      firstNumber(sources, ["lockWaitMs", "lockTimeoutMs"]) ??
      timeoutMs + 15_000,
    namespace,
    pollIntervalMs: firstNumber(sources, ["pollIntervalMs"]) ?? 10,
    staleLockMs: firstNumber(sources, ["staleLockMs"]) ?? 30_000,
    watch: firstBoolean(sources, "watch") ?? true,
  };
}

function firstBoolean(
  sources: DiscoveryCacheStorageOptions[],
  key: string,
): boolean | undefined {
  for (const source of sources) {
    const value = (source as Record<string, unknown>)[key];
    if (typeof value === "boolean") {
      return value;
    }
  }
  return undefined;
}

function firstNumber(
  sources: DiscoveryCacheStorageOptions[],
  keys: readonly string[],
): number | undefined {
  for (const source of sources) {
    for (const key of keys) {
      const value = (source as Record<string, unknown>)[key];
      if (typeof value === "number" && Number.isFinite(value)) {
        return value;
      }
    }
  }
  return undefined;
}

function firstString(
  sources: DiscoveryCacheStorageOptions[],
  keys: readonly string[],
): string | undefined {
  for (const source of sources) {
    for (const key of keys) {
      const value = (source as Record<string, unknown>)[key];
      if (typeof value === "string" && value.trim().length > 0) {
        return value;
      }
    }
  }
  return undefined;
}

function isJournalEvent(value: unknown): value is DiscoveryJournalEvent {
  if (typeof value !== "object" || value === null) {
    return false;
  }
  const event = value as Record<string, unknown>;
  if (event.type === "put") {
    return (
      typeof event.url === "string" &&
      "data" in event &&
      typeof event.expiresAt === "number" &&
      typeof event.ts === "number"
    );
  }
  if (event.type === "delete") {
    return typeof event.url === "string" && typeof event.ts === "number";
  }
  if (event.type === "clear") {
    return typeof event.ts === "number";
  }
  return false;
}

function parseJournalLine(line: string): DiscoveryJournalEvent | null {
  if (line.trim().length === 0) {
    return null;
  }
  try {
    const value: unknown = JSON.parse(line);
    return isJournalEvent(value) ? value : null;
  } catch {
    return null;
  }
}
