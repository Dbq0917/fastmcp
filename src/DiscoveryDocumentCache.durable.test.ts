import {
  appendFileSync,
  mkdtempSync,
  readdirSync,
  readFileSync,
  rmSync,
  writeFileSync,
} from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { setTimeout as delay } from "timers/promises";
import { afterEach, beforeEach, describe, expect, test, vi } from "vitest";

import {
  DiscoveryDocumentCache,
  type DiscoveryDocumentCacheOptions,
} from "./DiscoveryDocumentCache.js";

const URL = "https://idp.example.com/.well-known/openid-configuration";

function futureExpiry(): number {
  return Date.now() + 60_000;
}

function jsonResponse(body: unknown): Response {
  return {
    json: async () => body,
    ok: true,
  } as unknown as Response;
}

describe("DiscoveryDocumentCache durable cross-instance layer", () => {
  let directories: string[];
  let caches: DiscoveryDocumentCache[];

  beforeEach(() => {
    directories = [];
    caches = [];
  });

  afterEach(() => {
    for (const cache of caches) {
      cache.destroy();
    }
    for (const directory of directories) {
      rmSync(directory, { force: true, recursive: true });
    }
    vi.restoreAllMocks();
  });

  function makeDirectory(prefix: string): string {
    const directory = mkdtempSync(join(tmpdir(), `ddc-${prefix}-`));
    directories.push(directory);
    return directory;
  }

  function makeCache(
    options: DiscoveryDocumentCacheOptions | string,
  ): DiscoveryDocumentCache {
    const cache = new DiscoveryDocumentCache(options);
    caches.push(cache);
    return cache;
  }

  test("restart reuses the persisted document and never fetches again", async () => {
    const directory = makeDirectory("restart");
    const document = {
      issuer: "https://idp.example.com",
      jwks_uri: "https://idp.example.com/.well-known/jwks.json",
    };
    const fetchSpy = vi
      .spyOn(globalThis, "fetch")
      .mockResolvedValueOnce(jsonResponse(document));

    const first = makeCache({ cacheDir: directory, ttl: 60_000 });
    await expect(first.get(URL)).resolves.toEqual(document);
    expect(fetchSpy).toHaveBeenCalledTimes(1);

    const journalPath = first.storagePath as string;
    expect(readFileSync(journalPath, "utf8")).toContain('"type":"put"');

    first.destroy();
    caches = caches.filter((cache) => cache !== first);

    // A brand-new process/instance pointing at the same directory.
    const restarted = makeCache({ cacheDir: directory, ttl: 60_000 });
    expect(restarted.has(URL)).toBe(true);
    await expect(restarted.get(URL)).resolves.toEqual(document);
    expect(fetchSpy).toHaveBeenCalledTimes(1);
  });

  test("two instances coming online together fetch the shared URL only once", async () => {
    const directory = makeDirectory("cluster");
    const document = { generation: 1, issuer: "https://idp.example.com" };
    let fetchCount = 0;
    const fetchSpy = vi
      .spyOn(globalThis, "fetch")
      .mockImplementation(async () => {
        fetchCount += 1;
        await delay(80);
        return jsonResponse(document);
      });

    const instanceA = makeCache({ cacheDir: directory, pollIntervalMs: 5 });
    const instanceB = makeCache({ cacheDir: directory, pollIntervalMs: 5 });

    const [resultA, resultB] = await Promise.all([
      instanceA.get(URL),
      instanceB.get(URL),
    ]);

    expect(resultA).toEqual(document);
    expect(resultB).toEqual(document);
    expect(fetchCount).toBe(1);
    expect(fetchSpy).toHaveBeenCalledTimes(1);

    const lockFiles = readdirSync(join(directory, "default", "locks"));
    expect(lockFiles).toHaveLength(0);
  });

  test("an interrupted save loses only the partial final journal line", () => {
    const directory = makeDirectory("torn");
    const urlA = "https://a.example.com/.well-known/openid-configuration";
    const urlB = "https://b.example.com/.well-known/openid-configuration";
    const documentA = { issuer: "https://a.example.com" };
    const documentB = { issuer: "https://b.example.com" };

    const journalFile = join(directory, "manual.jsonl");
    const line = (event: Record<string, unknown>): string =>
      `${JSON.stringify(event)}\n`;

    writeFileSync(
      journalFile,
      line({
        data: documentA,
        expiresAt: futureExpiry(),
        ts: 1,
        type: "put",
        url: urlA,
      }) +
        line({
          data: documentB,
          expiresAt: futureExpiry(),
          ts: 2,
          type: "put",
          url: urlB,
        }) +
        // The final append was cut off mid-write (power loss / crash).
        '{"type":"put","url":"https://torn.example.com/config","data":{"issuer":"bro',
    );

    const recovered = makeCache({ journalFile });

    expect(recovered.has(urlA)).toBe(true);
    expect(recovered.has(urlB)).toBe(true);
    expect(recovered.has("https://torn.example.com/config")).toBe(false);

    const repaired = readFileSync(journalFile, "utf8");
    expect(repaired.endsWith("\n")).toBe(true);
    expect(repaired).not.toContain("torn.example");
    expect(
      repaired.split("\n").filter((entry) => entry.length > 0),
    ).toHaveLength(2);
  });

  test("torn tail appended after real writes is truncated on recovery", async () => {
    const directory = makeDirectory("torn-live");
    const document = { issuer: "https://idp.example.com" };
    const fetchSpy = vi
      .spyOn(globalThis, "fetch")
      .mockResolvedValueOnce(jsonResponse(document));

    const first = makeCache({ cacheDir: directory });
    await first.get(URL);
    const journalPath = first.storagePath as string;
    first.destroy();
    caches = caches.filter((cache) => cache !== first);

    appendFileSync(
      journalPath,
      JSON.stringify({
        data: { partial: true },
        expiresAt: futureExpiry(),
        ts: 9,
        type: "put",
        url: "https://crash.example.com",
      }).slice(0, 42),
    );

    const recovered = makeCache({ cacheDir: directory });
    expect(recovered.has(URL)).toBe(true);
    expect(recovered.has("https://crash.example.com")).toBe(false);
    expect(await recovered.get(URL)).toEqual(document);
    expect(fetchSpy).toHaveBeenCalledTimes(1);

    const repaired = readFileSync(journalPath, "utf8");
    expect(repaired).not.toContain("crash.example");
    expect(repaired.endsWith("\n")).toBe(true);
  });

  test("clear(url) is invalidated immediately in every other live instance", async () => {
    const directory = makeDirectory("invalidate");
    const oldDocument = { issuer: "https://idp.example.com", version: 1 };
    const newDocument = { issuer: "https://idp.example.com", version: 2 };
    const fetchSpy = vi
      .spyOn(globalThis, "fetch")
      .mockResolvedValueOnce(jsonResponse(oldDocument))
      .mockResolvedValueOnce(jsonResponse(newDocument));

    const instanceA = makeCache({ cacheDir: directory, pollIntervalMs: 5 });
    const instanceB = makeCache({ cacheDir: directory, pollIntervalMs: 5 });

    await instanceA.get(URL);
    expect(await instanceB.get(URL)).toEqual(oldDocument);
    expect(fetchSpy).toHaveBeenCalledTimes(1);

    // The configuration was withdrawn on instance A (user logout / revoke).
    instanceA.clear(URL);

    // Instance B must observe the tombstone on its next synchronous check,
    // without waiting for its TTL.
    expect(instanceB.has(URL)).toBe(false);
    expect(instanceB.size).toBe(0);
    expect(instanceA.has(URL)).toBe(false);

    // An instance started after the revocation replays the tombstone too.
    const instanceC = makeCache({ cacheDir: directory });
    expect(instanceC.has(URL)).toBe(false);

    // The next request goes back upstream and receives the fresh document.
    await expect(instanceB.get(URL)).resolves.toEqual(newDocument);
    expect(fetchSpy).toHaveBeenCalledTimes(2);
  });

  test("businesses sharing one machine and directory cannot see each other", async () => {
    const root = makeDirectory("businesses");
    const sharedUrl =
      "https://shared-idp.example.com/.well-known/openid-configuration";
    const documentA = { business: "acme", config: "config-for-acme" };
    const documentB = { business: "globex", config: "config-for-globex" };

    const fetchSpy = vi
      .spyOn(globalThis, "fetch")
      .mockResolvedValueOnce(jsonResponse(documentA))
      .mockResolvedValueOnce(jsonResponse(documentB));

    const cacheA = makeCache({ business: "acme", cacheDir: root });
    const cacheB = makeCache({ cacheDir: root, namespace: "globex" });

    await expect(cacheA.get(sharedUrl)).resolves.toEqual(documentA);
    await expect(cacheB.get(sharedUrl)).resolves.toEqual(documentB);
    expect(fetchSpy).toHaveBeenCalledTimes(2);

    // Repeated reads stay inside each business's own namespace.
    await expect(cacheA.get(sharedUrl)).resolves.toEqual(documentA);
    await expect(cacheB.get(sharedUrl)).resolves.toEqual(documentB);
    expect(fetchSpy).toHaveBeenCalledTimes(2);

    expect(cacheA.storagePath).toBe(join(root, "acme", "journal.jsonl"));
    expect(cacheB.storagePath).toBe(join(root, "globex", "journal.jsonl"));

    const journalA = readFileSync(cacheA.storagePath as string, "utf8");
    const journalB = readFileSync(cacheB.storagePath as string, "utf8");
    expect(journalA).toContain("config-for-acme");
    expect(journalA).not.toContain("config-for-globex");
    expect(journalB).toContain("config-for-globex");
    expect(journalB).not.toContain("config-for-acme");

    // Restarting business B with the same business key restores only B.
    cacheB.destroy();
    caches = caches.filter((cache) => cache !== cacheB);
    const restartedB = makeCache({ business: "globex", cacheDir: root });
    expect(restartedB.has(sharedUrl)).toBe(true);
    await expect(restartedB.get(sharedUrl)).resolves.toEqual(documentB);
    expect(fetchSpy).toHaveBeenCalledTimes(2);
  });

  test("encodes colliding business keys into distinct namespace paths", () => {
    const root = makeDirectory("collisions");
    const withSlash = makeCache({ business: "a/b", cacheDir: root });
    const withUnderscore = makeCache({ business: "a_b", cacheDir: root });
    const uppercase = makeCache({ business: "Acme", cacheDir: root });
    const lowercase = makeCache({ business: "acme", cacheDir: root });

    const paths = [
      withSlash.storagePath,
      withUnderscore.storagePath,
      uppercase.storagePath,
      lowercase.storagePath,
    ];
    expect(new Set(paths).size).toBe(4);

    for (const path of paths) {
      expect(path).toContain(root);
    }
  });

  test("accepts the nested persistence configuration shape", async () => {
    const directory = makeDirectory("nested");
    const document = { nested: true };
    const fetchSpy = vi
      .spyOn(globalThis, "fetch")
      .mockResolvedValueOnce(jsonResponse(document));

    const cache = makeCache({
      persistence: { directory, tenant: "nested-tenant" },
    });
    await expect(cache.get(URL)).resolves.toEqual(document);
    expect(cache.storagePath).toBe(
      join(directory, "nested-tenant", "journal.jsonl"),
    );
    expect(fetchSpy).toHaveBeenCalledTimes(1);
  });
});
