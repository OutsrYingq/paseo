import { once } from "node:events";
import { mkdtemp, readFile, rename, rm } from "node:fs/promises";
import type { IncomingMessage, ServerResponse } from "node:http";
import { Agent, createServer, request } from "node:https";
import type { AddressInfo } from "node:net";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { setTimeout as delay } from "node:timers/promises";
import type { TLSSocket } from "node:tls";
import { afterEach, beforeEach, expect, test } from "vitest";
import { PaseoAdmissionClient } from "./paseo-admission.js";
import {
  createPaseoAdmissionFixture,
  type PaseoAdmissionFixture,
} from "./test-utils/paseo-admission-fixture.js";
import { bindWorkerBridgeTarget, workerBridgeAgent } from "./worker-bridge-tls.js";

let home: string;
let fixture: PaseoAdmissionFixture;
beforeEach(async () => {
  home = await mkdtemp(join(tmpdir(), "paseo-mtls-"));
  fixture = await createPaseoAdmissionFixture(home);
});
afterEach(async () => {
  await fixture?.close();
  if (home) await rm(home, { recursive: true, force: true });
});

test("Central reuses authenticated HTTP connections and replaces them on credential rotation", async () => {
  const client = await PaseoAdmissionClient.create(fixture.config);
  const signal = new AbortController().signal;
  const workerId = "ctr-000000000001";
  const candidates = new Set([workerId]);
  const read = () => client.purgedWorkers(candidates, signal);
  try {
    for (let index = 0; index < 4; index++) expect((await read()).workerIds).toEqual([workerId]);
    expect(fixture.handshakeCount).toBe(1);
    await fixture.rotateAdmissionIdentity();
    expect((await read()).workerIds).toEqual([workerId]);
    expect(fixture.handshakeCount).toBe(2);
  } finally {
    client.close();
  }
  await expect(read()).rejects.toMatchObject({ code: "temporarily_unavailable" });
});

test("Worker connections cannot cross Pod identity or outlive generation retirement", async () => {
  const dir = join(home, "worker");
  await fixture.workerCertificate(dir, "pod-one");
  const [ca, cert, key] = await Promise.all(
    ["ca.pem", "server.pem", "server.key"].map((file) => readFile(join(dir, file))),
  );
  const server = createServer(
    { ca, cert, key, requestCert: true, rejectUnauthorized: true },
    (_request, response) => response.end("ok"),
  );
  const listening = once(server, "listening");
  server.listen(0, "127.0.0.1");
  await listening;
  const authority = new AbortController();
  const replacement = new AbortController();
  const url = `https://127.0.0.1:${(server.address() as AddressInfo).port}`;
  const files = fixture.config.bridgeDirectory;
  const target = {
    url: url.replace("https:", "wss:") + "/v1/process",
    podUid: "pod-one",
    tlsServerName: "pod-one.test",
    workerCaFile: join(files, "worker-ca.pem"),
    clientCertFile: join(files, "client.pem"),
    clientKeyFile: join(files, "client.key"),
  };
  const old = bindWorkerBridgeTarget(target, authority.signal);
  const next = bindWorkerBridgeTarget({ ...target, podUid: "pod-two" }, replacement.signal);
  let requests = 0;
  let handshakes = 0;
  server.on("request", () => requests++);
  server.on("secureConnection", () => handshakes++);
  const get = async (worker: typeof old) => {
    const agent = await workerBridgeAgent(worker);
    const { promise, resolve, reject } = Promise.withResolvers<string>();
    request(url, { agent }, async (response) => {
      try {
        let body = "";
        for await (const chunk of response) body += chunk;
        resolve(body);
      } catch (error) {
        reject(error);
      }
    })
      .once("error", reject)
      .end();
    return promise;
  };
  try {
    expect(await get(old)).toBe("ok");
    expect(await get(old)).toBe("ok");
    expect(handshakes).toBe(1);
    await fixture.rotateBridgeIdentity();
    expect(await get(old)).toBe("ok");
    expect(handshakes).toBe(2);
    await expect(get(next)).rejects.toThrow("Worker bridge TLS identity verification failed");
    authority.abort();
    await expect(get(old)).rejects.toThrow("TLS connection pool is closed");
    const replacementDir = join(home, "replacement");
    await fixture.workerCertificate(replacementDir, "pod-two", target.tlsServerName);
    server.setSecureContext({
      cert: await readFile(join(replacementDir, "server.pem")),
      key: await readFile(join(replacementDir, "server.key")),
      ca,
    });
    expect(await get(next)).toBe("ok");
    expect(requests).toBe(4);
  } finally {
    authority.abort();
    replacement.abort();
    const closed = once(server, "close");
    server.close();
    server.closeAllConnections();
    await closed;
  }
});

async function startWorkerTlsServer(handler: (req: IncomingMessage, res: ServerResponse) => void) {
  const dir = join(home, `worker-${Math.random().toString(16).slice(2, 10)}`);
  await fixture.workerCertificate(dir, "pod-one");
  const [ca, cert, key] = await Promise.all(
    ["ca.pem", "server.pem", "server.key"].map((file) => readFile(join(dir, file))),
  );
  const server = createServer(
    { ca, cert, key, requestCert: true, rejectUnauthorized: true },
    handler,
  );
  let handshakes = 0;
  server.on("secureConnection", () => handshakes++);
  const listening = once(server, "listening");
  server.listen(0, "127.0.0.1");
  await listening;
  const baseUrl = `https://127.0.0.1:${(server.address() as AddressInfo).port}`;
  const files = fixture.config.bridgeDirectory;
  const authority = new AbortController();
  const target = bindWorkerBridgeTarget(
    {
      url: baseUrl.replace("https:", "wss:") + "/v1/process",
      podUid: "pod-one",
      tlsServerName: "pod-one.test",
      workerCaFile: join(files, "worker-ca.pem"),
      clientCertFile: join(files, "client.pem"),
      clientKeyFile: join(files, "client.key"),
    },
    authority.signal,
  );
  const fetchText = async (path: string) => {
    const agent = await workerBridgeAgent(target);
    const { promise, resolve, reject } = Promise.withResolvers<{ status: number; body: string }>();
    request(`${baseUrl}${path}`, { agent }, async (response) => {
      try {
        let body = "";
        for await (const chunk of response) body += chunk;
        resolve({ status: response.statusCode ?? 0, body });
      } catch (error) {
        reject(error);
      }
    })
      .once("error", reject)
      .end();
    return promise;
  };
  return {
    target,
    authority,
    fetchText,
    get handshakes() {
      return handshakes;
    },
    async close() {
      authority.abort();
      const closed = once(server, "close");
      server.close();
      server.closeAllConnections();
      await closed;
    },
  };
}

test("Normal mTLS rotation preserves in-flight HTTP requests while new requests use rotated credentials", async () => {
  const slowStarted = Promise.withResolvers<string>();
  const releaseSlow = Promise.withResolvers<void>();
  const serials = new Map<string, string>();
  const ctx = await startWorkerTlsServer((req, res) => {
    const serial = (req.socket as TLSSocket).getPeerCertificate().serialNumber;
    serials.set(req.url ?? "", serial);
    if (req.url === "/slow") {
      slowStarted.resolve(serial);
      void (async () => {
        await releaseSlow.promise;
        res.writeHead(200);
        res.end("slow-ok");
      })();
      return;
    }
    res.writeHead(200);
    res.end("fast-ok");
  });
  try {
    const slowRequest = ctx.fetchText("/slow");
    const slowSerial = await slowStarted.promise;
    expect(ctx.handshakes).toBe(1);

    await fixture.rotateBridgeIdentity();

    const fastResult = await ctx.fetchText("/fast");
    expect(fastResult).toEqual({ status: 200, body: "fast-ok" });
    expect(ctx.handshakes).toBe(2);
    expect(serials.get("/fast")).toBeTruthy();
    expect(serials.get("/fast")).not.toBe(slowSerial);

    releaseSlow.resolve();
    expect(await slowRequest).toEqual({ status: 200, body: "slow-ok" });

    // Subsequent requests continue reusing the rotated pool without extra handshakes.
    expect(await ctx.fetchText("/fast-2")).toEqual({ status: 200, body: "fast-ok" });
    expect(ctx.handshakes).toBe(2);
  } finally {
    releaseSlow.resolve();
    await ctx.close();
  }
});

test("Transient credential read failure rejects new lookups without killing in-flight requests or reusing old sockets", async () => {
  const slowStarted = Promise.withResolvers<void>();
  const releaseSlow = Promise.withResolvers<void>();
  const ctx = await startWorkerTlsServer((req, res) => {
    if (req.url === "/slow") {
      slowStarted.resolve();
      void (async () => {
        await releaseSlow.promise;
        res.writeHead(200);
        res.end("slow-ok");
      })();
      return;
    }
    res.writeHead(200);
    res.end("ok");
  });
  const certPath = join(fixture.config.bridgeDirectory, "client.pem");
  const backupPath = `${certPath}.missing`;
  let renamed = false;
  try {
    expect(await ctx.fetchText("/warmup")).toEqual({ status: 200, body: "ok" });
    expect(ctx.handshakes).toBe(1);

    const slowRequest = ctx.fetchText("/slow");
    await slowStarted.promise;

    await rename(certPath, backupPath);
    renamed = true;

    await expect(workerBridgeAgent(ctx.target)).rejects.toThrow();
    await expect(workerBridgeAgent(ctx.target)).rejects.toThrow();

    releaseSlow.resolve();
    expect(await slowRequest).toEqual({ status: 200, body: "slow-ok" });

    await rename(backupPath, certPath);
    renamed = false;

    expect(await ctx.fetchText("/after-recovery")).toEqual({ status: 200, body: "ok" });
    // Old agent/socket was drained rather than silently reused after read failure.
    expect(ctx.handshakes).toBe(2);
  } finally {
    releaseSlow.resolve();
    if (renamed) await rename(backupPath, certPath);
    await ctx.close();
  }
});

test("Explicit pool close immediately terminates both current and draining in-flight requests", async () => {
  const slow1Started = Promise.withResolvers<void>();
  const slow2Started = Promise.withResolvers<void>();
  const pendingResponses: ServerResponse[] = [];
  const ctx = await startWorkerTlsServer((req, res) => {
    pendingResponses.push(res);
    if (req.url === "/slow-1") slow1Started.resolve();
    if (req.url === "/slow-2") slow2Started.resolve();
  });
  try {
    const slow1 = ctx.fetchText("/slow-1");
    await slow1Started.promise;
    expect(ctx.handshakes).toBe(1);

    await fixture.rotateBridgeIdentity();

    const slow2 = ctx.fetchText("/slow-2");
    await slow2Started.promise;
    expect(ctx.handshakes).toBe(2);

    // Explicitly revoke/close the pool while slow-1 is on a draining agent and slow-2 is on current.
    ctx.authority.abort();

    await expect(slow1).rejects.toThrow();
    await expect(slow2).rejects.toThrow();
    await expect(workerBridgeAgent(ctx.target)).rejects.toThrow("TLS connection pool is closed");
  } finally {
    for (const res of pendingResponses) res.destroy();
    await ctx.close();
  }
});

test("PaseoAdmissionClient decodes slow structured CP errors past 8s under the 10s timeout", async () => {
  const worker = {
    workerId: "ctr-000000000001",
    serverId: "srv_000000000001",
    password: "test-password",
    workerProviders: ["omp"] as const,
    target: {
      url: "wss://worker.test/v1/process",
      podUid: "pod-one",
      tlsServerName: "worker.test",
    },
    conversations: async () => {
      await delay(8_200);
      return { status: 409, output: { code: "cursor_expired" } };
    },
  };
  fixture.workers.set("slow.test", worker);
  const client = await PaseoAdmissionClient.create(fixture.config);
  const signal = new AbortController().signal;
  try {
    const response = await client.requestAgentConversations(
      worker,
      "/conv-1/events?after=0&delta=1&waitMs=4000",
      signal,
    );
    expect(response).toEqual({ status: 409, output: { code: "cursor_expired" } });
  } finally {
    client.close();
  }
}, 20_000);

test("MtlsConnectionPool preserves worker-bridge-tls DNS SAN, Pod UID URI SAN, and serverAuth EKU checks", async () => {
  const files = fixture.config.bridgeDirectory;
  const checkRejected = async (
    label: string,
    certUid: string,
    certDns: string,
    certUsage: string | null,
    expectedPodUid: string,
    expectedServerName: string,
    expectedMessage: string,
  ) => {
    const dir = join(home, `tls-reject-${label}`);
    await fixture.workerCertificate(dir, certUid, certDns, certUsage);
    const [ca, cert, key] = await Promise.all(
      ["ca.pem", "server.pem", "server.key"].map((file) => readFile(join(dir, file))),
    );
    const server = createServer(
      { ca, cert, key, requestCert: true, rejectUnauthorized: true, minVersion: "TLSv1.3" },
      (_req, res) => res.end("ok"),
    );
    const listening = once(server, "listening");
    server.listen(0, "127.0.0.1");
    await listening;
    const authority = new AbortController();
    const baseUrl = `https://127.0.0.1:${(server.address() as AddressInfo).port}`;
    const target = bindWorkerBridgeTarget(
      {
        url: baseUrl.replace("https:", "wss:") + "/v1/process",
        podUid: expectedPodUid,
        tlsServerName: expectedServerName,
        workerCaFile: join(files, "worker-ca.pem"),
        clientCertFile: join(files, "client.pem"),
        clientKeyFile: join(files, "client.key"),
      },
      authority.signal,
    );
    try {
      const agent = await workerBridgeAgent(target);
      const result = new Promise<string>((resolve, reject) => {
        request(baseUrl, { agent }, async (response) => {
          try {
            let body = "";
            for await (const chunk of response) body += chunk;
            resolve(body);
          } catch (error) {
            reject(error);
          }
        })
          .once("error", reject)
          .end();
      });
      await expect(result).rejects.toThrow(expectedMessage);
    } finally {
      authority.abort();
      const closed = once(server, "close");
      server.close();
      server.closeAllConnections();
      await closed;
    }
  };

  // DNS SAN mismatch (servername check).
  await checkRejected(
    "dns",
    "pod-one",
    "wrong-host.test",
    "serverAuth",
    "pod-one",
    "expected-host.test",
    "Worker bridge TLS hostname verification failed",
  );
  // Pod UID URI SAN mismatch.
  await checkRejected(
    "pod-uid",
    "pod-other",
    "pod-one.test",
    "serverAuth",
    "pod-one",
    "pod-one.test",
    "Worker bridge TLS identity verification failed",
  );
  // Missing serverAuth EKU (no EKU extension on leaf cert; passes OpenSSL, caught by worker-bridge-tls).
  await checkRejected(
    "eku",
    "pod-one",
    "pod-one.test",
    null,
    "pod-one",
    "pod-one.test",
    "Worker bridge TLS identity verification failed",
  );
});

test("Node https.Agent with keepAlive and timeout does not prematurely destroy active streams or long-polls", async () => {
  const dir = join(home, "worker-keepalive-timeout");
  await fixture.workerCertificate(dir, "pod-one", "pod-one.test");
  const [ca, cert, key] = await Promise.all(
    ["ca.pem", "server.pem", "server.key"].map((file) => readFile(join(dir, file))),
  );
  const [clientCert, clientKey] = await Promise.all([
    readFile(join(fixture.config.bridgeDirectory, "client.pem")),
    readFile(join(fixture.config.bridgeDirectory, "client.key")),
  ]);
  const server = createServer(
    { ca, cert, key, requestCert: true, rejectUnauthorized: true, minVersion: "TLSv1.3" },
    (req, res) => {
      if (req.url === "/stream") {
        res.writeHead(200, { "content-type": "application/x-ndjson" });
        res.write('{"seq":1}\n');
        setTimeout(() => {
          res.write('{"seq":2}\n');
          res.end();
        }, 300);
        return;
      }
      if (req.url === "/long-poll") {
        setTimeout(() => {
          res.writeHead(200, { "content-type": "application/json" });
          res.end(JSON.stringify({ cursor: 1, events: [] }));
        }, 300);
        return;
      }
      res.writeHead(404);
      res.end();
    },
  );
  const listening = once(server, "listening");
  server.listen(0, "127.0.0.1");
  await listening;
  const baseUrl = `https://127.0.0.1:${(server.address() as AddressInfo).port}`;
  const agent = new Agent({
    ca,
    cert: clientCert,
    key: clientKey,
    minVersion: "TLSv1.3",
    maxVersion: "TLSv1.3",
    rejectUnauthorized: true,
    keepAlive: true,
    maxFreeSockets: 2,
    timeout: 100,
    servername: "pod-one.test",
    checkServerIdentity: () => undefined,
  });

  const readBody = (path: string) =>
    new Promise<{ status: number; body: string }>((resolve, reject) => {
      request(`${baseUrl}${path}`, { agent }, async (response) => {
        try {
          let body = "";
          for await (const chunk of response) body += chunk;
          resolve({ status: response.statusCode ?? 0, body });
        } catch (error) {
          reject(error);
        }
      })
        .once("error", reject)
        .end();
    });

  try {
    // Both active stream and long-poll exceed the 100ms Agent timeout by 3x without aborting.
    const [streamResult, longPollResult] = await Promise.all([
      readBody("/stream"),
      readBody("/long-poll"),
    ]);
    expect(streamResult).toEqual({ status: 200, body: '{"seq":1}\n{"seq":2}\n' });
    expect(longPollResult).toEqual({
      status: 200,
      body: JSON.stringify({ cursor: 1, events: [] }),
    });
  } finally {
    agent.destroy();
    const closed = once(server, "close");
    server.close();
    server.closeAllConnections();
    await closed;
  }
});
