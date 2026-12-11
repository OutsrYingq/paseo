import { once } from "node:events";
import { mkdtemp, readFile, rm } from "node:fs/promises";
import { createServer, request } from "node:https";
import type { AddressInfo } from "node:net";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { afterEach, beforeEach, expect, test } from "vitest";
import { PaseoAdmissionClient } from "./paseo-admission.js";
import { createPaseoAdmissionFixture, type PaseoAdmissionFixture } from "./test-utils/paseo-admission-fixture.js";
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
  const [ca, cert, key] = await Promise.all(["ca.pem", "server.pem", "server.key"].map((file) => readFile(join(dir, file))));
  const server = createServer({ ca, cert, key, requestCert: true, rejectUnauthorized: true }, (_request, response) => response.end("ok"));
  const listening = once(server, "listening");
  server.listen(0, "127.0.0.1");
  await listening;
  const authority = new AbortController();
  const replacement = new AbortController();
  const url = `https://127.0.0.1:${(server.address() as AddressInfo).port}`;
  const files = fixture.config.bridgeDirectory;
  const target = { url: url.replace("https:", "wss:") + "/v1/process", podUid: "pod-one", tlsServerName: "pod-one.test", workerCaFile: join(files, "worker-ca.pem"), clientCertFile: join(files, "client.pem"), clientKeyFile: join(files, "client.key") };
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
    }).once("error", reject).end();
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
