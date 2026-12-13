import { once } from "node:events";
import { mkdtemp, readFile, rm } from "node:fs/promises";
import { createServer } from "node:https";
import type { AddressInfo } from "node:net";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { afterEach, beforeEach, expect, test } from "vitest";
import {
  createPaseoAdmissionFixture,
  type PaseoAdmissionFixture,
} from "./test-utils/paseo-admission-fixture.js";
import { bindWorkerBridgeTarget } from "./worker-bridge-tls.js";
import { requestWorkerWorkspaceGit } from "./worker-workspace-reader.js";

let home: string;
let fixture: PaseoAdmissionFixture;

beforeEach(async () => {
  home = await mkdtemp(join(tmpdir(), "paseo-workspace-reader-"));
  fixture = await createPaseoAdmissionFixture(home);
});

afterEach(async () => {
  await fixture?.close();
  if (home) await rm(home, { recursive: true, force: true });
});

test("requestWorkerWorkspaceGit classifies 200 malformed JSON as status 500 instead of 503", async () => {
  const dir = join(home, "worker");
  await fixture.workerCertificate(dir, "pod-one");
  const [ca, cert, key] = await Promise.all(
    ["ca.pem", "server.pem", "server.key"].map((file) => readFile(join(dir, file))),
  );
  const server = createServer(
    { ca, cert, key, requestCert: true, rejectUnauthorized: true },
    (req, res) => {
      req.resume();
      res.writeHead(200, { "content-type": "application/json" });
      res.end("{not-valid-json");
    },
  );
  const listening = once(server, "listening");
  server.listen(0, "127.0.0.1");
  await listening;
  const files = fixture.config.bridgeDirectory;
  const authority = new AbortController();
  const target = bindWorkerBridgeTarget(
    {
      url: `wss://127.0.0.1:${(server.address() as AddressInfo).port}/v1/process`,
      podUid: "pod-one",
      tlsServerName: "pod-one.test",
      workerCaFile: join(files, "worker-ca.pem"),
      clientCertFile: join(files, "client.pem"),
      clientKeyFile: join(files, "client.key"),
    },
    authority.signal,
  );
  try {
    await expect(
      requestWorkerWorkspaceGit(
        target,
        { operation: "status", cwd: "/workspace", project: "demo" },
        new AbortController().signal,
      ),
    ).rejects.toMatchObject({
      status: 500,
      message: "Invalid Worker Git response",
    });
  } finally {
    authority.abort();
    const closed = once(server, "close");
    server.close();
    server.closeAllConnections();
    await closed;
  }
});
