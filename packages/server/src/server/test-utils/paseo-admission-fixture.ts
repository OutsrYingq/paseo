import { execFile } from "node:child_process";
import { randomUUID } from "node:crypto";
import { once } from "node:events";
import { copyFile, mkdir, readFile } from "node:fs/promises";
import type { ServerResponse } from "node:http";
import { createServer } from "node:https";
import type { AddressInfo } from "node:net";
import { join } from "node:path";
import type { TLSSocket } from "node:tls";
import { promisify } from "node:util";
import type { PaseoAdmissionConfig } from "../config-environment.js";
import type { PaseoAdmission } from "../paseo-admission.js";

const run = promisify(execFile);
const centralUri = "spiffe://agent-platform/paseo-admission/central";
const bridgeUri = "spiffe://agent-platform/worker-bridge";
const keyArgs = ["-newkey", "ec", "-pkeyopt", "ec_paramgen_curve:prime256v1", "-nodes"];
const openssl = async (cwd: string, ...args: string[]) => {
  await run("openssl", args, { cwd, timeout: 10_000, windowsHide: true });
};

type Worker = Pick<
  PaseoAdmission,
  "workerId" | "serverId" | "target" | "workerProviders" | "terminalUrl"
> & {
  password: string;
  released?: boolean;
  revision?: number;
  reachability?: "connected" | "unreachable" | "unknown";
  conversations?: (
    suffix: string,
    method: string,
    body: string,
  ) => { status: number; output: object } | Promise<{ status: number; output: object }>;
};

export interface PaseoAdmissionFixture {
  config: PaseoAdmissionConfig;
  workers: Map<string, Worker>;
  readonly admitCount: number;
  readonly handshakeCount: number;
  rotateAdmissionIdentity(): Promise<void>;
  rotateBridgeIdentity(): Promise<void>;
  publishWorkerStates(): void;
  disconnectWorkerStateStreams(): void;
  workerCertificate(dir: string, uid: string, dns?: string, usage?: string | null): Promise<void>;
  close(): Promise<void>;
}

export async function createPaseoAdmissionFixture(root: string): Promise<PaseoAdmissionFixture> {
  const tlsDirectory = join(root, "admission-tls");
  const bridgeDirectory = join(root, "bridge-tls");
  await Promise.all([mkdir(tlsDirectory), mkdir(bridgeDirectory)]);
  await openssl(
    tlsDirectory,
    "req",
    "-x509",
    ...keyArgs,
    "-keyout",
    "ca.key",
    "-out",
    "ca.crt",
    "-subj",
    "/CN=Paseo fixture CA",
    "-days",
    "1",
    "-addext",
    "basicConstraints=critical,CA:TRUE",
  );

  async function issue(
    dir: string,
    name: string,
    extension: string,
    usage: string | null,
    ext = "pem",
  ) {
    await openssl(
      dir,
      "req",
      "-new",
      ...keyArgs,
      "-keyout",
      `${name}.key`,
      "-out",
      `${name}.csr`,
      "-subj",
      `/CN=${name}`,
      "-addext",
      `subjectAltName=${extension}`,
      ...(usage ? ["-addext", `extendedKeyUsage=${usage}`] : []),
    );
    await openssl(
      dir,
      "x509",
      "-req",
      "-in",
      `${name}.csr`,
      "-CA",
      join(tlsDirectory, "ca.crt"),
      "-CAkey",
      join(tlsDirectory, "ca.key"),
      "-set_serial",
      `0x${randomUUID().replaceAll("-", "")}`,
      "-copy_extensions",
      "copy",
      "-days",
      "1",
      "-out",
      `${name}.${ext}`,
    );
  }

  await Promise.all([
    issue(tlsDirectory, "cp", "IP:127.0.0.1", "serverAuth"),
    issue(tlsDirectory, "tls", `URI:${centralUri}`, "clientAuth", "crt"),
    issue(bridgeDirectory, "client", `URI:${bridgeUri}/central`, "clientAuth"),
    copyFile(join(tlsDirectory, "ca.crt"), join(bridgeDirectory, "worker-ca.pem")),
  ]);
  const workers = new Map<string, Worker>();
  let admitCount = 0;
  let sequence = 0;
  const version = () => ({ epoch: 1, sequence: ++sequence });
  const permissions: PaseoAdmission["permissions"] = [
    "daemon.read",
    "daemon.manage",
    "tunnel.manage",
    "access.manage",
    "workspace.read",
    "workspace.write",
    "workspace.manage",
    "automation.manage",
    "hub.execute",
  ];
  const [ca, cert, key] = await Promise.all(
    ["ca.crt", "cp.pem", "cp.key"].map((file) => readFile(join(tlsDirectory, file))),
  );
  const server = createServer({
    ca,
    cert,
    key,
    requestCert: true,
    rejectUnauthorized: true,
    minVersion: "TLSv1.3",
  });
  let handshakeCount = 0;
  server.on("secureConnection", () => handshakeCount++);
  const stateStreams = new Set<ServerResponse>();
  const workerStatesLine = () =>
    JSON.stringify({
      version: version(),
      workers: Object.fromEntries(
        [...workers.values()].map((worker) => {
          const revision = worker.revision ?? 1;
          const state = worker.released ? "released" : (worker.reachability ?? "connected");
          return [
            worker.workerId,
            state === "released" || state === "unknown"
              ? { state, revision }
              : { state, revision, podUid: worker.target.podUid },
          ];
        }),
      ),
    }) + "\n";
  server.on("request", async (request, response) => {
    const reply = (status: number, value: object) => {
      response.writeHead(status, { "content-type": "application/json" });
      response.end(JSON.stringify(value));
    };
    if ((request.socket as TLSSocket).getPeerCertificate().subjectaltname !== `URI:${centralUri}`) {
      reply(403, { code: "authorization_revoked" });
      return;
    }
    if (request.method === "GET" && request.url === "/internal/paseo/v1/worker-states") {
      response.writeHead(200, { "content-type": "application/x-ndjson" });
      stateStreams.add(response);
      response.once("close", () => stateStreams.delete(response));
      response.write(workerStatesLine());
      return;
    }
    const conversationRoute =
      /^\/internal\/paseo\/v1\/workers\/([^/]+)\/agent-conversations(.*)$/.exec(request.url ?? "");
    if (conversationRoute) {
      const [, workerId, suffix] = conversationRoute;
      const worker = [...workers.values()].find((entry) => entry.workerId === workerId);
      if (!worker?.conversations || request.headers["x-ap-pod-uid"] !== worker.target.podUid) {
        reply(404, { code: "unknown_worker" });
        return;
      }
      let body = "";
      for await (const chunk of request) body += chunk;
      const { status, output } = await worker.conversations(suffix!, request.method!, body);
      reply(status, output);
      return;
    }
    if (
      request.method !== "POST" ||
      !["/internal/paseo/v1/remote-admit", "/internal/paseo/v1/purged-workers"].includes(
        request.url ?? "",
      )
    ) {
      reply(404, { code: "unknown_worker" });
      return;
    }
    void (async () => {
      const chunks: Buffer[] = [];
      for await (const chunk of request as AsyncIterable<Buffer>) chunks.push(chunk);
      const input = JSON.parse(Buffer.concat(chunks).toString("utf8"));
      if (request.url === "/internal/paseo/v1/purged-workers") {
        const present = new Set([...workers.values()].map((worker) => worker.workerId));
        reply(200, {
          version: version(),
          workerIds: input.workerIds.filter((id: string) => !present.has(id)),
        });
        return;
      }
      admitCount++;
      if (input.mode !== "online-v2") {
        reply(400, { code: "incompatible_admission_protocol" });
        return;
      }
      const worker = workers.get(input.host);
      if (!worker || worker.password !== input.password) {
        reply(worker ? 401 : 404, { code: worker ? "invalid_credentials" : "unknown_worker" });
        return;
      }
      if (worker.released) {
        reply(409, { code: "worker_released" });
        return;
      }
      const { workerId, serverId, target, workerProviders, terminalUrl } = worker;
      reply(200, {
        version: version(),
        revision: worker.revision ?? 1,
        workerId,
        serverId,
        target,
        workerProviders,
        terminalUrl,
        ...(worker.conversations ? { agentConversationsVersion: "1" } : {}),
        permissions,
      });
    })().catch(() => {
      response.writeHead(400);
      response.end();
    });
  });
  const listening = once(server, "listening");
  server.listen(0, "127.0.0.1");
  await listening;
  return {
    config: {
      origin: `https://127.0.0.1:${(server.address() as AddressInfo).port}`,
      tlsDirectory,
      bridgeDirectory,
    },
    workers,
    publishWorkerStates() {
      const line = workerStatesLine();
      for (const response of stateStreams) response.write(line);
    },
    disconnectWorkerStateStreams() {
      for (const response of stateStreams) response.destroy();
    },
    get admitCount() {
      return admitCount;
    },
    get handshakeCount() {
      return handshakeCount;
    },
    rotateAdmissionIdentity() {
      return issue(tlsDirectory, "tls", `URI:${centralUri}`, "clientAuth", "crt");
    },
    rotateBridgeIdentity() {
      return issue(bridgeDirectory, "client", `URI:${bridgeUri}/central`, "clientAuth");
    },
    async workerCertificate(
      dir: string,
      uid: string,
      dns = `${uid}.test`,
      usage: string | null = "serverAuth",
    ) {
      await mkdir(dir);
      await issue(dir, "server", `DNS:${dns},URI:${bridgeUri}/worker/${uid}`, usage);
      await copyFile(join(tlsDirectory, "ca.crt"), join(dir, "ca.pem"));
    },
    async close() {
      const closed = once(server, "close");
      server.close();
      server.closeAllConnections();
      await closed;
    },
  };
}
