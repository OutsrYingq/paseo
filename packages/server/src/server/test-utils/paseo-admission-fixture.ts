import { execFile } from "node:child_process";
import { randomUUID } from "node:crypto";
import { once } from "node:events";
import { copyFile, mkdir, readFile } from "node:fs/promises";
import { createServer } from "node:https";
import type { AddressInfo } from "node:net";
import { join } from "node:path";
import type { TLSSocket } from "node:tls";
import { promisify } from "node:util";
import type { PaseoAdmissionConfig } from "../config-environment.js";
import type { PaseoLease } from "../paseo-admission.js";

const run = promisify(execFile);
const centralUri = "spiffe://agent-platform/paseo-admission/central";
const bridgeUri = "spiffe://agent-platform/worker-bridge";
const keyArgs = ["-newkey", "ec", "-pkeyopt", "ec_paramgen_curve:prime256v1", "-nodes"];
const openssl = async (cwd: string, ...args: string[]) => {
  await run("openssl", args, { cwd, timeout: 10_000 });
};

type Worker = Pick<PaseoLease, "workerId" | "serverId" | "target" | "workerProviders"> & {
  password: string;
  lifetimeMs?: number;
  renewUnavailable?: boolean;
  released?: boolean;
};

function rejectedWorker(current: Worker, previous: Worker | undefined) {
  if (previous && previous.password !== current.password) {
    return { status: 403, code: "authorization_revoked" };
  }
  if (current.released) {
    return { status: 409, code: "worker_released" };
  }
  if (previous && previous.target.podUid !== current.target.podUid) {
    return { status: 409, code: "target_changed" };
  }
  if (previous && current.renewUnavailable) {
    return { status: 503, code: "temporarily_unavailable" };
  }
  return undefined;
}

export interface PaseoAdmissionFixture {
  config: PaseoAdmissionConfig;
  workers: Map<string, Worker>;
  renewals: ReadonlyMap<string, number>;
  readonly admitCount: number;
  workerCertificate(dir: string, uid: string): Promise<void>;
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

  async function issue(dir: string, name: string, extension: string, usage: string, ext = "pem") {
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
      "-addext",
      `extendedKeyUsage=${usage}`,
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
  const grants = new Map<string, { host: string; worker: Worker }>();
  const renewals = new Map<string, number>();
  let admitCount = 0;
  const permissions: PaseoLease["permissions"] = [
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
  server.on("request", (request, response) => {
    const reply = (status: number, value: object) => {
      response.writeHead(status, { "content-type": "application/json" });
      response.end(JSON.stringify(value));
    };
    if ((request.socket as TLSSocket).getPeerCertificate().subjectaltname !== `URI:${centralUri}`) {
      reply(403, { code: "authorization_revoked" });
      return;
    }
    const admit = request.url === "/internal/paseo/v1/remote-admit";
    const renew = request.url === "/internal/paseo/v1/remote-renew";
    if (request.method !== "POST" || (!admit && !renew)) {
      reply(404, { code: "unknown_worker" });
      return;
    }
    void (async () => {
      const chunks: Buffer[] = [];
      for await (const chunk of request as AsyncIterable<Buffer>) chunks.push(chunk);
      const input = JSON.parse(Buffer.concat(chunks).toString("utf8"));
      if (admit) admitCount++;
      const previous = renew ? grants.get(input.grant) : undefined;
      const host = admit ? input.host : previous?.host;
      const worker = workers.get(host);
      if (renew && host) renewals.set(host, (renewals.get(host) ?? 0) + 1);
      if (!worker || (admit && worker.password !== input.password)) {
        reply(worker ? 401 : 404, { code: worker ? "invalid_credentials" : "unknown_worker" });
        return;
      }
      const rejected = rejectedWorker(worker, previous?.worker);
      if (rejected) {
        reply(rejected.status, { code: rejected.code });
        return;
      }
      const { workerId, serverId, target, workerProviders } = worker;
      const grant = randomUUID();
      if (renew) grants.delete(input.grant);
      grants.set(grant, { host, worker });
      reply(200, {
        workerId,
        serverId,
        target,
        workerProviders,
        permissions,
        grant,
        expiresAt: Date.now() + (worker.lifetimeMs ?? 60_000),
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
    renewals,
    get admitCount() {
      return admitCount;
    },
    async workerCertificate(dir: string, uid: string) {
      await mkdir(dir);
      await issue(dir, "server", `DNS:${uid}.test,URI:${bridgeUri}/worker/${uid}`, "serverAuth");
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
