import { randomUUID } from "node:crypto";
import { once } from "node:events";
import { mkdtemp, readFile, rm } from "node:fs/promises";
import { createServer } from "node:http";
import type { AddressInfo } from "node:net";
import { tmpdir } from "node:os";
import path from "node:path";
import pino from "pino";
import { expect, test } from "vitest";
import { WebSocketServer } from "ws";
import { loadOrCreateDaemonKeyPair } from "../daemon-keypair.js";
import { HubRelationshipController } from "../hub/relationship-controller.js";
import { DirectHubRelationshipRemote } from "../hub/relationship-remote.js";
import type { RemoteHubEvent } from "./remote-hub-protocol.js";
import { openResidentHub } from "./resident-hub.js";

const logger = pino({ level: "silent" });

test("resident pauses a broader relationship until its grants are explicitly narrowed", async () => {
  const paseoHome = await mkdtemp(path.join(tmpdir(), "paseo-resident-hub-"));
  const relationshipPath = path.join(paseoHome, "hub-relationship.json");
  const serverId = randomUUID();
  const daemonId = randomUUID();
  const paths: string[] = [];
  const server = createServer(async (request, response) => {
    paths.push(`${request.method} ${request.url}`);
    if (request.method === "DELETE") {
      response.writeHead(204).end();
      return;
    }
    const chunks: Buffer[] = [];
    for await (const chunk of request) chunks.push(chunk);
    const { permissions } = JSON.parse(Buffer.concat(chunks).toString());
    response.setHeader("content-type", "application/json");
    response.end(JSON.stringify({ daemonId, webSocketUrl: `${origin.replace("http:", "ws:")}/socket`, permissions }));
  });
  const sockets = new WebSocketServer({ server });
  const credentials: (string | undefined)[] = [];
  sockets.on("connection", (_socket, request) => credentials.push(request.headers.authorization));
  server.listen(0, "127.0.0.1");
  await once(server, "listening");
  const origin = `http://127.0.0.1:${(server.address() as AddressInfo).port}`;
  const { publicKeyB64 } = await loadOrCreateDaemonKeyPair(paseoHome, logger);
  const stock = new HubRelationshipController({
    paseoHome,
    hostname: "fixture",
    serverId,
    daemonPublicKey: publicKeyB64,
    logger,
    remote: new DirectHubRelationshipRemote(),
    createDaemonId: () => daemonId,
    async attachSocket() {},
    updateAttachedPermissions() {},
  });
  let opened: RemoteHubEvent | undefined;
  const resident = openResidentHub({
    paseoHome,
    serverId,
    logger,
    signal: new AbortController().signal,
    publish(event) {
      if (event.type === "hubOpened") opened = event;
    },
  });
  const permissions = ["daemon.read", "daemon.manage", "hub.execute"];
  try {
    const seedSocket = once(sockets, "connection");
    await stock.connect({ hubUrl: origin, token: "fixture-token", permissions });
    await seedSocket;
    await stock.stop();
    const stored = await readFile(relationshipPath, "utf8");

    const epoch = randomUUID();
    await resident.execute({ kind: "hubStart", epoch, hostname: "fixture" });
    expect(await readFile(relationshipPath, "utf8") === stored).toBe(true);
    const status = await resident.execute({
      kind: "hubManage",
      epoch,
      request: { type: "hub.management.daemon.get_status.request", requestId: "status" },
    });
    expect(status?.payload.status).toMatchObject({ daemonId, permissions, lastError: expect.stringContaining("paused") });
    await expect(resident.execute({
      kind: "hubManage",
      epoch,
      request: { type: "hub.management.daemon.permissions.update.request", requestId: "grant", grant: ["access.manage"], revoke: [] },
    })).rejects.toThrow("permission ceiling");

    const partiallyNarrowed = await resident.execute({
      kind: "hubManage",
      epoch,
      request: { type: "hub.management.daemon.permissions.update.request", requestId: "first", grant: [], revoke: ["daemon.read"] },
    });
    expect(partiallyNarrowed?.payload.status).toMatchObject({ permissions: ["daemon.manage", "hub.execute"], lastError: expect.stringContaining("paused") });
    expect(credentials).toHaveLength(1);
    await resident.execute({
      kind: "hubManage",
      epoch,
      request: { type: "hub.management.daemon.permissions.update.request", requestId: "second", grant: [], revoke: ["daemon.manage"] },
    });
    await expect.poll(() => opened).toMatchObject({ epoch, daemonId, permissions: ["hub.execute"] });
    expect(credentials.length === 2 && credentials[0] === credentials[1]).toBe(true);

    await resident.execute({ kind: "hubStop", epoch });
    await expect(resident.execute({ kind: "hubStop", epoch })).rejects.toThrow("worker_hub_epoch_inactive");
    expect(paths).toEqual(["POST /api/daemons/enroll", `PATCH /api/daemons/${daemonId}`, `PATCH /api/daemons/${daemonId}`]);
  } finally {
    await Promise.all([stock.stop(), resident.close()]);
    for (const socket of sockets.clients) socket.terminate();
    await new Promise<void>((resolve) => sockets.close(() => resolve()));
    await new Promise<void>((resolve) => server.close(() => resolve()));
    await rm(paseoHome, { recursive: true, force: true });
  }
});
