import { execFile } from "node:child_process";
import { randomUUID } from "node:crypto";
import { chmod, mkdir, mkdtemp, readFile, rename, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { fileURLToPath } from "node:url";
import { promisify } from "node:util";
import { DaemonClient, type WebSocketLike } from "@getpaseo/client/internal/daemon-client";
import pino from "pino";
import { expect, test, vi } from "vitest";
import { WebSocket } from "ws";
import { withTimeout } from "../utils/promise-timeout.js";
import { resolveLogicalHostConfigs, type WorkerBridgeTarget } from "./logical-host-config.js";
import { LogicalHost } from "./logical-hosts.js";
import { createTestPaseoDaemon, type TestPaseoDaemon } from "./test-utils/paseo-daemon.js";
import {
  createPersistedProjectRecord,
  createPersistedWorkspaceRecord,
} from "./workspace-registry.js";

const run = promisify(execFile);
const candidateImage = process.env.PASEO_TEST_WORKER_BRIDGE_IMAGE;
const fixture = fileURLToPath(
  new URL("./test-utils/worker-bridge-codex-fixture.cjs", import.meta.url),
);
const rolePrefix = "spiffe://agent-platform/worker-bridge/";
const workspaceId = "wks_shared";

async function openssl(cwd: string, ...args: string[]) {
  await run("openssl", args, { cwd, timeout: 10_000 });
}

async function certs(dir: string, uid: string) {
  await mkdir(dir);
  await writeFile(join(dir, "pod-uid"), uid);
  const keyArgs = ["-newkey", "ec", "-pkeyopt", "ec_paramgen_curve:prime256v1", "-nodes"];
  await openssl(
    dir,
    "req",
    "-x509",
    ...keyArgs,
    "-keyout",
    "ca.key",
    "-out",
    "ca.pem",
    "-subj",
    `/CN=test-${uid}`,
    "-days",
    "1",
    "-addext",
    "basicConstraints=critical,CA:TRUE",
  );
  for (const [name, san, usage] of [
    ["server", `DNS:${uid}.test,URI:${rolePrefix}worker/${uid}`, "serverAuth"],
    ["client", `URI:${rolePrefix}central`, "clientAuth"],
    ["wrong-role", `URI:${rolePrefix}worker/${uid}`, "clientAuth"],
  ]) {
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
      `subjectAltName=${san}`,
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
      "ca.pem",
      "-CAkey",
      "ca.key",
      "-CAcreateserial",
      "-copy_extensions",
      "copy",
      "-days",
      "1",
      "-out",
      `${name}.pem`,
    );
  }
}

async function docker(...args: string[]): Promise<string> {
  return (await run("docker", args, { timeout: 20_000 })).stdout.trim();
}

async function startWorker(image: string, name: string, uid: string, dir: string, volume: string) {
  await certs(dir, uid);
  await docker(
    "run",
    "-d",
    "--pull=never",
    "--name",
    name,
    "-p",
    "127.0.0.1::4601",
    "--cap-add",
    "SYS_ADMIN",
    "--security-opt",
    "seccomp=unconfined",
    "--mount",
    `type=bind,source=${dir},target=/fixture,readonly`,
    "--mount",
    `type=bind,source=${volume},target=/workspace`,
    "--mount",
    `type=bind,source=${fixture},target=/fixture.cjs,readonly`,
    "-e",
    `WORKER_BRIDGE_POD_UID=${uid}`,
    "-e",
    "WORKER_BRIDGE_TLS_CERT=/fixture/server.pem",
    "-e",
    "WORKER_BRIDGE_TLS_KEY=/fixture/server.key",
    "-e",
    "WORKER_BRIDGE_CLIENT_CA=/fixture/ca.pem",
    "--entrypoint",
    "/bin/sh",
    image,
    "-ec",
    [
      "install -D /fixture.cjs /opt/agents/codex/node_modules/.bin/codex",
      'export WORKER_BRIDGE_LISTEN="$(hostname -i):4601"',
      "exec /usr/local/bin/worker-bridge",
    ].join("\n"),
  );
  await vi.waitFor(
    async () => {
      const logs = await run("docker", ["logs", name], { timeout: 5_000 });
      expect(logs.stderr).toContain("worker-bridge listening");
    },
    { timeout: 8_000, interval: 100 },
  );
  const port = await docker("port", name, "4601/tcp");
  return {
    url: `wss://${port}/v1/process`,
    podUid: uid,
    tlsServerName: `${uid}.test`,
    workerCaFile: join(dir, "ca.pem"),
    clientCertFile: join(dir, "client.pem"),
    clientKeyFile: join(dir, "client.key"),
  } satisfies WorkerBridgeTarget;
}

async function replace(file: string, text: string) {
  await writeFile(`${file}.next`, text);
  await rename(`${file}.next`, file);
}

async function registerWorkspace(host: LogicalHost) {
  const timestamp = new Date().toISOString();
  await host.projects.upsert(
    createPersistedProjectRecord({
      projectId: "prj_shared",
      kind: "git",
      rootPath: "/workspace",
      displayName: host.identity.hostname,
      createdAt: timestamp,
      updatedAt: timestamp,
    }),
  );
  await host.workspaces.upsert(
    createPersistedWorkspaceRecord({
      workspaceId,
      projectId: "prj_shared",
      cwd: "/workspace",
      kind: "local_checkout",
      displayName: host.identity.hostname,
      title: host.identity.hostname,
      createdAt: timestamp,
      updatedAt: timestamp,
    }),
  );
}

function connect(port: number, scope: string, password: string) {
  return new DaemonClient({
    url: `ws://127.0.0.1:${port}/ws`,
    password,
    clientId: "same-client",
    reconnect: { enabled: false },
    webSocketFactory: (url, options) =>
      new WebSocket(url, options?.protocols, {
        headers: { ...options?.headers, Host: `${scope}.test` },
      }) as unknown as WebSocketLike,
  });
}

const nativeLog = (volume: string, name: string) => readFile(join(volume, name), "utf8");
const create = (client: DaemonClient) =>
  client.createAgent({ provider: "codex", workspaceId, cwd: "/workspace" });

test.runIf(candidateImage)(
  "only new native starts follow a replaced Worker target on the same Central",
  async () => {
    const root = await mkdtemp(join(tmpdir(), "paseo-worker-binding-"));
    const names = new Set<string>();
    const clients: DaemonClient[] = [];
    let daemon: TestPaseoDaemon | undefined;
    const volumeA = join(root, "state-a");
    const volumeB = join(root, "state-b");
    const targetFile = join(root, "b.json");
    const publish = (target: WorkerBridgeTarget | null) =>
      replace(targetFile, JSON.stringify({ target }));
    const start = (uid: string, volume: string) => {
      const name = `paseo-worker-binding-${uid}-${randomUUID()}`;
      names.add(name);
      return { name, target: startWorker(candidateImage!, name, uid, join(root, uid), volume) };
    };
    try {
      await Promise.all([mkdir(volumeA), mkdir(volumeB)]);
      // The bridge runs as a different uid from the test on native Linux and WSL.
      await Promise.all([chmod(volumeA, 0o777), chmod(volumeB, 0o777)]);
      const a1 = start("a1", volumeA);
      const b1 = start("b1", volumeB);
      const [targetA, targetB] = await Promise.all([a1.target, b1.target]);
      const passwords = { A_PASSWORD: randomUUID(), B_PASSWORD: randomUUID() };
      const logicalHosts = resolveLogicalHostConfigs({
        ...passwords,
        PASEO_LOGICAL_HOSTS: JSON.stringify([
          {
            host: "a.test",
            serverId: "srv_a",
            scope: "a",
            hostname: "A",
            passwordEnv: "A_PASSWORD",
            workerBridge: targetA,
          },
          {
            host: "b.test",
            serverId: "srv_b",
            scope: "b",
            hostname: "B",
            passwordEnv: "B_PASSWORD",
            workerBridge: targetB,
            workerBridgeTargetFile: targetFile,
          },
        ]),
      })!;
      const [hostA, hostB] = logicalHosts.map(
        (entry) => new LogicalHost(entry, join(root, ".paseo"), pino({ level: "silent" })),
      );
      await Promise.all([registerWorkspace(hostA!), registerWorkspace(hostB!)]);
      await publish(targetB);
      const oldManager = hostB!.getWorkerRuntime()!.agentManager;
      let savedB;
      let savedHandle;
      try {
        savedB = await oldManager.createAgent({ provider: "codex", cwd: "/workspace" }, undefined, {
          workspaceId,
        });
        await oldManager.runAgent(savedB.id, "persisted-token");
        savedHandle = oldManager.getAgent(savedB.id)?.persistence;
        if (!savedHandle) throw new Error("Fixture did not publish a native session handle");
        await oldManager.closeAgent(savedB.id);
      } finally {
        await hostB!.close();
      }
      await rm(targetFile);
      daemon = await createTestPaseoDaemon({
        logicalHosts,
        paseoHomeRoot: root,
        staticDir: root,
        cleanup: false,
      });
      const a = connect(daemon.port, "a", passwords.A_PASSWORD);
      const b = connect(daemon.port, "b", passwords.B_PASSWORD);
      clients.push(a, b);
      await Promise.all([a.connect(), b.connect()]);
      const aInfo = a.getLastServerInfoMessage();
      const bInfo = b.getLastServerInfoMessage();
      expect(aInfo?.serverId).toBe("srv_a");
      expect(bInfo?.serverId).toBe("srv_b");
      expect(aInfo?.sourceId).not.toBe(bInfo?.sourceId);

      await expect(create(b)).rejects.toThrow(/target unavailable.*cannot read/);
      await publish(targetB);
      const binary = new Uint8Array([0, 255, 195, 40, 128, 1]);
      await writeFile(join(volumeA, "witness.bin"), binary);
      expect(await a.readFile("/workspace", "witness.bin")).toMatchObject({
        bytes: binary,
        kind: "binary",
        size: binary.length,
      });
      const [agentA, inFlightB] = await Promise.all([create(a), create(b)]);
      const catalogB1 = await b.listProviderModels("codex", { cwd: "/workspace" });
      expect(catalogB1.models?.map(({ id }) => id)).toContain("b1");
      await Promise.all([a.sendMessage(agentA.id, "hold"), b.sendMessage(inFlightB.id, "hold")]);
      await vi.waitFor(async () => {
        expect(await nativeLog(volumeA, "requests")).toBe("a1 hold\n");
        expect(await nativeLog(volumeB, "requests")).toContain("b1 hold\n");
      });
      await expect(
        a.sendAgentMessage(agentA.id, "too large", {
          images: [{ data: "A".repeat(1_400_004), mimeType: "image/png" }],
        }),
      ).rejects.toThrow(/exceeds 1 MiB/);
      await expect(nativeLog(volumeA, "interrupts")).rejects.toMatchObject({ code: "ENOENT" });
      const image = {
        data: "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAQAAAC1HAwCAAAAC0lEQVR42mP8/x8AAwMCAO+aN9sAAAAASUVORK5CYII=",
        mimeType: "image/png",
      };
      for (const text of ["first-image-message", "second-image-message"]) {
        expect(
          await a.sendAgentMessage(agentA.id, text, {
            activeTurnBehavior: "queue",
            images: [image, image, image],
          }),
        ).toMatchObject({ deliveryStatus: "queued" });
      }
      expect(await nativeLog(volumeA, "requests")).toBe("a1 hold\n");
      const beforeGap = await nativeLog(volumeB, "starts");
      for (const [payload, error] of [
        ["{", /malformed target file JSON/],
        [JSON.stringify({ target: { ...targetB, podUid: "bad UID" } }), /invalid target file/],
        [JSON.stringify({ target: null }), /no target/],
      ] as const) {
        await replace(targetFile, payload);
        await expect(
          withTimeout(create(b), 3_000, "Worker gap launch did not fail promptly"),
        ).rejects.toThrow(error);
      }
      expect(await nativeLog(volumeB, "starts")).toBe(beforeGap);

      await docker("kill", b1.name); // No FINISHED on an abrupt Pod exit.
      const failed = await b.waitForFinish(inFlightB.id, 5000);
      expect(failed).toMatchObject({
        status: "error",
        error: expect.stringMatching(/before FINISHED.*unknown/),
      });
      const b2 = start("b2", volumeB);
      const newTarget = await b2.target;
      for (const invalid of [
        { ...newTarget, podUid: targetB.podUid },
        { ...newTarget, tlsServerName: targetB.tlsServerName },
        { ...newTarget, workerCaFile: targetB.workerCaFile },
        {
          ...newTarget,
          clientCertFile: targetB.clientCertFile,
          clientKeyFile: targetB.clientKeyFile,
        },
        {
          ...newTarget,
          clientCertFile: join(root, "b2", "wrong-role.pem"),
          clientKeyFile: join(root, "b2", "wrong-role.key"),
        },
      ]) {
        await publish(invalid);
        await expect(create(b)).rejects.toThrow(/TLS or WebSocket opening failed/);
      }
      expect(await nativeLog(volumeB, "starts")).toBe(beforeGap);

      await publish(newTarget);
      const history = await b.fetchAgentTimeline(savedB.id);
      expect(JSON.stringify(history)).toContain("b1: persisted-token");
      const resumed = await b.resumeAgent(savedHandle);
      expect(resumed.id).toBe(savedB.id);
      expect(resumed.persistence?.sessionId).toBe(savedHandle.sessionId);
      await b.sendMessage(resumed.id, "recall");
      expect(await b.waitForFinish(resumed.id, 5000)).toMatchObject({ status: "idle" });
      expect(await nativeLog(volumeB, "resumes")).toContain(`b2 ${savedHandle.sessionId}\n`);
      expect(JSON.stringify(await b.fetchAgentTimeline(resumed.id))).toContain(
        "b2: b1: persisted-token",
      );
      expect(await nativeLog(volumeB, "requests")).toBe("b1 persisted-token\nb1 hold\nb2 recall\n");
      expect(
        await b.refreshProvidersSnapshot({ cwd: "/workspace", providers: ["codex"] }),
      ).toMatchObject({ acknowledged: true });
      await vi.waitFor(
        async () => {
          const catalog = await b.getProvidersSnapshot({ cwd: "/workspace" });
          expect(
            catalog.entries
              .find(({ provider }) => provider === "codex")
              ?.models?.map(({ id }) => id),
          ).toContain("b2");
        },
        { timeout: 5_000 },
      );

      await writeFile(join(volumeA, "release"), "");
      expect(await a.waitForFinish(agentA.id, 5000)).toMatchObject({ status: "idle" });
      expect(JSON.stringify(await a.fetchAgentTimeline(agentA.id))).toContain("a1: hold");
      expect(await nativeLog(volumeA, "image-turns")).toBe(
        "first-image-message 3\nsecond-image-message 3\n",
      );
      await expect(nativeLog(volumeA, "interrupts")).rejects.toMatchObject({ code: "ENOENT" });
      expect(await nativeLog(volumeA, "starts")).toBe("a1\n");

      await rm(join(volumeA, "release"));
      await a.sendMessage(agentA.id, "hold-for-direct");
      expect(
        await a.sendAgentMessage(agentA.id, "image-a", {
          activeTurnBehavior: "queue",
          images: [image, image, image],
        }),
      ).toMatchObject({ deliveryStatus: "queued" });
      const explain = a.sendAgentMessage(agentA.id, "解释上图", {
        activeTurnBehavior: "interrupt",
      });
      await vi.waitFor(async () =>
        expect(await nativeLog(volumeA, "image-turns")).toContain("image-a 3"),
      );
      await writeFile(join(volumeA, "release"), "");
      await explain;
      expect(await a.waitForFinish(agentA.id, 5000)).toMatchObject({ status: "idle" });
      expect(JSON.stringify(await a.fetchAgentTimeline(agentA.id))).toContain("a1: image-a");
      expect(await nativeLog(volumeA, "requests")).toBe(
        "a1 hold\na1 first-image-message\na1 second-image-message\na1 hold-for-direct\na1 image-a\na1 解释上图\n",
      );
      expect(await nativeLog(volumeA, "image-turns")).toBe(
        "first-image-message 3\nsecond-image-message 3\nimage-a 3\n",
      );
      expect(await nativeLog(volumeA, "interrupts")).toBe("a1\n");
      expect(a.getLastServerInfoMessage()).toMatchObject({
        serverId: aInfo!.serverId,
        sourceId: aInfo!.sourceId,
      });
      expect(b.getLastServerInfoMessage()).toMatchObject({
        serverId: bInfo!.serverId,
        sourceId: bInfo!.sourceId,
      });
    } finally {
      await Promise.allSettled(clients.map((client) => client.close()));
      await daemon?.close();
      await Promise.allSettled([...names].map((name) => docker("rm", "-f", name)));
      await rm(root, { recursive: true, force: true });
    }
  },
  60_000,
);
