import { execFile } from "node:child_process";
import { randomUUID } from "node:crypto";
import { chmod, mkdir, mkdtemp, readFile, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { fileURLToPath } from "node:url";
import { promisify } from "node:util";
import { DaemonClient, type WebSocketLike } from "@getpaseo/client/internal/daemon-client";
import { expect, test, vi } from "vitest";
import { WebSocket } from "ws";
import type { PaseoAdmission } from "./paseo-admission.js";
import {
  createPaseoAdmissionFixture,
  type PaseoAdmissionFixture,
} from "./test-utils/paseo-admission-fixture.js";
import { createTestPaseoDaemon, type TestPaseoDaemon } from "./test-utils/paseo-daemon.js";

const run = promisify(execFile);
const candidateImage = process.env.PASEO_TEST_WORKER_BRIDGE_IMAGE;
const fixture = fileURLToPath(
  new URL("./test-utils/worker-bridge-codex-fixture.cjs", import.meta.url),
);
const workspaceId = "wks_0000000000000001";

async function docker(...args: string[]): Promise<string> {
  return (await run("docker", args, { timeout: 20_000 })).stdout.trim();
}

async function startWorker(
  image: string,
  name: string,
  uid: string,
  fixturePath: string,
  dir: string,
  volume: string,
  cp: PaseoAdmissionFixture,
): Promise<PaseoAdmission["target"]> {
  await cp.workerCertificate(dir, uid);
  await writeFile(join(dir, "pod-uid"), uid);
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
    `type=bind,source=${fixturePath},target=/fixture.cjs,readonly`,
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
      expect(logs.stderr.includes("worker-bridge listening")).toBe(true);
    },
    { timeout: 8_000, interval: 100 },
  );
  const port = await docker("port", name, "4601/tcp");
  return {
    url: `wss://${port}/v1/process`,
    podUid: uid,
    tlsServerName: `${uid}.test`,
  };
}

async function registerWorkspace(client: DaemonClient) {
  const { project, error } = await client.addProject("/workspace");
  if (!project) throw new Error(error ?? "Could not register Worker project");
  const created = await client.createWorkspace({
    workspaceId,
    source: { kind: "directory", projectId: project.projectId, path: project.projectRootPath },
  });
  expect(created.workspace?.id).toBe(workspaceId);
  return project;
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
  "Worker rollover and Stop preserve native state and replay only held sends",
  async () => {
    const root = await mkdtemp(join(tmpdir(), "paseo-worker-binding-"));
    const names = new Set<string>();
    const clients: DaemonClient[] = [];
    let daemon: TestPaseoDaemon | undefined;
    const volumeA = join(root, "state-a");
    const volumeB = join(root, "state-b");
    const fixturePath = join(root, "codex-fixture.cjs");
    const cp = await createPaseoAdmissionFixture(root);
    const start = (uid: string, volume: string) => {
      const name = `paseo-worker-binding-${uid}-${randomUUID()}`;
      names.add(name);
      return startWorker(candidateImage!, name, uid, fixturePath, join(root, uid), volume, cp);
    };
    try {
      // The Linux interpreter reads the shebang directly, including CR from a Windows checkout.
      await writeFile(fixturePath, (await readFile(fixture, "utf8")).replace(/\r\n/g, "\n"));
      await Promise.all([mkdir(volumeA), mkdir(volumeB)]);
      // The bridge runs as a different uid from the test on native Linux and WSL.
      await Promise.all([chmod(volumeA, 0o777), chmod(volumeB, 0o777)]);
      daemon = await createTestPaseoDaemon({
        paseoAdmission: cp.config,
        paseoHomeRoot: root,
        staticDir: root,
        cleanup: false,
      });
      const a1 = start("a1", volumeA);
      const b1 = start("b1", volumeB);
      const [targetA, targetB] = await Promise.all([a1, b1]);
      const passwords = { A_PASSWORD: randomUUID(), B_PASSWORD: randomUUID() };
      const entryA = { scope: "ctr-00000000000a", serverId: "srv_00000000000a", hostname: "A" };
      const entryB = { scope: "ctr-00000000000b", serverId: "srv_00000000000b", hostname: "B" };
      cp.workers.set("a.test", {
        workerId: entryA.scope,
        serverId: entryA.serverId,
        password: passwords.A_PASSWORD,
        workerProviders: ["codex"],
        target: targetA,
      });
      cp.workers.set("b.test", {
        workerId: entryB.scope,
        serverId: entryB.serverId,
        password: passwords.B_PASSWORD,
        workerProviders: ["codex"],
        target: targetB,
      });
      let a = connect(daemon.port, "a", passwords.A_PASSWORD);
      const b = connect(daemon.port, "b", passwords.B_PASSWORD);
      clients.push(a, b);
      await Promise.all([a.connect(), b.connect()]);
      const aInfo = a.getLastServerInfoMessage();
      const bInfo = b.getLastServerInfoMessage();
      expect(aInfo?.serverId).toBe(entryA.serverId);
      expect(bInfo?.serverId).toBe(entryB.serverId);
      expect(aInfo?.sourceId).not.toBe(bInfo?.sourceId);
      const projectA = await registerWorkspace(a);

      // Provider discovery must work before any project, workspace, or agent exists on B.
      const hostCatalog = await b.getProvidersSnapshot();
      expect(hostCatalog.entries.find(({ provider }) => provider === "codex")).toMatchObject({
        status: "ready",
        models: expect.arrayContaining([expect.objectContaining({ id: "b1" })]),
      });
      await b.refreshProvidersSnapshot({ cwd: "/workspace", providers: ["codex"] });
      const initialCatalog = await b.listProviderModels("codex", { cwd: "/workspace" });
      expect(initialCatalog.error).toBeNull();
      expect(initialCatalog.models?.map(({ id }) => id)).toContain("b1");
      await registerWorkspace(b);
      const savedB = await create(b);
      await b.sendMessage(savedB.id, "persisted-token");
      await b.waitForFinish(savedB.id, 5000);
      const savedHandle = (await b.fetchAgent({ agentId: savedB.id }))?.agent.persistence;
      if (!savedHandle) throw new Error("Fixture did not publish a native session handle");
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
      await a.close();
      await writeFile(join(volumeA, "release"), "");
      await vi.waitFor(
        async () => {
          expect(await nativeLog(volumeA, "image-turns")).toBe(
            "first-image-message 3\nsecond-image-message 3\n",
          );
        },
        { timeout: 5_000 },
      );
      const reconnectedA = connect(daemon.port, "a", passwords.A_PASSWORD);
      clients.push(reconnectedA);
      await reconnectedA.connect();
      a = reconnectedA;
      expect(
        await b.sendAgentMessage(inFlightB.id, "must-not-replay", { activeTurnBehavior: "queue" }),
      ).toMatchObject({ deliveryStatus: "queued" });
      const beforeRollover = await nativeLog(volumeB, "starts");
      const newTarget = await start("b2", volumeB);
      const workerB = cp.workers.get("b.test")!;
      cp.workers.set("b.test", { ...workerB, target: { ...newTarget, podUid: targetB.podUid } });
      const wrongUid = connect(daemon.port, "b", passwords.B_PASSWORD);
      clients.push(wrongUid);
      await wrongUid.connect();
      await vi.waitFor(() => expect(b.isConnected).toBe(false));
      await expect(create(wrongUid)).rejects.toThrow(/TLS or WebSocket opening failed/);
      await expect(wrongUid.readFile("/workspace", "requests")).rejects.toThrow();
      expect(await nativeLog(volumeB, "starts")).toBe(beforeRollover);

      cp.workers.set("b.test", { ...workerB, target: newTarget });
      const replacement = connect(daemon.port, "b", passwords.B_PASSWORD);
      clients.push(replacement);
      await replacement.connect();
      await vi.waitFor(() => expect(wrongUid.isConnected).toBe(false));
      const history = await replacement.fetchAgentTimeline(savedB.id);
      expect(JSON.stringify(history)).toContain("b1: persisted-token");
      const resumed = await replacement.resumeAgent(savedHandle);
      expect(resumed.id).toBe(savedB.id);
      expect(resumed.persistence?.sessionId).toBe(savedHandle.sessionId);
      await replacement.sendMessage(resumed.id, "recall");
      expect(await replacement.waitForFinish(resumed.id, 5000)).toMatchObject({ status: "idle" });
      expect(await nativeLog(volumeB, "resumes")).toContain(`b2 ${savedHandle.sessionId}\n`);
      expect(JSON.stringify(await replacement.fetchAgentTimeline(resumed.id))).toContain(
        "b2: b1: persisted-token",
      );
      expect(await nativeLog(volumeB, "requests")).toBe("b1 persisted-token\nb1 hold\nb2 recall\n");
      expect(
        await replacement.refreshProvidersSnapshot({ cwd: "/workspace", providers: ["codex"] }),
      ).toMatchObject({ acknowledged: true });
      await vi.waitFor(
        async () => {
          const catalog = await replacement.getProvidersSnapshot({ cwd: "/workspace" });
          expect(
            catalog.entries
              .find(({ provider }) => provider === "codex")
              ?.models?.map(({ id }) => id),
          ).toContain("b2");
        },
        { timeout: 5_000 },
      );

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
      expect(replacement.getLastServerInfoMessage()).toMatchObject({
        serverId: bInfo!.serverId,
        sourceId: bInfo!.sourceId,
      });

      const sibling = await a.createWorkspace({
        source: {
          kind: "directory",
          projectId: projectA.projectId,
          path: projectA.projectRootPath,
        },
        title: "Archive undo",
      });
      if (!sibling.workspace)
        throw new Error(sibling.error ?? "Could not create sibling workspace");
      const siblingId = sibling.workspace.id;
      expect(siblingId).not.toBe(workspaceId);
      expect(await a.archiveWorkspace(siblingId)).toMatchObject({
        archivedAt: expect.any(String),
        error: null,
      });
      expect((await a.fetchWorkspaces()).entries.map(({ id }) => id)).toEqual([workspaceId]);
      expect(await a.inspectWorkspaceRecovery(siblingId)).toMatchObject({
        kind: "recoverable",
        action: "unarchive",
      });
      await a.undoWorkspaceArchive(siblingId);
      expect((await a.fetchWorkspaces()).entries.map(({ id }) => id).sort()).toEqual(
        [workspaceId, siblingId].sort(),
      );
      expect(await readFile(join(volumeA, "witness.bin"))).toEqual(Buffer.from(binary));

      await rm(join(volumeA, "release"));
      await a.sendMessage(agentA.id, "hold-for-stop");
      const container = [...names].find((name) => name.startsWith("paseo-worker-binding-a1-"))!;
      const listProcesses = () => docker("top", container, "-eo", "pid,args");
      const stoppedProcess = (await listProcesses())
        .split("\n")
        .find((line) => /^\s*\d+\s+paseo-stop-a1\s*$/.test(line));
      expect(stoppedProcess).toBeDefined();
      const nativeRunning = async () =>
        (await listProcesses()).split("\n").includes(stoppedProcess!);
      const stopOptions = { activeTurnBehavior: "queue" as const, images: [image] };
      const firstId = randomUUID();
      const secondId = randomUUID();
      for (const [text, messageId] of [
        ["held-first", firstId],
        ["held-second", secondId],
      ] as const) {
        expect(
          await a.sendAgentMessage(agentA.id, text, { ...stopOptions, messageId }),
        ).toMatchObject({
          deliveryStatus: "queued",
        });
      }
      await a.cancelAgent(agentA.id);
      expect(await a.waitForFinish(agentA.id, 5000)).toMatchObject({ status: "idle" });
      await a.close();
      const beforeRecovery = await nativeLog(volumeA, "image-turns");
      expect(beforeRecovery).not.toContain("held-");
      expect(await nativeRunning()).toBe(true);
      await vi.waitFor(async () => expect(await nativeRunning()).toBe(false), {
        timeout: 105_000,
        interval: 1000,
      });

      a = connect(daemon.port, "a", passwords.A_PASSWORD);
      clients.push(a);
      await a.connect();
      expect(await a.archiveWorkspace(workspaceId)).toMatchObject({ error: null });
      await expect(
        a.sendAgentMessage(agentA.id, "held-first", { ...stopOptions, messageId: firstId }),
      ).rejects.toThrow();
      await a.undoWorkspaceArchive(workspaceId);
      expect(await nativeLog(volumeA, "image-turns")).toBe(beforeRecovery);
      await expect(
        a.sendAgentMessage(agentA.id, "wrong-body", { ...stopOptions, messageId: firstId }),
      ).rejects.toThrow(/conflict/i);
      expect(await nativeLog(volumeA, "image-turns")).toBe(beforeRecovery);
      await a.sendAgentMessage(agentA.id, "held-second", { ...stopOptions, messageId: secondId });
      await a.waitForFinish(agentA.id, 5000);
      await a.sendAgentMessage(agentA.id, "held-first", { ...stopOptions, messageId: firstId });
      await a.waitForFinish(agentA.id, 5000);
      expect(await nativeLog(volumeA, "image-turns")).toBe(
        `${beforeRecovery}held-first 1\nheld-second 1\n`,
      );

      await a.sendMessage(agentA.id, "hold-for-stop");
      await a.sendAgentMessage(agentA.id, "held-for-fresh-send", stopOptions);
      await a.cancelAgent(agentA.id);
      await a.sendMessage(agentA.id, "fresh-send");
      await a.waitForFinish(agentA.id, 5000);
      expect(await nativeLog(volumeA, "requests")).toMatch(
        /a1 hold-for-stop\na1 held-for-fresh-send\na1 fresh-send\n$/,
      );
    } finally {
      await Promise.allSettled(clients.map((client) => client.close()));
      await daemon?.close();
      await cp.close();
      await Promise.allSettled([...names].map((name) => docker("rm", "-f", name)));
      await rm(root, { recursive: true, force: true });
    }
  },
  165_000,
);
