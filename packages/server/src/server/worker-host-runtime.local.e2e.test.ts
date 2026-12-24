import { execFile } from "node:child_process";
import { randomUUID } from "node:crypto";
import { once } from "node:events";
import { chmod, copyFile, mkdir, mkdtemp, readFile, rm, writeFile } from "node:fs/promises";
import { createServer, type AddressInfo } from "node:net";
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
const centralImage = process.env.PASEO_TEST_CENTRAL_IMAGE;
const fixture = fileURLToPath(
  new URL("./test-utils/worker-bridge-codex-fixture.cjs", import.meta.url),
);
const workspaceId = "wks_0000000000000001";

async function docker(...args: string[]): Promise<string> {
  return (await run("docker", args, { timeout: 20_000 })).stdout.trim();
}

async function startCentral(image: string, name: string, root: string, cp: PaseoAdmissionFixture) {
  // Host networking on the Linux runner lets Central reach the fixture and Worker ports on loopback.
  const listener = createServer();
  const listening = once(listener, "listening");
  listener.listen(0, "127.0.0.1");
  await listening;
  const { port } = listener.address() as AddressInfo;
  const closed = once(listener, "close");
  listener.close();
  await closed;

  const admission = join(root, "central-admission");
  const listenerTLS = join(admission, "listener");
  await mkdir(listenerTLS, { recursive: true });
  const listenerSource = join(root, "central-listener-source");
  await cp.workerCertificate(listenerSource, "workerops");
  await Promise.all([
    ...["ca.crt", "tls.crt", "tls.key"].map((file) =>
      copyFile(join(cp.config.tlsDirectory, file), join(admission, file)),
    ),
    copyFile(join(listenerSource, "server.pem"), join(listenerTLS, "tls.crt")),
    copyFile(join(listenerSource, "server.key"), join(listenerTLS, "tls.key")),
  ]);
  // Only ephemeral keys are mounted. The private mkdtemp parent protects them on the host,
  // and the image's non-root Paseo user must be able to read them inside the container.
  await Promise.all([
    chmod(join(admission, "tls.key"), 0o644),
    chmod(join(listenerTLS, "tls.key"), 0o644),
    chmod(join(cp.config.bridgeDirectory, "client.key"), 0o644),
  ]);
  const ca = await readFile(join(admission, "ca.crt"));
  await docker(
    "run",
    "-d",
    "--pull=never",
    "--name",
    name,
    "--network=host",
    "--mount",
    `type=bind,source=${admission},target=/etc/paseo-admission,readonly`,
    "--mount",
    `type=bind,source=${cp.config.bridgeDirectory},target=/etc/paseo-central/bridge,readonly`,
    "-e",
    `PASEO_CP_URL=${cp.config.origin}`,
    "-e",
    `PASEO_LISTEN=127.0.0.1:${port}`,
    "-e",
    "PASEO_WORKEROPS_TLS_DIR=/etc/paseo-admission/listener",
    "-e",
    "PASEO_RELAY_ENABLED=false",
    image,
  );
  await vi.waitFor(
    async () => {
      const health = await run(
        "curl",
        [
          "--fail",
          "--silent",
          "--show-error",
          "--max-time",
          "1",
          "--noproxy",
          "*",
          "--cacert",
          join(admission, "ca.crt"),
          "--resolve",
          `workerops.test:${port}:127.0.0.1`,
          `https://workerops.test:${port}/api/health`,
        ],
        { timeout: 2_000 },
      );
      expect(JSON.parse(health.stdout)).toMatchObject({ status: "ok" });
    },
    { timeout: 30_000, interval: 250 },
  );
  return { port, ca };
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
    "--security-opt",
    "apparmor=unconfined",
    "--security-opt",
    "systempaths=unconfined",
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

function connect(endpoint: { port: number; ca?: Buffer }, scope: string, password: string) {
  return new DaemonClient({
    url: `${endpoint.ca ? "wss" : "ws"}://127.0.0.1:${endpoint.port}/ws`,
    password,
    clientId: "same-client",
    reconnect: { enabled: false },
    webSocketFactory: (url, options) =>
      new WebSocket(url, options?.protocols, {
        ...(endpoint.ca ? { ca: endpoint.ca, servername: "workerops.test" } : {}),
        headers: { ...options?.headers, Host: `${scope}.test` },
      }) as unknown as WebSocketLike,
  });
}

const nativeLog = (volume: string, name: string) => readFile(join(volume, name), "utf8");
const create = (client: DaemonClient) =>
  client.createAgent({ provider: "codex", workspaceId, cwd: "/workspace" });

test.runIf(candidateImage)(
  "stock SDK uploads a source file into a Worker prompt, not its workspace",
  async () => {
    const root = await mkdtemp(join(tmpdir(), "paseo-source-input-"));
    const cp = await createPaseoAdmissionFixture(root);
    const name = `paseo-document-${randomUUID()}`;
    const volume = join(root, "state");
    const clients: DaemonClient[] = [];
    let daemon: TestPaseoDaemon | undefined;
    try {
      const script = join(root, "fixture.cjs");
      await writeFile(script, (await readFile(fixture, "utf8")).replace(/\r\n/g, "\n"));
      await mkdir(volume);
      await chmod(volume, 0o777);
      const target = await startWorker(
        candidateImage!,
        name,
        "a1",
        script,
        join(root, "tls"),
        volume,
        cp,
      );
      daemon = await createTestPaseoDaemon({
        paseoAdmission: cp.config,
        paseoHomeRoot: root,
        staticDir: root,
        cleanup: false,
      });
      const conversation = {
        conversationId: "document-conversation",
        definitionId: "profile",
        workspaceId,
      };
      const writes: { route: string; input: string }[] = [];
      let activeRunId: string | undefined;
      const conversations = (route: string, method: string, body: string) => {
        if (method === "POST") {
          writes.push({ route, input: JSON.parse(body).input });
          if (route.endsWith("/steer")) return { status: 200, output: { status: "accepted" } };
          return { status: 202, output: { ...conversation, runId: "r" } };
        }
        if (route === "/definitions?includeCommands=false")
          return {
            status: 200,
            output: { definitions: [{ definitionId: "profile", model: "fixture" }] },
          };
        if (!route)
          return { status: 200, output: { conversations: writes.length ? [conversation] : [] } };
        if (route.includes("/events?")) {
          const events =
            activeRunId && route.includes("after=0")
              ? [{ seq: 1, type: "run", id: "r", runId: "r", status: "running" }]
              : [];
          return { status: 200, output: { cursor: activeRunId ? 1 : 0, events } };
        }
        return {
          status: 200,
          output: {
            ...conversation,
            activeRunId,
            runs: [{ runId: "r", status: activeRunId ? "running" : "succeeded" }],
            events: [],
            cursor: 0,
            snapshotCursor: 0,
          },
        };
      };
      for (const suffix of ["a", "b"]) {
        const password = randomUUID();
        cp.workers.set(`${suffix}.test`, {
          workerId: `ctr-00000000000${suffix}`,
          serverId: `srv_00000000000${suffix}`,
          password,
          workerProviders: ["codex", "omp"],
          target,
          conversations,
        });
        const client = connect(daemon, suffix, password);
        clients.push(client);
        await client.connect();
        await registerWorkspace(client);
      }
      const [a, b] = clients;
      const text = `  const marker = "${randomUUID()}";\n`;
      const { file, error } = await a!.uploadFile({
        fileName: "source.ts",
        mimeType: "text/plain",
        bytes: Buffer.from(text),
      });
      if (!file) throw new Error(error ?? "Upload returned no file");
      const opts = {
        provider: "codex" as const,
        workspaceId,
        cwd: "/workspace",
        initialPrompt: "Read this",
        attachments: [file],
      };
      await expect(b!.createAgent(opts)).rejects.toThrow(/unavailable/i);
      const image = {
        mimeType: "image/png",
        data: "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAQAAAC1HAwCAAAAC0lEQVR42mP8/x8AAwMCAO+aN9sAAAAASUVORK5CYII=",
      };
      const failed = { ...opts, model: "text-only", images: [image], idempotencyKey: randomUUID() };
      for (let attempt = 0; attempt < 2; attempt++) {
        await expect(a!.createAgent(failed)).rejects.toThrow(
          /Agent .+ was created, but its initial prompt failed:.*image input/i,
        );
      }
      await expect(nativeLog(volume, "requests")).rejects.toMatchObject({ code: "ENOENT" });
      const agent = await a!.createAgent({ ...opts, images: [image] });
      await a!.waitForFinish(agent.id, 5000);
      const replay = { attachments: [file], messageId: randomUUID() };
      await a!.sendAgentMessage(agent.id, "Again", replay);
      await a!.waitForFinish(agent.id, 5000);
      await a!.sendAgentMessage(agent.id, "Again", replay);
      await expect(a!.sendAgentMessage(agent.id, "Changed", replay)).rejects.toThrow(/conflict/i);
      expect((await nativeLog(volume, "requests")).split(text)).toHaveLength(3);
      await expect(readFile(join(volume, "source.ts"))).rejects.toMatchObject({ code: "ENOENT" });
      for (const model of ["text-only", undefined]) {
        const held = await a!.createAgent({
          provider: "codex",
          workspaceId,
          cwd: "/workspace",
          model,
          initialPrompt: "initial",
        });
        await a!.waitForFinish(held.id, 5000);
        await a!.sendAgentMessage(held.id, "hold-for-direct");
        const current = async () => (await a!.fetchAgentTimeline(held.id)).agent?.activeTurn;
        const before = await current();
        expect(before?.turnId).toBeTruthy();
        const replace = a!.sendAgentMessage(held.id, "replacement", {
          images: [image],
          activeTurnBehavior: "interrupt",
        });
        if (model === "text-only") {
          await expect(replace).rejects.toThrow(/image input/);
          expect((await current())?.turnId).toBe(before?.turnId);
          await expect(nativeLog(volume, "interrupts")).rejects.toMatchObject({ code: "ENOENT" });
          await writeFile(join(volume, "release"), "");
        } else {
          await replace;
          expect(await nativeLog(volume, "interrupts")).toMatch(/\S/);
        }
        expect(await a!.waitForFinish(held.id, 5000)).toMatchObject({ status: "idle" });
        if (model === "text-only") {
          expect(JSON.stringify(await a!.fetchAgentTimeline(held.id))).toContain(
            ": hold-for-direct",
          );
          await rm(join(volume, "release"));
        }
      }
      const ap = await a!.createAgent({
        ...opts,
        provider: "ap-custom",
        clientMessageId: randomUUID(),
        providerOptions: { definitionId: "profile" },
      });
      expect((await a!.fetchAgentTimeline(ap.id)).agent?.activeTurn).toBeNull();
      await a!.sendAgentMessage(ap.id, "follow-up", {
        attachments: [file],
        messageId: randomUUID(),
      });
      activeRunId = "r";
      expect((await a!.fetchAgentTimeline(ap.id)).agent?.activeTurn?.turnId).toBe("r");
      await a!.sendAgentMessage(ap.id, "steer", {
        attachments: [file],
        activeTurnBehavior: "steer",
        messageId: randomUUID(),
      });
      expect(writes.map((w) => w.route)).toEqual([
        "",
        "/document-conversation/runs",
        "/document-conversation/runs/r/steer",
      ]);
      for (const w of writes) expect(w.input).toContain(text);
    } finally {
      await Promise.allSettled(clients.map((client) => client.close()));
      await daemon?.close();
      await cp.close();
      await Promise.allSettled([docker("rm", "-f", name)]);
      await rm(root, { recursive: true, force: true });
    }
  },
  60_000,
);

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
      const centralName = `paseo-central-binding-${randomUUID()}`;
      if (centralImage) names.add(centralName);
      const central = centralImage
        ? await startCentral(centralImage, centralName, root, cp)
        : (daemon = await createTestPaseoDaemon({
            paseoAdmission: cp.config,
            paseoHomeRoot: root,
            staticDir: root,
            cleanup: false,
          }));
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
      let a = connect(central, "a", passwords.A_PASSWORD);
      const b = connect(central, "b", passwords.B_PASSWORD);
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
      const markerWorker = {
        workerId: "ctr-00000000000c",
        serverId: "srv_00000000000c",
        password: randomUUID(),
        workerProviders: ["codex"] as const,
        target: targetA,
      };
      cp.workers.set("c.test", markerWorker);
      const marker = connect(central, "c", markerWorker.password);
      clients.push(marker);
      await marker.connect();
      await registerWorkspace(marker);

      await b.sendMessage(savedB.id, "hold");
      await vi.waitFor(async () =>
        expect(await nativeLog(volumeB, "requests")).toBe("b1 persisted-token\nb1 hold\n"),
      );
      const workerB = cp.workers.get("b.test")!;
      // CP reports :4600 disconnected for a known Pod while its :4601 process is alive.
      cp.workers.set("b.test", { ...workerB, reachability: "unreachable" });
      cp.workers.set("c.test", { ...markerWorker, released: true, revision: 2 });
      cp.publishWorkerStates();
      // C's retirement proves Central processed the same snapshot that reported B unreachable.
      await vi.waitFor(() => expect(marker.isConnected).toBe(false), { timeout: 8_000 });
      expect(b.isConnected).toBe(true);
      const finished = b.waitForFinish(savedB.id, 5000);
      await writeFile(join(volumeB, "release"), "");
      expect(await finished).toMatchObject({ status: "idle" });
      expect(JSON.stringify(await b.fetchAgentTimeline(savedB.id))).toContain("b1: hold");
      await rm(join(volumeB, "release"));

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
        expect(await nativeLog(volumeB, "requests")).toBe("b1 persisted-token\nb1 hold\nb1 hold\n");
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
      const reconnectedA = connect(central, "a", passwords.A_PASSWORD);
      clients.push(reconnectedA);
      await reconnectedA.connect();
      a = reconnectedA;
      expect(
        await b.sendAgentMessage(inFlightB.id, "must-not-replay", { activeTurnBehavior: "queue" }),
      ).toMatchObject({ deliveryStatus: "queued" });
      const beforeRollover = await nativeLog(volumeB, "starts");
      const newTarget = await start("b2", volumeB);
      cp.workers.set("b.test", { ...workerB, target: newTarget, revision: 2 });
      cp.publishWorkerStates();
      await vi.waitFor(() => expect(b.isConnected).toBe(false));

      cp.workers.set("c.test", {
        ...markerWorker,
        target: { ...newTarget, podUid: targetB.podUid },
        revision: 3,
      });
      const wrongUid = connect(central, "c", markerWorker.password);
      clients.push(wrongUid);
      await wrongUid.connect();
      await expect(create(wrongUid)).rejects.toThrow(/TLS or WebSocket opening failed/);
      await expect(wrongUid.readFile("/workspace", "requests")).rejects.toThrow();
      expect(await nativeLog(volumeB, "starts")).toBe(beforeRollover);

      await wrongUid.close();
      const replacement = connect(central, "b", passwords.B_PASSWORD);
      clients.push(replacement);
      await replacement.connect();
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
      expect(await nativeLog(volumeB, "requests")).toBe(
        "b1 persisted-token\nb1 hold\nb1 hold\nb2 recall\n",
      );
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
      await a.sendAgentMessage(agentA.id, "解释上图", {
        activeTurnBehavior: "interrupt",
      });
      await vi.waitFor(async () =>
        expect(await nativeLog(volumeA, "image-turns")).toContain("image-a 3"),
      );
      await writeFile(join(volumeA, "release"), "");
      expect(await a.waitForFinish(agentA.id, 5000)).toMatchObject({ status: "idle" });
      expect(JSON.stringify(await a.fetchAgentTimeline(agentA.id))).toContain("a1: image-a");
      expect(await nativeLog(volumeA, "requests")).toBe(
        "a1 hold\na1 first-image-message\na1 second-image-message\na1 hold-for-direct\na1 解释上图\na1 image-a\n",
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

      a = connect(central, "a", passwords.A_PASSWORD);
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
        /a1 hold-for-stop\na1 fresh-send\na1 held-for-fresh-send\n$/,
      );
    } finally {
      await Promise.allSettled(clients.map((client) => client.close()));
      await daemon?.close();
      await cp.close();
      await Promise.allSettled([...names].map((name) => docker("rm", "-f", name)));
      await rm(root, { recursive: true, force: true });
    }
  },
  centralImage ? 240_000 : 165_000,
);
