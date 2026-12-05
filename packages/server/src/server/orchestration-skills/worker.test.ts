import { once } from "node:events";
import { mkdtemp, readFile, rm } from "node:fs/promises";
import { createServer } from "node:https";
import type { AddressInfo } from "node:net";
import { tmpdir } from "node:os";
import { join } from "node:path";
import type { AgentSkillSelection } from "@getpaseo/protocol/messages";
import pino from "pino";
import { expect, test } from "vitest";
import { LogicalHost } from "../logical-hosts.js";
import { WorkerAuthority, workerAdmission } from "../paseo-admission.js";
import { createPaseoAdmissionFixture } from "../test-utils/paseo-admission-fixture.js";
import { workerOrchestrationSkillsForHost } from "./worker.js";

const skill = "paseo-worker-orchestration";
const none: AgentSkillSelection = { mode: "custom", skills: [] };
const all = { mode: "all" } as const;

test("Worker skills require current Host authority and persist only a confirmed native save", async () => {
  const root = await mkdtemp(join(tmpdir(), "paseo-worker-skills-"));
  const logger = pino({ level: "silent" });
  const hosts: LogicalHost[] = [];
  const cleanup: Array<() => Promise<unknown>> = [];
  try {
    const fixture = await createPaseoAdmissionFixture(root);
    cleanup.push(() => fixture.close());
    const podUid = "skills-pod";
    const directory = join(root, "worker-cert");
    await fixture.workerCertificate(directory, podUid);
    const [ca, cert, key] = await Promise.all(
      ["ca.pem", "server.pem", "server.key"].map((name) => readFile(join(directory, name))),
    );
    let installed = true;
    let replyPod = podUid;
    let requests = 0;
    const bridge = createServer({ ca, cert, key, requestCert: true, rejectUnauthorized: true });
    bridge.on("request", (request, response) => {
      void (async () => {
        requests++;
        const chunks: Buffer[] = [];
        for await (const chunk of request as AsyncIterable<Buffer>) chunks.push(chunk);
        const command = JSON.parse(Buffer.concat(chunks).toString("utf8"));
        if (
          request.method !== "POST" ||
          request.url !== "/v1/skills" ||
          command.podUid !== podUid
        ) {
          response.writeHead(400).end();
          return;
        }
        const confirmationRequired =
          command.op === "save" && installed && !command.confirmedRemovals.includes(skill)
            ? { removals: [skill] }
            : null;
        if (command.op === "save" && !confirmationRequired) installed = false;
        response.end(
          JSON.stringify({
            podUid: replyPod,
            status: {
              state: installed ? "up-to-date" : "not-installed",
              ops: [],
              available: [skill],
              installed: installed ? [skill] : [],
            },
            ...(command.op === "save" ? { confirmationRequired } : {}),
          }),
        );
      })().catch(() => response.writeHead(500).end());
    });
    const listening = once(bridge, "listening");
    bridge.listen(0, "127.0.0.1");
    await listening;
    const closeBridge = async () => {
      if (!bridge.listening) return;
      const closed = once(bridge, "close");
      bridge.close();
      await closed;
    };
    cleanup.push(closeBridge);
    const port = (bridge.address() as AddressInfo).port;

    function createHost(scope: string, expectedPod = podUid) {
      const host = new LogicalHost({ scope, serverId: scope, hostname: scope }, root, logger, {
        providers: ["omp"],
        target: {
          url: `wss://127.0.0.1:${port}/v1/process`,
          podUid: expectedPod,
          tlsServerName: `${podUid}.test`,
          workerCaFile: join(fixture.config.bridgeDirectory, "worker-ca.pem"),
          clientCertFile: join(fixture.config.bridgeDirectory, "client.pem"),
          clientKeyFile: join(fixture.config.bridgeDirectory, "client.key"),
        },
      });
      hosts.push(host);
      return host;
    }
    const host = createHost("alpha");
    const other = createHost("beta", "different-pod");
    const skills = workerOrchestrationSkillsForHost(host);
    const owner = new WorkerAuthority(host, ["daemon.read", "daemon.manage"]);
    await expect(
      workerAdmission.run(new WorkerAuthority(other, ["daemon.read"]), skills.getStatus),
    ).rejects.toMatchObject({ code: "unavailable" });
    await expect(
      workerAdmission.run(new WorkerAuthority(host, ["daemon.read"]), skills.uninstall),
    ).rejects.toMatchObject({ code: "access_denied" });
    expect(requests).toBe(0);
    const otherReader = new WorkerAuthority(other, ["daemon.read"]);
    const otherSkills = workerOrchestrationSkillsForHost(other);
    await expect(workerAdmission.run(otherReader, otherSkills.getStatus)).rejects.toMatchObject({
      code: "unavailable",
    });
    expect(requests).toBe(0);

    const first = await workerAdmission.run(owner, () => skills.saveSelection(none));
    expect(first).toMatchObject({ selection: all, confirmationRequired: { removals: [skill] } });
    expect(host.configStore.get().skills?.selection).toBeUndefined();
    const saved = await workerAdmission.run(owner, () => skills.saveSelection(none, [skill]));
    expect(saved).toMatchObject({ selection: none, confirmationRequired: null, installed: [] });
    expect(other.configStore.get().skills?.selection).toBeUndefined();

    host.stopAccepting();
    await host.close();
    hosts.shift();
    const reopened = createHost("alpha");
    const reopenedSkills = workerOrchestrationSkillsForHost(reopened);
    const reader = new WorkerAuthority(reopened, ["daemon.read"]);
    await expect(workerAdmission.run(reader, reopenedSkills.getStatus)).resolves.toMatchObject({
      selection: none,
      installed: [],
    });
    replyPod = "stale-pod";
    installed = true;
    await expect(workerAdmission.run(reader, reopenedSkills.getStatus)).rejects.toMatchObject({
      code: "unavailable",
    });
    await closeBridge();
    await expect(workerAdmission.run(reader, reopenedSkills.getStatus)).rejects.toMatchObject({
      code: "unavailable",
    });
  } finally {
    for (const host of hosts) host.stopAccepting();
    await Promise.allSettled([
      ...hosts.map((host) => host.close()),
      ...cleanup.map((close) => close()),
    ]);
    await rm(root, { recursive: true, force: true });
  }
}, 30_000);
